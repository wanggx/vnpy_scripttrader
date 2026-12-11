"""全市场 A 股“放量上涨”日线扫描。

每个交易日 16:30 读取本地前复权日线，选出同时满足下面三条的标的：

1. 当日成交量 >= 紧邻当日、不含当日的近 ``median_days`` 个交易日成交量中位数
   × ``median_multiple``；
2. 当日成交量 >= 前一交易日成交量 × ``prev_multiple``；
3. 当日收盘价高于前一交易日收盘价。

三个倍数/窗口都是 ``run`` 的参数，脚本交易界面可改。中位数窗口不含当天，
避免放量日本身把中位数抬高。前复权由 ``market_data`` 的 ``dividend_type="front"``
给出；该口径下成交量仍是交易所原值，价格是前复权价。

标的池与其它全市场脚本一致：沪深 A 股，剔除科创板（688/689）和 ST/*ST。
16:00 的 ``select_near_ma_*`` 已经补过当日日线，本脚本默认不再补数。

命中结果写入 SqlApp 的 DuckDB（默认 ``vnpy.duckdb``）表 ``stock_volume_surge``，
主键 ``(trade_date, code)``。同一交易日重跑会先删掉该日旧行再写入，历史日期保留。
立刻跑一轮用 ``select_volume_surge_daily_once.py``。
"""

from __future__ import annotations

import sys
import traceback
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

import pandas as pd
from vnpy_scripttrader import ScriptEngine
from vnpy_sqlapp import APP_NAME


_SCRIPT_DIR: Path = Path(__file__).resolve().parent
for _subdir in ("market",):
    _path: str = str(_SCRIPT_DIR / _subdir)
    if _path not in sys.path:
        sys.path.insert(0, _path)

import bigqmt_xtdata  # noqa: E402
import db_schema  # noqa: E402
import market_data  # noqa: E402

if TYPE_CHECKING:
    from vnpy_sqlapp import SqlEngine


RUN_HOUR: int = 16
RUN_MINUTE: int = 30
DIVIDEND_TYPE: str = "front"
DOWNLOAD_MISSING: bool = False
DEFAULT_MEDIAN_DAYS: int = 20
DEFAULT_MEDIAN_MULTIPLE: float = 1.5
DEFAULT_PREV_MULTIPLE: float = 1.5
EXCLUDE_CODE_PREFIXES: tuple[str, ...] = ("688", "689")
TABLE_NAME: str = "stock_volume_surge"
DECIMAL_COLUMNS: dict[str, str] = {
    "close_price": "DECIMAL(18,2)",
    "prev_close": "DECIMAL(18,2)",
    "change_ratio": "DECIMAL(18,4)",
    "volume": "DECIMAL(18,2)",
    "median_volume": "DECIMAL(18,2)",
    "median_ratio": "DECIMAL(18,4)",
    "prev_volume": "DECIMAL(18,2)",
    "prev_ratio": "DECIMAL(18,4)",
    "median_multiple": "DECIMAL(18,4)",
    "prev_multiple": "DECIMAL(18,4)",
}

# 日历回看按参数 N 放大，保证中位数窗口之外还有当天这一根。
_LOOKBACK_CALENDAR_FACTOR: int = 3
_LOOKBACK_CALENDAR_PAD: int = 30


def _exclude_star(stock_codes: list[str]) -> list[str]:
    """去掉科创板代码。"""
    return [
        code
        for code in stock_codes
        if not code.startswith(EXCLUDE_CODE_PREFIXES)
    ]


def _lookback_start(now: datetime, median_days: int) -> str:
    """按中位数窗口长度回推读取起点。"""
    calendar_days: int = median_days * _LOOKBACK_CALENDAR_FACTOR + _LOOKBACK_CALENDAR_PAD
    return (now - timedelta(days=calendar_days)).strftime("%Y%m%d")


def match_volume_surge(
    bars: pd.DataFrame,
    trade_date: str,
    median_days: int,
    median_multiple: float,
    prev_multiple: float,
) -> dict[str, float] | None:
    """判断 ``trade_date`` 这根日线是否放量上涨。

    返回量价摘要；不满足或样本不足时返回 None。
    """
    if trade_date not in bars.index:
        return None
    try:
        loc: int = int(bars.index.get_loc(trade_date))
    except (TypeError, ValueError):
        return None
    if loc < median_days:
        return None

    window: pd.DataFrame = bars.iloc[loc - median_days : loc]
    today: pd.Series = bars.iloc[loc]
    prev: pd.Series = bars.iloc[loc - 1]

    volumes: pd.Series = pd.to_numeric(window["volume"], errors="coerce")
    today_volume: float = float(pd.to_numeric(today["volume"], errors="coerce"))
    prev_volume: float = float(pd.to_numeric(prev["volume"], errors="coerce"))
    today_close: float = float(pd.to_numeric(today["close"], errors="coerce"))
    prev_close: float = float(pd.to_numeric(prev["close"], errors="coerce"))
    if (
        volumes.isna().any()
        or len(volumes) < median_days
        or pd.isna(today_volume)
        or pd.isna(prev_volume)
        or pd.isna(today_close)
        or pd.isna(prev_close)
    ):
        return None
    # 停牌日没有可比较的放量。
    if today_volume <= 0 or prev_volume <= 0 or prev_close <= 0:
        return None
    if today_close <= prev_close:
        return None

    median_volume: float = float(volumes.median())
    if median_volume <= 0:
        return None
    if today_volume < median_volume * median_multiple:
        return None
    if today_volume < prev_volume * prev_multiple:
        return None

    return {
        "close": today_close,
        "prev_close": prev_close,
        "change_pct": (today_close - prev_close) / prev_close,
        "volume": today_volume,
        "median_volume": median_volume,
        "median_ratio": today_volume / median_volume,
        "prev_volume": prev_volume,
        "prev_ratio": today_volume / prev_volume,
    }


def _save_results(
    sql_engine: SqlEngine,
    driver: str,
    trade_date: str,
    median_days: int,
    median_multiple: float,
    prev_multiple: float,
    hits: list[tuple[str, str, dict[str, float]]],
) -> None:
    """建表并按交易日幂等写入。主键是 ``(trade_date, code)``。"""
    ph: str = db_schema.placeholder(driver)
    ddl: str = (
        f"CREATE TABLE IF NOT EXISTS {TABLE_NAME} (\n"
        f"trade_date VARCHAR(8) NOT NULL,  -- 交易日 T（YYYYMMDD）\n"
        f"code VARCHAR(16) NOT NULL,  -- 标的代码，如 000001.SZ\n"
        f"name VARCHAR(64),  -- 标的名称（已排除 ST/*ST 与科创板）\n"
        f"close_price DECIMAL(18,2),  -- T 日收盘价（前复权）\n"
        f"prev_close DECIMAL(18,2),  -- 前一交易日收盘价（前复权）\n"
        f"change_ratio DECIMAL(18,4),  -- 涨跌幅 = 收盘/昨收 - 1\n"
        f"volume DECIMAL(18,2),  -- T 日成交量（前复权日线中的交易所原值）\n"
        f"median_volume DECIMAL(18,2),  -- 紧邻 T、不含 T 的近 N 日成交量中位数\n"
        f"median_ratio DECIMAL(18,4),  -- T 日量 / 中位数\n"
        f"prev_volume DECIMAL(18,2),  -- 前一交易日成交量\n"
        f"prev_ratio DECIMAL(18,4),  -- T 日量 / 前一交易日量\n"
        f"median_days INTEGER,  -- 中位数窗口 N（交易日，不含 T）\n"
        f"median_multiple DECIMAL(18,4),  -- 入选门槛：相对中位数的倍数\n"
        f"prev_multiple DECIMAL(18,4),  -- 入选门槛：相对前一日的倍数\n"
        f"PRIMARY KEY (trade_date, code)\n"
        f")"
    )
    sql_engine.execute(ddl)
    db_schema.ensure_decimal_columns(sql_engine, driver, TABLE_NAME, DECIMAL_COLUMNS)

    delete_today: str = f"DELETE FROM {TABLE_NAME} WHERE trade_date = {ph}"
    insert: str = (
        f"INSERT INTO {TABLE_NAME} "
        f"(trade_date, code, name, close_price, prev_close, change_ratio, "
        f"volume, median_volume, median_ratio, prev_volume, prev_ratio, "
        f"median_days, median_multiple, prev_multiple) "
        f"VALUES ({ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, "
        f"{ph}, {ph}, {ph})"
    )
    rows: list[tuple] = [
        (
            trade_date,
            code,
            name,
            round(info["close"], 2),
            round(info["prev_close"], 2),
            round(info["change_pct"], 4),
            round(info["volume"], 2),
            round(info["median_volume"], 2),
            round(info["median_ratio"], 4),
            round(info["prev_volume"], 2),
            round(info["prev_ratio"], 4),
            median_days,
            round(median_multiple, 4),
            round(prev_multiple, 4),
        )
        for code, name, info in hits
    ]

    with sql_engine.transaction() as conn:
        conn.execute(delete_today, (trade_date,))
        if rows:
            conn.executemany(insert, rows)


def _run_once(
    engine: ScriptEngine,
    median_days: int,
    median_multiple: float,
    prev_multiple: float,
    download_missing: bool | None = None,
) -> None:
    """对沪深 A 股执行一次放量上涨扫描，结果写入 DuckDB。"""
    if median_days < 1:
        raise ValueError(f"median_days 必须 >= 1，当前 {median_days}")
    if median_multiple <= 0 or prev_multiple <= 0:
        raise ValueError(
            f"倍数必须 > 0，当前中位数倍数 {median_multiple}、前日倍数 {prev_multiple}"
        )
    if download_missing is None:
        download_missing = DOWNLOAD_MISSING

    sql_engine: SqlEngine | None = engine.main_engine.get_engine(APP_NAME)
    if sql_engine is None:
        raise RuntimeError(
            "扫描脚本依赖 SqlApp，请先加载 SqlApp（script/run.py 中 add_app(SqlApp)）"
        )
    driver: str = getattr(sql_engine.database, "driver_name", "sqlite")

    engine.write_log(
        f"SqlApp 已就绪，数据库驱动：{driver}，结果表 {TABLE_NAME}。"
        + ("先探本地覆盖并补缺当日数据" if download_missing else "直接读本地前复权日线（不补数）")
        + f"。近 {median_days} 日中位数 × {median_multiple:g}，"
        f"相对前一日 × {prev_multiple:g}，且收盘上涨"
    )

    if not bigqmt_xtdata.ping(engine):
        engine.write_log("大 QMT RPC 不可用，本轮结束")
        return

    stock_codes: list[str] = _exclude_star(market_data.get_all_stock_codes(engine))
    if not stock_codes:
        engine.write_log("大 QMT 未返回任何 A 股代码，本轮结束")
        return
    engine.write_log(f"全市场标的池：{len(stock_codes)} 个（已剔除科创板）")

    universe: list[tuple[str, str]] | None = market_data.filter_universe(
        engine, stock_codes
    )
    if universe is None:
        engine.write_log("扫描已停止（筛选阶段）")
        return
    if not universe:
        engine.write_log("筛选后无可用标的，结束")
        return

    now: datetime = datetime.now()
    end_date: str = now.strftime("%Y%m%d")
    start_date: str = _lookback_start(now, median_days)
    calendar: list[str] = market_data.get_trading_dates(start_date, end_date)
    if not calendar:
        raise RuntimeError(
            f"大 QMT 未返回 {start_date} 至 {end_date} 的交易日，请检查 RPC"
        )

    series_map: dict[str, pd.DataFrame] | None = market_data.load_ohlcv_series(
        engine,
        universe,
        start_date,
        end_date,
        dividend_type=DIVIDEND_TYPE,
        download_missing=download_missing,
    )
    if series_map is None:
        engine.write_log("扫描已停止（读取数据阶段）")
        return
    if not series_map:
        raise RuntimeError("未读到任何日线，请确认 16:00 选股脚本已补过当日数据")

    trade_date: str = market_data.decide_trade_date(engine, series_map, calendar)
    engine.write_log(f"计算交易日 {trade_date}，有效行情 {len(series_map)} 只")

    name_map: dict[str, str] = {code: name for code, name in universe}
    hits: list[tuple[str, str, dict[str, float]]] = []
    skipped_short: int = 0
    for index, (code, bars) in enumerate(series_map.items(), start=1):
        if index % 500 == 0 and not engine.is_active():
            engine.write_log(f"扫描已停止：已处理 {index - 1}/{len(series_map)}")
            return
        info: dict[str, float] | None = match_volume_surge(
            bars, trade_date, median_days, median_multiple, prev_multiple
        )
        if info is None:
            if trade_date not in bars.index:
                skipped_short += 1
            else:
                try:
                    short: bool = int(bars.index.get_loc(trade_date)) < median_days
                except (TypeError, ValueError):
                    short = True
                if short:
                    skipped_short += 1
            continue
        hits.append((code, name_map.get(code, ""), info))

    _save_results(
        sql_engine,
        driver,
        trade_date,
        median_days,
        median_multiple,
        prev_multiple,
        hits,
    )
    engine.write_log(
        f"{trade_date} 放量上涨 {len(hits)} 只，已写入 {TABLE_NAME}"
        f"（样本不足或当日无行情 {skipped_short} 只）"
    )


def run(
    engine: ScriptEngine,
    median_days: int = DEFAULT_MEDIAN_DAYS,
    median_multiple: float = DEFAULT_MEDIAN_MULTIPLE,
    prev_multiple: float = DEFAULT_PREV_MULTIPLE,
) -> None:
    """每个交易日 16:30 扫描放量上涨，结果写入 DuckDB 表 ``stock_volume_surge``。

    median_days：中位数回看的交易日数，不含当天，默认 20。
    median_multiple：当日量相对该中位数的倍数，默认 1.5。
    prev_multiple：当日量相对前一交易日的倍数，默认 1.5。
    """
    engine.write_log(
        f"放量上涨扫描启动：每交易日 {RUN_HOUR:02d}:{RUN_MINUTE:02d} 执行，"
        f"近 {median_days} 日成交量中位数 × {float(median_multiple):g}，"
        f"相对前一日 × {float(prev_multiple):g}，日线前复权，"
        f"结果写入 {TABLE_NAME}，非交易日跳过，等待首个触发点..."
    )
    while engine.is_active():
        wake_at: datetime = market_data.next_run_dt(
            datetime.now(), RUN_HOUR, RUN_MINUTE
        )
        engine.write_log(f"下次执行时间：{wake_at.strftime('%Y-%m-%d %H:%M:%S')}")
        if not market_data.sleep_until(engine, wake_at):
            break

        today: datetime = datetime.now()
        if not market_data.is_trading_day(today):
            engine.write_log(f"{today.strftime('%Y-%m-%d')} 非交易日，跳过")
            continue

        try:
            _run_once(engine, int(median_days), float(median_multiple), float(prev_multiple))
        except Exception:  # noqa: BLE001 - 单轮失败不中断调度
            engine.write_log(f"本轮执行异常：\n{traceback.format_exc()}")
    engine.write_log("放量上涨扫描已停止")
