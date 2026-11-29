"""全市场成本均线选股：从 ``vnpy.duckdb`` 日线按给定起止日回放。

打分规则、均线日期、腰斩过滤、入库表与 ``select_near_ma_all_xtquant.py`` /
``select_near_ma_xtquant.py`` 完全相同（复用 ``_score_symbol`` / ``_save_results``），
区别只在：

- **取数**：读 DataManager 的 ``dbbardata``（``interval=d``），不走 BigQMT / xtquant；
- **调度**：启动后立刻按交易日逐日回放，跑完结束（不做 16:00 循环）；
- **区间**：``run(start_date, end_date, near_points)``。日期是 YYYYMMDD，``near_points`` 是均线上下偏离的百分点（默认 1 = ±1%）。ScriptTrader 按默认值反射成参数；
- **名称**：只通过 ``main_engine.get_contract`` 读取 vnpy_xt 连接时已推送的合约名。名称含 ST 的按当前名称剔除；
- **落库**：写入 SqlApp 的 ``stock_near_ma``，``sector_name=沪深A股``，同日同板块整日覆盖。

先连上 vnpy_xt，等合约推送完成后再运行。
"""

# pylint: disable=protected-access
from __future__ import annotations

import sys
import traceback
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pandas as pd

import select_near_ma_xtquant as ma
from vnpy.trader.constant import Exchange, Interval
from vnpy_sqlapp import APP_NAME

_MARKET_DIR = Path(__file__).resolve().parent / "market"
if str(_MARKET_DIR) not in sys.path:
    sys.path.insert(0, str(_MARKET_DIR))

from a_share import PRIMARY_SECTOR  # noqa: E402

if TYPE_CHECKING:
    from vnpy_scripttrader.engine import ScriptEngine
    from vnpy_sqlapp import SqlEngine


SECTOR_NAME: str = PRIMARY_SECTOR
EXCLUDE_CODE_PREFIXES: tuple[str, ...] = ("688", "689")
# ScriptTrader 反射 run() 的默认值；界面里改成别的 YYYYMMDD 即可。
DEFAULT_START_DATE: str = "20251115"
DEFAULT_END_DATE: str = "20261127"

_EXCHANGE_TO_XT: dict[str, str] = {
    Exchange.SSE.value: ".SH",
    Exchange.SZSE.value: ".SZ",
}


def _to_xt_code(symbol: str, exchange: str) -> str | None:
    """dbbardata 的 symbol+exchange → xtquant 风格代码（000001.SZ）。"""
    suffix: str | None = _EXCHANGE_TO_XT.get(exchange)
    if suffix is None:
        return None
    if symbol.startswith(EXCLUDE_CODE_PREFIXES):
        return None
    return f"{symbol}{suffix}"


_XT_SUFFIX_TO_EXCHANGE: dict[str, Exchange] = {
    "SH": Exchange.SSE,
    "SZ": Exchange.SZSE,
}


def _contract_name(engine: ScriptEngine, xt_code: str) -> str:
    """``600000.SH`` → ``main_engine.get_contract('600000.SSE')`` 的名称。"""
    symbol, _, suffix = xt_code.partition(".")
    exchange: Exchange | None = _XT_SUFFIX_TO_EXCHANGE.get(suffix)
    if exchange is None or not symbol:
        return ""
    contract = engine.main_engine.get_contract(f"{symbol}.{exchange.value}")
    if contract is None:
        return ""
    return str(contract.name or "").strip()


def _load_names(engine: ScriptEngine, codes: list[str]) -> dict[str, str]:
    """名称只来自 vnpy_xt 连接时已经推到 MainEngine 的合约。"""
    names: dict[str, str] = {}
    for code in codes:
        name: str = _contract_name(engine, code)
        if name:
            names[code] = name
    covered: int = len(names)
    engine.write_log(f"main_engine.get_contract 读到名称 {covered}/{len(codes)}")
    if covered == 0:
        raise RuntimeError(
            "没有读到合约名称。请先连接 vnpy_xt，等合约推送完成后再运行。"
        )
    return names


def _build_universe(
    engine: ScriptEngine,
    codes: list[str],
    names: dict[str, str],
) -> list[tuple[str, str]]:
    """用网关当前名称填 name，并按名称里的 ST 剔除。"""
    kept: list[tuple[str, str]] = []
    skipped_st: int = 0
    missing_name: int = 0
    for code in codes:
        name: str = names.get(code, "")
        if not name:
            missing_name += 1
        elif ma.EXCLUDE_ST and "ST" in name.upper():
            skipped_st += 1
            continue
        kept.append((code, name))
    engine.write_log(
        f"名称覆盖 {len(codes) - missing_name}/{len(codes)}，"
        f"按当前合约名剔除 ST/*ST {skipped_st} 个，"
        f"无名称保留 {missing_name} 个"
    )
    return kept


def _fetch_bar_rows(
    engine: ScriptEngine,
    sql_engine: SqlEngine,
    start: datetime,
    end: datetime,
) -> list[tuple]:
    """用 SqlApp 同一连接读 ``dbbardata``，避免再开 get_database() 双连同库锁死。"""
    # DuckDB 参数用 ?；把 datetime 收成字符串，驱动更稳。
    sql: str = """
        SELECT symbol, exchange, datetime,
               CAST(high_price AS DOUBLE) AS high_price,
               CAST(low_price AS DOUBLE) AS low_price,
               CAST(close_price AS DOUBLE) AS close_price
        FROM dbbardata
        WHERE interval = ?
          AND exchange IN ('SSE', 'SZSE')
          AND datetime >= ?
          AND datetime <= ?
        ORDER BY symbol, exchange, datetime
    """
    params: tuple = (
        Interval.DAILY.value,
        start.strftime("%Y-%m-%d %H:%M:%S"),
        end.strftime("%Y-%m-%d %H:%M:%S"),
    )
    engine.write_log(
        f"从 vnpy.duckdb 批量读取日线：{start.date()} ~ {end.date()}"
    )
    result = sql_engine.query(sql, params, max_rows=None)
    if result.error:
        raise RuntimeError(f"读取 dbbardata 失败：{result.error}")
    return list(result.rows)


def _load_series_from_duckdb(
    engine: ScriptEngine,
    sql_engine: SqlEngine,
    start: datetime,
    end: datetime,
) -> dict[str, pd.DataFrame]:
    """一次 SQL 拉取全市场日线 close/high/low，返回 ``{xt_code: DataFrame}``。

    index=YYYYMMDD。经 SqlApp 读库，不另开 ``get_database()`` 连接。
    """
    rows: list[tuple] = _fetch_bar_rows(engine, sql_engine, start, end)
    engine.write_log(f"原始行数 {len(rows):,}，正在按标的组装…")
    buckets: dict[str, list[tuple[str, float, float, float]]] = defaultdict(list)
    skipped_prefix: int = 0
    for symbol, exchange, dt, high, low, close in rows:
        code: str | None = _to_xt_code(str(symbol), str(exchange))
        if code is None:
            if str(symbol).startswith(EXCLUDE_CODE_PREFIXES):
                skipped_prefix += 1
            continue
        if isinstance(dt, datetime):
            day: str = dt.strftime("%Y%m%d")
        else:
            day = pd.Timestamp(dt).strftime("%Y%m%d")
        buckets[code].append(
            (day, float(high or 0), float(low or 0), float(close or 0))
        )

    series_map: dict[str, pd.DataFrame] = {}
    for code, items in buckets.items():
        frame = pd.DataFrame(items, columns=["date", "high", "low", "close"])
        frame = frame.drop_duplicates(subset=["date"], keep="last")
        frame = frame.set_index("date").sort_index()
        series_map[code] = frame

    if skipped_prefix:
        engine.write_log(
            f"已跳过科创板行（{'/'.join(EXCLUDE_CODE_PREFIXES)}）：约 {skipped_prefix} 行"
        )
    engine.write_log(f"组装完成：{len(series_map)} 个标的")
    return series_map


def _build_calendar(series_map: dict[str, pd.DataFrame]) -> list[str]:
    """用全市场日线日期并集作为交易日历（库内有 bar 的日期即交易日）。"""
    dates: set[str] = set()
    for bars in series_map.values():
        dates.update(bars.index.tolist())
    return sorted(dates)


def _score_one_day(
    engine: ScriptEngine,
    series_map: dict[str, pd.DataFrame],
    name_map: dict[str, str],
    trade_date: str,
    window_start: dict[str, str],
    near_threshold: float = ma.NEAR_THRESHOLD,
) -> list[dict[str, Any]]:
    """对单个交易日 T 打分，返回排序后的前 ``TOP_N``。"""
    scored: list[dict[str, Any]] = []
    for code, bars in series_map.items():
        if trade_date not in bars.index:
            continue
        if bars.loc[:trade_date, "close"].dropna().size < ma.MIN_BARS:
            continue
        info: dict[str, Any] | None = ma._score_symbol(
            bars["close"],
            bars["high"],
            bars["low"],
            trade_date,
            window_start,
            near_threshold,
        )
        if info is None:
            continue
        info["code"] = code
        info["name"] = name_map.get(code, "")
        info["sector_name"] = SECTOR_NAME
        scored.append(info)

    scored.sort(key=lambda x: (-x["score"], x["code"]))
    return scored[: ma.TOP_N]


def _normalize_ymd(value: Any) -> str:
    """把 YYYYMMDD / YYYY-MM-DD / 空 规范成 YYYYMMDD；空串表示未指定。"""
    if value is None:
        return ""
    text: str = str(value).strip()
    if not text:
        return ""
    digits: str = "".join(ch for ch in text if ch.isdigit())
    if len(digits) != 8:
        raise ValueError(f"日期须为 YYYYMMDD，收到：{value!r}")
    datetime.strptime(digits, "%Y%m%d")  # 校验合法
    return digits


def _run_hist(
    engine: ScriptEngine,
    start_date: str,
    end_date: str,
    near_threshold: float = ma.NEAR_THRESHOLD,
) -> None:
    """按 ``start_date``～``end_date`` 逐日回放并落库。"""
    sql_engine: SqlEngine | None = engine.main_engine.get_engine(APP_NAME)
    if sql_engine is None:
        raise RuntimeError(
            "本脚本依赖 SqlApp，请先加载 SqlApp（script/run.py 中 add_app(SqlApp)）"
        )
    driver: str = getattr(sql_engine.database, "driver_name", "sqlite")
    engine.write_log(f"SqlApp 已就绪，驱动={driver}；行情源=vnpy.duckdb.dbbardata")

    if end_date < start_date:
        raise RuntimeError(f"结束日 {end_date} 早于开始日 {start_date}")

    # 均线窗口起点可能早于回放起点，取数从最早 FIXED_DATE 开始。
    data_start: datetime = datetime.strptime(min(ma.FIXED_DATES), "%Y%m%d")
    data_end: datetime = datetime.strptime(end_date, "%Y%m%d").replace(
        hour=23, minute=59, second=59
    )

    series_map: dict[str, pd.DataFrame] = _load_series_from_duckdb(
        engine, sql_engine, data_start, data_end
    )
    if not series_map:
        raise RuntimeError("vnpy.duckdb 无可用沪深日线，请先用 DataManager 写入 dbbardata")

    names: dict[str, str] = _load_names(engine, sorted(series_map.keys()))
    universe: list[tuple[str, str]] = _build_universe(
        engine, sorted(series_map.keys()), names
    )
    name_map: dict[str, str] = dict(universe)
    # 合约表剔 ST 后，series 也跟着缩；无名称时 universe≈全量 keys。
    if len(universe) < len(series_map):
        keep: set[str] = {code for code, _ in universe}
        series_map = {c: s for c, s in series_map.items() if c in keep}
    engine.write_log(f"标的池“{SECTOR_NAME}”：{len(series_map)} 个")

    calendar: list[str] = _build_calendar(series_map)
    if not calendar:
        raise RuntimeError("未能从日线推导交易日历")
    window_start: dict[str, str] = {
        fixed_date: min(d for d in calendar if d >= fixed_date)
        for fixed_date in ma.FIXED_DATES
        if any(d >= fixed_date for d in calendar)
    }
    if len(window_start) != len(ma.FIXED_DATES):
        missing = [d for d in ma.FIXED_DATES if d not in window_start]
        raise RuntimeError(f"交易日历覆盖不足，缺均线起点：{missing}")

    trade_dates: list[str] = [d for d in calendar if start_date <= d <= end_date]
    if not trade_dates:
        raise RuntimeError(f"回放区间无交易日（{start_date}~{end_date}）")
    engine.write_log(
        f"交易日历 {len(calendar)} 日；回放 {len(trade_dates)} 日"
        f"（{trade_dates[0]} ~ {trade_dates[-1]}）"
    )

    total_days: int = len(trade_dates)
    written_days: int = 0
    empty_days: int = 0

    for index, trade_date in enumerate(trade_dates, start=1):
        if not engine.is_active():
            engine.write_log(
                f"回放已停止：{index - 1}/{total_days}，已写入 {written_days} 日"
            )
            return
        top: list[dict[str, Any]] = _score_one_day(
            engine, series_map, name_map, trade_date, window_start, near_threshold
        )
        # 先删掉该日该板块的旧行再写入；当天一只都没有时也删，避免重跑留下上次的结果。
        ma._save_results(sql_engine, driver, trade_date, SECTOR_NAME, top, engine)
        if not top:
            empty_days += 1
        else:
            written_days += 1

        if index % 20 == 0 or index == total_days:
            engine.write_log(
                f"回放进度：{index}/{total_days}（写入 {written_days}，"
                f"空选 {empty_days}），当前 T={trade_date}"
            )

    engine.write_log(
        f"回放完成：写入 {written_days} 日，空选 {empty_days} 日，"
        f"表={ma.TABLE_NAME}，板块={SECTOR_NAME}"
    )


def run(
    engine: ScriptEngine,
    start_date: str = DEFAULT_START_DATE,
    end_date: str = DEFAULT_END_DATE,
    near_points: float = ma.NEAR_POINTS,
) -> None:
    """ScriptTrader 入口。日期是 YYYYMMDD；near_points 是均线上下偏离的百分点，1 = ±1%。"""
    start: str = _normalize_ymd(start_date)
    end: str = _normalize_ymd(end_date)
    near_threshold: float = ma.points_to_threshold(near_points)
    engine.write_log(
        f"duckdb 历史回放启动：标的池={SECTOR_NAME}，"
        f"start_date={start}，end_date={end}，"
        f"均线偏离 ±{float(near_points):g} 个点，数据源=vnpy.duckdb"
    )
    try:
        _run_hist(engine, start, end, near_threshold)
    except Exception:  # noqa: BLE001 - 异常打日志后正常结束脚本
        engine.write_log(f"回放异常：\n{traceback.format_exc()}")
    engine.write_log("duckdb 历史回放结束")


def _cli_main() -> None:
    """命令行直接跑：``python select_near_ma_all_duckdb_hist.py 20251115 20261127``。

    命令行没有 vnpy_xt 推送的合约，读不到名称。要带名称请在 ScriptTrader 里连上网关再运行。
    """
    import argparse

    from vnpy.event import EventEngine
    from vnpy.trader.engine import MainEngine
    from vnpy_scripttrader import ScriptTraderApp
    from vnpy_sqlapp import SqlApp

    parser = argparse.ArgumentParser(description="duckdb 成本均线历史回放")
    parser.add_argument("start_date", nargs="?", default=DEFAULT_START_DATE)
    parser.add_argument("end_date", nargs="?", default=DEFAULT_END_DATE)
    parser.add_argument(
        "--near-points",
        type=float,
        default=ma.NEAR_POINTS,
        help="均线上下偏离，单位是百分点，1 表示上下 1%%",
    )
    args = parser.parse_args()

    event_engine = EventEngine()
    main_engine = MainEngine(event_engine)
    main_engine.add_app(SqlApp)
    # add_app 直接返回引擎实例
    script_engine = main_engine.add_app(ScriptTraderApp)
    assert script_engine is not None

    # CLI 不经 start_strategy，手动挂活跃标志，避免 is_active() 立刻为 False
    cli_name = "__cli_near_ma_duckdb_hist__"
    script_engine._current_script.name = cli_name  # noqa: SLF001
    script_engine.script_active_flags[cli_name] = True

    try:
        run(
            script_engine,
            start_date=args.start_date,
            end_date=args.end_date,
            near_points=args.near_points,
        )
    finally:
        script_engine.script_active_flags[cli_name] = False
        main_engine.close()


if __name__ == "__main__":
    _cli_main()
