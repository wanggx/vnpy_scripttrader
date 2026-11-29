"""全市场 A 股成本均线选股（沪深A股，约 5000+ 标的）。

打分规则、均线日期、腰斩过滤、入库表与 ``select_near_ma_xtquant.py`` 相同，
区别只在标的池：本脚本跑全部沪深 A 股（过滤北交所 + 科创板 688/689，见
``EXCLUDE_CODE_PREFIXES``），结果以 ``sector_name=沪深A股`` 写入同一张
``stock_near_ma``（与申万板块结果互不覆盖）。

经 BigQMT RPC（``bigqmt_xtdata``）读终端本地库。行情读取/补数复用
``select_near_ma_xtquant._load_bar_series``。调度与行业版相同：每个交易日 16:00
执行，启动后等下一个 16:00，非交易日跳过。结果按日累积，不清理历史数据。
"""

# pylint: disable=protected-access
from __future__ import annotations

import sys
import traceback
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

import bigqmt_xtdata

# 复用行业版的打分/落库，避免两套规则漂移。
import select_near_ma_xtquant as ma
from vnpy_sqlapp import APP_NAME

# 通用取数/标的池工具与 A 股标的池常量在 script/market/ 下（直接加入 sys.path 后 import）。
_MARKET_DIR = Path(__file__).resolve().parent / "market"
if str(_MARKET_DIR) not in sys.path:
    sys.path.insert(0, str(_MARKET_DIR))

import market_data  # noqa: E402
from a_share import PRIMARY_SECTOR  # noqa: E402

if TYPE_CHECKING:
    import pandas as pd

    from vnpy_scripttrader.engine import ScriptEngine
    from vnpy_sqlapp import SqlEngine


# 入库时的 sector_name，与申万行业版共用表、靠主键区分。
SECTOR_NAME: str = PRIMARY_SECTOR

# 剔除的代码前缀：688xxx = 科创板股票，689xxx = 科创板 CDR，本策略不做科创板。
# （北交所在通用层已按 .SH/.SZ 过滤掉）
EXCLUDE_CODE_PREFIXES: tuple[str, ...] = ("688", "689")


def _get_all_stock_codes(engine: ScriptEngine) -> list[str]:
    """获取当前沪深 A 股代码（过滤北交所 + 科创板 688/689；全量代码委托通用数据层）。"""
    codes: list[str] = market_data.get_all_stock_codes(engine)
    kept: list[str] = [
        code for code in codes if not code.startswith(EXCLUDE_CODE_PREFIXES)
    ]
    if len(kept) != len(codes):
        engine.write_log(
            f"已剔除科创板（{'/'.join(EXCLUDE_CODE_PREFIXES)} 开头）："
            f"{len(codes) - len(kept)} 个，剩 {len(kept)} 个"
        )
    return kept


def _filter_universe(
    engine: ScriptEngine,
    stock_codes: list[str],
) -> list[tuple[str, str]] | None:
    """取名称（只读 MainEngine 合约表，不发 RPC；不在表内的标的直接过滤）并排除 ST/*ST。

    委托通用数据层；口径用 ``ma.EXCLUDE_ST``。
    """
    return market_data.filter_universe(engine, stock_codes, exclude_st=ma.EXCLUDE_ST)


def _run_once(
    engine: ScriptEngine,
    near_threshold: float = ma.NEAR_THRESHOLD,
) -> None:
    """对沪深 A 股全市场执行一次选股。"""
    engine.write_log(f"均线偏离 ±{near_threshold:.2%}")
    sql_engine: SqlEngine | None = engine.main_engine.get_engine(APP_NAME)
    if sql_engine is None:
        raise RuntimeError(
            "选股脚本依赖 SqlApp，请先加载 SqlApp（script/run.py 中 add_app(SqlApp)）"
        )
    driver: str = getattr(sql_engine.database, "driver_name", "sqlite")
    engine.write_log(f"SqlApp 已就绪，数据库驱动：{driver}")

    if not bigqmt_xtdata.ping(engine):
        engine.write_log("大 QMT RPC 不可用，本轮结束")
        return

    # 板块成分直接读桥接端已有缓存（大 QMT 桥不提供 download_sector_data）。
    stock_codes: list[str] = _get_all_stock_codes(engine)
    if not stock_codes:
        engine.write_log("大 QMT 未返回任何 A 股代码，本轮结束")
        return
    engine.write_log(f"全市场标的池“{SECTOR_NAME}”：{len(stock_codes)} 个")

    universe: list[tuple[str, str]] | None = _filter_universe(engine, stock_codes)
    if universe is None:
        engine.write_log("选股已停止（筛选阶段）")
        return
    if not universe:
        engine.write_log("筛选后无可用标的，结束")
        return
    engine.write_log(f"筛选后标的 {len(universe)} 个")

    end_date: str = datetime.now().strftime("%Y%m%d")
    calendar: list[str] = market_data.get_trading_dates(ma.FIXED_DATES[0], end_date)
    if not calendar:
        raise RuntimeError(
            f"大 QMT 未返回 {ma.FIXED_DATES[0]} 至 {end_date} 的交易日，请检查 RPC"
        )
    window_start: dict[str, str] = {
        fixed_date: min(d for d in calendar if d >= fixed_date)
        for fixed_date in ma.FIXED_DATES
    }
    start_min: str = min(window_start.values())
    engine.write_log(f"交易日历 {len(calendar)} 个，均线窗口起点：{window_start}")

    series_map: dict[str, pd.DataFrame] | None = ma._load_bar_series(
        engine, universe, start_min, end_date
    )
    if series_map is None:
        engine.write_log("选股已停止（读取数据阶段）")
        return
    if not series_map:
        raise RuntimeError(
            "未读到任何行情数据。请在大 QMT「数据管理」补全日线后重试"
        )
    engine.write_log(f"读到 {len(series_map)} 个标的的行情")

    trade_date: str = market_data.decide_trade_date(engine, series_map, calendar)
    engine.write_log(f"本次计算交易日 T = {trade_date}")

    name_map: dict[str, str] = dict(universe)
    scored: list[dict[str, Any]] = []
    skipped_few_bars: int = 0
    skipped_not_halved: int = 0
    total: int = len(series_map)
    for index, (code, bars) in enumerate(series_map.items(), start=1):
        if index % 1000 == 0:
            engine.write_log(f"打分进度：{index}/{total}")
            if not engine.is_active():
                engine.write_log(f"选股已停止（打分阶段，已处理 {index}/{total}）")
                return
        if bars["close"].dropna().size < ma.MIN_BARS:
            skipped_few_bars += 1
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
            if ma.REQUIRE_HALVED and ma._is_halved(
                bars["close"], bars["high"], trade_date
            ):
                continue
            skipped_not_halved += 1
            continue
        info["code"] = code
        info["name"] = name_map.get(code, "")
        info["sector_name"] = SECTOR_NAME
        scored.append(info)

    engine.write_log(
        f"打分完成：{len(scored)} 个标的接近至少一条均线，"
        f"因日线数据不足 {ma.MIN_BARS} 条剔除 {skipped_few_bars} 个，"
        f"因未腰斩剔除 {skipped_not_halved} 个"
    )

    scored.sort(key=lambda x: (-x["score"], x["code"]))
    top: list[dict[str, Any]] = scored[: ma.TOP_N]
    if not top:
        engine.write_log("无标的接近任何均线，结束")
        return
    engine.write_log(
        f"取前 {len(top)} 个入库，最高分 {top[0]['score']}，最低分 {top[-1]['score']}"
    )

    ma._save_results(sql_engine, driver, trade_date, SECTOR_NAME, top, engine)
    engine.write_log(f"全市场“{SECTOR_NAME}”选股完成")


def run(engine: ScriptEngine, near_points: float = ma.NEAR_POINTS) -> None:
    """ScriptTrader 策略入口：每个交易日 16:00 对全市场 A 股执行选股。

    near_points：均线上下偏离，单位是百分点。1 = ±1%，默认 1。
    """
    near_threshold: float = ma.points_to_threshold(near_points)
    engine.write_log(
        f"全市场选股调度启动：每交易日 {ma.RUN_HOUR:02d}:{ma.RUN_MINUTE:02d} 执行，"
        f"标的池={SECTOR_NAME}，均线偏离 ±{float(near_points):g} 个点，"
        f"数据源=大QMT RPC，非交易日跳过，等待首个触发点..."
    )
    while engine.is_active():
        wake_at: datetime = market_data.next_run_dt(
            datetime.now(), ma.RUN_HOUR, ma.RUN_MINUTE
        )
        engine.write_log(f"下次执行时间：{wake_at.strftime('%Y-%m-%d %H:%M:%S')}")
        if not market_data.sleep_until(engine, wake_at):
            break

        today: datetime = datetime.now()
        if not market_data.is_trading_day(today):
            engine.write_log(f"{today.strftime('%Y-%m-%d')} 非交易日，跳过")
            continue

        try:
            _run_once(engine, near_threshold)
        except Exception:  # noqa: BLE001 - 单轮失败不中断调度
            engine.write_log(f"本轮执行异常：\n{traceback.format_exc()}")
    engine.write_log("全市场选股调度已停止")
