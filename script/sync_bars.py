#!/usr/bin/env python
"""按起止日期从大 QMT 补拉 K 线（1m / 1d）并写入 VeighNa 数据库。

在脚本交易里添加本文件，对话框里填参数。也可以命令行跑。不要走引擎的逐只
``download_bar_data``：那条路径会把 1 分钟按 5 天拆段，缺口标的还会先强制补拉再入库；
而 QMT 的 ``download_history_data2`` 是追加写，窗口终点早于本地最后一根时什么都不写。

每个周期独立跑一遍，流程相同：

1. 先查 DuckDB，从库里最后一根所在的当天读到区间终点（已覆盖的标的也重读重写）。
2. 缺口标的用 ``get_market_data_ex`` 读一次（``subscribe=False``，绝不把标的留在
   QMT 常驻订阅池里，否则终端内存会一直涨）。尾部不够时再
   ``download_history_data2`` 整段补拉到区间终点，不拆 5 天。
3. 按 ``INSERT OR REPLACE`` 整批写入 ``dbbardata``，只刷新本批标的的
   ``dbbaroverview``。每批一个事务，中断后重跑自动从库里已有位置续上。
4. 结束时报告仍然没盖到最后一个交易日的标的。

口径与 ``XtDatafeed.query_bar_history`` 一致：

- QMT 分钟线时间戳是**区间结束**，入库前减 1 分钟，对齐 vnpy 的「区间开始」；
- 09:29（减 1 分钟后）的集合竞价 K 线合并进开盘第一根（开高低量额）；
- 日线过滤掉尚未走完的当日；
- K 线用普通前复权 ``front``（与 XtDatafeed、同花顺「前复权」一致）；指数没有除权数据，
  只能 ``none``，否则 QMT 回空表。

脚本交易里跑用的是当前进程的数据库连接，日志进脚本引擎，停止在当前这一批结束后生效。
命令行另开进程时要先关掉 VeighNa（DuckDB 同时只能有一个写连接），连 QMT 管道要管理员权限::

    # 近一个月 1 分钟 + 日线
    python script/sync_bars.py --start 2026-10-27 --interval 1m --interval 1d

    # 只补几只标的
    python script/sync_bars.py --start 2022-01-01 --end 2026-11-27 --interval 1d \
        --symbols 600000.SH,000001.SZ

    # 全市场补日线（已覆盖的标的也会重读重写，可反复重跑）
    python script/sync_bars.py --start 2022-01-01 --interval 1d

``--interval`` 不传时两个周期都补。多个周期也可以写成 ``1m,1d``。
复权固定普通前复权 ``front``（指数 ``none``）。结束时整表重建该周期的 ``dbbaroverview``。

脚本交易参数：``start``（必填，YYYY-MM-DD）、``end``（空着表示今天）、
``interval``（``1m,1d``）、``symbols``、``skip_market``、``skip_index``。
"""

from __future__ import annotations

import argparse
import sys
from datetime import date, datetime, timedelta
from time import monotonic

import numpy as np
import pandas as pd

from vnpy.trader.constant import Exchange, Interval
from vnpy.trader.database import DB_TZ

QMT_SUFFIX_TO_EXCHANGE: dict[str, Exchange] = {
    "SH": Exchange.SSE,
    "SZ": Exchange.SZSE,
    "BJ": Exchange.BSE,
}
# 三只情绪指数不在「沪深A股」板块里，单独补
QMT_INDEX_SYMBOLS: tuple[str, ...] = ("000001.SH", "399001.SZ", "399006.SZ")
FIELDS: list[str] = ["time", "open", "high", "low", "close", "volume", "amount"]
# QMT 周期名 → dbbardata.interval（日线在库里是 "d"，不是 "1d"）
DB_INTERVAL: dict[str, str] = {"1m": Interval.MINUTE.value, "1d": Interval.DAILY.value}
# 1 分钟一个月约 4800 根，批太大管道会爆；日线一个月二十几根，可以一批多带
READ_BATCH: dict[str, int] = {"1m": 20, "1d": 200}
READ_CHUNK: dict[str, int] = {"1m": 2, "1d": 50}
DOWNLOAD_BATCH: int = 30
# 与 XtDatafeed 一致：个股 K 线普通前复权 front，指数没有除权数据只能 none。
# 前复权价会随每次分红整体位移，所以「补尾巴」与「整段重下」的同一根可能差一点。
ADJUST: str = "front"
RPC_TIMEOUT: float = 120.0
DOWNLOAD_TIMEOUT: float = 120.0
DOWNLOAD_WAIT: float = 5.0
MARKET_CLOSE_HOUR: int = 16
MINUTE: timedelta = timedelta(minutes=1)
AUCTION_TIME = datetime(2000, 1, 1, 9, 29).time()
INTERVAL_ALIASES: dict[str, str] = {
    "1m": "1m", "m": "1m", "minute": "1m", "min": "1m",
    "1d": "1d", "d": "1d", "daily": "1d", "day": "1d",
}


_log_fn = None
_stop_fn = None


def set_runtime(log_fn=None, stop_fn=None) -> None:
    """脚本交易调用时把日志和停止接到引擎上。命令行不设置，仍走 print。"""
    global _log_fn, _stop_fn
    _log_fn = log_fn
    _stop_fn = stop_fn


def log(msg: str) -> None:
    if _log_fn is not None:
        _log_fn(msg)
        return
    print(f"{datetime.now():%Y-%m-%d %H:%M:%S}\t{msg}", flush=True)


def stopped() -> bool:
    return bool(_stop_fn and _stop_fn())


# ---------------------------------------------------------------------------
# 参数
# ---------------------------------------------------------------------------


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="按起止日期从大 QMT 补拉 1m/1d K 线到 VeighNa 数据库"
    )
    parser.add_argument("--start", required=True, help="开始日期 YYYY-MM-DD")
    parser.add_argument("--end", default="", help="结束日期 YYYY-MM-DD，默认今天")
    parser.add_argument(
        "--interval", action="append", default=[],
        help="周期，可重复或逗号分隔：1m / 1d（不传则两个都补）",
    )
    parser.add_argument(
        "--symbols", default="",
        help="只补这些标的，逗号分隔的 QMT 代码（如 600000.SH,000001.SZ）",
    )
    parser.add_argument("--skip-market", action="store_true", help="不补沪深A股，只补三大指数")
    parser.add_argument("--skip-index", action="store_true", help="不补三大指数")
    return parser.parse_args(argv)


def parse_intervals(raw: list[str]) -> list[str]:
    """``--interval`` 的值规范化成 ``1m`` / ``1d``，去重保序。

    一项里可以用逗号写多个，脚本交易的参数框就是这样传的。
    """
    if not raw:
        return ["1m", "1d"]
    chosen: list[str] = []
    for item in raw:
        for piece in str(item).split(","):
            text = piece.strip().lower()
            if not text:
                continue
            period = INTERVAL_ALIASES.get(text)
            if period is None:
                raise SystemExit(f"不认识的周期 {piece.strip()!r}，用 1m 或 1d")
            if period not in chosen:
                chosen.append(period)
    return chosen or ["1m", "1d"]


def parse_symbols(raw: str) -> list[str]:
    """``--symbols`` 规范成大写 QMT 代码；后缀不认识就报错，别静默丢掉。"""
    codes: list[str] = []
    for item in str(raw or "").split(","):
        code = item.strip().upper()
        if not code:
            continue
        symbol, _, suffix = code.partition(".")
        if not symbol or suffix not in QMT_SUFFIX_TO_EXCHANGE:
            raise SystemExit(f"标的后缀只支持 .SH/.SZ/.BJ：{item!r}")
        codes.append(code)
    return codes


# ---------------------------------------------------------------------------
# QMT 帧 → dbbardata 行
# ---------------------------------------------------------------------------


def parse_qmt_time(stamps: pd.Series) -> pd.Series:
    """QMT 的 time 有三种：13 位毫秒时间戳、14 位 YYYYMMDDHHMMSS、8 位日期。

    不能先按日期格式去解析毫秒数：``1795397400000`` 会被读成 1795 年，
    真正的 2026 年分钟线反而被丢掉。
    """
    num = pd.to_numeric(stamps, errors="coerce")
    parsed = pd.Series(pd.NaT, index=num.index, dtype="datetime64[ns]")
    millis = num.between(10**12, 10**13, inclusive="left")
    clock = num >= 10**13
    day = num.between(19_000_101, 20_991_231)
    if bool(millis.any()):
        parsed.loc[millis] = (
            pd.to_datetime(num[millis], unit="ms", utc=True)
            .dt.tz_convert("Asia/Shanghai")
            .dt.tz_localize(None)
        )
    if bool(clock.any()):
        parsed.loc[clock] = pd.to_datetime(
            num[clock].round().astype("int64").astype(str),
            format="%Y%m%d%H%M%S",
            errors="coerce",
        )
    if bool(day.any()):
        parsed.loc[day] = pd.to_datetime(
            num[day].round().astype("int64").astype(str),
            format="%Y%m%d",
            errors="coerce",
        )
    return parsed


def _code_keys(qmt_symbol: str) -> tuple[str, Exchange] | None:
    symbol, _, suffix = str(qmt_symbol).partition(".")
    exchange = QMT_SUFFIX_TO_EXCHANGE.get(suffix.upper())
    if exchange is None or not symbol:
        return None
    return symbol, exchange


def _frame_columns(frame: pd.DataFrame, index: pd.Index) -> tuple[pd.Series, ...]:
    def col(name: str) -> pd.Series:
        if name in frame.columns:
            return frame[name].astype(float)
        return pd.Series(0.0, index=index)

    return (
        col("open"), col("high"), col("low"), col("close"), col("volume"), col("amount")
    )


def _bar_rows(
    qmt_symbol: str, parsed: pd.Series, frame: pd.DataFrame, interval: str
) -> pd.DataFrame:
    keys = _code_keys(qmt_symbol)
    if keys is None:
        return pd.DataFrame()
    symbol, exchange = keys
    open_p, high_p, low_p, close_p, volume, turnover = _frame_columns(frame, parsed.index)
    rows = pd.DataFrame(
        {
            "symbol": symbol,
            "exchange": exchange.value,
            "datetime": parsed.to_numpy(),
            "interval": interval,
            "volume": volume.to_numpy(),
            "turnover": turnover.to_numpy(),
            "open_interest": 0.0,
            "open_price": open_p.to_numpy(),
            "high_price": high_p.to_numpy(),
            "low_price": low_p.to_numpy(),
            "close_price": close_p.to_numpy(),
        }
    )
    rows = rows.drop_duplicates(subset=["symbol", "exchange", "interval", "datetime"])
    return rows[rows["close_price"] > 0]


def minute_rows(qmt_symbol: str, frame: pd.DataFrame | None) -> pd.DataFrame:
    """QMT 分钟帧 → dbbardata 行（减 1 分钟到区间开始，合并集合竞价）。"""
    if frame is None or len(frame) == 0:
        return pd.DataFrame()
    data = frame.copy()
    stamps = data.pop("time") if "time" in data.columns else pd.Series(data.index, index=data.index)
    parsed = parse_qmt_time(stamps)
    keep = parsed.notna()
    data = data.loc[keep].copy()
    parsed = parsed[keep]
    if data.empty:
        return pd.DataFrame()

    data["datetime"] = parsed - MINUTE
    data = data.sort_values("datetime").reset_index(drop=True)

    is_auction = data["datetime"].dt.time == AUCTION_TIME
    if bool(is_auction.any()):
        open_p, high_p, low_p, close_p, volume, turnover = _frame_columns(
            data, data.index
        )
        idx = np.flatnonzero(is_auction.to_numpy())
        target = idx + 1
        valid = target < len(data)
        idx, target = idx[valid], target[valid]
        same_day = (
            data["datetime"].iloc[idx].dt.date.to_numpy()
            == data["datetime"].iloc[target].dt.date.to_numpy()
        )
        idx, target = idx[same_day], target[same_day]
        if len(idx):
            auction_open = open_p.iloc[idx].to_numpy()
            open_arr = open_p.to_numpy().copy()
            high_arr = high_p.to_numpy().copy()
            low_arr = low_p.to_numpy().copy()
            vol_arr = volume.to_numpy().copy()
            turn_arr = turnover.to_numpy().copy()
            open_arr[target] = auction_open
            high_arr[target] = np.maximum(high_arr[target], auction_open)
            low_arr[target] = np.minimum(low_arr[target], auction_open)
            np.add.at(vol_arr, target, volume.iloc[idx].to_numpy())
            np.add.at(turn_arr, target, turnover.iloc[idx].to_numpy())
            data["open"] = open_arr
            data["high"] = high_arr
            data["low"] = low_arr
            data["volume"] = vol_arr
            data["amount"] = turn_arr
        data = data.loc[~is_auction].reset_index(drop=True)

    return _bar_rows(qmt_symbol, data["datetime"], data, DB_INTERVAL["1m"])


def daily_rows(
    qmt_symbol: str, frame: pd.DataFrame | None, now: datetime | None = None
) -> pd.DataFrame:
    """QMT 日线帧 → dbbardata 行（丢掉尚未走完的当日）。"""
    if frame is None or len(frame) == 0:
        return pd.DataFrame()
    stamps = frame["time"] if "time" in frame.columns else pd.Series(frame.index, index=frame.index)
    parsed = parse_qmt_time(stamps)
    keep = parsed.notna()
    data = frame.loc[keep]
    parsed = parsed[keep]
    if data.empty:
        return pd.DataFrame()

    moment = now or datetime.now()
    on_today = (parsed.dt.date == moment.date()) & (moment.hour < MARKET_CLOSE_HOUR)
    data = data.loc[~on_today]
    parsed = parsed.loc[~on_today]
    if data.empty:
        return pd.DataFrame()

    order = parsed.sort_values().index
    return _bar_rows(qmt_symbol, parsed.loc[order], data.loc[order], DB_INTERVAL["1d"])


def frame_to_rows(
    period: str, qmt_symbol: str, frame: pd.DataFrame | None, now: datetime | None = None
) -> pd.DataFrame:
    if period == "1m":
        return minute_rows(qmt_symbol, frame)
    return daily_rows(qmt_symbol, frame, now)


def frame_max_date(frame: pd.DataFrame | None) -> date | None:
    if frame is None or len(frame) == 0:
        return None
    stamps = frame["time"] if "time" in frame.columns else pd.Series(frame.index, index=frame.index)
    parsed = parse_qmt_time(stamps).dropna()
    return parsed.max().date() if len(parsed) else None


# ---------------------------------------------------------------------------
# DuckDB
# ---------------------------------------------------------------------------


def code_keys(codes: list[str]) -> tuple[list[str], list[str]]:
    symbols: list[str] = []
    exchanges: list[str] = []
    for code in codes:
        keys = _code_keys(code)
        if keys is None:
            continue
        symbols.append(keys[0])
        exchanges.append(keys[1].value)
    return symbols, exchanges


def overview_ends(conn, period: str) -> dict[str, datetime]:
    rows = conn.execute(
        'SELECT symbol, exchange, "end" FROM dbbaroverview WHERE interval = ?',
        [DB_INTERVAL[period]],
    ).fetchall()
    suffix = {exchange.value: qmt for qmt, exchange in QMT_SUFFIX_TO_EXCHANGE.items()}
    found: dict[str, datetime] = {}
    for symbol, exchange, end in rows:
        market = suffix.get(exchange)
        if market is None or end is None:
            continue
        found[f"{symbol}.{market}"] = end if isinstance(end, datetime) else datetime.fromisoformat(str(end))
    return found


def db_ends(conn, period: str, codes: list[str]) -> dict[str, datetime]:
    """这批标的在 dbbardata 里的最后一根（没有行的不出现）。"""
    symbols, exchanges = code_keys(codes)
    if not symbols:
        return {}
    rows = conn.execute(
        """
        SELECT d.symbol, d.exchange, max(d.datetime)
        FROM dbbardata d
        JOIN (SELECT UNNEST(?) AS symbol, UNNEST(?) AS exchange) k
          ON d.symbol = k.symbol AND d.exchange = k.exchange
        WHERE d.interval = ?
        GROUP BY d.symbol, d.exchange
        """,
        [symbols, exchanges, DB_INTERVAL[period]],
    ).fetchall()
    suffix = {exchange.value: qmt for qmt, exchange in QMT_SUFFIX_TO_EXCHANGE.items()}
    found: dict[str, datetime] = {}
    for symbol, exchange, end in rows:
        market = suffix.get(exchange)
        if market is None or end is None:
            continue
        found[f"{symbol}.{market}"] = end if isinstance(end, datetime) else datetime.fromisoformat(str(end))
    return found


def write_rows(conn, rows: pd.DataFrame) -> int:
    """整批 ``INSERT OR REPLACE``（主键幂等）。

    湖模式下这条 INSERT 会转到 parquet，不再包事务：事务里重建视图会触发
    DuckDB 的 Catalog write-write conflict。
    """
    if rows.empty:
        return 0
    cursor = conn.cursor()
    registered = False
    try:
        cursor.register("staging", rows)
        registered = True
        result = cursor.execute(
            """
            INSERT OR REPLACE INTO dbbardata
            (symbol, exchange, datetime, interval, volume, turnover,
             open_interest, open_price, high_price, low_price, close_price)
            SELECT symbol, exchange, datetime, interval, volume, turnover,
                   open_interest, open_price, high_price, low_price, close_price
            FROM staging
            """
        )
        # DuckDB：未取完的结果会占住连接，unregister/close 会报 ResourceInUse。
        fetchall = getattr(result, "fetchall", None)
        if callable(fetchall):
            fetchall()
    finally:
        if registered:
            cursor.unregister("staging")
        cursor.close()
    return len(rows)


def upsert_overview(conn, period: str, codes: list[str]) -> None:
    """只刷新这批标的的 overview，不删其他行。"""
    symbols, exchanges = code_keys(codes)
    if not symbols:
        return
    conn.execute(
        """
        INSERT OR REPLACE INTO dbbaroverview (symbol, exchange, interval, count, start, "end")
        SELECT d.symbol, d.exchange, d.interval,
               CAST(count(*) AS INTEGER), min(d.datetime), max(d.datetime)
        FROM dbbardata d
        JOIN (SELECT UNNEST(?) AS symbol, UNNEST(?) AS exchange) k
          ON d.symbol = k.symbol AND d.exchange = k.exchange
        WHERE d.interval = ?
        GROUP BY d.symbol, d.exchange, d.interval
        """,
        [symbols, exchanges, DB_INTERVAL[period]],
    )


def rebuild_overview(conn, period: str) -> None:
    """整表重建该周期的 overview。

    湖模式下从 ``interval=…`` 分区文件独立聚合写入，避免在主连接上对
    ``dbbardata`` 视图做全表 ``GROUP BY``（六百万行时会冒 TProtocolException）。
    """
    interval = DB_INTERVAL[period]
    adapter = getattr(conn, "_adapter", None)
    rebuild = getattr(adapter, "rebuild_bar_overview", None)
    if callable(rebuild) and getattr(adapter, "_use_lake", False):
        count = rebuild(interval)
        log(f"  湖聚合写入 dbbaroverview({interval}) {count} 只")
        return

    cursor = conn.cursor()
    try:
        cursor.execute("BEGIN TRANSACTION")
        cursor.execute("DELETE FROM dbbaroverview WHERE interval = ?", [interval])
        cursor.execute(
            """
            INSERT INTO dbbaroverview (symbol, exchange, interval, count, start, "end")
            SELECT symbol, exchange, interval, CAST(COUNT(*) AS INTEGER),
                   MIN(datetime), MAX(datetime)
            FROM dbbardata WHERE interval = ?
            GROUP BY symbol, exchange, interval
            """,
            [interval],
        )
        cursor.execute("COMMIT")
    except Exception:
        cursor.execute("ROLLBACK")
        raise
    finally:
        cursor.close()


# ---------------------------------------------------------------------------
# QMT
# ---------------------------------------------------------------------------


def trading_last_day(xtdata, start: date, end: date) -> date:
    """区间内最后一个已收盘的交易日。取不到日历时退化成「只排除周末」。"""
    days: list[date] = []
    try:
        raw = xtdata.get_trading_dates(
            "SH", start.strftime("%Y%m%d"), end.strftime("%Y%m%d")
        ) or []
    except Exception as ex:  # noqa: BLE001 - 日历不可用时不能挡住补数
        log(f"取交易日历失败（{type(ex).__name__}: {ex}），只排除周末")
        raw = []
    for value in raw:
        text = str(int(value)) if isinstance(value, (int, float)) and value > 10_000_000 else str(value)
        if len(text) >= 13 and text.isdigit():
            parsed = datetime.fromtimestamp(int(text) / 1000, tz=DB_TZ).date()
        elif len(text) >= 8 and text[:8].isdigit():
            parsed = datetime.strptime(text[:8], "%Y%m%d").date()
        else:
            continue
        if start <= parsed <= end:
            days.append(parsed)
    if not days:
        cursor = end
        while cursor.weekday() >= 5 and cursor > start:
            cursor -= timedelta(days=1)
        days = [cursor]
    last = max(days)
    now = datetime.now(DB_TZ)
    if last >= now.date() and now.hour < MARKET_CLOSE_HOUR:
        earlier = sorted(day for day in days if day < last)
        if earlier:
            last = earlier[-1]
    return last


def universe(xtdata, conn, args: argparse.Namespace) -> list[str]:
    explicit = parse_symbols(args.symbols)
    if explicit:
        return sorted(set(explicit))

    codes: list[str] = []
    if not args.skip_market:
        listed: list[str] = []
        try:
            listed = [str(code) for code in (xtdata.get_stock_list_in_sector("沪深A股") or [])]
        except Exception as ex:  # noqa: BLE001
            log(f"取「沪深A股」板块失败（{type(ex).__name__}: {ex}）")
        if not listed:
            log("QMT「沪深A股」板块返回空，改用库里已有的日线标的")
            suffix = {exchange.value: qmt for qmt, exchange in QMT_SUFFIX_TO_EXCHANGE.items()}
            rows = conn.execute(
                "SELECT DISTINCT symbol, exchange FROM dbbaroverview WHERE interval = ?",
                [DB_INTERVAL["1d"]],
            ).fetchall()
            listed = [f"{symbol}.{suffix[exchange]}" for symbol, exchange in rows if exchange in suffix]
        codes.extend(code for code in listed if code.upper().endswith((".SH", ".SZ")))
    if not args.skip_index:
        codes.extend(QMT_INDEX_SYMBOLS)
    return sorted(set(codes))


def read_range(
    xtdata, codes: list[str], period: str, start: datetime, end: datetime, adjust: str
) -> dict:
    """一次批量读回（``subscribe=False``，绝不进常驻订阅池）。"""
    start_text = start.strftime("%Y%m%d") + "000000"
    end_text = (end + timedelta(days=1)).strftime("%Y%m%d") + "000000"
    request = dict(
        field_list=FIELDS,
        stock_list=codes,
        period=period,
        start_time=start_text,
        end_time=end_text,
        count=-1,
        dividend_type=adjust,
        fill_data=False,
        subscribe=False,
    )
    try:
        return xtdata.get_market_data_ex(
            **request,
            heal=False,
            chunk_size=READ_CHUNK[period],
            timeout_seconds=RPC_TIMEOUT,
        ) or {}
    except TypeError:
        # 老版本桥没有 heal / chunk_size / timeout_seconds
        return xtdata.get_market_data_ex(**request) or {}


def download_range(
    xtdata, codes: list[str], period: str, start: datetime, end: datetime
) -> None:
    start_text = start.strftime("%Y%m%d")
    end_text = (end + timedelta(days=1)).strftime("%Y%m%d")
    try:
        xtdata.download_history_data2(
            codes, period, start_text, end_text,
            download_timeout_seconds=DOWNLOAD_TIMEOUT,
            data_wait_seconds=DOWNLOAD_WAIT,
        )
    except TypeError:
        xtdata.download_history_data2(codes, period, start_text, end_text)


def gap_start(
    have: datetime | None,
    range_start: datetime,
    range_end: datetime | None = None,
) -> datetime:
    """本次要读的起点：库里最后一根的当天（防当天只写了一半），不早于区间起点。

    若 overview/库尾已经**晚于**本次 ``--end``（中间挖洞补历史），必须从区间起点
    整段重读；否则起点会被推到库尾之后，和 ``range_end`` 倒置，读空、写入 0 行。
    """
    floor = range_start.replace(tzinfo=None)
    if have is None:
        return floor
    if range_end is not None and have.date() > range_end.date():
        return floor
    start = datetime(have.year, have.month, have.day)
    return max(start, floor)


# ---------------------------------------------------------------------------
# 补数
# ---------------------------------------------------------------------------


def fill_period(
    xtdata,
    conn,
    period: str,
    codes: list[str],
    range_start: datetime,
    range_end: datetime,
    last_day: date,
    adjust: str,
) -> dict:
    overview = overview_ends(conn, period)
    pending = list(codes)
    log(f"{period}：待补 {len(pending)} / {len(codes)}，复权 {adjust}")
    if not pending:
        return {"written": 0, "fetched": 0, "symbols": 0, "empty": []}

    wrote = 0
    fetched = 0
    written_symbols: set[str] = set()
    empty: list[str] = []
    failed = 0
    began = monotonic()
    batch_size = READ_BATCH[period]
    total = len(pending)

    for offset in range(0, total, batch_size):
        if stopped():
            log(f"{period} 已停止，本批之前已写入 {wrote:,} 行")
            return {
                "written": wrote,
                "fetched": fetched,
                "symbols": len(written_symbols),
                "empty": sorted(empty),
            }
        batch = pending[offset:offset + batch_size]
        log(f"  {period} {offset}/{total} 查库并读取本批 {len(batch)} 只")
        in_db = db_ends(conn, period, batch)

        ready: list[str] = []
        payload: dict = {}
        groups: dict[tuple[date, str], list[str]] = {}
        # 库尾已超过本次 --end：中间挖洞回补，QMT 本地缓存也可能是薄的，
        # 不能只按「是否盖到 last_day」决定要不要 download（有日期无根数也会漏）。
        force_download: set[str] = set()
        for code in batch:
            have = in_db.get(code) or overview.get(code)
            start = gap_start(have, range_start, range_end)
            if (
                have is not None
                and have.date() > range_end.date()
            ):
                force_download.add(code)
            code_adjust = "none" if code in QMT_INDEX_SYMBOLS else adjust
            groups.setdefault((start.date(), code_adjust), []).append(code)

        for (start_day, code_adjust), group in groups.items():
            start = datetime(start_day.year, start_day.month, start_day.day)
            fetched += len(group)
            try:
                part = read_range(xtdata, group, period, start, range_end, code_adjust)
            except Exception as ex:  # noqa: BLE001 - 单组失败不中断整轮
                log(f"  读取失败 {group[0]}…：{type(ex).__name__}: {ex}")
                failed += 1
                part = {}

            short = [
                code for code in group
                if code in force_download
                or (frame_max_date(part.get(code)) or date.min) < last_day
            ]
            if short:
                for down_at in range(0, len(short), DOWNLOAD_BATCH):
                    chunk = short[down_at:down_at + DOWNLOAD_BATCH]
                    try:
                        download_range(xtdata, chunk, period, start, range_end)
                    except Exception as ex:  # noqa: BLE001
                        log(f"  补拉失败 {chunk[0]}…：{type(ex).__name__}: {ex}")
                        failed += 1
                try:
                    part.update(read_range(xtdata, short, period, start, range_end, code_adjust))
                except Exception as ex:  # noqa: BLE001
                    log(f"  补拉后读取失败 {short[0]}…：{type(ex).__name__}: {ex}")
                    failed += 1
            payload.update(part)
            ready.extend(group)

        now = datetime.now()
        frames: list[pd.DataFrame] = []
        written_codes: list[str] = []
        for code in ready:
            frame = payload.get(code) if isinstance(payload, dict) else None
            rows = frame_to_rows(period, code, frame if isinstance(frame, pd.DataFrame) else None, now)
            if rows.empty:
                empty.append(code)
                continue
            frames.append(rows)
            written_codes.append(code)
        if frames:
            table = pd.concat(frames, ignore_index=True)
            wrote += write_rows(conn, table)
            upsert_overview(conn, period, written_codes)
            written_symbols.update(written_codes)

        done = min(offset + len(batch), total)
        elapsed = monotonic() - began
        rate = done / elapsed if elapsed else 0
        eta = (total - done) / rate / 60 if rate else 0
        log(
            f"  {period} {done}/{total}  向 QMT 取过 {fetched}  "
            f"已写 {wrote:,} 行  {elapsed:.0f}s  剩余 ~{eta:.1f} 分钟"
        )

    log(
        f"{period} 完成：向 QMT 取过 {fetched}，写入 {wrote:,} 行，"
        f"有数据 {len(written_symbols)} 只，空 {len(empty)}，失败 {failed} 组"
        + (f"（空例：{', '.join(sorted(empty)[:8])}）" if empty else "")
    )
    return {"written": wrote, "fetched": fetched, "symbols": len(written_symbols), "empty": sorted(empty)}


def report_gaps(conn, period: str, codes: list[str], last_day: date) -> None:
    """列出仍没盖到最后一个交易日的标的（用 overview，不扫 dbbardata）。"""
    ended = overview_ends(conn, period)
    behind = sorted(
        (code, ended.get(code)) for code in codes
        if ended.get(code) is None or ended[code].date() < last_day
    )
    if not behind:
        log(f"{period} 校验：{len(codes)} 只全部覆盖到 {last_day:%Y-%m-%d}")
        return
    log(f"{period} 校验：{len(behind)} / {len(codes)} 只未覆盖到 {last_day:%Y-%m-%d}")
    for code, end in behind[:10]:
        log(f"  {code}  最后一根 {end:%Y-%m-%d %H:%M}" if end else f"  {code}  库里没有数据")
    if len(behind) > 10:
        log(f"  ……另有 {len(behind) - 10} 只")


def execute(args: argparse.Namespace) -> int:
    """按已经解析好的参数补数。命令行和脚本交易都走这里。"""
    periods = parse_intervals(args.interval)
    start_d = date.fromisoformat(args.start)
    end_d = date.fromisoformat(args.end) if args.end else datetime.now(DB_TZ).date()
    if end_d < start_d:
        raise SystemExit("--end 早于 --start")
    range_start = datetime(start_d.year, start_d.month, start_d.day)
    range_end = datetime(end_d.year, end_d.month, end_d.day, 23, 59, 59)

    from vnpy.trader.database import get_database

    database = get_database()
    db_path = str(getattr(database, "path", ""))
    if not db_path:
        raise SystemExit("无法确定 DuckDB 路径（请确认全局配置 database.name = duckdb）")
    log(f"数据库 {db_path}")
    conn = database.conn

    from bigqmt_signal_trader import xtquant_compat

    xtquant_compat.configure()
    xtdata = xtquant_compat.xtdata

    last_day = trading_last_day(xtdata, start_d, end_d)
    codes = universe(xtdata, conn, args)
    if not codes:
        raise SystemExit("标的为空：QMT 板块和本地库都没取到")
    log(
        f"区间 {start_d:%Y-%m-%d} ~ {end_d:%Y-%m-%d}，覆盖到 {last_day:%Y-%m-%d}，"
        f"周期 {periods}，标的 {len(codes)}，检查并补齐"
    )

    results: dict[str, dict] = {}
    halted = False
    try:
        for period in periods:
            if stopped():
                halted = True
                log("已停止，剩下的周期不再补")
                break
            results[period] = fill_period(
                xtdata, conn, period, codes, range_start, range_end,
                last_day, ADJUST,
            )
            if stopped():
                halted = True
                break
    finally:
        if halted:
            log("已停止，跳过收尾校验")
        else:
            for period in periods:
                log(f"整表重建 dbbaroverview({DB_INTERVAL[period]}) …")
                try:
                    rebuild_overview(conn, period)
                except Exception as ex:  # noqa: BLE001 - 收尾失败不吞掉前面已写入的数据
                    log(
                        f"重建 overview({DB_INTERVAL[period]}) 失败："
                        f"{type(ex).__name__}: {ex}（本批 upsert 的 overview 仍可用）"
                    )
                report_gaps(conn, period, codes, last_day)

    return 0


def main(argv: list[str] | None = None) -> int:
    return execute(parse_args(argv))


def run(
    engine,
    start: str = "",
    end: str = "",
    interval: str = "1m,1d",
    symbols: str = "",
    skip_market: bool = False,
    skip_index: bool = False,
) -> None:
    """脚本交易入口。参数默认值会显示在「添加脚本」对话框里。"""
    if not str(start).strip():
        engine.write_log("请填写 start，格式 YYYY-MM-DD")
        return
    set_runtime(log_fn=engine.write_log, stop_fn=lambda: not engine.is_active())
    args = argparse.Namespace(
        start=str(start).strip(),
        end=str(end).strip(),
        interval=[part.strip() for part in str(interval).split(",") if part.strip()],
        symbols=str(symbols).strip(),
        skip_market=bool(skip_market),
        skip_index=bool(skip_index),
    )
    try:
        execute(args)
    except SystemExit as exc:
        if exc.code not in (None, 0):
            engine.write_log(str(exc.code))
    finally:
        set_runtime()


if __name__ == "__main__":
    sys.exit(main())
