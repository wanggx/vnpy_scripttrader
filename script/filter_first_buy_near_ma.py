"""一买结果 × 成本均线附近：二次过滤。

读 ``czsc_first_buy_near.csv``（一买附近精筛），再用 ``select_near_ma_xtquant`` 的
5 条固定日成本均线规则判断 T 日是否贴近均线（±near_points，默认 1 个点；
含跌穿反抽剔除）。行情用 market_lake 日线，与一买扫描同源。

说明：本组合过滤**不做腰斩硬剔**——缠论一买已表达深跌结构，再套 52 周腰斩会
把大量有效一买误杀（如 600897 自高点约四成回撤但未腰斩）。
"""

from __future__ import annotations

import sys
from pathlib import Path

import duckdb
import pandas as pd

_SCRIPT_DIR = Path(__file__).resolve().parent
if str(_SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPT_DIR))

import select_near_ma_xtquant as ma  # noqa: E402

LAKE_DAILY = "D:/Data/QT/market_lake/bars/interval=d/date=*/data.parquet"
NEAR_CSV = Path(r"D:\Data\QT\czsc_first_buy_near.csv")
OUT_CSV = Path(r"D:\Data\QT\czsc_first_buy_near_ma.csv")
NEAR_POINTS = 1.0


def _xt_code(symbol: str, exchange: str) -> str:
    suffix = "SH" if exchange == "SSE" else "SZ"
    return f"{symbol}.{suffix}"


def _load_candidates() -> pd.DataFrame:
    if not NEAR_CSV.exists():
        raise FileNotFoundError(f"缺少一买附近结果：{NEAR_CSV}")
    frame = pd.read_csv(NEAR_CSV, dtype={"symbol": str, "exchange": str})
    if frame.empty:
        raise RuntimeError(f"一买附近结果为空：{NEAR_CSV}")
    return frame


def _load_lake_ohlc(symbols: list[str]) -> pd.DataFrame:
    con = duckdb.connect()
    try:
        # 只取候选标的，从最早成本均线日起
        start = min(ma.FIXED_DATES)
        start_ts = f"{start[:4]}-{start[4:6]}-{start[6:8]}"
        return con.execute(
            f"""
            SELECT symbol, exchange, datetime,
                   open_price AS open, high_price AS high,
                   low_price AS low, close_price AS close
            FROM read_parquet('{LAKE_DAILY}', hive_partitioning=true)
            WHERE exchange IN ('SSE', 'SZSE')
              AND symbol IN ({", ".join(repr(s) for s in symbols)})
              AND datetime >= TIMESTAMP '{start_ts}'
            ORDER BY symbol, exchange, datetime
            """
        ).fetchdf()
    finally:
        con.close()


def _to_series_map(ohlc: pd.DataFrame) -> dict[str, pd.DataFrame]:
    out: dict[str, pd.DataFrame] = {}
    for (symbol, exchange), part in ohlc.groupby(["symbol", "exchange"], sort=False):
        code = _xt_code(str(symbol), str(exchange))
        bars = part[["datetime", "close", "high", "low"]].copy()
        bars["ymd"] = pd.to_datetime(bars["datetime"]).dt.strftime("%Y%m%d")
        bars = bars.drop_duplicates("ymd", keep="last").set_index("ymd").sort_index()
        out[code] = bars[["close", "high", "low"]]
    return out


def _calendar(series_map: dict[str, pd.DataFrame]) -> list[str]:
    days: set[str] = set()
    for bars in series_map.values():
        days.update(str(x) for x in bars.index)
    return sorted(days)


def main() -> int:
    near_threshold = ma.points_to_threshold(NEAR_POINTS)
    candidates = _load_candidates()
    symbols = sorted(candidates["symbol"].astype(str).unique().tolist())
    print(
        f"候选一买附近 {len(candidates)} 只，均线 ±{NEAR_POINTS:g}% ，"
        f"FIXED_DATES={ma.FIXED_DATES}，腰斩=关",
        flush=True,
    )

    ohlc = _load_lake_ohlc(symbols)
    series_map = _to_series_map(ohlc)
    calendar = _calendar(series_map)
    if not calendar:
        raise RuntimeError("湖里没有可用交易日")

    window_start = {
        fixed: min(d for d in calendar if d >= fixed)
        for fixed in ma.FIXED_DATES
        if any(d >= fixed for d in calendar)
    }
    if len(window_start) != len(ma.FIXED_DATES):
        missing = [d for d in ma.FIXED_DATES if d not in window_start]
        raise RuntimeError(f"交易日历覆盖不足，缺均线起点：{missing}")

    # 以候选表 last_dt 众数 / 最大值作为 T
    last_dts = pd.to_datetime(candidates["last_dt"])
    trade_date = last_dts.max().strftime("%Y%m%d")
    if trade_date not in calendar:
        trade_date = max(d for d in calendar if d <= trade_date)
    print(f"T={trade_date}  有行情标的 {len(series_map)}", flush=True)

    # 临时关掉腰斩，打完再还原
    old_halved = ma.REQUIRE_HALVED
    ma.REQUIRE_HALVED = False
    rows: list[dict] = []
    try:
        for _, row in candidates.iterrows():
            symbol = str(row["symbol"])
            exchange = str(row["exchange"])
            code = _xt_code(symbol, exchange)
            bars = series_map.get(code)
            if bars is None or trade_date not in bars.index:
                continue
            scored = ma._score_symbol(
                bars["close"],
                bars["high"],
                bars["low"],
                trade_date,
                window_start,
                near_threshold=near_threshold,
            )
            if not scored:
                continue
            item = row.to_dict()
            item.update(
                {
                    "ma_score": scored["score"],
                    "ma_near_dates": "|".join(scored["near_dates"]),
                    "ma_near_days": "|".join(str(x) for x in scored["near_days"]),
                    "ma_near_values": "|".join(f"{x:.2f}" for x in scored["near_values"]),
                    "ma_close": scored["close"],
                    "ma_high52w": scored["high52w"],
                    "trade_date": trade_date,
                }
            )
            rows.append(item)
            print(
                f"  命中 {code}  score={scored['score']}  "
                f"MAs={scored['near_dates']}  vals={scored['near_values']}  "
                f"close={scored['close']}",
                flush=True,
            )
    finally:
        ma.REQUIRE_HALVED = old_halved

    out = pd.DataFrame(rows)
    if not out.empty:
        out = out.sort_values(
            ["ma_score", "symbol"], ascending=[False, True]
        ).reset_index(drop=True)
    out.to_csv(OUT_CSV, index=False, encoding="utf-8-sig")
    print(
        f"完成：一买附近 {len(candidates)} → 均线附近 {len(out)}，结果 {OUT_CSV}",
        flush=True,
    )

    # 单独点名 600897
    check = out[out["symbol"].astype(str) == "600897"] if not out.empty else out
    if len(check):
        print("600897：通过均线附近过滤", flush=True)
    else:
        # 诊断为何没过
        code = "600897.SH"
        bars = series_map.get(code)
        if bars is None or trade_date not in bars.index:
            print("600897：无行情或无 T 日", flush=True)
        else:
            close_t = float(bars["close"].loc[trade_date])
            low_t = float(bars["low"].loc[trade_date])
            print(f"600897：未过均线附近  close={close_t} low={low_t}", flush=True)
            listed = str(bars["close"].dropna().index[0])
            for fixed, start in window_start.items():
                if listed > start:
                    print(f"  {fixed}: 上市晚于起点，无效", flush=True)
                    continue
                valid = bars["close"].loc[start:trade_date].dropna()
                if len(valid) < ma.MIN_WINDOW_POINTS:
                    print(f"  {fixed}: 点数不足", flush=True)
                    continue
                maval = float(valid.mean())
                band = near_threshold
                near_c = abs(close_t - maval) / maval <= band
                near_l = abs(low_t - maval) / maval <= band
                broke = ma._broke_below_ma(valid, trade_date)
                print(
                    f"  {fixed}: ma={maval:.2f} near_close={near_c} "
                    f"near_low={near_l} broke={broke} "
                    f"dist_c={(close_t/maval-1)*100:.2f}% "
                    f"dist_l={(low_t/maval-1)*100:.2f}%",
                    flush=True,
                )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
