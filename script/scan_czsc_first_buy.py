"""扫描行情湖日线：缠论一买 / 一买附近。

用 czsc 的 ``cxt_first_buy_V221126``（``check_first_buy`` 笔结构）。
数据来自 ``D:/Data/QT/market_lake/bars/interval=d``。

「一买附近」：最近 ``near_days`` 根日线里曾出现一买，且现价相对那一买窗口最低价
涨幅不超过 ``near_pct``。
"""

from __future__ import annotations

import sys
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import duckdb
import pandas as pd

# czsc 源码树 + 其 _py 依赖（wbt 等）
_CZSC_ROOT = next(
    (p for p in (Path(r"D:\QT\vnpy_czsc"), Path(r"D:\QT\czsc")) if p.is_dir()),
    Path(r"D:\QT\vnpy_czsc"),
)
for path in (_CZSC_ROOT / "_py", _CZSC_ROOT):
    text = str(path)
    if text not in sys.path:
        sys.path.insert(0, text)

from czsc import Freq, format_standard_kline  # noqa: E402
from czsc._native import CZSC, call_signal  # noqa: E402

LAKE_DAILY = "D:/Data/QT/market_lake/bars/interval=d/date=*/data.parquet"
SIGNAL = "cxt_first_buy_V221126"
MIN_BARS = 120
NEAR_DAYS = 5
NEAR_PCT = 0.05
# 只要沪深 A 股主体；去掉北交所、指数
SKIP_PREFIX = ("399", "000001")  # 上证指数代码与平安冲突，指数在库里是 000001.SSE 需单独看 exchange


@dataclass
class Hit:
    symbol: str
    exchange: str
    status: str
    signal: str
    close: float
    last_dt: datetime
    bi_n: int
    bi_dir: str
    bi_low: float
    near_low: float | None
    chg_from_low: float | None


def load_daily() -> pd.DataFrame:
    con = duckdb.connect()
    try:
        return con.execute(
            f"""
            SELECT symbol, exchange, datetime, open_price AS open,
                   high_price AS high, low_price AS low, close_price AS close,
                   volume AS vol, turnover AS amount
            FROM read_parquet('{LAKE_DAILY}', hive_partitioning=true)
            WHERE exchange IN ('SSE', 'SZSE')
              AND (
                    (exchange = 'SSE' AND symbol LIKE '6%')
                 OR (exchange = 'SZSE' AND (
                        symbol LIKE '00%' OR symbol LIKE '30%'
                     ))
              )
            ORDER BY symbol, exchange, datetime
            """
        ).fetchdf()
    finally:
        con.close()


def signal_text(raw) -> str:
    if not raw:
        return ""
    first = raw[0]
    return str(getattr(first, "signal", first))


def is_first_buy(text: str) -> bool:
    return "一买" in text and "其他" not in text


def to_bars(frame: pd.DataFrame, code: str):
    work = frame.copy()
    work["dt"] = pd.to_datetime(work["datetime"])
    work["symbol"] = code
    work = work[["dt", "symbol", "open", "close", "high", "low", "vol", "amount"]]
    return format_standard_kline(work, freq=Freq.D)


def scan_symbol(symbol: str, exchange: str, frame: pd.DataFrame) -> Hit | None:
    if len(frame) < MIN_BARS:
        return None
    code = f"{symbol}.{'SH' if exchange == 'SSE' else 'SZ'}"
    bars = to_bars(frame, code)
    if len(bars) < MIN_BARS:
        return None

    c = CZSC(bars)
    text = signal_text(call_signal(SIGNAL, c, {"di": 1}))
    last = bars[-1]
    last_bi = c.bi_list[-1] if c.bi_list else None
    bi_dir = str(last_bi.direction) if last_bi else ""
    bi_low = float(last_bi.low) if last_bi else float("nan")
    bi_n = len(c.bi_list)

    if is_first_buy(text):
        return Hit(
            symbol=symbol,
            exchange=exchange,
            status="当前一买",
            signal=text,
            close=float(last.close),
            last_dt=last.dt,
            bi_n=bi_n,
            bi_dir=bi_dir,
            bi_low=bi_low,
            near_low=None,
            chg_from_low=None,
        )

    # 一买附近：回看近几天，截断末尾 K 线再判
    if "向下" not in bi_dir and "Down" not in bi_dir:
        return None

    for drop in range(1, NEAR_DAYS + 1):
        if len(bars) - drop < MIN_BARS:
            break
        older = CZSC(bars[:-drop])
        older_text = signal_text(call_signal(SIGNAL, older, {"di": 1}))
        if not is_first_buy(older_text):
            continue
        window = frame.iloc[-(drop + 1) :]
        near_low = float(window["low"].min())
        close = float(last.close)
        if near_low <= 0:
            continue
        chg = close / near_low - 1.0
        if chg <= NEAR_PCT:
            return Hit(
                symbol=symbol,
                exchange=exchange,
                status=f"一买附近({drop}日内)",
                signal=older_text,
                close=close,
                last_dt=last.dt,
                bi_n=bi_n,
                bi_dir=bi_dir,
                bi_low=bi_low,
                near_low=near_low,
                chg_from_low=chg,
            )
        break
    return None


def main() -> int:
    began = time.perf_counter()
    print(f"{datetime.now():%H:%M:%S} 读取日线 …", flush=True)
    data = load_daily()
    groups = list(data.groupby(["symbol", "exchange"], sort=False))
    print(
        f"{datetime.now():%H:%M:%S} 标的 {len(groups)}，行 {len(data)}，"
        f"信号 {SIGNAL}，近 {NEAR_DAYS} 日 / {NEAR_PCT:.0%} 内算附近",
        flush=True,
    )

    hits: list[Hit] = []
    errors = 0
    for index, ((symbol, exchange), part) in enumerate(groups, start=1):
        try:
            hit = scan_symbol(str(symbol), str(exchange), part)
        except Exception as exc:  # noqa: BLE001
            errors += 1
            if errors <= 5:
                print(f"  跳过 {symbol}.{exchange}：{type(exc).__name__}: {exc}", flush=True)
            continue
        if hit:
            hits.append(hit)
            print(
                f"  {hit.status}  {hit.symbol}.{hit.exchange}  "
                f"close={hit.close:.2f}  {hit.signal}  last={hit.last_dt:%Y-%m-%d}",
                flush=True,
            )
        if index % 500 == 0 or index == len(groups):
            elapsed = time.perf_counter() - began
            print(
                f"{datetime.now():%H:%M:%S} 进度 {index}/{len(groups)}  "
                f"命中 {len(hits)}  失败 {errors}  {elapsed:.0f}s",
                flush=True,
            )

    hits.sort(key=lambda h: (0 if h.status == "当前一买" else 1, h.symbol, h.exchange))
    out = Path(r"D:\Data\QT\czsc_first_buy_scan.csv")
    rows = [
        {
            "symbol": h.symbol,
            "exchange": h.exchange,
            "vt_symbol": f"{h.symbol}.{h.exchange}",
            "status": h.status,
            "signal": h.signal,
            "close": h.close,
            "last_dt": h.last_dt,
            "bi_n": h.bi_n,
            "bi_dir": h.bi_dir,
            "bi_low": h.bi_low,
            "near_low": h.near_low,
            "chg_from_low": h.chg_from_low,
        }
        for h in hits
    ]
    pd.DataFrame(rows).to_csv(out, index=False, encoding="utf-8-sig")
    print(
        f"{datetime.now():%H:%M:%S} 完成：命中 {len(hits)} "
        f"（当前一买 {sum(1 for h in hits if h.status == '当前一买')}，"
        f"附近 {sum(1 for h in hits if h.status != '当前一买')}），"
        f"失败 {errors}，耗时 {time.perf_counter() - began:.0f}s",
        flush=True,
    )
    print(f"结果：{out}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
