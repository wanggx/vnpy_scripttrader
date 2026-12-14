"""600897 日线一买图解：笔 + 线段（线段叠到 HTML 主图）。"""

from __future__ import annotations

import sys
from dataclasses import dataclass
from pathlib import Path

import duckdb
import pandas as pd

_CZSC_ROOT = next(
    (p for p in (Path(r"D:\QT\vnpy_czsc"), Path(r"D:\QT\czsc")) if p.is_dir()),
    Path(r"D:\QT\vnpy_czsc"),
)
for path in (_CZSC_ROOT / "_py", _CZSC_ROOT):
    text = str(path)
    if text not in sys.path:
        sys.path.insert(0, text)

from czsc import Freq, format_standard_kline
from czsc._native import CZSC, call_signal
from czsc.traders import generate_czsc_signals
from czsc.utils.plotting.lightweight import _data, _html_renderer, _theme


@dataclass
class XD:
    direction: str
    sdt: object
    edt: object
    high: float
    low: float
    start_bi: int
    end_bi: int


def _is_down(bi) -> bool:
    text = str(bi.direction)
    return "向下" in text or "Down" in text


def _bi_power(bi) -> float:
    value = getattr(bi, "power_price", None)
    if value is None:
        value = getattr(bi, "power", 0.0)
    return float(value)


def extract_xd(bis: list) -> list[XD]:
    """从笔序列提取线段（特征序列分型）。"""
    if len(bis) < 3:
        return []

    xds: list[XD] = []
    i = 0
    while i < len(bis) - 2:
        up = not _is_down(bis[i])
        feats: list[tuple[int, object]] = []
        j = i
        while j < len(bis):
            bi = bis[j]
            if _is_down(bi) != up:
                feats.append((j, bi))
            if len(feats) >= 3:
                a_i, a = feats[-3]
                b_i, b = feats[-2]
                c_i, c = feats[-1]
                if up:
                    if b.high >= a.high and b.high >= c.high:
                        xd = XD(
                            direction="向上",
                            sdt=bis[i].sdt,
                            edt=b.edt,
                            high=b.high,
                            low=min(x.low for x in bis[i : b_i + 1]),
                            start_bi=i,
                            end_bi=b_i,
                        )
                        if b_i - 1 >= i and not _is_down(bis[b_i - 1]):
                            xd.edt = bis[b_i - 1].edt
                            xd.high = bis[b_i - 1].high
                            xd.end_bi = b_i - 1
                        xds.append(xd)
                        i = xd.end_bi
                        break
                else:
                    if b.low <= a.low and b.low <= c.low:
                        xd = XD(
                            direction="向下",
                            sdt=bis[i].sdt,
                            edt=b.edt,
                            high=max(x.high for x in bis[i : b_i + 1]),
                            low=b.low,
                            start_bi=i,
                            end_bi=b_i,
                        )
                        if b_i - 1 >= i and _is_down(bis[b_i - 1]):
                            xd.edt = bis[b_i - 1].edt
                            xd.low = bis[b_i - 1].low
                            xd.end_bi = b_i - 1
                        xds.append(xd)
                        i = xd.end_bi
                        break
            j += 1
        else:
            last = bis[-1]
            xds.append(
                XD(
                    direction="向上" if up else "向下",
                    sdt=bis[i].sdt,
                    edt=last.edt,
                    high=max(x.high for x in bis[i:]),
                    low=min(x.low for x in bis[i:]),
                    start_bi=i,
                    end_bi=len(bis) - 1,
                )
            )
            break
        i += 1
        if i >= len(bis) - 1:
            break
    return xds


def xd_to_line(xds: list[XD]) -> list[dict]:
    """线段端点折线：向上 low→high，向下 high→low；段间同价衔接。"""
    pts: list[dict] = []
    for xd in xds:
        t0 = _data._ts(xd.sdt)
        t1 = _data._ts(xd.edt)
        if xd.direction == "向上":
            a, b = float(xd.low), float(xd.high)
        else:
            a, b = float(xd.high), float(xd.low)
        if pts and pts[-1]["time"] == t0 and pts[-1]["value"] == a:
            pass
        else:
            pts.append({"time": t0, "value": a})
        pts.append({"time": t1, "value": b})
    # 同 time 去重保留后者，再按时间排序（线段理论上已有序）
    dedup: dict[int, dict] = {}
    for p in pts:
        dedup[p["time"]] = p
    return sorted(dedup.values(), key=lambda p: p["time"])


def main() -> None:
    df = duckdb.connect().execute(
        """
        SELECT datetime, open_price AS open, high_price AS high, low_price AS low,
               close_price AS close, volume AS vol, turnover AS amount
        FROM read_parquet(
            'D:/Data/QT/market_lake/bars/interval=d/date=*/data.parquet',
            hive_partitioning=true
        )
        WHERE symbol = '600897' AND exchange = 'SSE'
        ORDER BY datetime
        """
    ).fetchdf()
    print("rows", len(df), "range", df.datetime.min(), df.datetime.max())

    work = df.copy()
    work["dt"] = pd.to_datetime(work["datetime"])
    work["symbol"] = "600897.SH"
    bars = format_standard_kline(
        work[["dt", "symbol", "open", "close", "high", "low", "vol", "amount"]],
        freq=Freq.D,
    )
    c = CZSC(bars)
    sig = call_signal("cxt_first_buy_V221126", c, {"di": 1})
    print("signal", sig)
    print("close", bars[-1].close, "last_bar", bars[-1].dt)

    text = str(sig[0])
    pen = next((n for n in (21, 19, 17, 15, 13, 11, 9, 7, 5) if f"{n}笔" in text), None)
    print("matched_pen", pen)
    assert pen is not None
    bis = list(c.bi_list[-pen:])

    print("--- bis ---")
    for i, b in enumerate(bis):
        print(
            f"{i:02d} {b.direction} {b.sdt:%Y-%m-%d}->{b.edt:%Y-%m-%d} "
            f"H={b.high:.2f} L={b.low:.2f} power={_bi_power(b):.2f} len={b.length}"
        )

    xds = extract_xd(list(c.bi_list))
    print("--- xds (all) ---")
    for i, xd in enumerate(xds):
        print(
            f"{i:02d} {xd.direction} {xd.sdt} -> {xd.edt} "
            f"H={xd.high:.2f} L={xd.low:.2f} bi[{xd.start_bi}:{xd.end_bi}]"
        )

    cfg = [{"name": "cxt_first_buy_V221126", "freq": "日线", "di": 1}]
    hist = generate_czsc_signals(bars, cfg, df=True, init_n=200, sdt="2026-09-01")
    col = "日线_D1B_BUY1V221126"
    hist["dt"] = pd.to_datetime(hist["dt"])
    hist["is_buy"] = hist[col].astype(str).str.contains("一买") & ~hist[col].astype(str).str.contains("其他")
    buys = hist[hist["is_buy"]]
    print("--- buy signal days ---")
    print(buys[["dt", "close", col]].head(5).to_string(index=False))
    print("...")
    print(buys[["dt", "close", col]].tail(5).to_string(index=False))
    if len(buys):
        print("first_buy_day", buys.iloc[0]["dt"])

    last = c.bi_list[-1]
    print("last_bi", last.direction, last.sdt, "->", last.edt, "low", last.low)

    # 主图：笔 + 线段
    payload = _data.build_from_czsc(
        c,
        theme=_theme.get_theme("light"),
        show_sma=(5, 20),
        tail_bars=300,
        title="600897.SH 日线 · 笔(蓝) + 线段(红粗) · 一买结构",
    )
    xd_line = xd_to_line(xds)
    if payload.panes and payload.panes[0].main.candles:
        cutoff = payload.panes[0].main.candles[0]["time"]
        xd_line = [p for p in xd_line if p["time"] >= cutoff]
    payload.panes[0].main.xd_line = xd_line  # type: ignore[assignment]
    print("xd_line points", len(xd_line))
    for p in xd_line:
        print(" ", p)

    out = Path(r"D:\Data\QT\600897_czsc_first_buy.html")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(_html_renderer.render(payload), encoding="utf-8")
    print("plot", out)


if __name__ == "__main__":
    main()
