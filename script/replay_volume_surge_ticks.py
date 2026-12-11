"""全市场回放爆量上涨信号核心逻辑（不看监控名单、不下单、不跑情绪）。

对 ``D:\\Data\\QT\\ticks\\YYYYMMDD\\*.parquet`` 下每一个标的逐笔回放，用来检查
信号本身是否合理。名单过滤、委托、情绪属于实盘策略层，这里刻意不做。

本次回放参数（非策略默认）：
  volume_surge_ratio=25, volume_surge_count=200,
  volume_surge_gain_pct=0.015, volume_surge_gain_lookback=30,
  MIN_VOLUME_SAMPLES=5；连续竞价 09:30 起才判定。

输出（每天一个文件，信号时刻精确到秒）：
  D:\\Data\\QT\\volume_surge_hits\\YYYYMMDD.csv
  D:\\Data\\QT\\volume_surge_hits\\_replay.log
"""

from __future__ import annotations

import argparse
import time
from collections import deque
from datetime import datetime
from pathlib import Path
from statistics import median

import pandas as pd

ROOT = Path(r"D:\Data\QT\ticks")
OUT = Path(r"D:\Data\QT\volume_surge_hits")
LOG = OUT / "_replay.log"

RATIO = 25.0
VOL_COUNT = 200
GAIN_PCT = 0.015
LOOKBACK = 30
MIN_SAMPLES = 5
OPEN_HHMMSS = 93000  # 09:30:00


def log(msg: str) -> None:
    line = f"{datetime.now():%Y-%m-%d %H:%M:%S} {msg}"
    print(line, flush=True)
    LOG.parent.mkdir(parents=True, exist_ok=True)
    with LOG.open("a", encoding="utf-8") as fh:
        fh.write(line + "\n")


def normalize_stamp(stamp, day: str) -> str:
    """归一成 YYYYMMDDHHMMSS（14 位，秒级）。"""
    text = str(stamp).split(".")[0]
    if len(text) >= 14 and text[:8].isdigit():
        return text[:14]
    if len(text) == 6 and text.isdigit():
        return f"{day}{text}"
    return ""


def stamp_to_hhmmss(stamp14: str) -> int:
    if len(stamp14) < 14:
        return 0
    return int(stamp14[8:14])


def format_signal_time(stamp14: str) -> str:
    """YYYYMMDDHHMMSS -> YYYY-MM-DD HH:MM:SS"""
    return (
        f"{stamp14[0:4]}-{stamp14[4:6]}-{stamp14[6:8]} "
        f"{stamp14[8:10]}:{stamp14[10:12]}:{stamp14[12:14]}"
    )


def replay_file(
    path: Path, day: str, ratio: float, gain_pct: float, vol_count: int
) -> list[dict]:
    code = path.stem  # 000001.SZ
    try:
        df = pd.read_parquet(path, columns=["lastPrice", "volume"])
    except Exception:
        df = pd.read_parquet(path)
    if df.empty:
        return []

    if "time" in df.columns and (
        isinstance(df.index, pd.RangeIndex) or str(df.index.dtype).startswith("int")
    ):
        stamps_raw = [
            datetime.fromtimestamp(float(t) / 1000.0).strftime("%Y%m%d%H%M%S")
            for t in df["time"].tolist()
        ]
    else:
        stamps_raw = [str(x) for x in df.index.tolist()]

    prices = df["lastPrice"].astype(float).tolist()
    volumes = df["volume"].astype(float).tolist()
    keep_vol = max(int(vol_count), 1)

    vol_win: deque[float] = deque()
    price_win: deque[float] = deque()
    prev_price = 0.0
    prev_cum: float | None = None
    hits: list[dict] = []

    for stamp_raw, price, cum in zip(stamps_raw, prices, volumes):
        stamp14 = normalize_stamp(stamp_raw, day)
        hhmmss = stamp_to_hhmmss(stamp14) if stamp14 else 0
        if prev_cum is None:
            prev_cum = cum
            continue
        last_volume = max(cum - prev_cum, 0.0)
        prev_cum = cum
        if last_volume <= 0 or price <= 0:
            continue

        baseline = list(vol_win)
        old_price = prev_price
        vol_win.append(last_volume)
        while len(vol_win) > keep_vol:
            vol_win.popleft()
        price_win.append(price)
        while len(price_win) > LOOKBACK:
            price_win.popleft()
        prev_price = price

        # 09:30 前只累计窗口，不发信号
        if not stamp14 or hhmmss < OPEN_HHMMSS:
            continue
        if old_price <= 0 or price <= old_price:
            continue
        if len(price_win) < LOOKBACK:
            continue
        low_price = min(price_win)
        if low_price <= 0:
            continue
        gain = (price - low_price) / low_price
        if gain < gain_pct:
            continue
        if len(baseline) < MIN_SAMPLES:
            continue
        typical = float(median(baseline))
        if typical <= 0 or last_volume < typical * ratio:
            continue
        hits.append(
            {
                "trade_date": f"{day[0:4]}-{day[4:6]}-{day[6:8]}",
                "signal_time": format_signal_time(stamp14),
                "code": code,
                "price": round(price, 4),
                "low_ref": round(low_price, 4),
                "gain_pct": round(gain * 100, 3),
                "last_volume": int(round(last_volume, 0)),
                "median_volume": round(typical, 1),
                "vol_ratio": round(last_volume / typical, 2),
            }
        )
    return hits


def load_names(codes: list[str]) -> dict[str, str]:
    names: dict[str, str] = {}
    try:
        from xtquant import xtdata
    except Exception:
        return names
    for i, code in enumerate(codes):
        try:
            detail = xtdata.get_instrument_detail(code) or {}
            names[code] = str(detail.get("InstrumentName") or "")
        except Exception:
            names[code] = ""
        if (i + 1) % 500 == 0:
            log(f"  names {i + 1}/{len(codes)}")
    return names


def write_day_csv(
    day: str, hits: list[dict], out_dir: Path, skip_names: bool = False
) -> Path:
    out_path = out_dir / f"{day}.csv"
    if not hits:
        # 仍写空表头，方便确认当天已跑完
        cols = [
            "trade_date",
            "signal_time",
            "code",
            "name",
            "price",
            "low_ref",
            "gain_pct",
            "last_volume",
            "median_volume",
            "vol_ratio",
        ]
        pd.DataFrame(columns=cols).to_csv(out_path, index=False, encoding="utf-8-sig")
        return out_path

    df = pd.DataFrame(hits)
    df = df.sort_values(["signal_time", "code"]).reset_index(drop=True)
    if skip_names:
        df.insert(3, "name", "")
    else:
        codes = sorted(df["code"].unique().tolist())
        names = load_names(codes)
        df.insert(3, "name", df["code"].map(lambda c: names.get(c, "")))
    df.to_csv(out_path, index=False, encoding="utf-8-sig")
    return out_path


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--days",
        default="",
        help="逗号分隔交易日；默认扫描 ticks 下全部日期目录",
    )
    parser.add_argument("--limit", type=int, default=0, help="每日期最多处理 N 个文件（试跑）")
    parser.add_argument("--ratio", type=float, default=RATIO, help="放量倍数，默认 15")
    parser.add_argument(
        "--gain",
        type=float,
        default=GAIN_PCT,
        help="相对近 lookback 最低价涨幅门槛，默认 0.015（1.5%%）",
    )
    parser.add_argument(
        "--out",
        type=str,
        default=str(OUT),
        help="结果目录，每天一个 YYYYMMDD.csv",
    )
    parser.add_argument(
        "--count",
        type=int,
        default=VOL_COUNT,
        help="量中位数窗口笔数，默认 200（约 10 分钟）",
    )
    parser.add_argument(
        "--skip-names",
        action="store_true",
        help="不解析标的名称（对比实验更快）",
    )
    args = parser.parse_args()
    ratio = float(args.ratio)
    gain_pct = float(args.gain)
    vol_count = int(args.count)
    out_dir = Path(args.out)

    global LOG
    LOG = out_dir / "_replay.log"
    out_dir.mkdir(parents=True, exist_ok=True)

    if args.days.strip():
        days = [d.strip() for d in args.days.split(",") if d.strip()]
    else:
        days = sorted(p.name for p in ROOT.iterdir() if p.is_dir() and p.name.isdigit())

    log(
        f"START days={days} ratio={ratio} count={vol_count} "
        f"gain={gain_pct} lookback={LOOKBACK} root={ROOT} out={out_dir}"
    )
    t0 = time.time()
    summary: dict[str, int] = {}

    for day in days:
        day_dir = ROOT / day
        files = sorted(day_dir.glob("*.parquet"))
        if args.limit:
            files = files[: args.limit]
        log(f"DAY {day} files={len(files)}")
        day_hits: list[dict] = []
        for i, path in enumerate(files, 1):
            hits = replay_file(path, day, ratio, gain_pct, vol_count)
            if hits:
                day_hits.extend(hits)
            if i % 500 == 0 or i == len(files):
                log(f"  {day} {i}/{len(files)} hits={len(day_hits)}")
        out_path = write_day_csv(day, day_hits, out_dir, skip_names=args.skip_names)
        summary[day] = len(day_hits)
        log(f"DAY {day} done hits={len(day_hits)} -> {out_path}")

    log(f"ALL done elapsed={time.time() - t0:.0f}s summary={summary}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
