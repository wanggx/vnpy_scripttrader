"""下载近 N 个交易日（不含今天）沪深 A 股 L1 tick，按天写本地 parquet。

不经过 vnpy_datamanager。依赖大 QMT / xtdata：
  download_history_data2(period=tick) → get_market_data_ex → to_parquet

目录：
  D:\\Data\\QT\\ticks\\YYYYMMDD\\000001.SZ.parquet
  D:\\Data\\QT\\ticks\\_download_tick.log

已存在且非空的文件会跳过，可中断后续跑。
"""

from __future__ import annotations

import argparse
import sys
import time
import traceback
from datetime import datetime
from pathlib import Path

import pandas as pd
from xtquant import xtdata

DEFAULT_ROOT = Path(r"D:\Data\QT\ticks")
BATCH_SIZE = 40
DEFAULT_DAYS = 5

# 运行期由 main 设置，供 log / parquet_path 使用
ROOT = DEFAULT_ROOT
LOG_PATH = DEFAULT_ROOT / "_download_tick.log"


def configure_root(root: Path) -> None:
    global ROOT, LOG_PATH
    ROOT = root
    LOG_PATH = root / "_download_tick.log"
    ROOT.mkdir(parents=True, exist_ok=True)


def log(msg: str) -> None:
    line = f"{datetime.now():%Y-%m-%d %H:%M:%S} {msg}"
    print(line, flush=True)
    ROOT.mkdir(parents=True, exist_ok=True)
    with LOG_PATH.open("a", encoding="utf-8") as fh:
        fh.write(line + "\n")


def trading_dates_ex_today(n: int) -> list[str]:
    today = datetime.now().strftime("%Y%m%d")
    raw = xtdata.get_trading_dates("SH", "20250101", today) or []
    dates: list[str] = []
    for item in raw:
        if isinstance(item, (int, float)):
            dates.append(datetime.fromtimestamp(float(item) / 1000.0).strftime("%Y%m%d"))
        else:
            dates.append(str(item).replace("-", "")[:8])
    dates = [d for d in dates if d and d < today]
    if len(dates) < n:
        raise RuntimeError(f"交易日不足 {n} 天: {dates}")
    return dates[-n:]


def universe() -> list[str]:
    codes = list(xtdata.get_stock_list_in_sector("沪深A股") or [])
    codes = [c for c in codes if c.endswith((".SH", ".SZ"))]
    codes.sort()
    if not codes:
        raise RuntimeError("沪深A股板块为空")
    return codes


def parquet_path(day: str, code: str) -> Path:
    return ROOT / day / f"{code}.parquet"


def already_done(path: Path) -> bool:
    return path.exists() and path.stat().st_size > 0


def download_batch(codes: list[str], day: str) -> None:
    try:
        xtdata.download_history_data2(codes, "tick", day, day)
    except TypeError:
        xtdata.download_history_data2(codes, "tick", day, day)


def read_batch(codes: list[str], day: str) -> dict[str, pd.DataFrame]:
    data = xtdata.get_market_data_ex(
        [],
        codes,
        period="tick",
        start_time=day,
        end_time=day,
        count=-1,
        subscribe=False,
    )
    return data or {}


def write_day(day: str, codes: list[str]) -> tuple[int, int, int]:
    """返回 (wrote, skipped, empty)."""
    day_dir = ROOT / day
    day_dir.mkdir(parents=True, exist_ok=True)
    pending = [c for c in codes if not already_done(parquet_path(day, c))]
    skipped = len(codes) - len(pending)
    wrote = 0
    empty = 0
    total_batches = (len(pending) + BATCH_SIZE - 1) // BATCH_SIZE
    for index in range(0, len(pending), BATCH_SIZE):
        batch = pending[index : index + BATCH_SIZE]
        batch_no = index // BATCH_SIZE + 1
        t0 = time.time()
        try:
            download_batch(batch, day)
            data = read_batch(batch, day)
        except Exception as exc:
            log(f"  batch {batch_no}/{total_batches} FAIL {type(exc).__name__}: {exc}")
            traceback.print_exc()
            # 单批失败时降到逐只，尽量不停整日
            for code in batch:
                try:
                    download_batch([code], day)
                    one = read_batch([code], day)
                    df = one.get(code)
                    path = parquet_path(day, code)
                    if df is None or getattr(df, "empty", True):
                        empty += 1
                        continue
                    df.to_parquet(path)
                    wrote += 1
                except Exception as one_exc:
                    log(f"    {code} FAIL {type(one_exc).__name__}: {one_exc}")
            continue

        for code in batch:
            path = parquet_path(day, code)
            df = data.get(code)
            if df is None or getattr(df, "empty", True):
                empty += 1
                continue
            df.to_parquet(path)
            wrote += 1
        log(
            f"  batch {batch_no}/{total_batches} "
            f"size={len(batch)} wrote_cum={wrote} empty_cum={empty} "
            f"{time.time() - t0:.1f}s"
        )
    return wrote, skipped, empty


def codes_from_existing_day() -> list[str]:
    """管道偶发不可用时，从已落盘目录反推标的池。"""
    if not ROOT.exists():
        return []
    best: list[str] = []
    for day_dir in ROOT.iterdir():
        if not day_dir.is_dir():
            continue
        codes = sorted(p.stem for p in day_dir.glob("*.parquet"))
        if len(codes) > len(best):
            best = codes
    return best


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="下载沪深A股历史 tick 到本地 parquet")
    parser.add_argument("--days", type=int, default=DEFAULT_DAYS, help="不含今天的近 N 个交易日")
    parser.add_argument(
        "--dates",
        type=str,
        default="",
        help="显式交易日，逗号分隔，如 20261201,20261202；指定后忽略 --days",
    )
    parser.add_argument("--root", type=str, default=str(DEFAULT_ROOT), help="输出根目录")
    args = parser.parse_args(argv)
    configure_root(Path(args.root))

    if args.dates.strip():
        days = [d.strip() for d in args.dates.split(",") if d.strip()]
    else:
        days = trading_dates_ex_today(args.days)
    try:
        codes = universe()
    except Exception as exc:
        log(f"universe() FAIL {type(exc).__name__}: {exc}; fallback to existing day files")
        codes = codes_from_existing_day()
    if not codes:
        raise RuntimeError("无法取得沪深A股标的列表")
    log(f"START days={days} universe={len(codes)} root={ROOT} batch={BATCH_SIZE}")

    t_all = time.time()
    for day in days:
        t_day = time.time()
        log(f"DAY {day} begin pending_check...")
        wrote, skipped, empty = write_day(day, codes)
        files = len(list((ROOT / day).glob("*.parquet"))) if (ROOT / day).exists() else 0
        log(
            f"DAY {day} done wrote={wrote} skipped={skipped} empty={empty} "
            f"files={files} elapsed={time.time() - t_day:.0f}s"
        )

    log(f"ALL done elapsed={time.time() - t_all:.0f}s")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception:
        log("FATAL\n" + traceback.format_exc())
        raise
