"""三组爆量信号原始结果按天去重：同一标的近 5 分钟只留最早一条。

原始目录（不改动）：
  D:\\Data\\QT\\volume_surge_hits              # gain=2%
  D:\\Data\\QT\\volume_surge_hits_gain1pct     # gain=1%
  D:\\Data\\QT\\volume_surge_hits_gain1p5pct  # gain=1.5%

输出：
  D:\\Data\\QT\\volume_surge_hits_dedup5m\\
    gain2pct\\YYYYMMDD.csv
    gain1pct\\YYYYMMDD.csv
    gain1p5pct\\YYYYMMDD.csv
"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pandas as pd

OUT_ROOT = Path(r"D:\Data\QT\volume_surge_hits_dedup5m")
WINDOW = timedelta(minutes=5)

SOURCES = [
    (Path(r"D:\Data\QT\volume_surge_hits"), "gain2pct"),
    (Path(r"D:\Data\QT\volume_surge_hits_gain1pct"), "gain1pct"),
    (Path(r"D:\Data\QT\volume_surge_hits_gain1p5pct"), "gain1p5pct"),
]


def dedup_day(df: pd.DataFrame) -> pd.DataFrame:
    """同一 code：按 signal_time 升序，保留一条后抑制其后 5 分钟内的信号。"""
    if df.empty:
        return df
    work = df.copy()
    work["signal_time"] = pd.to_datetime(work["signal_time"])
    work = work.sort_values(["code", "signal_time", "vol_ratio"], kind="mergesort")
    kept_rows: list[pd.Series] = []
    last_kept: dict[str, pd.Timestamp] = {}
    for _, row in work.iterrows():
        code = str(row["code"])
        ts = row["signal_time"]
        prev = last_kept.get(code)
        if prev is not None and ts - prev < WINDOW:
            continue
        last_kept[code] = ts
        kept_rows.append(row)
    if not kept_rows:
        return work.iloc[0:0].copy()
    out = pd.DataFrame(kept_rows)
    out["signal_time"] = out["signal_time"].dt.strftime("%Y-%m-%d %H:%M:%S")
    return out.reset_index(drop=True)


def main() -> int:
    OUT_ROOT.mkdir(parents=True, exist_ok=True)
    summary: dict[str, dict[str, tuple[int, int]]] = {}
    for src, name in SOURCES:
        dst = OUT_ROOT / name
        dst.mkdir(parents=True, exist_ok=True)
        summary[name] = {}
        files = sorted(src.glob("????????.csv"))
        print(f"{name}: {len(files)} day files from {src}")
        for path in files:
            df = pd.read_csv(path, dtype={"code": str})
            before = len(df)
            deduped = dedup_day(df)
            after = len(deduped)
            out_path = dst / path.name
            deduped.to_csv(out_path, index=False, encoding="utf-8-sig")
            summary[name][path.stem] = (before, after)
            print(f"  {path.name}: {before} -> {after}")
    print("\n=== summary raw -> dedup5m ===")
    for name, days in summary.items():
        total_b = sum(b for b, _ in days.values())
        total_a = sum(a for _, a in days.values())
        print(f"{name}: {total_b} -> {total_a}")
    print(f"wrote under {OUT_ROOT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
