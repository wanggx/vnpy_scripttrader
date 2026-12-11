"""量中位数窗口对比：gain=1.5%，ratio=15，count=100/200/400（约5/10/20分钟）。

目录：
  D:\\Data\\QT\\volume_surge_count_compare\\
    raw\\count100|200|400\\
    dedup5m\\count100|200|400\\
    _buy_point_analysis\\
"""

from __future__ import annotations

import shutil
import subprocess
from datetime import timedelta
from pathlib import Path

import pandas as pd

PY = r"D:\veighna_studio\python.exe"
REPLAY = Path(r"d:\QT\vnpy_scripttrader\script\replay_volume_surge_ticks.py")
ROOT = Path(r"D:\Data\QT\volume_surge_count_compare")
RAW = ROOT / "raw"
DEDUP = ROOT / "dedup5m"
ANALYSIS = ROOT / "_buy_point_analysis"
TICK_ROOT = Path(r"D:\Data\QT\ticks")
# 已有同参结果可复用，省一轮全市场回放
EXISTING_COUNT200 = Path(r"D:\Data\QT\volume_surge_ratio_compare\raw\ratio15")

GAIN = 0.015
RATIO = 15.0
COUNTS = (100, 200, 400)  # ~5min / 10min / 20min
WINDOW = timedelta(minutes=5)
WINDOWS_MIN = (5, 15, 30, 60)


def run_replays() -> None:
    RAW.mkdir(parents=True, exist_ok=True)
    for count in COUNTS:
        out = RAW / f"count{count}"
        if count == 200 and EXISTING_COUNT200.exists():
            if out.exists():
                shutil.rmtree(out)
            shutil.copytree(EXISTING_COUNT200, out)
            # 去掉旧日志名干扰
            print(f"reuse {EXISTING_COUNT200} -> {out}", flush=True)
            continue
        out.mkdir(parents=True, exist_ok=True)
        print(f"\n===== REPLAY count={count} (~{count*3/60:.0f}min) =====", flush=True)
        cmd = [
            PY,
            str(REPLAY),
            "--gain",
            str(GAIN),
            "--ratio",
            str(RATIO),
            "--count",
            str(count),
            "--out",
            str(out),
            "--skip-names",
        ]
        subprocess.run(cmd, check=True)


def dedup_day(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    work = df.copy()
    work["signal_time"] = pd.to_datetime(work["signal_time"])
    work = work.sort_values(["code", "signal_time", "vol_ratio"], kind="mergesort")
    kept: list[pd.Series] = []
    last_kept: dict[str, pd.Timestamp] = {}
    for _, row in work.iterrows():
        code = str(row["code"])
        ts = row["signal_time"]
        prev = last_kept.get(code)
        if prev is not None and ts - prev < WINDOW:
            continue
        last_kept[code] = ts
        kept.append(row)
    if not kept:
        return work.iloc[0:0].copy()
    out = pd.DataFrame(kept)
    out["signal_time"] = out["signal_time"].dt.strftime("%Y-%m-%d %H:%M:%S")
    return out.reset_index(drop=True)


def run_dedup() -> None:
    DEDUP.mkdir(parents=True, exist_ok=True)
    for count in COUNTS:
        src = RAW / f"count{count}"
        dst = DEDUP / f"count{count}"
        dst.mkdir(parents=True, exist_ok=True)
        total_b = total_a = 0
        for path in sorted(src.glob("????????.csv")):
            df = pd.read_csv(path, dtype={"code": str})
            before = len(df)
            out = dedup_day(df)
            after = len(out)
            out.to_csv(dst / path.name, index=False, encoding="utf-8-sig")
            total_b += before
            total_a += after
            print(f"dedup count{count} {path.name}: {before} -> {after}", flush=True)
        print(f"dedup count{count} TOTAL: {total_b} -> {total_a}", flush=True)


def load_group(name: str, path: Path) -> pd.DataFrame:
    frames = [pd.read_csv(f, dtype={"code": str}) for f in sorted(path.glob("????????.csv"))]
    out = pd.concat(frames, ignore_index=True)
    out["group"] = name
    out["signal_time"] = pd.to_datetime(out["signal_time"])
    out["day"] = out["signal_time"].dt.strftime("%Y%m%d")
    return out


def load_ticks(day: str, code: str) -> pd.DataFrame | None:
    path = TICK_ROOT / day / f"{code}.parquet"
    if not path.exists():
        return None
    df = pd.read_parquet(path, columns=["lastPrice"])
    stamps = [str(x).split(".")[0][:14] for x in df.index.tolist()]
    ts = pd.to_datetime(stamps, format="%Y%m%d%H%M%S", errors="coerce")
    out = pd.DataFrame({"ts": ts, "price": df["lastPrice"].astype(float).values})
    out = out.dropna()
    out = out[out["price"] > 0]
    return out.reset_index(drop=True)


def forward_stats(ticks: pd.DataFrame, signal_ts: pd.Timestamp, entry: float) -> dict:
    after = ticks[ticks["ts"] >= signal_ts]
    if after.empty or entry <= 0:
        return {}
    result = {
        "ret_eod": (float(after["price"].iloc[-1]) - entry) / entry,
        "mfe_eod": (float(after["price"].max()) - entry) / entry,
        "mae_eod": (float(after["price"].min()) - entry) / entry,
    }
    for minutes in WINDOWS_MIN:
        end = signal_ts + pd.Timedelta(minutes=minutes)
        win = after[after["ts"] <= end]
        if win.empty:
            continue
        result[f"ret_{minutes}m"] = (float(win["price"].iloc[-1]) - entry) / entry
        result[f"mfe_{minutes}m"] = (float(win["price"].max()) - entry) / entry
        result[f"mae_{minutes}m"] = (float(win["price"].min()) - entry) / entry
    return result


def enrich(group_df: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for (day, code), g in group_df.groupby(["day", "code"], sort=False):
        ticks = load_ticks(day, code)
        if ticks is None or ticks.empty:
            continue
        for _, sig in g.iterrows():
            stats = forward_stats(ticks, sig["signal_time"], float(sig["price"]))
            if not stats:
                continue
            rec = sig.to_dict()
            rec.update(stats)
            rows.append(rec)
    return pd.DataFrame(rows)


def summarize(df: pd.DataFrame, name: str) -> dict:
    def avg(col: str) -> float:
        return float(df[col].mean() * 100) if col in df.columns else float("nan")

    def win(col: str) -> float:
        if col not in df.columns:
            return float("nan")
        s = df[col].dropna()
        return float((s > 0).mean() * 100) if len(s) else float("nan")

    return {
        "group": name,
        "signals": len(df),
        "symbols": int(df["code"].nunique()),
        "ret_15m_avg": avg("ret_15m"),
        "ret_30m_avg": avg("ret_30m"),
        "ret_60m_avg": avg("ret_60m"),
        "ret_eod_avg": avg("ret_eod"),
        "mfe_30m_avg": avg("mfe_30m"),
        "mae_30m_avg": avg("mae_30m"),
        "win_15m": win("ret_15m"),
        "win_30m": win("ret_30m"),
        "win_eod": win("ret_eod"),
    }


def run_analysis() -> None:
    ANALYSIS.mkdir(parents=True, exist_ok=True)
    summaries = []
    for count in COUNTS:
        name = f"count{count}"
        print(f"\nanalyze {name}...", flush=True)
        raw = load_group(name, DEDUP / name)
        df = enrich(raw)
        df.to_csv(ANALYSIS / f"{name}_enriched.csv", index=False, encoding="utf-8-sig")
        s = summarize(df, name)
        summaries.append(s)
        print(s, flush=True)
    summary_df = pd.DataFrame(summaries)
    summary_df.to_csv(ANALYSIS / "summary_by_count.csv", index=False, encoding="utf-8-sig")
    print("\n=== summary ===", flush=True)
    print(summary_df.to_string(index=False), flush=True)


def main() -> int:
    ROOT.mkdir(parents=True, exist_ok=True)
    run_replays()
    run_dedup()
    run_analysis()
    print(f"\nALL PIPELINE done under {ROOT}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
