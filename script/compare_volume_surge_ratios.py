"""放量倍数对比：gain=1.5%，ratio=15/20/25/30。

目录：
  D:\\Data\\QT\\volume_surge_ratio_compare\\
    raw\\ratio15|20|25|30\\YYYYMMDD.csv
    dedup5m\\ratio15|20|25|30\\YYYYMMDD.csv
    _buy_point_analysis\\
"""

from __future__ import annotations

import subprocess
import sys
from datetime import timedelta
from pathlib import Path

import numpy as np
import pandas as pd

PY = r"D:\veighna_studio\python.exe"
REPLAY = Path(r"d:\QT\vnpy_scripttrader\script\replay_volume_surge_ticks.py")
ROOT = Path(r"D:\Data\QT\volume_surge_ratio_compare")
RAW = ROOT / "raw"
DEDUP = ROOT / "dedup5m"
ANALYSIS = ROOT / "_buy_point_analysis"
TICK_ROOT = Path(r"D:\Data\QT\ticks")

GAIN = 0.015
RATIOS = (15, 20, 25, 30)
WINDOW = timedelta(minutes=5)
WINDOWS_MIN = (5, 15, 30, 60)


def run_replays() -> None:
    RAW.mkdir(parents=True, exist_ok=True)
    for ratio in RATIOS:
        out = RAW / f"ratio{ratio}"
        out.mkdir(parents=True, exist_ok=True)
        print(f"\n===== REPLAY ratio={ratio} gain={GAIN} -> {out} =====", flush=True)
        cmd = [
            PY,
            str(REPLAY),
            "--gain",
            str(GAIN),
            "--ratio",
            str(ratio),
            "--out",
            str(out),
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
    for ratio in RATIOS:
        src = RAW / f"ratio{ratio}"
        dst = DEDUP / f"ratio{ratio}"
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
            print(f"dedup ratio{ratio} {path.name}: {before} -> {after}", flush=True)
        print(f"dedup ratio{ratio} TOTAL: {total_b} -> {total_a}", flush=True)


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
        "ret_5m_avg": avg("ret_5m"),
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


def overlap_compare(frames: dict[str, pd.DataFrame]) -> None:
    """四档交集上的入场早晚/贵贱与前瞻收益。"""
    names = [f"ratio{r}" for r in RATIOS]
    firsts = {}
    for name, df in frames.items():
        f = (
            df.sort_values("signal_time")
            .groupby(["day", "code"], as_index=False)
            .first()[["day", "code", "signal_time", "price", "ret_30m", "ret_eod"]]
            .rename(
                columns={
                    "signal_time": f"t_{name}",
                    "price": f"px_{name}",
                    "ret_30m": f"ret30_{name}",
                    "ret_eod": f"reteod_{name}",
                }
            )
        )
        firsts[name] = f
    merged = firsts[names[0]]
    for name in names[1:]:
        merged = merged.merge(firsts[name], on=["day", "code"], how="inner")
    print(f"overlap all-four symbol-days: {len(merged)}", flush=True)
    if merged.empty:
        return
    # pairwise vs ratio20 as baseline and ranking by mean ret
    for name in names:
        print(
            f"overlap mean ret30 {name}: {merged[f'ret30_{name}'].mean()*100:.3f}%  "
            f"reteod: {merged[f'reteod_{name}'].mean()*100:.3f}%",
            flush=True,
        )
    # earlier/cheaper vs next higher ratio
    pairs = [("ratio15", "ratio20"), ("ratio20", "ratio25"), ("ratio25", "ratio30"), ("ratio15", "ratio30")]
    for a, b in pairs:
        earlier = (merged[f"t_{a}"] < merged[f"t_{b}"]).mean() * 100
        cheaper = (merged[f"px_{a}"] < merged[f"px_{b}"]).mean() * 100
        pxdiff = ((merged[f"px_{a}"] - merged[f"px_{b}"]) / merged[f"px_{b}"] * 100).mean()
        print(
            f"{a} vs {b}: earlier {earlier:.1f}%  cheaper {cheaper:.1f}%  avg px diff {pxdiff:.3f}%",
            flush=True,
        )
    merged.to_csv(ANALYSIS / "overlap_all_four.csv", index=False, encoding="utf-8-sig")


def run_analysis() -> None:
    ANALYSIS.mkdir(parents=True, exist_ok=True)
    frames = {}
    summaries = []
    for ratio in RATIOS:
        name = f"ratio{ratio}"
        print(f"\nanalyze {name}...", flush=True)
        raw = load_group(name, DEDUP / name)
        df = enrich(raw)
        frames[name] = df
        df.to_csv(ANALYSIS / f"{name}_enriched.csv", index=False, encoding="utf-8-sig")
        s = summarize(df, name)
        summaries.append(s)
        print(s, flush=True)
    summary_df = pd.DataFrame(summaries)
    summary_df.to_csv(ANALYSIS / "summary_by_ratio.csv", index=False, encoding="utf-8-sig")
    print("\n=== summary ===", flush=True)
    print(summary_df.to_string(index=False), flush=True)
    overlap_compare(frames)


def main() -> int:
    ROOT.mkdir(parents=True, exist_ok=True)
    run_replays()
    run_dedup()
    run_analysis()
    print(f"\nALL PIPELINE done under {ROOT}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
