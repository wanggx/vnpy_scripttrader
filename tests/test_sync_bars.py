"""验证 ``script/sync_bars.py`` 的转换口径与参数解析（不连 QMT、不碰数据库）。

脚本是命令行入口而不是包模块，这里按路径加载它。覆盖的是踩过坑的地方：
13 位毫秒时间戳被当成 1795 年、集合竞价合并、未收盘当日被写进日线。
"""

import importlib.util
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "script" / "sync_bars.py"
_SPEC = importlib.util.spec_from_file_location("sync_bars", SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
sync_bars = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(sync_bars)


def make_frame(rows: list[tuple[int, float, float, float, float, float, float]]) -> pd.DataFrame:
    """rows: (time, open, high, low, close, volume, amount)"""
    return pd.DataFrame(
        {
            "time": [row[0] for row in rows],
            "open": [row[1] for row in rows],
            "high": [row[2] for row in rows],
            "low": [row[3] for row in rows],
            "close": [row[4] for row in rows],
            "volume": [row[5] for row in rows],
            "amount": [row[6] for row in rows],
        },
        index=[str(row[0]) for row in rows],
    )


def test_parse_qmt_time_reads_milliseconds_as_recent_dates() -> None:
    """13 位毫秒时间戳按毫秒解析，不能读成 1795 年。"""
    expected = pd.Timestamp("2026-11-26 14:59:00")
    millis = int(pd.Timestamp("2026-11-26 14:59:00", tz="Asia/Shanghai").value // 10**6)

    parsed = sync_bars.parse_qmt_time(pd.Series([millis]))

    assert parsed.iloc[0] == expected
    assert parsed.iloc[0].year == 2026


def test_parse_qmt_time_accepts_compact_and_date_forms() -> None:
    parsed = sync_bars.parse_qmt_time(pd.Series([20261126145900, 20261126]))

    assert parsed.iloc[0] == pd.Timestamp("2026-11-26 14:59:00")
    assert parsed.iloc[1] == pd.Timestamp("2026-11-26")


def test_minute_rows_shifts_to_bar_start_and_merges_auction() -> None:
    """QMT 09:30 那根是集合竞价，减 1 分钟后是 09:29，要并进 09:30 开盘第一根。"""
    frame = make_frame(
        [
            (20261126093000, 10.0, 10.0, 10.0, 10.0, 100, 1000),
            (20261126093100, 10.5, 10.8, 10.4, 10.6, 500, 5000),
            (20261126093200, 10.6, 10.7, 10.5, 10.55, 300, 3000),
        ]
    )

    rows = sync_bars.minute_rows("600000.SH", frame)

    assert list(rows["datetime"]) == [
        pd.Timestamp("2026-11-26 09:30:00"),
        pd.Timestamp("2026-11-26 09:31:00"),
    ]
    first = rows.iloc[0]
    assert first["open_price"] == pytest.approx(10.0)   # 竞价开盘价
    assert first["high_price"] == pytest.approx(10.8)
    assert first["low_price"] == pytest.approx(10.0)    # 竞价价并入最低价
    assert first["close_price"] == pytest.approx(10.6)
    assert first["volume"] == pytest.approx(600)
    assert first["turnover"] == pytest.approx(6000)
    assert rows.iloc[1]["volume"] == pytest.approx(300)
    assert set(rows["interval"]) == {"1m"}
    assert rows.iloc[0]["exchange"] == "SSE"


def test_minute_rows_drops_zero_close_placeholders() -> None:
    """``fill_data`` 风格的 0 收盘占位行不能入库。"""
    frame = make_frame(
        [
            (20261126093100, 0.0, 0.0, 0.0, 0.0, 0, 0),
            (20261126093200, 10.6, 10.7, 10.5, 10.55, 300, 3000),
        ]
    )

    rows = sync_bars.minute_rows("600000.SH", frame)

    assert len(rows) == 1
    assert rows.iloc[0]["close_price"] == pytest.approx(10.55)


def test_daily_rows_skips_unfinished_today() -> None:
    frame = make_frame(
        [
            (20261126150000, 10.0, 10.5, 9.9, 10.4, 1000, 10000),
            (20261127150000, 10.4, 10.6, 10.3, 10.5, 900, 9000),
        ]
    )

    intraday = sync_bars.daily_rows("600000.SH", frame, now=datetime(2026, 11, 27, 10, 0))
    closed = sync_bars.daily_rows("600000.SH", frame, now=datetime(2026, 11, 27, 16, 0))

    assert list(intraday["datetime"]) == [pd.Timestamp("2026-11-26 15:00:00")]
    assert list(closed["datetime"]) == [
        pd.Timestamp("2026-11-26 15:00:00"),
        pd.Timestamp("2026-11-27 15:00:00"),
    ]
    assert set(closed["interval"]) == {"d"}


def test_gap_start_stays_on_last_stored_day_and_clamps_to_range() -> None:
    range_start = datetime(2026, 10, 27)

    assert sync_bars.gap_start(None, range_start) == range_start
    assert sync_bars.gap_start(datetime(2026, 11, 20, 14, 59), range_start) == datetime(2026, 11, 20)
    assert sync_bars.gap_start(datetime(2026, 1, 5, 14, 59), range_start) == range_start


def test_parse_intervals_defaults_to_both_and_rejects_typos() -> None:
    assert sync_bars.parse_intervals([]) == ["1m", "1d"]
    assert sync_bars.parse_intervals(["1M", "daily", "1m"]) == ["1m", "1d"]
    assert sync_bars.parse_intervals(["1m,1d"]) == ["1m", "1d"]
    with pytest.raises(SystemExit):
        sync_bars.parse_intervals(["5m"])


def test_parse_symbols_normalizes_and_rejects_unknown_suffix() -> None:
    assert sync_bars.parse_symbols("") == []
    assert sync_bars.parse_symbols("600000.sh, 000001.SZ") == ["600000.SH", "000001.SZ"]
    with pytest.raises(SystemExit):
        sync_bars.parse_symbols("600000")
