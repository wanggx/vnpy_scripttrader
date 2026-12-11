"""全市场放量上涨扫描：启动后立刻跑一轮，跑完结束。

逻辑与 ``select_volume_surge_daily.py`` 相同（沪深 A 股、前复权日线、三条放量上涨
条件、写入 DuckDB 表 ``stock_volume_surge``），只是不做 16:30 调度循环。

与定时版的区别：定时版排在 16:00 的 ``select_near_ma_*`` 之后，默认直接读本地
数据不补数；这里手动跑通常没有前置补数，所以默认**开启补数**。当天已经补过数据时，
把 ``download_missing`` 填 False。

日常定时请用 ``select_volume_surge_daily.py``。
"""

from __future__ import annotations

import traceback
from typing import TYPE_CHECKING

import select_volume_surge_daily as surge

if TYPE_CHECKING:
    from vnpy_scripttrader.engine import ScriptEngine


# 文本形式的布尔值：ScriptTrader 的脚本参数经文本框回传，bool 参数可能落成字符串。
_TRUE_TEXT: frozenset[str] = frozenset({"1", "true", "t", "yes", "y", "on"})
_FALSE_TEXT: frozenset[str] = frozenset({"0", "false", "f", "no", "n", "off"})


def _coerce_bool(value: object, default: bool) -> bool:
    """把界面传来的值解析成 bool。``bool("false")`` 是 True，不能直接当条件用。"""
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    text: str = str(value).strip().lower()
    if not text:
        return default
    if text in _TRUE_TEXT:
        return True
    if text in _FALSE_TEXT:
        return False
    raise ValueError(
        f"无法把 {value!r} 解析成布尔值：请填 True 或 False（大小写不敏感），留空用默认值"
    )


def run(
    engine: ScriptEngine,
    median_days: int = surge.DEFAULT_MEDIAN_DAYS,
    median_multiple: float = surge.DEFAULT_MEDIAN_MULTIPLE,
    prev_multiple: float = surge.DEFAULT_PREV_MULTIPLE,
    download_missing: bool = True,
) -> None:
    """立刻执行一轮放量上涨扫描，结果写入 DuckDB 后退出。

    median_days：中位数回看的交易日数，不含当天，默认 20。
    median_multiple：当日量相对该中位数的倍数，默认 1.5。
    prev_multiple：当日量相对前一交易日的倍数，默认 1.5。
    download_missing：是否先补缺当日日线，默认 True。
    """
    try:
        effective_download: bool = _coerce_bool(download_missing, True)
        days: int = int(median_days)
        median_mult: float = float(median_multiple)
        prev_mult: float = float(prev_multiple)
    except (TypeError, ValueError) as exc:
        engine.write_log(f"参数不合法：{exc}")
        raise

    engine.write_log(
        "放量上涨扫描立即执行一轮，跑完即结束；"
        f"近 {days} 日中位数 × {median_mult:g}，相对前一日 × {prev_mult:g}；"
        f"download_missing：传入 {download_missing!r}，生效 {effective_download}"
    )
    try:
        surge._run_once(  # noqa: SLF001 - 复用定时版单轮逻辑
            engine,
            days,
            median_mult,
            prev_mult,
            download_missing=effective_download,
        )
    except Exception:  # noqa: BLE001 - 异常打日志后仍正常结束脚本
        engine.write_log(f"本轮执行异常：\n{traceback.format_exc()}")
    engine.write_log("放量上涨扫描本轮结束")
