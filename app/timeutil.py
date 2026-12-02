"""时间工具：统一以 UTC、ISO-8601（毫秒 + Z）存储与比较。"""
from __future__ import annotations

from datetime import datetime, timezone

UTC = timezone.utc


def now_utc() -> datetime:
    """服务端当前时间（带时区）。降旗条件一律以该时钟为准。"""
    return datetime.now(UTC)


def to_iso(dt: datetime) -> str:
    """序列化为 UTC ISO-8601 字符串，例如 2026-12-01T08:00:00.000Z。"""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    dt = dt.astimezone(UTC)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def parse_dt(value: str | datetime | None, default: datetime | None = None) -> datetime:
    """解析客户端传入的时间；naive 时间按 UTC 处理。"""
    if value is None:
        if default is not None:
            return default
        return now_utc()
    if isinstance(value, datetime):
        dt = value
    else:
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)
