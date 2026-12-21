"""
Timezone display helpers.

Internal storage and detection logic stay in UTC across the codebase. This
module exists for the display boundary — formatting timestamps as Eastern Time
for Discord messages, chart axes, daily-cap rollovers, and so on.

`America/New_York` (not the fixed `EST5EDT`) so DST is handled automatically.
"""
from __future__ import annotations

from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")


def to_et(value: str | datetime) -> datetime:
    """Parse a UTC string or naive datetime and return an ET-aware datetime.

    Accepts:
      - ISO 8601 strings like "2026-05-17T14:32:00+00:00" or "...Z"
      - Naive "YYYY-MM-DD HH:MM:SS" strings (treated as UTC)
      - datetime objects (naive treated as UTC; aware respected)
    """
    if isinstance(value, str):
        s = value.strip()
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(s)
        except ValueError:
            # Fall back to naive UTC parse
            dt = datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    else:
        dt = value
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(ET)


def fmt_et(value: str | datetime, *, with_label: bool = True,
           include_seconds: bool = True) -> str:
    """Format any UTC timestamp as a human-readable ET string."""
    dt = to_et(value)
    fmt = "%Y-%m-%d %H:%M:%S" if include_seconds else "%Y-%m-%d %H:%M"
    s = dt.strftime(fmt)
    if with_label:
        # %Z gives "EST" or "EDT" depending on the day — informative but verbose.
        # We append a static "ET" so the label doesn't shift twice a year.
        s += " ET"
    return s


def now_et_date() -> date:
    """Today's date in ET. Used for daily-cap rollover so the cap resets at
    ET midnight, not UTC midnight."""
    return datetime.now(ET).date()
