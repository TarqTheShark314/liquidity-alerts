"""Trading-session buckets by UTC hour of the alert timestamp.

Single source of truth for BOTH the dashboard's Session Edge analytics and
the engine's allowed_sessions gate, so what the panel measures is exactly
what the gate filters.
"""
from __future__ import annotations

from datetime import datetime, timezone

# (name, first UTC hour, last UTC hour) — inclusive, covering 0..23.
SESSION_HOURS: tuple[tuple[str, int, int], ...] = (
    ("Asian", 0, 7),
    ("London", 8, 12),
    ("NY", 13, 20),
    ("Late", 21, 23),
)
SESSIONS: tuple[str, ...] = tuple(name for name, _, _ in SESSION_HOURS)


def session_for_utc_hour(hour: int) -> str:
    for name, lo, hi in SESSION_HOURS:
        if lo <= hour <= hi:
            return name
    raise ValueError(f"hour out of range: {hour}")


def session_for_ts(ts: str | None, now: datetime | None = None) -> str:
    """Session of an ISO timestamp (naive = UTC). Unparseable or missing
    falls back to `now` (default: current UTC time)."""
    dt = None
    if ts:
        try:
            dt = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        except ValueError:
            dt = None
    if dt is None:
        dt = now or datetime.now(timezone.utc)
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc)
    return session_for_utc_hour(dt.hour)


def session_case_sql(ts_col: str) -> str:
    """SQL CASE mapping a stored UTC ISO timestamp column to its session."""
    hour = f"CAST(SUBSTR({ts_col}, 12, 2) AS INTEGER)"
    whens = " ".join(
        f"WHEN {hour} BETWEEN {lo} AND {hi} THEN '{name}'"
        for name, lo, hi in SESSION_HOURS[:-1])
    return f"CASE {whens} ELSE '{SESSION_HOURS[-1][0]}' END"
