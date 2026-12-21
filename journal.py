"""
Trade journal: replaces the manual spreadsheet workflow with a /journal page.

Six tabs: STRICT · LOOSE · All Pings · Summary · Methodology · Lessons Learned.
The first three are filtered views of `alerts` joined with `journal_entries`
(user-editable annotations: status / result / R realized / verification / notes).
Summary aggregates pipeline + P&L + per-grade + per-TF + verification counts.
Methodology renders the static confluence-scoring + risk-rule reference.
Lessons Learned is an append-only insights log, seeded from the screenshot.

Storage shares the same SQLite file as the dashboard (alert_logs/dashboard.db).
New tables: journal_entries, lessons_learned, rejected_alerts.
Schema extension on alerts: ping_number, channel_type, level_type, sweep_ts,
tp_partial, risk_pts. ALTERs run idempotently at startup.
"""
from __future__ import annotations

import asyncio
import csv
import io
import json
import logging
import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any, Iterator, Literal

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import HTMLResponse, PlainTextResponse, StreamingResponse
from pydantic import BaseModel

from tz import fmt_et, to_et

log = logging.getLogger("journal")

Tab = Literal["strict", "loose", "all", "summary", "methodology", "lessons"]

# ============================================================================
# Methodology reference — surfaced on /journal?tab=methodology. Edit here to
# adjust the displayed rules; the page reads from this module.
# ============================================================================
METHODOLOGY = {
    "confluence_scoring": {
        "criteria": [
            {"name": "Timing valid", "max_points": 2,
             "description": "Sweep occurs early in the new session/range (within timing window)"},
            {"name": "Deviation valid", "max_points": 2,
             "description": "Sweep penetration ≤ 30% of prior range height"},
            {"name": "Reclaim confirmed", "max_points": 2, "required": True,
             "description": "REQUIRED GATE — price closes back through the swept level"},
            {"name": "BoS in reversal direction", "max_points": 2,
             "description": "Break of structure confirms the new direction"},
            {"name": "FVG present at reclaim", "max_points": 2,
             "description": "Fair Value Gap visible at the reclaim point"},
            {"name": "SMT divergence confirms", "max_points": 1,
             "description": "BTC and ETH disagree at the key high/low — confluence only"},
            {"name": "HTF OB clear to TP", "max_points": 1,
             "description": "No major HTF order block in the path to TP1"},
            {"name": "Trend strength aligned", "max_points": 1,
             "description": "Higher-TF trend doesn't oppose the trade direction"},
            {"name": "Macro regime aligned", "max_points": 1,
             "description": "BTC macro cycle (accumulation/markup/etc.) supports the side"},
        ],
        "min_alert_score": 6,
        "min_auto_trade_score": 10,
    },
    "risk_rules": [
        {"name": "Risk per trade", "value": "1–2% of account", "enforce": True},
        {"name": "Position size", "value": "(account × risk%) / stop_distance", "enforce": True},
        {"name": "SL before entry", "value": "Always — no exceptions", "enforce": True},
        {"name": "SL placement", "value": "Just beyond sweep extreme", "enforce": True},
        {"name": "BE move on TP1", "value": "Move SL to BE on partial fill", "enforce": True},
        {"name": "Daily trade cap", "value": "2 trades / day", "enforce": True},
        {"name": "Daily loss cap", "value": "2 losses → halt for the day", "enforce": True},
        {"name": "Walk away after entry", "value": "Use alerts — no babysitting", "enforce": False},
    ],
    "calibration_rules": [
        {"name": "Take partial profit at 1R, not full TP1", "mode": "warn",
         "rationale": "A-grade/B-grade setups often reach 1-1.5R then reverse. Scale 50% off at +1R, move SL to BE, runner for TP2/TP3."},
        {"name": "Skip B-grade counter-trend on smaller TF", "mode": "enforce",
         "rationale": "If 1h/4h is in a clean trend and bot fires counter-trend B-grade on 5m/15m, skip. AI weakness column flags this."},
        {"name": "1-trade-per-level cooldown", "mode": "enforce",
         "rationale": "Repeat-fires on the same swept level cause 7-9 stop-outs per bad setup. Enforced in detector."},
        {"name": "Time-stop honored = scratch, not held", "mode": "warn",
         "rationale": "Max 1-3h trade window per CLAUDE.pdf. Holding past time-stop is discretion, not system."},
        {"name": "Skip second PDH/PDL fire if first stopped out within an hour", "mode": "enforce",
         "rationale": "Pings #66/#68 (ETH PDH shorts) both SL'd because price kept rallying. Don't fight a fresh failure."},
        {"name": "Daily cap: 2 trades, 2 losses", "mode": "enforce",
         "rationale": "Hard rule from risk management guide. Behavioral guardrail."},
    ],
}


# ============================================================================
# Lessons Learned — seed rows. Visible items from the trade journal screenshot.
# This insert is idempotent (skipped if a lesson with the same pattern exists).
# ============================================================================
LESSONS_SEED: list[dict[str, Any]] = [
    # 🔴 Bot Bugs
    {"category": "Bot Bug", "severity": "Critical", "status": "Resolved",
     "pattern": "Inverted SL/TP on longs",
     "pings_affected": "#10, #11, #14, #15",
     "description": "After deep sweeps, bot occasionally generated LONG setups with SL placed ABOVE entry (backwards). These trades are unexecutable — the SL would trigger immediately on entry. Resolved by adding geometry validator in _build_setup that rejects any candidate where SL is on the wrong side of entry, or the TP ladder is non-monotonic."},
    {"category": "Bot Bug", "severity": "Critical", "status": "Resolved",
     "pattern": "Repeat-firing same level (no cooldown)",
     "pings_affected": "#3-9 (London Low), #22-33 (Asian Low)",
     "description": "Bot fired 9 LONG alerts on London Low @ 79,188 within 44 min, and 7+ LONGs on Asian Low @ 78,000 during a 360pt breakdown. Once a level was swept and price kept going through it, every retest re-triggered. Net effect: 1 bad setup = 7-9 stop-outs. Resolved by LevelCooldown class with per-TF windows (30min on 1m through 24h on 1d), keyed by canonical (symbol, level_name, rounded_level, side, tf)."},
    {"category": "Bot Bug", "severity": "Medium", "status": "Resolved",
     "pattern": "Timestamp/timezone mismatch",
     "pings_affected": "All pings",
     "description": "Alerts labeled UTC but charts rendered in EST due to mplfinance defaulting to container TZ. Resolved by tz_convert(UTC) + tz_localize(None) on the chart dataframe and explicit UTC label in chart title."},
    {"category": "Bot Bug", "severity": "Medium", "status": "Resolved",
     "pattern": "Late-fire on stale sweeps",
     "pings_affected": "#37, #38, #39 (15m late retests)",
     "description": "Alerts firing hours after the actual sweep, when price had already moved. AI grader catches most as auto-Fail but C-grades fired late tend to lose more. Resolved by wall-clock stale-sweep check (now - sweep_ts > 2h → reject)."},

    # ⚠️ TP/SL Geometry
    {"category": "TP/SL Geometry", "severity": "High", "status": "Open",
     "pattern": "TP1 set too far on A-grade",
     "pings_affected": "#43, #45 (1h Asian Low LONG)",
     "description": "Ping #43 (A-grade, 78% conf): TP1 was 78,398. Actual price rallied to 78,364 PEAK, double-rejected, then sold off. TP1 was just 34pts above the actual reaction zone. A tighter TP1 (~78,330-78,350, ~1.6R) would have been a clean win. As-set, TP1 only hits if price breaks structure decisively, which often doesn't happen on counter-trend longs. Partially mitigated by adding tp_partial (1R) to alerts — user takes partial at 1R, runs the rest."},
    {"category": "TP/SL Geometry", "severity": "Medium", "status": "Resolved",
     "pattern": "Sub-50pt scalp setups in chop",
     "pings_affected": "#5, #6, #12, #13 (scalp wins)",
     "description": "Bot fired tight scalp setups (~30pt risk / 60pt reward) in chop. Print 'wins' in the journal but slippage + fees + execution friction eat the edge in real trading. Resolved with MIN_RISK_PCT_OF_ENTRY floor (0.10% of entry, auto-scales with price) — setups below that risk are rejected. Note: original implementation used a flat per-(symbol, TF) points table; see 'Risk floor regression' lesson for why that was replaced."},
    {"category": "Bot Bug", "severity": "Critical", "status": "Resolved",
     "pattern": "Risk floor regression (silent zero-alert day)",
     "pings_affected": "All TFs × both symbols on 2026-05-18 (~24h drought)",
     "description": "The flat MIN_RISK_PTS table (BTC 15m=200pt, 30m=250pt, 1h=300pt, etc.) was calibrated when BTC was ~$95k. When BTC dropped to ~$78-81k, the same point thresholds became ~25% larger as a percentage of price. Combined with a market regime of tight FVGs (sweep extreme close to FVG midpoint), 100% of candidates started getting rejected as risk_too_tight. Bot went completely silent for ~24h with no error logs — runners healthy, Hyperliquid polling fine, just 254 rejections per 15m scan with zero passes. Detected via /journal/api/rejected which surfaced the rejection reason distribution. Fixed by replacing the flat points table with MIN_RISK_PCT_OF_ENTRY=0.001 (0.10% of entry), which auto-scales with price and matches the actual constraint (friction = % of notional). Lesson: any threshold expressed as raw price points on a volatile asset is a future regression waiting to fire."},

    # 📊 Signal Quality
    {"category": "Signal Quality", "severity": "High", "status": "Open",
     "pattern": "B-grade has poor win rate in trends",
     "pings_affected": "B-grade overall: 2W / 13L",
     "description": "B-grade pings during sustained 05-16 morning downtrend produced 0W / 10L. The bot's confidence calibration doesn't account for sustained trend bias — it grades the local sweep mechanics highly but the macro context invalidates them. Next step: pass HTF trend context to the AI grader prompt and downgrade B/C if counter-trend."},
    {"category": "Insight", "severity": "Insight", "status": "Open",
     "pattern": "Counter-trend A-grades = decent edge IF managed",
     "pings_affected": "#34 (-1R), #43 (+1R), #45 (+1R)",
     "description": "First A-grade short (#34) lost when price spiked 6pts above SL on the way down. First A-grade long (#43) won +1R after price double-rejected at resistance. Pattern: A-grade signals correctly identify reaction zones, but tight TP1 + tight SL geometry means partial profits are essential. Don't hold for full TP1."},
    {"category": "Signal Quality", "severity": "Note", "status": "Open",
     "pattern": "LOOSE channel signals as research lead indicator",
     "pings_affected": "5 LOOSE pings logged",
     "description": "LOOSE channel often fires before STRICT on the same level. So far has not added independent edge; tighter SL than STRICT means it gets stopped out more often. Treat as research-only data, not actionable."},
    {"category": "Signal Quality", "severity": "Medium", "status": "Open",
     "pattern": "AI Grade is unstable across time",
     "pings_affected": "Same setup graded A/B/C across captures",
     "description": "Same 15:00 UTC Asian Low LONG setup graded A-78%, A-72%, B-70%, B-68%, B-65% across 5 captures. The grader is non-deterministic across captures of the same level. Either (a) include confidence floor + ceiling per setup, or (b) average grades across all captures of the same dedup_key before displaying. Mostly a symptom of the spam bug — same setup re-fires, gets graded multiple times. Should mostly resolve with cooldown."},
    {"category": "Signal Quality", "severity": "Critical", "status": "Resolved",
     "pattern": "Spam intensity severe — 1 real signal per 5-10 alerts",
     "pings_affected": "#36-39, #43-46, #47-48 + batch",
     "description": "Single batch of 20 screenshots contained: 4 re-fires of one 15m LOOSE setup (all C-grade), 8 captures of same 1h Asian Low LONG with varying grades, 7 re-fires of same 4h Fail. Roughly 1 real signal hidden in every 5-10 alerts. Resolved by LevelCooldown — per-(symbol, level, side, tf) window prevents the same level from re-firing within minutes/hours per TF."},

    # ✅ Execution Rules
    {"category": "Execution Rule", "severity": "Rule", "status": "Open",
     "pattern": "Take partial profit at 1R, not full TP1",
     "pings_affected": "Inspired by #34, #43, #45",
     "description": "Based on #43/#45 pattern: A-grade and B-grade setups often reach 1-1.5R then reverse. Methodology says scale at TP1 (+2R), but in practice TP1 is too ambitious. Execution rule: 50% off at +1R, move SL to BE, let runner go for TP2/TP3. tp_partial field now surfaced on every alert."},
    {"category": "Execution Rule", "severity": "Rule", "status": "Open",
     "pattern": "Skip B-grades that fire on already-trending levels",
     "pings_affected": "Most B-grade losses",
     "description": "If the larger TF (1h, 4h) is in a clean trend AND the bot fires a counter-trend B-grade on a smaller TF (5m, 15m), skip. The trend will eat the setup. AI weakness column already flags this as 'counter-trend' — heed it."},
    {"category": "Execution Rule", "severity": "Rule", "status": "Resolved",
     "pattern": "Enforce 1-trade-per-level cooldown",
     "pings_affected": "All",
     "description": "Once a level fires an alert (any side, any grade), suppress further alerts on the same level for a per-TF cooldown window. Implemented by LevelCooldown in detector."},
    {"category": "Execution Rule", "severity": "Rule", "status": "Open",
     "pattern": "Time-stop honored = scratch, not held",
     "pings_affected": "#43, #45 held past 3h",
     "description": "Per CLAUDE.pdf: max 1-3h trade window. If TP1 hasn't hit by then, exit at market. Holding past time-stop (as on #43/#45) means trading discretion not the system. OK once or twice for data, but not a sustainable rule."},

    # ❓ Open Questions
    {"category": "Open Question", "severity": "Open", "status": "Open",
     "pattern": "Does A-grade actually have edge?",
     "pings_affected": "n=3",
     "description": "Current A-grade sample: 0W / 1L / 2 partial-wins. Way too small to conclude. Need ~20 A-grade observations before any statistical confidence. So far: signals correctly identify reaction zones but TP geometry mis-aligned."},
    {"category": "Open Question", "severity": "Open", "status": "Open",
     "pattern": "Best timeframe for signal reliability?",
     "pings_affected": "All timeframes",
     "description": "Too early to tell. 5m default has most data (lots of losses from repeat-fires). 1h has 2 partial wins out of 2. 15m has 0/0 resolved. 4h all AI-failed so far. Build more data per timeframe before filtering."},
    {"category": "Open Question", "severity": "Open", "status": "Open",
     "pattern": "Spot vs perp execution differences",
     "pings_affected": "#34 vs #35",
     "description": "Ping #34 (spot) and #35 (perp) fired the same setup at 16:06 UTC. #34 SL hit (78,358); #35 saved by wider SL (78,377). Pure noise on tight SL placement — argues for slightly looser SLs across the board. Mitigated by MIN_SL_PCT_OF_ENTRY floor."},
]


# ============================================================================
# Result → R Realized auto-fill
# ============================================================================
def _tf_filter(timeframe: str | None,
                col: str = "a.timeframe") -> tuple[str, list[Any]]:
    """Convert a timeframe query param to a SQL fragment + bind params.

    Returns (clause, params) where clause begins with " AND ..." if active or
    "" if no filter. Special values:
      - "not_1m"   → exclude the scalp timeframes (1m + 5m)
      - "1m_only"  → scalp timeframes only (1m + 5m)
      - "1m" / "15m" / ... → that TF only
      - None / ""  → no filter
    The scalp TF migrated 1m → 5m; both are treated as "scalp" so historical
    1m data and current 5m data filter together.
    """
    if timeframe == "not_1m":
        return f" AND {col} NOT IN ('1m','5m')", []
    if timeframe == "1m_only":
        return f" AND {col} IN ('1m','5m')", []
    if timeframe:
        return f" AND {col} = ?", [timeframe]
    return "", []


# Marker stored in `result` while a trade is a live runner: TP1's 50% partial
# has filled, SL is at breakeven, the other 50% is still tracked to TP2/TP3.
# closed_at stays NULL — the trade is not resolved until the runner exits.
RUNNER_RESULT = "TP1 partial (runner)"

# Mirrors dashboard.RESOLVED_FILTER's exclusion list — keep in sync.
# Result strings that represent setups which never resulted in an actual
# determinable trade outcome (engine rejected, AI rejected, never filled,
# manually cancelled, still open, OR reconciler couldn't determine what
# happened). Excluded from win-rate / R-aggregate math so non-trades and
# unresolved-state artifacts don't pad counts or drag rates down. Tuple
# for use in SQL IN (...).
#
# UNKNOWN means the reconciler observed the position vanished but couldn't
# compute outcome from fills (often a phantom-close artifact). Always
# r=0 in the reconciler so it carries no useful signal.
# MANUAL_CLOSE is INCLUDED in metrics: reconcile_r_from_hl can backfill
# real R onto those rows, making them legitimate externally-closed trades
# with measurable outcomes.
NON_TRADE_RESULTS = (
    "AI Failed - skipped", "Bot Error - unexecutable",
    "Time-out", "CANCELLED", "Pending",
    "UNKNOWN",
)
# SQL placeholders for IN-clause + LIKE for engine-skipped variants
NON_TRADE_SQL_IN = "(" + ",".join("?" * len(NON_TRADE_RESULTS)) + ")"
# NULL result allowed (legacy rows); otherwise must not be a non-trade
# marker. Mirrors dashboard.RESOLVED_FILTER exactly.
NON_TRADE_RESULT_FILTER_SQL = (
    "(je.result IS NULL OR ("
    f"  je.result NOT IN {NON_TRADE_SQL_IN} "
    "  AND je.result NOT LIKE 'Engine skipped:%'"
    "))"
)

# Mirrors dashboard.EXCLUDE_SYNTHETIC_IMPORTS — excludes journal_entries
# rows whose alert was synthetically created by /admin/import_hl_positions
# from strategy-attribution analytics (per-TF/channel/grade aggregates).
# Synthetic-import alerts have dedup_key LIKE 'import:%' and carry
# sentinel timeframe='imported' / channel='imported' values that would
# corrupt the data if counted as a real timeframe.
EXCLUDE_SYNTHETIC_IMPORTS_JE = "AND je.alert_dedup_key NOT LIKE 'import:%'"
EXCLUDE_SYNTHETIC_IMPORTS_J  = "AND j.alert_dedup_key NOT LIKE 'import:%'"
EXCLUDE_SYNTHETIC_IMPORTS_A  = "AND a.dedup_key NOT LIKE 'import:%'"

# Mirrors dashboard.EXCLUDE_FAIL_GRADE — exclude AI-rejected alerts
# (grade='Fail') from strategy analytics so only tradeable signals
# feed the metrics. NULL grade (AI errored) preserved separately.
EXCLUDE_FAIL_GRADE_A = "AND (a.grade IS NULL OR a.grade <> 'Fail')"

RESULT_TO_R: dict[str, float | None] = {
    "TP1 hit": 2.0, "TP1 hit (scalp)": 2.0,
    "TP2 hit": 3.0, "TP3 hit": 4.0,
    "SL hit": -1.0, "SL hit (pullback)": -1.0,
    "Time-stop scratch": 0.0,
    "Time-out": 0.0,  # auto-closed by monitor when max-hold exceeded; r_realized set by monitor
    # Runner-model outcomes: 50% banked at TP1 (2R) + 50% runner exit.
    "TP1 → TP2": 2.5, "TP1 → TP3": 3.0, "TP1 → BE": 1.0, "TP1 → time-out": 1.0,
    "TP1 partial (runner)": None,  # still live — not resolved
    "Bot Error - unexecutable": 0.0,
    "AI Failed - skipped": 0.0,
    "Open": None, "Pending": None,
}

# Per-TF max hold time (hours) for the auto-monitor. Trades open longer
# than this with no SL/TP hit are auto-closed as "Time-out" — value at
# the timeout bar's close is used to compute r_realized.
MAX_HOLD_HOURS: dict[str, float] = {
    "1m": 1.0, "5m": 3.0, "15m": 6.0, "30m": 12.0, "1h": 24.0, "4h": 96.0, "1d": 168.0,
}


# ============================================================================
# Storage layer — adds journal tables alongside the existing dashboard.Store
# ============================================================================
JOURNAL_SCHEMA = """
CREATE TABLE IF NOT EXISTS journal_entries (
    alert_dedup_key      TEXT PRIMARY KEY,
    status               TEXT,
    result               TEXT,
    r_realized           REAL,
    my_chart_confidence  TEXT,
    notes                TEXT,
    verification_status  TEXT,
    updated_at           TEXT
);
CREATE INDEX IF NOT EXISTS idx_je_status ON journal_entries(status);
CREATE INDEX IF NOT EXISTS idx_je_result ON journal_entries(result);
CREATE INDEX IF NOT EXISTS idx_je_verification ON journal_entries(verification_status);

CREATE TABLE IF NOT EXISTS lessons_learned (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at      TEXT DEFAULT CURRENT_TIMESTAMP,
    category        TEXT NOT NULL,
    pattern         TEXT NOT NULL,
    description     TEXT NOT NULL,
    pings_affected  TEXT,
    severity        TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'Open'
);
CREATE INDEX IF NOT EXISTS idx_ll_category ON lessons_learned(category);
CREATE INDEX IF NOT EXISTS idx_ll_severity ON lessons_learned(severity);
CREATE INDEX IF NOT EXISTS idx_ll_status ON lessons_learned(status);

CREATE TABLE IF NOT EXISTS rejected_alerts (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    ts           TEXT NOT NULL,
    symbol       TEXT, timeframe TEXT, channel TEXT, side TEXT,
    sweep_name   TEXT, sweep_level REAL,
    entry        REAL, sl REAL, tp1 REAL,
    reason       TEXT
);
CREATE INDEX IF NOT EXISTS idx_rej_ts ON rejected_alerts(ts DESC);
CREATE INDEX IF NOT EXISTS idx_rej_reason ON rejected_alerts(reason);

CREATE TABLE IF NOT EXISTS journal_ai_summary (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    days        INTEGER NOT NULL,
    body_md     TEXT NOT NULL,
    created_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jas_lookup
    ON journal_ai_summary(days, created_at DESC);

-- Shadow trades: Fail-graded setups paper-tracked by the monitor to show
-- how they WOULD have performed. Isolated in its own table so this data
-- can never reach real-performance stats.
CREATE TABLE IF NOT EXISTS shadow_trades (
    alert_dedup_key  TEXT PRIMARY KEY,
    symbol      TEXT, side TEXT, timeframe TEXT, channel TEXT,
    grade       TEXT, grade_confidence INTEGER,
    entry       REAL, sl REAL, tp1 REAL, tp2 REAL, tp3 REAL,
    level_name  TEXT,
    opened_at   TEXT NOT NULL,
    closed_at   TEXT,
    result      TEXT,
    r_realized  REAL,
    close_price REAL
);
CREATE INDEX IF NOT EXISTS idx_shadow_open ON shadow_trades(closed_at);
CREATE INDEX IF NOT EXISTS idx_shadow_opened ON shadow_trades(opened_at DESC);

-- TV trades: legacy TradingView (/tv) alerts paper-tracked for a side-by-side
-- comparison against the Hyperliquid detector. Same isolation as shadow_trades
-- — never reaches real-performance stats.
CREATE TABLE IF NOT EXISTS tv_trades (
    alert_dedup_key  TEXT PRIMARY KEY,
    symbol      TEXT, side TEXT, timeframe TEXT, channel TEXT,
    grade       TEXT, grade_confidence INTEGER,
    entry       REAL, sl REAL, tp1 REAL, tp2 REAL, tp3 REAL,
    level_name  TEXT,
    opened_at   TEXT NOT NULL,
    closed_at   TEXT,
    result      TEXT,
    r_realized  REAL,
    close_price REAL
);
CREATE INDEX IF NOT EXISTS idx_tv_open ON tv_trades(closed_at);
CREATE INDEX IF NOT EXISTS idx_tv_opened ON tv_trades(opened_at DESC);
"""

# Columns to add to alerts. Schema migrations in SQLite are append-only.
ALTER_COLUMNS = [
    ("ping_number", "INTEGER"),
    ("channel_type", "TEXT"),
    ("level_type", "TEXT"),
    ("sweep_ts", "TEXT"),
    ("tp_partial", "REAL"),
    ("risk_pts", "REAL"),
]


class JournalStore:
    """Journal-specific queries on the shared dashboard.db.

    Coexists with dashboard.Store (different methods on the same SQLite file).
    All write paths run in WAL mode so the two stores don't deadlock.
    """

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        db_path.parent.mkdir(exist_ok=True, parents=True)
        self._init_schema()
        self._seed_lessons()

    @contextmanager
    def _conn(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, isolation_level=None, timeout=10)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA foreign_keys=ON")
        try:
            yield conn
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._conn() as c:
            c.executescript(JOURNAL_SCHEMA)
            # Extend alerts with new columns idempotently
            existing = {r["name"] for r in c.execute("PRAGMA table_info(alerts)").fetchall()}
            for col, typ in ALTER_COLUMNS:
                if col not in existing:
                    try:
                        c.execute(f"ALTER TABLE alerts ADD COLUMN {col} {typ}")
                    except sqlite3.OperationalError as e:
                        log.warning("ALTER TABLE alerts ADD %s failed: %s", col, e)
            # Extend journal_entries with closed_at + close_price for the
            # auto-monitor — open trades are rows where closed_at IS NULL.
            # Plus B6/B9 fields so journal_entries is the canonical
            # closed-trade source (was split with trades table, causing
            # Performance/Recently-Closed/Stats to read different data).
            je_existing = {r["name"] for r in c.execute("PRAGMA table_info(journal_entries)").fetchall()}
            for col, typ in [
                ("closed_at", "TEXT"),
                ("close_price", "REAL"),
                ("opened_at", "TEXT"),
                ("size_usd", "REAL"),         # qty × entry — for $ P&L math
                ("sub_account_id", "INTEGER"), # which sub the trade was on
                ("result_source", "TEXT"),     # 'monitor' | 'reconciler' | 'manual'
                # HL's actual closedPnl − fees. Authoritative $ P&L for
                # trades where R math doesn't work (e.g. imports with no
                # SL on file). Always populated by the reconciler when
                # fills are available; falls back to NULL otherwise.
                ("net_pnl_usd", "REAL"),
            ]:
                if col not in je_existing:
                    try:
                        c.execute(f"ALTER TABLE journal_entries ADD COLUMN {col} {typ}")
                    except sqlite3.OperationalError as e:
                        log.warning("ALTER TABLE journal_entries ADD %s failed: %s", col, e)
            c.execute("CREATE INDEX IF NOT EXISTS idx_je_closed_at ON journal_entries(closed_at)")
            # `source` on lessons_learned: 'manual' (hand-entered) vs 'ai'
            # (auto-generated). Lets the AI lesson set be replaced wholesale
            # without disturbing hand-entered lessons.
            ll_existing = {r["name"] for r in
                           c.execute("PRAGMA table_info(lessons_learned)").fetchall()}
            if "source" not in ll_existing:
                try:
                    c.execute("ALTER TABLE lessons_learned ADD COLUMN source TEXT DEFAULT 'manual'")
                except sqlite3.OperationalError as e:
                    log.warning("ALTER TABLE lessons_learned ADD source failed: %s", e)
            # bar_ts on rejected_alerts: the source bar's timestamp, distinct
            # from `ts` which is wall-clock at persistence. Backfill replays
            # (detector startup processing 720 historical bars) write rejections
            # with wall-clock=now but bar_ts pointing at the old bar. Audits
            # need the bar_ts to look up the correct dealing-range context.
            rj_existing = {r["name"] for r in
                           c.execute("PRAGMA table_info(rejected_alerts)").fetchall()}
            if "bar_ts" not in rj_existing:
                try:
                    c.execute("ALTER TABLE rejected_alerts ADD COLUMN bar_ts TEXT")
                except sqlite3.OperationalError as e:
                    log.warning("ALTER TABLE rejected_alerts ADD bar_ts failed: %s", e)
            # Backfill channel_type, level_type for any rows that pre-date them.
            c.execute("UPDATE alerts SET channel_type = UPPER(channel) "
                      "WHERE channel_type IS NULL AND channel IS NOT NULL")
            c.execute("UPDATE alerts SET level_type = level_name "
                      "WHERE level_type IS NULL AND level_name IS NOT NULL")
            # Backfill ping_number — autoincrement per channel by ts order.
            for ch in ("strict", "loose"):
                rows = c.execute(
                    "SELECT dedup_key FROM alerts WHERE channel=? AND ping_number IS NULL "
                    "ORDER BY ts ASC", [ch]
                ).fetchall()
                max_pn = c.execute(
                    "SELECT COALESCE(MAX(ping_number), 0) AS m FROM alerts WHERE channel=?", [ch]
                ).fetchone()["m"]
                for i, r in enumerate(rows):
                    c.execute("UPDATE alerts SET ping_number=? WHERE dedup_key=?",
                              [max_pn + i + 1, r["dedup_key"]])

    def _seed_lessons(self) -> None:
        with self._conn() as c:
            existing = {r["pattern"] for r in c.execute(
                "SELECT pattern FROM lessons_learned").fetchall()}
            inserted = 0
            for L in LESSONS_SEED:
                if L["pattern"] in existing:
                    continue
                c.execute(
                    "INSERT INTO lessons_learned (category, pattern, description, "
                    "pings_affected, severity, status) VALUES (?, ?, ?, ?, ?, ?)",
                    [L["category"], L["pattern"], L["description"],
                     L.get("pings_affected", ""), L["severity"], L.get("status", "Open")],
                )
                inserted += 1
            if inserted:
                log.info("Seeded %d lessons_learned rows", inserted)

    # ---- Per-alert journal_entries CRUD ----
    def ensure_entry(self, dedup_key: str, alert_row: dict[str, Any]) -> None:
        """Create the journal_entries row for an alert if it doesn't exist.

        Applies auto-defaults:
        - status: Tradeable (STRICT) or Research Only (LOOSE)
        - if AI Grade == 'Fail': status=Skipped, result=AI Failed - skipped, r_realized=0
        """
        grade = (alert_row.get("grade") or "")
        channel = (alert_row.get("channel") or "").lower()
        if grade == "Fail":
            defaults = {
                "status": "Skipped", "result": "AI Failed - skipped",
                "r_realized": 0.0, "verification_status": "Objective (no trade)",
            }
        elif channel == "loose":
            defaults = {"status": "Research Only", "result": "Pending",
                        "r_realized": None, "verification_status": "Pending Resolution"}
        else:
            defaults = {"status": "Tradeable", "result": "Pending",
                        "r_realized": None, "verification_status": "Pending Resolution"}
        with self._conn() as c:
            r = c.execute("SELECT 1 FROM journal_entries WHERE alert_dedup_key=?",
                          [dedup_key]).fetchone()
            if r:
                return
            now_iso = datetime.now(timezone.utc).isoformat()
            # Stamp opened_at unconditionally; closed_at stays NULL until the
            # monitor (or a manual update) finalizes the trade. AI-Failed and
            # Skipped trades get closed_at = opened_at so the monitor ignores
            # them — they were never tradeable.
            closed_at = now_iso if defaults["result"] == "AI Failed - skipped" else None
            c.execute(
                "INSERT INTO journal_entries (alert_dedup_key, status, result, "
                "r_realized, verification_status, updated_at, opened_at, closed_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                [dedup_key, defaults["status"], defaults["result"],
                 defaults["r_realized"], defaults["verification_status"],
                 now_iso, now_iso, closed_at],
            )

    def repair_missing_entries(self) -> int:
        """Scan the `alerts` table for rows without a matching journal_entries
        row and create the missing entries with the same auto-defaults
        ensure_entry() applies on the live path. Returns count of created
        entries. Safe to call repeatedly — a second pass finds nothing.

        Orphans come from two paths historically: backfill_from_jsonl (admin
        log replay that only writes `alerts`) and any transient sqlite/process
        error mid-dispatch in process_alert."""
        with self._conn() as c:
            orphans = c.execute(
                "SELECT a.dedup_key, a.grade, a.channel "
                "FROM alerts a "
                "LEFT JOIN journal_entries je ON je.alert_dedup_key = a.dedup_key "
                "WHERE je.alert_dedup_key IS NULL"
            ).fetchall()
        created = 0
        for r in orphans:
            try:
                self.ensure_entry(r["dedup_key"], {
                    "grade": r["grade"], "channel": r["channel"],
                })
                created += 1
            except sqlite3.Error as e:
                log.warning("repair_missing_entries: failed for %s: %s",
                            r["dedup_key"], e)
        return created

    def purge_source(self, source: str) -> dict[str, int]:
        """Remove every alert from a given `source` and its dependent journal /
        shadow rows. Used to strip legacy /tv (TradingView) contamination from
        the Hyperliquid detector's validation dataset. Idempotent."""
        with self._conn() as c:
            sub = "(SELECT dedup_key FROM alerts WHERE source=?)"
            je = c.execute(
                f"DELETE FROM journal_entries WHERE alert_dedup_key IN {sub}", [source]
            ).rowcount
            sh = c.execute(
                f"DELETE FROM shadow_trades WHERE alert_dedup_key IN {sub}", [source]
            ).rowcount
            al = c.execute("DELETE FROM alerts WHERE source=?", [source]).rowcount
        return {"alerts": al, "journal_entries": je, "shadow_trades": sh}

    def update_entry(self, dedup_key: str, **fields: Any) -> bool:
        """Patch one or more editable fields on a journal entry. If `result`
        is set and `r_realized` isn't, auto-fill r_realized from RESULT_TO_R.
        If `result` becomes a terminal state (in RESULT_TO_R with a non-None
        value) and closed_at isn't already set, stamp closed_at = now."""
        allowed = {"status", "result", "r_realized", "my_chart_confidence",
                   "notes", "verification_status", "closed_at", "close_price"}
        clean = {k: v for k, v in fields.items() if k in allowed}
        if not clean:
            return False
        # Auto-fill r_realized when result changes and user didn't override.
        if "result" in clean and "r_realized" not in clean:
            auto = RESULT_TO_R.get(clean["result"])
            if auto is not None:
                clean["r_realized"] = auto
        # Auto-stamp closed_at when result transitions to a terminal state.
        if "result" in clean and "closed_at" not in clean:
            r_auto = RESULT_TO_R.get(clean["result"])
            if r_auto is not None and clean["result"] != "Pending":
                clean["closed_at"] = datetime.now(timezone.utc).isoformat()
        clean["updated_at"] = datetime.now(timezone.utc).isoformat()
        sets = ", ".join(f"{k}=?" for k in clean)
        vals = list(clean.values()) + [dedup_key]
        with self._conn() as c:
            cur = c.execute(f"UPDATE journal_entries SET {sets} WHERE alert_dedup_key=?", vals)
            return cur.rowcount > 0

    # ---- Auto-monitor support ----
    def list_open_trades(self) -> list[dict[str, Any]]:
        """Return all open trades (closed_at IS NULL, status is Tradeable or
        Research Only) joined with alert level data the monitor needs.

        CRITICAL: excludes alerts that have an ACTIVE engine live_orders
        row (status submitted/open/filled). The TradeMonitor closes
        trades via candle-touch detection, which gives false positives
        when the engine's limit order never actually filled on HL — the
        monitor would see a TP-side wick and record a phantom 2R win
        even though the entry never executed. The engine reconciler is
        the source of truth for engine-managed trades; TradeMonitor only
        handles the pure paper-tracker case (no live_orders row) or
        engine trades that have already terminated (closed/cancelled/
        rejected/error)."""
        with self._conn() as c:
            rows = c.execute("""
                SELECT je.alert_dedup_key, je.status, je.opened_at, je.result,
                       a.symbol, a.side, a.entry, a.sl, a.tp1, a.tp2, a.tp3,
                       a.timeframe, a.channel, a.ts, a.tp_partial, a.level_name
                FROM journal_entries je
                JOIN alerts a ON je.alert_dedup_key = a.dedup_key
                WHERE je.closed_at IS NULL
                  AND je.status IN ('Tradeable', 'Research Only')
                  AND a.entry IS NOT NULL
                  AND a.sl IS NOT NULL
                  AND a.tp1 IS NOT NULL
                  AND a.side IN ('LONG', 'SHORT')
                  AND NOT EXISTS (
                      SELECT 1 FROM live_orders lo
                      WHERE lo.alert_dedup_key = je.alert_dedup_key
                        AND lo.status IN ('submitted', 'open', 'filled')
                  )
                ORDER BY je.opened_at ASC
            """).fetchall()
            return [dict(r) for r in rows]

    def close_trade(self, dedup_key: str, result: str, r_realized: float,
                     close_price: float, close_ts: datetime | None = None,
                     size_usd: float | None = None,
                     sub_account_id: int | None = None,
                     result_source: str | None = None,
                     net_pnl_usd: float | None = None) -> bool:
        """Atomic close: stamp result + r_realized + closed_at + close_price.

        Idempotent — silently no-ops if trade is already closed (returns
        False). Used by the monitor; manual closes go through update_entry.

        Phase B9 columns (size_usd, sub_account_id, result_source) are
        optional — passed when known so journal_entries can serve as
        the canonical source for Performance / Recently Closed / Stats.
        Without them, those surfaces fall back to alert+live_orders joins.

        net_pnl_usd is HL's authoritative $ P&L (closedPnl − fees). Set
        by the reconciler when fills are available — used when R math
        doesn't work (e.g. imports with no SL on file).
        """
        ts_iso = (close_ts or datetime.now(timezone.utc)).isoformat()
        # Build dynamic SET clause so callers can pass partial info.
        sets = ["result=?", "r_realized=?", "closed_at=?", "close_price=?",
                "updated_at=?"]
        vals: list[Any] = [result, r_realized, ts_iso, close_price, ts_iso]
        if size_usd is not None:
            sets.append("size_usd=?")
            vals.append(float(size_usd))
        if sub_account_id is not None:
            sets.append("sub_account_id=?")
            vals.append(int(sub_account_id))
        if result_source is not None:
            sets.append("result_source=?")
            vals.append(result_source)
        if net_pnl_usd is not None:
            sets.append("net_pnl_usd=?")
            vals.append(float(net_pnl_usd))
        vals.append(dedup_key)
        with self._conn() as c:
            cur = c.execute(
                f"UPDATE journal_entries SET {','.join(sets)} "
                "WHERE alert_dedup_key=? AND closed_at IS NULL",
                vals,
            )
            return cur.rowcount > 0

    def mark_tp1_partial(self, dedup_key: str) -> bool:
        """Flag a trade as a live runner — TP1's 50% has filled, SL is at BE.
        Leaves closed_at NULL so the monitor keeps tracking the runner."""
        with self._conn() as c:
            cur = c.execute(
                "UPDATE journal_entries SET result=?, updated_at=? "
                "WHERE alert_dedup_key=? AND closed_at IS NULL",
                [RUNNER_RESULT, datetime.now(timezone.utc).isoformat(), dedup_key],
            )
            return cur.rowcount > 0

    # ---- Shadow trades (Fail-graded "what-if" tracking) ----
    def add_shadow_trade(self, row: dict[str, Any]) -> None:
        """Record a Fail-graded setup as a shadow (paper) trade. The monitor
        evaluates it like a real trade; it lives in its own table so it can
        never reach real-performance stats. No-op if already present."""
        with self._conn() as c:
            c.execute(
                "INSERT OR IGNORE INTO shadow_trades "
                "(alert_dedup_key, symbol, side, timeframe, channel, grade, "
                " grade_confidence, entry, sl, tp1, tp2, tp3, level_name, opened_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                [row.get("dedup_key"), row.get("symbol"), row.get("side"),
                 row.get("timeframe"), row.get("channel"), row.get("grade"),
                 row.get("grade_confidence"), row.get("entry"), row.get("sl"),
                 row.get("tp1"), row.get("tp2"), row.get("tp3"),
                 row.get("level_name"), datetime.now(timezone.utc).isoformat()],
            )

    def list_open_shadow_trades(self) -> list[dict[str, Any]]:
        """Open shadow trades for the monitor — same shape _evaluate_trade needs.
        `result` carries the runner-stage marker."""
        with self._conn() as c:
            rows = c.execute(
                "SELECT alert_dedup_key, symbol, side, entry, sl, tp1, tp2, tp3, "
                "       timeframe, channel, opened_at, level_name, result "
                "FROM shadow_trades "
                "WHERE closed_at IS NULL AND entry IS NOT NULL AND sl IS NOT NULL "
                "  AND tp1 IS NOT NULL AND side IN ('LONG','SHORT') "
                "ORDER BY opened_at ASC"
            ).fetchall()
            return [dict(r) for r in rows]

    def mark_shadow_tp1_partial(self, dedup_key: str) -> bool:
        """Flag a shadow trade as a live runner (TP1 partial filled)."""
        with self._conn() as c:
            cur = c.execute(
                "UPDATE shadow_trades SET result=? "
                "WHERE alert_dedup_key=? AND closed_at IS NULL",
                [RUNNER_RESULT, dedup_key],
            )
            return cur.rowcount > 0

    def close_shadow_trade(self, dedup_key: str, result: str, r_realized: float,
                            close_price: float, close_ts: datetime | None = None) -> bool:
        """Atomic close for a shadow trade. Idempotent."""
        ts_iso = (close_ts or datetime.now(timezone.utc)).isoformat()
        with self._conn() as c:
            cur = c.execute(
                "UPDATE shadow_trades SET result=?, r_realized=?, close_price=?, "
                "closed_at=? WHERE alert_dedup_key=? AND closed_at IS NULL",
                [result, r_realized, close_price, ts_iso, dedup_key],
            )
            return cur.rowcount > 0

    def list_shadow_trades(self, days: int = 30) -> dict[str, Any]:
        """All shadow trades in the window + a hypothetical-performance summary."""
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        with self._conn() as c:
            rows = [dict(r) for r in c.execute(
                "SELECT * FROM shadow_trades WHERE opened_at >= ? ORDER BY opened_at DESC",
                [since]).fetchall()]
        closed = [r for r in rows if r.get("closed_at") and r.get("r_realized") is not None]
        wins = sum(1 for r in closed if r["r_realized"] > 0)
        losses = sum(1 for r in closed if r["r_realized"] < 0)
        total_r = sum(r["r_realized"] for r in closed)
        return {
            "trades": rows,
            "summary": {
                "total": len(rows),
                "open": sum(1 for r in rows if not r.get("closed_at")),
                "resolved": len(closed),
                "wins": wins, "losses": losses,
                # WR excludes break-evens: W / (W + L). Matches dashboard.
                "win_rate": (wins / (wins + losses)) if (wins + losses) > 0 else 0,
                "total_r": round(total_r, 2),
                "avg_r": round(total_r / len(closed), 3) if closed else 0,
            },
        }

    # ---- TV trades (legacy TradingView /tv feed, paper-tracked for comparison) ----
    def add_tv_trade(self, row: dict[str, Any]) -> None:
        """Record a /tv (TradingView) alert as a paper trade. Monitor-evaluated
        like a real trade but isolated in its own table — never reaches real
        stats; exists only for the TV-vs-detector comparison view."""
        with self._conn() as c:
            c.execute(
                "INSERT OR IGNORE INTO tv_trades "
                "(alert_dedup_key, symbol, side, timeframe, channel, grade, "
                " grade_confidence, entry, sl, tp1, tp2, tp3, level_name, opened_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                [row.get("dedup_key"), row.get("symbol"), row.get("side"),
                 row.get("timeframe"), row.get("channel"), row.get("grade"),
                 row.get("grade_confidence"), row.get("entry"), row.get("sl"),
                 row.get("tp1"), row.get("tp2"), row.get("tp3"),
                 row.get("level_name"), datetime.now(timezone.utc).isoformat()],
            )

    def list_open_tv_trades(self) -> list[dict[str, Any]]:
        """Open TV trades for the monitor — same shape _evaluate_trade needs."""
        with self._conn() as c:
            rows = c.execute(
                "SELECT alert_dedup_key, symbol, side, entry, sl, tp1, tp2, tp3, "
                "       timeframe, channel, opened_at, level_name, result "
                "FROM tv_trades "
                "WHERE closed_at IS NULL AND entry IS NOT NULL AND sl IS NOT NULL "
                "  AND tp1 IS NOT NULL AND side IN ('LONG','SHORT') "
                "ORDER BY opened_at ASC"
            ).fetchall()
            return [dict(r) for r in rows]

    def mark_tv_tp1_partial(self, dedup_key: str) -> bool:
        """Flag a TV trade as a live runner (TP1 partial filled)."""
        with self._conn() as c:
            cur = c.execute(
                "UPDATE tv_trades SET result=? "
                "WHERE alert_dedup_key=? AND closed_at IS NULL",
                [RUNNER_RESULT, dedup_key],
            )
            return cur.rowcount > 0

    def close_tv_trade(self, dedup_key: str, result: str, r_realized: float,
                        close_price: float, close_ts: datetime | None = None) -> bool:
        """Atomic close for a TV trade. Idempotent."""
        ts_iso = (close_ts or datetime.now(timezone.utc)).isoformat()
        with self._conn() as c:
            cur = c.execute(
                "UPDATE tv_trades SET result=?, r_realized=?, close_price=?, "
                "closed_at=? WHERE alert_dedup_key=? AND closed_at IS NULL",
                [result, r_realized, close_price, ts_iso, dedup_key],
            )
            return cur.rowcount > 0

    def list_tv_trades(self, days: int = 30) -> dict[str, Any]:
        """All TV trades in the window + a performance summary."""
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        with self._conn() as c:
            rows = [dict(r) for r in c.execute(
                "SELECT * FROM tv_trades WHERE opened_at >= ? ORDER BY opened_at DESC",
                [since]).fetchall()]
        closed = [r for r in rows if r.get("closed_at") and r.get("r_realized") is not None]
        wins = sum(1 for r in closed if r["r_realized"] > 0)
        losses = sum(1 for r in closed if r["r_realized"] < 0)
        total_r = sum(r["r_realized"] for r in closed)
        return {
            "trades": rows,
            "summary": {
                "total": len(rows),
                "open": sum(1 for r in rows if not r.get("closed_at")),
                "resolved": len(closed),
                "wins": wins, "losses": losses,
                # WR excludes break-evens: W / (W + L). Matches dashboard.
                "win_rate": (wins / (wins + losses)) if (wins + losses) > 0 else 0,
                "total_r": round(total_r, 2),
                "avg_r": round(total_r / len(closed), 3) if closed else 0,
            },
        }

    def detector_perf_summary(
        self, days: int = 30,
        channel: str | None = "strict",
        source: str | None = None,
    ) -> dict[str, Any]:
        """Aggregate resolved-trade performance of the Hyperliquid detector
        (journal_entries) — for the TV-vs-detector comparison.

        Defaults to channel='strict' so the detector column matches the
        main dashboard's Performance card (which is strict-only by
        methodology — loose is research-only and never trades). Without
        the channel default, the TV vs Detector pane mixed strict + loose
        and showed inflated trade counts vs the main dashboard for the
        same window.

        source filter mirrors dashboard.py's _source_filter so this
        summary can be scoped to engine-only or paper-only just like
        every other dashboard surface.
        """
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        params: list[Any] = [since, *NON_TRADE_RESULTS]
        channel_clause = ""
        if channel in ("strict", "loose"):
            channel_clause = (
                " AND EXISTS (SELECT 1 FROM alerts a "
                "WHERE a.dedup_key = je.alert_dedup_key AND a.channel = ?)"
            )
            params.append(channel)
        source_clause = ""
        # The journal store doesn't have direct access to dashboard.py's
        # _source_filter helper, so inline the same EXISTS / NOT EXISTS
        # pattern against the live_orders table here.
        if source == "engine":
            source_clause = (
                " AND EXISTS (SELECT 1 FROM live_orders lo "
                "WHERE lo.alert_dedup_key = je.alert_dedup_key)"
            )
        elif source == "manual":
            source_clause = (
                " AND NOT EXISTS (SELECT 1 FROM live_orders lo "
                "WHERE lo.alert_dedup_key = je.alert_dedup_key)"
            )
        with self._conn() as c:
            rs = [r["r_realized"] for r in c.execute(
                f"SELECT r_realized FROM journal_entries je "
                f"WHERE closed_at >= ? AND r_realized IS NOT NULL "
                f"  AND {NON_TRADE_RESULT_FILTER_SQL} "
                f"  {EXCLUDE_SYNTHETIC_IMPORTS_JE}"
                f"  {channel_clause}{source_clause}",
                params).fetchall()]
        wins = sum(1 for r in rs if r > 0)
        losses = sum(1 for r in rs if r < 0)
        total_r = sum(rs)
        n = len(rs)
        return {
            "resolved": n, "wins": wins, "losses": losses,
            # WR excludes break-evens: W / (W + L)
            "win_rate": (wins / (wins + losses)) if (wins + losses) > 0 else 0,
            "total_r": round(total_r, 2),
            "avg_r": round(total_r / n, 3) if n else 0,
        }

    def list_journal(
        self, tab: str = "all", days: int | None = 14,
        timeframe: str | None = None, channel: str | None = None,
        grade: str | None = None, symbol: str | None = None,
        level_type: str | None = None, verification: str | None = None,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        """LEFT JOIN alerts × journal_entries — alerts without a journal row
        still appear (with NULL annotation fields)."""
        clauses, params = [], []
        if tab == "strict":
            clauses.append("a.channel = 'strict'")
        elif tab == "loose":
            clauses.append("a.channel = 'loose'")
        if days:
            since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
            clauses.append("a.ts >= ?"); params.append(since)
        if timeframe == "not_1m":
            clauses.append("a.timeframe NOT IN ('1m','5m')")
        elif timeframe == "1m_only":
            clauses.append("a.timeframe IN ('1m','5m')")
        elif timeframe:
            clauses.append("a.timeframe = ?"); params.append(timeframe)
        if channel:
            clauses.append("a.channel = ?"); params.append(channel)
        if grade:
            clauses.append("a.grade = ?"); params.append(grade)
        if symbol:
            clauses.append("a.symbol LIKE ?"); params.append(f"%{symbol}%")
        if level_type:
            clauses.append("(a.level_type = ? OR a.level_name = ?)")
            params.extend([level_type, level_type])
        if verification:
            clauses.append("j.verification_status = ?"); params.append(verification)
        where = "WHERE " + " AND ".join(clauses) if clauses else ""
        sql = f"""
            SELECT a.dedup_key, a.ping_number, a.ts, a.timeframe, a.channel,
                   COALESCE(a.channel_type, UPPER(a.channel)) AS channel_type,
                   a.symbol, a.side,
                   COALESCE(a.level_type, a.level_name) AS level_type,
                   a.level_name, a.level AS level_price,
                   a.deviation_pct, a.entry, a.sl, a.tp1, a.tp2, a.tp3,
                   a.tp_partial, a.risk_pts, a.sweep_ts, a.rr,
                   a.grade, a.grade_confidence, a.grade_reasoning,
                   a.grade_strength, a.grade_weakness, a.gated,
                   j.status, j.result, j.r_realized,
                   j.my_chart_confidence, j.notes, j.verification_status,
                   j.updated_at AS journal_updated_at,
                   j.opened_at, j.closed_at, j.close_price
            FROM alerts a
            LEFT JOIN journal_entries j ON j.alert_dedup_key = a.dedup_key
            {where}
            ORDER BY a.ts DESC LIMIT ?
        """
        params.append(limit)
        with self._conn() as c:
            return [dict(r) for r in c.execute(sql, params).fetchall()]

    def get_one(self, dedup_key: str) -> dict[str, Any] | None:
        with self._conn() as c:
            r = c.execute(
                "SELECT a.*, j.status, j.result, j.r_realized, j.my_chart_confidence, "
                "j.notes, j.verification_status, j.updated_at AS journal_updated_at "
                "FROM alerts a LEFT JOIN journal_entries j ON j.alert_dedup_key=a.dedup_key "
                "WHERE a.dedup_key = ?", [dedup_key]
            ).fetchone()
            return dict(r) if r else None

    # ---- Summary aggregation ----
    def pnl_simulation(
        self,
        starting_capital: float = 1000.0,
        risk_pct: float = 0.01,
        days: int = 30,
        channel: str | None = "strict",
        timeframe: str | None = None,
        grade: str | None = None,
        source: str | None = None,
    ) -> dict[str, Any]:
        """Simulate dollar PNL by compounding R-realized values against an
        equity curve.

        Model:
          - Start with `starting_capital` (default $1000)
          - Each trade risks `risk_pct` of CURRENT equity (default 1%)
          - After a trade closes, equity_after = equity × (1 + r_realized × risk_pct)
            (which is identical to equity + r_realized × risk_usd)
          - Trades processed in chronological order by closed_at

        Filters:
          - channel: 'strict' (default — what you'd actually trade) | 'loose' | None (both)
          - timeframe: same special values as elsewhere ("not_1m", "1m_only", or "1m" etc.)
          - grade: filter to A+ only, etc. — None = all grades except Fail
          - source: matches the dashboard's source filter:
              None / "" / "all"  → every journal entry
              "engine"           → only entries with a matching live_orders row
                                    (= engine actually placed on HL)
              "manual"           → only entries with NO matching live_orders row
                                    (= paper-tracker / TradeMonitor)
              Without this filter, sim totals don't agree with the main
              dashboard's Performance/R-curve when it's filtered to a
              specific source.
        """
        if starting_capital <= 0:
            raise ValueError("starting_capital must be positive")
        if not (0 < risk_pct < 1):
            raise ValueError("risk_pct must be between 0 and 1 (e.g., 0.01 for 1%)")
        tf_clause, tf_params = _tf_filter(timeframe)
        clauses, params = [], []
        if days:
            since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
            clauses.append("je.closed_at >= ?"); params.append(since)
        if channel in ("strict", "loose"):
            clauses.append("a.channel = ?"); params.append(channel)
        if grade:
            clauses.append("a.grade = ?"); params.append(grade)
        # Source filter — mirrors dashboard.py's _source_filter so the
        # Journal PNL tab counts the same population as the main
        # Performance/R-curve panels when they're scoped to engine-only
        # or manual-only.
        if source == "engine":
            clauses.append(
                "EXISTS (SELECT 1 FROM live_orders lo "
                "WHERE lo.alert_dedup_key = je.alert_dedup_key)")
        elif source == "manual":
            clauses.append(
                "NOT EXISTS (SELECT 1 FROM live_orders lo "
                "WHERE lo.alert_dedup_key = je.alert_dedup_key)")
        # Resolved-trade filter — must match dashboard.RESOLVED_FILTER
        # exactly so the Journal PNL tab agrees with the Dashboard
        # Performance card on which trades count.
        clauses.append("je.closed_at IS NOT NULL")
        clauses.append("je.r_realized IS NOT NULL")
        clauses.append(NON_TRADE_RESULT_FILTER_SQL)
        # Synthetic-import rows would pollute the per-channel/per-TF/per-
        # grade strategy compounding sim — drop them.
        clauses.append("je.alert_dedup_key NOT LIKE 'import:%'")
        # Fail-graded alerts never trade — exclude from $ compounding sim
        # so the simulation only reflects tradeable signals.
        clauses.append("(a.grade IS NULL OR a.grade <> 'Fail')")
        non_trade_params = list(NON_TRADE_RESULTS)
        where = "WHERE " + " AND ".join(clauses) + tf_clause if clauses else ""
        sql = f"""
            SELECT je.alert_dedup_key AS dedup_key,
                   je.closed_at, je.opened_at, je.result, je.r_realized,
                   je.close_price, je.net_pnl_usd, je.size_usd,
                   a.symbol, a.side, a.timeframe, a.channel, a.grade,
                   a.entry, a.sl, a.tp1, a.level_name
            FROM journal_entries je
            JOIN alerts a ON a.dedup_key = je.alert_dedup_key
            {where}
            ORDER BY je.closed_at ASC
        """
        with self._conn() as c:
            rows = [dict(r) for r in c.execute(
                sql, params + non_trade_params + tf_params).fetchall()]

        equity = float(starting_capital)
        peak = equity
        max_dd_usd = 0.0
        max_dd_pct = 0.0
        wins = losses = scratches = 0
        gross_won_usd = gross_lost_usd = 0.0
        trades: list[dict[str, Any]] = []
        equity_curve: list[dict[str, Any]] = [
            {"ts": None, "equity": round(starting_capital, 2), "label": "start"}
        ]

        for r in rows:
            r_val = float(r["r_realized"] or 0)
            risk_usd = equity * risk_pct
            # PURE R simulation. The whole point of this tab is "what
            # if I had risked X% per trade" — if we ever substitute
            # net_pnl_usd (the historical $ at whatever risk was used
            # historically), the risk_pct slider becomes a no-op for
            # those trades and the equity curve diverges from the
            # methodology's R signal. Always r × risk × equity.
            #
            # Consequence: BE trades contribute exactly $0, even if
            # they had a tiny fee loss in reality (net_pnl_usd != 0).
            # That's correct for a methodology simulator — fees are a
            # constant drag at any risk level and don't carry R signal.
            pnl_usd = r_val * risk_usd
            equity_before = equity
            equity += pnl_usd
            peak = max(peak, equity)
            dd_usd = peak - equity
            if dd_usd > max_dd_usd:
                max_dd_usd = dd_usd
                max_dd_pct = (dd_usd / peak * 100) if peak > 0 else 0
            if r_val > 0:
                wins += 1; gross_won_usd += pnl_usd
            elif r_val < 0:
                losses += 1; gross_lost_usd += pnl_usd  # negative
            else:
                scratches += 1
            trades.append({
                "ts": r["closed_at"],
                "opened_at": r["opened_at"],
                "symbol": r["symbol"], "side": r["side"],
                "timeframe": r["timeframe"], "channel": r["channel"],
                "grade": r["grade"], "level_name": r["level_name"],
                "result": r["result"], "r_realized": r_val,
                "risk_usd": round(risk_usd, 2),
                "pnl_usd": round(pnl_usd, 2),
                "equity_before": round(equity_before, 2),
                "equity_after": round(equity, 2),
            })
            equity_curve.append({
                "ts": r["closed_at"],
                "equity": round(equity, 2),
                "pnl_usd": round(pnl_usd, 2),
                "r_realized": r_val,
            })

        total_trades = wins + losses + scratches
        total_pnl_usd = equity - starting_capital
        total_pnl_pct = (total_pnl_usd / starting_capital * 100) if starting_capital > 0 else 0
        # Profit factor in dollar terms (mirrors R-based PF since they scale linearly)
        if gross_lost_usd < 0:
            profit_factor = abs(gross_won_usd / gross_lost_usd)
        elif gross_won_usd > 0:
            profit_factor = 999.0
        else:
            profit_factor = 0.0
        return {
            "starting_capital": starting_capital,
            "risk_pct": risk_pct,
            "ending_equity": round(equity, 2),
            "total_pnl_usd": round(total_pnl_usd, 2),
            "total_pnl_pct": round(total_pnl_pct, 3),
            "total_trades": total_trades,
            "wins": wins, "losses": losses, "scratches": scratches,
            # WR excludes break-evens (W / (W + L)) — matches the
            # convention used by dashboard.performance_metrics. A BE
            # exit isn't a loss, so it drops out of the rate.
            "win_rate": (wins / (wins + losses)) if (wins + losses) > 0 else 0,
            "gross_won_usd": round(gross_won_usd, 2),
            "gross_lost_usd": round(gross_lost_usd, 2),
            "max_drawdown_usd": round(max_dd_usd, 2),
            "max_drawdown_pct": round(max_dd_pct, 3),
            "profit_factor": round(profit_factor, 2) if profit_factor < 999 else 999,
            "peak_equity": round(peak, 2),
            "filters": {
                "channel": channel, "timeframe": timeframe or "all",
                "grade": grade, "days": days,
            },
            "trades": trades,
            "equity_curve": equity_curve,
        }

    def summary(self, days: int = 30, timeframe: str | None = None,
                  source: str | None = None) -> dict[str, Any]:
        """Aggregate performance metrics for the strict channel.

        Loose channel was retired. The returned dict still nests under
        `channels['strict']` for backward compat with the journal UI
        (which now renders only the strict card).

        Source filter mirrors the dashboard's Performance card so both
        surfaces report the same population by default.
        - None / "all" → no filter (every journal entry counts)
        - "engine"     → only entries with a matching live_orders row
        - "manual"     → only entries WITHOUT a live_orders row

        timeframe accepts: None / "" / "1m"... / "not_1m" / "1m_only".
        """
        tf_clause, tf_params = _tf_filter(timeframe)
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        # Source filter — uses an EXISTS subquery against live_orders
        # matched on alert_dedup_key. Mirrors dashboard._source_filter.
        if source == "engine":
            src_clause = (" AND EXISTS (SELECT 1 FROM live_orders lo "
                            "WHERE lo.alert_dedup_key = a.dedup_key) ")
        elif source == "manual":
            src_clause = (" AND NOT EXISTS (SELECT 1 FROM live_orders lo "
                            "WHERE lo.alert_dedup_key = a.dedup_key) ")
        else:
            src_clause = ""
        with self._conn() as c:
            channels = {}
            # Loose retired — strict only. Channels dict structure kept
            # so journal.html's renderSummary still finds channels.strict.
            for ch in ("strict",):
                base_params = [ch, since] + tf_params
                # Apply the same exclusions to total/pipeline as to the
                # rest so the numbers reconcile. Without this, total
                # counted synthetic-import + AI-Fail rows that pnl /
                # by_grade / by_tf dropped — sum-of-resolved didn't
                # match total-minus-pending.
                pipe = c.execute(
                    f"SELECT j.status, COUNT(*) AS n FROM alerts a "
                    f"LEFT JOIN journal_entries j ON j.alert_dedup_key=a.dedup_key "
                    f"WHERE a.channel=? AND a.ts>=?{tf_clause} "
                    f"  {EXCLUDE_SYNTHETIC_IMPORTS_A} "
                    f"  {EXCLUDE_FAIL_GRADE_A} "
                    f"  {src_clause} "
                    f"GROUP BY j.status",
                    base_params,
                ).fetchall()
                total = c.execute(
                    f"SELECT COUNT(*) AS n FROM alerts a "
                    f"WHERE a.channel=? AND a.ts>=?{tf_clause} "
                    f"  {EXCLUDE_SYNTHETIC_IMPORTS_A} "
                    f"  {EXCLUDE_FAIL_GRADE_A} "
                    f"  {src_clause}",
                    base_params,
                ).fetchone()["n"]
                pipeline = {(r["status"] or "Pending"): r["n"] for r in pipe}
                pnl = c.execute(
                    f"SELECT j.result, j.r_realized FROM alerts a "
                    f"JOIN journal_entries j ON j.alert_dedup_key=a.dedup_key "
                    f"WHERE a.channel=? AND a.ts>=?{tf_clause} AND j.r_realized IS NOT NULL "
                    f"  AND (j.result IS NULL OR ("
                    f"    j.result NOT IN {NON_TRADE_SQL_IN} "
                    f"    AND j.result NOT LIKE 'Engine skipped:%')) "
                    f"  {EXCLUDE_SYNTHETIC_IMPORTS_A} "
                    f"  {EXCLUDE_FAIL_GRADE_A} "
                    f"  {src_clause}",
                    base_params + list(NON_TRADE_RESULTS),
                ).fetchall()
                wins = sum(1 for r in pnl if r["r_realized"] > 0)
                losses = sum(1 for r in pnl if r["r_realized"] < 0)
                scratches = sum(1 for r in pnl if r["r_realized"] == 0)
                gross_won = sum(r["r_realized"] for r in pnl if r["r_realized"] > 0)
                gross_lost = sum(r["r_realized"] for r in pnl if r["r_realized"] < 0)
                net_r = gross_won + gross_lost
                resolved = wins + losses + scratches
                by_grade_rows = c.execute(
                    f"SELECT a.grade, j.r_realized FROM alerts a "
                    f"JOIN journal_entries j ON j.alert_dedup_key=a.dedup_key "
                    f"WHERE a.channel=? AND a.ts>=?{tf_clause} AND j.r_realized IS NOT NULL "
                    f"  AND (j.result IS NULL OR ("
                    f"    j.result NOT IN {NON_TRADE_SQL_IN} "
                    f"    AND j.result NOT LIKE 'Engine skipped:%')) "
                    f"  {EXCLUDE_SYNTHETIC_IMPORTS_A} "
                    f"  {EXCLUDE_FAIL_GRADE_A} "
                    f"  {src_clause}",
                    base_params + list(NON_TRADE_RESULTS),
                ).fetchall()
                by_grade: dict[str, dict[str, Any]] = {}
                for r in by_grade_rows:
                    g = r["grade"] or "(none)"
                    by_grade.setdefault(g, {"wins": 0, "losses": 0, "r_sum": 0.0, "n": 0})
                    by_grade[g]["n"] += 1
                    by_grade[g]["r_sum"] += r["r_realized"]
                    if r["r_realized"] > 0: by_grade[g]["wins"] += 1
                    elif r["r_realized"] < 0: by_grade[g]["losses"] += 1
                by_tf_rows = c.execute(
                    f"SELECT a.timeframe, j.r_realized FROM alerts a "
                    f"JOIN journal_entries j ON j.alert_dedup_key=a.dedup_key "
                    f"WHERE a.channel=? AND a.ts>=?{tf_clause} AND j.r_realized IS NOT NULL "
                    f"  AND (j.result IS NULL OR ("
                    f"    j.result NOT IN {NON_TRADE_SQL_IN} "
                    f"    AND j.result NOT LIKE 'Engine skipped:%')) "
                    f"  {EXCLUDE_SYNTHETIC_IMPORTS_A} "
                    f"  {EXCLUDE_FAIL_GRADE_A} "
                    f"  {src_clause}",
                    base_params + list(NON_TRADE_RESULTS),
                ).fetchall()
                by_tf: dict[str, dict[str, Any]] = {}
                for r in by_tf_rows:
                    tf = r["timeframe"]
                    by_tf.setdefault(tf, {"wins": 0, "losses": 0, "scratches": 0, "r_sum": 0.0, "n": 0})
                    by_tf[tf]["n"] += 1
                    by_tf[tf]["r_sum"] += r["r_realized"]
                    if r["r_realized"] > 0: by_tf[tf]["wins"] += 1
                    elif r["r_realized"] < 0: by_tf[tf]["losses"] += 1
                    else: by_tf[tf]["scratches"] += 1
                verif = c.execute(
                    f"SELECT j.verification_status, COUNT(*) AS n FROM alerts a "
                    f"LEFT JOIN journal_entries j ON j.alert_dedup_key=a.dedup_key "
                    f"WHERE a.channel=? AND a.ts>=?{tf_clause} "
                    f"  {EXCLUDE_SYNTHETIC_IMPORTS_A} "
                    f"  {EXCLUDE_FAIL_GRADE_A} "
                    f"  {src_clause} "
                    f"GROUP BY j.verification_status",
                    base_params,
                ).fetchall()
                channels[ch] = {
                    "total": total, "pipeline": pipeline,
                    "wins": wins, "losses": losses, "scratches": scratches,
                    "resolved": resolved,
                    # WR excludes break-evens: W / (W + L)
                    "win_rate": (wins / (wins + losses)) if (wins + losses) > 0 else 0,
                    "net_r": net_r, "gross_won": gross_won, "gross_lost": gross_lost,
                    "profit_factor": (gross_won / abs(gross_lost)) if gross_lost < 0 else (999.0 if gross_won > 0 else 0),
                    "by_grade": by_grade, "by_timeframe": by_tf,
                    "verification": {(r["verification_status"] or "Pending Resolution"): r["n"] for r in verif},
                }
        return {"days": days, "since": since, "timeframe_filter": timeframe or "all", "channels": channels}

    # ---- Lessons CRUD ----
    def list_lessons(self, category: str | None = None, severity: str | None = None,
                     status: str | None = None) -> list[dict[str, Any]]:
        clauses, params = [], []
        if category: clauses.append("category=?"); params.append(category)
        if severity: clauses.append("severity=?"); params.append(severity)
        if status:   clauses.append("status=?");   params.append(status)
        where = "WHERE " + " AND ".join(clauses) if clauses else ""
        with self._conn() as c:
            return [dict(r) for r in c.execute(
                f"SELECT * FROM lessons_learned {where} ORDER BY created_at DESC", params).fetchall()]

    def add_lesson(self, **fields: Any) -> int:
        required = {"category", "pattern", "description", "severity"}
        if not required.issubset(fields):
            raise ValueError(f"missing fields: {required - set(fields)}")
        with self._conn() as c:
            cur = c.execute(
                "INSERT INTO lessons_learned (category, pattern, description, pings_affected, severity, status) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                [fields["category"], fields["pattern"], fields["description"],
                 fields.get("pings_affected", ""), fields["severity"],
                 fields.get("status", "Open")],
            )
            return cur.lastrowid

    def replace_ai_lessons(self, lessons: list[dict[str, Any]]) -> int:
        """Atomically swap the AI-generated lesson set. Hand-entered lessons
        (source='manual') are untouched. Returns the count inserted."""
        now = datetime.now(timezone.utc).isoformat()
        inserted = 0
        with self._conn() as c:
            c.execute("DELETE FROM lessons_learned WHERE source='ai'")
            for L in lessons:
                pattern = (L.get("pattern") or "").strip()
                desc = (L.get("description") or "").strip()
                if not pattern or not desc:
                    continue
                c.execute(
                    "INSERT INTO lessons_learned (created_at, category, pattern, "
                    "description, pings_affected, severity, status, source) "
                    "VALUES (?,?,?,?,?,?,?,'ai')",
                    [now, (L.get("category") or "Insight").strip(), pattern, desc,
                     (L.get("pings_affected") or "").strip(),
                     (L.get("severity") or "Insight").strip(),
                     (L.get("status") or "Open").strip()],
                )
                inserted += 1
        return inserted

    def update_lesson(self, lesson_id: int, **fields: Any) -> bool:
        allowed = {"category", "pattern", "description", "pings_affected", "severity", "status"}
        clean = {k: v for k, v in fields.items() if k in allowed}
        if not clean: return False
        sets = ", ".join(f"{k}=?" for k in clean)
        vals = list(clean.values()) + [lesson_id]
        with self._conn() as c:
            cur = c.execute(f"UPDATE lessons_learned SET {sets} WHERE id=?", vals)
            return cur.rowcount > 0

    # ---- Rejected alerts ----
    def add_rejected(self, rj: dict[str, Any]) -> None:
        with self._conn() as c:
            c.execute(
                "INSERT INTO rejected_alerts (ts, symbol, timeframe, channel, side, "
                "sweep_name, sweep_level, entry, sl, tp1, reason, bar_ts) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [rj.get("ts") or datetime.now(timezone.utc).isoformat(),
                 rj.get("symbol"), rj.get("timeframe"), rj.get("channel"), rj.get("side"),
                 rj.get("sweep_name"), rj.get("sweep_level"),
                 rj.get("entry"), rj.get("sl"), rj.get("tp1"), rj.get("reason"),
                 rj.get("bar_ts")],
            )

    def list_rejected(self, days: int = 7, limit: int = 200) -> list[dict[str, Any]]:
        since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        with self._conn() as c:
            return [dict(r) for r in c.execute(
                "SELECT * FROM rejected_alerts WHERE ts >= ? ORDER BY ts DESC LIMIT ?",
                [since, limit]).fetchall()]

    # ---- AI summary cache ----
    def get_cached_ai_summary(self, days: int, max_age_seconds: int = 6 * 3600
                              ) -> dict[str, Any] | None:
        """Return the most recent cached summary for `days` if it's still fresh."""
        with self._conn() as c:
            r = c.execute(
                "SELECT body_md, created_at FROM journal_ai_summary "
                "WHERE days=? ORDER BY id DESC LIMIT 1", [days]).fetchone()
        if not r:
            return None
        try:
            created = datetime.fromisoformat(r["created_at"])
            if created.tzinfo is None:
                created = created.replace(tzinfo=timezone.utc)
            age = (datetime.now(timezone.utc) - created).total_seconds()
        except Exception:
            age = 1e9
        if age > max_age_seconds:
            return None
        return {"body_md": r["body_md"], "created_at": r["created_at"],
                "age_seconds": int(age), "cached": True}

    def save_ai_summary(self, days: int, body_md: str) -> None:
        with self._conn() as c:
            c.execute(
                "INSERT INTO journal_ai_summary (days, body_md, created_at) VALUES (?, ?, ?)",
                [days, body_md, datetime.now(timezone.utc).isoformat()])
            # Keep table small: only retain the last 5 entries per `days` bucket.
            c.execute(
                "DELETE FROM journal_ai_summary WHERE days=? AND id NOT IN "
                "(SELECT id FROM journal_ai_summary WHERE days=? ORDER BY id DESC LIMIT 5)",
                [days, days])

    # ---- Assign ping_number for a brand-new alert ----
    def assign_ping_number(self, dedup_key: str, channel: str) -> int:
        with self._conn() as c:
            existing = c.execute("SELECT ping_number FROM alerts WHERE dedup_key=?",
                                 [dedup_key]).fetchone()
            if existing and existing["ping_number"] is not None:
                return existing["ping_number"]
            max_pn = c.execute("SELECT COALESCE(MAX(ping_number), 0) AS m FROM alerts WHERE channel=?",
                               [channel]).fetchone()["m"]
            pn = max_pn + 1
            c.execute(
                "UPDATE alerts SET ping_number=?, channel_type=? WHERE dedup_key=?",
                [pn, channel.upper(), dedup_key],
            )
            return pn


# ============================================================================
# Pydantic payloads
# ============================================================================
class JournalPatch(BaseModel):
    status: str | None = None
    result: str | None = None
    r_realized: float | None = None
    my_chart_confidence: str | None = None
    notes: str | None = None
    verification_status: str | None = None


class LessonCreate(BaseModel):
    category: str
    pattern: str
    description: str
    pings_affected: str | None = None
    severity: str
    status: str | None = "Open"


class LessonPatch(BaseModel):
    category: str | None = None
    pattern: str | None = None
    description: str | None = None
    pings_affected: str | None = None
    severity: str | None = None
    status: str | None = None


# ============================================================================
# AI journal summary
# ============================================================================
JOURNAL_SUMMARY_PROMPT = """You are reviewing a crypto trader's leverage trading
journal. They use ICT / Liquidity Conceptives methodology: sweep + reclaim + FVG.
Two channels — STRICT (high-confidence, target tradeable) and LOOSE (research-only,
NEVER traded). They run a Phase 1 alerts-only bot that auto-grades each ping A+/A/B/C/Fail.

Write a concise journal review for the last {period_days} days as MARKDOWN.

Format requirements (STRICT):
- Three sections, in this order, using these exact headers:
  ### Bottom Line
  ### What's Working
  ### What Needs Attention
- Each section: 1-3 short bullets. Each bullet cites at least one specific
  number from the data (win rate %, net R, count, grade letter, timeframe, etc.)
- Total length under 250 words. No fluff. No hedging ("it seems", "perhaps").
- Do NOT repeat the raw stats tables — synthesize and interpret.
- If `resolved_trades_count` < 10, the Bottom Line bullet must say
  "Sample too small (n=X) — early signal only" and recommend what to track
  going forward.
- If there's an obvious calibration gap (e.g. A+ grade not winning more than B),
  surface it under "What Needs Attention".
- If a lesson is marked Critical and still Open, surface it.
- Be direct. The trader needs honest feedback, not encouragement.

DATA — performance summary (both channels):
{summary_json}

RECENT RESOLVED TRADES (most recent 20, oldest first):
{recent_trades_json}

ACTIVE LESSONS LEARNED (only Critical / High severity, only Open / In Progress):
{lessons_json}

Output the markdown directly — no fenced code blocks, no preamble."""


async def generate_journal_summary(client: Any, store: JournalStore, days: int = 30
                                    ) -> tuple[str | None, str | None]:
    """Pull journal aggregates, send to Claude, return markdown body.

    Returns (body_md, error). On success: (markdown_str, None). On failure:
    (None, error_string).
    """
    try:
        summary = store.summary(days=days)
        recent = store.list_journal(tab="all", days=days, limit=200)
        # Keep only resolved trades for the "recent_trades" sample — Pending
        # rows don't teach the model anything.
        resolved = [r for r in recent
                    if (r.get("result") or "").lower() not in ("", "pending")]
        resolved.sort(key=lambda r: r.get("ts") or "")  # oldest first
        trades_sample = [
            {"ts": r.get("ts"), "tf": r.get("timeframe"), "ch": r.get("channel"),
             "sym": r.get("symbol"), "side": r.get("side"),
             "level": r.get("level_type"), "grade": r.get("grade"),
             "conf": r.get("grade_confidence"), "result": r.get("result"),
             "r": r.get("r_realized"), "verif": r.get("verification_status"),
             "notes": (r.get("notes") or "")[:200]}
            for r in resolved[-20:]
        ]
        all_lessons = store.list_lessons()
        active_lessons = [
            {"pattern": L["pattern"], "severity": L["severity"],
             "status": L["status"], "category": L["category"],
             "description": L["description"][:300],
             "pings": L.get("pings_affected", "")}
            for L in all_lessons
            if L.get("severity") in ("Critical", "High")
            and L.get("status") in ("Open", "In Progress")
        ]
        # Compact summary blob — strict only (loose retired).
        summary_compact = {
            "days": days,
            "resolved_trades_count": summary["channels"].get("strict", {}).get("resolved", 0),
            "strict": summary["channels"].get("strict", {}),
        }
    except Exception as e:
        log.exception("Journal AI summary: store query failed")
        return None, f"store query failed: {type(e).__name__}: {e}"

    prompt = (JOURNAL_SUMMARY_PROMPT
              .replace("{period_days}", str(days))
              .replace("{summary_json}", json.dumps(summary_compact, indent=2, default=str))
              .replace("{recent_trades_json}", json.dumps(trades_sample, indent=2, default=str))
              .replace("{lessons_json}", json.dumps(active_lessons, indent=2, default=str)))

    _model = os.environ.get("ANTHROPIC_MODEL", "claude-opus-4-8")

    def _call() -> Any:
        return client.messages.create(
            model=_model,
            max_tokens=1200,
            messages=[{"role": "user", "content": prompt}],
        )

    try:
        msg = await asyncio.to_thread(_call)
    except Exception as e:
        log.exception("Journal AI summary: Anthropic API call failed")
        return None, f"anthropic api: {type(e).__name__}: {e}"

    # Extract text from the response (Claude SDK returns a list of content blocks)
    try:
        parts = []
        for block in msg.content:
            text = getattr(block, "text", None)
            if text:
                parts.append(text)
        body_md = "\n".join(parts).strip()
    except Exception as e:
        log.exception("Journal AI summary: response extraction failed")
        return None, f"response extraction failed: {type(e).__name__}: {e}"

    if not body_md:
        return None, "model returned no text"

    # Strip fenced code block if the model wrapped its output.
    if body_md.startswith("```"):
        parts = body_md.split("```")
        if len(parts) >= 2:
            body_md = parts[1]
            if body_md.startswith("markdown"):
                body_md = body_md[8:]
            body_md = body_md.strip()

    try:
        store.save_ai_summary(days, body_md)
    except Exception as e:
        log.warning("Journal AI summary: cache save failed: %s", e)

    return body_md, None


# ---------------------------------------------------------------------------
# Self-learning lessons — Claude distils trade data into structured lessons
# ---------------------------------------------------------------------------
AUTO_LESSONS_PROMPT = """You are the self-learning component of an automated ICT / Liquidity-Conceptives crypto alert system. Analyze the trading data below and distil it into concrete, actionable LESSONS the system and its operator should learn from.

PERFORMANCE SUMMARY ({period_days}d):
{summary_json}

RECENT RESOLVED TRADES (oldest to newest):
{recent_trades_json}

Return ONLY a JSON array of 4-8 lesson objects — no prose, no markdown fences. Each object has exactly these keys:
  "category": one of "Signal Quality", "TP/SL Geometry", "Execution Rule", "Bot Bug", "Insight", "Process"
  "pattern": short title naming the pattern (<= 70 chars)
  "severity": one of "Critical", "High", "Medium", "Low", "Insight"
  "description": 2-4 sentences — be specific, cite the numbers / timeframes / grades that support it, and state what to change.

Focus strictly on what the DATA shows: which grades, timeframes or channels win or lose; TP/SL geometry problems; confidence calibration; anything systematically off. If the sample is too thin for a confident conclusion, say so explicitly in a Low or Insight lesson rather than inventing patterns."""


async def generate_auto_lessons(client: Any, store: "JournalStore", days: int = 30
                                 ) -> tuple[int, str | None]:
    """Analyze journal data with Claude and (re)write the AI lesson set.
    Returns (count_written, error)."""
    try:
        summary = store.summary(days=days)
        recent = store.list_journal(tab="all", days=days, limit=200)
        resolved = [r for r in recent
                    if (r.get("result") or "").lower() not in ("", "pending")]
        resolved.sort(key=lambda r: r.get("ts") or "")
        trades_sample = [
            {"tf": r.get("timeframe"), "ch": r.get("channel"), "sym": r.get("symbol"),
             "side": r.get("side"), "level": r.get("level_type"), "grade": r.get("grade"),
             "conf": r.get("grade_confidence"), "result": r.get("result"),
             "r": r.get("r_realized")}
            for r in resolved[-40:]
        ]
        summary_compact = {
            "days": days,
            "strict": summary["channels"].get("strict", {}),
        }
    except Exception as e:
        log.exception("auto-lessons: store query failed")
        return 0, f"store query failed: {type(e).__name__}: {e}"

    prompt = (AUTO_LESSONS_PROMPT
              .replace("{period_days}", str(days))
              .replace("{summary_json}", json.dumps(summary_compact, indent=2, default=str))
              .replace("{recent_trades_json}", json.dumps(trades_sample, indent=2, default=str)))

    _model = os.environ.get("ANTHROPIC_MODEL", "claude-opus-4-8")

    def _call() -> Any:
        return client.messages.create(
            model=_model, max_tokens=1600,
            messages=[{"role": "user", "content": prompt}],
        )
    try:
        msg = await asyncio.to_thread(_call)
    except Exception as e:
        log.exception("auto-lessons: anthropic call failed")
        return 0, f"anthropic api: {type(e).__name__}: {e}"

    try:
        text = "".join(getattr(b, "text", "") or "" for b in msg.content).strip()
        if text.startswith("```"):
            seg = text.split("```")
            if len(seg) >= 2:
                text = seg[1]
                if text.startswith("json"):
                    text = text[4:]
                text = text.strip()
        lessons = json.loads(text)
        if not isinstance(lessons, list):
            return 0, "model did not return a JSON array"
    except Exception as e:
        log.exception("auto-lessons: parse failed")
        return 0, f"parse failed: {type(e).__name__}: {e}"

    try:
        n = store.replace_ai_lessons(lessons)
    except Exception as e:
        log.exception("auto-lessons: write failed")
        return 0, f"write failed: {type(e).__name__}: {e}"
    log.info("auto-lessons: wrote %d AI lessons", n)
    return n, None


async def auto_lessons_loop(client: Any, store: "JournalStore",
                             interval_hours: float = 6.0) -> None:
    """Background task: periodically regenerate the AI lesson set so the
    Lessons tab self-updates from the trade data without manual triggers."""
    await asyncio.sleep(180)  # let startup settle before the first run
    while True:
        try:
            _, err = await generate_auto_lessons(client, store)
            if err:
                log.warning("auto-lessons loop: %s", err)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.exception("auto-lessons loop error: %s", e)
        await asyncio.sleep(interval_hours * 3600)


# ============================================================================
# FastAPI router
# ============================================================================
def make_journal_router(store: JournalStore, secret: str,
                         anthropic_client: Any = None) -> APIRouter:
    router = APIRouter(prefix="/journal")

    def _check(s: str) -> None:
        if s != secret:
            raise HTTPException(status_code=401, detail="bad secret")

    @router.get("", response_class=HTMLResponse)
    @router.get("/", response_class=HTMLResponse)
    async def page(secret: str = Query(...)):
        _check(secret)
        html_path = Path(__file__).parent / "journal.html"
        # no-store: browsers must re-fetch on every visit so UI updates
        # appear immediately after deploys instead of waiting for the user
        # to remember to hard-refresh.
        return HTMLResponse(html_path.read_text(),
                             headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"})

    @router.get("/api/list")
    async def api_list(
        secret: str = Query(...),
        tab: str = Query("all"),
        days: int = Query(14, ge=1, le=180),
        timeframe: str | None = Query(None),
        channel: str | None = Query(None),
        grade: str | None = Query(None),
        symbol: str | None = Query(None),
        level_type: str | None = Query(None),
        verification: str | None = Query(None),
        limit: int = Query(500, ge=1, le=2000),
    ):
        _check(secret)
        rows = store.list_journal(
            tab=tab, days=days, timeframe=timeframe, channel=channel,
            grade=grade, symbol=symbol, level_type=level_type,
            verification=verification, limit=limit,
        )
        return {"ok": True, "count": len(rows), "rows": rows}

    @router.get("/api/summary")
    async def api_summary(secret: str = Query(...),
                           days: int = Query(30, ge=1, le=180),
                           timeframe: str | None = Query(None),
                           source: str | None = Query(None)):
        _check(secret)
        return {"ok": True,
                **store.summary(days, timeframe=timeframe, source=source)}

    @router.get("/api/pnl")
    async def api_pnl(
        secret: str = Query(...),
        starting_capital: float = Query(1000.0, gt=0, le=1_000_000),
        risk_pct: float = Query(0.01, gt=0, lt=1),
        days: int = Query(30, ge=1, le=365),
        channel: str | None = Query("strict"),
        timeframe: str | None = Query(None),
        grade: str | None = Query(None),
        source: str | None = Query(None),
    ):
        """PNL simulator: compound R-realized values against an equity curve.

        Defaults: $1000 base, 1% risk/trade, STRICT only, last 30 days.
        Returns full ledger + equity curve + summary metrics.

        Pass source=engine to match the main dashboard's Performance
        view when it's filtered to only engine-traded entries."""
        _check(secret)
        try:
            return {"ok": True, **store.pnl_simulation(
                starting_capital=starting_capital, risk_pct=risk_pct,
                days=days, channel=channel,
                timeframe=timeframe, grade=grade, source=source,
            )}
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

    @router.get("/api/methodology")
    async def api_methodology(secret: str = Query(...)):
        _check(secret)
        return {"ok": True, **METHODOLOGY}

    @router.post("/api/repair")
    async def api_repair(secret: str = Query(...)):
        """Create journal_entries rows for any alerts that don't have one
        (orphans from backfill or transient dispatch errors)."""
        _check(secret)
        return {"ok": True, "repaired": store.repair_missing_entries()}

    @router.get("/api/ai-summary")
    async def api_ai_summary(secret: str = Query(...),
                              days: int = Query(30, ge=1, le=180),
                              force: bool = Query(False)):
        """Cached AI-generated summary of the journal for the past N days.

        Cache TTL: 6 hours. Pass `force=true` to bypass and regenerate.
        Returns 503 if ANTHROPIC_API_KEY is not configured.
        """
        _check(secret)
        if not anthropic_client:
            raise HTTPException(status_code=503,
                detail="AI summary unavailable: ANTHROPIC_API_KEY not configured")
        if not force:
            cached = store.get_cached_ai_summary(days)
            if cached:
                return {"ok": True, **cached, "days": days}
        body, err = await generate_journal_summary(anthropic_client, store, days=days)
        if err:
            # If we have a stale cache fall back to it rather than erroring out.
            stale = store.get_cached_ai_summary(days, max_age_seconds=7 * 86400)
            if stale:
                return {"ok": True, **stale, "days": days,
                        "error": f"refresh failed, showing stale: {err}"}
            raise HTTPException(status_code=502, detail=err)
        return {"ok": True, "body_md": body, "days": days,
                "created_at": datetime.now(timezone.utc).isoformat(),
                "age_seconds": 0, "cached": False}

    @router.patch("/api/entries/{dedup_key:path}")
    async def api_patch_entry(dedup_key: str, payload: JournalPatch,
                               secret: str = Query(...)):
        _check(secret)
        row = store.get_one(dedup_key)
        if not row:
            raise HTTPException(status_code=404, detail="alert not found")
        # Ensure a journal_entry exists before patching
        store.ensure_entry(dedup_key, row)
        fields = payload.model_dump(exclude_none=True)
        if not fields:
            return {"ok": True, "changed": False}
        ok = store.update_entry(dedup_key, **fields)
        return {"ok": True, "changed": ok}

    @router.get("/api/lessons")
    async def api_lessons(
        secret: str = Query(...),
        category: str | None = Query(None),
        severity: str | None = Query(None),
        status: str | None = Query(None),
    ):
        _check(secret)
        return {"ok": True, "lessons": store.list_lessons(category, severity, status)}

    @router.post("/api/auto-lessons")
    async def api_auto_lessons(secret: str = Query(...)):
        """Regenerate the AI lesson set from current trade data. Hand-entered
        lessons are left untouched."""
        _check(secret)
        if anthropic_client is None:
            raise HTTPException(status_code=503, detail="ANTHROPIC_API_KEY not configured")
        n, err = await generate_auto_lessons(anthropic_client, store)
        if err:
            raise HTTPException(status_code=502, detail=err)
        return {"ok": True, "lessons_written": n}

    @router.post("/api/lessons")
    async def api_create_lesson(payload: LessonCreate, secret: str = Query(...)):
        _check(secret)
        try:
            lid = store.add_lesson(**payload.model_dump())
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        return {"ok": True, "id": lid}

    @router.patch("/api/lessons/{lesson_id}")
    async def api_patch_lesson(lesson_id: int, payload: LessonPatch,
                                secret: str = Query(...)):
        _check(secret)
        fields = payload.model_dump(exclude_none=True)
        if not fields:
            return {"ok": True, "changed": False}
        ok = store.update_lesson(lesson_id, **fields)
        return {"ok": True, "changed": ok}

    @router.get("/api/rejected")
    async def api_rejected(secret: str = Query(...), days: int = Query(7, ge=1, le=60)):
        _check(secret)
        return {"ok": True, "rejected": store.list_rejected(days)}

    @router.get("/api/shadow")
    async def api_shadow(secret: str = Query(...), days: int = Query(90, ge=1, le=365)):
        """Shadow trades — Fail-graded setups paper-tracked to show how they
        would have performed. Kept entirely separate from real stats."""
        _check(secret)
        return {"ok": True, **store.list_shadow_trades(days=days)}

    @router.get("/api/tv-compare")
    async def api_tv_compare(
        secret: str = Query(...),
        days: int = Query(30, ge=1, le=365),
        channel: str | None = Query("strict"),
        source: str | None = Query(None),
    ):
        """Side-by-side: the legacy TradingView /tv feed (paper-tracked in its
        own isolated table) vs the Hyperliquid detector's real performance.

        Detector side defaults to channel='strict' to match the main
        dashboard's Performance view (loose is research-only). Pass
        source=engine to scope the detector column to engine-traded rows.
        """
        _check(secret)
        tv = store.list_tv_trades(days=days)
        return {"ok": True, "days": days,
                "tv": tv,
                "detector": store.detector_perf_summary(
                    days=days, channel=channel, source=source),
                "detector_filter": {
                    "channel": channel or "all",
                    "source": source or "all",
                }}

    @router.get("/api/export.csv", response_class=PlainTextResponse)
    async def api_export_csv(
        secret: str = Query(...),
        tab: str = Query("all"),
        days: int = Query(30, ge=1, le=365),
    ):
        _check(secret)
        rows = store.list_journal(tab=tab, days=days, limit=2000)
        buf = io.StringIO()
        cols = ["ping_number", "ts", "timeframe", "channel_type", "symbol", "side",
                "level_type", "level_price", "deviation_pct", "entry", "sl",
                "tp_partial", "tp1", "tp2", "tp3", "risk_pts", "rr",
                "grade", "grade_confidence", "status", "result", "r_realized",
                "my_chart_confidence", "notes", "verification_status"]
        w = csv.writer(buf)
        w.writerow(cols)
        for r in rows:
            w.writerow([r.get(c, "") if r.get(c) is not None else "" for c in cols])
        return PlainTextResponse(
            buf.getvalue(),
            headers={"Content-Disposition": f'attachment; filename="journal_{tab}.csv"'},
            media_type="text/csv",
        )

    @router.get("/api/export.xlsx")
    async def api_export_xlsx(secret: str = Query(...), days: int = Query(30, ge=1, le=365)):
        _check(secret)
        try:
            from openpyxl import Workbook
            from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
            from openpyxl.utils import get_column_letter
        except ImportError:
            raise HTTPException(status_code=501, detail="openpyxl not installed")

        # Faithful replica of the trade_journal.xlsx column set from §3.2 of the
        # spec: 26 columns in spec order. "Time UTC" renamed to "Time ET" since
        # we now display in ET — values are ET wall-clock so the column label
        # has to match. Everything else (column names, order) matches exactly.
        TAB_COLS = [
            "Ping #", "Date", "Time ET", "Timeframe", "Channel Type", "Symbol",
            "Side", "Level Type", "Level Price", "Deviation %", "Entry", "SL",
            "TP1", "TP2", "TP3", "Risk (pts)", "TP1 Reward (pts)", "R:R (TP1)",
            "AI Grade", "AI Confidence %", "Status", "Result", "R Realized",
            "My Chart Confidence", "Issues / Notes", "Verification Status",
        ]

        # ---- Formatting helpers ----
        header_font = Font(bold=True, color="FFFFFF", size=11)
        header_fill = PatternFill("solid", fgColor="1F2937")
        header_align = Alignment(horizontal="left", vertical="center")
        section_font = Font(bold=True, size=12, color="0891B2")
        title_font = Font(bold=True, size=14)
        thin_border = Border(bottom=Side(style="thin", color="E5E7EB"))

        def style_header(ws, ncols):
            for c in range(1, ncols + 1):
                cell = ws.cell(row=1, column=c)
                cell.font = header_font
                cell.fill = header_fill
                cell.alignment = header_align
            ws.freeze_panes = "A2"

        def autosize(ws, max_width=40):
            for col_cells in ws.columns:
                length = max((len(str(c.value)) if c.value is not None else 0)
                             for c in col_cells)
                col_letter = get_column_letter(col_cells[0].column)
                ws.column_dimensions[col_letter].width = min(max(length + 2, 10), max_width)

        wb = Workbook()

        # ---- STRICT / LOOSE / All Pings sheets ----
        for tab_name in ("strict", "loose", "all"):
            sheet_name = {"strict": "STRICT", "loose": "LOOSE", "all": "All Pings"}[tab_name]
            ws = wb.active if tab_name == "strict" else wb.create_sheet(sheet_name)
            if tab_name == "strict":
                ws.title = "STRICT"
            ws.append(TAB_COLS)
            rows = store.list_journal(tab=tab_name, days=days, limit=4000)
            for r in rows:
                ts_raw = r.get("ts") or ""
                try:
                    et = to_et(ts_raw)
                    date_part = et.strftime("%Y-%m-%d")
                    time_part = et.strftime("%H:%M")
                except Exception:
                    date_part = ts_raw[:10]; time_part = ts_raw[11:16]
                # Compute TP1 Reward (pts) and R:R (TP1) — match the original
                # spreadsheet's formula columns.
                entry = r.get("entry"); sl = r.get("sl"); tp1 = r.get("tp1")
                risk_pts = r.get("risk_pts")
                if risk_pts is None and entry is not None and sl is not None:
                    risk_pts = abs(entry - sl)
                tp1_reward = abs(tp1 - entry) if (tp1 is not None and entry is not None) else None
                rr_tp1 = (tp1_reward / risk_pts) if (tp1_reward and risk_pts) else None
                ws.append([
                    r.get("ping_number"), date_part, time_part, r.get("timeframe"),
                    r.get("channel_type"), r.get("symbol"), r.get("side"),
                    r.get("level_type"), r.get("level_price"), r.get("deviation_pct"),
                    entry, sl, tp1, r.get("tp2"), r.get("tp3"),
                    round(risk_pts, 4) if risk_pts is not None else None,
                    round(tp1_reward, 4) if tp1_reward is not None else None,
                    round(rr_tp1, 2) if rr_tp1 is not None else None,
                    r.get("grade"), r.get("grade_confidence"),
                    r.get("status"), r.get("result"), r.get("r_realized"),
                    r.get("my_chart_confidence"), r.get("notes"), r.get("verification_status"),
                ])
            style_header(ws, len(TAB_COLS))
            autosize(ws)

        # ---- Summary sheet (live-computed from journal_entries × alerts) ----
        ws = wb.create_sheet("Summary")
        s = store.summary(days=days)
        strict = s["channels"].get("strict", {})
        loose  = s["channels"].get("loose", {})
        ws["A1"] = f"Performance Summary — Last {days} days"
        ws["A1"].font = title_font
        ws.merge_cells("A1:D1")

        def section(row, title):
            cell = ws.cell(row=row, column=1, value=title)
            cell.font = section_font
            return row + 1

        def kv_table(row, title, rows_data):
            row = section(row, title)
            ws.cell(row=row, column=1, value="Metric").font = header_font
            ws.cell(row=row, column=1).fill = header_fill
            ws.cell(row=row, column=2, value="STRICT").font = header_font
            ws.cell(row=row, column=2).fill = header_fill
            ws.cell(row=row, column=3, value="LOOSE").font = header_font
            ws.cell(row=row, column=3).fill = header_fill
            row += 1
            for label, sv, lv in rows_data:
                ws.cell(row=row, column=1, value=label)
                ws.cell(row=row, column=2, value=sv)
                ws.cell(row=row, column=3, value=lv)
                row += 1
            return row + 1

        cur = 3
        # Pipeline section
        all_status_keys = sorted(set((strict.get("pipeline") or {}).keys()) |
                                 set((loose.get("pipeline") or {}).keys()))
        pipeline_data = [(k, (strict.get("pipeline") or {}).get(k, 0),
                              (loose.get("pipeline") or {}).get(k, 0))
                         for k in all_status_keys]
        pipeline_data.insert(0, ("Total Pings", strict.get("total", 0), loose.get("total", 0)))
        cur = kv_table(cur, "PIPELINE", pipeline_data)

        # P&L section
        def _pct(v): return f"{(v or 0) * 100:.1f}%"
        def _r(v): return f"{(v or 0):+.2f}R"
        cur = kv_table(cur, "P&L PERFORMANCE", [
            ("Wins (TP1+)", strict.get("wins", 0), loose.get("wins", 0)),
            ("Losses (SL)", strict.get("losses", 0), loose.get("losses", 0)),
            ("Scratches (time-stop / BE)", strict.get("scratches", 0), loose.get("scratches", 0)),
            ("Resolved trades", strict.get("resolved", 0), loose.get("resolved", 0)),
            ("Win rate", _pct(strict.get("win_rate")), _pct(loose.get("win_rate"))),
            ("Net R", _r(strict.get("net_r")), _r(loose.get("net_r"))),
            ("Gross R won", _r(strict.get("gross_won")), _r(loose.get("gross_won"))),
            ("Gross R lost", _r(strict.get("gross_lost")), _r(loose.get("gross_lost"))),
            ("Profit factor",
             "∞" if (strict.get("profit_factor") or 0) >= 999 else f"{(strict.get('profit_factor') or 0):.2f}",
             "∞" if (loose.get("profit_factor") or 0) >= 999 else f"{(loose.get('profit_factor') or 0):.2f}"),
        ])

        # By grade
        cur = section(cur, "BY AI GRADE")
        ws.cell(row=cur, column=1, value="Grade").font = header_font
        ws.cell(row=cur, column=1).fill = header_fill
        ws.cell(row=cur, column=2, value="STRICT W/L/n").font = header_font
        ws.cell(row=cur, column=2).fill = header_fill
        ws.cell(row=cur, column=3, value="STRICT Net R").font = header_font
        ws.cell(row=cur, column=3).fill = header_fill
        ws.cell(row=cur, column=4, value="LOOSE W/L/n").font = header_font
        ws.cell(row=cur, column=4).fill = header_fill
        ws.cell(row=cur, column=5, value="LOOSE Net R").font = header_font
        ws.cell(row=cur, column=5).fill = header_fill
        cur += 1
        all_grades = sorted(set((strict.get("by_grade") or {}).keys()) |
                            set((loose.get("by_grade") or {}).keys()))
        for g in all_grades:
            sv = (strict.get("by_grade") or {}).get(g, {})
            lv = (loose.get("by_grade") or {}).get(g, {})
            ws.cell(row=cur, column=1, value=g)
            ws.cell(row=cur, column=2,
                value=f"{sv.get('wins',0)}/{sv.get('losses',0)}/{sv.get('n',0)}" if sv else "—")
            ws.cell(row=cur, column=3, value=f"{sv.get('r_sum', 0):+.2f}" if sv else "—")
            ws.cell(row=cur, column=4,
                value=f"{lv.get('wins',0)}/{lv.get('losses',0)}/{lv.get('n',0)}" if lv else "—")
            ws.cell(row=cur, column=5, value=f"{lv.get('r_sum', 0):+.2f}" if lv else "—")
            cur += 1
        cur += 1

        # By timeframe
        cur = section(cur, "BY TIMEFRAME")
        tf_header = ["TF", "STRICT W/L/S", "STRICT Net R", "STRICT WR",
                     "LOOSE W/L/S", "LOOSE Net R", "LOOSE WR"]
        for i, h in enumerate(tf_header, 1):
            ws.cell(row=cur, column=i, value=h).font = header_font
            ws.cell(row=cur, column=i).fill = header_fill
        cur += 1
        all_tfs = sorted(set((strict.get("by_timeframe") or {}).keys()) |
                         set((loose.get("by_timeframe") or {}).keys()),
                         key=lambda x: ["1m","5m","15m","30m","1h","4h","1d"].index(x)
                            if x in ["1m","5m","15m","30m","1h","4h","1d"] else 99)
        for tf in all_tfs:
            sv = (strict.get("by_timeframe") or {}).get(tf, {})
            lv = (loose.get("by_timeframe") or {}).get(tf, {})
            def _wls(d): return f"{d.get('wins',0)}/{d.get('losses',0)}/{d.get('scratches',0)}" if d else "—"
            def _wrate(d):
                if not d or not d.get('n'): return "—"
                return f"{d['wins']/d['n']*100:.0f}%"
            ws.cell(row=cur, column=1, value=tf)
            ws.cell(row=cur, column=2, value=_wls(sv))
            ws.cell(row=cur, column=3, value=f"{sv.get('r_sum', 0):+.2f}" if sv else "—")
            ws.cell(row=cur, column=4, value=_wrate(sv))
            ws.cell(row=cur, column=5, value=_wls(lv))
            ws.cell(row=cur, column=6, value=f"{lv.get('r_sum', 0):+.2f}" if lv else "—")
            ws.cell(row=cur, column=7, value=_wrate(lv))
            cur += 1
        cur += 1

        # Verification status counts
        cur = section(cur, "VERIFICATION STATUS")
        ws.cell(row=cur, column=1, value="Status").font = header_font
        ws.cell(row=cur, column=1).fill = header_fill
        ws.cell(row=cur, column=2, value="STRICT").font = header_font
        ws.cell(row=cur, column=2).fill = header_fill
        ws.cell(row=cur, column=3, value="LOOSE").font = header_font
        ws.cell(row=cur, column=3).fill = header_fill
        cur += 1
        all_verif = sorted(set((strict.get("verification") or {}).keys()) |
                           set((loose.get("verification") or {}).keys()))
        for v in all_verif:
            ws.cell(row=cur, column=1, value=v)
            ws.cell(row=cur, column=2, value=(strict.get("verification") or {}).get(v, 0))
            ws.cell(row=cur, column=3, value=(loose.get("verification") or {}).get(v, 0))
            cur += 1
        autosize(ws, max_width=50)

        # ---- Methodology sheet (read-only reference) ----
        ws = wb.create_sheet("Methodology")
        ws["A1"] = "Methodology Reference"
        ws["A1"].font = title_font
        ws.merge_cells("A1:D1")
        cur = 3
        cur = section(cur, "CONFLUENCE SCORING")
        ws.cell(row=cur, column=1, value="Criterion").font = header_font
        ws.cell(row=cur, column=1).fill = header_fill
        ws.cell(row=cur, column=2, value="Points").font = header_font
        ws.cell(row=cur, column=2).fill = header_fill
        ws.cell(row=cur, column=3, value="Required?").font = header_font
        ws.cell(row=cur, column=3).fill = header_fill
        ws.cell(row=cur, column=4, value="Description").font = header_font
        ws.cell(row=cur, column=4).fill = header_fill
        cur += 1
        for c in METHODOLOGY["confluence_scoring"]["criteria"]:
            ws.cell(row=cur, column=1, value=c["name"])
            ws.cell(row=cur, column=2, value=c["max_points"])
            ws.cell(row=cur, column=3, value="YES" if c.get("required") else "")
            ws.cell(row=cur, column=4, value=c["description"])
            cur += 1
        ws.cell(row=cur, column=1, value=f"Minimum to alert: {METHODOLOGY['confluence_scoring']['min_alert_score']}").font = Font(italic=True)
        cur += 1
        ws.cell(row=cur, column=1, value=f"Minimum to auto-trade: {METHODOLOGY['confluence_scoring']['min_auto_trade_score']}").font = Font(italic=True)
        cur += 2

        cur = section(cur, "RISK RULES (non-negotiable)")
        ws.cell(row=cur, column=1, value="Rule").font = header_font
        ws.cell(row=cur, column=1).fill = header_fill
        ws.cell(row=cur, column=2, value="Value").font = header_font
        ws.cell(row=cur, column=2).fill = header_fill
        ws.cell(row=cur, column=3, value="Enforced?").font = header_font
        ws.cell(row=cur, column=3).fill = header_fill
        cur += 1
        for r in METHODOLOGY["risk_rules"]:
            ws.cell(row=cur, column=1, value=r["name"])
            ws.cell(row=cur, column=2, value=r["value"])
            ws.cell(row=cur, column=3, value="YES" if r.get("enforce") else "")
            cur += 1
        cur += 1

        cur = section(cur, "CALIBRATION RULES (from Lessons Learned)")
        ws.cell(row=cur, column=1, value="Rule").font = header_font
        ws.cell(row=cur, column=1).fill = header_fill
        ws.cell(row=cur, column=2, value="Mode").font = header_font
        ws.cell(row=cur, column=2).fill = header_fill
        ws.cell(row=cur, column=3, value="Rationale").font = header_font
        ws.cell(row=cur, column=3).fill = header_fill
        cur += 1
        for r in METHODOLOGY["calibration_rules"]:
            ws.cell(row=cur, column=1, value=r["name"])
            ws.cell(row=cur, column=2, value=r["mode"])
            ws.cell(row=cur, column=3, value=r["rationale"])
            cur += 1
        autosize(ws, max_width=80)

        # ---- Lessons Learned sheet ----
        ws = wb.create_sheet("Lessons Learned")
        lesson_cols = ["Pattern", "Description & Implication", "Pings Affected",
                       "Severity", "Category", "Status", "Created"]
        ws.append(lesson_cols)
        for L in store.list_lessons():
            try:
                created = to_et(L["created_at"]).strftime("%Y-%m-%d") if L.get("created_at") else ""
            except Exception:
                created = (L.get("created_at") or "")[:10]
            ws.append([L["pattern"], L["description"], L.get("pings_affected", ""),
                       L["severity"], L["category"], L["status"], created])
        style_header(ws, len(lesson_cols))
        autosize(ws, max_width=60)

        buf = io.BytesIO()
        wb.save(buf); buf.seek(0)
        fname = f"trade_journal_{datetime.now(timezone.utc).strftime('%Y%m%d')}.xlsx"
        return StreamingResponse(
            buf,
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            headers={"Content-Disposition": f'attachment; filename="{fname}"'},
        )

    return router
