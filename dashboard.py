"""
Dashboard backend: SQLite storage layer, analytics API, AI summary generator.

Mounted into the main FastAPI app. Single HTML page at /dashboard, JSON APIs
under /dashboard/api/*. All endpoints require ?secret= matching TV_WEBHOOK_SECRET.

Data flow:
- Alerts are inserted into SQLite from process_alert() in webhook_receiver.py
  (in addition to the existing JSONL append). The on-disk JSONL files remain
  the canonical raw log; SQLite is the queryable view.
- Trade outcomes are user-entered via POST /dashboard/api/trades.
- AI summaries are generated on demand or daily via the lifespan task, and
  cached to the ai_summaries table.

The first-deploy backfill walks alert_logs/*.jsonl and populates SQLite from
historical data — idempotent via PRIMARY KEY on dedup_key.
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
from typing import Any, Callable, Iterator, Literal

from anthropic import Anthropic
from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
from pydantic import BaseModel

from trading_sessions import SESSIONS, session_case_sql

log = logging.getLogger("dashboard")

Channel = Literal["strict", "loose"]
Outcome = Literal["tp1", "tp2", "tp3", "sl", "be", "manual_close", "open"]


# ============================================================================
# Timeframe filter helper — supports "not_1m" / "1m_only" special values for
# the dashboard's TF isolation toggle (added 2026-05-18).
# ============================================================================
def _fernet_from_admin_secret(admin_secret: str) -> Any:
    """Derive a Fernet (symmetric-encryption) key from ADMIN_SECRET. Used to
    encrypt sub-account agent keys at rest in SQLite. ADMIN_SECRET is already
    set + rotated by the operator, so it's an appropriate root for
    encryption — no new key material to manage.

    Important: if ADMIN_SECRET is rotated, previously-encrypted sub-account
    agent keys won't decrypt. The operator would need to re-enter agent
    keys in the dashboard. Not a security risk, just an annoyance.
    """
    if not admin_secret:
        raise RuntimeError(
            "Cannot encrypt sub-account agent keys: ADMIN_SECRET is empty. "
            "Sub-account storage requires the admin secret to be configured."
        )
    import base64
    import hashlib
    from cryptography.fernet import Fernet
    key = base64.urlsafe_b64encode(hashlib.sha256(admin_secret.encode()).digest())
    return Fernet(key)


def _tf_filter(timeframe: str | None, col: str = "a.timeframe"
                ) -> tuple[str, list[Any]]:
    # The scalp TF migrated 1m → 5m; treat both as scalp so historical 1m
    # data and current 5m data filter together.
    if timeframe == "not_1m":
        return f" AND {col} NOT IN ('1m','5m')", []
    if timeframe == "1m_only":
        return f" AND {col} IN ('1m','5m')", []
    if timeframe:
        return f" AND {col} = ?", [timeframe]
    return "", []


def _source_filter(source: str | None) -> str:
    """Restrict analytics queries to a subset of journal_entries by execution
    source. Used by every trade-outcome metric so the user can isolate
    Hyperliquid-executed trades from manual / TradeMonitor-only entries.

    Returns a SQL fragment to append after WHERE clauses operating on
    `journal_entries je`. The fragment uses an EXISTS subquery against
    live_orders, which is the canonical record of orders the engine
    actually sent to Hyperliquid.

    `source` accepts:
        None / "" / "all"  -> no filter (every journal entry counts)
        "engine"           -> only entries with a matching live_orders row
        "manual"           -> only entries with NO matching live_orders row
    """
    if source == "engine":
        return (" AND EXISTS (SELECT 1 FROM live_orders lo "
                "WHERE lo.alert_dedup_key = je.alert_dedup_key) ")
    if source == "manual":
        return (" AND NOT EXISTS (SELECT 1 FROM live_orders lo "
                "WHERE lo.alert_dedup_key = je.alert_dedup_key) ")
    return ""


def _alert_source_filter(source: str | None,
                          alert_col: str = "dedup_key") -> str:
    """Same intent as _source_filter but for alert-level queries that
    count rows from `alerts` directly (Detection Heatmap, Side Bias,
    Session/Symbol/Deviation/Hour breakdowns).

    Without this, alert breakdowns include EVERY detected alert — so
    Side Bias might show 100 LONG/SHORT counts even when the engine
    actually traded 4. With this applied, the breakdowns count only
    alerts that became real trades.

    `alert_col` is the column on the joined/queried alert row (usually
    `dedup_key` for `FROM alerts` queries, `a.dedup_key` for joins).
    """
    if source == "engine":
        return (f" AND EXISTS (SELECT 1 FROM live_orders lo "
                f"WHERE lo.alert_dedup_key = {alert_col}) ")
    if source == "manual":
        return (f" AND NOT EXISTS (SELECT 1 FROM live_orders lo "
                f"WHERE lo.alert_dedup_key = {alert_col}) ")
    return ""


# ============================================================================
# Source-of-truth mapping
# ============================================================================
# Dashboard metrics historically read from a `trades` table that no automation
# populates. Since the TradeMonitor (Phase 1, May 2026) auto-closes trades via
# journal_entries.result + r_realized, dashboard metrics now read directly
# from journal_entries.  The legacy `trades` table is retained for any manual
# trade-entry flow but no longer drives the dashboard.
#
# This SQL fragment maps the verbose journal_entries.result enum back into the
# compact outcome enum (tp1/tp2/tp3/sl/be) that the frontend already
# understands — no JS changes required.
RESULT_TO_OUTCOME_SQL = """CASE
    -- Monitor-style: result string carries the path explicitly
    WHEN je.result IN ('TP1 hit', 'TP1 hit (scalp)') THEN 'tp1'
    WHEN je.result IN ('TP2 hit', 'TP1 → TP2') THEN 'tp2'
    WHEN je.result IN ('TP3 hit', 'TP1 → TP3') THEN 'tp3'
    WHEN je.result IN ('TP1 → BE', 'TP1 → time-out') THEN 'tp1'
    WHEN je.result IN ('SL hit', 'SL hit (pullback)') THEN 'sl'
    WHEN je.result IN ('Time-out', 'Time-stop scratch') THEN 'be'
    -- Reconciler-style: result is 'WIN' / 'LOSS' / 'BREAKEVEN' /
    -- 'MANUAL_CLOSE' (driven by net P&L sign, not a path string).
    -- Attribute these to a specific TP/SL bucket via the tps_hit
    -- bitmap on the latest live_orders row (bit 0 = TP1, 1 = TP2,
    -- 2 = TP3). Mirrors the logic in runner_funnel's bucket_sql.
    -- Requires the calling query to LEFT JOIN live_orders as `lo`.
    WHEN je.result = 'WIN' AND (COALESCE(lo.tps_hit, 0) & 4) != 0 THEN 'tp3'
    WHEN je.result = 'WIN' AND (COALESCE(lo.tps_hit, 0) & 2) != 0 THEN 'tp2'
    WHEN je.result = 'WIN' AND (COALESCE(lo.tps_hit, 0) & 1) != 0 THEN 'tp1'
    -- Profit-lock exit: runner reached +trigger_r, retreated, locked SL
    -- filled at +level_r. A WIN with ZERO TP bits — counting it as 'tp1'
    -- inflates TP1-rate metrics for a trade that never touched TP1.
    WHEN je.result = 'WIN' AND COALESCE(lo.tps_hit, 0) = 0
         AND COALESCE(lo.profit_locked, 0) = 1 THEN 'locked'
    WHEN je.result = 'WIN' THEN 'tp1'
    WHEN je.result IN ('LOSS', 'MANUAL_CLOSE')
         AND (COALESCE(lo.tps_hit, 0) & 1) != 0 THEN 'tp1'
    WHEN je.result IN ('LOSS', 'MANUAL_CLOSE')
         AND COALESCE(lo.tps_hit, 0) = 0 THEN 'sl'
    WHEN je.result = 'BREAKEVEN' THEN 'be'
    -- Still open / runner alive — explicit 'open' so trade_outcomes
    -- doesn't accidentally count in-flight rows. RESOLVED_FILTER
    -- already excludes most, but belt-and-braces.
    WHEN je.result IS NULL OR je.result IN ('Pending', 'Open', 'TP1 partial (runner)') THEN 'open'
    ELSE NULL
END"""

# Filter applied to every resolved-trade query: only include journal_entries
# that represent REAL closed trades (the engine actually had a position on HL
# with a determinable outcome). Excludes setups that never resulted in a fill
# AND closes where the reconciler couldn't determine what happened:
#   - AI Failed / Bot Error: AI grader rejected before placement
#   - Engine skipped: * — engine refused due to caps / equity / sub busy
#   - Time-out: usually unfilled limit timed out (no fill)
#   - CANCELLED: cancelled before fill
#   - Pending: still open / not yet resolved
#   - UNKNOWN: reconciler observed the position vanished but couldn't
#     determine outcome from fills (often a phantom-close artifact —
#     HL returned inconsistent positions data, journal got stamped
#     closed=now/result=UNKNOWN/r=0, but HL still has the position).
#     Always r=0 in the reconciler so it carries no useful signal.
# NOTE: MANUAL_CLOSE is INCLUDED in metrics because reconcile_r_from_hl
# can backfill real R onto MANUAL_CLOSE rows — those are legitimate
# externally-closed trades with measurable outcomes.
RESOLVED_FILTER = (
    "je.closed_at IS NOT NULL "
    "AND je.r_realized IS NOT NULL "
    "AND (je.result IS NULL OR ("
    "  je.result NOT IN ("
    "    'AI Failed - skipped', 'Bot Error - unexecutable', "
    "    'Time-out', 'CANCELLED', 'Pending', "
    "    'UNKNOWN'"
    "  ) AND je.result NOT LIKE 'Engine skipped:%'"
    "))"
)

# Excludes journal_entries rows whose alert was synthetically created by
# /admin/import_hl_positions to back-fill an orphan HL position with no
# matching original alert. These rows have:
#   - alert_dedup_key LIKE 'import:%'
#   - alerts.timeframe = 'imported', alerts.channel = 'imported'
#   - alerts.grade = NULL
# Counting them in strategy-attribution analytics (per-TF win rate, per-
# grade calibration, per-channel performance) corrupts the data because
# they have no real strategy provenance — they were back-filled to keep
# the journal in sync with HL. Their dollar P&L is still real and IS
# counted in realized_pnl_summary (which tracks actual money, not
# strategy edge).
#
# Apply to any analytics query that joins alerts AND aggregates by
# timeframe / channel / grade / level_name / side / session / hour /
# deviation_pct (anything strategy-provenance dependent).
EXCLUDE_SYNTHETIC_IMPORTS = "AND je.alert_dedup_key NOT LIKE 'import:%'"

# AI grade 'Fail' = the grader rejected the chart and the engine never
# traded it. Counting Fail alerts in alert-level analytics (heatmap,
# side bias, deviation buckets, session edge, etc.) pollutes the data
# with non-tradeable signals — the operator wants to see metrics for
# alerts that COULD have been traded. Strict-channel filter already
# excludes the research-only loose channel.
#
# Two variants: one for alert-only queries (uses `grade`) and one for
# journal-joined queries (uses `a.grade`). NULL grade is preserved
# because that's ungraded (AI errored) — different from explicitly
# graded as Fail. The operator can additionally filter via the
# allowed_grades knob if they want '(none)' excluded too.
EXCLUDE_FAIL_GRADE_RAW = "AND (grade IS NULL OR grade <> 'Fail')"
EXCLUDE_FAIL_GRADE_A   = "AND (a.grade IS NULL OR a.grade <> 'Fail')"


# ============================================================================
# Storage layer
# ============================================================================
SCHEMA = """
CREATE TABLE IF NOT EXISTS alerts (
    dedup_key       TEXT PRIMARY KEY,
    ts              TEXT NOT NULL,
    timeframe       TEXT NOT NULL,
    channel         TEXT NOT NULL,
    symbol          TEXT NOT NULL,
    side            TEXT,
    level_name      TEXT,
    level           REAL,
    entry           REAL,
    sl              REAL,
    tp1             REAL,
    tp2             REAL,
    tp3             REAL,
    rr              REAL,
    sweep_extreme   REAL,
    deviation_pct   REAL,
    grade           TEXT,
    grade_confidence INTEGER,
    grade_reasoning TEXT,
    grade_strength  TEXT,
    grade_weakness  TEXT,
    gated           INTEGER NOT NULL DEFAULT 0,
    source          TEXT
);
CREATE INDEX IF NOT EXISTS idx_alerts_ts ON alerts(ts DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_tf_ch ON alerts(timeframe, channel);
CREATE INDEX IF NOT EXISTS idx_alerts_grade ON alerts(grade);

CREATE TABLE IF NOT EXISTS trades (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    alert_dedup_key TEXT NOT NULL,
    opened_at       TEXT NOT NULL,
    closed_at       TEXT,
    outcome         TEXT,
    r_realized      REAL,
    size_usd        REAL,
    leverage        REAL,
    notes           TEXT,
    FOREIGN KEY (alert_dedup_key) REFERENCES alerts(dedup_key)
);
CREATE INDEX IF NOT EXISTS idx_trades_opened ON trades(opened_at DESC);
CREATE INDEX IF NOT EXISTS idx_trades_outcome ON trades(outcome);
CREATE INDEX IF NOT EXISTS idx_trades_key ON trades(alert_dedup_key);

CREATE TABLE IF NOT EXISTS ai_summaries (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    generated_at    TEXT NOT NULL,
    period_days     INTEGER NOT NULL,
    headline        TEXT,
    body_json       TEXT,
    raw_text        TEXT
);
CREATE INDEX IF NOT EXISTS idx_summaries_gen ON ai_summaries(generated_at DESC);

-- Phase A (auto-trading prep): engine_state is the persistent kill switch.
-- Single-row table (CHECK id=1) so we can't accidentally end up with two
-- "current modes". Defaults to 'off' on first boot — trading never starts
-- itself, a human must flip it via POST /admin/engine.
--
-- The strategy / risk columns (allowed_strategies, risk_pct_per_trade,
-- max_position_usd) are nullable overrides — NULL falls back to the
-- env-var-driven EngineConfig. allowed_strategies is a JSON array of
-- "<tf>:<channel>" strings; NULL or [] means trade NOTHING (explicit
-- opt-in per strategy, so a fresh deploy can't accidentally trade
-- every channel).
CREATE TABLE IF NOT EXISTS engine_state (
    id                       INTEGER PRIMARY KEY CHECK (id = 1),
    mode                     TEXT NOT NULL DEFAULT 'off',
    updated_at               TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    updated_by               TEXT,
    allowed_strategies       TEXT,
    risk_pct_per_trade       REAL,
    max_position_usd         REAL,
    min_account_equity_usd   REAL,
    max_concurrent_positions INTEGER,
    max_trades_per_day       INTEGER,
    allowed_grades           TEXT,
    -- Detector thresholds (live-tunable; refreshed into detector module
    -- every ~10s by a background task in webhook_receiver. NULL = use
    -- env-driven detector default.)
    min_risk_pct_of_entry    REAL,
    min_sl_pct_of_entry      REAL,
    min_rr_floor             REAL,
    -- Engine slippage / staleness cap. Misleadingly named for legacy
    -- reasons: it's not slippage in the market-order sense, it's
    -- 'how far in R-units can the mark be from the FVG entry before
    -- we consider the limit too unlikely to fill / setup too stale'.
    max_entry_slippage_r     REAL,
    -- Phase B7: auto-cancel unfilled limit orders after this many TF
    -- intervals. e.g., 5x on a 15m alert = 75 minutes before the limit
    -- and its brackets are cancelled. NULL = use engine default (5).
    unfilled_limit_timeout_multiplier REAL,
    -- Phase B8: leverage the engine sets on HL before each order. HL
    -- defaults to 1x which makes most subs hit 'insufficient margin'
    -- since $22 equity can only support a $22 notional at 1x. 15x cross
    -- is the recommended default. NULL = use engine default.
    default_leverage         INTEGER,
    -- Phase B9: per-TF sweep-age caps as JSON. Overrides the env-driven
    -- MAX_SWEEP_AGE_BY_TF defaults. NULL or empty {} = use defaults.
    -- Example: {"30m": 480, "1h": 900} overrides just those two.
    sweep_age_caps_json      TEXT,
    -- Post-loss cooldown: halt new entries for N minutes after any
    -- trade closes worse than this R threshold. NULL = use engine
    -- default (45 min, -1.4R). Lets the operator widen the window or
    -- threshold without a redeploy when slippage is unusually bad.
    post_loss_cooldown_minutes REAL,
    post_loss_r_threshold      REAL,
    -- Detector SL buffer: how far past the sweep extreme to place the
    -- stop, as fraction of entry. NULL = use detector env default
    -- (0.0005 = 0.05%). Raise to 0.0015-0.0020 in tight-range regimes
    -- to widen natural SL distances past the fee-math floor without
    -- weakening MIN_RISK_PCT_OF_ENTRY. TPs scale with SL via R, so a
    -- wider buffer also extends the TP ladder.
    sl_buffer_pct_beyond_sweep REAL,
    -- Direction filter: 'both' / 'long_only' / 'short_only'. Lets the
    -- operator pause one direction during a regime that's killing one
    -- side without disabling all strategies. NULL = 'both'.
    allowed_side             TEXT
);

-- admin_audit captures every state-changing admin action. Append-only by
-- convention (no UPDATE/DELETE in code). Used by the dashboard's admin
-- panel and for post-incident forensics.
CREATE TABLE IF NOT EXISTS admin_audit (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    ts          TEXT NOT NULL,
    actor_ip    TEXT,
    action      TEXT NOT NULL,
    details     TEXT,
    result      TEXT
);
CREATE INDEX IF NOT EXISTS idx_audit_ts ON admin_audit(ts DESC);

-- Phase B: SQLite-backed idempotency for order placement. The detector can
-- legitimately re-fire the same setup after a restart (the in-memory dedup
-- set is lost) or a backfill — but we MUST NOT submit two orders for the
-- same alert. INSERT OR IGNORE on alert_dedup_key is the gate: if a row
-- already exists, the engine returns without touching the exchange.
-- Replaces the per-TF fired_setups_*.json files for the trading hot path
-- (those JSON files live in container-ephemeral storage and would let a
-- redeploy re-trade everything from the in-memory candle history).
CREATE TABLE IF NOT EXISTS executed_setups (
    alert_dedup_key  TEXT PRIMARY KEY,
    ts               TEXT NOT NULL,
    mode             TEXT NOT NULL,  -- 'paper' | 'live' at the moment of execution
    result           TEXT NOT NULL,  -- 'placed' | 'rejected:<reason>' | 'error:<...>'
    details          TEXT             -- JSON: order_id, sizing, slippage, etc.
);
CREATE INDEX IF NOT EXISTS idx_executed_ts ON executed_setups(ts DESC);

-- live_orders is the canonical record of every order the engine has SENT
-- to Hyperliquid (or simulated in paper mode). One row per order, linked
-- back to the originating alert. The reconciliation loop refreshes status
-- against the exchange every ~30s and updates this table.
CREATE TABLE IF NOT EXISTS live_orders (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    alert_dedup_key  TEXT NOT NULL,
    placed_at        TEXT NOT NULL,
    network          TEXT NOT NULL,  -- 'testnet' | 'mainnet' | 'paper'
    symbol           TEXT NOT NULL,
    side             TEXT NOT NULL,  -- 'BUY' | 'SELL'
    order_type       TEXT NOT NULL,  -- 'LIMIT' | 'MARKET'
    qty              REAL NOT NULL,
    price            REAL,           -- limit price; null for market
    sl               REAL,
    tp1              REAL,
    tp2              REAL,
    tp3              REAL,
    exchange_order_id TEXT,
    -- Phase B3: trigger order ids for the SL + 3 TP legs. NULL columns mean
    -- "not placed yet" (entry still pre-protection) OR "placement failed and
    -- the engine closed/cancelled". Reconciliation reads these to update
    -- status when triggers fire.
    sl_oid           TEXT,
    tp1_oid          TEXT,
    tp2_oid          TEXT,
    tp3_oid          TEXT,
    status           TEXT NOT NULL,  -- 'submitted' | 'open' | 'filled' | 'cancelled' | 'rejected' | 'error' | 'closed'
    filled_qty       REAL DEFAULT 0,
    avg_fill_price   REAL,
    closed_at        TEXT,
    error_msg        TEXT,
    last_reconciled_at TEXT,
    -- Phase B5: breakeven state machine. Set to 1 once the reconciler has
    -- moved the SL to entry after TP1 filled. Idempotency guard.
    be_moved         INTEGER DEFAULT 0,
    -- Bitmap of which take-profits have filled, so the dashboard's
    -- Open Positions row can show ✅TP1 / ✅TP2 / ✅TP3 badges without
    -- re-querying HL. Bit 0 = TP1, bit 1 = TP2, bit 2 = TP3. Reconciler
    -- sets a bit when the leg's oid leaves the open book AND
    -- query_order_status confirms it filled (not just cancelled).
    tps_hit          INTEGER DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_orders_placed ON live_orders(placed_at DESC);
CREATE INDEX IF NOT EXISTS idx_orders_status ON live_orders(status);
CREATE INDEX IF NOT EXISTS idx_orders_dedup ON live_orders(alert_dedup_key);

-- Phase B6: sub-accounts for per-trade position isolation. Each row is
-- a Hyperliquid (sub-)account address that the engine can route trades
-- through. The agent_key column stores the signing key encrypted with
-- a Fernet key derived from ADMIN_SECRET — never store plain text.
--
-- 'enabled' lets the operator soft-disable a sub-account without
-- deleting it (e.g., temporarily exclude from rotation).
--
-- 'allocation_priority' is a tiebreaker when multiple sub-accounts are
-- free. Lower = higher priority. Used by the engine's slot picker.
CREATE TABLE IF NOT EXISTS sub_accounts (
    id                    INTEGER PRIMARY KEY AUTOINCREMENT,
    name                  TEXT NOT NULL UNIQUE,
    address               TEXT NOT NULL UNIQUE,
    agent_key_encrypted   TEXT,  -- NULL = use master account's agent
    enabled               INTEGER NOT NULL DEFAULT 1,
    allocation_priority   INTEGER NOT NULL DEFAULT 100,
    created_at            TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    notes                 TEXT,
    last_seen_equity      REAL,
    last_seen_at          TEXT
);
CREATE INDEX IF NOT EXISTS idx_subacct_enabled ON sub_accounts(enabled, allocation_priority);

-- Maps each Discord-posted alert message to its webhook + IDs so the
-- reconciler can post threaded outcome notifications (entry filled,
-- TP hits, SL, close) as replies in the same channel.
CREATE TABLE IF NOT EXISTS discord_messages (
    alert_dedup_key TEXT PRIMARY KEY,
    webhook_url     TEXT NOT NULL,
    message_id      TEXT NOT NULL,
    channel_id      TEXT,
    guild_id        TEXT,
    posted_at       TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    -- Comma-separated event names already notified; prevents duplicate
    -- pings on reconciler tick replays (e.g. tp1_hit posted twice if a
    -- tick re-detected the bit).
    events_notified TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_discord_msg_posted ON discord_messages(posted_at DESC);

-- Extend live_orders so we know which sub-account placed each order.
-- NULL = master account (backward-compat for existing rows).
"""


class Store:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        db_path.parent.mkdir(exist_ok=True, parents=True)
        with self._conn() as c:
            c.executescript(SCHEMA)
            # Idempotent migrations for columns added after the initial
            # schema. SQLite doesn't support ADD COLUMN IF NOT EXISTS, so
            # we swallow the "duplicate column" error per ALTER. Cheap on
            # every boot, transparent to fresh deploys (the columns are in
            # SCHEMA above).
            for migration_sql in (
                "ALTER TABLE engine_state ADD COLUMN allowed_strategies TEXT",
                "ALTER TABLE engine_state ADD COLUMN risk_pct_per_trade REAL",
                "ALTER TABLE engine_state ADD COLUMN max_position_usd REAL",
                "ALTER TABLE engine_state ADD COLUMN min_account_equity_usd REAL",
                "ALTER TABLE engine_state ADD COLUMN max_concurrent_positions INTEGER",
                "ALTER TABLE engine_state ADD COLUMN max_trades_per_day INTEGER",
                "ALTER TABLE engine_state ADD COLUMN allowed_grades TEXT",
                "ALTER TABLE live_orders ADD COLUMN be_moved INTEGER DEFAULT 0",
                "ALTER TABLE engine_state ADD COLUMN min_risk_pct_of_entry REAL",
                "ALTER TABLE engine_state ADD COLUMN min_sl_pct_of_entry REAL",
                "ALTER TABLE engine_state ADD COLUMN min_rr_floor REAL",
                "ALTER TABLE engine_state ADD COLUMN max_entry_slippage_r REAL",
                "ALTER TABLE live_orders ADD COLUMN sub_account_id INTEGER",
                "ALTER TABLE engine_state ADD COLUMN unfilled_limit_timeout_multiplier REAL",
                "ALTER TABLE live_orders ADD COLUMN timeframe TEXT",
                "ALTER TABLE engine_state ADD COLUMN default_leverage INTEGER",
                # Phase B3 columns — these were added to the CREATE TABLE
                # schema but never given ALTER migrations. DBs created
                # before Phase B3 are missing them, which causes
                # 'no such column: sl_oid' errors on every live trade
                # AFTER the entry is placed (during bracket persistence).
                # Critical safety bug: entry rests unprotected on HL.
                "ALTER TABLE live_orders ADD COLUMN sl_oid TEXT",
                "ALTER TABLE live_orders ADD COLUMN tp1_oid TEXT",
                "ALTER TABLE live_orders ADD COLUMN tp2_oid TEXT",
                "ALTER TABLE live_orders ADD COLUMN tp3_oid TEXT",
                "ALTER TABLE engine_state ADD COLUMN sweep_age_caps_json TEXT",
                "ALTER TABLE live_orders ADD COLUMN tps_hit INTEGER DEFAULT 0",
                "ALTER TABLE engine_state ADD COLUMN post_loss_cooldown_minutes REAL",
                "ALTER TABLE engine_state ADD COLUMN post_loss_r_threshold REAL",
                "ALTER TABLE engine_state ADD COLUMN sl_buffer_pct_beyond_sweep REAL",
                "ALTER TABLE engine_state ADD COLUMN allowed_side TEXT",
                "ALTER TABLE engine_state ADD COLUMN htf_regime_filter INTEGER",
                "ALTER TABLE engine_state ADD COLUMN discount_premium_filter INTEGER",
                "ALTER TABLE engine_state ADD COLUMN pdh_pdl_window_hours REAL",
                "ALTER TABLE engine_state ADD COLUMN max_entry_dist_r REAL",
                "ALTER TABLE engine_state ADD COLUMN min_deviation_pct REAL",
                "ALTER TABLE engine_state ADD COLUMN auto_rebalance_enabled INTEGER",
                "ALTER TABLE engine_state ADD COLUMN auto_rebalance_interval_hours REAL",
                "ALTER TABLE engine_state ADD COLUMN auto_rebalance_min_delta_usd REAL",
                "ALTER TABLE engine_state ADD COLUMN auto_rebalance_refuse_if_positions INTEGER",
                "ALTER TABLE engine_state ADD COLUMN auto_rebalance_last_run_at TEXT",
                "ALTER TABLE engine_state ADD COLUMN be_trail_at_1r INTEGER",
                "ALTER TABLE engine_state ADD COLUMN correlated_entry_window_minutes REAL",
                "ALTER TABLE engine_state ADD COLUMN dp_zone_range_source TEXT",
                "ALTER TABLE engine_state ADD COLUMN profit_lock_trigger_r REAL",
                "ALTER TABLE engine_state ADD COLUMN profit_lock_level_r REAL",
                "ALTER TABLE live_orders ADD COLUMN profit_locked INTEGER DEFAULT 0",
                "ALTER TABLE engine_state ADD COLUMN correlated_entry_scope TEXT",
                "ALTER TABLE engine_state ADD COLUMN maker_tps INTEGER",
                "ALTER TABLE engine_state ADD COLUMN bracket_heal INTEGER",
                "ALTER TABLE engine_state ADD COLUMN allowed_sessions TEXT",
                "ALTER TABLE live_orders ADD COLUMN tps_maker INTEGER DEFAULT 0",
                "ALTER TABLE engine_state ADD COLUMN blocked_level_types TEXT",
                "ALTER TABLE engine_state ADD COLUMN reconciler_last_tick_at TEXT",
            ):
                try:
                    c.execute(migration_sql)
                except sqlite3.OperationalError as e:
                    if "duplicate column" not in str(e).lower():
                        raise
            # One-time backfill: populate live_orders.timeframe from the
            # alerts table for rows created BEFORE the column existed
            # (otherwise the reconciler's TF-scaled timeout can't fire).
            # Idempotent — only updates where currently NULL.
            try:
                c.execute("""
                    UPDATE live_orders
                       SET timeframe = (
                           SELECT a.timeframe FROM alerts a
                            WHERE a.dedup_key = live_orders.alert_dedup_key
                       )
                     WHERE timeframe IS NULL
                       AND alert_dedup_key IS NOT NULL
                """)
            except sqlite3.OperationalError:
                pass  # alerts table missing in some test fixtures
            # NOTE: A startup migration used to live here that did:
            #   UPDATE live_orders SET tps_hit = (tps_hit | 1)
            #   WHERE be_moved=1 AND (tps_hit & 1) = 0
            #
            # The premise was 'be_moved=1 implies TP1 filled' — true
            # under the original TP1-fill-based BE move, but FALSE under
            # the BE-trail-at-1R feature where be_moved is set on mark
            # price reaching the 1R level with no TP fill required.
            #
            # Symptom: every app restart resurrected a phantom TP1 bit on
            # rows whose SL had been moved to BE via the 1R-mark trail.
            # Operators had to repeatedly run Sync TPs from HL after every
            # redeploy. Removed so manual corrections stick.
            #
            # If a legacy pre-tps_hit-column row ever does need the bit
            # set, /admin/sync_tps_from_hl?dedup_key=... handles it
            # surgically (reads HL fills, sets bits only when an actual
            # fill matches the leg's oid). Use that path going forward.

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

    # ---- alerts ----
    def upsert_alert(self, row: dict[str, Any]) -> None:
        cols = list(row.keys())
        placeholders = ",".join("?" for _ in cols)
        update = ",".join(f"{c}=excluded.{c}" for c in cols if c != "dedup_key")
        sql = (
            f"INSERT INTO alerts ({','.join(cols)}) VALUES ({placeholders}) "
            f"ON CONFLICT(dedup_key) DO UPDATE SET {update}"
        )
        with self._conn() as c:
            c.execute(sql, [row[k] for k in cols])

    def list_alerts(
        self,
        since: datetime | None = None,
        timeframe: str | None = None,
        channel: str | None = None,
        grade: str | None = None,
        symbol: str | None = None,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        # LEFT JOIN executed_setups so each alert carries the engine's
        # decision (traded / rejected / no-action). NULL columns = the
        # engine never evaluated this alert (engine was off, or the row
        # predates the engine entirely). Frontend renders a status badge
        # so the funnel from "alert fired" -> "trade actually executed"
        # is visible at a glance.
        clauses: list[str] = []
        params: list[Any] = []
        if since:
            clauses.append("a.ts >= ?")
            params.append(since.isoformat())
        if timeframe:
            clauses.append("a.timeframe = ?")
            params.append(timeframe)
        if channel:
            clauses.append("a.channel = ?")
            params.append(channel)
        if grade:
            clauses.append("a.grade = ?")
            params.append(grade)
        if symbol:
            clauses.append("a.symbol = ?")
            params.append(symbol)
        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        sql = (
            f"SELECT a.*, es.result AS engine_result, es.details AS engine_details, "
            f"  es.mode AS engine_mode_at_alert "
            f"FROM alerts a "
            f"LEFT JOIN executed_setups es ON es.alert_dedup_key = a.dedup_key "
            f"{where} "
            f"ORDER BY a.ts DESC LIMIT ?"
        )
        params.append(limit)
        with self._conn() as c:
            return [dict(r) for r in c.execute(sql, params).fetchall()]

    def alert_counts(self, since: datetime) -> dict[str, dict[str, int]]:
        """Return {timeframe: {channel: count}}."""
        sql = (
            "SELECT timeframe, channel, COUNT(*) AS n FROM alerts "
            "WHERE ts >= ? GROUP BY timeframe, channel"
        )
        out: dict[str, dict[str, int]] = {}
        with self._conn() as c:
            for r in c.execute(sql, [since.isoformat()]).fetchall():
                out.setdefault(r["timeframe"], {})[r["channel"]] = r["n"]
        return out

    # ---- trades ----
    def open_trade(self, alert_dedup_key: str, size_usd: float | None,
                   leverage: float | None, notes: str | None) -> int:
        now = datetime.now(timezone.utc).isoformat()
        with self._conn() as c:
            cur = c.execute(
                "INSERT INTO trades (alert_dedup_key, opened_at, outcome, size_usd, leverage, notes) "
                "VALUES (?, ?, 'open', ?, ?, ?)",
                [alert_dedup_key, now, size_usd, leverage, notes],
            )
            return cur.lastrowid

    def update_trade(self, trade_id: int, outcome: str | None, r_realized: float | None,
                     notes: str | None) -> None:
        closed_at = datetime.now(timezone.utc).isoformat() if outcome and outcome != "open" else None
        with self._conn() as c:
            c.execute(
                "UPDATE trades SET outcome=COALESCE(?, outcome), "
                "r_realized=COALESCE(?, r_realized), "
                "notes=COALESCE(?, notes), "
                "closed_at=COALESCE(?, closed_at) WHERE id=?",
                [outcome, r_realized, notes, closed_at, trade_id],
            )

    def list_trades(self, only_open: bool = False, limit: int = 200) -> list[dict[str, Any]]:
        """Reads from journal_entries (where TradeMonitor writes). 'Open' = not
        yet closed by monitor or manual edit (closed_at IS NULL).

        Joins live_orders so the frontend can distinguish a paper-tracked
        entry from an engine-placed limit. Returns lo_status as one of:
          NULL           — no engine order (paper-tracker mode); journal
                            is the position concept
          'submitted'/'open' — limit resting on HL; position NOT yet open
                            (unrealized PnL is fictional, frontend should
                            show 'pending fill' instead)
          'filled'       — entry executed; position IS open; PnL real
          'closed'/'cancelled'/'error' — should already be closed in
                            journal_entries (auto-close on engine reject);
                            included for safety
        """
        extra_where = "AND je.closed_at IS NULL" if only_open else ""
        # Subquery: latest live_orders row per dedup_key (engine may have
        # tried multiple times; take the most recent).
        sql = (
            f"SELECT je.alert_dedup_key AS id, je.alert_dedup_key, "
            f"  je.opened_at, je.closed_at, je.r_realized, je.close_price, "
            f"  je.result AS outcome, je.notes, je.status, je.size_usd, "
            f"  a.timeframe, a.channel, a.symbol, a.side, a.level_name, "
            f"  a.entry, a.sl, a.tp1, a.tp2, a.tp3, a.tp_partial, a.rr, a.grade, "
            f"  lo.status AS lo_status, lo.exchange_order_id AS lo_oid, "
            f"  lo.avg_fill_price AS lo_fill_price, lo.filled_qty AS lo_filled_qty, "
            f"  lo.qty AS lo_qty, "
            f"  lo.tps_hit AS lo_tps_hit, lo.be_moved AS lo_be_moved "
            f"FROM journal_entries je "
            f"LEFT JOIN alerts a ON a.dedup_key = je.alert_dedup_key "
            f"LEFT JOIN ("
            f"  SELECT alert_dedup_key, status, exchange_order_id, "
            f"         avg_fill_price, filled_qty, qty, tps_hit, be_moved, "
            f"         ROW_NUMBER() OVER (PARTITION BY alert_dedup_key "
            f"                            ORDER BY id DESC) AS rn "
            f"  FROM live_orders"
            f") lo ON lo.alert_dedup_key = je.alert_dedup_key AND lo.rn = 1 "
            f"WHERE je.status IN ('Tradeable', 'Research Only') {extra_where} "
            f"ORDER BY je.opened_at DESC LIMIT ?"
        )
        with self._conn() as c:
            return [dict(r) for r in c.execute(sql, [limit]).fetchall()]

    def list_recent_closed(self, limit: int = 20,
                            include_no_trade: bool = False,
                            source: str | None = None) -> list[dict[str, Any]]:
        """Most recently resolved trades, newest close first.

        By default excludes setups that never resulted in an actual HL
        trade (AI-skipped, engine-skipped, time-out, cancelled, pending).
        Pass include_no_trade=True to see those too — useful for debugging
        why expected trades didn't fire.

        `source` filter (matches the dashboard-wide source selector):
          None/""/"all" — every closed journal entry, including paper
                           tracker closes the TradeMonitor wrote against
                           candle-touch SL/TP detection
          "engine"      — only entries with a matching live_orders row
                           (= engine actually placed on HL). Filters
                           out phantom -1R losses on alerts that never
                           became real trades
          "manual"      — only paper-tracked entries (no live_orders)

        Used by the dashboard's Recently Closed panel."""
        where_clause = (
            "WHERE je.closed_at IS NOT NULL AND je.r_realized IS NOT NULL"
        )
        if not include_no_trade:
            # Match RESOLVED_FILTER's exclusion list — keep in sync
            where_clause += (
                " AND (je.result IS NULL OR ("
                "   je.result NOT IN ("
                "     'AI Failed - skipped', 'Bot Error - unexecutable', "
                "     'Time-out', 'CANCELLED', 'Pending', "
                "     'UNKNOWN'"
                "   ) AND je.result NOT LIKE 'Engine skipped:%'"
                " ))"
            )
        if source == "engine":
            where_clause += (
                " AND EXISTS (SELECT 1 FROM live_orders lo "
                "WHERE lo.alert_dedup_key = je.alert_dedup_key)"
            )
        elif source == "manual":
            where_clause += (
                " AND NOT EXISTS (SELECT 1 FROM live_orders lo "
                "WHERE lo.alert_dedup_key = je.alert_dedup_key)"
            )
        sql = (
            "SELECT je.alert_dedup_key AS id, je.opened_at, je.closed_at, "
            "  je.r_realized, je.close_price, je.result AS outcome, "
            "  je.net_pnl_usd, je.size_usd, "
            "  a.timeframe, a.channel, a.symbol, a.side, a.level_name, "
            "  a.entry, a.sl, a.grade "
            "FROM journal_entries je "
            "LEFT JOIN alerts a ON a.dedup_key = je.alert_dedup_key "
            f"{where_clause} "
            "ORDER BY je.closed_at DESC LIMIT ?"
        )
        with self._conn() as c:
            return [dict(r) for r in c.execute(sql, [limit]).fetchall()]

    # ---- engine state + admin audit (Phase A) ----
    ENGINE_MODES = ("off", "paper", "live")

    def get_engine_mode(self) -> dict[str, Any]:
        """Returns the current execution-engine mode. Inserts the default row
        on first call so callers don't have to special-case 'never set'."""
        with self._conn() as c:
            c.execute("INSERT OR IGNORE INTO engine_state (id, mode) VALUES (1, 'off')")
            row = c.execute(
                "SELECT mode, updated_at, updated_by FROM engine_state WHERE id = 1"
            ).fetchone()
            return dict(row) if row else {"mode": "off", "updated_at": None, "updated_by": None}

    def set_engine_mode(self, mode: str, actor_ip: str | None) -> dict[str, Any]:
        """Atomically transitions the engine to `mode`. Caller must hold admin
        auth (enforced at the endpoint layer). Returns the new row."""
        if mode not in self.ENGINE_MODES:
            raise ValueError(f"mode must be one of {self.ENGINE_MODES}, got {mode!r}")
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        with self._conn() as c:
            c.execute("INSERT OR IGNORE INTO engine_state (id, mode) VALUES (1, 'off')")
            c.execute(
                "UPDATE engine_state SET mode=?, updated_at=?, updated_by=? WHERE id=1",
                [mode, ts, actor_ip],
            )
        return self.get_engine_mode()

    def set_reconciler_heartbeat(self) -> None:
        """Stamp 'the reconciler completed a tick now'. Written every pass
        (one UPDATE, negligible). On startup, the gap between this stamp
        and now is how the app knows it was down — and whether to run the
        post-outage recovery sweep instead of waiting for an operator to
        notice drifted bookkeeping."""
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        with self._conn() as c:
            c.execute("INSERT OR IGNORE INTO engine_state (id, mode) VALUES (1, 'off')")
            c.execute("UPDATE engine_state SET reconciler_last_tick_at=? WHERE id=1", [ts])

    def get_reconciler_heartbeat(self) -> str | None:
        with self._conn() as c:
            c.execute("INSERT OR IGNORE INTO engine_state (id, mode) VALUES (1, 'off')")
            r = c.execute("SELECT reconciler_last_tick_at FROM engine_state WHERE id=1").fetchone()
            return r["reconciler_last_tick_at"] if r else None

    def get_engine_config(self) -> dict[str, Any]:
        """Live-tunable engine knobs. None on a numeric field = use the
        env-driven EngineConfig default. 0 on a concurrency/daily-count
        field = unlimited (engine skips that check). The numeric overrides
        overlay EngineConfig on every process_setup."""
        with self._conn() as c:
            c.execute("INSERT OR IGNORE INTO engine_state (id, mode) VALUES (1, 'off')")
            row = c.execute(
                "SELECT allowed_strategies, risk_pct_per_trade, max_position_usd, "
                "min_account_equity_usd, max_concurrent_positions, "
                "max_trades_per_day, allowed_grades, "
                "min_risk_pct_of_entry, min_sl_pct_of_entry, min_rr_floor, "
                "max_entry_slippage_r, unfilled_limit_timeout_multiplier, "
                "default_leverage, sweep_age_caps_json, "
                "sl_buffer_pct_beyond_sweep, allowed_side, "
                "htf_regime_filter, discount_premium_filter, "
                "pdh_pdl_window_hours, max_entry_dist_r, "
                "min_deviation_pct, "
                "auto_rebalance_enabled, auto_rebalance_interval_hours, "
                "auto_rebalance_min_delta_usd, "
                "auto_rebalance_refuse_if_positions, "
                "auto_rebalance_last_run_at, "
                "be_trail_at_1r, correlated_entry_window_minutes, "
                "dp_zone_range_source, "
                "profit_lock_trigger_r, profit_lock_level_r, "
                "correlated_entry_scope, blocked_level_types, maker_tps, "
                "bracket_heal, allowed_sessions "
                "FROM engine_state WHERE id = 1"
            ).fetchone()
        if not row:
            return {"allowed_strategies": [], "risk_pct_per_trade": None,
                    "max_position_usd": None, "min_account_equity_usd": None,
                    "max_concurrent_positions": None, "max_trades_per_day": None,
                    "allowed_grades": None, "min_risk_pct_of_entry": None,
                    "min_sl_pct_of_entry": None, "min_rr_floor": None,
                    "max_entry_slippage_r": None,
                    "unfilled_limit_timeout_multiplier": None,
                    "default_leverage": None,
                    "sweep_age_caps": {},
                    "sl_buffer_pct_beyond_sweep": None,
                    "allowed_side": None,
                    "htf_regime_filter": None,
                    "discount_premium_filter": None,
                    "pdh_pdl_window_hours": None,
                    "max_entry_dist_r": None,
                    "min_deviation_pct": None,
                    "auto_rebalance_enabled": None,
                    "auto_rebalance_interval_hours": None,
                    "auto_rebalance_min_delta_usd": None,
                    "auto_rebalance_refuse_if_positions": None,
                    "auto_rebalance_last_run_at": None,
                    "be_trail_at_1r": None,
                    "correlated_entry_window_minutes": None,
                    "dp_zone_range_source": None,
                    "profit_lock_trigger_r": None,
                    "profit_lock_level_r": None,
                    "correlated_entry_scope": None,
                    "blocked_level_types": [],
                    "maker_tps": None,
                    "bracket_heal": None,
                    "allowed_sessions": []}
        try:
            strategies = json.loads(row["allowed_strategies"]) if row["allowed_strategies"] else []
        except (json.JSONDecodeError, TypeError):
            strategies = []
        try:
            grades = json.loads(row["allowed_grades"]) if row["allowed_grades"] else None
        except (json.JSONDecodeError, TypeError):
            grades = None
        return {
            "allowed_strategies": strategies,
            "risk_pct_per_trade": row["risk_pct_per_trade"],
            "max_position_usd": row["max_position_usd"],
            "min_account_equity_usd": row["min_account_equity_usd"],
            "max_concurrent_positions": row["max_concurrent_positions"],
            "max_trades_per_day": row["max_trades_per_day"],
            "allowed_grades": grades,  # list[str] or None = use env default
            "min_risk_pct_of_entry": row["min_risk_pct_of_entry"],
            "min_sl_pct_of_entry": row["min_sl_pct_of_entry"],
            "min_rr_floor": row["min_rr_floor"],
            "max_entry_slippage_r": row["max_entry_slippage_r"],
            "unfilled_limit_timeout_multiplier": row["unfilled_limit_timeout_multiplier"],
            "default_leverage": row["default_leverage"],
            "sweep_age_caps": (
                json.loads(row["sweep_age_caps_json"])
                if row["sweep_age_caps_json"] else {}
            ),
            "sl_buffer_pct_beyond_sweep": row["sl_buffer_pct_beyond_sweep"],
            "allowed_side": row["allowed_side"],
            "htf_regime_filter": (
                bool(row["htf_regime_filter"])
                if row["htf_regime_filter"] is not None else None),
            "discount_premium_filter": (
                bool(row["discount_premium_filter"])
                if row["discount_premium_filter"] is not None else None),
            "pdh_pdl_window_hours": row["pdh_pdl_window_hours"],
            "max_entry_dist_r": row["max_entry_dist_r"],
            "min_deviation_pct": row["min_deviation_pct"],
            "auto_rebalance_enabled": (
                bool(row["auto_rebalance_enabled"])
                if row["auto_rebalance_enabled"] is not None else None),
            "auto_rebalance_interval_hours": row["auto_rebalance_interval_hours"],
            "auto_rebalance_min_delta_usd": row["auto_rebalance_min_delta_usd"],
            "auto_rebalance_refuse_if_positions": (
                bool(row["auto_rebalance_refuse_if_positions"])
                if row["auto_rebalance_refuse_if_positions"] is not None else None),
            "auto_rebalance_last_run_at": row["auto_rebalance_last_run_at"],
            "be_trail_at_1r": (
                bool(row["be_trail_at_1r"])
                if row["be_trail_at_1r"] is not None else None),
            "correlated_entry_window_minutes":
                row["correlated_entry_window_minutes"],
            "dp_zone_range_source": row["dp_zone_range_source"],
            "profit_lock_trigger_r": row["profit_lock_trigger_r"],
            "profit_lock_level_r": row["profit_lock_level_r"],
            "correlated_entry_scope": row["correlated_entry_scope"],
            "blocked_level_types": (
                json.loads(row["blocked_level_types"])
                if row["blocked_level_types"] else []),
            # NULL = default ON (opt-out knob): maker-TP conversion is the
            # desired steady state; 0 turns it off live, 1 re-enables.
            "maker_tps": (
                bool(row["maker_tps"])
                if row["maker_tps"] is not None else None),
            # NULL = default ON, same opt-out semantics as maker_tps.
            "bracket_heal": (
                bool(row["bracket_heal"])
                if row["bracket_heal"] is not None else None),
            # [] = every session allowed (the default; no filtering).
            "allowed_sessions": (
                json.loads(row["allowed_sessions"])
                if row["allowed_sessions"] else []),
        }

    # Recognized grade values from the AI grader. Used for input validation
    # on the allowed_grades knob; '(none)' represents alerts that fired
    # without a grade (grading errored or was skipped).
    KNOWN_GRADES = frozenset({"A+", "A", "B", "C", "Fail", "(none)"})

    # Canonical level-type vocabulary from the detector (session sweep
    # pairs from SWEEP_CHAIN + the fixed daily/4H levels). Used to
    # validate blocked_level_types so a typo can't silently no-op.
    KNOWN_LEVEL_TYPES = frozenset({
        "Asian High (London sweep)", "Asian Low (London sweep)",
        "London High (NY sweep)", "London Low (NY sweep)",
        "PDH", "PDL", "Prev 4H High", "Prev 4H Low",
    })
    KNOWN_TIMEFRAMES = frozenset({"1m", "5m", "15m", "30m", "1h", "4h", "1d"})

    def update_engine_config(self, *,
                              allowed_strategies: list[str] | None = None,
                              risk_pct_per_trade: float | None = None,
                              max_position_usd: float | None = None,
                              min_account_equity_usd: float | None = None,
                              max_concurrent_positions: int | None = None,
                              max_trades_per_day: int | None = None,
                              allowed_grades: list[str] | None = None,
                              min_risk_pct_of_entry: float | None = None,
                              min_sl_pct_of_entry: float | None = None,
                              min_rr_floor: float | None = None,
                              max_entry_slippage_r: float | None = None,
                              unfilled_limit_timeout_multiplier: float | None = None,
                              default_leverage: int | None = None,
                              sweep_age_caps: dict[str, int] | None = None,
                              sl_buffer_pct_beyond_sweep: float | None = None,
                              allowed_side: str | None = None,
                              htf_regime_filter: bool | None = None,
                              discount_premium_filter: bool | None = None,
                              pdh_pdl_window_hours: float | None = None,
                              max_entry_dist_r: float | None = None,
                              min_deviation_pct: float | None = None,
                              auto_rebalance_enabled: bool | None = None,
                              auto_rebalance_interval_hours: float | None = None,
                              auto_rebalance_min_delta_usd: float | None = None,
                              auto_rebalance_refuse_if_positions: bool | None = None,
                              auto_rebalance_last_run_at: str | None = None,
                              be_trail_at_1r: bool | None = None,
                              correlated_entry_window_minutes: float | None = None,
                              dp_zone_range_source: str | None = None,
                              profit_lock_trigger_r: float | None = None,
                              profit_lock_level_r: float | None = None,
                              correlated_entry_scope: str | None = None,
                              blocked_level_types: list[str] | None = None,
                              maker_tps: bool | None = None,
                              bracket_heal: bool | None = None,
                              allowed_sessions: list[str] | None = None,
                              ) -> dict[str, Any]:
        """Partial update — pass None to leave a field unchanged. To CLEAR a
        field (revert to env default), pass an empty list or 0.

        Hard safety rails (above any UI clamp):
            * allowed_strategies items must look like "<tf>:<ch>"
            * risk_pct_per_trade in [0, 10]   (10% per trade is the absolute
                                                ceiling, even if user types more)
            * max_position_usd in [0, 10000]
            * min_account_equity_usd in [0, 100000]
        """
        sets: list[str] = []
        vals: list[Any] = []
        if allowed_strategies is not None:
            for s in allowed_strategies:
                if ":" not in s or len(s.split(":")) != 2:
                    raise ValueError(f"invalid strategy {s!r}; expected '<tf>:<channel>'")
            sets.append("allowed_strategies=?")
            vals.append(json.dumps(sorted(set(allowed_strategies))))
        if risk_pct_per_trade is not None:
            risk_pct_per_trade = float(risk_pct_per_trade)
            if risk_pct_per_trade < 0 or risk_pct_per_trade > 10:
                raise ValueError(f"risk_pct_per_trade must be in [0,10], got {risk_pct_per_trade}")
            sets.append("risk_pct_per_trade=?")
            vals.append(risk_pct_per_trade if risk_pct_per_trade > 0 else None)
        if max_position_usd is not None:
            max_position_usd = float(max_position_usd)
            # 0 = unlimited (let risk_pct alone decide position size). Useful
            # once equity has grown enough that the hard-USD cap is more
            # restrictive than the risk_pct intends.
            if max_position_usd < 0 or max_position_usd > 1_000_000:
                raise ValueError(f"max_position_usd must be in [0,1_000_000], got {max_position_usd}")
            sets.append("max_position_usd=?")
            vals.append(max_position_usd)
        if min_account_equity_usd is not None:
            min_account_equity_usd = float(min_account_equity_usd)
            if min_account_equity_usd < 0 or min_account_equity_usd > 100_000:
                raise ValueError(f"min_account_equity_usd must be in [0,100000], got {min_account_equity_usd}")
            sets.append("min_account_equity_usd=?")
            vals.append(min_account_equity_usd if min_account_equity_usd > 0 else None)
        if max_concurrent_positions is not None:
            # 0 = unlimited (engine skips check); negative = invalid; cap at
            # 100 in case of fat-finger. Stored as integer for clarity.
            cap = int(max_concurrent_positions)
            if cap < 0 or cap > 100:
                raise ValueError(f"max_concurrent_positions must be in [0,100], got {cap}")
            sets.append("max_concurrent_positions=?")
            vals.append(cap)
        if max_trades_per_day is not None:
            cap = int(max_trades_per_day)
            if cap < 0 or cap > 1000:
                raise ValueError(f"max_trades_per_day must be in [0,1000], got {cap}")
            sets.append("max_trades_per_day=?")
            vals.append(cap)
        if allowed_grades is not None:
            # Empty list = clear override (revert to env default).
            for g in allowed_grades:
                if g not in self.KNOWN_GRADES:
                    raise ValueError(
                        f"unknown grade {g!r}; allowed: {sorted(self.KNOWN_GRADES)}")
            sets.append("allowed_grades=?")
            vals.append(json.dumps(sorted(set(allowed_grades))) if allowed_grades else None)
        # Detector thresholds. 0 = clear back to env default (don't store the
        # zero — would freeze the value at zero and reject every setup).
        if min_risk_pct_of_entry is not None:
            v = float(min_risk_pct_of_entry)
            if v < 0 or v > 0.05:
                raise ValueError(
                    f"min_risk_pct_of_entry must be in [0, 0.05] (max 5%), got {v}")
            sets.append("min_risk_pct_of_entry=?")
            vals.append(v if v > 0 else None)
        if min_sl_pct_of_entry is not None:
            v = float(min_sl_pct_of_entry)
            if v < 0 or v > 0.05:
                raise ValueError(
                    f"min_sl_pct_of_entry must be in [0, 0.05] (max 5%), got {v}")
            sets.append("min_sl_pct_of_entry=?")
            vals.append(v if v > 0 else None)
        if min_rr_floor is not None:
            v = float(min_rr_floor)
            if v < 0 or v > 10:
                raise ValueError(f"min_rr_floor must be in [0, 10], got {v}")
            sets.append("min_rr_floor=?")
            vals.append(v if v > 0 else None)
        if max_entry_slippage_r is not None:
            v = float(max_entry_slippage_r)
            # 0 = clear back to env default. Upper bound 10R = effectively
            # disabled (no real setup ever needs 10R retracement).
            if v < 0 or v > 10:
                raise ValueError(f"max_entry_slippage_r must be in [0, 10], got {v}")
            sets.append("max_entry_slippage_r=?")
            vals.append(v if v > 0 else None)
        if unfilled_limit_timeout_multiplier is not None:
            v = float(unfilled_limit_timeout_multiplier)
            # 0 = clear back to env default (5). Upper bound 1000 = absurdly
            # lenient (1d × 1000 = years). Below 1 doesn't make sense
            # (don't auto-cancel before even one bar closes).
            if v < 0 or v > 1000:
                raise ValueError(f"unfilled_limit_timeout_multiplier must be in [0, 1000], got {v}")
            sets.append("unfilled_limit_timeout_multiplier=?")
            vals.append(v if v > 0 else None)
        if default_leverage is not None:
            v = int(default_leverage)
            # 0 = clear back to env default. HL allows up to 50x on most
            # coins; >50 will be rejected by HL anyway, but cap at 100
            # locally as a sanity check. Below 1 makes no sense.
            if v < 0 or v > 100:
                raise ValueError(f"default_leverage must be in [0, 100], got {v}")
            sets.append("default_leverage=?")
            vals.append(v if v > 0 else None)
        if sweep_age_caps is not None:
            # Validate + serialize. Empty dict / None clears overrides.
            cleaned: dict[str, int] = {}
            for tf, val in (sweep_age_caps or {}).items():
                if tf not in ("1m", "5m", "15m", "30m", "1h", "4h", "1d"):
                    continue  # skip unknown TFs silently
                try:
                    ival = int(val)
                except (TypeError, ValueError):
                    continue
                if ival <= 0:
                    continue  # 0 / negative means 'clear override'
                if ival > 60 * 24 * 30:  # 30 days max — sanity check
                    raise ValueError(f"sweep_age_caps[{tf}] too large: {ival} min")
                cleaned[tf] = ival
            sets.append("sweep_age_caps_json=?")
            vals.append(json.dumps(cleaned) if cleaned else None)
        if sl_buffer_pct_beyond_sweep is not None:
            v = float(sl_buffer_pct_beyond_sweep)
            # 0 = clear back to env default (0.0005). Cap at 5% — beyond
            # that the "buffer" is the whole stop and the methodology
            # collapses (TPs would be miles from price).
            if v < 0 or v > 0.05:
                raise ValueError(
                    f"sl_buffer_pct_beyond_sweep must be in [0, 0.05], got {v}")
            sets.append("sl_buffer_pct_beyond_sweep=?")
            vals.append(v if v > 0 else None)
        if allowed_side is not None:
            s = str(allowed_side).strip().lower() or "both"
            if s not in ("both", "long_only", "short_only"):
                raise ValueError(
                    f"allowed_side must be 'both' / 'long_only' / "
                    f"'short_only', got {allowed_side!r}")
            sets.append("allowed_side=?")
            # Store NULL when value is 'both' (the default) so the
            # row is clean — engine treats NULL as 'both'.
            vals.append(s if s != "both" else None)
        if htf_regime_filter is not None:
            sets.append("htf_regime_filter=?")
            vals.append(1 if htf_regime_filter else 0)
        if discount_premium_filter is not None:
            sets.append("discount_premium_filter=?")
            vals.append(1 if discount_premium_filter else 0)
        if pdh_pdl_window_hours is not None:
            v = float(pdh_pdl_window_hours)
            if v < 0 or v > 24:
                raise ValueError(
                    f"pdh_pdl_window_hours must be in [0,24], got {v}")
            sets.append("pdh_pdl_window_hours=?")
            vals.append(v if v > 0 else None)
        if max_entry_dist_r is not None:
            v = float(max_entry_dist_r)
            # 0 = clear back to env default (1.0). Upper bound 10R is
            # generous; anything past that is chasing. Receiver reads
            # this with env fallback on every alert.
            if v < 0 or v > 10:
                raise ValueError(
                    f"max_entry_dist_r must be in [0,10], got {v}")
            sets.append("max_entry_dist_r=?")
            vals.append(v if v > 0 else None)
        if min_deviation_pct is not None:
            v = float(min_deviation_pct)
            # 0 = clear back to env default (0.05% = 0.05). Upper bound
            # 1.0% — beyond that the floor would gut detector volume.
            # Strict gate is dev_pct ≤30% of prior range; this floor is
            # independent and operates on the recorded deviation_pct of
            # the wick itself.
            if v < 0 or v > 1.0:
                raise ValueError(
                    f"min_deviation_pct must be in [0,1.0], got {v}")
            sets.append("min_deviation_pct=?")
            vals.append(v if v > 0 else None)
        if auto_rebalance_enabled is not None:
            sets.append("auto_rebalance_enabled=?")
            vals.append(1 if auto_rebalance_enabled else 0)
        if auto_rebalance_interval_hours is not None:
            v = float(auto_rebalance_interval_hours)
            # 0 = clear (defaults to 12h on read). Cap 168 = once a week.
            if v < 0 or v > 168:
                raise ValueError(
                    f"auto_rebalance_interval_hours must be in [0,168], got {v}")
            sets.append("auto_rebalance_interval_hours=?")
            vals.append(v if v > 0 else None)
        if auto_rebalance_min_delta_usd is not None:
            v = float(auto_rebalance_min_delta_usd)
            # 0 = clear (defaults to $50 on read). Cap $10k.
            if v < 0 or v > 10000:
                raise ValueError(
                    f"auto_rebalance_min_delta_usd must be in [0,10000], got {v}")
            sets.append("auto_rebalance_min_delta_usd=?")
            vals.append(v if v > 0 else None)
        if auto_rebalance_refuse_if_positions is not None:
            sets.append("auto_rebalance_refuse_if_positions=?")
            vals.append(1 if auto_rebalance_refuse_if_positions else 0)
        if auto_rebalance_last_run_at is not None:
            sets.append("auto_rebalance_last_run_at=?")
            vals.append(auto_rebalance_last_run_at or None)
        if be_trail_at_1r is not None:
            sets.append("be_trail_at_1r=?")
            vals.append(1 if be_trail_at_1r else 0)
        if maker_tps is not None:
            sets.append("maker_tps=?")
            vals.append(1 if maker_tps else 0)
        if bracket_heal is not None:
            sets.append("bracket_heal=?")
            vals.append(1 if bracket_heal else 0)
        if correlated_entry_window_minutes is not None:
            v = float(correlated_entry_window_minutes)
            # 0 = disable the correlated-entry guard entirely (stored as
            # 0, not NULL — NULL means 'use engine default'). Cap 24h.
            if v < 0 or v > 1440:
                raise ValueError(
                    f"correlated_entry_window_minutes must be in [0,1440], got {v}")
            sets.append("correlated_entry_window_minutes=?")
            vals.append(v)
        if dp_zone_range_source is not None:
            src = str(dp_zone_range_source).strip().lower()
            if src not in ("expanded", "today_only", ""):
                raise ValueError(
                    f"dp_zone_range_source must be 'expanded' or "
                    f"'today_only', got {dp_zone_range_source!r}")
            sets.append("dp_zone_range_source=?")
            # Empty string clears back to NULL → detector env default.
            vals.append(src if src else None)
        # Profit lock: SL ratchets to +level_r×R when mark reaches
        # +trigger_r×R. 0 clears (NULL = disabled). Pair sanity (level <
        # trigger) is checked against the values as they'll be stored so
        # a bad half-update can't invert the ladder.
        if profit_lock_trigger_r is not None or profit_lock_level_r is not None:
            cur = self.get_engine_config()
            trig = (float(profit_lock_trigger_r)
                    if profit_lock_trigger_r is not None
                    else cur.get("profit_lock_trigger_r"))
            lvl = (float(profit_lock_level_r)
                   if profit_lock_level_r is not None
                   else cur.get("profit_lock_level_r"))
            trig = None if (trig is not None and trig <= 0) else trig
            lvl = None if (lvl is not None and lvl <= 0) else lvl
            if trig is not None and trig > 10:
                raise ValueError(f"profit_lock_trigger_r must be in (0,10], got {trig}")
            if lvl is not None and lvl > 10:
                raise ValueError(f"profit_lock_level_r must be in (0,10], got {lvl}")
            if trig is not None and lvl is not None and lvl >= trig:
                raise ValueError(
                    f"profit_lock_level_r ({lvl}) must be BELOW "
                    f"profit_lock_trigger_r ({trig}) — the lock level is "
                    f"where the SL goes, the trigger is what price must reach")
            if profit_lock_trigger_r is not None:
                sets.append("profit_lock_trigger_r=?"); vals.append(trig)
            if profit_lock_level_r is not None:
                sets.append("profit_lock_level_r=?"); vals.append(lvl)
        if correlated_entry_scope is not None:
            scope = str(correlated_entry_scope).strip().lower()
            if scope not in ("all_symbols", "same_symbol", ""):
                raise ValueError(
                    f"correlated_entry_scope must be 'all_symbols' or "
                    f"'same_symbol', got {correlated_entry_scope!r}")
            sets.append("correlated_entry_scope=?")
            # Empty clears to NULL → engine default (all_symbols).
            vals.append(scope if scope else None)
        if blocked_level_types is not None:
            # Entries: '<level>' (block on every TF) or '<level>:<tf>'.
            # Validated against the detector's canonical level vocabulary
            # so a typo can't silently block nothing. [] clears the list.
            cleaned: list[str] = []
            for entry in blocked_level_types:
                e = str(entry).strip()
                if not e:
                    continue
                lvl, _, tf = e.rpartition(":")
                if not lvl:          # no ':' present → whole entry is level
                    lvl, tf = e, ""
                if tf and tf not in self.KNOWN_TIMEFRAMES:
                    raise ValueError(
                        f"blocked_level_types: unknown timeframe {tf!r} "
                        f"in {entry!r} (valid: {sorted(self.KNOWN_TIMEFRAMES)})")
                if lvl not in self.KNOWN_LEVEL_TYPES:
                    raise ValueError(
                        f"blocked_level_types: unknown level {lvl!r} "
                        f"(valid: {sorted(self.KNOWN_LEVEL_TYPES)})")
                cleaned.append(f"{lvl}:{tf}" if tf else lvl)
            sets.append("blocked_level_types=?")
            vals.append(json.dumps(sorted(set(cleaned))) if cleaned else None)

        if allowed_sessions is not None:
            # Sessions the engine may trade, by the alert's UTC hour (same
            # buckets as the Session Edge panel). [] or all four = no
            # filtering, stored NULL so "every session" has one encoding.
            cleaned_s = sorted({str(x).strip() for x in allowed_sessions
                                if str(x).strip()})
            for name in cleaned_s:
                if name not in SESSIONS:
                    raise ValueError(
                        f"allowed_sessions: unknown session {name!r} "
                        f"(valid: {list(SESSIONS)})")
            sets.append("allowed_sessions=?")
            vals.append(None if not cleaned_s or len(cleaned_s) == len(SESSIONS)
                        else json.dumps(cleaned_s))

        if not sets:
            return self.get_engine_config()
        with self._conn() as c:
            c.execute("INSERT OR IGNORE INTO engine_state (id, mode) VALUES (1, 'off')")
            c.execute(
                f"UPDATE engine_state SET {','.join(sets)} WHERE id=1",
                vals,
            )
        return self.get_engine_config()

    # ------------------------------------------------------------------
    # Discord message tracking (outcome notifications reply to alerts)
    # ------------------------------------------------------------------
    def record_discord_message(self, alert_dedup_key: str, webhook_url: str,
                                  message_id: str,
                                  channel_id: str | None = None,
                                  guild_id: str | None = None) -> None:
        """Persist the Discord message ID a posted alert mapped to so the
        reconciler can later post threaded outcome notifications to the
        same channel (with a jump-to link to the original)."""
        with self._conn() as c:
            c.execute(
                "INSERT OR REPLACE INTO discord_messages "
                "(alert_dedup_key, webhook_url, message_id, channel_id, "
                " guild_id, events_notified) "
                "VALUES (?, ?, ?, ?, ?, "
                "  COALESCE((SELECT events_notified FROM discord_messages "
                "            WHERE alert_dedup_key = ?), ''))",
                [alert_dedup_key, webhook_url, message_id, channel_id,
                 guild_id, alert_dedup_key]
            )

    def get_discord_message(self, alert_dedup_key: str) -> dict[str, Any] | None:
        """Lookup the original Discord message info for an alert. Returns
        None if the alert wasn't successfully posted (e.g. webhook failed,
        Discord disabled, alert pre-dates the feature)."""
        with self._conn() as c:
            row = c.execute(
                "SELECT webhook_url, message_id, channel_id, guild_id, "
                "       events_notified "
                "FROM discord_messages WHERE alert_dedup_key = ?",
                [alert_dedup_key]
            ).fetchone()
        if not row:
            return None
        events = set(filter(None, (row["events_notified"] or "").split(",")))
        return {
            "webhook_url": row["webhook_url"],
            "message_id": row["message_id"],
            "channel_id": row["channel_id"],
            "guild_id": row["guild_id"],
            "events_notified": events,
        }

    def mark_discord_event_notified(self, alert_dedup_key: str,
                                       event: str) -> bool:
        """Atomically record that `event` has been posted for this alert.
        Returns True if this was the first time (caller should post the
        notification), False if it was already recorded (caller should
        skip — prevents duplicate pings on reconciler tick replays)."""
        with self._conn() as c:
            row = c.execute(
                "SELECT events_notified FROM discord_messages "
                "WHERE alert_dedup_key = ?",
                [alert_dedup_key]
            ).fetchone()
            if not row:
                return False
            existing = set(filter(None, (row["events_notified"] or "").split(",")))
            if event in existing:
                return False
            existing.add(event)
            c.execute(
                "UPDATE discord_messages SET events_notified = ? "
                "WHERE alert_dedup_key = ?",
                [",".join(sorted(existing)), alert_dedup_key]
            )
        return True

    def log_admin_action(self, action: str, actor_ip: str | None,
                         details: dict[str, Any] | None = None,
                         result: str = "ok") -> None:
        """Append-only audit entry. NEVER pass secret material in `details`."""
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        details_json = json.dumps(details, default=str) if details else None
        with self._conn() as c:
            c.execute(
                "INSERT INTO admin_audit (ts, actor_ip, action, details, result) "
                "VALUES (?, ?, ?, ?, ?)",
                [ts, actor_ip, action, details_json, result],
            )

    def list_admin_audit(self, limit: int = 100) -> list[dict[str, Any]]:
        sql = "SELECT * FROM admin_audit ORDER BY ts DESC LIMIT ?"
        with self._conn() as c:
            return [dict(r) for r in c.execute(sql, [limit]).fetchall()]

    # ---- execution idempotency + live orders (Phase B) ----
    def claim_execution(self, alert_dedup_key: str, mode: str,
                        result: str = "placed",
                        details: dict[str, Any] | None = None) -> bool:
        """Atomically reserve the right to execute an order for this alert.
        Returns True if this caller won the race (caller proceeds to place the
        order), False if a prior caller already claimed it. The INSERT-OR-IGNORE
        is the idempotency primitive — no order ever submits twice for the
        same alert_dedup_key, even across restarts."""
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        details_json = json.dumps(details, default=str) if details else None
        with self._conn() as c:
            cur = c.execute(
                "INSERT OR IGNORE INTO executed_setups "
                "(alert_dedup_key, ts, mode, result, details) VALUES (?, ?, ?, ?, ?)",
                [alert_dedup_key, ts, mode, result, details_json],
            )
            return cur.rowcount == 1

    def update_execution_result(self, alert_dedup_key: str, result: str,
                                 details: dict[str, Any] | None = None) -> None:
        """Update the outcome of a claimed execution (e.g. claim said 'placed'
        but the exchange call failed -> update to 'error:...'). Used so the
        audit row reflects the actual result, not the optimistic one."""
        details_json = json.dumps(details, default=str) if details else None
        with self._conn() as c:
            c.execute(
                "UPDATE executed_setups SET result=?, details=? WHERE alert_dedup_key=?",
                [result, details_json, alert_dedup_key],
            )

    def realized_pnl_summary(self, since: datetime,
                              source: str = "engine",
                              until: datetime | None = None) -> dict[str, Any]:
        """Aggregate $ P&L from closed engine trades since `since`.

        Realized $ per trade = r_realized × size_usd × stop_distance_pct,
        where stop_distance_pct = |entry - sl| / entry.

        Reads from journal_entries (canonical source after the Phase B9
        unification) instead of trades. This ensures all closed trades
        appear, regardless of whether they were closed by:
          * Reconciler (engine-routed bracket fills)
          * TradeMonitor (candle-touch detection)
          * Manual close (cleanup endpoints)

        size_usd is populated from journal_entries.size_usd when present
        (Reconciler always writes it). For TradeMonitor closes that
        pre-date the unification or have no fill data, we COALESCE with
        a synthetic estimate: alert.entry × default_qty_proxy from the
        live_orders row when joinable.

        source filter:
          'engine'  -> only result_source='reconciler' (engine-routed)
          'monitor' -> only result_source='monitor' (TradeMonitor)
          'all'     -> any closed trade with r_realized set (default)

        Returns:
          totals: {trades, realized_usd, total_r, win_rate}
          by_symbol: [{symbol, trades, realized_usd, total_r}]
          by_outcome: [{outcome, n, realized_usd, total_r}]
        """
        s = since.isoformat()
        # Optional EXCLUSIVE upper bound (Performance date-range picker).
        # Empty when the caller uses the rolling-days window.
        u_params = [until.isoformat()] if until else []
        u_raw = " AND ts < ?" if until else ""
        u_closed = " AND je.closed_at < ?" if until else ""  # noqa: F841
        # Source filter — applied at journal_entries.result_source.
        # 'all' (default) shows every closed trade with R; 'engine'
        # restricts to reconciler-closed (matching old behavior).
        if source == "engine":
            src_filter = "AND je.result_source = 'reconciler'"
        elif source == "monitor":
            src_filter = "AND je.result_source = 'monitor'"
        elif source == "all":
            src_filter = ""
        else:  # legacy 'engine' default preserved for callers
            src_filter = "AND je.result_source = 'reconciler'"
        base = (
            "FROM journal_entries je "
            "JOIN alerts a ON a.dedup_key = je.alert_dedup_key "
            "LEFT JOIN ("
            "  SELECT alert_dedup_key, "
            "    MAX(COALESCE(filled_qty, qty)) AS qty_used, "
            "    MAX(COALESCE(avg_fill_price, price)) AS px_used "
            "  FROM live_orders GROUP BY alert_dedup_key"
            ") lo ON lo.alert_dedup_key = je.alert_dedup_key "
            f"WHERE je.closed_at >= ?{u_closed} AND {RESOLVED_FILTER} "
            # a.sl can be NULL (imported positions with no SL on file)
            # — COALESCE in pnl_expr handles it by preferring net_pnl_usd.
            f"AND a.entry IS NOT NULL AND a.entry > 0 {src_filter}"
        )
        # size_usd: prefer journal_entries.size_usd (set by Reconciler);
        # fall back to live_orders.qty × live_orders.fill_price (for
        # TradeMonitor closes); finally 0 (excluded from $ math but R
        # math still works).
        size_expr = (
            "COALESCE(je.size_usd, lo.qty_used * lo.px_used, 0)"
        )
        # $ P&L: prefer HL's actual closedPnl − fees (set by reconciler
        # when fills are available — works for SL-less imports too).
        # Fall back to the R × size × stop_pct derivation for legacy
        # rows that don't have net_pnl_usd set. Final fallback is 0.
        pnl_expr = (
            f"COALESCE(je.net_pnl_usd, "
            f"  je.r_realized * {size_expr} * ABS(a.entry - a.sl) / a.entry, "
            f"  0)"
        )
        with self._conn() as c:
            totals_row = c.execute(
                f"SELECT COUNT(*) AS n, "
                f"  COALESCE(SUM({pnl_expr}), 0) AS realized_usd, "
                f"  COALESCE(SUM(je.r_realized), 0) AS total_r, "
                f"  SUM(CASE WHEN je.r_realized > 0 THEN 1 ELSE 0 END) AS wins, "
                f"  SUM(CASE WHEN je.r_realized < 0 THEN 1 ELSE 0 END) AS losses "
                f"{base}", [s] + u_params,
            ).fetchone()
            n_trades = totals_row["n"] or 0
            by_symbol = [dict(r) for r in c.execute(
                f"SELECT a.symbol, COUNT(*) AS trades, "
                f"  COALESCE(SUM({pnl_expr}), 0) AS realized_usd, "
                f"  COALESCE(SUM(je.r_realized), 0) AS total_r "
                f"{base} GROUP BY a.symbol ORDER BY realized_usd DESC", [s] + u_params,
            ).fetchall()]
            by_outcome = [dict(r) for r in c.execute(
                f"SELECT je.result AS outcome, COUNT(*) AS n, "
                f"  COALESCE(SUM({pnl_expr}), 0) AS realized_usd, "
                f"  COALESCE(SUM(je.r_realized), 0) AS total_r "
                f"{base} GROUP BY je.result ORDER BY n DESC", [s] + u_params,
            ).fetchall()]
        wins_n = totals_row["wins"] or 0
        losses_n = totals_row["losses"] or 0
        decided_n = wins_n + losses_n
        return {
            "totals": {
                "trades": n_trades,
                "realized_usd": round(totals_row["realized_usd"] or 0, 2),
                "total_r": round(totals_row["total_r"] or 0, 3),
                # WR excludes scratches: W / (W + L)
                "win_rate": round(wins_n / decided_n, 3) if decided_n > 0 else 0,
            },
            "by_symbol": by_symbol,
            "by_outcome": by_outcome,
        }

    def get_execution(self, alert_dedup_key: str) -> dict[str, Any] | None:
        """Targeted executed_setups lookup — the engine-outcome discriminator
        for a single alert. Distinguishes 'engine never claimed it' (None)
        from pending / placed / rejected:* / error:*."""
        with self._conn() as c:
            r = c.execute(
                "SELECT * FROM executed_setups WHERE alert_dedup_key = ?",
                [alert_dedup_key]).fetchone()
            return dict(r) if r else None

    def list_phantom_pending_engine_rows(self, grace_seconds: float = 180.0,
                                           limit: int = 50) -> list[dict[str, Any]]:
        """Journal rows still OPEN whose engine outcome is terminal-failed
        (executed_setups says error:* or rejected:*) and which never got a
        live_orders row — i.e. no order ever reached the exchange but the
        journal row is masquerading as an open position.

        These leak when process_setup dies mid-flight (exception → returns
        None → the receiver's PreTradeRejection stamping never fires) or
        when the process crashes between recording the rejection and
        stamping the journal. Same-second alert twins widen the window:
        they serialize through the order-pick lock and the second one hits
        gates/sizing under state the first just changed.

        `grace_seconds` keeps genuinely in-flight attempts out of the
        sweep (claim rows in 'pending' are excluded regardless)."""
        cutoff = (datetime.now(timezone.utc)
                  - timedelta(seconds=grace_seconds)).strftime(
                      "%Y-%m-%dT%H:%M:%S.%fZ")
        # A live_orders row is 'dead at placement' when the exchange
        # refused the order synchronously — status 'rejected', or 'error'
        # with no exchange_order_id ever issued. Nothing can be resting
        # on HL for such a row (unlike 'cancelled', where a failed
        # cancel-ack could leave the order alive — those stay with the
        # reconciler). Example leak (the BTC-ghost, second edition):
        # same-second twins both sized against one free slot; the loser
        # hit 'Insufficient margin' AT the exchange — a rejected row
        # that no code path ever reconciled back into the journal.
        #
        # 'cancelled' is dead too (third edition, the AVAX protection_
        # failed timeout): when a bracket leg fails to place, the
        # engine's cleanup cancels the entry and stamps the live row
        # 'cancelled' DIRECTLY — bypassing the reconciler transition
        # that normally closes the journal, so the journal masquerades
        # as an open position forever. cleanup only writes 'cancelled'
        # after HL ACKED the cancel, so nothing can still be resting.
        # 'error' WITH an oid stays excluded on purpose: an un-acked
        # cancel may have left the order alive — reconciler's problem.
        DEAD_AT_PLACEMENT = ("lo.status IN ('rejected', 'cancelled') OR "
                             "(lo.status = 'error' AND lo.exchange_order_id IS NULL)")
        with self._conn() as c:
            # Case 1: engine terminally failed before any order row.
            rows = c.execute(
                """
                SELECT je.alert_dedup_key AS dedup_key, es.result AS engine_result,
                       a.entry
                FROM journal_entries je
                JOIN executed_setups es
                  ON es.alert_dedup_key = je.alert_dedup_key
                LEFT JOIN alerts a ON a.dedup_key = je.alert_dedup_key
                WHERE je.closed_at IS NULL
                  AND es.ts <= ?
                  AND (es.result LIKE 'error:%' OR es.result LIKE 'rejected:%')
                  AND NOT EXISTS (
                    SELECT 1 FROM live_orders lo
                    WHERE lo.alert_dedup_key = je.alert_dedup_key
                  )
                LIMIT ?
                """, [cutoff, limit]).fetchall()
            out = [dict(r) for r in rows]
            # Case 2: order rows exist but EVERY one died at placement —
            # the exchange refused; nothing to reconcile, journal must close.
            rows2 = c.execute(
                f"""
                SELECT je.alert_dedup_key AS dedup_key,
                       'order_rejected: ' || COALESCE(
                           (SELECT lo2.error_msg FROM live_orders lo2
                            WHERE lo2.alert_dedup_key = je.alert_dedup_key
                            ORDER BY lo2.id DESC LIMIT 1), 'exchange refused')
                         AS engine_result,
                       a.entry
                FROM journal_entries je
                LEFT JOIN alerts a ON a.dedup_key = je.alert_dedup_key
                WHERE je.closed_at IS NULL
                  AND EXISTS (
                    SELECT 1 FROM live_orders lo
                    WHERE lo.alert_dedup_key = je.alert_dedup_key
                      AND ({DEAD_AT_PLACEMENT})
                      AND lo.placed_at <= ?
                  )
                  AND NOT EXISTS (
                    SELECT 1 FROM live_orders lo
                    WHERE lo.alert_dedup_key = je.alert_dedup_key
                      AND NOT ({DEAD_AT_PLACEMENT})
                  )
                LIMIT ?
                """, [cutoff, limit]).fetchall()
            seen = {r["dedup_key"] for r in out}
            out.extend(dict(r) for r in rows2 if r["dedup_key"] not in seen)
            return out

    def list_executions(self, limit: int = 100) -> list[dict[str, Any]]:
        sql = "SELECT * FROM executed_setups ORDER BY ts DESC LIMIT ?"
        with self._conn() as c:
            return [dict(r) for r in c.execute(sql, [limit]).fetchall()]

    def add_live_order(self, row: dict[str, Any]) -> int:
        cols = list(row.keys())
        placeholders = ",".join("?" for _ in cols)
        sql = f"INSERT INTO live_orders ({','.join(cols)}) VALUES ({placeholders})"
        with self._conn() as c:
            cur = c.execute(sql, [row[k] for k in cols])
            return cur.lastrowid

    def update_live_order(self, order_id: int, **changes: Any) -> None:
        if not changes:
            return
        set_clause = ",".join(f"{k}=?" for k in changes)
        with self._conn() as c:
            c.execute(
                f"UPDATE live_orders SET {set_clause} WHERE id=?",
                [*changes.values(), order_id],
            )

    def recent_orders_with_levels(self, window_minutes: float,
                                    limit: int = 50) -> list[dict[str, Any]]:
        """Orders placed within the last `window_minutes`, joined to their
        originating alert for level_name / side / timeframe. Feeds the
        engine's correlated-entry guard: BTC and ETH sweep the same session
        levels near-simultaneously, so two 'different' setups from the same
        (level_name, side) are one trade idea carrying double risk.

        Includes every row where risk actually existed or exists (an
        already-stopped-out order still counts: re-entering the same
        failed idea inside the window is the same concentration mistake).
        Excludes rows where risk NEVER existed — cancelled, exchange-
        rejected, and dead-at-placement errors (status='error' with no
        exchange_order_id). Counting those as blockers would let a
        failed attempt phantom-block the whole wave behind it: the idea
        taken by nobody, every sibling rejected anyway."""
        since = (datetime.now(timezone.utc)
                 - timedelta(minutes=window_minutes)).isoformat()
        sql = (
            "SELECT lo.alert_dedup_key, lo.placed_at, lo.symbol AS coin, "
            "       a.side, a.level_name, a.timeframe, a.symbol "
            "FROM live_orders lo "
            "LEFT JOIN alerts a ON a.dedup_key = lo.alert_dedup_key "
            "WHERE lo.placed_at >= ? "
            "  AND lo.status NOT IN ('cancelled','rejected') "
            "  AND NOT (lo.status = 'error' AND lo.exchange_order_id IS NULL) "
            "ORDER BY lo.placed_at DESC LIMIT ?"
        )
        with self._conn() as c:
            return [dict(r) for r in c.execute(sql, [since, limit]).fetchall()]

    def list_live_orders(self, only_open: bool = False,
                         limit: int = 200) -> list[dict[str, Any]]:
        # 'only_open' returns rows in any non-terminal state: a resting
        # limit ('submitted','open'), or a filled position with its
        # bracket still being tracked ('filled'). Terminal states
        # (closed, cancelled, rejected, error) are excluded — the
        # reconciler stops watching those. Critical bug fix: 'filled'
        # used to be excluded, which meant once an entry filled the
        # reconciler stopped polling — couldn't detect bracket fills,
        # couldn't detect manual closes on HL.
        where = "WHERE status IN ('submitted','open','filled')" if only_open else ""
        sql = f"SELECT * FROM live_orders {where} ORDER BY placed_at DESC LIMIT ?"
        with self._conn() as c:
            return [dict(r) for r in c.execute(sql, [limit]).fetchall()]

    # ---- sub-accounts (Phase B6) ----
    def list_sub_accounts(self, only_enabled: bool = False) -> list[dict[str, Any]]:
        """Return all sub-accounts with their public fields. agent_key
        stays encrypted — never returned by this method. Use
        get_sub_account_agent_key(id, admin_secret) to retrieve it."""
        where = "WHERE enabled = 1" if only_enabled else ""
        sql = (
            "SELECT id, name, address, enabled, allocation_priority, "
            "       created_at, notes, last_seen_equity, last_seen_at, "
            "       (agent_key_encrypted IS NOT NULL) AS has_agent_key "
            f"FROM sub_accounts {where} "
            "ORDER BY allocation_priority ASC, id ASC"
        )
        with self._conn() as c:
            return [dict(r) for r in c.execute(sql).fetchall()]

    def add_sub_account(self, *, name: str, address: str,
                         agent_key: str | None, admin_secret: str,
                         allocation_priority: int = 100,
                         notes: str | None = None) -> int:
        """Persist a sub-account record. Agent key is Fernet-encrypted at
        rest using a key derived from admin_secret. Returns the new row id."""
        if not name or not name.strip():
            raise ValueError("name required")
        if not address or not address.strip().startswith("0x"):
            raise ValueError("address must be a 0x-prefixed hex string")
        enc: str | None = None
        if agent_key and agent_key.strip():
            fernet = _fernet_from_admin_secret(admin_secret)
            enc = fernet.encrypt(agent_key.strip().encode()).decode()
        with self._conn() as c:
            cur = c.execute(
                "INSERT INTO sub_accounts (name, address, agent_key_encrypted, "
                "allocation_priority, notes) VALUES (?, ?, ?, ?, ?)",
                [name.strip(), address.strip().lower(), enc,
                  int(allocation_priority), notes],
            )
            return cur.lastrowid

    def update_sub_account(self, sub_id: int, *, admin_secret: str | None = None,
                            **fields: Any) -> bool:
        """Update an existing sub-account. If `agent_key` is in fields, it
        must be paired with admin_secret for encryption. Pass agent_key=''
        to clear (revert to using the master agent)."""
        allowed = {"name", "address", "agent_key", "enabled",
                   "allocation_priority", "notes",
                   "last_seen_equity", "last_seen_at"}
        clean = {k: v for k, v in fields.items() if k in allowed}
        if not clean:
            return False
        sets: list[str] = []
        vals: list[Any] = []
        for k, v in clean.items():
            if k == "agent_key":
                if v == "" or v is None:
                    sets.append("agent_key_encrypted=?")
                    vals.append(None)
                else:
                    if not admin_secret:
                        raise RuntimeError(
                            "admin_secret required to update agent_key")
                    fernet = _fernet_from_admin_secret(admin_secret)
                    enc = fernet.encrypt(str(v).strip().encode()).decode()
                    sets.append("agent_key_encrypted=?")
                    vals.append(enc)
            elif k == "address":
                sets.append("address=?")
                vals.append(str(v).strip().lower())
            elif k == "enabled":
                sets.append("enabled=?")
                vals.append(1 if v else 0)
            else:
                sets.append(f"{k}=?")
                vals.append(v)
        vals.append(sub_id)
        with self._conn() as c:
            cur = c.execute(
                f"UPDATE sub_accounts SET {','.join(sets)} WHERE id=?", vals)
            return cur.rowcount == 1

    def update_sub_account_last_seen(self, sub_id: int,
                                       equity: float | None,
                                       ts_iso: str) -> None:
        """Cheap write called from the reconciler each tick. Captures the
        sub's current account equity so the dashboard can render per-sub
        balances without making the client query HL on page load. NOT
        guarded by admin_secret because nothing here is sensitive.

        Pass equity=None to NULL out the column — used when the sub's
        client falls back to master (agent key broken) so the dashboard
        shows '(never refreshed)' instead of a misleading master value."""
        eq_val = float(equity) if equity is not None else None
        with self._conn() as c:
            c.execute(
                "UPDATE sub_accounts SET last_seen_equity=?, last_seen_at=? "
                "WHERE id=?",
                [eq_val, ts_iso, int(sub_id)],
            )

    def delete_sub_account(self, sub_id: int) -> bool:
        """Hard-delete a sub-account record. Won't touch live_orders rows
        that reference it — those keep sub_account_id pointing at a now-
        nonexistent row (effectively orphaned in the local view, but the
        original HL trade history is preserved)."""
        with self._conn() as c:
            cur = c.execute("DELETE FROM sub_accounts WHERE id=?", [sub_id])
            return cur.rowcount == 1

    def get_sub_account(self, sub_id: int) -> dict[str, Any] | None:
        """Fetch one sub-account by id. Includes the encrypted key blob —
        callers that need the decrypted key should use
        get_sub_account_agent_key instead."""
        with self._conn() as c:
            row = c.execute(
                "SELECT * FROM sub_accounts WHERE id = ?", [sub_id],
            ).fetchone()
            return dict(row) if row else None

    def list_live_orders_for_sub(self, sub_account_id: int | None,
                                    only_open: bool = True) -> list[dict[str, Any]]:
        """live_orders rows for a specific sub-account (or master when
        sub_account_id is None). Used by the engine to determine if a
        slot is free."""
        where = "WHERE sub_account_id IS ?" if sub_account_id is None else "WHERE sub_account_id = ?"
        status_clause = " AND status IN ('submitted','open','filled')" if only_open else ""
        sql = f"SELECT * FROM live_orders {where}{status_clause} ORDER BY placed_at DESC"
        with self._conn() as c:
            return [dict(r) for r in c.execute(sql, [sub_account_id]).fetchall()]

    def get_sub_account_agent_key(self, sub_id: int, admin_secret: str
                                    ) -> str | None:
        """Decrypt + return the agent key for a sub-account. Returns None
        if the sub-account has no key set (engine should use the master
        agent for actions on this sub-account)."""
        with self._conn() as c:
            row = c.execute(
                "SELECT agent_key_encrypted FROM sub_accounts WHERE id=?",
                [sub_id],
            ).fetchone()
        if not row or not row["agent_key_encrypted"]:
            return None
        fernet = _fernet_from_admin_secret(admin_secret)
        try:
            return fernet.decrypt(row["agent_key_encrypted"].encode()).decode()
        except Exception:
            log.exception("sub-account agent_key decrypt failed (was "
                           "ADMIN_SECRET rotated?)")
            return None

    def upsert_engine_trade(self, alert_dedup_key: str, *, opened_at: str,
                             closed_at: str | None = None,
                             outcome: str | None = None,
                             r_realized: float | None = None,
                             size_usd: float | None = None,
                             notes: str | None = None) -> None:
        """Idempotent write of an engine-auto row in the trades table.
        Keyed by alert_dedup_key + 'engine-auto:' notes prefix so manual
        trade entries on the same alert are not disturbed. Once this row
        exists, every analytics surface that reads from `trades` (win
        rate, R curve, edge analysis, ...) picks up the engine's trades
        automatically."""
        with self._conn() as c:
            # Skip if a manual row already exists — never overwrite operator
            # input.
            existing = c.execute(
                "SELECT id FROM trades WHERE alert_dedup_key=? "
                "AND (notes IS NULL OR notes NOT LIKE 'engine-auto:%')",
                [alert_dedup_key],
            ).fetchone()
            if existing:
                log.warning("upsert_engine_trade: skipping %s — manual trade row exists",
                             alert_dedup_key)
                return
            c.execute(
                "DELETE FROM trades WHERE alert_dedup_key=? AND notes LIKE 'engine-auto:%'",
                [alert_dedup_key],
            )
            c.execute(
                "INSERT INTO trades (alert_dedup_key, opened_at, closed_at, "
                "outcome, r_realized, size_usd, notes) VALUES (?, ?, ?, ?, ?, ?, ?)",
                [alert_dedup_key, opened_at, closed_at, outcome,
                  r_realized, size_usd, notes],
            )

    # ---- stats ----
    def stats(self, since: datetime, timeframe: str | None = None,
              source: str | None = None,
              channel: str | None = None,
              until: datetime | None = None) -> dict[str, Any]:
        """Aggregated performance metrics for alerts and trades since `since`.

        Returns nested dicts keyed by dimension. Frontend renders heatmaps and
        breakdowns from these. timeframe accepts None / "1m" / "15m" / ... /
        "not_1m" (exclude scalp) / "1m_only" (isolate scalp). `source`
        accepts None/"all" / "engine" / "manual" — filters trade-outcome
        queries to journal_entries with/without a matching live_orders row.
        Signal-level alert breakdowns (Detection Heatmap, Level Type
        Performance, etc.) ALSO honor the source filter via
        `_alert_source_filter`, so the default 'engine' view shows only the
        alerts that were actually traded — matching what Performance and
        Trade Outcomes report.

        `channel` accepts None / 'strict' / 'loose' — restricts every
        breakdown to one channel so operators trading only one channel
        don't see noise from the other in heatmaps / side bias / etc.
        """
        s = since.isoformat()
        # Optional EXCLUSIVE upper bound (Performance date-range picker).
        # Empty when the caller uses the rolling-days window.
        u_params = [until.isoformat()] if until else []
        u_raw = " AND ts < ?" if until else ""
        u_closed = " AND je.closed_at < ?" if until else ""  # noqa: F841
        tf_clause, tf_params = _tf_filter(timeframe)
        src_clause = _source_filter(source)
        # Two channel clauses — one for queries joined to alerts (uses
        # a.channel) and one for pure-alert queries (uses channel). Same
        # value, same param.
        ch_clause_a = ""
        ch_clause_raw = ""
        ch_params: list[Any] = []
        if channel in ("strict", "loose"):
            ch_clause_a = " AND a.channel = ?"
            ch_clause_raw = " AND channel = ?"
            ch_params = [channel]
        # Alert-level source filter: when source='engine' (default), the
        # Detection Heatmap / Side Bias / Symbol / Session / Deviation
        # / Hour breakdowns count ONLY alerts that became real trades
        # (have a live_orders row). Without this they'd show every
        # detected alert — e.g. Side Bias showing 100 LONG/SHORT counts
        # when the engine only traded 4.
        src_alert_clause = _alert_source_filter(source)
        with self._conn() as c:
            # Alert-only breakdowns: filter out synthetic-import alert
            # rows (back-fills for orphan HL positions). They carry
            # sentinel timeframe/channel='imported' that would show up as
            # a fake bucket otherwise.
            tf_ch_grade = [
                dict(r) for r in c.execute(
                    f"SELECT timeframe, channel, COALESCE(grade,'(none)') AS grade, COUNT(*) AS n "
                    f"FROM alerts WHERE ts >= ?{u_raw} AND dedup_key NOT LIKE 'import:%' {EXCLUDE_FAIL_GRADE_RAW}{ch_clause_raw}{src_alert_clause} "
                    f"GROUP BY timeframe, channel, grade", [s] + u_params + ch_params
                ).fetchall()
            ]
            level_breakdown = [
                dict(r) for r in c.execute(
                    f"SELECT COALESCE(level_name,'(none)') AS level_name, "
                    f"timeframe, channel, COUNT(*) AS n "
                    f"FROM alerts WHERE ts >= ?{u_raw} AND dedup_key NOT LIKE 'import:%' {EXCLUDE_FAIL_GRADE_RAW}{ch_clause_raw}{src_alert_clause} "
                    f"GROUP BY level_name, timeframe, channel", [s] + u_params + ch_params
                ).fetchall()
            ]
            trade_outcomes = [
                dict(r) for r in c.execute(
                    f"SELECT a.timeframe, a.channel, COALESCE(a.grade,'(none)') AS grade, "
                    f"       {RESULT_TO_OUTCOME_SQL} AS outcome, "
                    f"       COUNT(*) AS n, COALESCE(SUM(je.r_realized), 0) AS r_sum "
                    f"FROM journal_entries je "
                    f"JOIN alerts a ON a.dedup_key = je.alert_dedup_key "
                    # LEFT JOIN to the most-recent live_orders row per
                    # dedup_key so RESULT_TO_OUTCOME_SQL can read tps_hit
                    # and attribute reconciler-style WIN/LOSS results to
                    # a specific TP bucket. Without this, those rows
                    # rendered as "null" pills in Trade Outcomes Detail.
                    f"LEFT JOIN ("
                    f"  SELECT alert_dedup_key, tps_hit, profit_locked, "
                    f"         ROW_NUMBER() OVER (PARTITION BY alert_dedup_key "
                    f"                            ORDER BY id DESC) AS rn "
                    f"  FROM live_orders"
                    f") lo ON lo.alert_dedup_key = je.alert_dedup_key AND lo.rn = 1 "
                    f"WHERE je.closed_at >= ?{u_closed} AND {RESOLVED_FILTER} "
                    f"  {EXCLUDE_SYNTHETIC_IMPORTS} {EXCLUDE_FAIL_GRADE_A}{tf_clause}{src_clause}{ch_clause_a} "
                    f"GROUP BY a.timeframe, a.channel, grade, outcome",
                    [s] + u_params + tf_params + ch_params
                ).fetchall()
            ]
            r_curve = [
                dict(r) for r in c.execute(
                    f"SELECT je.closed_at, je.r_realized, a.timeframe, a.channel, a.symbol "
                    f"FROM journal_entries je "
                    f"JOIN alerts a ON a.dedup_key = je.alert_dedup_key "
                    f"WHERE je.closed_at >= ?{u_closed} AND {RESOLVED_FILTER} "
                    f"  {EXCLUDE_SYNTHETIC_IMPORTS} {EXCLUDE_FAIL_GRADE_A}{tf_clause}{src_clause}{ch_clause_a} "
                    f"ORDER BY je.closed_at ASC", [s] + u_params + tf_params + ch_params
                ).fetchall()
            ]
        return {
            "tf_ch_grade": tf_ch_grade,
            "level_breakdown": level_breakdown,
            "trade_outcomes": trade_outcomes,
            "r_curve": r_curve,
            "timeframe_filter": timeframe or "all",
        }

    def extended_stats(self, since: datetime, timeframe: str | None = None,
                        source: str | None = None,
                        channel: str | None = None,
                        until: datetime | None = None) -> dict[str, Any]:
        """Deep analytics: session, hour-of-day, symbol, side, deviation,
        confidence calibration, derived performance metrics. timeframe filter
        applies to best/worst-trades only (the alert-level breakdowns stay
        unfiltered since they're per-TF aggregates themselves).

        `channel` restricts every breakdown to one channel so the user
        only sees data from the channel they actually trade."""
        s = since.isoformat()
        # Optional EXCLUSIVE upper bound (Performance date-range picker).
        # Empty when the caller uses the rolling-days window.
        u_params = [until.isoformat()] if until else []
        u_raw = " AND ts < ?" if until else ""
        u_closed = " AND je.closed_at < ?" if until else ""  # noqa: F841
        tf_clause, tf_params = _tf_filter(timeframe)
        src_clause = _source_filter(source)
        ch_clause_a = ""
        ch_clause_raw = ""
        ch_params: list[Any] = []
        if channel in ("strict", "loose"):
            ch_clause_a = " AND a.channel = ?"
            ch_clause_raw = " AND channel = ?"
            ch_params = [channel]
        # Alert-level source filter (see stats() docstring) — restricts
        # session/hour/symbol/side/deviation breakdowns to traded alerts.
        src_alert_clause = _alert_source_filter(source)
        with self._conn() as c:
            # Session breakdown (Asian 00-08 UTC, London 08-16, NY 13-21)
            # Use the alert's level time (when sweep happened), not ts (when row was written).
            # Synthetic-import alerts excluded — they have no strategy
            # provenance and would muddy the session attribution.
            session_rows = [
                dict(r) for r in c.execute(
                    f"SELECT timeframe, channel, COALESCE(grade,'(none)') AS grade, "
                    f"  {session_case_sql('ts')} AS session, "
                    f"  COUNT(*) AS n "
                    f"FROM alerts WHERE ts >= ?{u_raw} AND dedup_key NOT LIKE 'import:%' {EXCLUDE_FAIL_GRADE_RAW}{ch_clause_raw}{src_alert_clause} "
                    f"GROUP BY timeframe, channel, grade, session", [s] + u_params + ch_params
                ).fetchall()
            ]
            # Hour-of-day breakdown — bucket in ET so the dashboard heatmap
            # shows the trader's local hours, not UTC. Fetch raw (ts, channel)
            # and aggregate in Python since SQLite has no proper TZ support.
            raw = c.execute(
                f"SELECT ts, channel FROM alerts WHERE ts >= ?{u_raw} "
                f"AND dedup_key NOT LIKE 'import:%' "
                f"{EXCLUDE_FAIL_GRADE_RAW}{ch_clause_raw}{src_alert_clause}",
                [s] + u_params + ch_params
            ).fetchall()
            from zoneinfo import ZoneInfo
            _ET = ZoneInfo("America/New_York")
            hour_acc: dict[tuple[int, str], int] = {}
            for r in raw:
                ts_str = r["ts"]
                if not ts_str:
                    continue
                try:
                    dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    et_hour = dt.astimezone(_ET).hour
                except (ValueError, AttributeError):
                    continue
                key = (et_hour, r["channel"])
                hour_acc[key] = hour_acc.get(key, 0) + 1
            hour_rows = [{"hour": h, "channel": ch, "n": n}
                         for (h, ch), n in hour_acc.items()]
            # Symbol breakdown
            symbol_rows = [
                dict(r) for r in c.execute(
                    f"SELECT symbol, timeframe, channel, COALESCE(grade,'(none)') AS grade, COUNT(*) AS n "
                    f"FROM alerts WHERE ts >= ?{u_raw} AND dedup_key NOT LIKE 'import:%' {EXCLUDE_FAIL_GRADE_RAW}{ch_clause_raw}{src_alert_clause} "
                    f"GROUP BY symbol, timeframe, channel, grade", [s] + u_params + ch_params
                ).fetchall()
            ]
            # Side bias
            side_rows = [
                dict(r) for r in c.execute(
                    f"SELECT COALESCE(side,'?') AS side, timeframe, channel, "
                    f"  COALESCE(grade,'(none)') AS grade, COUNT(*) AS n "
                    f"FROM alerts WHERE ts >= ?{u_raw} AND dedup_key NOT LIKE 'import:%' {EXCLUDE_FAIL_GRADE_RAW}{ch_clause_raw}{src_alert_clause} "
                    f"GROUP BY side, timeframe, channel, grade", [s] + u_params + ch_params
                ).fetchall()
            ]
            # Deviation buckets (binned by 0.1% steps up to 1.0%, then >1%)
            dev_rows = [
                dict(r) for r in c.execute(
                    f"SELECT "
                    f"  CASE "
                    f"    WHEN deviation_pct < 0.1 THEN '0.0-0.1' "
                    f"    WHEN deviation_pct < 0.2 THEN '0.1-0.2' "
                    f"    WHEN deviation_pct < 0.3 THEN '0.2-0.3' "
                    f"    WHEN deviation_pct < 0.4 THEN '0.3-0.4' "
                    f"    WHEN deviation_pct < 0.5 THEN '0.4-0.5' "
                    f"    WHEN deviation_pct < 1.0 THEN '0.5-1.0' "
                    f"    ELSE '>1.0' END AS dev_bucket, "
                    f"  channel, COALESCE(grade,'(none)') AS grade, COUNT(*) AS n "
                    f"FROM alerts WHERE ts >= ?{u_raw} AND deviation_pct IS NOT NULL "
                    f"  AND dedup_key NOT LIKE 'import:%' "
                    f"  {EXCLUDE_FAIL_GRADE_RAW}{ch_clause_raw}{src_alert_clause} "
                    f"GROUP BY dev_bucket, channel, grade", [s] + u_params + ch_params
                ).fetchall()
            ]
            # Confidence calibration: AI confidence vs realized R per closed
            # trade. Sourced from journal_entries — the TradeMonitor writes
            # outcomes there, not the legacy `trades` table.
            confidence_points = [
                dict(r) for r in c.execute(
                    f"SELECT a.grade_confidence, je.r_realized, a.grade, a.timeframe, a.channel "
                    f"FROM journal_entries je JOIN alerts a ON a.dedup_key = je.alert_dedup_key "
                    f"WHERE je.closed_at >= ?{u_closed} AND a.grade_confidence IS NOT NULL "
                    f"  AND {RESOLVED_FILTER} "
                    f"  {EXCLUDE_SYNTHETIC_IMPORTS} {EXCLUDE_FAIL_GRADE_A}{tf_clause}{src_clause}{ch_clause_a}",
                    [s] + u_params + tf_params + ch_params
                ).fetchall()
            ]
            # Best/worst trades — read from journal_entries (TradeMonitor writes here)
            best_trades = [
                dict(r) for r in c.execute(
                    f"SELECT je.alert_dedup_key AS id, je.r_realized, je.closed_at, "
                    f"  je.opened_at, je.close_price, je.result, a.symbol, "
                    f"  a.timeframe, a.channel, a.side, a.grade, a.level_name "
                    f"FROM journal_entries je "
                    f"JOIN alerts a ON a.dedup_key = je.alert_dedup_key "
                    f"WHERE je.closed_at >= ?{u_closed} AND {RESOLVED_FILTER} "
                    f"  {EXCLUDE_SYNTHETIC_IMPORTS} {EXCLUDE_FAIL_GRADE_A}{tf_clause}{src_clause}{ch_clause_a} "
                    f"ORDER BY je.r_realized DESC LIMIT 5", [s] + u_params + tf_params + ch_params
                ).fetchall()
            ]
            worst_trades = [
                dict(r) for r in c.execute(
                    f"SELECT je.alert_dedup_key AS id, je.r_realized, je.closed_at, "
                    f"  je.opened_at, je.close_price, je.result, a.symbol, "
                    f"  a.timeframe, a.channel, a.side, a.grade, a.level_name "
                    f"FROM journal_entries je "
                    f"JOIN alerts a ON a.dedup_key = je.alert_dedup_key "
                    f"WHERE je.closed_at >= ?{u_closed} AND {RESOLVED_FILTER} "
                    f"  {EXCLUDE_SYNTHETIC_IMPORTS} {EXCLUDE_FAIL_GRADE_A}{tf_clause}{src_clause}{ch_clause_a} "
                    f"ORDER BY je.r_realized ASC LIMIT 5", [s] + u_params + tf_params + ch_params
                ).fetchall()
            ]
            # Gated alerts (would have fired but daily cap hit)
            gated_count = c.execute(
                f"SELECT COUNT(*) AS n FROM alerts WHERE ts >= ?{u_raw} AND gated = 1 "
                f"{EXCLUDE_FAIL_GRADE_RAW}{ch_clause_raw}",
                [s] + u_params + ch_params
            ).fetchone()["n"]
        return {
            "session": session_rows,
            "hour": hour_rows,
            "symbol": symbol_rows,
            "side": side_rows,
            "deviation": dev_rows,
            "confidence_points": confidence_points,
            "best_trades": best_trades,
            "worst_trades": worst_trades,
            "gated_count": gated_count,
            "timeframe_filter": timeframe or "all",
        }

    def methodology_validation(self, since: datetime, target_winrate: float = 0.70,
                                  timeframe: str | None = None,
                                  source: str | None = None,
                                  until: datetime | None = None) -> dict[str, Any]:
        """Methodology validation: A+ strict TP1 hit rate vs target_winrate
        (default 70% per CLAUDE.md). Computed per timeframe. Hardcoded to
        A+ strict because that's the methodology's high-conviction definition;
        channel filter is ignored at the call site for the same reason."""
        s = since.isoformat()
        # Optional EXCLUSIVE upper bound (Performance date-range picker).
        # Empty when the caller uses the rolling-days window.
        u_params = [until.isoformat()] if until else []
        u_raw = " AND ts < ?" if until else ""
        u_closed = " AND je.closed_at < ?" if until else ""  # noqa: F841
        tf_clause, tf_params = _tf_filter(timeframe)
        src_clause = _source_filter(source)
        with self._conn() as c:
            rows = c.execute(
                f"SELECT a.timeframe, "
                f"  COUNT(*) AS total, "
                f"  SUM(CASE WHEN je.result IN ('TP1 hit','TP1 hit (scalp)','TP2 hit','TP3 hit') THEN 1 ELSE 0 END) AS wins, "
                f"  SUM(CASE WHEN je.result IN ('SL hit','SL hit (pullback)') THEN 1 ELSE 0 END) AS losses, "
                f"  SUM(CASE WHEN je.result IN ('Time-out','Time-stop scratch') THEN 1 ELSE 0 END) AS breakeven, "
                f"  COALESCE(SUM(je.r_realized), 0) AS r_sum "
                f"FROM journal_entries je "
                f"JOIN alerts a ON a.dedup_key = je.alert_dedup_key "
                f"WHERE je.closed_at >= ?{u_closed} AND a.grade = 'A+' AND a.channel = 'strict' "
                f"  AND {RESOLVED_FILTER} "
                f"  {EXCLUDE_SYNTHETIC_IMPORTS} {EXCLUDE_FAIL_GRADE_A}{tf_clause}{src_clause} "
                f"GROUP BY a.timeframe", [s] + u_params + tf_params

            ).fetchall()
            per_tf = []
            agg_total = agg_wins = agg_losses = 0
            agg_r = 0.0
            for r in rows:
                total = r["total"] or 0
                wins = r["wins"] or 0
                losses = r["losses"] or 0
                # WR excludes scratches: W / (W + L)
                decided = wins + losses
                wr = (wins / decided) if decided else 0.0
                per_tf.append({
                    "timeframe": r["timeframe"],
                    "total": total,
                    "wins": wins,
                    "losses": losses,
                    "breakeven": r["breakeven"] or 0,
                    "win_rate": wr,
                    "r_sum": r["r_sum"] or 0,
                    "meets_target": wr >= target_winrate and total >= 5,
                })
                agg_total += total
                agg_wins += wins
                agg_losses += losses
                agg_r += r["r_sum"] or 0
            agg_decided = agg_wins + agg_losses
            overall_wr = (agg_wins / agg_decided) if agg_decided else 0.0
        return {
            "target_winrate": target_winrate,
            "per_timeframe": per_tf,
            "overall": {
                "total": agg_total,
                "wins": agg_wins,
                "win_rate": overall_wr,
                "r_sum": agg_r,
                "meets_target": overall_wr >= target_winrate and agg_total >= 10,
            },
        }

    def per_tf_performance(self, since: datetime,
                             channel: str | None = None,
                             source: str | None = None,
                             until: datetime | None = None) -> list[dict[str, Any]]:
        """Per-(timeframe, channel) breakdown for the comparison table. One row
        per TF × channel combination. Respects channel filter if provided so
        the UI can show STRICT-only, LOOSE-only, or both. Always returns all
        timeframes present in the data so the comparison view is complete."""
        s = since.isoformat()
        # Optional EXCLUSIVE upper bound (Performance date-range picker).
        # Empty when the caller uses the rolling-days window.
        u_params = [until.isoformat()] if until else []
        u_raw = " AND ts < ?" if until else ""
        u_closed = " AND je.closed_at < ?" if until else ""  # noqa: F841
        ch_clause, ch_params = ("", [])
        if channel in ("strict", "loose"):
            ch_clause, ch_params = (" AND a.channel = ?", [channel])
        src_clause = _source_filter(source)
        # Near-zero R rounds to scratch (BE). Manual closes near entry and
        # SL-at-BE fills routinely land at e.g. -0.003R; bucketing them as
        # losses inflates loss counts and produces nonsensical profit
        # factors (e.g. one +0.97R win vs a -0.003R "loss" → PF 372).
        # 0.05R ≈ $0.50 on a $10 1R, well inside slippage noise.
        BE_EPS = 0.05
        with self._conn() as c:
            rows = c.execute(
                f"SELECT a.timeframe, a.channel, "
                f"  COUNT(*) AS n, "
                f"  SUM(CASE WHEN je.r_realized >  {BE_EPS} THEN 1 ELSE 0 END) AS wins, "
                f"  SUM(CASE WHEN je.r_realized < -{BE_EPS} THEN 1 ELSE 0 END) AS losses, "
                f"  SUM(CASE WHEN ABS(je.r_realized) <= {BE_EPS} THEN 1 ELSE 0 END) AS scratches, "
                f"  COALESCE(SUM(je.r_realized), 0) AS r_sum, "
                f"  COALESCE(SUM(CASE WHEN je.r_realized >  {BE_EPS} THEN je.r_realized ELSE 0 END), 0) AS gross_won, "
                f"  COALESCE(SUM(CASE WHEN je.r_realized < -{BE_EPS} THEN je.r_realized ELSE 0 END), 0) AS gross_lost, "
                f"  MAX(je.r_realized) AS best_r, "
                f"  MIN(je.r_realized) AS worst_r "
                f"FROM journal_entries je "
                f"JOIN alerts a ON a.dedup_key = je.alert_dedup_key "
                f"WHERE je.closed_at >= ?{u_closed} AND {RESOLVED_FILTER} "
                f"  {EXCLUDE_SYNTHETIC_IMPORTS} {EXCLUDE_FAIL_GRADE_A}{ch_clause}{src_clause} "
                f"GROUP BY a.timeframe, a.channel", [s] + u_params + ch_params,
            ).fetchall()
        out = []
        for r in rows:
            n = r["n"] or 0
            wins = r["wins"] or 0
            losses = r["losses"] or 0
            gross_won = r["gross_won"] or 0.0
            gross_lost = r["gross_lost"] or 0.0
            pf = (gross_won / abs(gross_lost)) if gross_lost < 0 else (999.0 if gross_won > 0 else 0.0)
            decided = wins + losses
            out.append({
                "timeframe": r["timeframe"], "channel": r["channel"],
                "n": n, "wins": wins, "losses": losses,
                "scratches": r["scratches"] or 0,
                # WR excludes scratches: W / (W + L)
                "win_rate": (wins / decided) if decided else 0,
                "net_r": r["r_sum"] or 0.0,
                "avg_r": ((r["r_sum"] or 0) / n) if n else 0,
                "gross_won": gross_won,
                "gross_lost": gross_lost,
                "profit_factor": pf,
                "best_r": r["best_r"],
                "worst_r": r["worst_r"],
            })
        return out

    def outcome_breakdowns(self, since: datetime,
                            source: str | None = None,
                            channel: str | None = None,
                            until: datetime | None = None) -> dict[str, Any]:
        """Closed-trade outcomes (W/L/S, WR, net R, PF) grouped by the three
        dimensions the dashboard previously showed only ALERT VOLUME for:
        level type, session, and deviation bucket. Volume tells you where
        alerts come from; these tell you where money is made or lost —
        e.g. 'Asian High (London sweep)' firing 10 alerts is trivia, that
        its low-TF entries are a loss cluster is a decision.

        Same W/L/S semantics as per_tf_performance (BE_EPS scratch band,
        WR excludes scratches, PF = gross won / |gross lost|)."""
        s = since.isoformat()
        # Optional EXCLUSIVE upper bound (Performance date-range picker).
        # Empty when the caller uses the rolling-days window.
        u_params = [until.isoformat()] if until else []
        u_raw = " AND ts < ?" if until else ""
        u_closed = " AND je.closed_at < ?" if until else ""  # noqa: F841
        ch_clause, ch_params = ("", [])
        if channel in ("strict", "loose"):
            ch_clause, ch_params = (" AND a.channel = ?", [channel])
        src_clause = _source_filter(source)
        BE_EPS = 0.05
        # Session + deviation CASE expressions mirror the volume queries in
        # extended_stats — keep them in sync so the outcome rows line up
        # with the volume rows the UI already shows.
        dims: dict[str, tuple[str, str]] = {
            "by_level": ("COALESCE(a.level_name, '?')", ""),
            "by_session": (session_case_sql("a.ts"), ""),
            "by_dev_bucket": (
                "CASE "
                "  WHEN a.deviation_pct < 0.1 THEN '0.0-0.1' "
                "  WHEN a.deviation_pct < 0.2 THEN '0.1-0.2' "
                "  WHEN a.deviation_pct < 0.3 THEN '0.2-0.3' "
                "  WHEN a.deviation_pct < 0.4 THEN '0.3-0.4' "
                "  WHEN a.deviation_pct < 0.5 THEN '0.4-0.5' "
                "  WHEN a.deviation_pct < 1.0 THEN '0.5-1.0' "
                "  ELSE '>1.0' END",
                " AND a.deviation_pct IS NOT NULL"),
        }
        out: dict[str, Any] = {}
        with self._conn() as c:
            for key, (dim_expr, extra_where) in dims.items():
                rows = c.execute(
                    f"SELECT {dim_expr} AS dim, "
                    f"  COUNT(*) AS n, "
                    f"  SUM(CASE WHEN je.r_realized >  {BE_EPS} THEN 1 ELSE 0 END) AS wins, "
                    f"  SUM(CASE WHEN je.r_realized < -{BE_EPS} THEN 1 ELSE 0 END) AS losses, "
                    f"  SUM(CASE WHEN ABS(je.r_realized) <= {BE_EPS} THEN 1 ELSE 0 END) AS scratches, "
                    f"  COALESCE(SUM(je.r_realized), 0) AS r_sum, "
                    f"  COALESCE(SUM(CASE WHEN je.r_realized >  {BE_EPS} THEN je.r_realized ELSE 0 END), 0) AS gross_won, "
                    f"  COALESCE(SUM(CASE WHEN je.r_realized < -{BE_EPS} THEN je.r_realized ELSE 0 END), 0) AS gross_lost "
                    f"FROM journal_entries je "
                    f"JOIN alerts a ON a.dedup_key = je.alert_dedup_key "
                    f"WHERE je.closed_at >= ?{u_closed} AND {RESOLVED_FILTER} "
                    f"  {EXCLUDE_SYNTHETIC_IMPORTS} {EXCLUDE_FAIL_GRADE_A}"
                    f"{ch_clause}{src_clause}{extra_where} "
                    f"GROUP BY dim ORDER BY n DESC", [s] + u_params + ch_params,
                ).fetchall()
                bucket = []
                for r in rows:
                    n = r["n"] or 0
                    wins = r["wins"] or 0
                    losses = r["losses"] or 0
                    gross_won = r["gross_won"] or 0.0
                    gross_lost = r["gross_lost"] or 0.0
                    pf = ((gross_won / abs(gross_lost)) if gross_lost < 0
                          else (999.0 if gross_won > 0 else 0.0))
                    decided = wins + losses
                    bucket.append({
                        "dim": r["dim"],
                        "n": n, "wins": wins, "losses": losses,
                        "scratches": r["scratches"] or 0,
                        "win_rate": (wins / decided) if decided else 0,
                        "net_r": round(r["r_sum"] or 0.0, 2),
                        "avg_r": round(((r["r_sum"] or 0) / n), 2) if n else 0,
                        "profit_factor": round(pf, 2),
                    })
                out[key] = bucket
        return out

    def era_stats(self, start_iso: str, end_iso: str | None = None) -> dict[str, Any]:
        """Closed-trade aggregates for alerts BORN in [start, end) — feeds
        the config-era tracker. Attribution is by alert ts (creation), not
        close ts: the settings that created a trade own its outcome even
        when it closes after the next knob change. Same W/L/S semantics as
        per_tf_performance (BE_EPS scratch band, WR excludes scratches)."""
        BE_EPS = 0.05
        end_clause = " AND a.ts < ?" if end_iso else ""
        params: list[Any] = [start_iso] + ([end_iso] if end_iso else [])
        with self._conn() as c:
            r = c.execute(
                f"SELECT COUNT(*) AS n, "
                f"  SUM(CASE WHEN je.r_realized >  {BE_EPS} THEN 1 ELSE 0 END) AS wins, "
                f"  SUM(CASE WHEN je.r_realized < -{BE_EPS} THEN 1 ELSE 0 END) AS losses, "
                f"  SUM(CASE WHEN ABS(je.r_realized) <= {BE_EPS} THEN 1 ELSE 0 END) AS scratches, "
                f"  COALESCE(SUM(je.r_realized), 0) AS r_sum, "
                f"  COALESCE(SUM(CASE WHEN je.r_realized >  {BE_EPS} THEN je.r_realized ELSE 0 END), 0) AS gross_won, "
                f"  COALESCE(SUM(CASE WHEN je.r_realized < -{BE_EPS} THEN je.r_realized ELSE 0 END), 0) AS gross_lost "
                f"FROM journal_entries je "
                f"JOIN alerts a ON a.dedup_key = je.alert_dedup_key "
                f"WHERE a.ts >= ?{end_clause} AND {RESOLVED_FILTER} "
                f"  {EXCLUDE_SYNTHETIC_IMPORTS} {EXCLUDE_FAIL_GRADE_A}",
                params,
            ).fetchone()
            alerts_n = c.execute(
                f"SELECT COUNT(*) AS n FROM alerts a "
                f"WHERE a.ts >= ?{end_clause} "
                f"  AND a.dedup_key NOT LIKE 'import:%' {EXCLUDE_FAIL_GRADE_A}",
                params,
            ).fetchone()["n"]
        n = r["n"] or 0
        wins = r["wins"] or 0
        losses = r["losses"] or 0
        gross_won = r["gross_won"] or 0.0
        gross_lost = r["gross_lost"] or 0.0
        pf = ((gross_won / abs(gross_lost)) if gross_lost < 0
              else (999.0 if gross_won > 0 else 0.0))
        decided = wins + losses
        return {
            "alerts": alerts_n,
            "closed_trades": n,
            "wins": wins, "losses": losses,
            "scratches": r["scratches"] or 0,
            "win_rate": (wins / decided) if decided else 0,
            "net_r": round(r["r_sum"] or 0.0, 2),
            "avg_r": round(((r["r_sum"] or 0) / n), 2) if n else 0,
            "profit_factor": round(pf, 2),
        }

    def runner_funnel(self, since: datetime,
                       timeframe: str | None = None,
                       source: str | None = None,
                       channel: str | None = None,
                       until: datetime | None = None) -> dict[str, Any]:
        """Trade-progression funnel: how far did each trade get before
        reversing? Counts resolved trades by which TP they reached and
        where the runner exited, so the operator can see at a glance
        how often TP1 hits revert vs how often they continue to TP2/TP3.

        Buckets (mutually exclusive, every resolved trade hits exactly
        one — modulo trades with unmapped result strings, which fall
        into 'other'):
          - direct_sl: SL hit before any TP fired
          - scratched_before_tp1: timed out / scratched, no TP fired
          - tp1_reversed: TP1 hit, runner reversed to BE / SL
          - tp1_timed_out: TP1 hit, runner timed out
          - tp1_to_tp2: TP1 + TP2 hit (runner exited at TP2)
          - tp1_to_tp3: TP1 + TP2 + TP3 hit (full run)
          - tp1_only_clean: TP1 hit (legacy full-close convention,
            pre-runner-model rows). Treated as "reached TP1 and exited."
          - profit_locked: runner reached +trigger_r, retreated, locked
            SL banked +level_r — no TP ever filled
          - other: result string not recognized
        Also returns currently-open positions binned by their tps_hit
        bitmap so the user can see live state (5 positions past TP1,
        2 past TP2, etc.).
        """
        s = since.isoformat()
        # Optional EXCLUSIVE upper bound (Performance date-range picker).
        # Empty when the caller uses the rolling-days window.
        u_params = [until.isoformat()] if until else []
        u_raw = " AND ts < ?" if until else ""
        u_closed = " AND je.closed_at < ?" if until else ""  # noqa: F841
        tf_clause, tf_params = _tf_filter(timeframe)
        src_clause = _source_filter(source)
        ch_clause_a = ""
        ch_params: list[Any] = []
        if channel in ("strict", "loose"):
            ch_clause_a = " AND a.channel = ?"
            ch_params = [channel]

        # Bucketing handles BOTH result-string conventions:
        #   - Monitor style: explicit "SL hit" / "TP1 → BE" / etc.
        #   - Reconciler style: "WIN" / "LOSS" / "BREAKEVEN" / "MANUAL_CLOSE"
        #     (these come from _compute_outcome_from_hl_fills via net_pnl
        #      sign — no explicit TP/SL touch attribution)
        # For the reconciler-style results we use the tps_hit bitmap on
        # the matching live_orders row to figure out how far the trade
        # got before reversing. Bit 0 = TP1, bit 1 = TP2, bit 2 = TP3.
        #
        # IMPORTANT for the WIN-with-only-TP1-bit case:
        # Under the engine's 50/25/25 leg model, a "TP1 clean exit"
        # (full position closes at TP1) CAN'T happen — TP1 fills only
        # 50% and the SL moves to BE. The reconciler writing WIN with
        # tps_hit=1 + be_moved=1 means TP1 hit AND the runner reverted
        # to BE-SL: net +1R contribution = result='WIN'. That's the
        # 'TP1 → BE' path methodologically, so it buckets as
        # `tp1_reversed`. The `tp1_only_clean` bucket below catches
        # ONLY:
        #   (a) legacy `result='TP1 hit'` rows from pre-runner-model
        #   (b) rare anomaly where TP1 fired but be_moved never got
        #       set (reconciler bug — investigate via Diagnose Trade)
        bucket_sql = """CASE
            -- Monitor-style: result string carries the path
            WHEN je.result IN ('SL hit', 'SL hit (pullback)') THEN 'direct_sl'
            WHEN je.result IN ('Time-out', 'Time-stop scratch') THEN 'scratched_before_tp1'
            WHEN je.result IN ('TP1 → BE', 'TP1 → SL') THEN 'tp1_reversed'
            WHEN je.result = 'TP1 → time-out' THEN 'tp1_timed_out'
            WHEN je.result IN ('TP1 → TP2', 'TP2 hit') THEN 'tp1_to_tp2'
            WHEN je.result IN ('TP1 → TP3', 'TP3 hit') THEN 'tp1_to_tp3'
            WHEN je.result IN ('TP1 hit', 'TP1 hit (scalp)') THEN 'tp1_only_clean'
            -- Reconciler-style: bucket by tps_hit bitmap + sign of P&L
            WHEN je.result IN ('LOSS', 'MANUAL_CLOSE') AND COALESCE(lo.tps_hit, 0) = 0
                THEN 'direct_sl'
            WHEN je.result IN ('LOSS', 'MANUAL_CLOSE') AND (COALESCE(lo.tps_hit, 0) & 1) != 0
                THEN 'tp1_reversed'
            WHEN je.result = 'BREAKEVEN' THEN 'scratched_before_tp1'
            WHEN je.result = 'WIN' AND COALESCE(lo.tps_hit, 0) = 0
                 AND COALESCE(lo.profit_locked, 0) = 1
                THEN 'profit_locked'
            WHEN je.result = 'WIN' AND (COALESCE(lo.tps_hit, 0) & 4) != 0
                THEN 'tp1_to_tp3'
            WHEN je.result = 'WIN' AND (COALESCE(lo.tps_hit, 0) & 2) != 0
                THEN 'tp1_to_tp2'
            -- WIN + TP1 bit ONLY + BE move recorded = engine runner
            -- model "TP1 → BE" path. Net +1R from the 50% leg, runner
            -- reversed to BE-SL for 0R contribution.
            WHEN je.result = 'WIN' AND (COALESCE(lo.tps_hit, 0) & 1) != 0
                 AND COALESCE(lo.be_moved, 0) = 1
                THEN 'tp1_reversed'
            -- Fallback: WIN + TP1 bit + NO be_moved record. Pre-runner-
            -- model legacy convention OR reconciler missed the BE move
            -- (rare anomaly worth investigating).
            WHEN je.result = 'WIN' AND (COALESCE(lo.tps_hit, 0) & 1) != 0
                THEN 'tp1_only_clean'
            -- Last resort: result is NULL/blank but r_realized tells us
            WHEN (je.result IS NULL OR je.result = '') AND je.r_realized < -0.1
                AND COALESCE(lo.tps_hit, 0) = 0 THEN 'direct_sl'
            WHEN (je.result IS NULL OR je.result = '') AND je.r_realized > 0.1
                THEN 'tp1_only_clean'
            ELSE 'other'
        END"""

        with self._conn() as c:
            rows = c.execute(
                f"SELECT {bucket_sql} AS bucket, "
                f"  COUNT(*) AS n, "
                f"  COALESCE(SUM(je.r_realized), 0) AS r_sum, "
                f"  COALESCE(SUM(je.net_pnl_usd), 0) AS pnl_sum_usd "
                f"FROM journal_entries je "
                f"JOIN alerts a ON a.dedup_key = je.alert_dedup_key "
                # LEFT JOIN to the most-recent live_orders row per
                # dedup_key — gives the bucket SQL access to tps_hit
                # so we can attribute reconciler-style 'LOSS' / 'WIN'
                # results to a specific TP-progression bucket.
                f"LEFT JOIN ("
                f"  SELECT alert_dedup_key, tps_hit, be_moved, profit_locked, "
                f"         ROW_NUMBER() OVER (PARTITION BY alert_dedup_key "
                f"                            ORDER BY id DESC) AS rn "
                f"  FROM live_orders"
                f") lo ON lo.alert_dedup_key = je.alert_dedup_key AND lo.rn = 1 "
                f"WHERE je.closed_at >= ?{u_closed} AND {RESOLVED_FILTER} "
                f"  {EXCLUDE_SYNTHETIC_IMPORTS} {EXCLUDE_FAIL_GRADE_A}{tf_clause}{src_clause}{ch_clause_a} "
                f"GROUP BY bucket",
                [s] + u_params + tf_params + ch_params,
            ).fetchall()
        buckets = {r["bucket"]: dict(r) for r in rows}

        BUCKET_ORDER = [
            "direct_sl", "scratched_before_tp1",
            "tp1_reversed", "tp1_timed_out", "tp1_only_clean",
            "profit_locked",
            "tp1_to_tp2", "tp1_to_tp3", "other",
        ]
        def _b(name: str) -> dict[str, Any]:
            r = buckets.get(name, {})
            return {
                "n": r.get("n") or 0,
                "r_sum": round(float(r.get("r_sum") or 0), 3),
                "pnl_sum_usd": round(float(r.get("pnl_sum_usd") or 0), 2),
            }
        ordered = {name: _b(name) for name in BUCKET_ORDER}

        total = sum(b["n"] for b in ordered.values())
        reached_tp1 = (ordered["tp1_reversed"]["n"]
                        + ordered["tp1_timed_out"]["n"]
                        + ordered["tp1_only_clean"]["n"]
                        + ordered["tp1_to_tp2"]["n"]
                        + ordered["tp1_to_tp3"]["n"])
        reached_tp2 = ordered["tp1_to_tp2"]["n"] + ordered["tp1_to_tp3"]["n"]
        reached_tp3 = ordered["tp1_to_tp3"]["n"]
        reversed_after_tp1 = (ordered["tp1_reversed"]["n"]
                                + ordered["tp1_timed_out"]["n"])
        # Conditional rates — "given TP1 hit, % that continued to TP2"
        cont_tp1_to_tp2 = (reached_tp2 / reached_tp1) if reached_tp1 else 0
        cont_tp2_to_tp3 = (reached_tp3 / reached_tp2) if reached_tp2 else 0
        # Reversal rate at TP1 — given TP1 hit, % that reversed
        # (BE / SL / time-out) rather than continuing
        reversal_at_tp1 = (reversed_after_tp1 / reached_tp1) if reached_tp1 else 0

        # Currently-open positions: count by which TPs have hit so far
        # (uses the tps_hit bitmap the reconciler maintains, plus
        # be_moved for the SL-at-entry indicator).
        with self._conn() as c:
            open_rows = c.execute(
                "SELECT COALESCE(tps_hit, 0) AS tps_hit, "
                "       COALESCE(be_moved, 0) AS be_moved, "
                "       COUNT(*) AS n "
                "FROM live_orders "
                "WHERE status = 'filled' AND closed_at IS NULL "
                "GROUP BY tps_hit, be_moved"
            ).fetchall()
        open_breakdown = {
            "untouched": 0,         # no TP hit yet
            "past_tp1": 0,          # TP1 hit, no TP2
            "past_tp2": 0,          # TP1+TP2 hit, no TP3
            "past_tp3_unclosed": 0, # all 3 hit but row still open (rare)
            "be_moved_count": 0,
        }
        for r in open_rows:
            bits = int(r["tps_hit"] or 0)
            n = int(r["n"] or 0)
            if bits & 4:
                open_breakdown["past_tp3_unclosed"] += n
            elif bits & 2:
                open_breakdown["past_tp2"] += n
            elif bits & 1:
                open_breakdown["past_tp1"] += n
            else:
                open_breakdown["untouched"] += n
            if r["be_moved"]:
                open_breakdown["be_moved_count"] += n

        return {
            "totals": {
                "resolved": total,
                "reached_tp1": reached_tp1,
                "reached_tp2": reached_tp2,
                "reached_tp3": reached_tp3,
                "reversed_after_tp1": reversed_after_tp1,
            },
            "rates": {
                # TP1 hit-rate of ALL trades
                "tp1_hit_rate": (reached_tp1 / total) if total else 0,
                # Conditional: given TP1 hit, % that ran to TP2+
                "continuation_rate_tp1_to_tp2": cont_tp1_to_tp2,
                # Conditional: given TP2 hit, % that ran to TP3
                "continuation_rate_tp2_to_tp3": cont_tp2_to_tp3,
                # Conditional: given TP1 hit, % that reversed
                "reversal_rate_at_tp1": reversal_at_tp1,
            },
            "buckets": ordered,
            "open_positions": open_breakdown,
        }

    def performance_metrics(self, since: datetime, timeframe: str | None = None,
                             source: str | None = None,
                             channel: str | None = None,
                             until: datetime | None = None) -> dict[str, Any]:
        """Derived metrics: profit factor, win rate, avg R, drawdown, streak."""
        s = since.isoformat()
        # Optional EXCLUSIVE upper bound (Performance date-range picker).
        # Empty when the caller uses the rolling-days window.
        u_params = [until.isoformat()] if until else []
        u_raw = " AND ts < ?" if until else ""
        u_closed = " AND je.closed_at < ?" if until else ""  # noqa: F841
        # performance_metrics joins alerts to apply the timeframe filter.
        tf_clause, tf_params = _tf_filter(timeframe)
        src_clause = _source_filter(source)
        ch_clause_a = ""
        ch_params: list[Any] = []
        if channel in ("strict", "loose"):
            ch_clause_a = " AND a.channel = ?"
            ch_params = [channel]
        with self._conn() as c:
            trades = [
                dict(r) for r in c.execute(
                    f"SELECT je.r_realized, je.closed_at, "
                    f"  {RESULT_TO_OUTCOME_SQL} AS outcome "
                    f"FROM journal_entries je "
                    f"JOIN alerts a ON a.dedup_key = je.alert_dedup_key "
                    # Same LEFT JOIN as in trade_outcomes — the CASE in
                    # RESULT_TO_OUTCOME_SQL references lo.tps_hit for
                    # reconciler-style WIN/LOSS attribution.
                    f"LEFT JOIN ("
                    f"  SELECT alert_dedup_key, tps_hit, profit_locked, "
                    f"         ROW_NUMBER() OVER (PARTITION BY alert_dedup_key "
                    f"                            ORDER BY id DESC) AS rn "
                    f"  FROM live_orders"
                    f") lo ON lo.alert_dedup_key = je.alert_dedup_key AND lo.rn = 1 "
                    f"WHERE je.closed_at >= ?{u_closed} AND {RESOLVED_FILTER} "
                    f"  {EXCLUDE_SYNTHETIC_IMPORTS} {EXCLUDE_FAIL_GRADE_A}{tf_clause}{src_clause}{ch_clause_a} "
                    f"ORDER BY je.closed_at ASC", [s] + u_params + tf_params + ch_params
                ).fetchall()
            ]
        if not trades:
            return {
                "total_trades": 0, "win_rate": 0, "avg_r": 0, "total_r": 0,
                "profit_factor": 0, "max_drawdown_r": 0, "current_streak": 0,
                "current_streak_kind": None, "best_streak_wins": 0, "worst_streak_losses": 0,
                "avg_win_r": 0, "avg_loss_r": 0, "wins": 0, "losses": 0,
            }
        gains = sum(t["r_realized"] for t in trades if t["r_realized"] > 0)
        losses_abs = abs(sum(t["r_realized"] for t in trades if t["r_realized"] < 0))
        wins = sum(1 for t in trades if t["r_realized"] > 0)
        losses = sum(1 for t in trades if t["r_realized"] < 0)
        total = len(trades)
        # Win rate excludes scratches/break-evens — a BE exit isn't a loss,
        # so we shouldn't penalize the rate for it. Matches the prop-firm
        # / TradingView strategy-tester convention: WR = W / (W + L).
        decided = wins + losses
        # Drawdown on cumulative R curve
        cum = 0.0
        peak = 0.0
        max_dd = 0.0
        for t in trades:
            cum += t["r_realized"]
            peak = max(peak, cum)
            max_dd = max(max_dd, peak - cum)
        # Streaks
        cur_streak = 0
        cur_kind: str | None = None
        best_w = worst_l = 0
        run_w = run_l = 0
        for t in trades:
            r = t["r_realized"]
            if r > 0:
                run_w += 1; run_l = 0
                best_w = max(best_w, run_w)
            elif r < 0:
                run_l += 1; run_w = 0
                worst_l = max(worst_l, run_l)
            else:
                run_w = run_l = 0
        # Current streak = the tail
        last_r = trades[-1]["r_realized"]
        if last_r > 0:
            cur_kind = "wins"
            i = len(trades) - 1
            while i >= 0 and trades[i]["r_realized"] > 0:
                cur_streak += 1; i -= 1
        elif last_r < 0:
            cur_kind = "losses"
            i = len(trades) - 1
            while i >= 0 and trades[i]["r_realized"] < 0:
                cur_streak += 1; i -= 1
        return {
            "total_trades": total,
            "win_rate": (wins / decided) if decided else 0,
            "avg_r": sum(t["r_realized"] for t in trades) / total,
            "total_r": sum(t["r_realized"] for t in trades),
            # Use a large sentinel instead of float('inf') so json.dumps stays
            # standards-compliant and the frontend can render it cleanly.
            "profit_factor": (gains / losses_abs) if losses_abs > 0 else (999.0 if gains > 0 else 0),
            "max_drawdown_r": max_dd,
            "current_streak": cur_streak,
            "current_streak_kind": cur_kind,
            "best_streak_wins": best_w,
            "worst_streak_losses": worst_l,
            # Expectancy decomposition. avg_loss_r is signed (negative).
            # The design contract is avg loss ≈ -1R (SL is 1R by
            # definition); avg_loss_r meaningfully below that means
            # slippage past SL is eating the expectancy — a different
            # problem (and fix) than a low win rate.
            "avg_win_r": (gains / wins) if wins else 0,
            "avg_loss_r": (-(losses_abs / losses)) if losses else 0,
            "wins": wins,
            "losses": losses,
        }

    # ---- AI summaries ----
    def save_summary(self, period_days: int, headline: str, body_json: str, raw_text: str) -> int:
        now = datetime.now(timezone.utc).isoformat()
        with self._conn() as c:
            cur = c.execute(
                "INSERT INTO ai_summaries (generated_at, period_days, headline, body_json, raw_text) "
                "VALUES (?, ?, ?, ?, ?)", [now, period_days, headline, body_json, raw_text],
            )
            return cur.lastrowid

    def latest_summary(self) -> dict[str, Any] | None:
        with self._conn() as c:
            r = c.execute(
                "SELECT * FROM ai_summaries ORDER BY generated_at DESC LIMIT 1"
            ).fetchone()
            return dict(r) if r else None


# ============================================================================
# Helpers
# ============================================================================
def compute_dedup_key(symbol: str, timeframe: str, channel: str,
                       level_name: str | None, level: float | None, time_str: str) -> str:
    return f"{symbol}:{timeframe}:{channel}:{level_name or ''}:{(level or 0):.4f}:{time_str}"



def _coin_of_symbol(sym: str) -> str | None:
    """'BTCUSDT' / 'SOLUSDT.P' → 'BTC' / 'SOL'. Mirrors detector._symbol_short
    without importing detector (avoids pulling pandas/httpx into the store
    module). None for blank symbols."""
    s = (sym or "").upper().replace(".P", "").replace("PERP", "")
    if s.endswith("USDT"):
        s = s[:-4]
    elif s.endswith("USD"):
        s = s[:-3]
    return s or None

def alert_to_row(alert: dict[str, Any], timeframe: str, channel: str,
                  grade: dict | None, gated: bool, source: str) -> dict[str, Any]:
    dedup = compute_dedup_key(
        alert.get("symbol", ""), timeframe, channel,
        alert.get("level_name"), alert.get("level"), alert.get("time", ""),
    )
    return {
        "dedup_key": dedup,
        "ts": datetime.now(timezone.utc).isoformat(),
        "timeframe": timeframe,
        "channel": channel,
        "symbol": alert.get("symbol"),
        "side": alert.get("side"),
        "level_name": alert.get("level_name"),
        "level": alert.get("level"),
        "entry": alert.get("entry"),
        "sl": alert.get("sl"),
        "tp1": alert.get("tp1"),
        "tp2": alert.get("tp2"),
        "tp3": alert.get("tp3"),
        "rr": alert.get("rr"),
        "sweep_extreme": alert.get("sweep_extreme"),
        "deviation_pct": alert.get("deviation_pct"),
        "grade": (grade or {}).get("grade"),
        "grade_confidence": (grade or {}).get("confidence"),
        "grade_reasoning": (grade or {}).get("reasoning"),
        "grade_strength": (grade or {}).get("key_strength"),
        "grade_weakness": (grade or {}).get("key_weakness"),
        "gated": 1 if gated else 0,
        "source": source,
        # Detector-only fields — None for hand-rolled curl payloads
        "sweep_ts": alert.get("sweep_ts"),
        "tp_partial": alert.get("tp_partial"),
        "risk_pts": alert.get("risk_pts"),
        "channel_type": channel.upper(),
        "level_type": alert.get("level_name"),
    }


def backfill_from_jsonl(store: Store, log_dir: Path) -> int:
    """Walk alert_logs/*.jsonl and insert any rows not already in SQLite.

    Idempotent via the PRIMARY KEY on dedup_key. Used on first deploy of the
    dashboard, or after losing the SQLite file.
    """
    count = 0
    for path in sorted(log_dir.glob("*.jsonl")):
        try:
            with path.open() as f:
                for line in f:
                    try:
                        entry = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    alert = entry.get("alert")
                    if not alert or alert.get("type") != "FULL_SETUP":
                        continue
                    tf = entry.get("timeframe", "1m")  # pre-multi-TF logs default to 1m
                    ch = entry.get("channel", "strict")
                    grade = entry.get("grade")
                    gated = entry.get("gated", False)
                    source = entry.get("source", "unknown")
                    row = alert_to_row(alert, tf, ch, grade, gated, source)
                    # Overwrite ts with the log entry's ts if present (more accurate)
                    if entry.get("ts"):
                        row["ts"] = entry["ts"]
                    store.upsert_alert(row)
                    count += 1
        except Exception as e:
            log.warning("Backfill failed for %s: %s", path, e)
    log.info("Backfill inserted/updated %d alert rows", count)
    return count


# ============================================================================
# AI summary generation
# ============================================================================
SUMMARY_PROMPT = """You are reviewing the performance of an automated ICT / Liquidity Conceptives perpetuals trading system on Hyperliquid. The system fires alerts on a sweep + reclaim + FVG pattern across 6 timeframes (5m, 15m, 30m, 1h, 4h, 1d), with strict and loose channel configs per TF.

PROJECT STATE: This system is in PHASE 4 — LIVE TRADING with real money on Hyperliquid mainnet. The execution engine places live orders with full bracket management (entry limit + SL + 3 TPs, 50/25/25 leg sizing) and the reconciler tracks actual HL fills. The dashboard's Performance section shows engine-traded outcomes only. The operator wants a sharp, opinionated read of what's working in their live trading and what to change.

DATA SCOPE — read this carefully so you don't conflate alerts with trades:
- performance_metrics.total_trades is the ONLY trade count of record. It reflects journal_entries closed with real R from HL fills, filtered to source=engine (i.e. trades the engine actually placed and HL actually filled). If asked "how many trades did I take?", use this number — NOT the length of any alert sample.
- alert_counts_by_tf_ch and recent_alerts_sample are ALERT counts (signals the detector fired). Many more alerts than trades — most are rejected by receiver/engine gates (allowed_side, allowed_grades, daily caps, post-loss cooldown, sub-account busy, equity floor, entry_unreachable, deviation_below_floor). DO NOT cite alert counts as trade counts.
- trade_outcomes is a per-(TF, channel, grade) bucket count of engine closes (TP1 / TP2 / TP3 / SL / BE).
- side_breakdown, session_breakdown, etc. reflect the same engine-traded population as performance_metrics.

Methodology context:
- Position size: 1-2% account risk per trade (methodology spec). User config may deviate; reference the spec.
- Daily trade cap: 2 trades/day (methodology spec, not currently auto-enforced).
- Leg sizing: TP1 = 50%, TP2 = 25%, TP3 = 25% of position. SL moves to breakeven when TP1 fills.
- Targets: TP1 = 2R, TP2 = 3R, TP3 = 4R. Full run = +2.75R; TP1+TP2 with BE runner = +1.75R; TP1 only with BE runner = +1.0R.
- Methodology gates currently active: HTF regime filter (per-TF lookback), discount/premium zone (optional), PDH/PDL daily-open window, level-TF gating (PDH/PDL restricted to 1h+, Prev 4H to 30m+).
- Dual-channel discipline: STRICT trades, LOOSE is research-only and never trades.
- Sessions: Asian (00-08 UTC), London (08-16 UTC), NY (13-21 UTC).

Be specific and quantitative. Cite numbers from the data. When sample sizes are small (<5 trades per cell), say so explicitly — don't extrapolate. Look for surprising patterns: which session is the alpha concentrated in? Are LONGs winning more than SHORTs? Is the AI grader's confidence calibrated (do high-confidence grades win more)? Does the deviation_pct of winning sweeps cluster in a specific range? Are losses clustered on a specific level type?

Return a strict JSON object (no markdown fences, no preamble) with this exact shape:
{
  "headline": "<one punchy sentence — the most important takeaway>",
  "stats_summary": "<2-3 sentence prose summary of overall LIVE TRADING performance — reference performance_metrics for trade count, WR, total R, profit factor>",
  "methodology_status": {
    "verdict": "validating | tuning | failing | insufficient_data",
    "explanation": "<one sentence tied to engine WR and R-expectancy on actual trades, not alerts>"
  },
  "insights": [
    {"category": "<short label, e.g. 'Session edge', 'Grade calibration', 'Side bias'>",
     "finding": "<2-3 sentences>",
     "evidence": "<specific numbers from the data — cite which field>",
     "confidence": "high | medium | low"}
  ],
  "recommendations": [
    {"priority": "high | medium | low",
     "action": "<concrete config change — e.g. flip allowed_side, lower risk_pct, tighten HTF lookback>",
     "rationale": "<why, tied to evidence>",
     "expected_impact": "<what should improve>"}
  ],
  "what_to_track_next": [
    "<gap in the current data, 1 sentence>",
    "..."
  ]
}

Aim for 4-7 insights, 2-5 recommendations, 1-3 tracking gaps. Prioritize sharp over comprehensive.

--- DATA (last {period_days} days, engine-traded scope) ---
{data_json}
"""


def _extract_text(msg: Any) -> str:
    """Find the first text-bearing block in a Messages API response.

    Newer models can interleave thinking blocks ahead of the text block. The
    old SDK doesn't model unknown block types; accessing `.text` blindly on
    block[0] throws AttributeError on a thinking or tool_use block. Walk the
    list and return the first block that exposes a `.text` attribute.
    """
    if not getattr(msg, "content", None):
        return ""
    for block in msg.content:
        t = getattr(block, "text", None)
        if isinstance(t, str) and t:
            return t
    # Last resort: stringify whatever we got so the caller can log it.
    return str(msg.content)


async def generate_ai_summary(client: Anthropic, store: Store,
                               period_days: int = 14,
                               model: str | None = None) -> tuple[dict[str, Any] | None, str | None]:
    """Pull aggregates from SQLite, send to Claude, parse JSON, store the result.

    Returns (body, error). On success: (body_dict, None). On any failure:
    (None, error_string) — so callers can surface a meaningful HTTP response
    instead of bubbling into a bare 500.
    """
    try:
        since = datetime.now(timezone.utc) - timedelta(days=period_days)
        # IMPORTANT: scope every aggregation to source="engine" + channel="strict"
        # so the AI sees the same trade population as the dashboard's
        # Performance section (which defaults to "🤖 Engine traded only" +
        # "🎯 Strict only" in dashboard.html). Without both filters the AI
        # was citing paper-tracker + loose-channel outcomes as trade counts
        # — producing e.g. "18 trades" when Performance showed 15 (loose
        # leakage) and "41 trades" pre-engine-fix (paper leakage). Strict is
        # the only channel the engine is permitted to trade per the dual-
        # channel discipline rule (loose = research-only).
        engine_only_source = "engine"
        strict_only_channel = "strict"
        stats = store.stats(since, source=engine_only_source,
                              channel=strict_only_channel)
        ext = store.extended_stats(since, source=engine_only_source,
                                     channel=strict_only_channel)
        perf = store.performance_metrics(since, source=engine_only_source,
                                            channel=strict_only_channel)
        method = store.methodology_validation(since, source=engine_only_source)
        recent_alerts = store.list_alerts(since=since, limit=2000)
        counts = store.alert_counts(since)
    except Exception as e:
        log.exception("AI summary: store query failed")
        return None, f"store query failed: {type(e).__name__}: {e}"

    try:
        # Filter the alert sample to engine-traded alerts only so the
        # AI doesn't accidentally count alert signals as trades.
        # list_alerts LEFT JOINs executed_setups, so 'engine_result'
        # being one of placed/pending means the engine actually
        # processed it. Untraded alerts (rejected by gates, never
        # reached engine, etc.) are filtered out — they belong in
        # alert_counts_by_tf_ch only, NOT in the trade-population
        # sample the AI cites.
        ENGINE_TRADED_RESULTS = {"placed", "pending"}
        engine_traded_alerts = [
            a for a in recent_alerts
            if a.get("engine_result") in ENGINE_TRADED_RESULTS
            and a.get("channel") == "strict"
        ]
        trimmed = [
            {
                "ts": a["ts"], "tf": a["timeframe"], "ch": a["channel"], "sym": a["symbol"],
                "side": a["side"], "level": a["level_name"], "dev_pct": a["deviation_pct"],
                "grade": a["grade"], "conf": a["grade_confidence"], "gated": bool(a["gated"]),
            }
            for a in engine_traded_alerts
        ]
        # Aggregate alert-side counts separately so the AI can still
        # comment on detector volume vs engine throughput without
        # mistaking one for the other.
        total_alerts_in_window = len(recent_alerts)
        total_engine_traded = len(engine_traded_alerts)
        payload = {
            "data_scope_note": (
                f"All aggregations below are scoped to "
                f"source='engine' AND channel='strict' — only "
                f"journal_entries that have a matching live_orders row "
                f"(= the engine actually placed the order on HL) AND "
                f"only the strict channel (the loose channel is "
                f"research-only per project doctrine and never traded). "
                f"This matches the dashboard Performance card's default "
                f"filters. Trade count of record is "
                f"performance_metrics.total_trades."),
            "alert_vs_trade_funnel": {
                "total_alerts_in_window": total_alerts_in_window,
                "engine_actually_traded": total_engine_traded,
                "note": ("Most alerts are rejected by engine gates "
                          "(allowed_side, daily caps, post-loss "
                          "cooldown, sub busy, equity floor, "
                          "entry_unreachable, deviation_below_floor). "
                          "Use this funnel to "
                          "discuss detector→engine conversion; do NOT "
                          "cite total_alerts_in_window as trades."),
            },
            "methodology_validation": method,
            "performance_metrics": perf,
            "alert_counts_by_tf_ch": counts,
            "tf_ch_grade_breakdown": stats["tf_ch_grade"],
            "level_type_breakdown": stats["level_breakdown"],
            "trade_outcomes": stats["trade_outcomes"],
            "session_breakdown": ext["session"],
            "hour_of_day_breakdown": ext["hour"],
            "symbol_breakdown": ext["symbol"],
            "side_breakdown": ext["side"],
            "deviation_buckets": ext["deviation"],
            "confidence_calibration_points": ext["confidence_points"],
            "best_trades": ext["best_trades"],
            "worst_trades": ext["worst_trades"],
            "gated_alert_count": ext["gated_count"],
            "engine_traded_alerts_sample": trimmed[:300],
        }
        # allow_nan=False forces a TypeError here rather than emitting invalid
        # JSON tokens (Infinity, NaN) that would corrupt the prompt downstream.
        data_json = json.dumps(payload, indent=2, default=str, allow_nan=False)
        # str.format would interpret the literal { } in the JSON example shape
        # as placeholders; .replace sidesteps that entirely.
        prompt = (SUMMARY_PROMPT
                  .replace("{period_days}", str(period_days))
                  .replace("{data_json}", data_json))
    except Exception as e:
        log.exception("AI summary: payload assembly failed")
        return None, f"payload assembly failed: {type(e).__name__}: {e}"

    # Default to env-configured model so the operator can switch without
    # a redeploy. Falls back to current Claude Opus 4.8.
    _model = model or os.environ.get("ANTHROPIC_MODEL", "claude-opus-4-8")

    def _call() -> Any:
        return client.messages.create(
            model=_model,
            max_tokens=4000,
            messages=[{"role": "user", "content": prompt}],
        )

    try:
        msg = await asyncio.to_thread(_call)
    except Exception as e:
        log.exception("AI summary: Anthropic API call failed")
        return None, f"anthropic api: {type(e).__name__}: {e}"

    raw_text = _extract_text(msg).strip()
    if not raw_text:
        log.warning("AI summary: empty response from model; content=%r", getattr(msg, "content", None))
        return None, "model returned no text content"

    # Tolerate ```json fences and other framing some models add.
    parse_target = raw_text
    if parse_target.startswith("```"):
        # Split out the fenced block; lenient about the language tag.
        parts = parse_target.split("```")
        if len(parts) >= 2:
            parse_target = parts[1]
            if parse_target.startswith("json"):
                parse_target = parse_target[4:]

    try:
        body = json.loads(parse_target.strip())
    except Exception as e:
        log.warning("AI summary: JSON parse failed (%s); raw=%r", e, raw_text[:500])
        body = {
            "headline": "(parse failed — see raw output)",
            "insights": [], "recommendations": [],
            "stats_summary": raw_text[:1500],
        }

    try:
        store.save_summary(period_days, body.get("headline", ""), json.dumps(body), raw_text)
    except Exception as e:
        log.exception("AI summary: save_summary failed")
        # Return the body anyway so the user sees the result even if we couldn't persist it.
        return body, f"warning: failed to cache summary: {e}"

    return body, None


# ============================================================================
# Daily auto-refresh task
# ============================================================================
async def daily_summary_loop(client: Anthropic, store: Store, period_days: int = 14) -> None:
    """Generate an AI summary once per UTC day."""
    last_run_date: str | None = None
    while True:
        try:
            today = datetime.now(timezone.utc).date().isoformat()
            if last_run_date != today:
                log.info("Daily AI summary kicking off for %s", today)
                body, err = await generate_ai_summary(client, store, period_days=period_days)
                if err:
                    log.warning("Daily AI summary returned error: %s", err)
                if body:
                    last_run_date = today  # only mark complete on a real result
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.exception("Daily summary loop iteration failed: %s", e)
        await asyncio.sleep(3600)  # check hourly; runs only once per UTC day


# ============================================================================
# FastAPI router
# ============================================================================
class TradeOpenPayload(BaseModel):
    alert_dedup_key: str
    size_usd: float | None = None
    leverage: float | None = None
    notes: str | None = None


class TradeUpdatePayload(BaseModel):
    outcome: Outcome | None = None
    r_realized: float | None = None
    notes: str | None = None


def make_router(store: Store, anthropic_client: Anthropic | None, secret: str,
                repair_journal: Callable[[], int] | None = None) -> APIRouter:
    router = APIRouter(prefix="/dashboard")

    def _check_secret(s: str) -> None:
        if s != secret:
            raise HTTPException(status_code=401, detail="bad secret")

    @router.get("", response_class=HTMLResponse)
    @router.get("/", response_class=HTMLResponse)
    async def page(secret: str = Query(...)):
        _check_secret(secret)
        html_path = Path(__file__).parent / "dashboard.html"
        # See journal.py page() — no-store ensures UI updates appear without
        # requiring a hard refresh after every deploy.
        return HTMLResponse(html_path.read_text(),
                             headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"})

    @router.get("/api/status")
    async def api_status(request: Request, secret: str = Query(...)):
        _check_secret(secret)
        runners = []
        channels: dict[str, dict[str, Any]] = {}
        # Pull live state from the parent app if available
        app = request.app
        if hasattr(app.state, "runners"):
            runners = [r.status() for r in app.state.runners]
        # Today's alert counts from SQLite
        since = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        counts = store.alert_counts(since)
        open_trades = store.list_trades(only_open=True, limit=100)
        # size_usd was on the legacy `trades` table only. Monitored alerts from
        # journal_entries don't carry an absolute USD size — risk is a % of
        # equity computed by the PNL simulator, not stored per-trade. Sum any
        # explicit size_usd values that DO exist (e.g., from old manual entries
        # if a deploy ever has both schemas), else fall back to 0.
        total_risk_usd = sum((t.get("size_usd") or 0) for t in open_trades)
        return {
            "ok": True,
            "now": datetime.now(timezone.utc).isoformat(),
            "runners": runners,
            "alert_counts_today": counts,
            "open_position_count": len(open_trades),
            "total_open_risk_usd": total_risk_usd,
        }

    @router.get("/api/alerts")
    async def api_alerts(
        request: Request,
        secret: str = Query(...),
        days: int = Query(7, ge=1, le=90),
        timeframe: str | None = Query(None),
        channel: str | None = Query(None),
        grade: str | None = Query(None),
        symbol: str | None = Query(None),
        limit: int = Query(500, ge=1, le=2000),
    ):
        _check_secret(secret)
        since = datetime.now(timezone.utc) - timedelta(days=days)
        rows = store.list_alerts(since=since, timeframe=timeframe, channel=channel,
                                  grade=grade, symbol=symbol, limit=limit)
        # Attach live price + entry-distance metrics so the UI can flag
        # alerts whose entry has run past the live mark — typically
        # loose-channel HTF setups where the methodology pattern was
        # valid days ago but the market has since moved beyond the FVG.
        # Strict alerts are dropped by the receiver before they reach
        # the alerts table when entry_dist > MAX_ENTRY_DIST_R; loose
        # alerts are kept for research, so they're the population this
        # annotation actually serves.
        cache = getattr(request.app.state, "candle_cache", None)
        prices: dict[str, float] = {}
        wanted = {c for c in (_coin_of_symbol(a.get("symbol")) for a in rows) if c}
        if cache is not None:
            for coin in wanted:
                try:
                    df = cache.get_candles(coin, "1m", drop_in_progress=False)
                    if df is not None and not df.empty:
                        prices[coin] = round(float(df["close"].iloc[-1]), 4)
                except Exception:
                    pass
        for a in rows:
            coin = _coin_of_symbol(a.get("symbol"))
            lp = prices.get(coin)
            a["live_price"] = lp
            entry = a.get("entry")
            sl = a.get("sl")
            if lp and entry and sl:
                try:
                    risk = abs(float(entry) - float(sl))
                    dist = abs(float(entry) - lp)
                    a["entry_dist_pct"] = round(dist / float(entry) * 100.0, 2)
                    a["entry_dist_r"] = (
                        round(dist / risk, 2) if risk > 0 else None)
                except (TypeError, ValueError):
                    pass
        return {"ok": True, "count": len(rows), "alerts": rows}

    @router.get("/api/recent-closed")
    async def api_recent_closed(secret: str = Query(...),
                                 limit: int = Query(20, ge=1, le=100),
                                 source: str | None = Query(None)):
        _check_secret(secret)
        rows = store.list_recent_closed(limit=limit, source=source)
        return {"ok": True, "count": len(rows), "closed": rows,
                "source_filter": source or "all"}

    def _resolve_range(days: int, start: str | None,
                        end: str | None) -> tuple[datetime, datetime | None]:
        """Date-range picker support. start/end are 'YYYY-MM-DD' (UTC).
        start overrides the rolling-days window; end is INCLUSIVE for the
        operator (internally until = end + 1 day, exclusive). Either may
        be given alone. Bad input → 400 so a typo can't silently render
        an empty dashboard that looks like a dead system."""
        try:
            since = (datetime.strptime(start, "%Y-%m-%d").replace(tzinfo=timezone.utc)
                     if start else datetime.now(timezone.utc) - timedelta(days=days))
            until = (datetime.strptime(end, "%Y-%m-%d").replace(tzinfo=timezone.utc)
                     + timedelta(days=1)) if end else None
        except ValueError:
            raise HTTPException(400, "start/end must be YYYY-MM-DD")
        if until is not None and until <= since:
            raise HTTPException(400, "end date is before start date")
        return since, until

    @router.get("/api/stats")
    async def api_stats(secret: str = Query(...), days: int = Query(14, ge=1, le=90),
                         timeframe: str | None = Query(None),
                         source: str | None = Query(None),
                         channel: str | None = Query(None),
                         start: str | None = Query(None),
                         end: str | None = Query(None)):
        _check_secret(secret)
        since, until = _resolve_range(days, start, end)
        return {"ok": True, "since": since.isoformat(),
                "until": until.isoformat() if until else None,
                "channel_filter": channel or "all",
                **store.stats(since, timeframe=timeframe, source=source,
                                channel=channel, until=until)}

    @router.get("/api/extended-stats")
    async def api_extended_stats(secret: str = Query(...), days: int = Query(14, ge=1, le=90),
                                  timeframe: str | None = Query(None),
                                  source: str | None = Query(None),
                                  channel: str | None = Query(None),
                                  start: str | None = Query(None),
                                  end: str | None = Query(None)):
        _check_secret(secret)
        since, until = _resolve_range(days, start, end)
        ext = store.extended_stats(since, timeframe=timeframe, source=source,
                                     channel=channel, until=until)
        perf = store.performance_metrics(since, timeframe=timeframe,
                                           source=source, channel=channel,
                                           until=until)
        # methodology_validation is hard-coded to A+ strict by design
        # (that's the methodology's high-conviction definition); channel
        # filter ignored here.
        method = store.methodology_validation(since, timeframe=timeframe,
                                                source=source, until=until)
        funnel = store.runner_funnel(since, timeframe=timeframe,
                                       source=source, channel=channel,
                                       until=until)
        outcomes = store.outcome_breakdowns(since, source=source,
                                              channel=channel, until=until)
        return {
            "ok": True,
            "since": since.isoformat(),
            "until": until.isoformat() if until else None,
            "channel_filter": channel or "all",
            "extended": ext,
            "performance": perf,
            "methodology": method,
            "runner_funnel": funnel,
            "outcomes": outcomes,
        }

    @router.get("/api/per-tf")
    async def api_per_tf(secret: str = Query(...),
                          days: int = Query(14, ge=1, le=180),
                          channel: str | None = Query(None),
                          source: str | None = Query(None),
                          start: str | None = Query(None),
                          end: str | None = Query(None)):
        """Per-(timeframe, channel) performance breakdown for the side-by-side
        comparison table. channel filter is optional (None = both channels)."""
        _check_secret(secret)
        since, until = _resolve_range(days, start, end)
        return {"ok": True, "since": since.isoformat(),
                "until": until.isoformat() if until else None,
                "rows": store.per_tf_performance(since, channel=channel,
                                                   source=source, until=until)}

    @router.get("/api/positions")
    async def api_positions(request: Request, secret: str = Query(...),
                             only_open: bool = Query(False)):
        _check_secret(secret)
        trades = store.list_trades(only_open=only_open)
        # Attach a near-live price + unrealized R for each open trade so the
        # dashboard can show live PNL. Price = latest 1m close from the WS cache.
        cache = getattr(request.app.state, "candle_cache", None)
        prices: dict[str, float] = {}
        wanted = {c for c in (_coin_of_symbol(t.get("symbol")) for t in trades) if c}
        if cache is not None:
            for coin in wanted:
                try:
                    df = cache.get_candles(coin, "1m", drop_in_progress=False)
                    if df is not None and not df.empty:
                        prices[coin] = round(float(df["close"].iloc[-1]), 4)
                except Exception:
                    pass
        for t in trades:
            coin = _coin_of_symbol(t.get("symbol"))
            lp = prices.get(coin)
            t["live_price"] = lp
            entry, sl, side = t.get("entry"), t.get("sl"), (t.get("side") or "").upper()
            # Don't compute unrealized_r for resting-limit rows — the position
            # isn't actually open until the engine's limit fills on HL. Showing
            # mark-vs-entry R as 'unrealized PnL' on those is fictional.
            # lo_status from the live_orders join: 'open'/'submitted' = limit
            # still resting; 'filled' = entry actually executed; NULL = no
            # engine order (paper-tracker mode, treat normally).
            lo_status = t.get("lo_status")
            position_is_open = lo_status is None or lo_status == "filled"
            if position_is_open and lp and entry and sl and side in ("LONG", "SHORT"):
                risk = abs(entry - sl)
                if risk > 0:
                    gain = (lp - entry) if side == "LONG" else (entry - lp)
                    t["unrealized_r"] = round(gain / risk, 3)

            # Per-leg "locked in" math. Engine splits 50/25/25 across
            # TP1/TP2/TP3 (execution/engine.py:1032), so the cumulative R
            # and $ secured from TP fills is deterministic from the
            # tps_hit bitmap. Reported per-leg + cumulative so the UI
            # can show "you've already locked in +1.00R / $42" on a
            # half-resolved position. Uses the actual avg_fill_price
            # when available (lo_fill_price) because that's the real
            # entry the broker honored; falls back to alert.entry.
            tps_hit = int(t.get("lo_tps_hit") or 0)
            fill_price = t.get("lo_fill_price") or entry
            filled_qty = t.get("lo_filled_qty") or 0
            # Three-step fallback chain for qty (only matters for the
            # $ math; R math just needs fill_price + sl):
            #   1. lo_filled_qty — reconciler-observed actual fill
            #   2. lo_qty — original requested qty (NOT NULL when an
            #      order was placed; effectively == filled_qty for a
            #      fully-executed limit, which is the normal case)
            #   3. journal_entries.size_usd / fill_price — only set on
            #      CLOSE, so missing for mid-flight open positions
            # Without these fallbacks, an open position whose reconciler
            # updated tps_hit but lagged on filled_qty would show R but
            # blank $, which is exactly the bug being fixed.
            if not filled_qty:
                lo_qty = t.get("lo_qty")
                if lo_qty:
                    try:
                        filled_qty = float(lo_qty)
                    except (TypeError, ValueError):
                        pass
            if not filled_qty:
                size_usd = t.get("size_usd")
                if size_usd and fill_price:
                    try:
                        filled_qty = float(size_usd) / float(fill_price)
                    except (TypeError, ValueError, ZeroDivisionError):
                        filled_qty = 0
            tp_legs = [
                (1, 0.50, t.get("tp1")),
                (2, 0.25, t.get("tp2")),
                (3, 0.25, t.get("tp3")),
            ]
            breakdown = []
            cum_r = 0.0
            cum_usd = 0.0
            if fill_price and sl and side in ("LONG", "SHORT"):
                risk = abs(float(fill_price) - float(sl))
                for idx, frac, tp_px in tp_legs:
                    if tp_px is None:
                        continue
                    bit = 1 << (idx - 1)
                    hit = bool(tps_hit & bit)
                    leg_r = leg_usd = leg_r_at_price = None
                    if risk > 0:
                        gain_per_unit = (
                            (float(tp_px) - float(fill_price))
                            if side == "LONG"
                            else (float(fill_price) - float(tp_px))
                        )
                        # R-distance from entry to this TP (for a 2R/3R/4R
                        # methodology setup this is ≈ 2/3/4). Surfaced so
                        # the UI can show "TP2 = 3R × 25% = +0.75R" instead
                        # of the bare contribution.
                        leg_r_at_price = gain_per_unit / risk
                        # leg_R is the contribution to TOTAL position R
                        # (already scaled by the leg's fraction of qty);
                        # this matches how journal_entries.r_realized
                        # sums on resolved trades.
                        leg_r = leg_r_at_price * frac
                        if filled_qty:
                            leg_usd = gain_per_unit * float(filled_qty) * frac
                    if hit and leg_r is not None:
                        cum_r += leg_r
                        if leg_usd is not None:
                            cum_usd += leg_usd
                    breakdown.append({
                        "tp": idx,
                        "hit": hit,
                        "fraction": frac,
                        "leg_r_at_price": (
                            round(leg_r_at_price, 2)
                            if leg_r_at_price is not None else None),
                        "leg_r": round(leg_r, 3) if leg_r is not None else None,
                        "leg_usd": round(leg_usd, 2) if leg_usd is not None else None,
                    })
            t["secured_r"] = round(cum_r, 3) if breakdown else None
            t["secured_usd"] = round(cum_usd, 2) if breakdown else None
            t["secured_breakdown"] = breakdown

            # Total R = secured-from-TPs + mark-to-market on the RUNNER
            # (the un-filled portion of the position). The existing
            # unrealized_r is on full-position size, which overstates
            # the runner's contribution once partial fills have closed
            # part of the size. Compute the corrected runner P&L by
            # scaling the full-size unrealized by the remaining fraction.
            #   pre-TP1:        remaining = 100% → total = unreal × 1.0
            #   after TP1:      remaining = 50%  → total = +1.0R + unreal × 0.5
            #   after TP1+TP2:  remaining = 25%  → total = +1.75R + unreal × 0.25
            #   after all 3:    remaining = 0%   → total = secured (position done)
            if position_is_open and breakdown:
                hit_frac_sum = sum(
                    leg["fraction"] for leg in breakdown if leg["hit"])
                remaining_frac = max(0.0, 1.0 - hit_frac_sum)
                t["remaining_fraction"] = round(remaining_frac, 3)
                ur = t.get("unrealized_r")
                if ur is not None:
                    t["unrealized_remaining_r"] = round(ur * remaining_frac, 3)
                    t["total_r"] = round((t.get("secured_r") or 0.0)
                                          + ur * remaining_frac, 3)
                else:
                    t["unrealized_remaining_r"] = None
                    t["total_r"] = (
                        round(t["secured_r"], 3)
                        if t.get("secured_r") is not None else None)
                # $ version of the same math. Uses filled_qty (or the
                # size_usd-derived fallback) so the dollar number is
                # consistent with the per-leg $ in secured_breakdown.
                if (filled_qty and lp and fill_price
                        and side in ("LONG", "SHORT")):
                    runner_qty = float(filled_qty) * remaining_frac
                    gain_per_unit_live = (
                        (lp - float(fill_price)) if side == "LONG"
                        else (float(fill_price) - lp)
                    )
                    ur_usd = gain_per_unit_live * runner_qty
                    t["unrealized_remaining_usd"] = round(ur_usd, 2)
                    t["total_usd"] = round(
                        (t.get("secured_usd") or 0.0) + ur_usd, 2)
        return {"ok": True, "trades": trades, "prices": prices}

    @router.post("/api/trades")
    async def api_open_trade(payload: TradeOpenPayload, secret: str = Query(...)):
        _check_secret(secret)
        trade_id = store.open_trade(payload.alert_dedup_key, payload.size_usd,
                                     payload.leverage, payload.notes)
        return {"ok": True, "id": trade_id}

    @router.patch("/api/trades/{trade_id}")
    async def api_update_trade(trade_id: int, payload: TradeUpdatePayload,
                                secret: str = Query(...)):
        _check_secret(secret)
        store.update_trade(trade_id, payload.outcome, payload.r_realized, payload.notes)
        return {"ok": True}

    @router.get("/api/ai-summary")
    async def api_ai_summary(secret: str = Query(...)):
        _check_secret(secret)
        latest = store.latest_summary()
        if not latest:
            return {"ok": True, "summary": None}
        try:
            body = json.loads(latest["body_json"] or "{}")
        except Exception:
            body = {}
        return {
            "ok": True,
            "summary": {
                "generated_at": latest["generated_at"],
                "period_days": latest["period_days"],
                "headline": latest["headline"],
                **body,
            },
        }

    @router.post("/api/ai-summary/refresh")
    async def api_ai_summary_refresh(secret: str = Query(...), days: int = Query(14, ge=1, le=60)):
        _check_secret(secret)
        if not anthropic_client:
            raise HTTPException(status_code=400, detail="ANTHROPIC_API_KEY not configured")
        try:
            body, err = await generate_ai_summary(anthropic_client, store, period_days=days)
        except Exception as e:
            log.exception("Uncaught error in AI summary endpoint")
            raise HTTPException(status_code=500, detail=f"internal error: {type(e).__name__}: {e}")
        if body is None:
            raise HTTPException(status_code=502, detail=err or "summary generation failed")
        latest = store.latest_summary()
        return {
            "ok": True,
            "warning": err,  # populated when summary succeeded but caching failed
            "summary": {
                "generated_at": latest["generated_at"] if latest else None,
                "period_days": days,
                **body,
            },
        }

    @router.post("/api/backfill")
    async def api_backfill(secret: str = Query(...)):
        _check_secret(secret)
        log_dir = Path(os.environ.get("LOG_DIR", "./alert_logs"))
        n = backfill_from_jsonl(store, log_dir)
        # Backfill writes to `alerts` only; pair every new row with a
        # journal_entries row so the journal view stays in sync.
        repaired = repair_journal() if repair_journal else 0
        return {"ok": True, "inserted_or_updated": n, "journal_entries_created": repaired}

    @router.get("/api/export-alerts.csv", response_class=PlainTextResponse)
    async def api_export_alerts(secret: str = Query(...), source: str | None = Query(None)):
        """Every alert ever fired, exported as CSV from the durable JSONL logs
        (these survive the dashboard DB, so legacy /tv duplicates are still
        recoverable here). Pass ?source=tv for just the TradingView duplicates.
        Realized outcome is joined from journal_entries when still present."""
        _check_secret(secret)
        log_dir = Path(os.environ.get("LOG_DIR", "./alert_logs"))
        outcomes: dict[str, dict[str, Any]] = {}
        try:
            with store._conn() as c:
                for r in c.execute("SELECT alert_dedup_key, result, r_realized "
                                    "FROM journal_entries").fetchall():
                    outcomes[r["alert_dedup_key"]] = dict(r)
        except sqlite3.Error:
            pass
        cols = ["ts", "source", "timeframe", "channel", "symbol", "side",
                "level_name", "level", "deviation_pct", "entry", "sl",
                "tp1", "tp2", "tp3", "rr", "grade", "grade_confidence",
                "gated", "result", "r_realized"]
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(cols)
        for path in sorted(log_dir.glob("*.jsonl")):
            try:
                with path.open() as f:
                    for line in f:
                        try:
                            e = json.loads(line)
                        except json.JSONDecodeError:
                            continue
                        a = e.get("alert")
                        if not a or a.get("type") != "FULL_SETUP":
                            continue
                        src = e.get("source", "")
                        if source and src != source:
                            continue
                        tf, ch = e.get("timeframe", ""), e.get("channel", "")
                        g = e.get("grade") or {}
                        dk = compute_dedup_key(a.get("symbol", ""), tf, ch,
                                               a.get("level_name"), a.get("level"),
                                               a.get("time", ""))
                        o = outcomes.get(dk, {})
                        rr = o.get("r_realized")
                        w.writerow([
                            e.get("ts", ""), src, tf, ch,
                            a.get("symbol", ""), a.get("side", ""),
                            a.get("level_name", ""), a.get("level", ""),
                            a.get("deviation_pct", ""), a.get("entry", ""),
                            a.get("sl", ""), a.get("tp1", ""), a.get("tp2", ""),
                            a.get("tp3", ""), a.get("rr", ""),
                            g.get("grade", ""), g.get("confidence", ""),
                            1 if e.get("gated") else 0,
                            o.get("result", "") or "",
                            "" if rr is None else rr,
                        ])
            except OSError as ex:
                log.warning("export-alerts: %s failed: %s", path, ex)
        fname = f"alerts_{source or 'all'}.csv"
        return PlainTextResponse(
            buf.getvalue(),
            headers={"Content-Disposition": f'attachment; filename="{fname}"'},
            media_type="text/csv",
        )

    return router
