"""Phase B3b: reconciler tests.

Strategy: drive Reconciler.reconcile_once() against a FakeReconHL that lets
each test control exactly what the exchange "knows" about our orders. The
reconciler is stateless — every iteration is a fresh read against exchange
truth — so single-shot tests cover the lifecycle transitions exhaustively.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from dashboard import Store
from execution.reconciler import Reconciler, GHOST_TOLERANCE_SECONDS


class FakeReconHL:
    """Exchange stand-in scoped to the reconciler's read surface."""
    def __init__(self):
        self.open_orders: list[dict] = []
        self.positions: list[dict] = []
        self.order_status: dict[str, dict] = {}  # oid -> response
        # user_fills (HL truth source) — set by tests to mimic the
        # fill stream. List of {oid, parentOid, sz, px, fee, closedPnl}.
        self.user_fills: list[dict] = []

    async def list_open_orders(self):
        return self.open_orders

    async def list_open_positions(self):
        return self.positions

    async def query_order_status(self, oid: str):
        return self.order_status.get(str(oid))

    async def get_fills_for_oids(self, oids, since_ms):
        wanted = {str(o) for o in oids if o}
        return [
            f for f in self.user_fills
            if str(f.get("oid") or "") in wanted
            or str(f.get("parentOid") or "") in wanted
        ]

    async def get_fills_for_coin(self, coin, since_ms):
        return [f for f in self.user_fills
                if str(f.get("coin", "")) == coin]


@pytest.fixture
def store(tmp_path):
    return Store(tmp_path / "recon.db")


def _seed_order(store: Store, *, entry_oid: str, status: str = "open",
                placed_ago_seconds: int = 60,
                sl_oid: str = "sl-1", tp1_oid: str = "tp1-1",
                tp2_oid: str = "tp2-1", tp3_oid: str = "tp3-1") -> int:
    placed = (datetime.now(timezone.utc)
              - timedelta(seconds=placed_ago_seconds)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    return store.add_live_order({
        "alert_dedup_key": f"k-{entry_oid}",
        "placed_at": placed,
        "network": "testnet",
        "symbol": "BTC",
        "side": "BUY", "order_type": "LIMIT",
        "qty": 0.01, "price": 50_000.0,
        "sl": 49_500, "tp1": 51_000, "tp2": 51_500, "tp3": 52_000,
        "exchange_order_id": entry_oid,
        "sl_oid": sl_oid, "tp1_oid": tp1_oid,
        "tp2_oid": tp2_oid, "tp3_oid": tp3_oid,
        "status": status,
    })


# ---------------------------- lifecycle transitions ---------------------

@pytest.mark.asyncio
async def test_entry_still_open_no_change(store):
    hl = FakeReconHL()
    hl.open_orders = [{"oid": "entry-1"}, {"oid": "sl-1"},
                       {"oid": "tp1-1"}, {"oid": "tp2-1"}, {"oid": "tp3-1"}]
    _seed_order(store, entry_oid="entry-1")
    r = Reconciler(store, hl)
    counters = await r.reconcile_once()
    assert counters["updated"] == 0
    assert store.list_live_orders()[0]["status"] == "open"


@pytest.mark.asyncio
async def test_entry_filled_with_brackets_still_open(store):
    """Entry filled, brackets still resting -> status: open -> filled."""
    hl = FakeReconHL()
    hl.open_orders = [{"oid": "sl-1"}, {"oid": "tp1-1"},
                       {"oid": "tp2-1"}, {"oid": "tp3-1"}]
    # Position is alive on HL (entry filled, not yet closed externally).
    # Without this, the external-close detection would mark the row closed.
    hl.positions = [{"coin": "BTC", "szi": "0.01"}]
    hl.order_status["entry-1"] = {
        "status": "order",
        "order": {"order": {"status": "filled"},
                  "totalSz": "0.01", "avgPx": "50000.5"},
    }
    _seed_order(store, entry_oid="entry-1")
    r = Reconciler(store, hl)
    await r.reconcile_once()
    row = store.list_live_orders()[0]
    assert row["status"] == "filled"
    assert row["avg_fill_price"] == pytest.approx(50000.5)
    assert row["filled_qty"] == pytest.approx(0.01)
    assert row["closed_at"] is not None


@pytest.mark.asyncio
async def test_freshly_filled_entry_with_no_brackets_stays_filled(store):
    """Regression: the recurring 'trade came in then immediately
    closed/UNKNOWN' bug.

    The engine persists the entry row FIRST (sl_oid/tp_oids all NULL),
    then places + records the bracket oids a moment later. If a
    reconciler tick lands in that window right as the entry fills,
    _all_protection_done used to vacuously return True (no oids to
    find still resting) -> classified 'closed' -> written as UNKNOWN
    the instant the position opened.

    Now: a filled entry with NO recorded bracket oids must stay
    'filled' (protection pending), not get closed."""
    hl = FakeReconHL()
    hl.open_orders = []  # entry filled, no brackets recorded/placed yet
    hl.positions = [{"coin": "BTC", "szi": "0.01"}]  # position IS live
    hl.order_status["entry-1"] = {
        "status": "order",
        "order": {"order": {"status": "filled"},
                  "totalSz": "0.01", "avgPx": "50000.5"},
    }
    # Seed with NO bracket oids — mimics the persist-entry-before-bracket
    # window. Old enough to clear the external-close grace period so we're
    # isolating the _all_protection_done behavior, not the grace guard.
    _seed_order(store, entry_oid="entry-1", placed_ago_seconds=120,
                sl_oid=None, tp1_oid=None, tp2_oid=None, tp3_oid=None)
    r = Reconciler(store, hl)
    await r.reconcile_once()
    row = store.list_live_orders()[0]
    assert row["status"] == "filled", (
        f"expected 'filled' (brackets pending), got {row['status']!r} — "
        "this is the immediate-close/UNKNOWN bug")
    # No trades row should have been written (nothing closed)
    with store._conn() as c:
        t = c.execute("SELECT COUNT(*) AS n FROM trades "
                      "WHERE alert_dedup_key='k-entry-1'").fetchone()
    assert t["n"] == 0, "no trade should be recorded for a still-open position"


@pytest.mark.asyncio
async def test_freshly_filled_entry_with_brackets_recorded_not_closed_within_grace(store):
    """Regression for the user-reported 'trade closed in 1 second
    with tiny loss' bug.

    The engine places the entry, then places the bracket triggers
    and writes their oids. HL's open_orders snapshot is
    eventually-consistent — there's a brief window where the
    bracket oids ARE recorded in our DB but NOT YET in HL's
    open_orders feed. _all_protection_done would then return True
    vacuously (none of our oids 'still resting' according to the
    lagged snapshot) and classify the row 'closed'. The close
    path's residual-dust cleanup then market-closed the actual
    live position, leaking fees + slippage as a fake loss.

    Within the freshness grace window we require POSITIVE
    evidence of resolution before declaring closed. With brackets
    recorded but the position still alive, stay 'filled'."""
    hl = FakeReconHL()
    hl.open_orders = []  # bracket placement hasn't propagated yet
    hl.positions = [{"coin": "BTC", "szi": "-0.012"}]  # SHORT alive
    hl.order_status["entry-fresh"] = {
        "status": "order",
        "order": {"order": {"status": "filled"},
                  "totalSz": "0.012", "avgPx": "73561"},
    }
    _seed_order(store, entry_oid="entry-fresh", placed_ago_seconds=1)
    r = Reconciler(store, hl)
    await r.reconcile_once()
    row = store.list_live_orders()[0]
    assert row["status"] == "filled", (
        f"fresh entry within grace window with bracket oids recorded "
        f"but HL open_orders feed not yet propagated must stay 'filled'; "
        f"got {row['status']!r}. This is the 'reconciler murdered my "
        "fresh trade' bug.")
    with store._conn() as c:
        t = c.execute("SELECT COUNT(*) AS n FROM trades "
                      "WHERE alert_dedup_key='k-entry-fresh'").fetchone()
    assert t["n"] == 0, (
        "no trades row should be written for a still-open fresh position")


@pytest.mark.asyncio
async def test_position_alive_master_guard_overrides_classify_closed(store):
    """The user-reported pattern: dashboard marks a trade closed but
    HL still shows the position open. Reproduces when HL's open_orders
    feed lag exceeds the 30s grace window — _classify's
    _all_protection_done path returns 'closed' (none of the recorded
    bracket oids appear in the lagged open_orders snapshot), but the
    position read confirms the position is alive on HL. Without the
    master guard the trade gets falsely closed; with the guard the
    row stays 'filled' and the reconciler retries next tick."""
    hl = FakeReconHL()
    hl.open_orders = []  # open_orders feed is lagged — brackets not in snapshot
    hl.positions = [{"coin": "BTC", "szi": "0.01"}]  # position IS alive
    hl.order_status["entry-old"] = {
        "status": "order",
        "order": {"order": {"status": "filled"},
                  "totalSz": "0.01", "avgPx": "50000"},
    }
    # Past the 30s grace window — old fix wouldn't catch this. New
    # master guard must.
    _seed_order(store, entry_oid="entry-old", placed_ago_seconds=120)
    r = Reconciler(store, hl)
    await r.reconcile_once()
    row = store.list_live_orders()[0]
    assert row["status"] == "filled", (
        f"position alive on HL must override 'closed' from any classifier "
        f"path; got {row['status']!r}. This is the user-reported "
        "'dashboard marks trade closed but it's still open on HL' bug.")
    # No trade row written — nothing actually closed
    with store._conn() as c:
        t = c.execute("SELECT COUNT(*) AS n FROM trades "
                      "WHERE alert_dedup_key='k-entry-old'").fetchone()
    assert t["n"] == 0, "no trades row should exist for a position still alive on HL"


@pytest.mark.asyncio
async def test_position_gone_legitimate_close_still_fires(store):
    """Sanity: the master guard must NOT block legitimate closes.
    When HL's open_orders is empty AND the position is genuinely
    gone, _classify's 'closed' verdict must commit normally so the
    row transitions, the trades row is written, and the journal
    mirror reflects exchange truth."""
    hl = FakeReconHL()
    hl.open_orders = []
    hl.positions = []  # position genuinely gone (e.g., TP3 fired)
    hl.order_status["entry-done"] = {
        "status": "order",
        "order": {"order": {"status": "filled"},
                  "totalSz": "0.01", "avgPx": "50000"},
    }
    _seed_order(store, entry_oid="entry-done", placed_ago_seconds=300)
    r = Reconciler(store, hl)
    await r.reconcile_once()
    row = store.list_live_orders()[0]
    assert row["status"] == "closed", (
        f"position gone on HL + brackets resolved must commit close; "
        f"got {row['status']!r}")


def test_residual_dust_cleanup_refuses_fresh_row():
    """Defense-in-depth: even if some upstream code mis-classifies a
    fresh row as 'closed', residual-dust cleanup must NOT
    market-close it. A real residual happens AFTER the bracket fires
    — always > grace_seconds after placement. Anything within the
    grace window is a live position being false-positive-closed."""
    import asyncio
    from execution.reconciler import EXTERNAL_CLOSE_GRACE_SECONDS

    class _FakeClient:
        def __init__(self):
            self.closes = []
        async def close_position_market(self, coin, close_is_buy, qty):
            self.closes.append((coin, close_is_buy, qty))
            raise AssertionError("residual cleanup must not fire on fresh row")

    rec = Reconciler(None, None)
    row = {
        "id": 1, "symbol": "BTC", "avg_fill_price": 73561.0,
        "placed_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "sub_account_id": 5,
    }
    fake = _FakeClient()
    asyncio.run(rec._cleanup_residual_dust(row, szi=-0.012, client=fake))
    assert fake.closes == [], "fresh row should be blocked from market close"


def test_residual_dust_cleanup_refuses_large_position():
    """Backstop: positions notionally larger than the dust cap must
    not be auto-closed even if they pass the freshness check."""
    import asyncio

    class _FakeClient:
        def __init__(self):
            self.closes = []
        async def close_position_market(self, coin, close_is_buy, qty):
            self.closes.append((coin, close_is_buy, qty))
            raise AssertionError("residual cleanup must not fire on large position")

    rec = Reconciler(None, None)
    # Old enough to pass the freshness gate; notional = 0.012 * 73561 = $882
    # ($882 > $5 dust cap)
    row = {
        "id": 2, "symbol": "BTC", "avg_fill_price": 73561.0,
        "placed_at": (datetime.now(timezone.utc)
                      - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "sub_account_id": 5,
    }
    fake = _FakeClient()
    asyncio.run(rec._cleanup_residual_dust(row, szi=-0.012, client=fake))
    assert fake.closes == [], "$882 position should be blocked from market close"


@pytest.mark.asyncio
async def test_freshly_filled_entry_not_closed_within_grace(store):
    """A just-filled entry whose position HL hasn't reflected yet (empty
    position read) must NOT be marked externally closed within the grace
    window — HL's position endpoint lags the fill by a tick or two."""
    hl = FakeReconHL()
    hl.open_orders = [{"oid": "sl-1"}, {"oid": "tp1-1"},
                      {"oid": "tp2-1"}, {"oid": "tp3-1"}]
    hl.positions = []  # HL hasn't reflected the fresh fill yet
    hl.order_status["entry-1"] = {
        "status": "order",
        "order": {"order": {"status": "filled"},
                  "totalSz": "0.01", "avgPx": "50000.5"},
    }
    # Placed 5s ago — inside the 30s grace window.
    _seed_order(store, entry_oid="entry-1", placed_ago_seconds=5)
    r = Reconciler(store, hl)
    await r.reconcile_once()
    row = store.list_live_orders()[0]
    assert row["status"] == "filled", (
        f"expected 'filled' within grace window, got {row['status']!r} — "
        "fresh fill closed before HL reflected the position")
    assert "externally" not in (row.get("error_msg") or "").lower()


@pytest.mark.asyncio
async def test_entry_filled_protection_fired_marked_closed(store):
    """Entry filled AND none of the protection oids are resting -> bracket
    fully resolved -> position closed."""
    hl = FakeReconHL()
    hl.open_orders = []  # nothing left on the book
    hl.order_status["entry-1"] = {
        "status": "order",
        "order": {"order": {"status": "filled"},
                  "totalSz": "0.01", "avgPx": "50000.5"},
    }
    _seed_order(store, entry_oid="entry-1")
    r = Reconciler(store, hl)
    await r.reconcile_once()
    row = store.list_live_orders()[0]
    assert row["status"] == "closed"


@pytest.mark.asyncio
async def test_entry_cancelled(store):
    hl = FakeReconHL()
    hl.open_orders = []
    hl.order_status["entry-1"] = {
        "status": "order",
        "order": {"order": {"status": "canceled"}},
    }
    _seed_order(store, entry_oid="entry-1")
    r = Reconciler(store, hl)
    await r.reconcile_once()
    assert store.list_live_orders()[0]["status"] == "cancelled"


# ---------------------------- ghost handling ----------------------------

@pytest.mark.asyncio
async def test_unknown_oid_under_tolerance_no_change(store):
    """Brief stale read of HL shouldn't flap our DB. If the oid disappeared
    less than GHOST_TOLERANCE_SECONDS ago, leave it alone."""
    hl = FakeReconHL()
    hl.open_orders = []
    hl.order_status["entry-1"] = {"status": "unknownOid"}
    _seed_order(store, entry_oid="entry-1", placed_ago_seconds=10)
    r = Reconciler(store, hl)
    await r.reconcile_once()
    assert store.list_live_orders()[0]["status"] == "open"


@pytest.mark.asyncio
async def test_unknown_oid_past_tolerance_marked_error(store):
    """Sustained 'unknownOid' past tolerance -> ghost -> mark error."""
    hl = FakeReconHL()
    hl.open_orders = []
    hl.order_status["entry-1"] = {"status": "unknownOid"}
    _seed_order(store, entry_oid="entry-1",
                placed_ago_seconds=GHOST_TOLERANCE_SECONDS + 60)
    r = Reconciler(store, hl)
    await r.reconcile_once()
    row = store.list_live_orders()[0]
    assert row["status"] == "error"
    assert "does not recognize" in (row["error_msg"] or "")


# ---------------------------- orphan detection --------------------------

@pytest.mark.asyncio
async def test_orphan_position_logged_not_cancelled(store):
    """A position on HL we don't know about -> log loudly, NEVER touch.
    Could be a user trade or a manual hedge."""
    hl = FakeReconHL()
    hl.open_orders = []
    hl.positions = [{"coin": "SOL", "szi": "10"}]
    _seed_order(store, entry_oid="entry-1")  # we know about BTC, not SOL
    # Pretend our BTC entry is fine
    hl.open_orders = [{"oid": "entry-1"}, {"oid": "sl-1"}, {"oid": "tp1-1"},
                      {"oid": "tp2-1"}, {"oid": "tp3-1"}]
    r = Reconciler(store, hl)
    counters = await r.reconcile_once()
    assert counters["orphans"] == 1
    # Audit log records it
    audit = store.list_admin_audit(limit=5)
    assert any(a["action"] == "reconcile_orphan" for a in audit)


# ---------------------------- idempotency -------------------------------

@pytest.mark.asyncio
async def test_reconcile_is_idempotent(store):
    """Two consecutive reconciles with the same exchange state should not
    produce different results."""
    hl = FakeReconHL()
    hl.open_orders = [{"oid": "entry-1"}, {"oid": "sl-1"},
                      {"oid": "tp1-1"}, {"oid": "tp2-1"}, {"oid": "tp3-1"}]
    _seed_order(store, entry_oid="entry-1")
    r = Reconciler(store, hl)
    c1 = await r.reconcile_once()
    c2 = await r.reconcile_once()
    assert c1["updated"] == c2["updated"] == 0


@pytest.mark.asyncio
async def test_failed_list_open_orders_swallowed(store):
    """A bad exchange call must not crash the reconcile loop."""
    class Boom:
        async def list_open_orders(self):
            raise RuntimeError("HL down")
        async def list_open_positions(self):
            return []
        async def query_order_status(self, oid):
            return None
    _seed_order(store, entry_oid="entry-1")
    r = Reconciler(store, Boom())
    counters = await r.reconcile_once()
    assert counters == {"checked": 0, "updated": 0, "orphans": 0, "ghosts": 0,
                         "closed": 0, "phantoms": 0}


@pytest.mark.asyncio
async def test_no_client_run_returns_immediately(store):
    """Paper-only / no-creds deploys: reconciler.run() is a no-op."""
    r = Reconciler(store, client=None)
    await r.run()  # should return without hanging


# ============================================================================
# Phase B5: engine-trade writeback to trades table for analytics
# ============================================================================

def _seed_alert(store: Store, dedup_key: str) -> None:
    """Trades table FK requires the alert exist. Seed a minimal row."""
    store.upsert_alert({
        "dedup_key": dedup_key,
        "ts": "2026-05-23T12:00:00+00:00",
        "timeframe": "5m", "channel": "strict",
        "symbol": "BTC", "side": "LONG",
        "entry": 50_000.0, "sl": 49_500.0,
        "tp1": 51_000.0, "tp2": 51_500.0, "tp3": 52_000.0,
        "source": "detector", "gated": 0,
    })


def _filled_status(qty: float, px: float) -> dict:
    return {"status": "order",
            "order": {"order": {"status": "filled"},
                      "totalSz": str(qty), "avgPx": str(px)}}


@pytest.mark.asyncio
async def test_closed_position_writes_trades_row_with_win(store):
    """Entry filled, all 3 TPs filled, SL got cancelled by the protection
    fill. Reconciler should write a WIN trade with the weighted average R."""
    _seed_alert(store, "k-1")
    hl = FakeReconHL()
    hl.open_orders = []  # everything resolved
    hl.order_status["entry-1"] = {
        "status": "order",
        "order": {"order": {"status": "filled"},
                  "totalSz": "0.01", "avgPx": "50000"},
    }
    hl.order_status["sl-1"] = {"status": "order",
        "order": {"order": {"status": "canceled"}}}
    hl.order_status["tp1-1"] = _filled_status(0.003, 51_000)
    hl.order_status["tp2-1"] = _filled_status(0.003, 51_500)
    hl.order_status["tp3-1"] = _filled_status(0.004, 52_000)
    _seed_order(store, entry_oid="entry-1")
    # adjust the seeded row so dedup_key matches the alert
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-1'")
    r = Reconciler(store, hl)
    await r.reconcile_once()
    # Check trades row was written
    with store._conn() as c:
        trades = [dict(r) for r in c.execute(
            "SELECT * FROM trades WHERE alert_dedup_key='k-1'").fetchall()]
    assert len(trades) == 1
    t = trades[0]
    assert t["outcome"] == "WIN"
    assert t["r_realized"] > 2.5  # weighted avg of 2R, 3R, 4R at ~1/3 each ≈ 3
    assert t["notes"].startswith("engine-auto:")
    assert "tp1" in t["notes"] and "tp2" in t["notes"] and "tp3" in t["notes"]


@pytest.mark.asyncio
async def test_closed_position_loss_when_sl_filled(store):
    """Entry filled, SL filled at full size, no TPs."""
    _seed_alert(store, "k-2")
    hl = FakeReconHL()
    hl.open_orders = []
    hl.order_status["entry-2"] = {
        "status": "order",
        "order": {"order": {"status": "filled"},
                  "totalSz": "0.01", "avgPx": "50000"},
    }
    hl.order_status["sl-2"] = _filled_status(0.01, 49_500)
    for tp in ("tp1-2", "tp2-2", "tp3-2"):
        hl.order_status[tp] = {"status": "order",
            "order": {"order": {"status": "canceled"}}}
    _seed_order(store, entry_oid="entry-2", sl_oid="sl-2",
                tp1_oid="tp1-2", tp2_oid="tp2-2", tp3_oid="tp3-2")
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-2'")
    r = Reconciler(store, hl)
    await r.reconcile_once()
    with store._conn() as c:
        trades = [dict(r) for r in c.execute(
            "SELECT * FROM trades WHERE alert_dedup_key='k-2'").fetchall()]
    assert len(trades) == 1
    assert trades[0]["outcome"] == "LOSS"
    assert trades[0]["r_realized"] == pytest.approx(-1.0, abs=0.01)


@pytest.mark.asyncio
async def test_closed_position_mixed_when_tp1_and_sl_both_fill(store):
    """TP1 takes 1/3 at +2R, SL takes the remaining 2/3 at -1R.
    Weighted r = (1/3)(2) + (2/3)(-1) = 0. Outcome MIXED (not WIN, not LOSS)."""
    _seed_alert(store, "k-3")
    hl = FakeReconHL()
    hl.open_orders = []
    hl.order_status["entry-3"] = {
        "status": "order",
        "order": {"order": {"status": "filled"},
                  "totalSz": "0.009", "avgPx": "50000"},
    }
    hl.order_status["sl-3"] = _filled_status(0.006, 49_500)   # 2/3
    hl.order_status["tp1-3"] = _filled_status(0.003, 51_000)  # 1/3
    hl.order_status["tp2-3"] = {"status": "order",
        "order": {"order": {"status": "canceled"}}}
    hl.order_status["tp3-3"] = {"status": "order",
        "order": {"order": {"status": "canceled"}}}
    _seed_order(store, entry_oid="entry-3", sl_oid="sl-3",
                tp1_oid="tp1-3", tp2_oid="tp2-3", tp3_oid="tp3-3")
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-3', qty=0.009")
    r = Reconciler(store, hl)
    await r.reconcile_once()
    with store._conn() as c:
        trades = [dict(r) for r in c.execute(
            "SELECT * FROM trades WHERE alert_dedup_key='k-3'").fetchall()]
    assert len(trades) == 1
    assert trades[0]["outcome"] == "MIXED"
    # Weighted r ≈ 0
    assert abs(trades[0]["r_realized"]) < 0.05


@pytest.mark.asyncio
async def test_engine_trade_does_not_overwrite_manual_trade(store):
    """Operator's hand-edited trade row must NOT be clobbered by the
    reconciler's engine-auto write. Sanctity of journal data."""
    _seed_alert(store, "k-4")
    # Manual trade row (no 'engine-auto:' prefix)
    with store._conn() as c:
        c.execute(
            "INSERT INTO trades (alert_dedup_key, opened_at, outcome, "
            "r_realized, notes) VALUES (?, ?, ?, ?, ?)",
            ["k-4", "2026-05-23T10:00:00Z", "WIN", 2.5, "manual entry"],
        )
    # Now reconciler tries to write its own row
    store.upsert_engine_trade("k-4", opened_at="x", closed_at="y",
                               outcome="LOSS", r_realized=-1.0,
                               size_usd=500, notes="engine-auto:test")
    with store._conn() as c:
        trades = [dict(r) for r in c.execute(
            "SELECT * FROM trades WHERE alert_dedup_key='k-4'").fetchall()]
    assert len(trades) == 1
    assert trades[0]["notes"] == "manual entry"
    assert trades[0]["outcome"] == "WIN"


class FakeReconHLWithTriggers(FakeReconHL):
    """Extends FakeReconHL to track place_trigger_order + cancel_order calls.
    Used by the breakeven-move tests."""
    def __init__(self):
        super().__init__()
        self.placed_triggers: list[dict] = []
        self.cancelled: list[str] = []
        self.residual_closes: list[dict] = []  # for dust-cleanup tests

    async def cancel_order(self, symbol, oid):
        self.cancelled.append(str(oid))
        return True

    async def close_position_market(self, coin, close_side_is_buy, qty):
        """Track residual cleanup calls so tests can assert qty + direction."""
        from execution.models import OrderResult
        self.residual_closes.append({
            "coin": coin, "close_side_is_buy": close_side_is_buy, "qty": qty,
        })
        return OrderResult(status="filled",
                           exchange_order_id=f"residual-close-{len(self.residual_closes)}",
                           filled_qty=qty, avg_fill_price=50000.0)

    async def place_trigger_order(self, *, coin, close_side_is_buy, qty,
                                    trigger_px, tpsl, is_market=True):
        self.placed_triggers.append({
            "coin": coin, "close_side_is_buy": close_side_is_buy,
            "qty": qty, "trigger_px": trigger_px, "tpsl": tpsl,
        })
        oid = f"new-{tpsl}-{len(self.placed_triggers)}"
        from execution.models import OrderResult
        return OrderResult(status="open", exchange_order_id=oid)


# ============================================================================
# Phase B5: breakeven-on-TP1 move
# ============================================================================

@pytest.mark.asyncio
async def test_be_move_fires_when_tp1_fills(store):
    """Standard case: entry filled, TP1 just filled, SL + TP2/TP3 still
    resting. Reconciler should cancel SL and re-place at entry price
    for the remaining position size (test uses arbitrary 0.003 filled
    of 0.009 total = 0.006 remaining; the actual engine 50/25/25 split
    is enforced separately by test_protection_tp_sizes_split_*)."""
    _seed_alert(store, "k-be1")
    hl = FakeReconHLWithTriggers()
    # Entry, SL, TP2, TP3 still resting. TP1 (oid 'tp1-be1') filled —
    # surfaced via user_fills (HL's reliable source for trigger fills).
    hl.open_orders = [
        {"oid": "entry-be1"}, {"oid": "sl-be1"},
        {"oid": "tp2-be1"}, {"oid": "tp3-be1"},
    ]
    hl.user_fills = [
        {"oid": "tp1-be1", "parentOid": "tp1-be1", "coin": "BTC",
         "sz": 0.003, "px": 51_000, "fee": 0.01, "closedPnl": 3.0},
    ]
    order_id = _seed_order(
        store, entry_oid="entry-be1", sl_oid="sl-be1",
        tp1_oid="tp1-be1", tp2_oid="tp2-be1", tp3_oid="tp3-be1",
    )
    with store._conn() as c:
        c.execute(
            "UPDATE live_orders SET alert_dedup_key='k-be1', "
            "avg_fill_price=50000.0, qty=0.009 WHERE id=?", [order_id])
    r = Reconciler(store, hl)
    await r.reconcile_once()
    # Old SL cancelled
    assert "sl-be1" in hl.cancelled
    # New SL placed at entry price (50000) for remaining qty (0.006)
    new_sl_calls = [t for t in hl.placed_triggers if t["tpsl"] == "sl"]
    assert len(new_sl_calls) == 1
    assert new_sl_calls[0]["trigger_px"] == pytest.approx(50000.0)
    assert new_sl_calls[0]["qty"] == pytest.approx(0.006, abs=1e-4)
    # be_moved flag set, sl_oid updated
    with store._conn() as c:
        row = dict(c.execute(
            "SELECT * FROM live_orders WHERE id=?", [order_id]).fetchone())
    assert row["be_moved"] == 1
    assert row["sl_oid"] != "sl-be1"  # new oid


@pytest.mark.asyncio
async def test_be_move_idempotent(store):
    """Second reconcile tick after a successful BE move must not re-fire."""
    _seed_alert(store, "k-be2")
    hl = FakeReconHLWithTriggers()
    hl.open_orders = [{"oid": "entry-be2"}, {"oid": "new-sl-1"},
                       {"oid": "tp2-be2"}, {"oid": "tp3-be2"}]
    hl.order_status["tp1-be2"] = _filled_status(0.003, 51_000)
    order_id = _seed_order(store, entry_oid="entry-be2", sl_oid="new-sl-1",
                            tp1_oid="tp1-be2", tp2_oid="tp2-be2", tp3_oid="tp3-be2")
    # Pre-flag as already moved
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-be2', be_moved=1, "
                   "avg_fill_price=50000.0 WHERE id=?", [order_id])
    r = Reconciler(store, hl)
    await r.reconcile_once()
    assert hl.cancelled == []
    assert hl.placed_triggers == []


@pytest.mark.asyncio
async def test_be_move_skipped_if_tp1_was_cancelled_not_filled(store):
    """TP1 disappearing because it was cancelled (e.g., kill switch)
    should NOT trigger BE move. Only actual fills matter."""
    _seed_alert(store, "k-be3")
    hl = FakeReconHLWithTriggers()
    hl.open_orders = [{"oid": "entry-be3"}, {"oid": "sl-be3"}]
    # TP1 is queryable but its status is 'canceled', not filled
    hl.order_status["tp1-be3"] = {"status": "order",
        "order": {"order": {"status": "canceled"}}}
    order_id = _seed_order(store, entry_oid="entry-be3", sl_oid="sl-be3",
                            tp1_oid="tp1-be3", tp2_oid="tp2-be3", tp3_oid="tp3-be3")
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-be3', "
                   "avg_fill_price=50000.0 WHERE id=?", [order_id])
    r = Reconciler(store, hl)
    await r.reconcile_once()
    assert hl.cancelled == []
    assert hl.placed_triggers == []
    with store._conn() as c:
        row = dict(c.execute(
            "SELECT be_moved FROM live_orders WHERE id=?", [order_id]).fetchone())
    assert row["be_moved"] == 0


@pytest.mark.asyncio
async def test_be_move_skipped_if_sl_already_fired(store):
    """If SL has already fired (oid not in open_orders), the BE-move
    timing window is closed. Don't try to manipulate the SL."""
    _seed_alert(store, "k-be4")
    hl = FakeReconHLWithTriggers()
    # SL is NOT in open_orders (already fired or gone). TP1 also gone.
    hl.open_orders = []
    hl.order_status["tp1-be4"] = _filled_status(0.003, 51_000)
    hl.order_status["sl-be4"] = _filled_status(0.006, 49_500)
    hl.order_status["entry-be4"] = {"status": "order",
        "order": {"order": {"status": "filled"},
                  "totalSz": "0.009", "avgPx": "50000"}}
    order_id = _seed_order(store, entry_oid="entry-be4", sl_oid="sl-be4",
                            tp1_oid="tp1-be4", tp2_oid="tp2-be4", tp3_oid="tp3-be4")
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-be4' WHERE id=?",
                   [order_id])
    r = Reconciler(store, hl)
    await r.reconcile_once()
    assert hl.cancelled == []  # SL was never re-cancelled
    # And the position should have been marked closed because all
    # protection oids are gone.
    with store._conn() as c:
        row = dict(c.execute(
            "SELECT status FROM live_orders WHERE id=?", [order_id]).fetchone())
    assert row["status"] in ("closed", "filled")


@pytest.mark.asyncio
async def test_be_move_fires_even_when_query_order_status_misreports(store):
    """REGRESSION: HL's query_order_status returns an inconsistent shape
    for triggered orders (the trigger may not show status='filled' even
    though it executed — HL creates a child market order under a
    different oid). Earlier BE-move code relied on query_order_status
    + _extract_fill_data, which silently skipped the move when HL
    misreported. Result: SL stayed at the original price, position
    went red after a winning TP1, user lost money on what should
    have been a breakeven runner.

    The new path uses user_fills (with parentOid matching) and MUST
    fire BE-move even when query_order_status returns the broken
    shape."""
    _seed_alert(store, "k-be-miss")
    hl = FakeReconHLWithTriggers()
    hl.open_orders = [
        {"oid": "entry-be-miss"}, {"oid": "sl-be-miss"},
        {"oid": "tp2-be-miss"}, {"oid": "tp3-be-miss"},
    ]
    # Simulate HL's broken behavior: query_order_status on the TP1
    # trigger shows status='triggered' (not 'filled'). The fill data
    # ONLY appears in user_fills, with parentOid pointing back at the
    # trigger's oid.
    hl.order_status["tp1-be-miss"] = {
        "status": "order",
        "order": {"order": {"status": "triggered"},  # <- NOT 'filled'!
                  "totalSz": "0.003", "avgPx": "51000"},
    }
    hl.user_fills = [
        {"oid": "child-mkt-xyz", "parentOid": "tp1-be-miss", "coin": "BTC",
         "sz": 0.003, "px": 51_000, "fee": 0.01, "closedPnl": 3.0},
    ]
    order_id = _seed_order(
        store, entry_oid="entry-be-miss", sl_oid="sl-be-miss",
        tp1_oid="tp1-be-miss", tp2_oid="tp2-be-miss", tp3_oid="tp3-be-miss",
    )
    with store._conn() as c:
        c.execute(
            "UPDATE live_orders SET alert_dedup_key='k-be-miss', "
            "avg_fill_price=50000.0, qty=0.009 WHERE id=?", [order_id])
    r = Reconciler(store, hl)
    await r.reconcile_once()
    # MUST have moved despite query_order_status misreporting
    assert "sl-be-miss" in hl.cancelled, (
        "BE-move skipped because query_order_status misreported TP1 — "
        "should have used user_fills (with parentOid) and fired the move")
    new_sl_calls = [t for t in hl.placed_triggers if t["tpsl"] == "sl"]
    assert len(new_sl_calls) == 1
    assert new_sl_calls[0]["trigger_px"] == pytest.approx(50000.0)
    with store._conn() as c:
        row = dict(c.execute(
            "SELECT be_moved FROM live_orders WHERE id=?", [order_id]).fetchone())
    assert row["be_moved"] == 1


@pytest.mark.asyncio
async def test_tps_hit_sets_bit_even_when_query_order_status_misreports(store):
    """Same root cause as the BE-move regression above — the tps_hit
    bitmap update was also using query_order_status + _extract_fill_data
    and would miss TP fills that HL only exposes through user_fills.
    User wouldn't see the ✅TP1 badge even after TP1 fired."""
    _seed_alert(store, "k-tph-miss")
    hl = FakeReconHLWithTriggers()
    hl.open_orders = [{"oid": "entry-tph-miss"}, {"oid": "sl-tph-miss"},
                       {"oid": "tp3-tph-miss"}]
    hl.order_status["tp1-tph-miss"] = {
        "status": "order",
        "order": {"order": {"status": "triggered"},
                  "totalSz": "0.003", "avgPx": "51000"},
    }
    hl.user_fills = [
        {"oid": "child-mkt-tp1", "parentOid": "tp1-tph-miss", "coin": "BTC",
         "sz": 0.003, "px": 51_000, "fee": 0.01, "closedPnl": 3.0},
    ]
    order_id = _seed_order(
        store, entry_oid="entry-tph-miss", sl_oid="sl-tph-miss",
        tp1_oid="tp1-tph-miss", tp2_oid="tp2-tph-miss", tp3_oid="tp3-tph-miss",
    )
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-tph-miss', "
                   "be_moved=1, avg_fill_price=50000.0 WHERE id=?",
                   [order_id])
    r = Reconciler(store, hl)
    await r.reconcile_once()
    with store._conn() as c:
        row = dict(c.execute(
            "SELECT tps_hit FROM live_orders WHERE id=?", [order_id]).fetchone())
    assert row["tps_hit"] & 1, (
        "TP1 bit not set despite a fill on its parentOid — "
        "_update_tps_hit should not rely on query_order_status")


@pytest.mark.asyncio
async def test_be_move_uses_position_size_fallback_when_user_fills_aged_out(store):
    """REGRESSION: HL user_fills_by_time has a finite response window.
    For positions opened days ago, the TP1 fill record may have aged
    out of HL's response (or been truncated when the operator has had
    high activity). Earlier code would silently skip BE-move because
    get_fills_for_oids returned empty even though TP1 had clearly
    fired (HL's current position size is smaller than what we opened
    with).

    The fallback: when user_fills shows nothing for tp1_oid AND the
    HL position size is < original qty, infer that TPs have fired
    and move SL to entry for the remaining size."""
    _seed_alert(store, "k-be-aged")
    hl = FakeReconHLWithTriggers()
    hl.open_orders = [
        {"oid": "entry-aged"}, {"oid": "sl-aged"},
        {"oid": "tp2-aged"}, {"oid": "tp3-aged"},
    ]
    # user_fills returns NOTHING for tp1-aged (aged out of HL's window)
    hl.user_fills = []
    # But HL position size shows only 0.006 of original 0.009 remaining
    # — meaning 0.003 (1/3) was already closed = TP1 fired.
    hl.positions = [{"coin": "BTC", "szi": "0.006"}]
    order_id = _seed_order(
        store, entry_oid="entry-aged", sl_oid="sl-aged",
        tp1_oid="tp1-aged", tp2_oid="tp2-aged", tp3_oid="tp3-aged",
    )
    with store._conn() as c:
        c.execute(
            "UPDATE live_orders SET alert_dedup_key='k-be-aged', "
            "avg_fill_price=50000.0, qty=0.009 WHERE id=?", [order_id])
    r = Reconciler(store, hl)
    await r.reconcile_once()
    # MUST have moved SL via the position-size fallback
    assert "sl-aged" in hl.cancelled, (
        "BE-move skipped despite HL position size < original qty — "
        "position-size fallback should have fired")
    new_sl = [t for t in hl.placed_triggers if t["tpsl"] == "sl"]
    assert len(new_sl) == 1
    assert new_sl[0]["trigger_px"] == pytest.approx(50000.0)
    # New SL qty should be the actual HL position size (0.006), not
    # original - synthetic-tp1 (which is the same number here, but
    # the principle: protect what's actually open).
    assert new_sl[0]["qty"] == pytest.approx(0.006, abs=1e-4)
    with store._conn() as c:
        row = dict(c.execute(
            "SELECT be_moved FROM live_orders WHERE id=?", [order_id]).fetchone())
    assert row["be_moved"] == 1


@pytest.mark.asyncio
async def test_be_move_fallback_skips_when_position_still_full(store):
    """Inverse of above: if HL position size is ~original (no partial
    close has happened), the fallback must NOT fire — TP1 truly
    hasn't filled yet, so we shouldn't move the SL preemptively."""
    _seed_alert(store, "k-be-full")
    hl = FakeReconHLWithTriggers()
    hl.open_orders = [
        {"oid": "entry-full"}, {"oid": "sl-full"},
        {"oid": "tp1-full"}, {"oid": "tp2-full"}, {"oid": "tp3-full"},
    ]
    # tp1-full is STILL RESTING (in open_orders above) — so the helper
    # should bail at the "TP1 hasn't resolved yet" check before even
    # getting to the fallback. Verify it does.
    hl.user_fills = []
    hl.positions = [{"coin": "BTC", "szi": "0.009"}]
    order_id = _seed_order(
        store, entry_oid="entry-full", sl_oid="sl-full",
        tp1_oid="tp1-full", tp2_oid="tp2-full", tp3_oid="tp3-full",
    )
    with store._conn() as c:
        c.execute(
            "UPDATE live_orders SET alert_dedup_key='k-be-full', "
            "avg_fill_price=50000.0, qty=0.009 WHERE id=?", [order_id])
    r = Reconciler(store, hl)
    await r.reconcile_once()
    assert hl.cancelled == [], "BE-move fired when TP1 still resting"
    assert [t for t in hl.placed_triggers if t["tpsl"] == "sl"] == []


@pytest.mark.asyncio
async def test_be_move_paper_orders_skipped(store):
    """Paper-mode rows have no exchange triggers to manipulate."""
    _seed_alert(store, "k-be5")
    hl = FakeReconHLWithTriggers()
    hl.open_orders = [{"oid": "entry-be5"}, {"oid": "sl-be5"}]
    order_id = _seed_order(store, entry_oid="entry-be5", sl_oid="sl-be5",
                            tp1_oid="tp1-be5", tp2_oid="tp2-be5", tp3_oid="tp3-be5")
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-be5', "
                   "network='paper' WHERE id=?", [order_id])
    r = Reconciler(store, hl)
    await r.reconcile_once()
    assert hl.cancelled == []
    assert hl.placed_triggers == []


# ============================================================================
# tps_hit bitmap — Open Positions surfaces which TPs have filled
# ============================================================================

@pytest.mark.asyncio
async def test_tps_hit_sets_bit_when_tp_fills(store):
    """When a TP leg's oid leaves the open book AND query confirms it
    filled, the corresponding bit on tps_hit should be set so the
    dashboard can render ✅TPn next to the position."""
    _seed_alert(store, "k-tph1")
    hl = FakeReconHLWithTriggers()
    # SL + TP3 still resting; TP1 + TP2 gone from book.
    hl.open_orders = [{"oid": "entry-tph1"}, {"oid": "sl-tph1"},
                       {"oid": "tp3-tph1"}]
    hl.user_fills = [
        {"oid": "tp1-tph1", "parentOid": "tp1-tph1", "coin": "BTC",
         "sz": 0.003, "px": 51_000, "fee": 0.01, "closedPnl": 3.0},
        {"oid": "tp2-tph1", "parentOid": "tp2-tph1", "coin": "BTC",
         "sz": 0.003, "px": 51_500, "fee": 0.01, "closedPnl": 4.5},
    ]
    order_id = _seed_order(
        store, entry_oid="entry-tph1", sl_oid="sl-tph1",
        tp1_oid="tp1-tph1", tp2_oid="tp2-tph1", tp3_oid="tp3-tph1",
    )
    # Pre-flag be_moved so the BE-move path skips and doesn't touch SL.
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-tph1', "
                   "be_moved=1, avg_fill_price=50000.0 WHERE id=?",
                   [order_id])
    r = Reconciler(store, hl)
    await r.reconcile_once()
    with store._conn() as c:
        row = dict(c.execute(
            "SELECT tps_hit FROM live_orders WHERE id=?", [order_id]).fetchone())
    assert row["tps_hit"] & 1, "TP1 bit should be set"
    assert row["tps_hit"] & 2, "TP2 bit should be set"
    assert not (row["tps_hit"] & 4), "TP3 bit should NOT be set (still resting)"


@pytest.mark.asyncio
async def test_tps_hit_skips_cancelled_legs(store):
    """A TP oid leaving the book because it was cancelled (e.g., on
    BE-move position-resize, or kill switch) must NOT set the hit bit."""
    _seed_alert(store, "k-tph2")
    hl = FakeReconHLWithTriggers()
    hl.open_orders = [{"oid": "entry-tph2"}, {"oid": "sl-tph2"},
                       {"oid": "tp2-tph2"}, {"oid": "tp3-tph2"}]
    # TP1 disappeared but its status is 'canceled'
    hl.order_status["tp1-tph2"] = {"status": "order",
        "order": {"order": {"status": "canceled"}}}
    order_id = _seed_order(
        store, entry_oid="entry-tph2", sl_oid="sl-tph2",
        tp1_oid="tp1-tph2", tp2_oid="tp2-tph2", tp3_oid="tp3-tph2",
    )
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-tph2', "
                   "be_moved=1, avg_fill_price=50000.0 WHERE id=?",
                   [order_id])
    r = Reconciler(store, hl)
    await r.reconcile_once()
    with store._conn() as c:
        row = dict(c.execute(
            "SELECT tps_hit FROM live_orders WHERE id=?", [order_id]).fetchone())
    assert (row["tps_hit"] or 0) == 0, "no bits should be set on cancel"


@pytest.mark.asyncio
async def test_tps_hit_idempotent(store):
    """Re-running the reconciler on a row whose bits are already set
    must be a no-op (no extra writes, no flipped bits)."""
    _seed_alert(store, "k-tph3")
    hl = FakeReconHLWithTriggers()
    hl.open_orders = [{"oid": "entry-tph3"}, {"oid": "sl-tph3"},
                       {"oid": "tp3-tph3"}]
    hl.order_status["tp1-tph3"] = _filled_status(0.003, 51_000)
    hl.order_status["tp2-tph3"] = _filled_status(0.003, 51_500)
    order_id = _seed_order(
        store, entry_oid="entry-tph3", sl_oid="sl-tph3",
        tp1_oid="tp1-tph3", tp2_oid="tp2-tph3", tp3_oid="tp3-tph3",
    )
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-tph3', "
                   "be_moved=1, tps_hit=3, avg_fill_price=50000.0 "
                   "WHERE id=?", [order_id])
    r = Reconciler(store, hl)
    await r.reconcile_once()
    with store._conn() as c:
        row = dict(c.execute(
            "SELECT tps_hit FROM live_orders WHERE id=?", [order_id]).fetchone())
    assert row["tps_hit"] == 3


@pytest.mark.asyncio
async def test_be_moved_does_not_auto_set_tp1_bit_on_boot(store):
    """Inverse of the old behavior. The startup migration that set
    'tps_hit |= 1 WHERE be_moved=1' was REMOVED because the premise
    ('be_moved=1 implies TP1 filled') is false under the BE-trail-at-1R
    feature, where be_moved gets set on mark price reaching 1R with
    NO TP fill required. The old migration was resurrecting phantom
    TP1 bits on every redeploy and clobbering operator corrections."""
    _seed_alert(store, "k-tph4")
    order_id = _seed_order(store, entry_oid="entry-tph4")
    with store._conn() as c:
        c.execute("UPDATE live_orders SET be_moved=1, tps_hit=0 WHERE id=?",
                   [order_id])
    # Re-init Store on the same DB path. The migration is gone; tps_hit
    # must remain 0 even though be_moved=1.
    Store(store.db_path)
    with store._conn() as c:
        row = dict(c.execute(
            "SELECT tps_hit FROM live_orders WHERE id=?", [order_id]).fetchone())
    assert row["tps_hit"] == 0, (
        "tps_hit must NOT be set automatically on be_moved=1; only real "
        "HL fills (via reconciler's _update_tps_hit) or the explicit "
        "/admin/sync_tps_from_hl path may set it")


@pytest.mark.asyncio
async def test_residual_dust_closed_after_bracket_resolves(store):
    """Regression: after a position hits all TPs, qty rounding (1/3
    split + HL lot size) can leave a tiny residual szi. Without
    cleanup, that dust sits open indefinitely. Reconciler now
    detects residual on close-transition and force-closes via
    reduce-only market order."""
    _seed_alert(store, "k-residual")
    hl = FakeReconHLWithTriggers()
    # All triggers no longer resting (TPs fired)
    hl.open_orders = []
    # Position has a tiny LONG residual (e.g., 0.00001 BTC = $0.50)
    hl.positions = [{"coin": "BTC", "szi": "0.00001"}]
    hl.order_status["entry-x"] = {
        "status": "order",
        "order": {"order": {"status": "filled"},
                  "totalSz": "0.0001", "avgPx": "50000"},
    }
    hl.user_fills = [
        # Entry fill, opening
        {"oid": "entry-x", "sz": 0.0001, "px": 50000, "fee": 0.05, "closedPnl": 0},
        # TP1 closed 1/3
        {"oid": "tp1-x", "parentOid": "tp1-x", "sz": 0.00003,
         "px": 51000, "fee": 0.05, "closedPnl": 0.03},
        # TP2 closed 1/3
        {"oid": "tp2-x", "parentOid": "tp2-x", "sz": 0.00003,
         "px": 52000, "fee": 0.05, "closedPnl": 0.06},
        # TP3 closed 1/3 (minus rounding)
        {"oid": "tp3-x", "parentOid": "tp3-x", "sz": 0.00003,
         "px": 53000, "fee": 0.05, "closedPnl": 0.09},
    ]
    order_id = _seed_order(
        store, entry_oid="entry-x",
        sl_oid="sl-x", tp1_oid="tp1-x", tp2_oid="tp2-x", tp3_oid="tp3-x",
        placed_ago_seconds=600)
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-residual', "
                   "status='filled', side='BUY', sl=49500, qty=0.0001, "
                   "price=50000, avg_fill_price=50000 WHERE id=?",
                   [order_id])
    r = Reconciler(store, hl)
    await r.reconcile_once()
    # Should have force-closed the residual via market order
    assert len(hl.residual_closes) == 1, (
        f"expected 1 residual close, got {len(hl.residual_closes)}")
    rc = hl.residual_closes[0]
    assert rc["coin"] == "BTC"
    assert rc["close_side_is_buy"] is False  # LONG residual closes with SELL
    assert abs(rc["qty"] - 0.00001) < 1e-9, f"expected qty ~0.00001, got {rc['qty']}"


@pytest.mark.asyncio
async def test_outcome_computed_from_hl_fills_for_sl_trigger(store):
    """Regression: trigger orders (SL/TP) on HL don't always report
    'status=filled' via query_order_status after triggering — HL may
    convert them to a market child with a different oid. The previous
    code path lost this fill data → outcome=UNKNOWN, r_realized=0.

    Fix: _write_engine_trade now uses get_fills_for_oids (user_fills)
    as primary source. user_fills returns the actual closedPnl and
    matches trigger children via parentOid.

    Scenario: SL fires on a -1R loss but query_order_status returns
    nothing useful for the SL leg oid. The HL fill (with the right
    closedPnl) is matched via parentOid."""
    _seed_alert(store, "k-sl-trig")
    hl = FakeReconHLWithTriggers()
    hl.open_orders = []
    hl.positions = []
    # query_order_status returns nothing (trigger order shape we can't parse)
    # but user_fills shows the actual SL fill via parentOid match
    hl.user_fills = [
        # Entry fill (no closedPnl since it's opening)
        {"oid": "entry-x", "parentOid": "", "sz": 0.01, "px": 50000.0,
         "fee": 0.225, "closedPnl": 0.0},
        # SL fill: child of the SL trigger order. closedPnl = -1R worth
        # (entry 50000, sl 49500, qty 0.01 -> $5 loss)
        {"oid": "sl-child", "parentOid": "sl-x", "sz": 0.01,
         "px": 49500.0, "fee": 0.225, "closedPnl": -5.0},
    ]
    order_id = _seed_order(store, entry_oid="entry-x", sl_oid="sl-x",
                            placed_ago_seconds=600)
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-sl-trig', "
                   "status='filled', side='BUY', sl=49500, qty=0.01, "
                   "price=50000, avg_fill_price=50000 WHERE id=?",
                   [order_id])
    r = Reconciler(store, hl)
    await r.reconcile_once()
    # Should have written a trades row with the correct R from HL truth
    with store._conn() as c:
        t = c.execute(
            "SELECT outcome, r_realized FROM trades WHERE alert_dedup_key=?",
            ["k-sl-trig"]).fetchone()
    assert t is not None, "trades row should have been written"
    assert t["outcome"] == "LOSS", f"expected LOSS, got {t['outcome']}"
    # Net P&L = -$5 closedPnl - $0.45 fees = -$5.45
    # Dollar risk = 0.01 × $500 = $5
    # R = -5.45 / 5 = -1.09
    assert -1.2 < t["r_realized"] < -0.9, (
        f"expected R ≈ -1 (loss), got {t['r_realized']} "
        "— HL fill data should have produced ~ -1R")


@pytest.mark.asyncio
async def test_external_close_with_sl_fill_records_minus_1r(store):
    """Regression: when HL's SL fires (the position closes 'externally'
    from our DB's perspective because the position size goes to 0),
    we MUST record r_realized=-1.0 (real loss), not 0.0. Previous
    bug: any externally_closed trade got hardcoded to MANUAL_CLOSE
    r=0, hiding all SL hits as zero-R 'manual closes'."""
    _seed_alert(store, "k-sl-ext")
    hl = FakeReconHLWithTriggers()
    hl.open_orders = []  # nothing resting — position closed externally
    hl.positions = []     # our LONG is gone (SL fired on HL)
    # Pretend the SL leg filled
    hl.order_status["sl-x"] = {
        "status": "order",
        "order": {"order": {"status": "filled"},
                  "totalSz": "0.01", "avgPx": "49500"},
    }
    hl.order_status["entry-x"] = {
        "status": "order",
        "order": {"order": {"status": "filled"},
                  "totalSz": "0.01", "avgPx": "50000"},
    }
    order_id = _seed_order(store, entry_oid="entry-x", sl_oid="sl-x",
                            placed_ago_seconds=600)
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-sl-ext', "
                   "status='filled', side='BUY', sl=49500, qty=0.01 "
                   "WHERE id=?", [order_id])
    r = Reconciler(store, hl)
    await r.reconcile_once()
    # Should have written a trades row with r=-1 (real loss), not r=0
    with store._conn() as c:
        t = c.execute(
            "SELECT outcome, r_realized FROM trades WHERE alert_dedup_key=?",
            ["k-sl-ext"]).fetchone()
    assert t is not None, "trades row should have been written"
    assert t["outcome"] == "LOSS", f"expected LOSS, got {t['outcome']}"
    assert t["r_realized"] == -1.0, (
        f"expected r=-1.0 (real loss), got {t['r_realized']} "
        "(this is the user-reported '0R loss' bug)")


@pytest.mark.asyncio
async def test_external_close_detected_and_brackets_cancelled(store):
    """User manually closes a position on HL — position size goes to 0
    but reduce-only SL/TP triggers stay resting. Reconciler should
    detect (symbol no longer in HL positions) and:
      1. Mark the row 'closed' with error_msg='position closed externally'
      2. Cancel the dangling bracket triggers
      3. Write a trades row with outcome='MANUAL_CLOSE'
      4. Close the journal entry
    Without this, Open Positions shows the trade forever."""
    _seed_alert(store, "k-ext")
    hl = FakeReconHLWithTriggers()
    # Bracket triggers still resting on HL (dangling after manual close)
    hl.open_orders = [{"oid": "sl-ext"}, {"oid": "tp1-ext"},
                      {"oid": "tp2-ext"}, {"oid": "tp3-ext"}]
    # No BTC position on HL anymore (user closed manually)
    hl.positions = []
    # Entry was filled before
    hl.order_status["entry-ext"] = {
        "status": "order",
        "order": {"order": {"status": "filled"},
                  "totalSz": "0.01", "avgPx": "50000"},
    }
    order_id = _seed_order(store, entry_oid="entry-ext", sl_oid="sl-ext",
                            tp1_oid="tp1-ext", tp2_oid="tp2-ext", tp3_oid="tp3-ext")
    # Set row status='filled' to simulate the state right before user closed.
    with store._conn() as c:
        c.execute(
            "UPDATE live_orders SET alert_dedup_key='k-ext', status='filled' "
            "WHERE id=?", [order_id])
    r = Reconciler(store, hl)
    await r.reconcile_once()
    # Status updated
    with store._conn() as c:
        row = dict(c.execute(
            "SELECT * FROM live_orders WHERE id=?", [order_id]).fetchone())
    assert row["status"] == "closed"
    assert "externally" in (row.get("error_msg") or "").lower()
    # Dangling triggers got cancelled
    assert "sl-ext" in hl.cancelled
    assert "tp1-ext" in hl.cancelled
    # Trades row written with MANUAL_CLOSE outcome
    with store._conn() as c:
        trades = [dict(r) for r in c.execute(
            "SELECT * FROM trades WHERE alert_dedup_key='k-ext'").fetchall()]
    assert len(trades) == 1
    assert trades[0]["outcome"] == "MANUAL_CLOSE"
    assert "external_close" in (trades[0]["notes"] or "")
    # Journal mirror only fires when journal_store is wired into the
    # Reconciler — tested separately. The test fixture here uses store
    # only, so we don't assert on journal_entries.closed_at.


@pytest.mark.asyncio
async def test_external_close_uses_coin_fills_when_oid_lookup_misses(store):
    """User imports a position from HL (entry_oid unknown), then
    manually closes it on HL. The close fill is on a market-close oid
    we don't know about — get_fills_for_oids misses it. Without the
    coin-scoped fallback, the trade gets bucketed as MANUAL_CLOSE/r=0
    even though HL has the actual closedPnl. With the fallback, the
    trade is correctly classified as WIN/LOSS using the coin-wide
    fill data."""
    _seed_alert(store, "k-no-sl")
    hl = FakeReconHLWithTriggers()
    hl.open_orders = []
    hl.positions = []  # closed externally
    # An imported position had no entry_oid + no sl_oid. The close
    # happened via a manual market order with its own oid we never
    # recorded. user_fills includes that close fill with closedPnl.
    hl.user_fills = [
        # opening fill (cp=0)
        {"oid": "import-open", "coin": "BTC", "sz": 0.01,
         "px": 50000, "fee": 0.5, "closedPnl": 0},
        # manual-close fill — oid we don't know about
        {"oid": "manual-close", "coin": "BTC", "sz": 0.01,
         "px": 51000, "fee": 0.5, "closedPnl": 10.0},
    ]
    # Row mimics an imported position: no entry_oid, no sl, two TP oids
    order_id = _seed_order(store, entry_oid="",  # imported has no entry oid
                            sl_oid="", tp1_oid="tp1-import",
                            tp2_oid="tp2-import", tp3_oid="")
    with store._conn() as c:
        c.execute(
            "UPDATE live_orders SET alert_dedup_key='k-no-sl', "
            "status='filled', side='BUY', symbol='BTC', sl=NULL, "
            "qty=0.01, avg_fill_price=50000 WHERE id=?", [order_id])
    r = Reconciler(store, hl)
    await r.reconcile_once()
    with store._conn() as c:
        t = c.execute(
            "SELECT outcome, r_realized FROM trades WHERE alert_dedup_key=?",
            ["k-no-sl"]).fetchone()
    assert t is not None, "trades row should have been written"
    assert t["outcome"] == "WIN", (
        f"externally-closed position with $10 closedPnl should classify "
        f"as WIN via coin-scoped fill fallback, got {t['outcome']} "
        "(this is the user-reported 'MANUAL_CLOSE/r=0' bug for imports "
        "with no SL on file)"
    )
    # r_realized stays 0 because sl was NULL on the row — no risk
    # denominator. That's a separate (acceptable) limitation. The
    # outcome classification is what matters for win/loss counting.


# ============================================================================
#                  Phase B7: unfilled-limit timeout
# ============================================================================

@pytest.mark.asyncio
async def test_reconciler_routes_to_sub_account_client(store):
    """When a live_order row has sub_account_id set, the reconciler must
    use the sub-account's HL client (not master) for cancels + queries.
    Otherwise sub-account orders never reconcile and brackets pile up."""
    _seed_alert(store, "k-sub")
    master = FakeReconHLWithTriggers()
    master.open_orders = []  # master has NOTHING — proves master isn't queried
    sub = FakeReconHLWithTriggers()
    sub.open_orders = [{"oid": "entry-sub"}]  # row's entry still resting on sub
    order_id = _seed_order(store, entry_oid="entry-sub",
                            placed_ago_seconds=10)
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-sub', "
                   "status='open', sub_account_id=7 WHERE id=?", [order_id])
    async def resolver(sub_id):
        return sub if sub_id == 7 else master
    r = Reconciler(store, master, client_resolver=resolver)
    await r.reconcile_once()
    # Row should still be 'open' because sub's open_oids contains entry-sub.
    # (Master's empty open_oids would have flagged it as missing if the
    # reconciler queried master instead.)
    with store._conn() as c:
        row = dict(c.execute(
            "SELECT status FROM live_orders WHERE id=?", [order_id]).fetchone())
    assert row["status"] == "open"
    # And: sub.cancelled is empty (no spurious cancels)
    assert sub.cancelled == []


@pytest.mark.asyncio
async def test_unfilled_limit_expires_after_timeout(store):
    """Limit unfilled longer than (multiplier × TF interval) gets
    cancelled + journal closed. 5x default on 15m = 75 minutes."""
    _seed_alert(store, "k-exp")
    hl = FakeReconHLWithTriggers()
    hl.open_orders = [{"oid": "entry-exp"}, {"oid": "sl-exp"},
                      {"oid": "tp1-exp"}, {"oid": "tp2-exp"}, {"oid": "tp3-exp"}]
    order_id = _seed_order(store, entry_oid="entry-exp",
                            sl_oid="sl-exp", tp1_oid="tp1-exp",
                            tp2_oid="tp2-exp", tp3_oid="tp3-exp",
                            placed_ago_seconds=80 * 60)  # 80 minutes ago
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-exp', "
                   "status='open', timeframe='15m' WHERE id=?", [order_id])
    r = Reconciler(store, hl, default_timeout_multiplier=5.0)
    await r.reconcile_once()
    # Cancelled entry + all bracket oids
    # All 5 oids cancelled: entry + SL + TP1 + TP2 + TP3
    assert "entry-exp" in hl.cancelled
    assert "sl-exp" in hl.cancelled
    assert "tp1-exp" in hl.cancelled
    assert "tp2-exp" in hl.cancelled
    assert "tp3-exp" in hl.cancelled
    # Row marked expired
    with store._conn() as c:
        row = dict(c.execute(
            "SELECT status, error_msg FROM live_orders WHERE id=?",
            [order_id]).fetchone())
    assert row["status"] == "expired"
    assert "unfilled" in (row["error_msg"] or "").lower()
    assert "cancel failed" not in (row["error_msg"] or "").lower()


@pytest.mark.asyncio
async def test_unfilled_limit_cancel_retries_on_first_failure(store):
    """If HL returns False on first cancel attempt, reconciler retries
    once before flagging the leg as failed in error_msg."""
    _seed_alert(store, "k-retry")
    class FlakyHL(FakeReconHLWithTriggers):
        def __init__(self):
            super().__init__()
            self.attempts: dict[str, int] = {}
        async def cancel_order(self, symbol, oid):
            self.attempts[oid] = self.attempts.get(oid, 0) + 1
            if oid == "sl-flaky" and self.attempts[oid] == 1:
                return False  # first attempt fails
            self.cancelled.append(str(oid))
            return True
    hl = FlakyHL()
    hl.open_orders = [{"oid": "entry-flaky"}, {"oid": "sl-flaky"}]
    order_id = _seed_order(store, entry_oid="entry-flaky",
                            sl_oid="sl-flaky", placed_ago_seconds=80 * 60)
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-retry', "
                   "status='open', timeframe='15m' WHERE id=?", [order_id])
    r = Reconciler(store, hl, default_timeout_multiplier=5.0)
    await r.reconcile_once()
    # SL was retried (2 attempts) and ultimately cancelled
    assert hl.attempts["sl-flaky"] == 2
    assert "sl-flaky" in hl.cancelled


@pytest.mark.asyncio
async def test_unfilled_limit_cancel_failure_flagged(store):
    """If cancels keep failing after retry, error_msg lists which legs."""
    _seed_alert(store, "k-stuck")
    class StuckHL(FakeReconHLWithTriggers):
        async def cancel_order(self, symbol, oid):
            if oid == "tp1-stuck":
                return False  # always fails
            self.cancelled.append(str(oid))
            return True
    hl = StuckHL()
    hl.open_orders = [{"oid": "entry-stuck"}, {"oid": "tp1-stuck"}]
    order_id = _seed_order(store, entry_oid="entry-stuck",
                            tp1_oid="tp1-stuck", placed_ago_seconds=80 * 60)
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-stuck', "
                   "status='open', timeframe='15m' WHERE id=?", [order_id])
    r = Reconciler(store, hl, default_timeout_multiplier=5.0)
    await r.reconcile_once()
    with store._conn() as c:
        row = dict(c.execute(
            "SELECT status, error_msg FROM live_orders WHERE id=?",
            [order_id]).fetchone())
    assert row["status"] == "expired"  # still expired locally
    assert "tp1" in row["error_msg"]   # but the failure surfaces


@pytest.mark.asyncio
async def test_unfilled_limit_within_timeout_not_expired(store):
    """Limit placed 10 minutes ago on a 15m TF (timeout = 75 min)
    should NOT be expired."""
    _seed_alert(store, "k-fresh")
    hl = FakeReconHLWithTriggers()
    hl.open_orders = [{"oid": "entry-fresh"}]
    order_id = _seed_order(store, entry_oid="entry-fresh",
                            placed_ago_seconds=10 * 60)
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-fresh', "
                   "status='open', timeframe='15m' WHERE id=?", [order_id])
    r = Reconciler(store, hl, default_timeout_multiplier=5.0)
    await r.reconcile_once()
    assert hl.cancelled == []
    with store._conn() as c:
        row = dict(c.execute(
            "SELECT status FROM live_orders WHERE id=?", [order_id]).fetchone())
    assert row["status"] == "open"


@pytest.mark.asyncio
async def test_filled_position_not_expired_even_if_old(store):
    """Only unfilled limits (status='open' or 'submitted') get the
    timeout treatment. A FILLED position represents an active trade
    on HL; the TradeMonitor's MAX_HOLD_HOURS handles its timeout."""
    _seed_alert(store, "k-filled")
    hl = FakeReconHLWithTriggers()
    hl.open_orders = [{"oid": "sl-x"}, {"oid": "tp1-x"},
                      {"oid": "tp2-x"}, {"oid": "tp3-x"}]
    hl.positions = [{"coin": "BTC", "szi": "0.01"}]  # filled position alive
    hl.order_status["entry-x"] = {
        "status": "order",
        "order": {"order": {"status": "filled"},
                  "totalSz": "0.01", "avgPx": "50000"},
    }
    order_id = _seed_order(store, entry_oid="entry-x",
                            sl_oid="sl-x", tp1_oid="tp1-x",
                            tp2_oid="tp2-x", tp3_oid="tp3-x",
                            placed_ago_seconds=24 * 3600)  # 1 day old
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-filled', "
                   "status='filled', timeframe='15m' WHERE id=?", [order_id])
    r = Reconciler(store, hl, default_timeout_multiplier=5.0)
    await r.reconcile_once()
    # Status stays filled — expiration only applies to unfilled limits
    assert hl.cancelled == []
    with store._conn() as c:
        row = dict(c.execute(
            "SELECT status FROM live_orders WHERE id=?", [order_id]).fetchone())
    assert row["status"] == "filled"


@pytest.mark.asyncio
async def test_paper_orders_skip_trades_writeback(store):
    """Paper orders don't have real exchange truth — skip writing to
    trades table to avoid polluting analytics with simulated outcomes."""
    _seed_alert(store, "k-5")
    hl = FakeReconHL()
    hl.open_orders = []
    hl.order_status["entry-5"] = {
        "status": "order",
        "order": {"order": {"status": "filled"},
                  "totalSz": "0.01", "avgPx": "50000"},
    }
    _seed_order(store, entry_oid="entry-5")
    with store._conn() as c:
        c.execute("UPDATE live_orders SET alert_dedup_key='k-5', network='paper'")
    r = Reconciler(store, hl)
    await r.reconcile_once()
    with store._conn() as c:
        trades = [dict(r) for r in c.execute(
            "SELECT * FROM trades WHERE alert_dedup_key='k-5'").fetchall()]
    assert trades == []


# ---------------------------- phantom-pending sweep ----------------------

def _mk_journal(tmp_path_dbfile):
    from journal import JournalStore
    return JournalStore(tmp_path_dbfile)


def _seed_phantom(store, j, dedup_key, engine_result, with_order=False):
    """Alert + open journal row + executed_setups terminal row, optionally
    a live_orders row (which must exempt it from the sweep)."""
    store.upsert_alert({
        "dedup_key": dedup_key, "ts": datetime.now(timezone.utc).isoformat(),
        "timeframe": "15m", "channel": "strict",
        "symbol": "BTCUSDT", "side": "LONG", "grade": "B",
        "entry": 63000.0, "sl": 62500.0,
    })
    j.ensure_entry(dedup_key, {"channel": "strict", "grade": "B"})
    store.claim_execution(dedup_key, "live", engine_result)
    if with_order:
        store.add_live_order({
            "alert_dedup_key": dedup_key,
            "placed_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "network": "mainnet", "symbol": "BTC", "side": "BUY",
            "order_type": "LIMIT", "qty": 0.01, "price": 63000.0,
            "sl": 62500.0, "tp1": 64000.0, "tp2": 64500.0, "tp3": 65000.0,
            "status": "open",
        })


def _open_journal_keys(j):
    with j._conn() as c:
        return {r["alert_dedup_key"] for r in c.execute(
            "SELECT alert_dedup_key FROM journal_entries "
            "WHERE closed_at IS NULL").fetchall()}


def test_phantom_sweep_closes_error_and_rejected_rows(tmp_path):
    """The BTC-ghost regression: engine died mid-flight (error:*) or the
    stamp crashed after a rejection (rejected:*) → journal row lingers as
    an open position with no order behind it. Sweep must close BOTH, and
    must NOT touch pending/placed/with-order rows."""
    db = tmp_path / "recon.db"
    store = Store(db)
    j = _mk_journal(db)
    _seed_phantom(store, j, "k-err", "error:KeyError")            # sweep
    _seed_phantom(store, j, "k-rej", "rejected:correlated_entry") # sweep
    _seed_phantom(store, j, "k-pending", "pending")               # in-flight
    _seed_phantom(store, j, "k-placed", "placed")                 # healthy
    _seed_phantom(store, j, "k-witho", "error:Timeout", with_order=True)

    rec = Reconciler(store, client=FakeReconHL(), journal_store=j)
    swept = rec._sweep_phantom_pendings(grace_seconds=0)
    assert swept == 2, f"expected 2 swept, got {swept}"

    still_open = _open_journal_keys(j)
    assert "k-err" not in still_open and "k-rej" not in still_open
    assert {"k-pending", "k-placed", "k-witho"} <= still_open

    # Stamped result carries the engine reason
    with j._conn() as c:
        res = c.execute("SELECT result FROM journal_entries "
                        "WHERE alert_dedup_key='k-err'").fetchone()["result"]
    assert res.startswith("Engine skipped: error:KeyError")


def test_phantom_sweep_respects_grace_window(tmp_path):
    """A just-claimed error row inside the grace window is left alone —
    don't race an attempt that might still be finishing its bookkeeping."""
    db = tmp_path / "recon.db"
    store = Store(db)
    j = _mk_journal(db)
    _seed_phantom(store, j, "k-fresh", "error:Timeout")
    rec = Reconciler(store, client=FakeReconHL(), journal_store=j)
    assert rec._sweep_phantom_pendings(grace_seconds=3600) == 0
    assert "k-fresh" in _open_journal_keys(j)


def test_engine_error_skip_reason_discriminator():
    """Pure-function contract for the receiver-side stamp on engine None."""
    import os
    os.environ.setdefault("TV_WEBHOOK_SECRET", "test")
    os.environ.setdefault("ADMIN_SECRET", "test")
    from webhook_receiver import _engine_error_skip_reason as f
    assert f(None) is None                                # never claimed
    assert f({"result": "pending"}) is None               # other call owns it
    assert f({"result": "placed"}) is None                # healthy
    assert f({"result": "rejected:correlated_entry"}) is None  # stamped by owner
    assert f({"result": "error:KeyError"}) == "Engine skipped: error:KeyError"


def test_phantom_sweep_closes_exchange_rejected_orders(tmp_path):
    """BTC-ghost second edition: order passed all gates, engine SENT it,
    HL refused synchronously ('Insufficient margin') → live_orders row
    status='rejected', journal Pending. Receiver declines (order-result
    path), reconciler only watches submitted/open/filled — so the sweep
    must own this class. A dedup_key with BOTH a rejected row and a
    later live row must NOT be swept (retry succeeded)."""
    db = tmp_path / "recon.db"
    store = Store(db)
    j = _mk_journal(db)

    def seed(dk, statuses, error_msg=None, oid=None):
        store.upsert_alert({
            "dedup_key": dk, "ts": datetime.now(timezone.utc).isoformat(),
            "timeframe": "15m", "channel": "strict",
            "symbol": "BTCUSDT", "side": "LONG", "grade": "B",
            "entry": 63318.0, "sl": 63000.0,
        })
        j.ensure_entry(dk, {"channel": "strict", "grade": "B"})
        store.claim_execution(dk, "live", "placed")
        for st in statuses:
            store.add_live_order({
                "alert_dedup_key": dk,
                "placed_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                "network": "mainnet", "symbol": "BTC", "side": "BUY",
                "order_type": "LIMIT", "qty": 0.01, "price": 63318.0,
                "sl": 63000.0, "tp1": 64000.0, "tp2": 64500.0, "tp3": 65000.0,
                "status": st, "error_msg": error_msg,
                "exchange_order_id": oid,
            })

    # The real case: single rejected row, HL margin refusal, no oid
    seed("k-hl-rej", ["rejected"],
         error_msg="Insufficient margin to place order. asset=0")
    # error row with no oid = also dead at placement
    seed("k-err-no-oid", ["error"], error_msg="timeout")
    # error row WITH an oid = ambiguous, reconciler territory — spare it
    seed("k-err-oid", ["error"], oid="oid-123")
    # rejected first, then successful retry row — spare it
    seed("k-retry-ok", ["rejected", "open"])

    rec = Reconciler(store, client=FakeReconHL(), journal_store=j)
    swept = rec._sweep_phantom_pendings(grace_seconds=0)
    assert swept == 2, f"expected 2 swept, got {swept}"

    still_open = _open_journal_keys(j)
    assert "k-hl-rej" not in still_open
    assert "k-err-no-oid" not in still_open
    assert {"k-err-oid", "k-retry-ok"} <= still_open

    with j._conn() as c:
        res = c.execute("SELECT result FROM journal_entries "
                        "WHERE alert_dedup_key='k-hl-rej'").fetchone()["result"]
    assert "order_rejected" in res and "Insufficient margin" in res


# ============================================================================
# Profit lock: SL → +level_r×R when mark reaches +trigger_r×R
# ============================================================================

class FakeReconHLProfitLock(FakeReconHLWithTriggers):
    """Adds a controllable mark price + open position for the lock tests."""
    def __init__(self, mark=50_000.0, szi=0.01):
        super().__init__()
        self.mark = mark
        self.positions = [{"coin": "BTC", "szi": szi}]

    async def get_mark_price(self, coin):
        return self.mark


def _seed_lock_alert(store, dk, side="LONG"):
    """entry 50k, SL 49.5k → R=500. tp_partial (1R) = 50.5k / 49.5k−500."""
    _mk_journal(store.db_path)  # JournalStore migrations own alerts.tp_partial
    sgn = 1 if side == "LONG" else -1
    store.upsert_alert({
        "dedup_key": dk, "ts": "2026-08-14T12:00:00+00:00",
        "timeframe": "1h", "channel": "strict",
        "symbol": "BTC", "side": side,
        "entry": 50_000.0, "sl": 50_000.0 - sgn * 500,
        "tp_partial": 50_000.0 + sgn * 500,
        "tp1": 50_000.0 + sgn * 1000, "tp2": 50_000.0 + sgn * 1500,
        "tp3": 50_000.0 + sgn * 2000,
        "source": "detector", "gated": 0,
    })


def _lock_cfg(store, trigger=1.25, level=0.75):
    store.update_engine_config(profit_lock_trigger_r=trigger,
                                profit_lock_level_r=level)


def _lock_row(store, dk, side="BUY", be_moved=0):
    oid = store.add_live_order({
        "alert_dedup_key": dk,
        "placed_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "network": "mainnet", "symbol": "BTC", "side": side,
        "order_type": "LIMIT", "qty": 0.01, "price": 50_000.0,
        "sl": 49_500.0, "tp1": 51_000.0, "tp2": 51_500.0, "tp3": 52_000.0,
        "status": "filled", "sl_oid": "sl-orig", "be_moved": be_moved,
    })
    with store._conn() as c:
        return dict(c.execute("SELECT * FROM live_orders WHERE id=?",
                              [oid]).fetchone())


@pytest.mark.asyncio
async def test_profit_lock_moves_sl_long(store):
    """LONG at 50k, R=500: mark 50_640 (+1.28R) ≥ trigger 1.25R →
    SL replaced at 50_375 (+0.75R); profit_locked + be_moved set."""
    _seed_lock_alert(store, "k-pl1")
    _lock_cfg(store)
    hl = FakeReconHLProfitLock(mark=50_640.0)
    rec = Reconciler(store, hl, journal_store=None)
    row = _lock_row(store, "k-pl1")
    await rec._maybe_profit_lock_sl(row, store.get_engine_config(), client=hl)
    assert hl.cancelled == ["sl-orig"]
    assert len(hl.placed_triggers) == 1
    t = hl.placed_triggers[0]
    assert t["tpsl"] == "sl" and abs(t["trigger_px"] - 50_375.0) < 1e-6
    assert t["close_side_is_buy"] is False  # closing a LONG = sell... BUY row → close sell
    with store._conn() as c:
        fresh = c.execute("SELECT profit_locked, be_moved, sl_oid FROM live_orders "
                          "WHERE alert_dedup_key='k-pl1'").fetchone()
    assert fresh["profit_locked"] == 1 and fresh["be_moved"] == 1
    assert fresh["sl_oid"] != "sl-orig"


@pytest.mark.asyncio
async def test_profit_lock_short_mirror(store):
    """SHORT at 50k, R=500: trigger px 49_375, lock px 49_625."""
    _seed_lock_alert(store, "k-pl2", side="SHORT")
    _lock_cfg(store)
    hl = FakeReconHLProfitLock(mark=49_300.0)  # beyond -1.25R
    rec = Reconciler(store, hl, journal_store=None)
    row = _lock_row(store, "k-pl2", side="SELL")
    await rec._maybe_profit_lock_sl(row, store.get_engine_config(), client=hl)
    assert len(hl.placed_triggers) == 1
    t = hl.placed_triggers[0]
    assert abs(t["trigger_px"] - 49_625.0) < 1e-6
    assert t["close_side_is_buy"] is True


@pytest.mark.asyncio
async def test_profit_lock_below_trigger_no_action(store):
    _seed_lock_alert(store, "k-pl3")
    _lock_cfg(store)
    hl = FakeReconHLProfitLock(mark=50_600.0)  # +1.2R < 1.25R trigger
    rec = Reconciler(store, hl, journal_store=None)
    row = _lock_row(store, "k-pl3")
    await rec._maybe_profit_lock_sl(row, store.get_engine_config(), client=hl)
    assert hl.cancelled == [] and hl.placed_triggers == []


@pytest.mark.asyncio
async def test_profit_lock_disabled_when_unset(store):
    _seed_lock_alert(store, "k-pl4")
    hl = FakeReconHLProfitLock(mark=51_000.0)
    rec = Reconciler(store, hl, journal_store=None)
    row = _lock_row(store, "k-pl4")
    await rec._maybe_profit_lock_sl(row, store.get_engine_config(), client=hl)
    assert hl.placed_triggers == []


@pytest.mark.asyncio
async def test_profit_lock_upgrades_after_be_move(store):
    """A row whose SL already sits at BE (be_moved=1 via the 1R trail)
    still upgrades to the +0.75R lock when the trigger is reached —
    the lock runs independently of be_moved."""
    _seed_lock_alert(store, "k-pl5")
    _lock_cfg(store)
    hl = FakeReconHLProfitLock(mark=50_700.0)
    rec = Reconciler(store, hl, journal_store=None)
    row = _lock_row(store, "k-pl5", be_moved=1)
    await rec._maybe_profit_lock_sl(row, store.get_engine_config(), client=hl)
    assert len(hl.placed_triggers) == 1
    assert abs(hl.placed_triggers[0]["trigger_px"] - 50_375.0) < 1e-6


@pytest.mark.asyncio
async def test_profit_lock_fires_once(store):
    """Second tick after a successful lock is a no-op (profit_locked)."""
    _seed_lock_alert(store, "k-pl6")
    _lock_cfg(store)
    hl = FakeReconHLProfitLock(mark=50_700.0)
    rec = Reconciler(store, hl, journal_store=None)
    row = _lock_row(store, "k-pl6")
    await rec._maybe_profit_lock_sl(row, store.get_engine_config(), client=hl)
    assert len(hl.placed_triggers) == 1
    # Simulate next tick with the refreshed row
    with store._conn() as c:
        row2 = dict(c.execute("SELECT * FROM live_orders "
                              "WHERE alert_dedup_key='k-pl6'").fetchone())
    await rec._maybe_profit_lock_sl(row2, store.get_engine_config(), client=hl)
    assert len(hl.placed_triggers) == 1


def test_profit_lock_config_pair_sanity(tmp_path):
    """level >= trigger must be refused; 0 clears to NULL."""
    s = Store(tmp_path / "cfg.db")
    with pytest.raises(ValueError):
        s.update_engine_config(profit_lock_trigger_r=1.0,
                                profit_lock_level_r=1.0)
    s.update_engine_config(profit_lock_trigger_r=1.25,
                            profit_lock_level_r=0.75)
    cfg = s.get_engine_config()
    assert cfg["profit_lock_trigger_r"] == 1.25
    assert cfg["profit_lock_level_r"] == 0.75
    s.update_engine_config(profit_lock_trigger_r=0, profit_lock_level_r=0)
    cfg = s.get_engine_config()
    assert cfg["profit_lock_trigger_r"] is None
    assert cfg["profit_lock_level_r"] is None


# ---------------------------- outage recovery ----------------------------

def test_reconciler_heartbeat_roundtrip(tmp_path):
    """Heartbeat stamps + reads through engine_state; reconcile_once
    stamps at tick start so every exit path counts."""
    import asyncio
    s = Store(tmp_path / "hb.db")
    assert s.get_reconciler_heartbeat() is None  # first boot: no stamp
    rec = Reconciler(s, client=FakeReconHL(), journal_store=None)
    asyncio.get_event_loop_policy().new_event_loop().run_until_complete(
        rec.reconcile_once())
    hb = s.get_reconciler_heartbeat()
    assert hb is not None and hb.startswith("20")


def test_outage_gap_minutes():
    """Pure decision input: None without a heartbeat (first deploy —
    nothing to recover against), minutes otherwise, robust to junk."""
    import os
    os.environ.setdefault("TV_WEBHOOK_SECRET", "test")
    os.environ.setdefault("ADMIN_SECRET", "test")
    from datetime import datetime, timezone, timedelta
    from webhook_receiver import _outage_gap_minutes as gap
    now = datetime(2026, 10, 24, 12, 0, tzinfo=timezone.utc)
    assert gap(None, now) is None
    assert gap("garbage", now) is None
    fresh = (now - timedelta(seconds=30)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    assert gap(fresh, now) < 1
    stale = (now - timedelta(hours=26)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    assert 1559 < gap(stale, now) < 1561


# ============================================================================
# Maker TPs: TP1/TP2 trigger → resting reduce-only limit conversion
# ============================================================================

class FakeReconHLMakerTps(FakeReconHLWithTriggers):
    """Tracks place_reduce_only_limit; failure modes switchable per test."""
    def __init__(self, szi=0.01):
        super().__init__()
        self.positions = [{"coin": "BTC", "szi": szi}]
        self.placed_limits: list[dict] = []
        self.fail_limit = False
        self.fail_trigger = False
        self.ack_cancel = True

    async def cancel_order(self, symbol, oid):
        self.cancelled.append(str(oid))
        return self.ack_cancel

    async def place_reduce_only_limit(self, *, coin, close_side_is_buy,
                                      qty, limit_px):
        from execution.models import OrderResult
        if self.fail_limit:
            return OrderResult(status="rejected", exchange_order_id=None,
                               error_msg="simulated reject")
        self.placed_limits.append({
            "coin": coin, "close_side_is_buy": close_side_is_buy,
            "qty": qty, "limit_px": limit_px})
        return OrderResult(status="open",
                           exchange_order_id=f"mk-{len(self.placed_limits)}")

    async def place_trigger_order(self, *, coin, close_side_is_buy, qty,
                                  trigger_px, tpsl, is_market=True):
        from execution.models import OrderResult
        if self.fail_trigger:
            return OrderResult(status="rejected", exchange_order_id=None,
                               error_msg="simulated trigger reject")
        return await super().place_trigger_order(
            coin=coin, close_side_is_buy=close_side_is_buy, qty=qty,
            trigger_px=trigger_px, tpsl=tpsl, is_market=is_market)


MAKER_OPEN_OIDS = {"sl-orig", "tp1-1", "tp2-1", "tp3-1"}


def _maker_row(store, dk, *, network="mainnet", tps_hit=0, side="BUY"):
    oid = store.add_live_order({
        "alert_dedup_key": dk,
        "placed_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "network": network, "symbol": "BTC", "side": side,
        "order_type": "LIMIT", "qty": 0.01, "price": 50_000.0,
        "sl": 49_500.0, "tp1": 51_000.0, "tp2": 51_500.0, "tp3": 52_000.0,
        "status": "filled", "sl_oid": "sl-orig",
        "tp1_oid": "tp1-1", "tp2_oid": "tp2-1", "tp3_oid": "tp3-1",
        "tps_hit": tps_hit,
    })
    with store._conn() as c:
        return dict(c.execute("SELECT * FROM live_orders WHERE id=?",
                              [oid]).fetchone())


def _maker_fresh(store, row_id):
    with store._conn() as c:
        return dict(c.execute("SELECT * FROM live_orders WHERE id=?",
                              [row_id]).fetchone())


@pytest.mark.asyncio
async def test_maker_tp_converts_both_legs_default_on(store):
    """No knob set (NULL) = ON: both triggers cancelled, maker limits
    rest at the alert's tp1/tp2 with the engine's 50/25 leg sizing."""
    _seed_lock_alert(store, "k-mk1")
    assert store.get_engine_config()["maker_tps"] is None  # default path
    hl = FakeReconHLMakerTps()
    rec = Reconciler(store, hl, journal_store=None)
    row = _maker_row(store, "k-mk1")
    await rec._maybe_convert_tps_to_maker(row, MAKER_OPEN_OIDS, 0.01, client=hl)
    assert hl.cancelled == ["tp1-1", "tp2-1"]
    assert [(l["qty"], l["limit_px"]) for l in hl.placed_limits] == [
        (0.005, 51_000.0), (0.0025, 51_500.0)]
    assert all(l["close_side_is_buy"] is False for l in hl.placed_limits)
    fresh = _maker_fresh(store, row["id"])
    assert fresh["tp1_oid"] == "mk-1" and fresh["tp2_oid"] == "mk-2"
    assert fresh["tps_maker"] == 3
    assert fresh["tp3_oid"] == "tp3-1"  # TP3 untouched (dust-sweeper trigger)
    assert fresh["sl_oid"] == "sl-orig"  # SL untouched


@pytest.mark.asyncio
async def test_maker_tp_short_close_side_is_buy(store):
    _seed_lock_alert(store, "k-mk-s", side="SHORT")
    hl = FakeReconHLMakerTps(szi=-0.01)
    rec = Reconciler(store, hl, journal_store=None)
    row = _maker_row(store, "k-mk-s", side="SELL")
    await rec._maybe_convert_tps_to_maker(row, MAKER_OPEN_OIDS, 0.01, client=hl)
    assert len(hl.placed_limits) == 2
    assert all(l["close_side_is_buy"] is True for l in hl.placed_limits)


@pytest.mark.asyncio
async def test_maker_tp_knob_off_is_noop(store):
    _seed_lock_alert(store, "k-mk2")
    store.update_engine_config(maker_tps=False)
    hl = FakeReconHLMakerTps()
    rec = Reconciler(store, hl, journal_store=None)
    row = _maker_row(store, "k-mk2")
    await rec._maybe_convert_tps_to_maker(row, MAKER_OPEN_OIDS, 0.01, client=hl)
    assert hl.cancelled == [] and hl.placed_limits == []


@pytest.mark.asyncio
async def test_maker_tp_idempotent_after_conversion(store):
    _seed_lock_alert(store, "k-mk3")
    hl = FakeReconHLMakerTps()
    rec = Reconciler(store, hl, journal_store=None)
    row = _maker_row(store, "k-mk3")
    await rec._maybe_convert_tps_to_maker(row, MAKER_OPEN_OIDS, 0.01, client=hl)
    fresh = _maker_fresh(store, row["id"])
    open2 = {"sl-orig", "mk-1", "mk-2", "tp3-1"}
    await rec._maybe_convert_tps_to_maker(fresh, open2, 0.01, client=hl)
    assert len(hl.cancelled) == 2 and len(hl.placed_limits) == 2  # no repeats


@pytest.mark.asyncio
async def test_maker_tp_skips_already_hit_leg(store):
    """tps_hit bit 0 set (TP1 filled) → only TP2 converts."""
    _seed_lock_alert(store, "k-mk4")
    hl = FakeReconHLMakerTps()
    rec = Reconciler(store, hl, journal_store=None)
    row = _maker_row(store, "k-mk4", tps_hit=1)
    await rec._maybe_convert_tps_to_maker(row, MAKER_OPEN_OIDS, 0.005, client=hl)
    assert hl.cancelled == ["tp2-1"]
    assert _maker_fresh(store, row["id"])["tps_maker"] == 2


@pytest.mark.asyncio
async def test_maker_tp_skips_leg_not_resting(store):
    """TP1 oid absent from the open book (fill in flight) → untouched;
    the fills observer owns it. TP2 still converts."""
    _seed_lock_alert(store, "k-mk5")
    hl = FakeReconHLMakerTps()
    rec = Reconciler(store, hl, journal_store=None)
    row = _maker_row(store, "k-mk5")
    await rec._maybe_convert_tps_to_maker(
        row, {"sl-orig", "tp2-1", "tp3-1"}, 0.01, client=hl)
    assert hl.cancelled == ["tp2-1"]
    fresh = _maker_fresh(store, row["id"])
    assert fresh["tp1_oid"] == "tp1-1" and fresh["tps_maker"] == 2


@pytest.mark.asyncio
async def test_maker_tp_unacked_cancel_aborts_leg(store):
    _seed_lock_alert(store, "k-mk6")
    hl = FakeReconHLMakerTps()
    hl.ack_cancel = False
    rec = Reconciler(store, hl, journal_store=None)
    row = _maker_row(store, "k-mk6")
    await rec._maybe_convert_tps_to_maker(row, MAKER_OPEN_OIDS, 0.01, client=hl)
    assert hl.placed_limits == []
    assert _maker_fresh(store, row["id"])["tps_maker"] == 0


@pytest.mark.asyncio
async def test_maker_tp_limit_failure_restores_trigger(store):
    """Limit rejected after an acked cancel → the ORIGINAL trigger form is
    re-placed (leg never lost), new trigger oid recorded, bit stays unset
    so next tick retries the conversion."""
    _seed_lock_alert(store, "k-mk7")
    hl = FakeReconHLMakerTps()
    hl.fail_limit = True
    rec = Reconciler(store, hl, journal_store=None)
    row = _maker_row(store, "k-mk7")
    await rec._maybe_convert_tps_to_maker(row, MAKER_OPEN_OIDS, 0.01, client=hl)
    assert [t["tpsl"] for t in hl.placed_triggers] == ["tp", "tp"]
    assert [t["trigger_px"] for t in hl.placed_triggers] == [51_000.0, 51_500.0]
    fresh = _maker_fresh(store, row["id"])
    assert fresh["tps_maker"] == 0
    assert fresh["tp1_oid"] == "new-tp-1" and fresh["tp2_oid"] == "new-tp-2"


@pytest.mark.asyncio
async def test_maker_tp_leg_lost_writes_critical_audit(store):
    """Limit AND restore both fail → critical maker_tp_leg_lost audit."""
    _seed_lock_alert(store, "k-mk8")
    hl = FakeReconHLMakerTps()
    hl.fail_limit = True
    hl.fail_trigger = True
    rec = Reconciler(store, hl, journal_store=None)
    row = _maker_row(store, "k-mk8")
    await rec._maybe_convert_tps_to_maker(row, MAKER_OPEN_OIDS, 0.01, client=hl)
    with store._conn() as c:
        audits = [dict(r) for r in c.execute(
            "SELECT * FROM admin_audit WHERE action='maker_tp_leg_lost'"
        ).fetchall()]
    assert len(audits) == 2 and all(a["result"] == "critical" for a in audits)


@pytest.mark.asyncio
async def test_maker_tp_respects_reduce_only_budget(store):
    """Partial fill: position only 0.004 — TP1's 0.005 resting limit would
    breach HL's reduce-only budget, so its trigger stays; TP2 (0.0025)
    fits and converts."""
    _seed_lock_alert(store, "k-mk9")
    hl = FakeReconHLMakerTps(szi=0.004)
    rec = Reconciler(store, hl, journal_store=None)
    row = _maker_row(store, "k-mk9")
    await rec._maybe_convert_tps_to_maker(row, MAKER_OPEN_OIDS, 0.004, client=hl)
    assert hl.cancelled == ["tp2-1"]
    fresh = _maker_fresh(store, row["id"])
    assert fresh["tp1_oid"] == "tp1-1" and fresh["tps_maker"] == 2


@pytest.mark.asyncio
async def test_maker_tp_paper_rows_never_convert(store):
    _seed_lock_alert(store, "k-mk10")
    hl = FakeReconHLMakerTps()
    rec = Reconciler(store, hl, journal_store=None)
    row = _maker_row(store, "k-mk10", network="paper")
    await rec._maybe_convert_tps_to_maker(row, MAKER_OPEN_OIDS, 0.01, client=hl)
    assert hl.cancelled == [] and hl.placed_limits == []


# ============================================================================
# Bracket integrity sweep: re-place missing/dead SL+TP legs
# ============================================================================

def _heal_row(store, dk, *, placed_ago=600, sl_oid="sl-1", tp1_oid="tp1-1",
              tp2_oid="tp2-1", tp3_oid="tp3-1", tps_hit=0, be_moved=0,
              profit_locked=0, network="mainnet", side="BUY"):
    placed = (datetime.now(timezone.utc)
              - timedelta(seconds=placed_ago)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    oid = store.add_live_order({
        "alert_dedup_key": dk, "placed_at": placed,
        "network": network, "symbol": "BTC", "side": side,
        "order_type": "LIMIT", "qty": 0.01, "price": 50_000.0,
        "avg_fill_price": 50_010.0,
        "sl": 49_500.0, "tp1": 51_000.0, "tp2": 51_500.0, "tp3": 52_000.0,
        "status": "filled", "sl_oid": sl_oid, "tp1_oid": tp1_oid,
        "tp2_oid": tp2_oid, "tp3_oid": tp3_oid, "tps_hit": tps_hit,
        "be_moved": be_moved, "profit_locked": profit_locked,
    })
    with store._conn() as c:
        return dict(c.execute("SELECT * FROM live_orders WHERE id=?",
                              [oid]).fetchone())


HEAL_ALL_RESTING = {"sl-1", "tp1-1", "tp2-1", "tp3-1"}


def _heal_audits(store, action="bracket_leg_healed"):
    with store._conn() as c:
        return [dict(r) for r in c.execute(
            "SELECT * FROM admin_audit WHERE action=?", [action]).fetchall()]


@pytest.mark.asyncio
async def test_heal_missing_sl_replaces_trigger_critical_audit(store):
    """SL oid dead (not resting, no fill) on a live position = NAKED —
    re-placed as sl trigger at the original price, critical audit."""
    _seed_lock_alert(store, "k-h1")
    hl = FakeReconHLMakerTps()
    rec = Reconciler(store, hl, journal_store=None)
    row = _heal_row(store, "k-h1")
    await rec._heal_missing_bracket_legs(
        row, {"tp1-1", "tp2-1", "tp3-1"}, 0.01, client=hl)
    assert [(t["tpsl"], t["trigger_px"], t["qty"]) for t in hl.placed_triggers] \
        == [("sl", 49_500.0, 0.01)]
    fresh = _maker_fresh(store, row["id"])
    assert fresh["sl_oid"] == "new-sl-1"
    audits = _heal_audits(store)
    assert len(audits) == 1 and audits[0]["result"] == "critical"


@pytest.mark.asyncio
async def test_heal_never_placed_tp_leg(store):
    """tp1_oid NULL on an old filled row (placement was rejected during
    the 429 storm — the SOL incident class) → tp trigger placed at the
    alert's tp1 with the 50% leg size."""
    _seed_lock_alert(store, "k-h2")
    hl = FakeReconHLMakerTps()
    rec = Reconciler(store, hl, journal_store=None)
    row = _heal_row(store, "k-h2", tp1_oid=None)
    await rec._heal_missing_bracket_legs(
        row, {"sl-1", "tp2-1", "tp3-1"}, 0.01, client=hl)
    assert [(t["tpsl"], t["trigger_px"], t["qty"]) for t in hl.placed_triggers] \
        == [("tp", 51_000.0, 0.005)]
    assert _maker_fresh(store, row["id"])["tp1_oid"] == "new-tp-1"


@pytest.mark.asyncio
async def test_heal_skips_leg_that_actually_filled(store):
    """TP1 oid left the book but user_fills shows it FILLED → never
    re-placed (tps_hit/close bookkeeping own it)."""
    _seed_lock_alert(store, "k-h3")
    hl = FakeReconHLMakerTps()
    hl.user_fills = [{"oid": "tp1-1", "sz": 0.005, "px": 51_000.0}]
    rec = Reconciler(store, hl, journal_store=None)
    row = _heal_row(store, "k-h3")
    await rec._heal_missing_bracket_legs(
        row, {"sl-1", "tp2-1", "tp3-1"}, 0.005, client=hl)
    assert hl.placed_triggers == []


@pytest.mark.asyncio
async def test_heal_aborts_when_fills_query_fails(store):
    """Never re-place blind: fills verification error = no action."""
    _seed_lock_alert(store, "k-h4")
    hl = FakeReconHLMakerTps()
    async def boom(oids, since_ms):
        raise RuntimeError("HL down")
    hl.get_fills_for_oids = boom
    rec = Reconciler(store, hl, journal_store=None)
    row = _heal_row(store, "k-h4")
    await rec._heal_missing_bracket_legs(row, {"tp1-1", "tp2-1", "tp3-1"},
                                         0.01, client=hl)
    assert hl.placed_triggers == []


@pytest.mark.asyncio
async def test_heal_respects_min_age(store):
    """A 60s-old row is never healed — the engine may still be placing
    its brackets (persist-then-place window)."""
    _seed_lock_alert(store, "k-h5")
    hl = FakeReconHLMakerTps()
    rec = Reconciler(store, hl, journal_store=None)
    row = _heal_row(store, "k-h5", placed_ago=60, tp1_oid=None, sl_oid=None)
    await rec._heal_missing_bracket_legs(row, set(), 0.01, client=hl)
    assert hl.placed_triggers == []


@pytest.mark.asyncio
async def test_heal_knob_off_is_noop(store):
    _seed_lock_alert(store, "k-h6")
    store.update_engine_config(bracket_heal=False)
    hl = FakeReconHLMakerTps()
    rec = Reconciler(store, hl, journal_store=None)
    row = _heal_row(store, "k-h6", sl_oid=None)
    await rec._heal_missing_bracket_legs(row, {"tp1-1", "tp2-1", "tp3-1"},
                                         0.01, client=hl)
    assert hl.placed_triggers == []


@pytest.mark.asyncio
async def test_heal_be_moved_sl_lands_at_entry(store):
    """A BE-moved row whose SL died is healed at the fill price, not the
    original (lower) SL."""
    _seed_lock_alert(store, "k-h7")
    hl = FakeReconHLMakerTps()
    rec = Reconciler(store, hl, journal_store=None)
    row = _heal_row(store, "k-h7", be_moved=1)
    await rec._heal_missing_bracket_legs(
        row, {"tp1-1", "tp2-1", "tp3-1"}, 0.01, client=hl)
    assert hl.placed_triggers[0]["trigger_px"] == 50_010.0  # avg_fill_price


@pytest.mark.asyncio
async def test_heal_profit_locked_sl_lands_at_lock_level(store):
    """Profit-locked row (lock 0.75R, R=500 from the alert) heals the SL
    at entry + 375 = 50_375."""
    _seed_lock_alert(store, "k-h8")
    _lock_cfg(store)  # trigger 1.25 / level 0.75
    hl = FakeReconHLMakerTps()
    rec = Reconciler(store, hl, journal_store=None)
    row = _heal_row(store, "k-h8", be_moved=1, profit_locked=1)
    await rec._heal_missing_bracket_legs(
        row, {"tp1-1", "tp2-1", "tp3-1"}, 0.01, client=hl)
    assert hl.placed_triggers[0]["trigger_px"] == 50_375.0


@pytest.mark.asyncio
async def test_heal_healthy_bracket_is_noop(store):
    _seed_lock_alert(store, "k-h9")
    hl = FakeReconHLMakerTps()
    rec = Reconciler(store, hl, journal_store=None)
    row = _heal_row(store, "k-h9")
    await rec._heal_missing_bracket_legs(row, HEAL_ALL_RESTING, 0.01, client=hl)
    assert hl.placed_triggers == [] and _heal_audits(store) == []


@pytest.mark.asyncio
async def test_heal_clears_maker_bit_for_requeue(store):
    """A maker-converted TP2 that died is healed as a trigger AND its
    tps_maker bit cleared so the converter re-upgrades it next tick."""
    _seed_lock_alert(store, "k-h10")
    hl = FakeReconHLMakerTps()
    rec = Reconciler(store, hl, journal_store=None)
    row = _heal_row(store, "k-h10")
    store.update_live_order(row["id"], tps_maker=3)
    row["tps_maker"] = 3
    await rec._heal_missing_bracket_legs(
        row, {"sl-1", "tp1-1", "tp3-1"}, 0.01, client=hl)
    fresh = _maker_fresh(store, row["id"])
    assert fresh["tp2_oid"] == "new-tp-1"
    assert fresh["tps_maker"] == 1  # bit 1 (TP2) cleared, bit 0 kept


@pytest.mark.asyncio
async def test_heal_failed_placement_writes_critical_audit(store):
    _seed_lock_alert(store, "k-h11")
    hl = FakeReconHLMakerTps()
    hl.fail_trigger = True
    rec = Reconciler(store, hl, journal_store=None)
    row = _heal_row(store, "k-h11")
    await rec._heal_missing_bracket_legs(
        row, {"tp1-1", "tp2-1", "tp3-1"}, 0.01, client=hl)
    fails = _heal_audits(store, "bracket_heal_failed")
    assert len(fails) == 1 and fails[0]["result"] == "critical"
    assert _maker_fresh(store, row["id"])["sl_oid"] == "sl-1"  # unchanged


# ============================================================================
# R math: BE exits must count in the risk denominator (dir classification)
# ============================================================================

def _r_from_fills(store, dk, fills):
    row = _maker_row(store, dk)
    return Reconciler._compute_outcome_from_hl_fills(row, fills)


@pytest.mark.asyncio
async def test_r_not_inflated_by_breakeven_exit(store):
    """Regression for the Nov 2026 'R's don't make sense' report: LONG
    0.01 BTC, entry 50k, SL 49.5k (dollar_risk $5). TP1 banks 50% at 51k
    (+$5), the runner exits at BREAKEVEN — closedPnl exactly 0. The old
    closedPnl!=0 heuristic counted the BE fill as an OPENING fill,
    halving the denominator: R showed ~+1.9R while the $ column showed
    ~1R's worth. With dir-based classification the blended truth wins."""
    _seed_lock_alert(store, "k-r1")
    fills = [
        {"oid": "e-1", "dir": "Open Long", "sz": 0.01, "px": 50_000.0,
         "fee": 0.05, "closedPnl": 0.0},
        {"oid": "tp1-1", "dir": "Close Long", "sz": 0.005, "px": 51_000.0,
         "fee": 0.03, "closedPnl": 5.0},
        {"oid": "sl-2", "dir": "Close Long", "sz": 0.005, "px": 50_000.0,
         "fee": 0.03, "closedPnl": 0.0},   # the BE exit — EXACT zero
    ]
    result, r, qty, net = _r_from_fills(store, "k-r1", fills)
    assert result == "WIN"
    # closing_qty = 0.01 → dollar_risk $5 → (5 - 0.11)/5 ≈ 0.978R
    assert r == pytest.approx(0.978, abs=0.01)
    assert r < 1.2, f"BE leg excluded from denominator again: {r}"
    assert net == pytest.approx(4.89, abs=0.01)
    assert qty == pytest.approx(0.01)


@pytest.mark.asyncio
async def test_r_full_breakeven_exit_classifies_breakeven(store):
    """Entire position exits at exact BE: previously closing_qty stayed 0
    and the trade came back UNKNOWN; with dir it is a BREAKEVEN with the
    fee drag as its (tiny negative) R."""
    _seed_lock_alert(store, "k-r2")
    fills = [
        {"oid": "e-1", "dir": "Open Long", "sz": 0.01, "px": 50_000.0,
         "fee": 0.05, "closedPnl": 0.0},
        {"oid": "sl-2", "dir": "Close Long", "sz": 0.01, "px": 50_000.0,
         "fee": 0.05, "closedPnl": 0.0},
    ]
    result, r, qty, net = _r_from_fills(store, "k-r2", fills)
    assert result == "BREAKEVEN"
    assert r == pytest.approx(-0.02, abs=0.005)  # -fees/risk only
    assert net == pytest.approx(-0.10, abs=0.001)


@pytest.mark.asyncio
async def test_r_legacy_fills_without_dir_unchanged(store):
    """Fills lacking 'dir' (old fakes, unusual shapes) keep the legacy
    closedPnl heuristic: a plain TP1+TP2+TP3 full exit still computes."""
    _seed_lock_alert(store, "k-r3")
    fills = [
        {"oid": "e-1", "sz": 0.01, "px": 50_000.0, "fee": 0.05, "closedPnl": 0.0},
        {"oid": "tp1-1", "sz": 0.005, "px": 51_000.0, "fee": 0.03, "closedPnl": 5.0},
        {"oid": "tp2-1", "sz": 0.0025, "px": 51_500.0, "fee": 0.02, "closedPnl": 3.75},
        {"oid": "tp3-1", "sz": 0.0025, "px": 52_000.0, "fee": 0.02, "closedPnl": 5.0},
    ]
    result, r, qty, net = _r_from_fills(store, "k-r3", fills)
    assert result == "WIN"
    # closing 0.01 → risk $5 → (13.75 - 0.12)/5 = 2.726R
    assert r == pytest.approx(2.726, abs=0.01)


def test_phantom_sweep_closes_cleanup_cancelled_orders(tmp_path):
    """Third edition (AVAX 2026-11-02): a bracket leg timed out, the
    engine's cleanup cancelled the entry and stamped the live row
    'cancelled' DIRECTLY — bypassing the reconciler transition that
    normally closes the journal. The sweep must treat cleanup-cancelled
    rows as dead-at-placement, while sparing a dedup_key whose retry
    produced a live row."""
    db = tmp_path / "recon.db"
    store = Store(db)
    j = _mk_journal(db)

    def seed(dk, statuses, oid=None):
        store.upsert_alert({
            "dedup_key": dk, "ts": datetime.now(timezone.utc).isoformat(),
            "timeframe": "4h", "channel": "strict",
            "symbol": "AVAXUSDT", "side": "SHORT", "grade": "B",
            "entry": 8.7108, "sl": 8.9000,
        })
        j.ensure_entry(dk, {"channel": "strict", "grade": "B"})
        store.claim_execution(dk, "live", "placed")
        for st in statuses:
            store.add_live_order({
                "alert_dedup_key": dk,
                "placed_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                "network": "mainnet", "symbol": "AVAX", "side": "SELL",
                "order_type": "LIMIT", "qty": 9.0, "price": 8.7108,
                "sl": 8.9, "tp1": 8.33, "tp2": 8.14, "tp3": 7.95,
                "status": st,
                "error_msg": "tp1 placement error: TimeoutError: ",
                "exchange_order_id": oid,
            })

    # The AVAX shape: entry had an oid, cleanup cancelled it.
    seed("k-cleanup-cxl", ["cancelled"], oid="592768799169")
    # cancelled first, then a successful retry — spare it.
    seed("k-cxl-retry", ["cancelled", "open"], oid="x-1")

    rec = Reconciler(store, client=FakeReconHL(), journal_store=j)
    swept = rec._sweep_phantom_pendings(grace_seconds=0)
    assert swept == 1, f"expected 1 swept, got {swept}"
    still_open = _open_journal_keys(j)
    assert "k-cleanup-cxl" not in still_open
    assert "k-cxl-retry" in still_open
