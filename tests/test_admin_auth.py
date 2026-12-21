"""Phase A: regression tests for the admin-auth surface. These are
security-critical — a regression here is the difference between 'kill switch
needs the right header' and 'anyone on the internet can change trading mode'.

Strategy: exercise the FastAPI app end-to-end with a real TestClient against
each migrated endpoint:
  * no header        -> 401 (or 503 if ADMIN_SECRET unset)
  * wrong header     -> 401
  * URL ?secret=...  -> 401  (proves header-only enforcement)
  * correct header   -> 200

Also exercises the Store.engine_state + Store.admin_audit helpers directly,
since those back the kill switch and audit trail.
"""
from __future__ import annotations

import importlib
import os
import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient


GOOD_TV = "tv-secret-test-only"
GOOD_ADMIN = "admin-secret-test-only"


@pytest.fixture
def app(tmp_path, monkeypatch):
    """Reload webhook_receiver under the test secrets + an isolated LOG_DIR
    so the suite never touches a real dashboard.db."""
    monkeypatch.setenv("TV_WEBHOOK_SECRET", GOOD_TV)
    monkeypatch.setenv("ADMIN_SECRET", GOOD_ADMIN)
    monkeypatch.setenv("LOG_DIR", str(tmp_path))
    monkeypatch.setenv("DETECTOR_ENABLED", "false")
    monkeypatch.setenv("WS_ENABLED", "false")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "")
    # Force a fresh module so module-level config (TV_SECRET, ADMIN_SECRET,
    # LOG_DIR, dashboard_store) re-reads the new env.
    for mod in ("webhook_receiver", "dashboard", "journal"):
        sys.modules.pop(mod, None)
    wr = importlib.import_module("webhook_receiver")
    return wr.app, wr


# ===================== module-level startup assertion =====================

def test_refuses_to_boot_with_default_secret(monkeypatch):
    """The 'change-me' default is a footgun — if TV_WEBHOOK_SECRET ever boots
    that way in prod, every dashboard URL is publicly accessible. The module
    must refuse to import."""
    monkeypatch.setenv("TV_WEBHOOK_SECRET", "change-me")
    monkeypatch.setenv("ADMIN_SECRET", GOOD_ADMIN)
    monkeypatch.setenv("DETECTOR_ENABLED", "false")
    for mod in ("webhook_receiver", "dashboard", "journal"):
        sys.modules.pop(mod, None)
    with pytest.raises(RuntimeError, match="TV_WEBHOOK_SECRET"):
        importlib.import_module("webhook_receiver")


# ===================== require_admin dependency =====================

ADMIN_GET = "/admin/engine"


def test_admin_get_rejects_no_header(app):
    client = TestClient(app[0])
    r = client.get(ADMIN_GET)
    assert r.status_code == 401
    assert "X-Admin-Secret" in r.json()["detail"]


def test_admin_get_rejects_wrong_header(app):
    client = TestClient(app[0])
    r = client.get(ADMIN_GET, headers={"X-Admin-Secret": "nope"})
    assert r.status_code == 401


def test_admin_get_rejects_secret_in_url_query(app):
    """Regression guard: the ADMIN_SECRET must NEVER be honored from URL query
    params, even if the user (or a misconfigured client) tries to pass it that
    way. Passing it via ?secret= or ?admin_secret= would leak it to browser
    history, referer headers, and proxy logs."""
    client = TestClient(app[0])
    r = client.get(f"{ADMIN_GET}?secret={GOOD_ADMIN}")
    assert r.status_code == 401
    r = client.get(f"{ADMIN_GET}?admin_secret={GOOD_ADMIN}")
    assert r.status_code == 401


def test_admin_get_accepts_correct_header(app):
    client = TestClient(app[0])
    r = client.get(ADMIN_GET, headers={"X-Admin-Secret": GOOD_ADMIN})
    assert r.status_code == 200
    assert r.json()["mode"] == "off"   # default on fresh DB


def test_admin_disabled_when_secret_unset(tmp_path, monkeypatch):
    """ADMIN_SECRET=='' -> 503 (admin endpoints disabled), distinct from 401
    so a misconfigured deploy is obvious rather than indistinguishable from
    a bad password attempt."""
    monkeypatch.setenv("TV_WEBHOOK_SECRET", GOOD_TV)
    monkeypatch.setenv("ADMIN_SECRET", "")
    monkeypatch.setenv("LOG_DIR", str(tmp_path))
    monkeypatch.setenv("DETECTOR_ENABLED", "false")
    for mod in ("webhook_receiver", "dashboard", "journal"):
        sys.modules.pop(mod, None)
    wr = importlib.import_module("webhook_receiver")
    client = TestClient(wr.app)
    r = client.get(ADMIN_GET, headers={"X-Admin-Secret": "anything"})
    assert r.status_code == 503
    assert "ADMIN_SECRET" in r.json()["detail"]


# ===================== previously-unauthed endpoints =====================

def test_loss_now_requires_admin_auth(app):
    """Regression guard: /loss was unauthed pre-Phase-A. It must now reject
    anonymous requests — a stranger bumping the daily-loss counter mutes the
    bot, and once trading lands, would halt execution."""
    client = TestClient(app[0])
    r = client.post("/loss")
    assert r.status_code == 401


def test_reset_now_requires_admin_auth(app):
    client = TestClient(app[0])
    r = client.post("/reset")
    assert r.status_code == 401


def test_loss_accepts_admin_header(app):
    client = TestClient(app[0])
    r = client.post("/loss", headers={"X-Admin-Secret": GOOD_ADMIN})
    assert r.status_code == 200


# ===================== engine mode transitions =====================

def test_engine_mode_change_persists(app):
    client = TestClient(app[0])
    H = {"X-Admin-Secret": GOOD_ADMIN}
    # initial
    assert client.get("/admin/engine", headers=H).json()["mode"] == "off"
    # transition to paper
    r = client.post("/admin/engine", headers=H, json={"mode": "paper"})
    assert r.status_code == 200
    assert r.json()["after"]["mode"] == "paper"
    # confirm persisted via GET
    assert client.get("/admin/engine", headers=H).json()["mode"] == "paper"


def test_engine_mode_rejects_invalid_value(app):
    client = TestClient(app[0])
    H = {"X-Admin-Secret": GOOD_ADMIN}
    r = client.post("/admin/engine", headers=H, json={"mode": "yolo"})
    assert r.status_code == 400


def test_engine_mode_change_is_audited(app):
    client = TestClient(app[0])
    H = {"X-Admin-Secret": GOOD_ADMIN}
    client.post("/admin/engine", headers=H, json={"mode": "paper"})
    r = client.get("/admin/audit", headers=H)
    assert r.status_code == 200
    actions = [e["action"] for e in r.json()["audit"]]
    assert "engine_mode_change" in actions


# ===================== Store helpers (direct) =====================

def test_store_engine_mode_defaults_to_off(tmp_path):
    """Fresh DB must report 'off' — trading never starts itself."""
    from dashboard import Store
    s = Store(tmp_path / "db.sqlite")
    assert s.get_engine_mode()["mode"] == "off"


def test_store_set_engine_mode_rejects_unknown(tmp_path):
    from dashboard import Store
    s = Store(tmp_path / "db.sqlite")
    with pytest.raises(ValueError):
        s.set_engine_mode("rogue", actor_ip="1.2.3.4")


# ===================== smoke test endpoint =====================
# These need lifespan to run so app.state.engine is set — use TestClient
# as a context manager (the other admin tests don't need this because
# they only touch endpoints that don't read app.state).

def test_smoke_test_requires_engine_not_off(app):
    """Smoke test is meaningless when engine is off — process_setup
    would just no-op. Endpoint refuses with a clear message."""
    with TestClient(app[0]) as client:
        H = {"X-Admin-Secret": GOOD_ADMIN}
        # default state is off
        r = client.post("/admin/smoke_test", headers=H, json={})
        assert r.status_code == 400
        assert "off" in r.json()["detail"].lower()


def test_smoke_test_paper_mode_uses_fallback_mark(app):
    """In paper mode (no HL client), the endpoint uses a $50k BTC fallback
    so the smoke test still drives the engine end-to-end."""
    with TestClient(app[0]) as client:
        H = {"X-Admin-Secret": GOOD_ADMIN}
        client.post("/admin/engine", headers=H, json={"mode": "paper"})
        # Smoke test passes the strategy gate by using the first enabled
        # strategy, so we need at least one enabled.
        client.post("/admin/engine/config", headers=H,
                     json={"allowed_strategies": ["5m:strict"]})
        r = client.post("/admin/smoke_test", headers=H, json={"symbol": "BTC", "side": "LONG"})
        assert r.status_code == 200, r.json()
        body = r.json()
        assert body["mark"] == 50000.0
        # LONG: entry should be below mark
        assert body["params"]["entry"] < body["mark"]
        # SL below entry, TPs above (LONG bracket)
        assert body["params"]["sl"] < body["params"]["entry"]
        assert body["params"]["tp1"] > body["params"]["entry"]


def test_smoke_test_audited(app):
    with TestClient(app[0]) as client:
        H = {"X-Admin-Secret": GOOD_ADMIN}
        client.post("/admin/engine", headers=H, json={"mode": "paper"})
        client.post("/admin/engine/config", headers=H,
                     json={"allowed_strategies": ["5m:strict"]})
        client.post("/admin/smoke_test", headers=H, json={"side": "SHORT"})
        audit = client.get("/admin/audit", headers=H).json()["audit"]
        assert any(a["action"] == "smoke_test" for a in audit)


def test_smoke_test_refuses_when_no_strategies_enabled(app):
    """Smoke test would just hit no_strategies_enabled — better to refuse
    at the endpoint with a clear hint than punt to the engine."""
    with TestClient(app[0]) as client:
        H = {"X-Admin-Secret": GOOD_ADMIN}
        client.post("/admin/engine", headers=H, json={"mode": "paper"})
        r = client.post("/admin/smoke_test", headers=H, json={"side": "LONG"})
        assert r.status_code == 400
        assert "strateg" in r.json()["detail"].lower()


# ===================== sub-accounts (Phase B6) =====================

def test_sub_account_add_and_list(tmp_path):
    """Add a sub-account with an agent key, then list — the key should
    be encrypted at rest (not returned by list_sub_accounts)."""
    from dashboard import Store
    s = Store(tmp_path / "db.sqlite")
    sub_id = s.add_sub_account(
        name="trade-slot-1",
        address="0xABCDEF0123456789abcdef0123456789abcdef01",
        agent_key="0xdeadbeef" * 8,
        admin_secret=GOOD_ADMIN,
    )
    assert sub_id > 0
    subs = s.list_sub_accounts()
    assert len(subs) == 1
    assert subs[0]["name"] == "trade-slot-1"
    assert subs[0]["address"] == "0xabcdef0123456789abcdef0123456789abcdef01"
    # Public list never returns the agent key, just a presence flag.
    assert "agent_key" not in subs[0]
    assert "agent_key_encrypted" not in subs[0]
    assert subs[0]["has_agent_key"] == 1


def test_sub_account_agent_key_roundtrips(tmp_path):
    """add + get_sub_account_agent_key returns the original key when
    decrypted with the same admin_secret."""
    from dashboard import Store
    s = Store(tmp_path / "db.sqlite")
    original = "0x" + "ab" * 32
    sub_id = s.add_sub_account(
        name="s1", address="0x" + "1" * 40,
        agent_key=original, admin_secret=GOOD_ADMIN,
    )
    decrypted = s.get_sub_account_agent_key(sub_id, GOOD_ADMIN)
    assert decrypted == original


def test_sub_account_decrypt_fails_with_wrong_secret(tmp_path):
    """Rotating ADMIN_SECRET invalidates the stored agent keys —
    decrypt returns None rather than raising."""
    from dashboard import Store
    s = Store(tmp_path / "db.sqlite")
    sub_id = s.add_sub_account(
        name="s2", address="0x" + "2" * 40,
        agent_key="0xfoo", admin_secret=GOOD_ADMIN,
    )
    assert s.get_sub_account_agent_key(sub_id, "different-secret") is None


def test_sub_account_no_agent_key_returns_none(tmp_path):
    """Sub-accounts without an own agent key (use master) return None
    on decrypt — that's the signal to the engine to use master.agent."""
    from dashboard import Store
    s = Store(tmp_path / "db.sqlite")
    sub_id = s.add_sub_account(
        name="s3", address="0x" + "3" * 40,
        agent_key=None, admin_secret=GOOD_ADMIN,
    )
    assert s.get_sub_account_agent_key(sub_id, GOOD_ADMIN) is None
    subs = s.list_sub_accounts()
    assert subs[0]["has_agent_key"] == 0


def test_sub_account_update_clears_agent_key(tmp_path):
    """Pass agent_key='' to update_sub_account to revert to using
    the master agent."""
    from dashboard import Store
    s = Store(tmp_path / "db.sqlite")
    sub_id = s.add_sub_account(
        name="s4", address="0x" + "4" * 40,
        agent_key="0xfoo", admin_secret=GOOD_ADMIN,
    )
    s.update_sub_account(sub_id, admin_secret=GOOD_ADMIN, agent_key="")
    assert s.get_sub_account_agent_key(sub_id, GOOD_ADMIN) is None


def test_sub_account_validation_address_required(tmp_path):
    """Address must look like 0xXXX — basic sanity check."""
    from dashboard import Store
    s = Store(tmp_path / "db.sqlite")
    with pytest.raises(ValueError):
        s.add_sub_account(name="bad", address="not-hex",
                           agent_key=None, admin_secret=GOOD_ADMIN)


def test_sub_account_delete(tmp_path):
    from dashboard import Store
    s = Store(tmp_path / "db.sqlite")
    sub_id = s.add_sub_account(
        name="s5", address="0x" + "5" * 40,
        agent_key=None, admin_secret=GOOD_ADMIN,
    )
    assert len(s.list_sub_accounts()) == 1
    assert s.delete_sub_account(sub_id) is True
    assert len(s.list_sub_accounts()) == 0


def test_list_open_trades_excludes_engine_managed(tmp_path):
    """Regression: TradeMonitor was closing trades via candle-touch even
    when the engine's limit never filled, producing phantom wins/losses.
    Fix: journal_store.list_open_trades excludes alerts with an active
    engine live_orders row (submitted/open/filled). Those are managed
    by the reconciler, not the candle monitor."""
    from dashboard import Store
    from journal import JournalStore
    s = Store(tmp_path / "db.sqlite")
    j = JournalStore(tmp_path / "db.sqlite")
    s.upsert_alert({
        "dedup_key": "k-unfilled", "ts": "2026-05-22T12:00:00Z",
        "timeframe": "15m", "channel": "strict",
        "symbol": "BTC", "side": "LONG",
        "entry": 50_000.0, "sl": 49_500.0,
        "tp1": 51_000.0, "tp2": 51_500.0, "tp3": 52_000.0,
        "source": "detector", "gated": 0,
    })
    j.ensure_entry("k-unfilled", {
        "channel": "strict", "grade": "A+",
    })
    # An engine limit was placed but never filled (status='open').
    s.add_live_order({
        "alert_dedup_key": "k-unfilled",
        "placed_at": "2026-05-22T12:00:00Z",
        "network": "mainnet", "symbol": "BTC",
        "side": "BUY", "order_type": "LIMIT",
        "qty": 0.01, "price": 49_000.0,  # below current mark, waiting
        "sl": 49_500, "tp1": 51_000, "tp2": 51_500, "tp3": 52_000,
        "exchange_order_id": "entry-x",
        "status": "open",
    })
    # TradeMonitor would have seen this in list_open_trades before — fixed.
    opens = j.list_open_trades()
    assert len(opens) == 0, "engine-managed alerts should be hidden from monitor"


def test_list_open_trades_includes_paper_trades(tmp_path):
    """If there's NO live_orders row, the alert is paper-tracker mode
    and TradeMonitor should still process it."""
    from dashboard import Store
    from journal import JournalStore
    s = Store(tmp_path / "db.sqlite")
    j = JournalStore(tmp_path / "db.sqlite")
    s.upsert_alert({
        "dedup_key": "k-paper", "ts": "2026-05-22T12:00:00Z",
        "timeframe": "15m", "channel": "strict",
        "symbol": "BTC", "side": "LONG",
        "entry": 50_000.0, "sl": 49_500.0,
        "tp1": 51_000.0, "tp2": 51_500.0, "tp3": 52_000.0,
        "source": "detector", "gated": 0,
    })
    j.ensure_entry("k-paper", {"channel": "strict", "grade": "A+"})
    # No live_orders row — pure paper tracker.
    opens = j.list_open_trades()
    assert len(opens) == 1


def test_list_open_trades_includes_engine_terminated(tmp_path):
    """If the engine live_orders is in a terminal state (closed/cancelled/
    rejected/error), TradeMonitor doesn't need to ignore the journal —
    the engine is done with it. (Edge case; usually the journal is also
    closed in those cases.)"""
    from dashboard import Store
    from journal import JournalStore
    s = Store(tmp_path / "db.sqlite")
    j = JournalStore(tmp_path / "db.sqlite")
    s.upsert_alert({
        "dedup_key": "k-term", "ts": "2026-05-22T12:00:00Z",
        "timeframe": "15m", "channel": "strict",
        "symbol": "BTC", "side": "LONG",
        "entry": 50_000.0, "sl": 49_500.0,
        "tp1": 51_000.0, "tp2": 51_500.0, "tp3": 52_000.0,
        "source": "detector", "gated": 0,
    })
    j.ensure_entry("k-term", {"channel": "strict", "grade": "A+"})
    s.add_live_order({
        "alert_dedup_key": "k-term",
        "placed_at": "2026-05-22T12:00:00Z",
        "network": "mainnet", "symbol": "BTC",
        "side": "BUY", "order_type": "LIMIT",
        "qty": 0.01, "price": 49_000.0,
        "sl": 49_500, "tp1": 51_000, "tp2": 51_500, "tp3": 52_000,
        "exchange_order_id": "entry-y",
        "status": "cancelled",  # engine done
    })
    opens = j.list_open_trades()
    assert len(opens) == 1


def test_realized_pnl_summary_engine_only(tmp_path):
    """Compute realized $ from engine trades: r_realized × notional ×
    stop_distance_pct. Post-B9: reads from journal_entries with
    result_source filter, not trades table directly."""
    from dashboard import Store
    from journal import JournalStore
    from datetime import datetime, timezone, timedelta
    db = tmp_path / "db.sqlite"
    s = Store(db)
    j = JournalStore(db)
    # Seed an alert + journal_entries close via reconciler path.
    s.upsert_alert({
        "dedup_key": "k1", "ts": "2026-05-22T12:00:00Z",
        "timeframe": "15m", "channel": "strict",
        "symbol": "BTC", "side": "LONG",
        "entry": 50000.0, "sl": 49500.0,  # stop_dist = $500 = 1%
    })
    j.ensure_entry("k1", {"channel": "strict", "grade": "A+"})
    j.close_trade(
        dedup_key="k1", result="WIN", r_realized=2.0,
        close_price=51000.0,
        close_ts=datetime(2026, 5, 22, 13, tzinfo=timezone.utc),
        size_usd=10_000.0, result_source="reconciler",
    )
    # Realized $ = 2.0 (R) × 10000 (notional) × |50000-49500|/50000 (1%) = $200
    summary = s.realized_pnl_summary(datetime(2026, 5, 1, tzinfo=timezone.utc))
    assert summary["totals"]["trades"] == 1
    assert abs(summary["totals"]["realized_usd"] - 200) < 0.5
    assert summary["totals"]["win_rate"] == 1.0
    assert len(summary["by_symbol"]) == 1
    assert summary["by_symbol"][0]["symbol"] == "BTC"


def test_net_pnl_usd_overrides_derived_realized_usd(tmp_path):
    """Regression: trades with no SL on file (imports, manual closes)
    used to contribute $0 to realized_usd even when HL had the actual
    closedPnl, because the math relied on ABS(entry - sl). With the
    net_pnl_usd column populated by the reconciler from HL fills,
    Performance should use that authoritative number instead."""
    from dashboard import Store
    from journal import JournalStore
    from datetime import datetime, timezone
    db = tmp_path / "db.sqlite"
    s = Store(db)
    j = JournalStore(db)
    # Seed an SL-less alert (mimics an imported position)
    s.upsert_alert({
        "dedup_key": "k-no-sl", "ts": "2026-05-22T12:00:00Z",
        "timeframe": "5m", "channel": "imported",
        "symbol": "ETH", "side": "LONG",
        "entry": 1988.2, "sl": None,  # no SL → derived $ math returns 0
    })
    j.ensure_entry("k-no-sl", {"channel": "strict", "grade": ""})
    # Close with net_pnl_usd populated by reconciler from HL fills
    j.close_trade(
        dedup_key="k-no-sl", result="WIN", r_realized=0.0,  # no R denom
        close_price=2005.4,
        close_ts=datetime(2026, 5, 22, 13, tzinfo=timezone.utc),
        size_usd=680.0, result_source="reconciler",
        net_pnl_usd=7.50,  # HL's actual closedPnl − fees
    )
    summary = s.realized_pnl_summary(datetime(2026, 5, 1, tzinfo=timezone.utc),
                                       source="all")
    # Without the net_pnl_usd column: realized_usd would be 0
    # (r=0, or ABS(entry-NULL)=NULL → multiplication yields NULL).
    # With it: should use the $7.50 directly.
    assert abs(summary["totals"]["realized_usd"] - 7.50) < 0.01, (
        f"expected $7.50 realized (from net_pnl_usd), got "
        f"${summary['totals']['realized_usd']} — net_pnl_usd column not "
        "being used by Performance math")


def test_dashboard_and_journal_agree_on_win_rate_and_pnl(tmp_path):
    """Cross-section consistency regression: the same mix of resolved
    trades must give the same win rate AND the same $ P&L on both the
    Dashboard Performance card (realized_pnl_summary) and the Journal
    PNL tab (pnl_simulation). Pre-fix, journal used W/total (including
    BE) and ignored net_pnl_usd, so the two sections disagreed."""
    from dashboard import Store
    from journal import JournalStore
    from datetime import datetime, timezone
    db = tmp_path / "db.sqlite"
    s = Store(db)
    j = JournalStore(db)
    # Mix: 2 wins, 1 loss, 1 break-even, 1 non-trade (Time-out)
    # All on the same setup shape so SL is set and risk math works.
    fixtures = [
        ("k-win-1", "WIN",  2.0, 200.0),
        ("k-win-2", "WIN",  3.0, 300.0),
        ("k-loss-1", "LOSS", -1.0, -100.0),
        ("k-be-1", "Time-stop scratch", 0.0, -2.0),  # tiny fee loss
    ]
    for dk, result, r, net_pnl in fixtures:
        s.upsert_alert({
            "dedup_key": dk, "ts": "2026-05-22T12:00:00Z",
            "timeframe": "15m", "channel": "strict",
            "symbol": "BTC", "side": "LONG",
            "entry": 50000.0, "sl": 49500.0,
        })
        j.ensure_entry(dk, {"channel": "strict", "grade": "A"})
        j.close_trade(
            dedup_key=dk, result=result, r_realized=r,
            close_price=50000.0 + (r * 500),
            close_ts=datetime(2026, 5, 22, 13, tzinfo=timezone.utc),
            size_usd=10_000.0, result_source="reconciler",
            net_pnl_usd=net_pnl,
        )
    # Also seed a non-trade row that BOTH should exclude
    s.upsert_alert({
        "dedup_key": "k-skipped", "ts": "2026-05-22T12:00:00Z",
        "timeframe": "15m", "channel": "strict",
        "symbol": "BTC", "side": "LONG",
        "entry": 50000.0, "sl": 49500.0,
    })
    j.ensure_entry("k-skipped", {"channel": "strict", "grade": "A"})
    j.close_trade(
        dedup_key="k-skipped", result="Engine skipped: caps_hit",
        r_realized=0.0, close_price=0.0,
        close_ts=datetime(2026, 5, 22, 14, tzinfo=timezone.utc),
    )

    # Dashboard view
    since = datetime(2026, 5, 1, tzinfo=timezone.utc)
    dash = s.realized_pnl_summary(since, source="all")
    # Journal view
    jrnl = j.pnl_simulation(starting_capital=10_000.0,
                              risk_pct=0.01, days=3650)

    # Trade counts: both should see 4 trades (2W + 1L + 1BE),
    # excluding the Engine-skipped row.
    assert dash["totals"]["trades"] == 4, (
        f"dashboard trades = {dash['totals']['trades']}, expected 4")
    assert jrnl["total_trades"] == 4, (
        f"journal trades = {jrnl['total_trades']}, expected 4 "
        "(was 5 before — Engine-skipped wrongly counted)")

    # Win rates: both should compute 2 / (2 + 1) = 66.7% (BE excluded)
    dash_wr = round(dash["totals"]["win_rate"], 3)
    jrnl_wr = round(jrnl["win_rate"], 3)
    assert dash_wr == jrnl_wr == 0.667, (
        f"win rates disagree: dashboard={dash_wr} journal={jrnl_wr} "
        f"(was 50% on journal before — BE was in denominator)")

    # $ P&L semantics differ by design:
    #   - Dashboard's realized_pnl_summary: sums HISTORICAL net_pnl_usd
    #     (what actually happened on HL at whatever risk_pct was used)
    #     → 200 + 300 + (-100) + (-2) = $398
    #   - Journal's pnl_simulation: SIMULATES "what if I had risked X%"
    #     by recomputing each trade's $ from r_realized × risk × equity
    #     with compounding. With $10k start at 1% risk, this gives:
    #       T1 WIN +2R: equity 10000 → 10200  (+$200)
    #       T2 WIN +3R: equity 10200 → 10506  (+$306, 1% of 10200=$102)
    #       T3 LOSS -1R: equity 10506 → 10400.94  (−$105.06)
    #       T4 BE 0R: no change (BE fees aren't in the R signal)
    #       Total: +$400.94
    #     The slider only works if we IGNORE net_pnl_usd for r != 0;
    #     using historical $ defeats the entire "what-if" sim purpose.
    dash_usd = round(dash["totals"]["realized_usd"], 2)
    jrnl_usd = round(jrnl["total_pnl_usd"], 2)
    assert dash_usd == 398.0, (
        f"dashboard realized_usd = ${dash_usd}, expected $398")
    assert abs(jrnl_usd - 400.94) < 0.10, (
        f"journal total_pnl_usd = ${jrnl_usd}, expected ~$400.94 "
        "(R-derived compounded simulation, NOT historical net_pnl_usd)")


def test_realized_pnl_summary_excludes_no_trade_results(tmp_path):
    """Regression: Performance was counting Engine-skipped / Time-out /
    Cancelled / AI Failed rows as 'trades' with r_realized=0, dragging
    win rate down. User saw 36 trades / 6% win rate but most of those
    36 weren't actually trades — they were rejected/cancelled setups
    that never resulted in an HL fill."""
    from dashboard import Store
    from journal import JournalStore
    from datetime import datetime, timezone
    db = tmp_path / "db.sqlite"
    s = Store(db)
    j = JournalStore(db)
    # Seed two REAL trades (one win, one loss) + several non-trades
    for i in range(5):
        s.upsert_alert({
            "dedup_key": f"k{i}", "ts": "2026-05-22T12:00:00Z",
            "timeframe": "5m", "channel": "strict",
            "symbol": "BTC", "side": "LONG",
            "entry": 50000.0, "sl": 49500.0,
        })
        j.ensure_entry(f"k{i}", {"channel": "strict", "grade": "A+"})
    # 1 real win
    j.close_trade("k0", result="WIN", r_realized=2.0, close_price=51000.0,
                   close_ts=datetime(2026, 5, 22, 13, tzinfo=timezone.utc),
                   size_usd=1000.0, result_source="reconciler")
    # 1 real loss
    j.close_trade("k1", result="LOSS", r_realized=-1.0, close_price=49500.0,
                   close_ts=datetime(2026, 5, 22, 14, tzinfo=timezone.utc),
                   size_usd=1000.0, result_source="reconciler")
    # 3 non-trades that should be EXCLUDED from win rate
    j.close_trade("k2", result="Time-out", r_realized=0.0, close_price=0.0,
                   close_ts=datetime(2026, 5, 22, 15, tzinfo=timezone.utc))
    j.close_trade("k3", result="Engine skipped: no_free_subaccount",
                   r_realized=0.0, close_price=0.0,
                   close_ts=datetime(2026, 5, 22, 16, tzinfo=timezone.utc))
    j.close_trade("k4", result="CANCELLED", r_realized=0.0, close_price=0.0,
                   close_ts=datetime(2026, 5, 22, 17, tzinfo=timezone.utc))
    summary = s.realized_pnl_summary(datetime(2026, 5, 1, tzinfo=timezone.utc),
                                       source="all")
    # Should count only the 2 real trades, not the 3 non-trades
    assert summary["totals"]["trades"] == 2, (
        f"expected 2 real trades, got {summary['totals']['trades']} "
        "(non-trade rows should be excluded)")
    assert summary["totals"]["win_rate"] == 0.5, (
        f"expected 50% (1 win / 2 trades), got "
        f"{summary['totals']['win_rate']}")


def test_win_rate_excludes_breakeven_from_denominator(tmp_path):
    """Regression: a Time-stop scratch (R=0, BE exit) shouldn't drag the
    win rate down — it isn't a loss. Convention is W / (W + L), not
    W / total_resolved. 1 win + 1 BE + 0 loss == 100% WR, not 50%."""
    from dashboard import Store
    from journal import JournalStore
    from datetime import datetime, timezone
    db = tmp_path / "db.sqlite"
    s = Store(db)
    j = JournalStore(db)
    for i in range(2):
        s.upsert_alert({
            "dedup_key": f"k{i}", "ts": "2026-05-22T12:00:00Z",
            "timeframe": "5m", "channel": "strict",
            "symbol": "BTC", "side": "LONG",
            "entry": 50000.0, "sl": 49500.0,
        })
        j.ensure_entry(f"k{i}", {"channel": "strict", "grade": "A+"})
    # One real win
    j.close_trade("k0", result="WIN", r_realized=2.0, close_price=51000.0,
                   close_ts=datetime(2026, 5, 22, 13, tzinfo=timezone.utc),
                   size_usd=1000.0, result_source="reconciler")
    # One breakeven (Time-stop scratch — entered, neither TP nor SL,
    # closed at entry). Counted as a resolved trade but NOT a loss.
    j.close_trade("k1", result="Time-stop scratch", r_realized=0.0,
                   close_price=50000.0,
                   close_ts=datetime(2026, 5, 22, 14, tzinfo=timezone.utc),
                   size_usd=1000.0, result_source="reconciler")
    summary = s.realized_pnl_summary(datetime(2026, 5, 1, tzinfo=timezone.utc),
                                       source="all")
    assert summary["totals"]["trades"] == 2
    assert summary["totals"]["win_rate"] == 1.0, (
        f"BE should be excluded from WR denominator: expected 100% "
        f"(1 win / 1 decided trade), got {summary['totals']['win_rate']}")

    # performance_metrics() (Performance section) should agree.
    pm = s.performance_metrics(datetime(2026, 5, 1, tzinfo=timezone.utc))
    assert pm["total_trades"] == 2
    assert pm["win_rate"] == 1.0, (
        f"performance_metrics WR should be 100% (BE excluded), got "
        f"{pm['win_rate']}")


def test_runner_funnel_classifies_outcomes_into_progression_buckets(tmp_path):
    """The 🎯 TP Progression Funnel surfaces how far each trade got
    before reversing — was TP1 hit and reversed at BE, did the
    runner continue to TP2, did it run all the way to TP3, etc.

    Seeds one trade in every bucket and asserts the counts + the
    derived conditional rates."""
    from dashboard import Store
    from journal import JournalStore
    from datetime import datetime, timezone
    db = tmp_path / "db.sqlite"
    s = Store(db)
    j = JournalStore(db)

    def _seed(dk: str, result: str, r: float, net_pnl: float = 0.0):
        s.upsert_alert({
            "dedup_key": dk, "ts": "2026-05-22T12:00:00Z",
            "timeframe": "15m", "channel": "strict",
            "symbol": "BTC", "side": "LONG", "grade": "A+",
            "entry": 50000.0, "sl": 49500.0,
            "tp1": 51000.0, "tp2": 51500.0, "tp3": 52000.0,
        })
        j.ensure_entry(dk, {"channel": "strict", "grade": "A+"})
        j.close_trade(dedup_key=dk, result=result, r_realized=r,
                       close_price=50000.0,
                       close_ts=datetime(2026, 5, 22, 13, tzinfo=timezone.utc),
                       size_usd=1000.0, result_source="reconciler",
                       net_pnl_usd=net_pnl)

    _seed("k-sl",      "SL hit",            -1.0, -10.0)
    # "Time-stop scratch" = a real trade that filled but timed out at BE.
    # "Time-out" is filtered out by RESOLVED_FILTER (unfilled-limit
    # timeout, never became a real trade), so it never reaches the
    # funnel — correct, it's a non-trade.
    _seed("k-scratch", "Time-stop scratch",  0.0,   0.0)
    _seed("k-tp1-be1", "TP1 → BE",        1.0,  10.0)
    _seed("k-tp1-be2", "TP1 → BE",        1.0,  10.0)
    _seed("k-tp1-to",  "TP1 → time-out",  1.0,  10.0)
    _seed("k-tp1-tp2", "TP1 → TP2",       2.5,  25.0)
    _seed("k-tp1-tp3", "TP1 → TP3",       3.0,  30.0)

    since = datetime(2026, 5, 1, tzinfo=timezone.utc)
    f = s.runner_funnel(since)
    b = f["buckets"]
    t = f["totals"]
    r = f["rates"]

    assert b["direct_sl"]["n"] == 1
    assert b["scratched_before_tp1"]["n"] == 1
    assert b["tp1_reversed"]["n"] == 2
    assert b["tp1_timed_out"]["n"] == 1
    assert b["tp1_to_tp2"]["n"] == 1
    assert b["tp1_to_tp3"]["n"] == 1

    assert t["resolved"] == 7
    # Reached TP1 = 2 BE + 1 time-out + 1 to-TP2 + 1 to-TP3 = 5
    assert t["reached_tp1"] == 5
    assert t["reached_tp2"] == 2  # to-TP2 + to-TP3
    assert t["reached_tp3"] == 1  # to-TP3 only
    assert t["reversed_after_tp1"] == 3  # 2 BE + 1 time-out

    # 5 of 7 reached TP1
    assert abs(r["tp1_hit_rate"] - 5/7) < 1e-6
    # 2 of 5 TP1 winners continued to TP2
    assert abs(r["continuation_rate_tp1_to_tp2"] - 2/5) < 1e-6
    # 1 of 2 TP2 winners continued to TP3
    assert abs(r["continuation_rate_tp2_to_tp3"] - 1/2) < 1e-6
    # 3 of 5 reversed at TP1
    assert abs(r["reversal_rate_at_tp1"] - 3/5) < 1e-6


def test_runner_funnel_handles_reconciler_style_results(tmp_path):
    """Regression: the reconciler writes result='LOSS' / 'WIN' /
    'BREAKEVEN' / 'MANUAL_CLOSE' from HL's closedPnl sign (different
    from the monitor's explicit 'SL hit' / 'TP1 → BE' strings). The
    funnel used to drop these into 'other' because the CASE only
    recognized monitor-style strings. Fix uses tps_hit bitmap on
    live_orders to attribute the reconciler-style results to their
    correct progression bucket.
    """
    from dashboard import Store
    from journal import JournalStore
    from datetime import datetime, timezone
    db = tmp_path / "db.sqlite"
    s = Store(db)
    j = JournalStore(db)

    def _seed(dk: str, result: str, r: float, tps_hit: int = 0):
        s.upsert_alert({
            "dedup_key": dk, "ts": "2026-05-22T12:00:00Z",
            "timeframe": "15m", "channel": "strict",
            "symbol": "BTC", "side": "LONG", "grade": "A+",
            "entry": 50000.0, "sl": 49500.0,
            "tp1": 51000.0, "tp2": 51500.0, "tp3": 52000.0,
        })
        j.ensure_entry(dk, {"channel": "strict", "grade": "A+"})
        j.close_trade(dedup_key=dk, result=result, r_realized=r,
                       close_price=50000.0,
                       close_ts=datetime(2026, 5, 22, 13, tzinfo=timezone.utc),
                       size_usd=1000.0, result_source="reconciler",
                       net_pnl_usd=r * 10)
        # Seed a live_orders row with the right tps_hit bitmap
        s.add_live_order({
            "alert_dedup_key": dk,
            "placed_at": "2026-05-22T12:05:00Z",
            "network": "mainnet", "symbol": "BTC",
            "side": "BUY", "order_type": "MARKET",
            "qty": 0.01, "price": 50000.0,
            "sl": 49500.0, "tp1": 51000.0, "tp2": 51500.0, "tp3": 52000.0,
            "status": "closed", "filled_qty": 0.01,
            "avg_fill_price": 50000.0, "tps_hit": tps_hit,
        })

    # Reconciler-style results across the spectrum
    _seed("k-loss-1",   "LOSS",         -1.0, tps_hit=0)   # → direct_sl
    _seed("k-loss-2",   "LOSS",         -1.5, tps_hit=0)   # → direct_sl
    _seed("k-loss-tp1", "LOSS",         -0.5, tps_hit=1)   # → tp1_reversed
    _seed("k-be",       "BREAKEVEN",     0.0, tps_hit=0)   # → scratched
    _seed("k-win-1",    "WIN",           2.0, tps_hit=1)   # → tp1_only_clean
    _seed("k-win-2",    "WIN",           2.5, tps_hit=3)   # → tp1_to_tp2 (bits 0+1)
    _seed("k-win-3",    "WIN",           3.0, tps_hit=7)   # → tp1_to_tp3 (all bits)
    _seed("k-manual",   "MANUAL_CLOSE", -0.8, tps_hit=0)   # → direct_sl (negative R)

    since = datetime(2026, 5, 1, tzinfo=timezone.utc)
    f = s.runner_funnel(since)
    b = f["buckets"]

    # The two LOSS no-TP rows + the MANUAL_CLOSE negative-R = 3 direct_sl
    assert b["direct_sl"]["n"] == 3, (
        f"expected 3 direct_sl, got {b['direct_sl']['n']}; "
        f"all buckets: {[(k, v['n']) for k, v in b.items()]}")
    # The LOSS that touched TP1 → tp1_reversed
    assert b["tp1_reversed"]["n"] == 1
    # BREAKEVEN → scratched
    assert b["scratched_before_tp1"]["n"] == 1
    # Three wins, one of each progression level
    assert b["tp1_only_clean"]["n"] == 1
    assert b["tp1_to_tp2"]["n"] == 1
    assert b["tp1_to_tp3"]["n"] == 1
    # Nothing should land in 'other'
    assert b["other"]["n"] == 0, (
        f"reconciler-style result leaked into 'other': "
        f"{[(k, v['n']) for k, v in b.items()]}")


def test_runner_funnel_respects_channel_filter(tmp_path):
    """The funnel must honor the channel filter — user trades only
    strict, so loose-channel reversals shouldn't pollute the picture."""
    from dashboard import Store
    from journal import JournalStore
    from datetime import datetime, timezone
    db = tmp_path / "db.sqlite"
    s = Store(db)
    j = JournalStore(db)

    def _seed(dk, channel, result, r):
        s.upsert_alert({
            "dedup_key": dk, "ts": "2026-05-22T12:00:00Z",
            "timeframe": "15m", "channel": channel,
            "symbol": "BTC", "side": "LONG", "grade": "A+",
            "entry": 50000.0, "sl": 49500.0,
        })
        j.ensure_entry(dk, {"channel": channel, "grade": "A+"})
        j.close_trade(dedup_key=dk, result=result, r_realized=r,
                       close_price=51000.0,
                       close_ts=datetime(2026, 5, 22, 13, tzinfo=timezone.utc),
                       size_usd=1000.0, result_source="reconciler",
                       net_pnl_usd=10.0)

    _seed("k-strict-tp2", "strict", "TP1 → TP2", 2.5)
    _seed("k-loose-tp3", "loose",  "TP1 → TP3", 3.0)
    since = datetime(2026, 5, 1, tzinfo=timezone.utc)

    strict_only = s.runner_funnel(since, channel="strict")
    assert strict_only["totals"]["reached_tp2"] == 1
    assert strict_only["totals"]["reached_tp3"] == 0

    loose_only = s.runner_funnel(since, channel="loose")
    assert loose_only["totals"]["reached_tp2"] == 1  # TP3 path also counts as reached_tp2
    assert loose_only["totals"]["reached_tp3"] == 1

    both = s.runner_funnel(since)
    assert both["totals"]["reached_tp2"] == 2
    assert both["totals"]["reached_tp3"] == 1


def test_recent_closed_respects_source_engine_filter(tmp_path):
    """Regression: TradeMonitor closes EVERY open journal entry on
    candle SL touches — even alerts the engine never traded — and
    writes them as -1R losses. User reported phantom -1R closes
    appearing in Recently Closed after the source-engine-by-default
    change. Fix: list_recent_closed honors the source filter."""
    from dashboard import Store
    from journal import JournalStore
    from datetime import datetime, timezone
    db = tmp_path / "db.sqlite"
    s = Store(db)
    j = JournalStore(db)
    # Seed 3 closed trades: 1 engine-traded, 2 paper-tracker phantoms
    for dk in ("k-engine", "k-paper-1", "k-paper-2"):
        s.upsert_alert({
            "dedup_key": dk, "ts": "2026-05-22T12:00:00Z",
            "timeframe": "15m", "channel": "strict",
            "symbol": "BTC", "side": "LONG", "grade": "A+",
            "entry": 50000.0, "sl": 49500.0,
        })
        j.ensure_entry(dk, {"channel": "strict", "grade": "A+"})
        # All three close at -1R (mirrors the phantom monitor close)
        j.close_trade(dedup_key=dk, result="SL hit", r_realized=-1.0,
                       close_price=49500.0,
                       close_ts=datetime(2026, 5, 22, 13, tzinfo=timezone.utc),
                       size_usd=1000.0, result_source="monitor",
                       net_pnl_usd=-10.0)
    # Only k-engine had a live_orders row (engine actually traded it)
    s.add_live_order({
        "alert_dedup_key": "k-engine",
        "placed_at": "2026-05-22T12:05:00Z",
        "network": "mainnet", "symbol": "BTC",
        "side": "BUY", "order_type": "MARKET",
        "qty": 0.01, "price": 50000.0,
        "sl": 49500.0, "tp1": 51000.0, "tp2": 51500.0, "tp3": 52000.0,
        "status": "closed", "filled_qty": 0.01,
        "avg_fill_price": 50000.0,
    })

    # Default (no filter) = all 3 closed
    rows_all = s.list_recent_closed(limit=20)
    assert len(rows_all) == 3

    # source='engine' = only the one with live_orders
    rows_engine = s.list_recent_closed(limit=20, source="engine")
    assert len(rows_engine) == 1
    assert rows_engine[0]["id"] == "k-engine"

    # source='manual' = only the two phantoms
    rows_manual = s.list_recent_closed(limit=20, source="manual")
    assert len(rows_manual) == 2
    assert {r["id"] for r in rows_manual} == {"k-paper-1", "k-paper-2"}


def test_alert_breakdowns_restricted_to_traded_when_source_engine(tmp_path):
    """Regression: user reported Detection Heatmap / Side Bias / Symbol /
    Session / Deviation breakdowns showing 100+ alerts when only 2-4
    were actually traded. Root cause — alert-level breakdowns counted
    every alert in the alerts table, not just alerts the engine
    executed. Fix: source='engine' (now the dashboard default) restricts
    every alert-level breakdown to alerts that have a live_orders row."""
    from dashboard import Store
    from journal import JournalStore
    from datetime import datetime, timezone
    db = tmp_path / "db.sqlite"
    s = Store(db)
    JournalStore(db)  # ensures journal_entries table exists for the JOIN
    # Seed 5 alerts: 2 traded (have live_orders), 3 untraded
    for i in range(5):
        s.upsert_alert({
            "dedup_key": f"k{i}", "ts": "2026-05-22T12:00:00Z",
            "timeframe": "15m", "channel": "strict",
            "symbol": "BTC", "side": "LONG", "grade": "A+",
            "entry": 50000.0, "sl": 49500.0,
            "deviation_pct": 0.25,
        })
    # Only k0 and k1 became real trades
    for i in (0, 1):
        s.add_live_order({
            "alert_dedup_key": f"k{i}",
            "placed_at": "2026-05-22T12:05:00Z",
            "network": "mainnet", "symbol": "BTC",
            "side": "BUY", "order_type": "MARKET",
            "qty": 0.01, "price": 50000.0,
            "sl": 49500.0, "tp1": 51000.0, "tp2": 51500.0, "tp3": 52000.0,
            "status": "filled", "filled_qty": 0.01,
            "avg_fill_price": 50000.0,
        })
    since = datetime(2026, 5, 1, tzinfo=timezone.utc)

    # Default (source=None) = include everything
    st_all = s.stats(since)
    total_heatmap_all = sum(r["n"] for r in st_all["tf_ch_grade"])
    assert total_heatmap_all == 5, (
        f"unfiltered heatmap should show all 5 alerts, got {total_heatmap_all}")

    # source='engine' (the new dashboard default) = traded only
    st_engine = s.stats(since, source="engine")
    total_heatmap_engine = sum(r["n"] for r in st_engine["tf_ch_grade"])
    assert total_heatmap_engine == 2, (
        f"engine-only heatmap should show 2 traded alerts, "
        f"got {total_heatmap_engine}")

    # Every alert-level breakdown in extended_stats respects it
    ext = s.extended_stats(since, source="engine")
    for surface in ("session", "symbol", "side", "deviation"):
        total = sum(r["n"] for r in ext[surface])
        assert total == 2, (
            f"engine-only {surface} should show 2 traded alerts, got {total}")
    # Hour heatmap counts via different aggregation — same restriction
    total_hour = sum(r["n"] for r in ext["hour"])
    assert total_hour == 2, (
        f"engine-only hour should show 2 traded alerts, got {total_hour}")

    # source='manual' = the inverse (untraded alerts)
    st_manual = s.stats(since, source="manual")
    total_heatmap_manual = sum(r["n"] for r in st_manual["tf_ch_grade"])
    assert total_heatmap_manual == 3, (
        f"manual-only heatmap should show 3 untraded alerts, "
        f"got {total_heatmap_manual}")


def test_fail_grade_excluded_from_analytics(tmp_path):
    """Regression: AI-rejected alerts (grade='Fail') never trade — the
    engine refuses them via allowed_grades. They should not appear in
    alert-level analytics (Detection Heatmap, Side Bias, Symbol,
    Session, Deviation, Hour) or trade-outcome analytics (Per-TF,
    Trade Outcomes Detail, Best/Worst, Confidence). NULL grade
    (ungraded) is preserved separately — only explicit 'Fail' is
    dropped."""
    from dashboard import Store
    from journal import JournalStore
    from datetime import datetime, timezone
    db = tmp_path / "db.sqlite"
    s = Store(db)
    j = JournalStore(db)
    # One A+ alert that traded
    s.upsert_alert({
        "dedup_key": "k-a-plus", "ts": "2026-05-22T12:00:00Z",
        "timeframe": "15m", "channel": "strict",
        "symbol": "BTC", "side": "LONG", "grade": "A+",
        "entry": 50000.0, "sl": 49500.0, "deviation_pct": 0.25,
    })
    j.ensure_entry("k-a-plus", {"channel": "strict", "grade": "A+"})
    j.close_trade(dedup_key="k-a-plus", result="WIN", r_realized=2.0,
                   close_price=51000.0,
                   close_ts=datetime(2026, 5, 22, 13, tzinfo=timezone.utc),
                   size_usd=1000.0, result_source="reconciler",
                   net_pnl_usd=20.0)
    # One Fail-graded alert (engine never traded it — no journal close)
    s.upsert_alert({
        "dedup_key": "k-fail", "ts": "2026-05-22T12:00:00Z",
        "timeframe": "15m", "channel": "strict",
        "symbol": "ETH", "side": "SHORT", "grade": "Fail",
        "entry": 3500.0, "sl": 3535.0, "deviation_pct": 0.40,
    })
    # One ungraded alert (NULL grade, AI errored) — preserved
    s.upsert_alert({
        "dedup_key": "k-none", "ts": "2026-05-22T12:00:00Z",
        "timeframe": "15m", "channel": "strict",
        "symbol": "BTC", "side": "LONG", "grade": None,
        "entry": 50000.0, "sl": 49500.0, "deviation_pct": 0.30,
    })
    since = datetime(2026, 5, 1, tzinfo=timezone.utc)

    # --- alert-level breakdowns (Detection Heatmap, Side Bias, etc.) ---
    st = s.stats(since)
    heatmap_grades = {r["grade"] for r in st["tf_ch_grade"]}
    assert "Fail" not in heatmap_grades, (
        f"Fail leaked into Detection Heatmap: {heatmap_grades}")
    # NULL grade preserved as '(none)'
    assert "(none)" in heatmap_grades

    ext = s.extended_stats(since)
    for surface in ("session", "hour", "symbol", "side", "deviation"):
        rows = ext[surface]
        grades = {r.get("grade") for r in rows if "grade" in r}
        assert "Fail" not in grades, (
            f"Fail leaked into extended_stats[{surface}]: {grades}")

    # --- alert-only side bias: ETH SHORT shouldn't appear at all ---
    sides = {(r.get("symbol"), r.get("side")) for r in ext["symbol"]}
    eth_short_in_data = ("ETH", "SHORT") in sides
    assert not eth_short_in_data, (
        f"Fail-graded ETH SHORT leaked into symbol breakdown: {sides}")

    # --- per-TF performance: only the A+ trade counts ---
    pm = s.performance_metrics(since)
    assert pm["total_trades"] == 1, (
        f"performance_metrics counted Fail-graded alert: "
        f"{pm['total_trades']}")


def test_channel_filter_restricts_analytics_to_one_channel(tmp_path):
    """Regression: user trades only the STRICT channel — the LOOSE
    channel is research-only per project doctrine. Every analytics
    surface (Detection Heatmap, Side Bias, AI grader calibration,
    Session/Symbol/Deviation breakdowns, Trade Outcomes Detail,
    Per-TF Performance, performance_metrics) must respect a channel
    filter so loose data doesn't pollute the strict picture."""
    from dashboard import Store
    from journal import JournalStore
    from datetime import datetime, timezone
    db = tmp_path / "db.sqlite"
    s = Store(db)
    j = JournalStore(db)
    # Seed one STRICT and one LOOSE alert, each with a resolved trade
    for dk, channel, side in [("k-strict", "strict", "LONG"),
                                ("k-loose", "loose", "SHORT")]:
        s.upsert_alert({
            "dedup_key": dk, "ts": "2026-05-22T12:00:00Z",
            "timeframe": "15m", "channel": channel,
            "symbol": "BTC", "side": side, "grade": "A+",
            "grade_confidence": 85,
            "entry": 50000.0, "sl": 49500.0,
            "tp1": 51000.0, "tp2": 51500.0, "tp3": 52000.0,
            "deviation_pct": 0.25,
        })
        j.ensure_entry(dk, {"channel": channel, "grade": "A+"})
        j.close_trade(dedup_key=dk, result="WIN", r_realized=2.0,
                       close_price=51000.0,
                       close_ts=datetime(2026, 5, 22, 13, tzinfo=timezone.utc),
                       size_usd=1000.0, result_source="reconciler",
                       net_pnl_usd=20.0)
    since = datetime(2026, 5, 1, tzinfo=timezone.utc)

    # --- channel=None: both should appear ---
    st = s.stats(since)
    channels_in_outcomes = {r["channel"] for r in st["trade_outcomes"]}
    assert {"strict", "loose"}.issubset(channels_in_outcomes)
    channels_in_heatmap = {r["channel"] for r in st["tf_ch_grade"]}
    assert {"strict", "loose"}.issubset(channels_in_heatmap)

    # --- channel='strict' restricts every surface ---
    st_strict = s.stats(since, channel="strict")
    assert all(r["channel"] == "strict" for r in st_strict["trade_outcomes"])
    assert all(r["channel"] == "strict" for r in st_strict["tf_ch_grade"])
    assert all(r["channel"] == "strict" for r in st_strict["level_breakdown"])
    assert all(r["channel"] == "strict" for r in st_strict["r_curve"])

    ext_strict = s.extended_stats(since, channel="strict")
    assert all(r["channel"] == "strict" for r in ext_strict["session"])
    assert all(r["channel"] == "strict" for r in ext_strict["hour"])
    assert all(r["channel"] == "strict" for r in ext_strict["symbol"])
    assert all(r["channel"] == "strict" for r in ext_strict["side"])
    assert all(r["channel"] == "strict" for r in ext_strict["deviation"])
    assert all(r["channel"] == "strict" for r in ext_strict["confidence_points"])
    assert all(r["channel"] == "strict" for r in ext_strict["best_trades"])
    assert all(r["channel"] == "strict" for r in ext_strict["worst_trades"])

    pm_strict = s.performance_metrics(since, channel="strict")
    assert pm_strict["total_trades"] == 1, (
        "performance_metrics should count only strict trades when "
        f"channel='strict', got {pm_strict['total_trades']}")

    rows = s.per_tf_performance(since, channel="strict")
    assert all(r["channel"] == "strict" for r in rows)

    # --- channel='loose' picks up only the loose row ---
    ext_loose = s.extended_stats(since, channel="loose")
    assert all(r["channel"] == "loose" for r in ext_loose["best_trades"])


def test_synthetic_imports_excluded_from_strategy_analytics(tmp_path):
    """Regression: rows whose alert was synthetically created by
    /admin/import_hl_positions (dedup_key LIKE 'import:%', sentinel
    timeframe='imported' / channel='imported') must NOT appear in
    Trade Outcomes Detail, Per-Timeframe Performance, performance
    metrics, methodology validation, or the journal's pnl_simulation
    — they have no real strategy provenance and would pollute the
    per-TF / per-channel / per-grade data. Their $ P&L is still real
    and IS counted in realized_pnl_summary (which tracks actual
    money, not strategy edge)."""
    from dashboard import Store
    from journal import JournalStore
    from datetime import datetime, timezone
    db = tmp_path / "db.sqlite"
    s = Store(db)
    j = JournalStore(db)
    # One real strategy alert
    s.upsert_alert({
        "dedup_key": "k-real", "ts": "2026-05-22T12:00:00Z",
        "timeframe": "15m", "channel": "strict",
        "symbol": "BTC", "side": "LONG", "grade": "A+",
        "entry": 50000.0, "sl": 49500.0,
        "tp1": 51000.0, "tp2": 51500.0, "tp3": 52000.0,
    })
    j.ensure_entry("k-real", {"channel": "strict", "grade": "A+"})
    j.close_trade(dedup_key="k-real", result="WIN", r_realized=2.0,
                   close_price=51000.0,
                   close_ts=datetime(2026, 5, 22, 13, tzinfo=timezone.utc),
                   size_usd=1000.0, result_source="reconciler",
                   net_pnl_usd=20.0)
    # One synthetic import (HL had a position with no matching alert)
    s.upsert_alert({
        "dedup_key": "import:no-alert:ETH:1716422400000",
        "ts": "2026-05-22T12:30:00Z",
        "timeframe": "imported", "channel": "imported",
        "symbol": "ETH", "side": "SHORT",
        "entry": 3500.0, "sl": None,  # no SL on imports
    })
    j.ensure_entry("import:no-alert:ETH:1716422400000",
                    {"channel": "imported", "grade": ""})
    j.close_trade(dedup_key="import:no-alert:ETH:1716422400000",
                   result="LOSS", r_realized=-1.5,  # made-up R, no SL
                   close_price=3550.0,
                   close_ts=datetime(2026, 5, 22, 14, tzinfo=timezone.utc),
                   size_usd=500.0, result_source="reconciler",
                   net_pnl_usd=-25.0)
    since = datetime(2026, 5, 1, tzinfo=timezone.utc)

    # 1. Trade Outcomes Detail (stats.trade_outcomes)
    st = s.stats(since)
    tfs = {(r["timeframe"], r["channel"]) for r in st["trade_outcomes"]}
    assert ("imported", "imported") not in tfs, (
        f"synthetic import leaked into Trade Outcomes Detail: {tfs}")
    assert ("15m", "strict") in tfs

    # 2. Per-TF Performance
    rows = s.per_tf_performance(since)
    tfs = {(r["timeframe"], r["channel"]) for r in rows}
    assert ("imported", "imported") not in tfs, (
        f"synthetic import leaked into Per-TF: {tfs}")

    # 3. performance_metrics — 1 trade (real WIN), not 2
    pm = s.performance_metrics(since)
    assert pm["total_trades"] == 1, (
        f"performance_metrics counted synthetic import: {pm['total_trades']}")
    assert pm["win_rate"] == 1.0

    # 4. extended_stats best/worst should only contain the real win
    ext = s.extended_stats(since)
    best_dks = {t["id"] for t in ext["best_trades"]}
    worst_dks = {t["id"] for t in ext["worst_trades"]}
    assert "import:no-alert:ETH:1716422400000" not in best_dks
    assert "import:no-alert:ETH:1716422400000" not in worst_dks

    # 5. R curve excludes the synthetic
    r_curve_dks = {r.get("timeframe") for r in st["r_curve"]}
    assert "imported" not in r_curve_dks

    # 6. journal pnl_simulation excludes the synthetic
    sim = j.pnl_simulation(starting_capital=1000.0, risk_pct=0.01,
                             days=3650, channel=None)
    assert sim["total_trades"] == 1, (
        f"pnl_simulation counted synthetic: {sim['total_trades']}")

    # 7. journal detector_perf_summary excludes the synthetic
    perf = j.detector_perf_summary(days=3650)
    assert perf["resolved"] == 1, (
        f"detector_perf_summary counted synthetic: {perf['resolved']}")

    # 8. realized_pnl_summary INCLUDES the synthetic — real money happened
    pnl = s.realized_pnl_summary(since, source="all")
    assert pnl["totals"]["trades"] == 2, (
        f"realized_pnl_summary should count synthetic for $ totals: "
        f"got {pnl['totals']['trades']} (expected 2)")
    # Net $ = +20 (real win) + -25 (synthetic loss) = -5
    assert abs(pnl["totals"]["realized_usd"] - (-5.0)) < 0.01


def test_realized_pnl_summary_excludes_manual(tmp_path):
    """Manual closes (result_source != 'reconciler') shouldn't appear
    in the engine-source realized P&L summary. Post-B9: filter is on
    journal_entries.result_source instead of trades.notes."""
    from dashboard import Store
    from journal import JournalStore
    from datetime import datetime, timezone
    db = tmp_path / "db.sqlite"
    s = Store(db)
    j = JournalStore(db)
    s.upsert_alert({
        "dedup_key": "k1", "ts": "2026-05-22T12:00:00Z",
        "timeframe": "15m", "channel": "strict",
        "symbol": "BTC", "side": "LONG",
        "entry": 50000.0, "sl": 49500.0,
    })
    j.ensure_entry("k1", {"channel": "strict", "grade": "A+"})
    # Close via TradeMonitor path — not reconciler-engine
    j.close_trade(
        dedup_key="k1", result="WIN", r_realized=2.0,
        close_price=51000.0,
        close_ts=datetime(2026, 5, 22, 13, tzinfo=timezone.utc),
        size_usd=10_000.0, result_source="monitor",
    )
    # Engine-source filter should exclude monitor-closed trades
    summary = s.realized_pnl_summary(datetime(2026, 5, 1, tzinfo=timezone.utc),
                                       source="engine")
    assert summary["totals"]["trades"] == 0
    # All-source should include them
    summary_all = s.realized_pnl_summary(datetime(2026, 5, 1, tzinfo=timezone.utc),
                                           source="all")
    assert summary_all["totals"]["trades"] == 1


def test_store_admin_audit_is_append_only_in_practice(tmp_path):
    from dashboard import Store
    s = Store(tmp_path / "db.sqlite")
    s.log_admin_action("test1", "1.1.1.1", details={"a": 1})
    s.log_admin_action("test2", "2.2.2.2", details={"b": 2}, result="rejected")
    rows = s.list_admin_audit(limit=10)
    assert len(rows) == 2
    assert rows[0]["action"] == "test2"  # newest first
    assert rows[1]["action"] == "test1"
    assert rows[1]["actor_ip"] == "1.1.1.1"


def test_outcome_breakdowns_by_level_session_dev(tmp_path):
    """The Level Type / Session Edge / Deviation Buckets sections show
    outcome aggregates (W/L/S, WR, net R) alongside alert volume.
    Seed two levels: one profitable (1W), one bleeding (2L) — the
    breakdown must attribute R to the right level / session / bucket."""
    from dashboard import Store
    from journal import JournalStore
    from datetime import datetime, timezone
    db = tmp_path / "db.sqlite"
    s = Store(db)
    j = JournalStore(db)

    def seed(dk, level, dev, r, hour="05"):
        s.upsert_alert({
            "dedup_key": dk, "ts": f"2026-05-22T{hour}:00:00Z",
            "timeframe": "1h", "channel": "strict",
            "symbol": "BTCUSDT", "side": "LONG", "grade": "B",
            "level_name": level, "deviation_pct": dev,
            "entry": 50000.0, "sl": 49500.0,
        })
        j.ensure_entry(dk, {"channel": "strict", "grade": "B"})
        j.close_trade(
            dedup_key=dk, result="WIN" if r > 0 else "LOSS", r_realized=r,
            close_price=50000.0 + r * 500,
            close_ts=datetime(2026, 5, 22, 14, tzinfo=timezone.utc),
            size_usd=1000.0, result_source="reconciler",
        )

    # 'PDH' wins +2R at 05 UTC (Asian), dev 0.05 → bucket 0.0-0.1
    seed("k-win", "PDH", 0.05, 2.0, hour="05")
    # 'Asian High (London sweep)' loses twice at 09 UTC (London), dev 0.15
    seed("k-l1", "Asian High (London sweep)", 0.15, -1.2, hour="09")
    seed("k-l2", "Asian High (London sweep)", 0.15, -1.4, hour="09")

    since = datetime(2026, 5, 1, tzinfo=timezone.utc)
    out = s.outcome_breakdowns(since, channel="strict")

    by_level = {r["dim"]: r for r in out["by_level"]}
    assert by_level["PDH"]["wins"] == 1 and by_level["PDH"]["net_r"] == 2.0
    ah = by_level["Asian High (London sweep)"]
    assert ah["losses"] == 2 and abs(ah["net_r"] - (-2.6)) < 1e-6
    assert ah["win_rate"] == 0

    by_session = {r["dim"]: r for r in out["by_session"]}
    assert by_session["Asian"]["net_r"] == 2.0
    assert abs(by_session["London"]["net_r"] - (-2.6)) < 1e-6

    by_dev = {r["dim"]: r for r in out["by_dev_bucket"]}
    assert by_dev["0.0-0.1"]["wins"] == 1
    assert by_dev["0.1-0.2"]["losses"] == 2


def test_performance_metrics_expectancy_decomposition(tmp_path):
    """avg_win_r / avg_loss_r feed the expectancy tile. avg_loss_r is
    signed negative; both are 0 (not crash) when one side is empty."""
    from dashboard import Store
    from journal import JournalStore
    from datetime import datetime, timezone
    db = tmp_path / "db.sqlite"
    s = Store(db)
    j = JournalStore(db)

    def seed(dk, r):
        s.upsert_alert({
            "dedup_key": dk, "ts": "2026-05-22T05:00:00Z",
            "timeframe": "1h", "channel": "strict",
            "symbol": "BTCUSDT", "side": "LONG", "grade": "B",
            "entry": 50000.0, "sl": 49500.0,
        })
        j.ensure_entry(dk, {"channel": "strict", "grade": "B"})
        j.close_trade(
            dedup_key=dk, result="WIN" if r > 0 else "LOSS", r_realized=r,
            close_price=50000.0, close_ts=datetime(2026, 5, 22, 14, tzinfo=timezone.utc),
            size_usd=1000.0, result_source="reconciler",
        )

    seed("k1", 2.0)
    seed("k2", 3.0)
    seed("k3", -1.2)

    since = datetime(2026, 5, 1, tzinfo=timezone.utc)
    p = s.performance_metrics(since, channel="strict")
    assert p["wins"] == 2 and p["losses"] == 1
    assert abs(p["avg_win_r"] - 2.5) < 1e-6
    assert abs(p["avg_loss_r"] - (-1.2)) < 1e-6
    # Zero-trade path returns zeros, not KeyError
    empty = s.performance_metrics(datetime(2027, 1, 1, tzinfo=timezone.utc))
    assert empty["avg_win_r"] == 0 and empty["avg_loss_r"] == 0


def test_compute_config_eras_diff_merge_and_mode():
    """Era boundaries: real config diffs and mode flips count; no-op saves
    don't; bursts within 15min merge with first→last diff semantics; an
    A→B→A flip inside one burst cancels out."""
    import json as _json
    import os
    os.environ.setdefault("TV_WEBHOOK_SECRET", "test")
    os.environ.setdefault("ADMIN_SECRET", "test")
    from webhook_receiver import _compute_config_eras

    def row(ts, action, details, result="ok"):
        return {"ts": ts, "action": action,
                "details": _json.dumps(details), "result": result}

    rows = [
        # Real change: risk 1.0 → 2.0
        row("2026-06-01T10:00:00Z", "engine_config_update",
            {"before": {"risk_pct_per_trade": 1.0, "allowed_side": None},
             "after": {"risk_pct_per_trade": 2.0, "allowed_side": None}}),
        # Burst continuation 5min later: risk 2.0 → 1.5 (merges; from stays 1.0)
        row("2026-06-01T10:05:00Z", "engine_config_update",
            {"before": {"risk_pct_per_trade": 2.0},
             "after": {"risk_pct_per_trade": 1.5}}),
        # No-op save (before == after) — not a boundary
        row("2026-06-02T09:00:00Z", "engine_config_update",
            {"before": {"risk_pct_per_trade": 1.5},
             "after": {"risk_pct_per_trade": 1.5}}),
        # Mode flip = boundary
        row("2026-06-03T12:00:00Z", "engine_mode_change",
            {"before": "off", "after": "live"}),
        # Rejected mode change — ignored
        row("2026-06-04T12:00:00Z", "engine_mode_change",
            {"requested": "live", "before": "off"},
            result="rejected: HL credentials missing"),
        # A→B→A inside one burst cancels: dp source expanded→today_only→expanded
        row("2026-06-05T08:00:00Z", "engine_config_update",
            {"before": {"dp_zone_range_source": "expanded"},
             "after": {"dp_zone_range_source": "today_only"}}),
        row("2026-06-05T08:04:00Z", "engine_config_update",
            {"before": {"dp_zone_range_source": "today_only"},
             "after": {"dp_zone_range_source": "expanded"}}),
    ]
    eras = _compute_config_eras(rows)
    assert len(eras) == 2, f"expected 2 eras, got {len(eras)}: {eras}"
    # Burst merged: from=1.0 (first), to=1.5 (last)
    assert eras[0]["ts"] == "2026-06-01T10:00:00Z"
    assert eras[0]["changes"]["risk_pct_per_trade"] == {"from": 1.0, "to": 1.5}
    # Mode flip
    assert eras[1]["changes"]["mode"] == {"from": "off", "to": "live"}


def test_era_stats_attributes_by_alert_ts(tmp_path):
    """A trade whose alert was born in era 1 but which CLOSED during era 2
    counts toward era 1 — attribution is by creation, not close."""
    from dashboard import Store
    from journal import JournalStore
    from datetime import datetime, timezone
    db = tmp_path / "db.sqlite"
    s = Store(db)
    j = JournalStore(db)

    def seed(dk, alert_ts, close_dt, r):
        s.upsert_alert({
            "dedup_key": dk, "ts": alert_ts,
            "timeframe": "1h", "channel": "strict",
            "symbol": "BTCUSDT", "side": "LONG", "grade": "B",
            "entry": 50000.0, "sl": 49500.0,
        })
        j.ensure_entry(dk, {"channel": "strict", "grade": "B"})
        j.close_trade(
            dedup_key=dk, result="WIN" if r > 0 else "LOSS", r_realized=r,
            close_price=50000.0, close_ts=close_dt,
            size_usd=1000.0, result_source="reconciler",
        )

    # Era 1: [06-01, 06-10). Alert born 06-05, closes 06-12 (era 2 time).
    seed("k-era1", "2026-06-05T10:00:00+00:00",
         datetime(2026, 6, 12, 10, tzinfo=timezone.utc), 2.0)
    # Era 2: [06-10, None). Alert born 06-11, closes 06-11.
    seed("k-era2", "2026-06-11T10:00:00+00:00",
         datetime(2026, 6, 11, 18, tzinfo=timezone.utc), -1.0)

    era1 = s.era_stats("2026-06-01T00:00:00+00:00", "2026-06-10T00:00:00+00:00")
    era2 = s.era_stats("2026-06-10T00:00:00+00:00", None)
    assert era1["closed_trades"] == 1 and era1["wins"] == 1
    assert era1["net_r"] == 2.0, f"era1 should own the +2R trade: {era1}"
    assert era2["closed_trades"] == 1 and era2["losses"] == 1
    assert era2["net_r"] == -1.0


def test_profit_locked_exits_get_own_funnel_bucket(tmp_path):
    """A WIN with zero TP bits + profit_locked=1 (runner reached the lock
    trigger, retreated, locked SL banked +level_r) must bucket as
    'profit_locked' in the funnel — not 'other'/Unclassified — and as
    'locked' in the outcome mapping, not a fake 'tp1'."""
    from dashboard import Store
    from journal import JournalStore
    from datetime import datetime, timezone
    db = tmp_path / "db.sqlite"
    s = Store(db)
    j = JournalStore(db)
    s.upsert_alert({
        "dedup_key": "k-lock", "ts": "2026-10-15T10:00:00+00:00",
        "timeframe": "1h", "channel": "strict",
        "symbol": "BTCUSDT", "side": "LONG", "grade": "B",
        "entry": 60000.0, "sl": 59400.0,
    })
    j.ensure_entry("k-lock", {"channel": "strict", "grade": "B"})
    s.add_live_order({
        "alert_dedup_key": "k-lock",
        "placed_at": "2026-10-15T10:05:00.000000Z",
        "network": "mainnet", "symbol": "BTC", "side": "BUY",
        "order_type": "LIMIT", "qty": 0.01, "price": 60000.0,
        "sl": 59400.0, "tp1": 61200.0, "tp2": 61800.0, "tp3": 62400.0,
        "status": "closed", "tps_hit": 0, "be_moved": 1, "profit_locked": 1,
    })
    j.close_trade(
        dedup_key="k-lock", result="WIN", r_realized=0.71,
        close_price=60450.0,
        close_ts=datetime(2026, 10, 15, 14, tzinfo=timezone.utc),
        size_usd=600.0, result_source="reconciler",
    )
    since = datetime(2026, 10, 1, tzinfo=timezone.utc)
    funnel = s.runner_funnel(since)
    assert funnel["buckets"]["profit_locked"]["n"] == 1, funnel["buckets"]
    assert funnel["buckets"]["other"]["n"] == 0


def test_performance_date_range_until_bound(tmp_path):
    """The Performance date-range picker's `until` is EXCLUSIVE and must
    bound every surface the section renders: per-TF rows, performance
    metrics, funnel buckets, and alert-level breakdowns in stats()."""
    from dashboard import Store
    from journal import JournalStore
    from datetime import datetime, timezone
    db = tmp_path / "db.sqlite"
    s = Store(db)
    j = JournalStore(db)

    def seed(dk, alert_day, close_day, r):
        s.upsert_alert({
            "dedup_key": dk, "ts": f"2026-10-{alert_day:02d}T10:00:00+00:00",
            "timeframe": "1h", "channel": "strict",
            "symbol": "BTCUSDT", "side": "LONG", "grade": "B",
            "entry": 60000.0, "sl": 59400.0,
        })
        j.ensure_entry(dk, {"channel": "strict", "grade": "B"})
        j.close_trade(
            dedup_key=dk, result="WIN" if r > 0 else "LOSS", r_realized=r,
            close_price=60000.0,
            close_ts=datetime(2026, 10, close_day, 15, tzinfo=timezone.utc),
            size_usd=600.0, result_source="reconciler",
        )

    seed("k-in", 5, 5, 2.0)      # inside  [Oct 1, Oct 10)
    seed("k-out", 12, 12, -1.0)  # outside — must be excluded by until

    since = datetime(2026, 10, 1, tzinfo=timezone.utc)
    until = datetime(2026, 10, 10, tzinfo=timezone.utc)

    rows = s.per_tf_performance(since, until=until)
    assert len(rows) == 1 and rows[0]["n"] == 1 and rows[0]["net_r"] == 2.0

    perf = s.performance_metrics(since, until=until)
    assert perf["total_trades"] == 1 and perf["total_r"] == 2.0

    st = s.stats(since, until=until)
    assert sum(r["n"] for r in st["tf_ch_grade"]) == 1
    assert len(st["r_curve"]) == 1

    funnel = s.runner_funnel(since, until=until)
    assert funnel["totals"]["resolved"] == 1

    # No until → both rows count (rolling-window behavior unchanged)
    perf_all = s.performance_metrics(since)
    assert perf_all["total_trades"] == 2


# ============================================================================
# Agent key expiry summarizer (HL 180-day API wallet limit)
# ============================================================================

def test_summarize_agent_key_states():
    import os
    os.environ.setdefault("TV_WEBHOOK_SECRET", "test")
    os.environ.setdefault("ADMIN_SECRET", "test")
    from webhook_receiver import _summarize_agent_key
    now = 1_700_000_000_000
    day = 86_400_000
    agents = [
        {"address": "0xAbC123", "name": "bot", "validUntil": now + 90 * day},
        {"address": "0xSoon", "name": "old", "validUntil": now + 3 * day},
        {"address": "0xDead", "name": "rip", "validUntil": now - day},
        {"address": "0xNoExp", "name": "weird", "validUntil": None},
    ]
    assert _summarize_agent_key("0xabc123", agents, now)["status"] == "valid"
    assert _summarize_agent_key("0xabc123", agents, now)["days_left"] == 90.0
    assert _summarize_agent_key("0xSOON", agents, now)["status"] == "EXPIRES_SOON"
    assert _summarize_agent_key("0xdead", agents, now)["status"] == "EXPIRED"
    assert _summarize_agent_key("0xnoexp", agents, now)["status"] == "approved_no_expiry"
    # absent from the list = HL pruned it (expired) or never approved
    assert _summarize_agent_key("0xghost", agents, now)["status"] == "NOT_APPROVED_OR_EXPIRED"
    assert _summarize_agent_key(None, agents, now)["status"] == "no_key_configured"
    assert _summarize_agent_key("0xghost", [], now)["status"] == "NOT_APPROVED_OR_EXPIRED"


def test_check_sub_address():
    import os
    os.environ.setdefault("TV_WEBHOOK_SECRET", "test")
    os.environ.setdefault("ADMIN_SECRET", "test")
    from webhook_receiver import _check_sub_address
    subs = {"0xaaa1": "Slot 1", "0xbbb2": "Slot 2"}
    assert _check_sub_address("0xAAA1", subs) == "ok"
    assert _check_sub_address("0xdead", subs) == "NOT_A_SUBACCOUNT"
    assert _check_sub_address("", subs) == "MISSING"
    assert _check_sub_address("0xaaa1", None) == "unverified"


# ============================================================================
# TP reach replay (did price reach TP1 before the stop?)
# ============================================================================

def _c(h, l, t=0):
    return {"t": t, "h": str(h), "l": str(l)}


def test_replay_tp1_long_paths():
    import os
    os.environ.setdefault("TV_WEBHOOK_SECRET", "test")
    os.environ.setdefault("ADMIN_SECRET", "test")
    from webhook_receiver import _replay_tp1
    # LONG entry 100, SL 99 (R=1), TP1 102. Pierce = 0.05.
    # Pre-fill candle above entry is ignored even if it pokes TP1.
    r = _replay_tp1("LONG", 100, 99, 102, [
        _c(103, 101), _c(100.5, 99.9), _c(102.1, 100.2)])
    assert r["first"] == "tp1" and r["filled"]
    # Stop first.
    r = _replay_tp1("LONG", 100, 99, 102, [_c(100.5, 99.9), _c(101, 98.9)])
    assert r["first"] == "sl" and r["mfe_r"] == 1.0
    # Exact touch of TP1 without piercing does not count.
    r = _replay_tp1("LONG", 100, 99, 102, [_c(100.2, 99.95), _c(102.0, 100.5)])
    assert r["first"] == "neither"
    # Both in one candle.
    r = _replay_tp1("LONG", 100, 99, 102, [_c(100.2, 99.95), _c(102.5, 98.5)])
    assert r["first"] == "ambiguous"
    # Never filled.
    r = _replay_tp1("LONG", 100, 99, 102, [_c(103, 101)])
    assert r["filled"] is False


def test_replay_tp1_short_mirror():
    from webhook_receiver import _replay_tp1
    # SHORT entry 100, SL 101, TP1 98.
    r = _replay_tp1("SHORT", 100, 101, 98, [_c(100.1, 99.5), _c(99.6, 97.9)])
    assert r["first"] == "tp1"
    r = _replay_tp1("SHORT", 100, 101, 98, [_c(100.1, 99.5), _c(101.2, 99.4)])
    assert r["first"] == "sl"


def test_replay_interval_stays_within_hl_history():
    from webhook_receiver import _replay_interval
    now = 1_800_000_000_000
    day = 86_400_000
    assert _replay_interval(now - 2 * day, now) == "1m"
    assert _replay_interval(now - 5 * day, now) == "5m"
    assert _replay_interval(now - 20 * day, now) == "15m"
    assert _replay_interval(now - 40 * day, now) == "15m"
    assert _replay_interval(now - 90 * day, now) == "1h"


# ============================================================================
# Recompute-R fill collection (multi-fill closes, coin naming, accounts)
# ============================================================================

def _sui_trade_fills():
    """The 2026-11-29 SUI SHORT: maker entry + a stop-loss market close
    that filled in 9 pieces, all carrying the SL order's oid. HL truth:
    closedPnl -8.7378, fees 0.6032, net -9.3409."""
    fills = [{"tid": 1, "oid": 400, "coin": "SUI", "dir": "Open Short",
              "time": 1_000, "sz": "1503.5", "px": "0.6643",
              "closedPnl": "0", "fee": "0.1498"}]
    pnl = [-0.97] * 8 + [-0.9778]
    for i, p in enumerate(pnl):
        fills.append({"tid": 10 + i, "oid": 500, "coin": "SUI",
                      "dir": "Close Short", "time": 90_000 + i,
                      "sz": "167", "px": "0.670", "closedPnl": str(p),
                      "fee": str(round(0.4534 / 9, 6))})
    return fills


def test_collect_trade_fills_counts_every_piece_of_a_multi_fill_close():
    import os
    os.environ.setdefault("TV_WEBHOOK_SECRET", "test")
    os.environ.setdefault("ADMIN_SECRET", "test")
    from webhook_receiver import _collect_trade_fills
    fills = _sui_trade_fills()
    got = _collect_trade_fills(fills, ["400", "500"], "SUI", 0, 200_000)
    assert len(got) == 10
    net = sum(float(f["closedPnl"]) for f in got) - sum(float(f["fee"]) for f in got)
    assert net == pytest.approx(-9.3410, abs=0.002)


def test_collect_trade_fills_coin_fallback_uses_bare_coin():
    """Close by an unrecorded market order (manual/liquidation): only the
    coin window can find it, and it must match 'SUI', not 'SUIUSDT'."""
    from webhook_receiver import _collect_trade_fills
    fills = _sui_trade_fills()
    got = _collect_trade_fills(fills, ["400"], "SUI", 0, 200_000)
    assert len(got) == 10  # entry by oid + 9 closes by coin window
    # Outside the window: nothing extra.
    got = _collect_trade_fills(fills, ["400"], "SUI", 0, 50_000)
    assert len(got) == 1
    # Another coin's closes never leak in.
    other = [dict(f, coin="AVAX", tid=f["tid"] + 100) for f in fills[1:]]
    got = _collect_trade_fills(fills[:1] + other, ["400"], "SUI", 0, 200_000)
    assert len(got) == 1


def test_collect_trade_fills_dedupes_oid_and_window_matches():
    from webhook_receiver import _collect_trade_fills
    fills = _sui_trade_fills()
    got = _collect_trade_fills(fills + fills, ["400", "500"], "SUI", 0, 200_000)
    assert len(got) == 10


def test_reconcile_r_from_hl_end_to_end_multi_fill_stop(app):
    """The live incident end to end: journal says -0.0641R / -$0.52 for
    the SUI SHORT whose stop closed in 9 fills (HL truth -$9.34). The
    recompute must report ~-1.15R from ALL fills on the trade's own
    sub-account, and must not pick up a same-coin trade on another sub."""
    from types import SimpleNamespace
    from datetime import datetime, timezone, timedelta
    wr = app[1]
    with TestClient(app[0]) as client:
        now = datetime.now(timezone.utc)
        t0 = int((now - timedelta(hours=3)).timestamp() * 1000)
        sui = _sui_trade_fills()
        for f in sui:
            f["time"] += t0
        # Same coin, same time, DIFFERENT sub — must not leak in.
        intruder = [dict(f, tid=f["tid"] + 500, oid=900, closedPnl="25.0")
                    for f in sui[1:]]

        def _client(fills):
            return SimpleNamespace(
                cfg=SimpleNamespace(account_address="0xabc"),
                _info=SimpleNamespace(user_fills_by_time=lambda a, s: fills),
                _call=lambda fn, *a: _async_return(fn(*a)))

        master = _client([])
        subs = {}
        for name, fills in (("Slot 7", sui), ("Slot 8", intruder)):
            sid = wr.dashboard_store.add_sub_account(
                name=name, address="0x" + name[-1] * 40, agent_key=None,
                admin_secret=GOOD_ADMIN)
            subs[sid] = _client(fills)
        sid7 = min(subs)
        wr.app.state.engine = SimpleNamespace(
            client=master,
            _get_client_for_sub=lambda sid: subs.get(sid, master))

        dk = "SUIUSDT:15m:strict:London High (NY sweep):0.6656:t"
        placed = datetime.fromtimestamp((t0 - 30_000) / 1000, timezone.utc)
        closed = datetime.fromtimestamp((t0 + 200_000) / 1000, timezone.utc)
        wr.dashboard_store.upsert_alert({
            "dedup_key": dk, "ts": placed.isoformat(), "timeframe": "15m",
            "channel": "strict", "symbol": "SUIUSDT", "side": "SHORT",
            "grade": "B", "entry": 0.6643, "sl": 0.6697})
        wr.journal_store.ensure_entry(dk, {"channel": "strict", "grade": "B"})
        wr.dashboard_store.add_live_order({
            "alert_dedup_key": dk,
            "placed_at": placed.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "network": "mainnet", "symbol": "SUI", "side": "SELL",
            "order_type": "LIMIT", "qty": 1503.5, "price": 0.6643,
            "sl": 0.6697, "tp1": 0.65, "tp2": 0.64, "tp3": 0.63,
            "exchange_order_id": "400", "sl_oid": "500",
            "status": "closed", "sub_account_id": sid7})
        wr.journal_store.close_trade(dedup_key=dk, result="LOSS",
                                     r_realized=-0.0641, close_price=0.6643)
        with wr.dashboard_store._conn() as c:
            c.execute("UPDATE journal_entries SET closed_at=? WHERE alert_dedup_key=?",
                      [closed.isoformat(), dk])

        r = client.post("/admin/reconcile_r_from_hl?days=2&dry_run=true",
                        headers={"X-Admin-Secret": GOOD_ADMIN})
        assert r.status_code == 200, r.text
        ch = [x for x in r.json()["changes"] if x["dedup_key"] == dk]
        assert ch, r.json()
        assert ch[0]["matched_fills"] == 10
        assert ch[0]["hl_pnl_net"] == pytest.approx(-9.341, abs=0.01)
        assert ch[0]["new_r"] == pytest.approx(-9.341 / (1503.5 * 0.0054), abs=0.01)
        assert ch[0]["new_result"] == "LOSS"


async def _async_return(v):
    return v
