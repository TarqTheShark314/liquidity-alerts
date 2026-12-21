"""Phase B: deterministic tests for the execution engine.

A FakeHL client substitutes for HyperliquidClient — every test runs against
a known account state and a controllable response queue. The engine is the
unit under test; the SDK is not exercised here (covered by smoke-testing
once the user provisions a testnet wallet).
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from dashboard import Store
from execution.config import EngineConfig
from execution.engine import ExecutionEngine, _coin_from_symbol
from execution.models import OrderRequest, OrderResult


# ---------------------------- fixtures -----------------------------------

class FakeHL:
    """Minimal HL stand-in. Methods return canned values; tests tweak state
    on the instance to simulate equity drops, slippage, etc."""
    def __init__(self):
        self.equity = 10_000.0
        self.mark_prices: dict[str, float] = {"BTC": 50_000.0, "ETH": 3_000.0}
        self.placed: list[OrderRequest] = []
        # Phase B3: triggers + cleanup tracking. Tests can override
        # next_trigger_result / next_close_result mid-flow to simulate
        # partial-failure scenarios.
        self.triggers: list[dict] = []
        self.cancels: list[tuple[str, str]] = []
        self.closes: list[tuple[str, bool, float]] = []
        self.next_result: OrderResult = OrderResult(
            status="open", exchange_order_id="oid-1",
        )
        self.next_trigger_result: OrderResult = OrderResult(
            status="open", exchange_order_id="trig-1",
        )
        self.next_close_result: OrderResult = OrderResult(
            status="filled", exchange_order_id="close-1", filled_qty=0.0,
        )
        # If set, the Nth trigger call returns this instead. Used to fail
        # the SL leg specifically or the second TP leg specifically.
        self.fail_trigger_n: int | None = None

    async def get_account_equity_usd(self) -> float:
        return self.equity

    async def get_mark_price(self, symbol: str) -> float:
        return self.mark_prices[symbol]

    async def list_open_positions(self):
        return []

    async def place_order(self, req: OrderRequest) -> OrderResult:
        self.placed.append(req)
        return self.next_result

    async def place_trigger_order(self, *, coin, close_side_is_buy, qty,
                                   trigger_px, tpsl, is_market=True):
        idx = len(self.triggers)
        self.triggers.append({
            "coin": coin, "close_is_buy": close_side_is_buy,
            "qty": qty, "trigger_px": trigger_px, "tpsl": tpsl,
        })
        if self.fail_trigger_n is not None and idx == self.fail_trigger_n:
            return OrderResult(status="rejected", exchange_order_id=None,
                                error_msg="simulated failure")
        # Use the index to make oids unique across legs
        return OrderResult(status=self.next_trigger_result.status,
                            exchange_order_id=f"trig-{idx}",
                            error_msg=self.next_trigger_result.error_msg)

    async def cancel_order(self, symbol: str, oid: str) -> bool:
        self.cancels.append((symbol, oid))
        return True

    async def update_leverage(self, coin: str, leverage: int,
                                is_cross: bool = True) -> bool:
        self.leverage_calls = getattr(self, "leverage_calls", [])
        self.leverage_calls.append((coin, leverage, is_cross))
        return True

    async def close_position_market(self, coin, close_side_is_buy, qty):
        self.closes.append((coin, close_side_is_buy, qty))
        return self.next_close_result

    async def cancel_all_for_account(self) -> int:
        # Tests can pre-set self.cancel_all_count to control return value;
        # default 0 keeps existing tests working.
        return getattr(self, "cancel_all_count", 0)


@pytest.fixture
def store(tmp_path):
    return Store(tmp_path / "engine.db")


def _cfg(**overrides) -> EngineConfig:
    base = dict(
        network="testnet",
        account_address="0xdead",        # truthy so has_credentials=True
        agent_private_key="0xbeef",
        risk_pct_per_trade=1.0,
        max_position_usd=500.0,
        min_account_equity_usd=50.0,
        max_concurrent_positions=2,
        max_trades_per_day=4,
        max_entry_slippage_r=0.5,
    )
    base.update(overrides)
    return EngineConfig(**base)


def _alert(**over) -> dict[str, Any]:
    base = {
        "dedup_key": "k1",
        "symbol": "BTCUSDT",
        "side": "LONG",
        "entry": 50_000.0,
        "sl":    49_500.0,   # risk = 500
        "tp1":   51_000.0,
        "tp2":   51_500.0,
        "tp3":   52_000.0,
        "channel": "strict",
        "grade": "A+",
        "timeframe": "5m",  # matches the default _make_engine allowlist
    }
    base.update(over)
    return base


async def _make_engine(store, mode="paper", strategies=("5m:strict",), **cfg_over):
    cfg = _cfg(**cfg_over)
    eng = ExecutionEngine(store, cfg, client=FakeHL())
    await eng.start()
    store.set_engine_mode(mode, actor_ip="test")
    # Most tests don't care about per-(TF, ch) gating — default to a
    # permissive allowlist so existing tests still trade. Tests that
    # specifically exercise the strategy gate override this.
    if strategies is not None:
        store.update_engine_config(allowed_strategies=list(strategies))
    return eng


def _alert_with_tf(tf="5m", **over):
    """Default _alert() doesn't include timeframe; tests that exercise the
    strategy gate need it. Keep _alert() unchanged so existing tests keep
    working with the default '5m:strict' allowlist."""
    a = _alert(**over)
    a["timeframe"] = tf
    return a


# ---------------------------- mode gating -----------------------------------

@pytest.mark.asyncio
async def test_off_mode_does_nothing(store):
    eng = await _make_engine(store, mode="off")
    result = await eng.process_setup(_alert())
    assert result is None
    assert eng.client.placed == []
    # off-mode is a no-op: no row in executed_setups either.
    assert store.list_executions() == []


@pytest.mark.asyncio
async def test_paper_mode_places_simulated_order(store):
    eng = await _make_engine(store, mode="paper")
    res = await eng.process_setup(_alert())
    assert isinstance(res, OrderResult)
    assert res.status == "filled"
    assert res.exchange_order_id.startswith("paper-")
    # Paper mode must NOT call the live client.
    assert eng.client.placed == []
    # But it MUST record the execution + a live_orders row.
    assert len(store.list_executions()) == 1
    assert len(store.list_live_orders()) == 1


@pytest.mark.asyncio
async def test_live_mode_calls_exchange(store):
    eng = await _make_engine(store, mode="live")
    res = await eng.process_setup(_alert())
    assert res.status == "open"
    assert eng.client.placed and eng.client.placed[0].symbol == "BTC"


# ---------------------------- channel + grade gates -----------------------

@pytest.mark.asyncio
async def test_b_grade_is_rejected(store):
    eng = await _make_engine(store, mode="live")
    res = await eng.process_setup(_alert(grade="B"))
    assert res.reason == "grade_not_allowed"


@pytest.mark.asyncio
async def test_b_grade_traded_when_dashboard_allows(store):
    """User can dashboard-override allowed_grades to include B / C grades,
    matching the paper tracker's 'everything except Fail' behavior."""
    eng = await _make_engine(store, mode="live")
    # Default cfg.allowed_grades=("A+","A") would block B; live override wins.
    store.update_engine_config(allowed_grades=["A+", "A", "B", "C"])
    res = await eng.process_setup(_alert(grade="B"))
    assert isinstance(res, OrderResult), f"expected OrderResult, got {res!r}"


@pytest.mark.asyncio
async def test_fail_grade_still_blocked_when_not_in_dashboard_allowlist(store):
    """If user enables A+/A/B/C but NOT Fail, Fail-graded alerts still reject."""
    eng = await _make_engine(store, mode="live")
    store.update_engine_config(allowed_grades=["A+", "A", "B", "C"])
    res = await eng.process_setup(_alert(grade="Fail"))
    assert res.reason == "grade_not_allowed"


@pytest.mark.asyncio
async def test_ungraded_alert_uses_none_sentinel(store):
    """Alerts with no grade get treated as '(none)' for matching, so they
    can be explicitly opted in via the dashboard (paranoid default: opt-out)."""
    eng = await _make_engine(store, mode="live")
    # Default doesn't include (none) -> rejects
    store.update_engine_config(allowed_grades=["A+", "A"])
    res = await eng.process_setup(_alert(grade=None))
    assert res.reason == "grade_not_allowed"
    assert "(none)" in res.detail
    # Opt in -> trades through
    eng.client.placed.clear()
    store.update_engine_config(allowed_grades=["A+", "A", "(none)"])
    res = await eng.process_setup(_alert(dedup_key="k2", grade=None))
    assert isinstance(res, OrderResult)


# ---------------------------- idempotency ----------------------------------

@pytest.mark.asyncio
async def test_same_alert_twice_places_only_one_order(store):
    """The CRITICAL invariant. Re-firing a detector alert after a restart
    must not duplicate the trade — that's the bug fired_setups.json can't
    protect against in ephemeral storage."""
    eng = await _make_engine(store, mode="live")
    a = _alert()
    r1 = await eng.process_setup(a)
    r2 = await eng.process_setup(a)
    assert r1.status == "open"
    assert r2 is None
    assert len(eng.client.placed) == 1


@pytest.mark.asyncio
async def test_different_dedup_keys_both_fire(store):
    eng = await _make_engine(store, mode="live")
    await eng.process_setup(_alert(dedup_key="k1"))
    await eng.process_setup(_alert(dedup_key="k2"))
    assert len(eng.client.placed) == 2


# ---------------------------- risk caps -----------------------------------

@pytest.mark.asyncio
async def test_concurrent_positions_cap(store):
    eng = await _make_engine(store, mode="live", max_concurrent_positions=1)
    await eng.process_setup(_alert(dedup_key="k1"))
    res2 = await eng.process_setup(_alert(dedup_key="k2"))
    assert res2.reason == "max_concurrent_positions"


@pytest.mark.asyncio
async def test_daily_trade_count_cap(store):
    # max_concurrent_positions is generous so the daily cap is the
    # binding constraint we're testing here. In paper mode every order
    # immediately status='filled', and filled rows count toward
    # concurrent — without lifting that cap we'd hit it first.
    eng = await _make_engine(store, mode="paper", max_trades_per_day=2,
                              max_concurrent_positions=100)
    await eng.process_setup(_alert(dedup_key="k1"))
    await eng.process_setup(_alert(dedup_key="k2"))
    res = await eng.process_setup(_alert(dedup_key="k3"))
    assert res.reason == "max_trades_per_day"


@pytest.mark.asyncio
async def test_max_position_usd_zero_means_unlimited(store):
    """max_position_usd=0 in dashboard skips the notional cap entirely.
    With equity-based risk and tight stops, the resulting position can
    exceed any sane USD cap — operator opts in to pure risk-pct sizing."""
    eng = await _make_engine(store, mode="live",
                              risk_pct_per_trade=2.0, max_position_usd=100)
    eng.client.equity = 10_000  # large equity
    # 2% of $10k = $200 risk. risk_per_unit = 500. qty = 0.4 BTC.
    # Without cap-disable, this would cap at max_position_usd=100 -> qty 0.002.
    store.update_engine_config(max_position_usd=0)
    await eng.process_setup(_alert())
    # qty should be 0.4 (unlimited), not 0.002 (capped)
    assert eng.client.placed[0].qty == pytest.approx(0.4, abs=1e-4)


@pytest.mark.asyncio
async def test_zero_in_dashboard_means_unlimited_concurrent(store):
    """Setting max_concurrent_positions=0 in the dashboard = unlimited.
    The engine should skip the check entirely, ignoring even very low
    env-driven cfg values."""
    eng = await _make_engine(store, mode="paper", max_concurrent_positions=1)
    store.update_engine_config(max_concurrent_positions=0)
    # First two trades open simultaneously without hitting the cap
    await eng.process_setup(_alert(dedup_key="a"))
    res = await eng.process_setup(_alert(dedup_key="b"))
    assert isinstance(res, OrderResult), f"expected OrderResult, got {res!r}"


@pytest.mark.asyncio
async def test_zero_in_dashboard_means_unlimited_daily(store):
    """Same idea for max_trades_per_day=0."""
    eng = await _make_engine(store, mode="paper", max_trades_per_day=2,
                              max_concurrent_positions=100)
    store.update_engine_config(max_trades_per_day=0, max_concurrent_positions=0)
    # 5 trades go through despite env cap of 2
    for k in ("k1", "k2", "k3", "k4", "k5"):
        res = await eng.process_setup(_alert(dedup_key=k))
        assert isinstance(res, OrderResult), f"trade {k} rejected: {res!r}"


@pytest.mark.asyncio
async def test_first_trade_of_day_not_self_rejected_with_cap_1(store):
    """REGRESSION: with MAX_TRADES_PER_DAY=1, the very first trade of the
    day must not reject itself. The cap check counts pending+placed rows
    in executed_setups, and the engine writes a 'pending' row BEFORE the
    cap check runs — so without excluding the current attempt's own row,
    every first-trade-of-day would self-reject."""
    eng = await _make_engine(store, mode="paper", max_trades_per_day=1)
    res = await eng.process_setup(_alert())
    assert isinstance(res, OrderResult), f"expected OrderResult, got {res!r}"
    assert res.status == "filled"
    # Second trade of same day should now reject (the first one is now
    # 'placed', and that counts).
    res2 = await eng.process_setup(_alert(dedup_key="k2"))
    assert getattr(res2, "reason", None) == "max_trades_per_day"


@pytest.mark.asyncio
async def test_min_equity_floor(store):
    eng = await _make_engine(store, mode="live", min_account_equity_usd=100.0)
    eng.client.equity = 50.0
    res = await eng.process_setup(_alert())
    assert res.reason == "min_equity"


# ---------------------------- min-SL floor (slippage guard) -------------

@pytest.mark.asyncio
async def test_allowed_side_filter_pauses_one_direction(store):
    """Per-side circuit breaker — set allowed_side='short_only' and
    LONGs get rejected at the engine with reason='direction_disabled'.
    Inverse for 'long_only'. 'both' (default) lets everything through."""
    eng = await _make_engine(store, mode="live")
    eng.client.equity = 10_000

    # Default ('both') — LONG goes through (gets sized + placed)
    res_default = await eng.process_setup(_alert(dedup_key="k-default"))
    assert getattr(res_default, "reason", None) != "direction_disabled"

    # short_only — LONGs rejected
    store.update_engine_config(allowed_side="short_only")
    res_long = await eng.process_setup(_alert(dedup_key="k-long-blocked"))
    assert res_long is not None
    assert res_long.reason == "direction_disabled"
    # SHORTs go through
    res_short = await eng.process_setup(_alert(
        dedup_key="k-short-ok", side="SHORT",
        sl=50_500.0, tp1=49_000.0, tp2=48_500.0, tp3=48_000.0))
    assert getattr(res_short, "reason", None) != "direction_disabled"

    # long_only — inverse
    store.update_engine_config(allowed_side="long_only")
    res_short2 = await eng.process_setup(_alert(
        dedup_key="k-short-blocked", side="SHORT",
        sl=50_500.0, tp1=49_000.0, tp2=48_500.0, tp3=48_000.0))
    assert res_short2 is not None
    assert res_short2.reason == "direction_disabled"
    res_long2 = await eng.process_setup(_alert(dedup_key="k-long-ok"))
    assert getattr(res_long2, "reason", None) != "direction_disabled"

    # Reset to both — everything goes through
    store.update_engine_config(allowed_side="both")
    res_both = await eng.process_setup(_alert(dedup_key="k-both"))
    assert getattr(res_both, "reason", None) != "direction_disabled"


# ---------------------------- correlated-entry guard ------------------------

def _upsert_alert_row(store, dedup_key, symbol, side, level_name, tf="5m"):
    """Minimal alerts row so the guard's live_orders↔alerts join resolves
    level_name/side for a previously placed order."""
    store.upsert_alert({
        "dedup_key": dedup_key,
        "ts": datetime.now(timezone.utc).isoformat(),
        "timeframe": tf, "channel": "strict",
        "symbol": symbol, "side": side, "level_name": level_name,
    })


ETH_LONG_GEOM = dict(entry=3_000.0, sl=2_970.0,
                     tp1=3_060.0, tp2=3_090.0, tp3=3_120.0)


@pytest.mark.asyncio
async def test_correlated_entry_blocks_cross_symbol_same_level(store):
    """June-24 regression: same (level_name, side) on a second symbol
    within the window must reject with reason='correlated_entry'."""
    eng = await _make_engine(store)
    lvl = "London Low (NY sweep)"
    _upsert_alert_row(store, "btc-1", "BTCUSDT", "LONG", lvl)
    r1 = await eng.process_setup(_alert(
        dedup_key="btc-1", level_name=lvl))
    assert getattr(r1, "reason", None) is None, f"first trade rejected: {r1}"

    _upsert_alert_row(store, "eth-1", "ETHUSDT", "LONG", lvl)
    r2 = await eng.process_setup(_alert(
        dedup_key="eth-1", symbol="ETHUSDT", level_name=lvl,
        **ETH_LONG_GEOM))
    assert r2 is not None and r2.reason == "correlated_entry", (
        f"expected correlated_entry, got {r2!r}")


@pytest.mark.asyncio
async def test_correlated_entry_blocks_cross_tf_same_symbol(store):
    """'Asian High 5m+30m SHORT' cluster: same level+side on another TF
    of the SAME symbol is also one idea — must reject."""
    eng = await _make_engine(store, strategies=["5m:strict", "30m:strict"])
    lvl = "Asian High (London sweep)"
    short_geom = dict(side="SHORT", sl=50_500.0,
                      tp1=49_000.0, tp2=48_500.0, tp3=48_000.0)
    _upsert_alert_row(store, "btc-5m", "BTCUSDT", "SHORT", lvl, tf="5m")
    r1 = await eng.process_setup(_alert(
        dedup_key="btc-5m", level_name=lvl, **short_geom))
    assert getattr(r1, "reason", None) is None

    _upsert_alert_row(store, "btc-30m", "BTCUSDT", "SHORT", lvl, tf="30m")
    r2 = await eng.process_setup(_alert(
        dedup_key="btc-30m", timeframe="30m", level_name=lvl, **short_geom))
    assert r2 is not None and r2.reason == "correlated_entry"


@pytest.mark.asyncio
async def test_correlated_entry_allows_opposite_side(store):
    """Same level but opposite side is a different idea — must pass."""
    eng = await _make_engine(store)
    lvl = "PDH"
    _upsert_alert_row(store, "btc-short", "BTCUSDT", "SHORT", lvl)
    r1 = await eng.process_setup(_alert(
        dedup_key="btc-short", level_name=lvl, side="SHORT",
        sl=50_500.0, tp1=49_000.0, tp2=48_500.0, tp3=48_000.0))
    assert getattr(r1, "reason", None) is None

    _upsert_alert_row(store, "eth-long", "ETHUSDT", "LONG", lvl)
    r2 = await eng.process_setup(_alert(
        dedup_key="eth-long", symbol="ETHUSDT", level_name=lvl,
        **ETH_LONG_GEOM))
    assert getattr(r2, "reason", None) != "correlated_entry"


@pytest.mark.asyncio
async def test_correlated_entry_window_zero_disables(store):
    """correlated_entry_window_minutes=0 turns the guard off."""
    eng = await _make_engine(store)
    store.update_engine_config(correlated_entry_window_minutes=0)
    lvl = "London Low (NY sweep)"
    _upsert_alert_row(store, "btc-1", "BTCUSDT", "LONG", lvl)
    r1 = await eng.process_setup(_alert(dedup_key="btc-1", level_name=lvl))
    assert getattr(r1, "reason", None) is None

    _upsert_alert_row(store, "eth-1", "ETHUSDT", "LONG", lvl)
    r2 = await eng.process_setup(_alert(
        dedup_key="eth-1", symbol="ETHUSDT", level_name=lvl,
        **ETH_LONG_GEOM))
    assert getattr(r2, "reason", None) != "correlated_entry"


@pytest.mark.asyncio
async def test_correlated_entry_allows_outside_window(store):
    """An order older than the window doesn't block a fresh retest."""
    eng = await _make_engine(store)
    lvl = "London Low (NY sweep)"
    _upsert_alert_row(store, "btc-1", "BTCUSDT", "LONG", lvl)
    r1 = await eng.process_setup(_alert(dedup_key="btc-1", level_name=lvl))
    assert getattr(r1, "reason", None) is None
    # Backdate the placed order past the 20-min default window.
    orders = store.list_live_orders()
    assert orders, "expected a live_orders row from the first trade"
    old_ts = (datetime.now(timezone.utc) - timedelta(minutes=90)).isoformat()
    store.update_live_order(orders[0]["id"], placed_at=old_ts)

    _upsert_alert_row(store, "eth-1", "ETHUSDT", "LONG", lvl)
    r2 = await eng.process_setup(_alert(
        dedup_key="eth-1", symbol="ETHUSDT", level_name=lvl,
        **ETH_LONG_GEOM))
    assert getattr(r2, "reason", None) != "correlated_entry"


@pytest.mark.asyncio
async def test_correlated_entry_skips_alerts_without_level(store):
    """Synthetic/test alerts without level_name skip the guard silently
    (existing test-trade and smoke-test paths must keep working)."""
    eng = await _make_engine(store)
    r = await eng.process_setup(_alert(dedup_key="no-level"))
    assert getattr(r, "reason", None) != "correlated_entry"


@pytest.mark.asyncio
async def test_sl_too_tight_rejected_per_tf_floor(store):
    """5m default floor = 0.4%. An alert with SL distance 0.2% must reject."""
    eng = await _make_engine(store, mode="live")
    # entry=50000, sl=49900 -> 0.2% stop, below 5m floor of 0.4%
    res = await eng.process_setup(_alert(sl=49_900.0))
    assert res is not None
    assert res.reason == "sl_too_tight", (
        f"expected sl_too_tight, got {res.reason}: {res.detail}")
    assert "0.200%" in res.detail
    assert "0.40%" in res.detail


@pytest.mark.asyncio
async def test_sl_at_floor_passes(store):
    """Stop exactly at the 5m floor (0.4%) should pass; the floor is a
    minimum, not a strict inequality. entry=50000, sl=49800 = 0.4%."""
    eng = await _make_engine(store, mode="live", risk_pct_per_trade=1.0,
                              max_position_usd=10_000_000)
    eng.client.equity = 10_000
    res = await eng.process_setup(_alert(sl=49_800.0))
    # The trade should proceed past this gate (whatever else happens
    # downstream — bracket placement etc. is fine in paper/fake HL).
    assert getattr(res, "reason", None) != "sl_too_tight"


@pytest.mark.asyncio
async def test_sl_floor_tf_scaled(store):
    """A 0.5% stop is too tight on 1h (floor 0.7%) but fine on 5m (floor 0.4%)."""
    eng = await _make_engine(store, mode="live",
                              strategies=("5m:strict", "1h:strict"))
    eng.client.equity = 10_000
    # 1h: 0.5% stop < 0.7% floor → reject
    res_1h = await eng.process_setup(
        _alert(dedup_key="k1h", timeframe="1h", sl=49_750.0))
    assert getattr(res_1h, "reason", None) == "sl_too_tight"
    # 5m: 0.5% stop > 0.4% floor → fine
    res_5m = await eng.process_setup(
        _alert(dedup_key="k5m", timeframe="5m", sl=49_750.0))
    assert getattr(res_5m, "reason", None) != "sl_too_tight"


@pytest.mark.asyncio
async def test_sl_floor_override_takes_precedence(store):
    """Live engine_state.min_sl_pct_of_entry override applies across
    every TF (a single global floor). Set it to 1.5% — that's above
    even the 1d default (1.0%) — and assert every trade rejects."""
    eng = await _make_engine(store, mode="live")
    store.update_engine_config(min_sl_pct_of_entry=0.015)
    res = await eng.process_setup(_alert())  # default 1% stop
    assert getattr(res, "reason", None) == "sl_too_tight"
    assert "engine config override" in res.detail


# ---------------------------- sizing -----------------------------------

@pytest.mark.asyncio
async def test_position_size_uses_risk_per_unit(store):
    """qty = (equity * risk_pct%) / |entry-sl|. 10_000 * 1% / 500 = 0.2."""
    eng = await _make_engine(store, mode="live",
                              risk_pct_per_trade=1.0, max_position_usd=10_000_000)
    eng.client.equity = 10_000
    await eng.process_setup(_alert())
    assert eng.client.placed[0].qty == pytest.approx(0.2, abs=1e-4)


@pytest.mark.asyncio
async def test_position_size_capped_by_max_usd(store):
    """If unconstrained sizing would exceed max_position_usd, cap it.
    max=$500, entry=$50_000 -> cap qty 0.01 regardless of risk math."""
    eng = await _make_engine(store, mode="live",
                              max_position_usd=500.0, risk_pct_per_trade=10.0)
    eng.client.equity = 1_000_000  # huge equity to force the cap path
    await eng.process_setup(_alert())
    assert eng.client.placed[0].qty == pytest.approx(0.01, abs=1e-4)


# ---------------------------- slippage ----------------------------------

@pytest.mark.asyncio
async def test_slippage_within_tolerance(store):
    """LONG: mark slightly above entry (waiting for pullback) — within
    tolerance of 0.5R."""
    eng = await _make_engine(store, mode="live", max_entry_slippage_r=0.5)
    eng.client.mark_prices["BTC"] = 50_100.0   # 100 / 500 = 0.2R, OK
    res = await eng.process_setup(_alert())
    assert isinstance(res, OrderResult)


@pytest.mark.asyncio
async def test_slippage_exceeds_tolerance(store):
    """LONG: mark too far above entry — pullback needed > 0.5R, reject."""
    eng = await _make_engine(store, mode="live", max_entry_slippage_r=0.5)
    eng.client.mark_prices["BTC"] = 50_400.0   # 400 / 500 = 0.8R, REJECT
    res = await eng.process_setup(_alert())
    assert res.reason == "slippage_too_high"


@pytest.mark.asyncio
async def test_slippage_favorable_direction_long_allowed(store):
    """REGRESSION: LONG with mark BELOW entry should NOT reject. The limit
    would fill immediately at a better-than-planned price; the setup is
    still valid. Previously the symmetric |mark-entry| check rejected
    this case as 'slippage_too_high' even though it's favorable."""
    eng = await _make_engine(store, mode="live", max_entry_slippage_r=0.5)
    # entry=50000, sl=49500, mark=49800 -> 200 below entry, 300 above sl
    eng.client.mark_prices["BTC"] = 49_800.0
    res = await eng.process_setup(_alert())
    assert isinstance(res, OrderResult), f"expected OrderResult, got {res!r}"


@pytest.mark.asyncio
async def test_slippage_favorable_direction_short_allowed(store):
    """SHORT mirror: mark ABOVE entry is favorable — limit SELL fills
    immediately at a better-than-planned price."""
    eng = await _make_engine(store, mode="live", max_entry_slippage_r=0.5)
    # SHORT: entry=50000, sl=50500, mark=50200 -> 200 above entry, 300 below sl
    eng.client.mark_prices["BTC"] = 50_200.0
    res = await eng.process_setup(_alert(
        side="SHORT", entry=50_000, sl=50_500,
        tp1=49_000, tp2=48_500, tp3=48_000,
    ))
    assert isinstance(res, OrderResult), f"expected OrderResult, got {res!r}"


@pytest.mark.asyncio
async def test_setup_invalidated_long_below_sl(store):
    """LONG: price has already breached SL — placing the limit now would
    fill at a worse-than-entry price AND immediately trigger SL. Reject."""
    eng = await _make_engine(store, mode="live")
    # entry=50000, sl=49500, mark=49400 -> below SL
    eng.client.mark_prices["BTC"] = 49_400.0
    res = await eng.process_setup(_alert())
    assert res.reason == "setup_invalidated"


@pytest.mark.asyncio
async def test_setup_invalidated_short_above_sl(store):
    """SHORT mirror: price has rallied above the SL level."""
    eng = await _make_engine(store, mode="live")
    eng.client.mark_prices["BTC"] = 50_600.0
    res = await eng.process_setup(_alert(
        side="SHORT", entry=50_000, sl=50_500,
        tp1=49_000, tp2=48_500, tp3=48_000,
    ))
    assert res.reason == "setup_invalidated"


@pytest.mark.asyncio
async def test_slippage_short_wrong_direction(store):
    """SHORT: mark too far BELOW entry — would need unreasonable rally
    to reach the limit. Reject."""
    eng = await _make_engine(store, mode="live", max_entry_slippage_r=0.5)
    # SHORT entry=50000, sl=50500, mark=49600 -> need $400 rally vs $500 risk = 0.8R
    eng.client.mark_prices["BTC"] = 49_600.0
    res = await eng.process_setup(_alert(
        side="SHORT", entry=50_000, sl=50_500,
        tp1=49_000, tp2=48_500, tp3=48_000,
    ))
    assert res.reason == "slippage_too_high"


@pytest.mark.asyncio
async def test_live_slippage_override(store):
    """Dashboard override on max_entry_slippage_r takes precedence over
    the env-driven cfg default. A setup that would reject at the env
    0.5R cap should pass after lowering to e.g. 1.5R."""
    eng = await _make_engine(store, mode="live", max_entry_slippage_r=0.5)
    # Mark $400 above entry — needs 0.8R retracement, rejects at 0.5R cap
    eng.client.mark_prices["BTC"] = 50_400.0
    res = await eng.process_setup(_alert())
    assert getattr(res, "reason", None) == "slippage_too_high"
    # Now loosen via dashboard
    eng.client.placed.clear()
    store.update_engine_config(max_entry_slippage_r=1.5)
    res2 = await eng.process_setup(_alert(dedup_key="k2"))
    assert isinstance(res2, OrderResult), f"expected OrderResult, got {res2!r}"


# ---------------------------- side translation ------------------------------

@pytest.mark.asyncio
async def test_short_alert_becomes_sell_order(store):
    eng = await _make_engine(store, mode="live")
    await eng.process_setup(_alert(side="SHORT", entry=50_000, sl=50_500,
                                    tp1=49_000, tp2=48_500, tp3=48_000))
    assert eng.client.placed[0].side == "SELL"


def test_coin_from_symbol():
    assert _coin_from_symbol("BTCUSDT") == "BTC"
    assert _coin_from_symbol("ETHUSDT") == "ETH"
    assert _coin_from_symbol("BTC") == "BTC"


# ---------------------------- credentials guard --------------------------

@pytest.mark.asyncio
async def test_live_without_creds_refuses(store):
    """If somehow live mode is enabled but creds are missing (env var got
    unset between mode change and a setup), the engine refuses cleanly."""
    cfg = _cfg(account_address="", agent_private_key="")  # no creds
    eng = ExecutionEngine(store, cfg, client=None)
    await eng.start()
    store.set_engine_mode("live", actor_ip="test")
    # Need to pass the strategy gate to reach the creds check.
    store.update_engine_config(allowed_strategies=["5m:strict"])
    res = await eng.process_setup(_alert())
    assert res.reason == "live_creds_missing"


# ============================================================================
#                  Phase B6: sub-account routing
# ============================================================================

@pytest.mark.asyncio
async def test_no_subs_configured_uses_master(store):
    """Backward-compat: when no sub-accounts exist, engine trades on
    master account (sub_account_id=None)."""
    eng = await _make_engine(store, mode="live")
    await eng.process_setup(_alert())
    orders = store.list_live_orders()
    assert len(orders) == 1
    assert orders[0]["sub_account_id"] is None


@pytest.mark.asyncio
async def test_cancel_all_iterates_subs_not_just_master(store):
    """Regression: kill switch previously only cancelled on master. With
    sub-accounts now routing trades, the cancel must hit each sub-client
    too. Otherwise orders on subs keep resting (and potentially filling)
    after the kill switch trips."""
    sub1_id = store.add_sub_account(name="slot-1", address="0x" + "a" * 40,
                                      agent_key=None, admin_secret="t")
    sub2_id = store.add_sub_account(name="slot-2", address="0x" + "b" * 40,
                                      agent_key=None, admin_secret="t")
    master = FakeHL()
    master.cancel_all_count = 0  # master has nothing
    sub1 = FakeHL(); sub1.cancel_all_count = 3
    sub2 = FakeHL(); sub2.cancel_all_count = 2
    eng = ExecutionEngine(store, _cfg(), client=master, admin_secret="t")
    await eng.start()
    eng._sub_clients[sub1_id] = sub1
    eng._sub_clients[sub2_id] = sub2
    total = await eng.cancel_all()
    # Master (0) + sub1 (3) + sub2 (2) = 5
    assert total == 5


@pytest.mark.asyncio
async def test_engine_sets_leverage_before_placing_order(store):
    """Engine should call update_leverage on the trading client BEFORE
    placing the entry. Otherwise HL's default 1x leverage causes
    'insufficient margin' rejections on sub-accounts with small equity."""
    eng = await _make_engine(store, mode="live", default_leverage=15)
    eng.client.equity = 10_000
    await eng.process_setup(_alert())
    assert hasattr(eng.client, "leverage_calls"), \
        "engine should have called update_leverage on the client"
    # Should be called with BTC + the configured leverage + cross margin
    assert eng.client.leverage_calls == [("BTC", 15, True)]


@pytest.mark.asyncio
async def test_concurrent_alerts_go_to_different_subs(store):
    """Regression: 5m strict + 5m loose firing on the same bar both
    landed on Slot 1 because _pick_sub_account raced (both saw the sub
    as free before either persisted a row). The order_pick_lock now
    serializes the critical section so the second alert correctly sees
    the first as having claimed Slot 1, and picks Slot 2.

    To exercise the race, the FakeHL place_order awaits a brief sleep
    so the event loop yields between the two flows. Without the lock,
    both flows would see Slot 1 as free before either persisted; with
    the lock, the second flow waits and sees the persisted row."""
    import asyncio as _asyncio
    sub1_id = store.add_sub_account(name="slot-1", address="0x" + "a" * 40,
                                      agent_key=None, admin_secret="t",
                                      allocation_priority=10)
    sub2_id = store.add_sub_account(name="slot-2", address="0x" + "b" * 40,
                                      agent_key=None, admin_secret="t",
                                      allocation_priority=20)
    class YieldingHL(FakeHL):
        async def place_order(self, req):
            # Force a yield mid-flow to make the race deterministic
            await _asyncio.sleep(0.01)
            return await super().place_order(req)
    eng = ExecutionEngine(store, _cfg(), client=YieldingHL(),
                           admin_secret="t")
    await eng.start()
    eng._sub_clients[sub1_id] = eng.client
    eng._sub_clients[sub2_id] = eng.client
    store.set_engine_mode("live", actor_ip="test")
    store.update_engine_config(allowed_strategies=["5m:strict", "15m:strict"])
    alert_a = _alert(dedup_key="alert-A", channel="strict")
    alert_b = _alert(dedup_key="alert-B", channel="strict")
    alert_a["timeframe"] = "5m"
    alert_b["timeframe"] = "15m"
    await _asyncio.gather(eng.process_setup(alert_a), eng.process_setup(alert_b))
    orders = store.list_live_orders()
    assert len(orders) == 2
    sub_ids = sorted(o["sub_account_id"] for o in orders)
    # Critical assertion: the two alerts MUST land on different subs
    assert sub_ids == [sub1_id, sub2_id], (
        f"both alerts landed on the same sub! got sub_ids={sub_ids}")


@pytest.mark.asyncio
async def test_position_size_uses_sub_equity_not_master(store):
    """Regression: engine was sizing against master's equity even when
    the trade was routed to a sub-account. With master at $1.27 and
    sub at $22, the engine produced 0.00118 ETH orders that violated
    HL's $10 notional minimum and got rejected by the exchange."""
    class _SubLike:
        def __init__(self, equity):
            self.equity = equity
        async def get_account_equity_usd(self):
            return self.equity
    sub_id = store.add_sub_account(
        name="slot-1", address="0x" + "a" * 40,
        agent_key=None, admin_secret="t",
    )
    master = FakeHL()
    master.equity = 1.27   # master holds fee dust
    eng = ExecutionEngine(store, _cfg(risk_pct_per_trade=2.0,
                                        min_account_equity_usd=1.0),
                           client=master, admin_secret="t")
    await eng.start()
    store.set_engine_mode("live", actor_ip="test")
    store.update_engine_config(allowed_strategies=["5m:strict"])
    # Sub client has REAL equity. If engine queries master, it'll get
    # $1.27 -> tiny qty -> $10-min rejection. If engine queries sub,
    # it'll get $22 -> sufficient qty.
    sub_client = FakeHL()
    sub_client.equity = 22.0
    eng._sub_clients[sub_id] = sub_client
    await eng.process_setup(_alert())
    orders = store.list_live_orders()
    assert len(orders) == 1
    # With $22 * 2% / |50000-49500| = $0.44 / $500 = 0.00088 BTC. NOT
    # the $1.27-equity-based 0.00005 BTC. We're not asserting an exact
    # number — just that qty matches the SUB equity, not master.
    expected_qty = (22.0 * 0.02) / 500.0  # 0.00088
    assert orders[0]["qty"] == pytest.approx(expected_qty, abs=1e-5)
    assert orders[0]["sub_account_id"] == sub_id


@pytest.mark.asyncio
async def test_first_free_sub_account_picked(store):
    """One sub-account configured, no key (use master). Engine picks it
    and persists sub_account_id on the live_orders row."""
    sub_id = store.add_sub_account(
        name="slot-1", address="0x" + "a" * 40,
        agent_key=None, admin_secret="t",
    )
    eng = ExecutionEngine(store, _cfg(), client=FakeHL(),
                           admin_secret="t")
    await eng.start()
    store.set_engine_mode("live", actor_ip="test")
    store.update_engine_config(allowed_strategies=["5m:strict"])
    # Override _get_client_for_sub to keep using the fake client (avoids
    # real HL client construction; tests are about routing logic).
    eng._sub_clients[sub_id] = eng.client
    await eng.process_setup(_alert())
    orders = store.list_live_orders()
    assert len(orders) == 1
    assert orders[0]["sub_account_id"] == sub_id


@pytest.mark.asyncio
async def test_all_subs_busy_rejects(store):
    """When every configured sub-account already has an open order, a
    new alert rejects with no_free_subaccount rather than falling back
    to master."""
    sub_id = store.add_sub_account(
        name="slot-1", address="0x" + "a" * 40,
        agent_key=None, admin_secret="t",
    )
    eng = ExecutionEngine(store, _cfg(), client=FakeHL(),
                           admin_secret="t")
    await eng.start()
    store.set_engine_mode("live", actor_ip="test")
    store.update_engine_config(allowed_strategies=["5m:strict"])
    eng._sub_clients[sub_id] = eng.client
    # First alert fills the only sub
    await eng.process_setup(_alert(dedup_key="k1"))
    # Second alert: no free subs -> reject
    res = await eng.process_setup(_alert(dedup_key="k2"))
    assert res.reason == "no_free_subaccount"


@pytest.mark.asyncio
async def test_priority_picks_lower_first(store):
    """Two subs, priority 10 and 100. Engine picks the priority=10 one
    first."""
    sub_low = store.add_sub_account(
        name="slot-fast", address="0x" + "a" * 40,
        agent_key=None, admin_secret="t",
        allocation_priority=10,
    )
    sub_high = store.add_sub_account(
        name="slot-slow", address="0x" + "b" * 40,
        agent_key=None, admin_secret="t",
        allocation_priority=100,
    )
    eng = ExecutionEngine(store, _cfg(), client=FakeHL(),
                           admin_secret="t")
    await eng.start()
    store.set_engine_mode("live", actor_ip="test")
    store.update_engine_config(allowed_strategies=["5m:strict"])
    eng._sub_clients[sub_low] = eng.client
    eng._sub_clients[sub_high] = eng.client
    await eng.process_setup(_alert())
    orders = store.list_live_orders()
    assert orders[0]["sub_account_id"] == sub_low


@pytest.mark.asyncio
async def test_disabled_sub_not_picked(store):
    """A disabled sub-account is skipped."""
    sub_off = store.add_sub_account(
        name="off", address="0x" + "a" * 40,
        agent_key=None, admin_secret="t",
    )
    sub_on = store.add_sub_account(
        name="on", address="0x" + "b" * 40,
        agent_key=None, admin_secret="t",
        allocation_priority=200,
    )
    store.update_sub_account(sub_off, enabled=False)
    eng = ExecutionEngine(store, _cfg(), client=FakeHL(),
                           admin_secret="t")
    await eng.start()
    store.set_engine_mode("live", actor_ip="test")
    store.update_engine_config(allowed_strategies=["5m:strict"])
    eng._sub_clients[sub_on] = eng.client
    await eng.process_setup(_alert())
    orders = store.list_live_orders()
    assert orders[0]["sub_account_id"] == sub_on


# ============================================================================
#                  Phase B3: protection bracket (SL + 3 TPs)
# ============================================================================

@pytest.mark.asyncio
async def test_protection_bracket_placed_on_open_entry(store):
    """Standard happy path: entry rests, then SL + 3 TPs all place. Four
    trigger orders submitted, recorded with oids in live_orders."""
    eng = await _make_engine(store, mode="live")
    await eng.process_setup(_alert())
    assert len(eng.client.triggers) == 4
    kinds = [t["tpsl"] for t in eng.client.triggers]
    assert kinds == ["sl", "tp", "tp", "tp"]
    # Persisted with oids
    orders = store.list_live_orders()
    assert orders[0]["sl_oid"] == "trig-0"
    assert orders[0]["tp1_oid"] == "trig-1"
    assert orders[0]["tp2_oid"] == "trig-2"
    assert orders[0]["tp3_oid"] == "trig-3"


@pytest.mark.asyncio
async def test_protection_legs_use_close_direction(store):
    """For a LONG entry (BUY), the SL/TP triggers must be SELL (close_is_buy=False)
    to reduce the position. For SHORT, the opposite."""
    eng = await _make_engine(store, mode="live")
    await eng.process_setup(_alert(side="LONG"))
    for t in eng.client.triggers:
        assert t["close_is_buy"] is False, "LONG should close via SELL triggers"

    # Reset and try SHORT
    eng.client.triggers.clear()
    eng.client.placed.clear()
    await eng.process_setup(_alert(dedup_key="k2", side="SHORT",
                                     entry=50_000, sl=50_500,
                                     tp1=49_000, tp2=48_500, tp3=48_000))
    for t in eng.client.triggers:
        assert t["close_is_buy"] is True, "SHORT should close via BUY triggers"


@pytest.mark.asyncio
async def test_protection_tp_sizes_split_with_tp3_sweeping_dust(store):
    """50/25/25 split: TP1 takes 50% of the position, TP2 takes 25%,
    TP3 is sized at the FULL position to sweep up dust.

    Rationale: every trigger gets independently rounded to HL's lot
    size, so three independent floor-roundings can leave a sliver
    unclosed (the residual dust). Since triggers are reduce_only=True,
    HL caps TP3's actual fill at whatever the position holds when it
    fires, so over-sizing TP3 sweeps any rounding dust without
    over-closing.

    50/25/25 (not 33/33/34) was chosen because realistic sweep+reclaim
    outcome distributions favor banking more at TP1 — the easy target
    hits far more often than the runner reaches TP3, so heavier
    front-loading compounds faster."""
    eng = await _make_engine(store, mode="live",
                              risk_pct_per_trade=1.0, max_position_usd=10_000_000)
    eng.client.equity = 30_000  # qty = 30_000 * 0.01 / 500 = 0.6 BTC
    await eng.process_setup(_alert())
    sl_qty = eng.client.triggers[0]["qty"]
    tp1_qty, tp2_qty, tp3_qty = (t["qty"] for t in eng.client.triggers[1:])
    assert sl_qty == pytest.approx(0.6, abs=1e-5), "SL should be full size"
    assert tp1_qty == pytest.approx(0.3, abs=1e-5), "TP1 = 50% of total"
    assert tp2_qty == pytest.approx(0.15, abs=1e-5), "TP2 = 25% of total"
    assert tp3_qty == pytest.approx(0.6, abs=1e-5), (
        "TP3 must be sized at the FULL position so reduce-only sweeps "
        "any rounding-induced dust. Got %s" % tp3_qty)


@pytest.mark.asyncio
async def test_sl_failure_on_open_entry_cancels_entry(store):
    """If SL placement fails and entry is still resting, cancel the entry.
    No naked position is ever exposed."""
    eng = await _make_engine(store, mode="live")
    eng.client.next_result = OrderResult(status="open", exchange_order_id="entry-99")
    eng.client.fail_trigger_n = 0  # fail the SL (first trigger)
    res = await eng.process_setup(_alert())
    assert res.status == "error"
    # Entry cancelled
    assert ("BTC", "entry-99") in eng.client.cancels
    # No close attempted (nothing filled)
    assert eng.client.closes == []
    # Persisted as cancelled
    orders = store.list_live_orders()
    assert orders[0]["status"] == "cancelled"


@pytest.mark.asyncio
async def test_tp2_failure_on_filled_entry_closes_position(store):
    """The dangerous case: entry FILLED immediately (e.g. limit was already
    crossed), then TP2 placement fails. We have a real position with only
    partial protection. Engine MUST close it via reduce-only market."""
    eng = await _make_engine(store, mode="live")
    eng.client.next_result = OrderResult(
        status="filled", exchange_order_id="entry-99",
        filled_qty=0.01, avg_fill_price=50_000.0,
    )
    eng.client.fail_trigger_n = 2  # fail TP2 (index 0=sl, 1=tp1, 2=tp2)
    res = await eng.process_setup(_alert())
    assert res.status == "error"
    # Position closed via reduce-only market
    assert len(eng.client.closes) == 1
    assert eng.client.closes[0] == ("BTC", False, 0.01)  # close_is_buy=False for LONG
    # Already-placed SL + TP1 cancelled (TP2 failed, TP3 not attempted)
    assert ("BTC", "trig-0") in eng.client.cancels  # SL
    assert ("BTC", "trig-1") in eng.client.cancels  # TP1
    # live_orders row marked closed
    orders = store.list_live_orders()
    assert orders[0]["status"] == "closed"


@pytest.mark.asyncio
async def test_protection_failure_audits_critical(store):
    """Protection failures must surface in the admin audit log as 'critical'
    so the dashboard makes them impossible to miss."""
    eng = await _make_engine(store, mode="live")
    eng.client.fail_trigger_n = 0
    await eng.process_setup(_alert())
    audit = store.list_admin_audit(limit=5)
    assert any(r["action"] == "protection_failed" and r["result"] == "critical"
               for r in audit)


@pytest.mark.asyncio
async def test_no_strategies_enabled_rejects(store):
    """Default safety: empty allowed_strategies = no trades, no matter what
    grade or channel. Forces explicit opt-in per (tf, channel)."""
    # Explicitly clear strategies (pass strategies=None to skip the helper's
    # default, then clear manually).
    eng = await _make_engine(store, mode="live", strategies=None)
    store.update_engine_config(allowed_strategies=[])
    res = await eng.process_setup(_alert())
    assert res.reason == "no_strategies_enabled"


@pytest.mark.asyncio
async def test_strategy_gate_blocks_unenabled_tf(store):
    """5m:strict enabled, 1h:strict not — a 1h setup must reject even if
    grade and channel pass."""
    eng = await _make_engine(store, mode="live", strategies=("5m:strict",))
    res = await eng.process_setup(_alert(dedup_key="x", timeframe="1h"))
    assert res.reason == "strategy_not_enabled"
    assert "1h:strict" in res.detail




@pytest.mark.asyncio
async def test_live_risk_pct_override(store):
    """Setting risk_pct_per_trade in DB overrides the env-driven cfg value.
    Verify position size uses the override."""
    eng = await _make_engine(store, mode="live",
                              risk_pct_per_trade=1.0, max_position_usd=10_000_000)
    eng.client.equity = 10_000
    # Override to 0.5% — half the env default. qty should halve.
    store.update_engine_config(risk_pct_per_trade=0.5)
    await eng.process_setup(_alert())
    # With override 0.5%, equity 10_000, risk_per_unit 500:
    # qty = 10_000 * 0.005 / 500 = 0.1
    assert eng.client.placed[0].qty == pytest.approx(0.1, abs=1e-4)


@pytest.mark.asyncio
async def test_live_max_position_usd_override(store):
    """Setting max_position_usd in DB caps notional below the env default."""
    eng = await _make_engine(store, mode="live",
                              risk_pct_per_trade=10.0, max_position_usd=10_000_000)
    eng.client.equity = 1_000_000  # huge equity -> normally massive position
    store.update_engine_config(max_position_usd=200.0)
    await eng.process_setup(_alert())
    # 200 / 50_000 = 0.004
    assert eng.client.placed[0].qty == pytest.approx(0.004, abs=1e-4)


@pytest.mark.asyncio
async def test_paper_mode_simulates_protection_without_exchange_calls(store):
    """Paper mode should still record 4 protection oids on the live_orders
    row (so the dashboard can show 'fully bracketed') but NEVER call the
    client's place_trigger_order method."""
    eng = await _make_engine(store, mode="paper")
    await eng.process_setup(_alert())
    assert eng.client.triggers == []
    orders = store.list_live_orders()
    assert orders[0]["sl_oid"] and orders[0]["sl_oid"].startswith("paper-sl-")
    assert orders[0]["tp1_oid"] and orders[0]["tp1_oid"].startswith("paper-tp1-")


@pytest.mark.asyncio
async def test_leverage_clamped_to_coin_protocol_cap(store):
    """Alts cap leverage below the majors — requesting the configured 15x
    on a 10x-max coin errors on HL and the entry dies on margin. The
    engine must clamp to the client's per-coin cap when exposed."""
    eng = await _make_engine(store, mode="live")
    eng.client.equity = 10_000
    eng.client.max_leverage = lambda coin: 10  # protocol cap below default 15
    res = await eng.process_setup(_alert(dedup_key="k-lev-clamp"))
    assert getattr(res, "reason", None) is None, f"trade rejected: {res}"
    calls = getattr(eng.client, "leverage_calls", [])
    assert calls, "expected update_leverage to be called"
    assert calls[-1][1] == 10, f"leverage not clamped: {calls[-1]}"


@pytest.mark.asyncio
async def test_engine_heals_meta_before_leverage_clamp(store):
    """When the boot-time universe meta load failed, max_leverage() reads
    None and the clamp is silently skipped — update_leverage over-caps,
    errors, the coin stays at HL's 1x default and the entry dies on
    'insufficient margin' even on a funded sub. The engine must await
    ensure_coin_meta BEFORE reading the cap so a lazy reload can heal
    the clamp. Regression from the Oct 2026 alt-rejection incident."""
    eng = await _make_engine(store, mode="live")
    eng.client.equity = 10_000
    caps: dict[str, int] = {}  # empty = poisoned boot-time cache
    eng.client.max_leverage = lambda coin: caps.get(coin)

    async def fake_ensure(coin):
        caps[coin] = 10  # the lazy reload heals the cache
        return True

    eng.client.ensure_coin_meta = fake_ensure
    res = await eng.process_setup(_alert(dedup_key="k-lev-heal"))
    assert getattr(res, "reason", None) is None, f"trade rejected: {res}"
    calls = getattr(eng.client, "leverage_calls", [])
    assert calls, "expected update_leverage to be called"
    assert calls[-1][1] == 10, (
        "cap healed by ensure_coin_meta was not applied — heal must run "
        f"before the clamp: {calls[-1]}")


@pytest.mark.asyncio
async def test_engine_survives_ensure_coin_meta_failure(store):
    """A still-failing lazy reload must not break placement — the clamp
    is skipped (as before the accessor existed) and the order proceeds."""
    eng = await _make_engine(store, mode="live")
    eng.client.equity = 10_000

    async def broken_ensure(coin):
        raise RuntimeError("ClientError: (429, ...)")

    eng.client.ensure_coin_meta = broken_ensure
    res = await eng.process_setup(_alert(dedup_key="k-lev-heal-fail"))
    assert getattr(res, "reason", None) is None
    calls = getattr(eng.client, "leverage_calls", [])
    assert calls and calls[-1][1] == 15  # unclamped configured default


@pytest.mark.asyncio
async def test_leverage_unclamped_without_cap_accessor(store):
    """Fake/legacy clients without max_leverage keep the configured value."""
    eng = await _make_engine(store, mode="live")
    eng.client.equity = 10_000
    res = await eng.process_setup(_alert(dedup_key="k-lev-plain"))
    assert getattr(res, "reason", None) is None
    calls = getattr(eng.client, "leverage_calls", [])
    assert calls and calls[-1][1] == 15


@pytest.mark.asyncio
async def test_correlated_entry_ignores_dead_at_placement_blockers(store):
    """A failed attempt (order rejected by the exchange, or error with no
    oid) never carried risk — it must NOT phantom-block the wave behind
    it for 20 minutes. Regression from the 10-coin London-High wave where
    every sibling got correlated_entry with no live blocker in sight."""
    eng = await _make_engine(store)
    lvl = "London High (NY sweep)"
    short_geom = dict(side="SHORT", sl=50_500.0,
                      tp1=49_000.0, tp2=48_500.0, tp3=48_000.0)
    # Seed a dead-at-placement attempt on the same (level, side): row
    # exists, exchange refused, no oid ever issued.
    _upsert_alert_row(store, "eth-dead", "ETHUSDT", "SHORT", lvl)
    store.claim_execution("eth-dead", "live", "error:rejected")
    store.add_live_order({
        "alert_dedup_key": "eth-dead",
        "placed_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "network": "mainnet", "symbol": "ETH", "side": "SELL",
        "order_type": "LIMIT", "qty": 0.5, "price": 3_000.0,
        "sl": 3_030.0, "tp1": 2_940.0, "tp2": 2_910.0, "tp3": 2_880.0,
        "status": "rejected", "error_msg": "Insufficient margin",
    })
    _upsert_alert_row(store, "eth-err", "ETHUSDT", "SHORT", lvl)
    store.add_live_order({
        "alert_dedup_key": "eth-err",
        "placed_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "network": "mainnet", "symbol": "ETH", "side": "SELL",
        "order_type": "LIMIT", "qty": 0.5, "price": 3_000.0,
        "sl": 3_030.0, "tp1": 2_940.0, "tp2": 2_910.0, "tp3": 2_880.0,
        "status": "error", "error_msg": "boom", "exchange_order_id": None,
    })
    # The sibling on another symbol must NOT be blocked by either.
    _upsert_alert_row(store, "btc-1", "BTCUSDT", "SHORT", lvl)
    r = await eng.process_setup(_alert(
        dedup_key="btc-1", level_name=lvl, **short_geom))
    assert getattr(r, "reason", None) != "correlated_entry", (
        f"dead-at-placement rows phantom-blocked the wave: {r!r}")


@pytest.mark.asyncio
async def test_correlated_scope_same_symbol_allows_cross_symbol(store):
    """scope=same_symbol: BTC taking the idea no longer blocks ETH —
    but a second entry on BTC itself (other TF) is still refused, and
    flipping scope back to all_symbols restores full blocking."""
    eng = await _make_engine(store, strategies=["5m:strict", "30m:strict"],
                              max_concurrent_positions=10, max_trades_per_day=10)
    store.update_engine_config(correlated_entry_scope="same_symbol")
    lvl = "London High (NY sweep)"
    short_geom = dict(side="SHORT", sl=50_500.0,
                      tp1=49_000.0, tp2=48_500.0, tp3=48_000.0)
    eth_geom = dict(side="SHORT", entry=3_000.0, sl=3_030.0,
                    tp1=2_940.0, tp2=2_910.0, tp3=2_880.0)

    _upsert_alert_row(store, "btc-1", "BTCUSDT", "SHORT", lvl)
    r1 = await eng.process_setup(_alert(
        dedup_key="btc-1", level_name=lvl, **short_geom))
    assert getattr(r1, "reason", None) is None

    # Different symbol, same level+side → allowed under same_symbol
    _upsert_alert_row(store, "eth-1", "ETHUSDT", "SHORT", lvl)
    r2 = await eng.process_setup(_alert(
        dedup_key="eth-1", symbol="ETHUSDT", level_name=lvl, **eth_geom))
    assert getattr(r2, "reason", None) != "correlated_entry", f"got {r2!r}"

    # Same symbol, other TF → still blocked
    _upsert_alert_row(store, "btc-2", "BTCUSDT", "SHORT", lvl, tf="30m")
    r3 = await eng.process_setup(_alert(
        dedup_key="btc-2", timeframe="30m", level_name=lvl, **short_geom))
    assert getattr(r3, "reason", None) == "correlated_entry"

    # Revert to default → cross-symbol blocking returns
    store.update_engine_config(correlated_entry_scope="")
    _upsert_alert_row(store, "sol-1", "SOLUSDT", "SHORT", lvl)
    r4 = await eng.process_setup(_alert(
        dedup_key="sol-1", symbol="SOLUSDT", level_name=lvl,
        side="SHORT", entry=150.0, sl=151.5,
        tp1=147.0, tp2=145.5, tp3=144.0))
    assert getattr(r4, "reason", None) == "correlated_entry"


@pytest.mark.asyncio
async def test_blocked_level_types_gate(store):
    """'London Low (NY sweep)' in the blocklist → rejected with
    level_type_blocked on every TF; TF-scoped 'PDL:5m' blocks only 5m;
    unblocked levels trade; clearing the list re-enables."""
    eng = await _make_engine(store, strategies=["5m:strict", "30m:strict"],
                              max_concurrent_positions=10, max_trades_per_day=10)
    store.update_engine_config(blocked_level_types=[
        "London Low (NY sweep)", "PDL:5m"])

    r = await eng.process_setup(_alert(
        dedup_key="k-bl1", level_name="London Low (NY sweep)"))
    assert r is not None and r.reason == "level_type_blocked"
    r = await eng.process_setup(_alert(
        dedup_key="k-bl2", timeframe="30m", level_name="London Low (NY sweep)"))
    assert r is not None and r.reason == "level_type_blocked", "blocks all TFs"

    # TF-scoped: PDL blocked on 5m only
    r = await eng.process_setup(_alert(dedup_key="k-bl3", level_name="PDL"))
    assert r is not None and r.reason == "level_type_blocked"
    r = await eng.process_setup(_alert(
        dedup_key="k-bl4", timeframe="30m", level_name="PDL"))
    assert getattr(r, "reason", None) != "level_type_blocked"

    # Unblocked level trades
    r = await eng.process_setup(_alert(dedup_key="k-bl5", level_name="PDH"))
    assert getattr(r, "reason", None) != "level_type_blocked"

    # Clear re-enables
    store.update_engine_config(blocked_level_types=[])
    r = await eng.process_setup(_alert(
        dedup_key="k-bl6", level_name="London Low (NY sweep)"))
    assert getattr(r, "reason", None) != "level_type_blocked"


def test_blocked_level_types_validation(tmp_path):
    """Typos and unknown TFs are refused on save — a silent no-op block
    is worse than an error."""
    s = Store(tmp_path / "cfg.db")
    with pytest.raises(ValueError):
        s.update_engine_config(blocked_level_types=["London low (ny sweep)"])
    with pytest.raises(ValueError):
        s.update_engine_config(blocked_level_types=["PDH:2h"])
    s.update_engine_config(blocked_level_types=[
        " London Low (NY sweep) ", "PDL:1h"])
    cfg = s.get_engine_config()
    assert cfg["blocked_level_types"] == ["London Low (NY sweep)", "PDL:1h"]


# ============================================================================
# Session filter (allowed_sessions)
# ============================================================================

@pytest.mark.asyncio
async def test_session_filter_blocks_unlisted_sessions(store):
    """London + NY only: an Asian-hour alert (03:00 UTC) and a Late one
    (22:30 UTC) are refused with session_blocked; London (09:15) and NY
    (14:00) pass the gate."""
    eng = await _make_engine(store)
    store.update_engine_config(allowed_sessions=["London", "NY"])
    r = await eng.process_setup(_alert(dedup_key="s-asian",
                                       ts="2026-11-30T03:00:00+00:00"))
    assert r is not None and r.reason == "session_blocked"
    assert "'session': 'Asian'" in str(r.detail)
    r = await eng.process_setup(_alert(dedup_key="s-late",
                                       ts="2026-11-30T22:30:00+00:00"))
    assert r is not None and r.reason == "session_blocked"
    for dk, ts in (("s-london", "2026-11-30T09:15:00+00:00"),
                   ("s-ny", "2026-11-30T14:00:00+00:00")):
        r = await eng.process_setup(_alert(dedup_key=dk, ts=ts))
        assert getattr(r, "reason", None) != "session_blocked", dk


@pytest.mark.asyncio
async def test_session_filter_default_allows_everything(store):
    """Unset (the default) never filters, whatever the hour."""
    eng = await _make_engine(store)
    assert store.get_engine_config()["allowed_sessions"] == []
    r = await eng.process_setup(_alert(dedup_key="s-any",
                                       ts="2026-11-30T03:00:00+00:00"))
    assert getattr(r, "reason", None) != "session_blocked"


@pytest.mark.asyncio
async def test_session_filter_uses_utc_for_offset_timestamps(store):
    """An ET-offset timestamp is converted to UTC before bucketing:
    23:00-05:00 is 04:00 UTC = Asian, blocked under London+NY."""
    eng = await _make_engine(store)
    store.update_engine_config(allowed_sessions=["London", "NY"])
    r = await eng.process_setup(_alert(dedup_key="s-et",
                                       ts="2026-11-29T23:00:00-05:00"))
    assert r is not None and r.reason == "session_blocked"
    assert "'session': 'Asian'" in str(r.detail)


def test_allowed_sessions_validation_and_normalization(store):
    with pytest.raises(ValueError):
        store.update_engine_config(allowed_sessions=["London", "Tokyo"])
    store.update_engine_config(allowed_sessions=["NY", "London", "NY"])
    assert store.get_engine_config()["allowed_sessions"] == ["London", "NY"]
    # All four ticked = no filtering, stored as the single "unset" form.
    store.update_engine_config(allowed_sessions=["Asian", "London", "NY", "Late"])
    assert store.get_engine_config()["allowed_sessions"] == []
    store.update_engine_config(allowed_sessions=["London"])
    store.update_engine_config(allowed_sessions=[])
    assert store.get_engine_config()["allowed_sessions"] == []


def test_trading_sessions_buckets_and_sql_agree():
    """The engine gate (Python) and the Session Edge panel (SQL) must
    bucket every hour identically."""
    import sqlite3
    from trading_sessions import session_for_utc_hour, session_case_sql
    c = sqlite3.connect(":memory:")
    for h in range(24):
        ts = f"2026-11-30T{h:02d}:30:00+00:00"
        sql_session = c.execute(
            f"SELECT {session_case_sql('?')}".replace("?", f"'{ts}'")
        ).fetchone()[0]
        assert sql_session == session_for_utc_hour(h), h
    assert session_for_utc_hour(7) == "Asian"
    assert session_for_utc_hour(8) == "London"
    assert session_for_utc_hour(12) == "London"
    assert session_for_utc_hour(13) == "NY"
    assert session_for_utc_hour(20) == "NY"
    assert session_for_utc_hour(21) == "Late"


# ============================================================================
# Margin fit: shrink entries that exceed equity x leverage (2026-12 incident)
# ============================================================================

@pytest.mark.asyncio
async def test_margin_fit_shrinks_oversized_entry(store):
    """$140 sub, coin capped at 10x, 10% risk on a 1% stop -> $1,400
    notional, above the $1,190 the sub can carry (140 x 10 x 0.85).
    The entry must be shrunk to fit instead of being sent and refused."""
    eng = await _make_engine(store, mode="live", risk_pct_per_trade=10.0,
                             max_position_usd=10_000_000)
    eng.client.equity = 140.0
    eng.client.max_leverage = lambda coin: 10
    res = await eng.process_setup(_alert(dedup_key="k-mfit"))
    assert getattr(res, "reason", None) is None, f"trade rejected: {res}"
    placed = eng.client.placed[0]
    assert placed.qty * placed.limit_price == pytest.approx(1190.0, rel=1e-3)
    ex = store.get_execution("k-mfit")
    assert ex is not None and "margin_fit" in (ex.get("details") or "")


@pytest.mark.asyncio
async def test_margin_fit_leaves_fitting_orders_untouched(store):
    eng = await _make_engine(store, mode="live", risk_pct_per_trade=1.0,
                             max_position_usd=10_000_000)
    eng.client.equity = 10_000.0
    eng.client.max_leverage = lambda coin: 10
    await eng.process_setup(_alert(dedup_key="k-mfit-ok"))
    # 1% of 10k = $100 risk on a $500/unit stop -> 0.2 units, $10k notional,
    # well under 10k x 10 x 0.85.
    assert eng.client.placed[0].qty == pytest.approx(0.2)


@pytest.mark.asyncio
async def test_margin_fit_skips_when_fitted_size_too_small(store):
    """Equity so small that even the fitted order is under the $60 floor:
    clean pre-trade rejection, nothing sent to the exchange."""
    eng = await _make_engine(store, mode="live", risk_pct_per_trade=10.0,
                             max_position_usd=10_000_000,
                             min_account_equity_usd=1.0)
    eng.client.equity = 6.0
    eng.client.max_leverage = lambda coin: 10
    res = await eng.process_setup(_alert(dedup_key="k-mfit-tiny"))
    assert res is not None and res.reason == "margin_insufficient"
    assert eng.client.placed == []
