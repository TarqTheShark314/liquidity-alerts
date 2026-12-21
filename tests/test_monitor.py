"""Deterministic tests for the TradeMonitor outcome model — the two-stage
partial-at-TP1 runner logic. _evaluate_trade is a pure function, so every
case here is exact: a trade dict + one bar's OHLC -> a known outcome."""
from datetime import datetime, timedelta, timezone

from trade_monitor import TradeMonitor, RUNNER_RESULT

NOW = datetime(2026, 5, 22, 12, 0, tzinfo=timezone.utc)


def _monitor():
    return TradeMonitor(store=None, symbols=["BTC"])


def _long(result=None, opened_hours_ago=0.1):
    """LONG: entry 100, SL 99 (risk = 1.0), TP1/2/3 = 102/103/104."""
    return {
        "side": "LONG", "entry": 100.0, "sl": 99.0,
        "tp1": 102.0, "tp2": 103.0, "tp3": 104.0,
        "timeframe": "5m", "result": result,
        "opened_at": (NOW - timedelta(hours=opened_hours_ago)).isoformat(),
        "alert_dedup_key": "k",
    }


def _short(result=None, opened_hours_ago=0.1):
    """SHORT: entry 100, SL 101 (risk = 1.0), TP1/2/3 = 98/97/96."""
    return {
        "side": "SHORT", "entry": 100.0, "sl": 101.0,
        "tp1": 98.0, "tp2": 97.0, "tp3": 96.0,
        "timeframe": "5m", "result": result,
        "opened_at": (NOW - timedelta(hours=opened_hours_ago)).isoformat(),
        "alert_dedup_key": "k",
    }


# ---- Stage 1: full position, original SL ----------------------------------

def test_long_sl_hit():
    o = _monitor()._evaluate_trade(_long(), 100.5, 98.9, 99.2, NOW)
    assert o is not None and not o.partial
    assert o.result == "SL hit" and o.r_realized == -1.0


def test_short_sl_hit():
    o = _monitor()._evaluate_trade(_short(), 101.1, 99.0, 100.5, NOW)
    assert o is not None and not o.partial
    assert o.result == "SL hit" and o.r_realized == -1.0


def test_long_tp1_is_a_partial_not_a_close():
    # Bar reaches TP1 but not TP2 -> bank 50%, become a runner (still open).
    o = _monitor()._evaluate_trade(_long(), 102.5, 100.2, 102.1, NOW)
    assert o is not None and o.partial
    assert o.result == RUNNER_RESULT


def test_long_samebar_cascade_to_tp2():
    # One bar runs straight through TP1 and TP2 -> resolves both halves: 2.5R.
    o = _monitor()._evaluate_trade(_long(), 103.4, 100.2, 103.0, NOW)
    assert o is not None and not o.partial
    assert o.result == "TP1 → TP2"
    assert abs(o.r_realized - 2.5) < 1e-6


def test_long_samebar_cascade_to_tp3():
    o = _monitor()._evaluate_trade(_long(), 104.5, 100.2, 104.0, NOW)
    assert o.result == "TP1 → TP3"
    assert abs(o.r_realized - 3.0) < 1e-6


def test_no_outcome_when_nothing_is_touched():
    # Price drifts between SL and TP1 -> trade stays open, no outcome.
    o = _monitor()._evaluate_trade(_long(), 101.5, 99.5, 100.6, NOW)
    assert o is None


# ---- Stage 2: the runner (50% left, SL at breakeven) -----------------------

def test_runner_reaches_tp2():
    o = _monitor()._evaluate_trade(_long(result=RUNNER_RESULT), 103.2, 100.5, 103.0, NOW)
    assert o is not None and not o.partial
    assert o.result == "TP1 → TP2"
    assert abs(o.r_realized - 2.5) < 1e-6


def test_runner_reaches_tp3():
    o = _monitor()._evaluate_trade(_long(result=RUNNER_RESULT), 104.1, 100.5, 104.0, NOW)
    assert o.result == "TP1 → TP3"
    assert abs(o.r_realized - 3.0) < 1e-6


def test_runner_stopped_at_breakeven():
    # Runner retraces to entry -> 50% at TP1 (2R) + 50% at BE (0R) = 1.0R.
    o = _monitor()._evaluate_trade(_long(result=RUNNER_RESULT), 101.0, 99.9, 100.0, NOW)
    assert o.result == "TP1 → BE"
    assert abs(o.r_realized - 1.0) < 1e-6


def test_runner_breakeven_wins_samebar_tie():
    # A bar that touches BOTH breakeven and TP2 -> conservative: BE wins.
    o = _monitor()._evaluate_trade(_long(result=RUNNER_RESULT), 103.5, 99.9, 101.0, NOW)
    assert o.result == "TP1 → BE"


def test_short_runner_reaches_tp2():
    o = _monitor()._evaluate_trade(_short(result=RUNNER_RESULT), 99.5, 96.9, 97.0, NOW)
    assert o.result == "TP1 → TP2"
    assert abs(o.r_realized - 2.5) < 1e-6


# ---- Time-out --------------------------------------------------------------

def test_stage1_timeout():
    # 5m max-hold is 3h; opened 10h ago with no level hit -> timed out.
    o = _monitor()._evaluate_trade(_long(opened_hours_ago=10), 101.0, 99.5, 100.8, NOW)
    assert o is not None and o.result == "Time-out"
    assert abs(o.r_realized - 0.8) < 1e-6   # (close 100.8 - entry 100) / risk 1.0


def test_fresh_trade_does_not_time_out():
    o = _monitor()._evaluate_trade(_long(opened_hours_ago=0.5), 101.0, 99.5, 100.8, NOW)
    assert o is None
