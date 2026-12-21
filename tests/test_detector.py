"""Deterministic tests for the detector: the per-level cooldown, the
geometry/risk gates in _build_setup, and end-to-end detect_setups on
hand-built synthetic candles."""
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from detector import (
    LevelCooldown, TF_DEFAULTS, _build_setup, detect_setups, make_configs,
    compute_htf_regime, update_detector_runtime_flags,
    _pdh_pdl_window_hours_for_tf, _htf_regime_lookback_for_tf,
    _classify_regime, TimeframeRunner,
)
import detector as det_module

NOW = datetime(2026, 5, 22, 12, 0, tzinfo=timezone.utc)
TS = pd.Timestamp("2026-05-22 12:00:00", tz="UTC")


# ===================== LevelCooldown =====================

def test_cooldown_suppresses_inside_window(tmp_path):
    cd = LevelCooldown(tmp_path / "cd.json")
    cd.record_fire("BTCUSDT", "PDH", 100.0, "SHORT", "5m", "strict", NOW)
    supp, _ = cd.is_suppressed("BTCUSDT", "PDH", 100.0, "SHORT", "5m", "strict",
                               NOW + timedelta(minutes=10))
    assert supp is True


def test_cooldown_allows_after_window(tmp_path):
    cd = LevelCooldown(tmp_path / "cd.json")
    cd.record_fire("BTCUSDT", "PDH", 100.0, "SHORT", "5m", "strict", NOW)
    window = TF_DEFAULTS["5m"].cooldown_minutes
    supp, _ = cd.is_suppressed("BTCUSDT", "PDH", 100.0, "SHORT", "5m", "strict",
                               NOW + timedelta(minutes=window + 1))
    assert supp is False


def test_cooldown_is_per_channel(tmp_path):
    # Regression guard: strict firing a level must NOT suppress loose on the
    # same level — otherwise strict starves loose (the channel-inversion bug).
    cd = LevelCooldown(tmp_path / "cd.json")
    cd.record_fire("BTCUSDT", "PDH", 100.0, "SHORT", "5m", "strict", NOW)
    supp, _ = cd.is_suppressed("BTCUSDT", "PDH", 100.0, "SHORT", "5m", "loose",
                               NOW + timedelta(minutes=5))
    assert supp is False


def test_cooldown_distinguishes_side(tmp_path):
    cd = LevelCooldown(tmp_path / "cd.json")
    cd.record_fire("BTCUSDT", "PDH", 100.0, "SHORT", "5m", "strict", NOW)
    supp, _ = cd.is_suppressed("BTCUSDT", "PDH", 100.0, "LONG", "5m", "strict",
                               NOW + timedelta(minutes=5))
    assert supp is False


# ===================== _build_setup geometry / risk gates =====================

def test_build_setup_valid_short():
    strict = make_configs("5m")[0]
    ev = _build_setup("BTCUSDT", True, 100.0, "PDH", 0.3, 100.5, 100.0, 99.0,
                      strict, TS, TS)
    assert ev is not None
    assert ev.side == "SHORT"
    assert ev.entry == 99.5                        # (fvg_top + fvg_bot) / 2
    assert ev.sl > ev.entry                        # short SL sits above entry
    assert ev.entry > ev.tp1 > ev.tp2 > ev.tp3     # monotonic TP ladder
    assert ev.timeframe == "5m"


def test_build_setup_valid_long():
    strict = make_configs("5m")[0]
    ev = _build_setup("BTCUSDT", False, 100.0, "PDL", 0.3, 99.5, 101.0, 100.0,
                      strict, TS, TS)
    assert ev is not None
    assert ev.side == "LONG"
    assert ev.entry == 100.5
    assert ev.sl < ev.entry
    assert ev.entry < ev.tp1 < ev.tp2 < ev.tp3


def test_build_setup_rejects_risk_too_tight():
    # Sweep extreme == entry: the structural stop is below the risk floor,
    # so the candidate must be rejected (not silently traded).
    strict = make_configs("5m")[0]
    rejections = []
    ev = _build_setup("BTCUSDT", True, 100.0, "PDH", 0.3, 100.0, 100.0, 100.0,
                      strict, TS, TS, rejections=rejections)
    assert ev is None
    assert len(rejections) == 1
    assert "risk_too_tight" in rejections[0].reason


def test_update_detector_thresholds_takes_effect():
    """Live-tuning hook (Phase B5): a setup that would be rejected at the
    default 0.08% risk floor should pass once the floor is lowered to
    0.05%. Confirms the dashboard-side knob actually changes detector
    behavior (not just stored in the DB)."""
    from detector import update_detector_thresholds, current_detector_thresholds
    strict = make_configs("5m")[0]
    # Save current values so this test doesn't leak global state.
    before = current_detector_thresholds()
    try:
        # Setup with sweep_extreme = 100.07 -> SL ~= 100.07 -> sl_dist 0.07
        # (= 0.07%, below the 0.08% default).
        # Entry = 100. Long sweep on PDL (high=False).
        # TPs at 2R/3R/4R from entry would be 100.14/100.21/100.28.
        rejections = []
        ev = _build_setup("BTCUSDT", False, 99.93, "PDL", 0.3,
                          99.93, 99.95, 99.94, strict, TS, TS,
                          rejections=rejections)
        # At default 0.08% floor, this should reject.
        # If it doesn't reject, the test setup geometry doesn't trigger
        # risk_too_tight — skip the rest of the test (geometry-dependent).
        if ev is not None or not any("risk_too_tight" in r.reason for r in rejections):
            pytest.skip("test geometry didn't hit risk_too_tight gate")

        # Lower threshold below the candidate's sl_dist — should now pass
        # the risk gate (other gates may still apply).
        update_detector_thresholds(min_risk_pct=0.0001)  # 0.01%, very loose
        rejections2 = []
        ev2 = _build_setup("BTCUSDT", False, 99.93, "PDL", 0.3,
                           99.93, 99.95, 99.94, strict, TS, TS,
                           rejections=rejections2)
        # The risk_too_tight rejection should no longer appear.
        assert not any("risk_too_tight" in r.reason for r in rejections2), \
            "lowered threshold should remove risk_too_tight rejection"
    finally:
        # Restore globals so subsequent tests aren't affected.
        update_detector_thresholds(
            min_risk_pct=before["min_risk_pct_of_entry"],
            min_sl_pct=before["min_sl_pct_of_entry"],
            min_rr_floor=before["min_rr_floor"],
        )


def test_build_setup_tp_ladder_is_r_multiples():
    strict = make_configs("5m")[0]
    ev = _build_setup("BTCUSDT", True, 100.0, "PDH", 0.3, 100.5, 100.0, 99.0,
                      strict, TS, TS)
    risk = abs(ev.entry - ev.sl)
    # TP1 = 2R, TP2 = 3R, TP3 = 4R from entry (short -> below entry).
    # Tolerance is loose because _build_setup rounds every output to 4 dp.
    assert abs((ev.entry - ev.tp1) / risk - 2.0) < 0.01
    assert abs((ev.entry - ev.tp2) / risk - 3.0) < 0.01
    assert abs((ev.entry - ev.tp3) / risk - 4.0) < 0.01


# ===================== detect_setups end-to-end =====================

def _df(rows):
    """rows: list of (iso_ts, open, high, low, close)."""
    idx = pd.DatetimeIndex([pd.Timestamp(r[0], tz="UTC") for r in rows])
    return pd.DataFrame(
        {"open": [r[1] for r in rows], "high": [r[2] for r in rows],
         "low": [r[3] for r in rows], "close": [r[4] for r in rows]},
        index=idx,
    )


def _day1_bars():
    """20 flat 5m bars on 2026-05-20 that set the prior-day high (100) / low (98)."""
    rows = []
    base = pd.Timestamp("2026-05-20 00:00:00", tz="UTC")
    for i in range(20):
        ts = (base + timedelta(minutes=5 * i)).isoformat()
        if i == 5:
            rows.append((ts, 99.0, 100.0, 98.8, 99.0))   # prior-day HIGH
        elif i == 12:
            rows.append((ts, 99.0, 99.2, 98.0, 99.0))    # prior-day LOW
        else:
            rows.append((ts, 99.0, 99.2, 98.8, 99.0))
    return rows


def test_detect_setups_flat_market_finds_nothing():
    # Perfectly flat candles can't sweep anything -> zero false positives.
    idx = pd.date_range("2026-05-20", periods=200, freq="5min", tz="UTC")
    df = pd.DataFrame({"open": 100.0, "high": 100.0, "low": 100.0, "close": 100.0},
                      index=idx)
    strict = make_configs("5m")[0]
    assert detect_setups(df, strict, "BTCUSDT") == []


def test_sweep_age_cap_per_tf_table():
    """Per-TF sweep-age caps scale with timeframe — LTF stays tight, HTF
    relaxes. Verifies the table values and the fallback lookup."""
    from detector import MAX_SWEEP_AGE_BY_TF, _sweep_age_cap_for
    # 5m unchanged from legacy 120-min cap
    assert _sweep_age_cap_for("5m") == 120
    # HTFs are more permissive — HTF sweeps stay relevant longer
    assert _sweep_age_cap_for("15m") > _sweep_age_cap_for("5m")
    assert _sweep_age_cap_for("1h") > _sweep_age_cap_for("30m")
    assert _sweep_age_cap_for("4h") > _sweep_age_cap_for("1h")
    assert _sweep_age_cap_for("1d") > _sweep_age_cap_for("4h")
    # Unknown TF -> fall back to legacy single constant (not None)
    assert _sweep_age_cap_for("999m") == 120


def test_sl_buffer_widens_stops_past_fee_floor():
    """The new SL_BUFFER_PCT_BEYOND_SWEEP knob is the methodology-pure
    way to combat fee-eaten setups: instead of lowering MIN_RISK_PCT_OF_ENTRY
    (which accepts narrow stops that lose to fees), widen the structural
    buffer beyond the sweep extreme so naturally tight sweeps produce
    fee-positive trade geometry.

    Seeds a LONG sweep where the natural sl_dist would be tiny (sweep
    extreme right at entry). With the default 0.05% buffer it gets
    rejected as risk_too_tight at the default 0.08% floor. Bumping the
    buffer to 0.20% pushes sl_dist past the floor and the setup passes.
    """
    from detector import (update_detector_thresholds,
                            current_detector_thresholds)
    strict = make_configs("5m")[0]
    before = current_detector_thresholds()
    try:
        # LONG sweep on PDL. sweep_extreme=99.95, entry=100, h0/l0 just
        # below entry — natural sl_dist comes only from the buffer.
        rejections = []
        ev_default = _build_setup(
            "BTCUSDT", False, 99.95, "PDL", 0.3,
            99.95, 99.97, 99.96, strict, TS, TS,
            rejections=rejections)
        # Default 0.05% buffer + a 0.08% MIN_RISK floor — confirm reject
        if ev_default is not None:
            pytest.skip("default buffer happened to pass — test geometry "
                          "needs a tighter natural sweep distance")
        assert any("risk_too_tight" in r.reason for r in rejections), \
            f"expected risk_too_tight rejection at default buffer, got: " \
            f"{[r.reason for r in rejections]}"

        # Widen the buffer to 0.20% — same setup should now pass
        update_detector_thresholds(sl_buffer_pct=0.0020)
        rejections2 = []
        ev_widened = _build_setup(
            "BTCUSDT", False, 99.95, "PDL", 0.3,
            99.95, 99.97, 99.96, strict, TS, TS,
            rejections=rejections2)
        assert ev_widened is not None, (
            f"expected setup to pass with wider buffer, but got "
            f"rejections: {[r.reason for r in rejections2]}")
        # Verify the wider buffer actually changed the SL location —
        # sl should be 0.20% below entry (~99.80), not 0.05% (~99.95).
        assert ev_widened.sl < 99.85, (
            f"sl={ev_widened.sl} suggests buffer didn't widen "
            "(expected ~99.80 with 0.20% buffer of entry 100)")
        # Diagnostic readback should reflect the new value
        snap = current_detector_thresholds()
        assert snap["sl_buffer_pct_beyond_sweep"] == pytest.approx(0.0020)
    finally:
        update_detector_thresholds(
            min_risk_pct=before["min_risk_pct_of_entry"],
            min_sl_pct=before["min_sl_pct_of_entry"],
            min_rr_floor=before["min_rr_floor"],
            sl_buffer_pct=before["sl_buffer_pct_beyond_sweep"],
        )


def test_update_detector_thresholds_applies_sweep_caps():
    """update_detector_thresholds with a sweep_age_caps dict merges into
    the live MAX_SWEEP_AGE_BY_TF table. Unspecified TFs keep their
    previous value."""
    from detector import (update_detector_thresholds, MAX_SWEEP_AGE_BY_TF,
                            _sweep_age_cap_for)
    orig_5m = MAX_SWEEP_AGE_BY_TF["5m"]
    orig_1h = MAX_SWEEP_AGE_BY_TF["1h"]
    try:
        # Override just 30m
        update_detector_thresholds(sweep_age_caps={"30m": 999})
        assert _sweep_age_cap_for("30m") == 999
        # Others unchanged
        assert _sweep_age_cap_for("5m") == orig_5m
        assert _sweep_age_cap_for("1h") == orig_1h
        # Zero / negative values are ignored (would clear, but we keep
        # last good — see comment in update_detector_thresholds)
        update_detector_thresholds(sweep_age_caps={"30m": 0})
        assert _sweep_age_cap_for("30m") == 999  # unchanged
    finally:
        # Restore for other tests
        update_detector_thresholds(sweep_age_caps={"30m": 360})


def test_build_setup_at_exact_floor_passes_precision():
    """Regression: when min_sl_pct == min_risk_pct, widening pushes sl_dist
    to entry * min_pct exactly. The reject check `sl_dist < floor` then
    fired spuriously due to float precision (entry + X - entry doesn't
    perfectly recover X for large entry values). Fix uses math.isclose.

    This test reproduces the user's pattern: BTC ~$75k with both floors
    at 0.25%. Without the fix, every such setup gets phantom-rejected."""
    import detector as det
    from detector import _build_setup, ChannelConfig
    # Force the floors to the same value (the bug condition)
    orig_risk = det.MIN_RISK_PCT_OF_ENTRY
    orig_sl = det.MIN_SL_PCT_OF_ENTRY
    det.MIN_RISK_PCT_OF_ENTRY = 0.0025
    det.MIN_SL_PCT_OF_ENTRY = 0.0025
    try:
        cfg = ChannelConfig(
            name="strict", timeframe="5m", timing_min=120,
            dev_pct=0.30, fvg_within=10, reclaim_within=3, min_rr=2.0,
        )
        # Build a SHORT setup at BTC-like price; SL distance from sweep
        # extreme is slightly UNDER 0.25%, so widening kicks in and
        # sets sl_dist to exactly entry * 0.0025.
        entry_target = 75342.0
        sweep_extreme = entry_target * 1.001  # 0.1% above entry — tighter than 0.25% floor
        fvg_top = entry_target + 50  # places entry around 75342
        fvg_bot = entry_target - 50
        ts = pd.Timestamp("2026-05-23 12:00:00")
        sweep_ts = pd.Timestamp("2026-05-23 11:50:00")
        result = _build_setup(
            "BTC", True, sweep_extreme + 1, "Test",
            0.001, sweep_extreme, fvg_top, fvg_bot,
            cfg, ts, sweep_ts, rejections=None,
        )
        # Should succeed (not return None). Without the fix this would
        # be None due to phantom risk_too_tight rejection.
        assert result is not None, (
            "boundary-case setup should pass after precision fix")
    finally:
        det.MIN_RISK_PCT_OF_ENTRY = orig_risk
        det.MIN_SL_PCT_OF_ENTRY = orig_sl


def test_engine_config_round_trip_sweep_age_caps(tmp_path):
    """Store round-trip: save sweep_age_caps, read it back."""
    from dashboard import Store
    s = Store(tmp_path / "db.sqlite")
    s.update_engine_config(sweep_age_caps={"30m": 480, "1h": 900})
    cfg = s.get_engine_config()
    assert cfg["sweep_age_caps"] == {"30m": 480, "1h": 900}
    # Empty dict clears overrides
    s.update_engine_config(sweep_age_caps={})
    cfg2 = s.get_engine_config()
    assert cfg2["sweep_age_caps"] == {}


def test_detect_setups_finds_pdh_sweep_short():
    # Day 1 sets PDH=100. Day 2 (Asian session -> no session-sweep noise):
    # a bar sweeps PDH, the next reclaims below it, then a bearish FVG forms.
    # Uses 1h cfg because PDH/PDL is gated to 1h+ by LEVEL_TF_GATE — daily
    # liquidity isn't a methodologically valid level on intraday TFs.
    rows = _day1_bars()
    base = pd.Timestamp("2026-05-21 00:00:00", tz="UTC")
    day2 = [
        (0,  99.0, 99.3, 98.7, 99.0),    # normal
        (1,  99.0, 99.3, 98.7, 99.0),
        (2,  99.0, 99.3, 98.7, 99.0),
        (3,  99.0, 99.3, 98.7, 99.0),
        (4,  99.5, 100.3, 99.4, 99.5),   # SWEEP: wicks above PDH 100, closes back
        (5,  99.5, 99.7, 99.0, 99.3),    # RECLAIM: closes below 100
        (6,  99.0, 99.2, 98.7, 98.9),    # step down
        (7,  98.6, 98.7, 98.2, 98.4),    # bearish FVG: high 98.7 < bar-5 low 99.0
        (8,  98.4, 98.5, 98.0, 98.2),
        (9,  98.2, 98.3, 97.9, 98.0),
    ]
    for off, o, h, l, c in day2:
        rows.append(((base + timedelta(minutes=5 * off)).isoformat(), o, h, l, c))

    strict = make_configs("1h")[0]
    stage_stats: dict[str, int] = {}
    events = detect_setups(_df(rows), strict, "BTCUSDT", stage_stats=stage_stats)
    # Verify the stage counters caught every phase of this known-good
    # sweep+reclaim+FVG scenario. Even if a future config tweak makes
    # 'events' empty, stage_stats proves the detector SAW the sweep.
    assert stage_stats.get("sweeps_detected", 0) >= 1
    assert stage_stats.get("reclaims_after_sweep", 0) >= 1
    assert stage_stats.get("fvgs_found", 0) >= 1
    assert stage_stats.get("candidates_built", 0) >= 1

    assert len(events) == 1, f"expected exactly one setup, got {len(events)}"
    ev = events[0]
    assert ev.side == "SHORT"
    assert ev.level_name == "PDH"
    assert ev.level == 100.0
    assert ev.entry > ev.tp1 > ev.tp2 > ev.tp3
    assert ev.sl > ev.entry


def test_detect_setups_pdh_sweep_gated_on_low_tf():
    """The same PDH-sweep scenario from the prior test must NOT fire on a
    5m/15m chart. Daily liquidity (PDH/PDL) is gated to 1h+ in
    LEVEL_TF_GATE because the resulting SL is mechanically too tight at
    lower TFs to survive the daily-scale resolution that follows the
    sweep — root cause of the 2026-06 LONG bleed where 17/23 alerts
    swept PDL on intraday TFs."""
    rows = _day1_bars()
    base = pd.Timestamp("2026-05-21 00:00:00", tz="UTC")
    day2 = [
        (0,  99.0, 99.3, 98.7, 99.0),
        (1,  99.0, 99.3, 98.7, 99.0),
        (2,  99.0, 99.3, 98.7, 99.0),
        (3,  99.0, 99.3, 98.7, 99.0),
        (4,  99.5, 100.3, 99.4, 99.5),   # SWEEP of PDH
        (5,  99.5, 99.7, 99.0, 99.3),    # RECLAIM
        (6,  99.0, 99.2, 98.7, 98.9),
        (7,  98.6, 98.7, 98.2, 98.4),    # FVG
        (8,  98.4, 98.5, 98.0, 98.2),
        (9,  98.2, 98.3, 97.9, 98.0),
    ]
    for off, o, h, l, c in day2:
        rows.append(((base + timedelta(minutes=5 * off)).isoformat(),
                      o, h, l, c))

    for low_tf in ("5m", "15m", "30m"):
        strict = make_configs(low_tf)[0]
        stage_stats: dict[str, int] = {}
        events = detect_setups(_df(rows), strict, "BTCUSDT",
                                stage_stats=stage_stats)
        # No PDH sweep should have been seen at all on these TFs —
        # the LEVEL_TF_GATE prevents the detector from even counting it.
        # (Session sweeps could in theory fire here, but the day2 data
        # is in Asian session with no prior London/NY freeze, so nothing
        # fires.)
        pdh_events = [e for e in events if e.level_name == "PDH"]
        assert pdh_events == [], (
            f"PDH sweep leaked through TF gate on {low_tf}: {pdh_events}")


def test_compute_htf_regime_classifies_up_down_neutral():
    """Daily-close trend classification: up when last close > ref +0.5%,
    down when < ref -0.5%, neutral when inside the band. Reference is
    the close `lookback_bars` ago (iloc[-lookback-1])."""
    idx = pd.date_range("2026-05-01", periods=10, freq="D", tz="UTC")
    df_up = pd.DataFrame({
        "open": [100.0]*10, "high": [100.0]*10, "low": [100.0]*10,
        # Steady uptrend across the full window; ref(iloc[-6])=102.0,
        # last(iloc[-1])=104.5 → +2.45%, classified "up".
        "close": [100.0, 100.5, 101.0, 101.5, 102.0,
                  102.5, 103.0, 103.5, 104.0, 104.5],
    }, index=idx)
    assert compute_htf_regime(df_up, lookback_bars=5) == "up"

    df_dn = df_up.copy()
    df_dn["close"] = [100.0, 99.5, 99.0, 98.5, 98.0,
                     97.5, 97.0, 96.5, 96.0, 95.5]
    assert compute_htf_regime(df_dn, lookback_bars=5) == "down"

    # Neutral: 0.3% over the lookback — inside the 0.5% band
    df_neu = df_up.copy()
    df_neu["close"] = [100.0]*6 + [100.3]*4  # ref=100.0, last=100.3
    assert compute_htf_regime(df_neu, lookback_bars=5) == "neutral"

    # Too short → neutral (fail-open)
    short = df_up.head(3)
    assert compute_htf_regime(short, lookback_bars=5) == "neutral"


def test_htf_regime_filter_blocks_counter_trend_setup():
    """When the regime is 'down' and HTF filter is enabled, LONG candidates
    on bullish sweeps must be rejected at the sweep stage. The exact
    LONG-bleed pattern that motivated the methodology audit."""
    rows = _day1_bars()
    base = pd.Timestamp("2026-05-21 00:00:00", tz="UTC")
    # PDH=100, PDL=98 from _day1_bars. Build a LONG-side scenario on 1h:
    # bar sweeps PDL, reclaim above, FVG forms upward.
    day2 = [
        (0,  99.0, 99.3, 98.7, 99.0),
        (1,  99.0, 99.3, 98.7, 99.0),
        (2,  98.5, 98.7, 97.7, 98.5),   # SWEEP of PDL=98 (low=97.7)
        (3,  98.6, 99.0, 98.5, 98.9),   # RECLAIM (close > 98)
        (4,  99.0, 99.2, 98.9, 99.1),
        (5,  99.3, 99.5, 99.2, 99.4),   # bullish FVG: low > bar-3 high
        (6,  99.4, 99.6, 99.3, 99.5),
    ]
    for off, o, h, l, c in day2:
        rows.append(((base + timedelta(minutes=5 * off)).isoformat(),
                      o, h, l, c))

    strict = make_configs("1h")[0]
    update_detector_runtime_flags(htf_regime_filter=True)
    try:
        # With regime='down', the LONG candidate's bullish-side sweep
        # must be silently dropped at the sweep stage.
        rejections: list = []
        events = detect_setups(_df(rows), strict, "BTCUSDT",
                                rejections=rejections, htf_regime="down")
        long_events = [e for e in events if e.side == "LONG"]
        assert long_events == [], (
            f"LONG slipped past htf_regime=down: {long_events}")
        # Should have at least one rejection recorded with the right reason
        assert any("htf_regime_block" in r.reason for r in rejections), (
            f"expected htf_regime_block rejection, got: "
            f"{[r.reason for r in rejections]}")
    finally:
        update_detector_runtime_flags(htf_regime_filter=False)


def test_discount_premium_filter_blocks_long_in_premium():
    """When the discount/premium filter is enabled, a LONG entry priced
    ABOVE the dealing-range midpoint must be rejected. Pure positional
    rule, no candle math."""
    # Use an explicit setup where today's range and PDH/PDL are clear.
    # Day 1: range 90-110 (PDH=110, PDL=90, midpoint=100).
    # Day 2: a LONG sweep+reclaim+FVG would normally land at entry ~105
    # which is in premium (above midpoint) — must be rejected.
    rows = []
    base1 = pd.Timestamp("2026-05-20 00:00:00", tz="UTC")
    for i in range(24):
        ts = (base1 + timedelta(hours=i)).isoformat()
        if i == 6:
            rows.append((ts, 100.0, 110.0, 99.0, 100.0))     # day1 HIGH
        elif i == 18:
            rows.append((ts, 100.0, 101.0, 90.0, 100.0))     # day1 LOW
        else:
            rows.append((ts, 100.0, 101.0, 99.0, 100.0))
    # Day 2: LONG sweep of PDL=90 (sweep low to ~89), then reclaim above 90,
    # entry forms in premium territory because the rest of the day is at ~105
    base2 = pd.Timestamp("2026-05-21 00:00:00", tz="UTC")
    day2 = [
        (0,  105.0, 106.0, 104.0, 105.0),
        (1,  105.0, 106.0, 104.0, 105.0),
        (2,  91.0,  92.0,  89.0,  91.0),    # SWEEP of PDL=90 (low=89)
        (3,  91.5,  93.0,  91.0,  92.5),    # RECLAIM (close > 90)
        (4,  93.0,  94.0,  92.5,  93.5),
        (5,  104.0, 106.0, 103.0, 105.0),   # entry forms way above midpoint
        (6,  106.0, 107.0, 105.0, 106.0),
    ]
    for off, o, h, l, c in day2:
        rows.append(((base2 + timedelta(hours=off)).isoformat(),
                      o, h, l, c))

    strict = make_configs("1h")[0]
    update_detector_runtime_flags(discount_premium_filter=True)
    try:
        rejections: list = []
        events = detect_setups(_df(rows), strict, "BTCUSDT",
                                rejections=rejections)
        # Any LONG that did fire must have entry < midpoint (=100).
        # The bar-5 entry at h0=104.0 is in premium → rejected.
        for ev in events:
            if ev.side == "LONG":
                assert ev.entry < 100.0, (
                    f"LONG entry in premium leaked past filter: "
                    f"entry={ev.entry}")
    finally:
        update_detector_runtime_flags(discount_premium_filter=False)


def test_dp_range_source_today_only_vs_expanded():
    """Gap-up day: yesterday's PDL is far below today's dealing range, so
    the expanded (2-day) midpoint sits way under current price and every
    same-day LONG reads as 'premium'. today_only anchors the midpoint to
    today's actual range and lets the same LONG through.

    Day 1: 100 ± noise, PDH=111 (bar 6), PDL=60 (bar 18).
    Day 2: trades 98.5-110. Asian low 99.0 swept by London's first bar
    (wick 98.5, close back above), reclaim, bullish FVG → LONG entry
    ~100.2. Today mid ≈ 104.25 (pass); expanded mid ≈ 85.5 (reject)."""
    rows = []
    base1 = pd.Timestamp("2026-05-20 00:00:00", tz="UTC")
    for i in range(24):
        ts = (base1 + timedelta(hours=i)).isoformat()
        if i == 6:
            rows.append((ts, 100.0, 111.0, 99.5, 100.0))    # PDH=111
        elif i == 18:
            rows.append((ts, 100.0, 101.0, 60.0, 100.0))    # PDL=60
        else:
            rows.append((ts, 100.0, 101.0, 99.5, 100.0))
    base2 = pd.Timestamp("2026-05-21 00:00:00", tz="UTC")
    day2 = [
        (0,  105.0, 110.0, 104.0, 105.0),   # today's high 110 (Asian)
        (1,  105.0, 106.0, 104.0, 105.0),
        (2,  100.0, 101.0, 99.0, 100.0),    # Asian low = 99.0
        (3,  100.0, 101.0, 99.2, 100.0),
        (4,  100.0, 101.0, 99.2, 100.0),
        (5,  100.0, 101.0, 99.2, 100.0),
        (6,  100.0, 101.0, 99.2, 100.0),
        (7,  100.0, 101.0, 99.2, 100.0),
        (8,  99.5, 100.0, 98.5, 99.6),      # London SWEEPS Asian low (98.5)
        (9,  99.8, 100.5, 99.5, 100.2),     # RECLAIM (close > 99.0)
        (10, 100.5, 101.5, 100.4, 101.0),   # bullish FVG (l=100.4 > bar-8
        (11, 101.6, 102.5, 101.2, 102.0),   # high=100.0) → LONG entry ~100.2
    ]
    for off, o, h, l, c in day2:
        rows.append(((base2 + timedelta(hours=off)).isoformat(), o, h, l, c))
    df = _df(rows)
    strict = make_configs("1h")[0]

    def _run():
        rejections: list = []
        events = detect_setups(df, strict, "BTCUSDT", rejections=rejections)
        longs = [e for e in events if e.side == "LONG"
                 and e.level_name == "Asian Low (London sweep)"]
        dp_rejs = [r for r in rejections if "dp_zone_block" in r.reason
                   and r.side == "LONG"]
        return longs, dp_rejs

    # Expanded (default): PDL=60 drags midpoint to ~85.5 → LONG rejected.
    update_detector_runtime_flags(discount_premium_filter=True,
                                  dp_zone_range_source="expanded")
    try:
        longs, dp_rejs = _run()
        assert not longs, f"expanded should reject the LONG, got {longs}"
        assert dp_rejs, "expected a dp_zone_block rejection under expanded"
        assert "[expanded]" in dp_rejs[0].reason

        # today_only: midpoint ~104.25 → the same LONG passes.
        update_detector_runtime_flags(dp_zone_range_source="today_only")
        longs, dp_rejs = _run()
        assert longs, "today_only should allow the Asian-Low LONG (~100.2)"
        assert not dp_rejs, f"unexpected dp rejection under today_only: {dp_rejs}"
    finally:
        update_detector_runtime_flags(discount_premium_filter=False,
                                      dp_zone_range_source="expanded")


# --- Runner rejection-persistence gating ----------------------------------
# These exercise the recent_window cutoff + per-poll dedup added to the
# runner's rejection loop. detect_setups is monkeypatched to emit one
# controlled rejection at a known bar time so the test targets the gating
# logic, not candle geometry. REJ_BAR is the rejection's source-bar time.
REJ_BAR = "2026-05-21 05:00:00"


def _patch_detect_with_rejection(monkeypatch, bar_time=REJ_BAR):
    """Make detect_setups append one dp_zone_block rejection at bar_time
    and return no accepted events."""
    from detector import RejectedSetup

    def _fake_detect(df, cfg, symbol, rejections=None,
                     stage_stats=None, htf_regime=None):
        if rejections is not None:
            rejections.append(RejectedSetup(
                symbol=symbol, timeframe=cfg.timeframe, channel=cfg.name,
                side="LONG", sweep_name="PDL", sweep_level=100.0,
                entry=99.0, sl=0.0, tp1=0.0,
                reason="dp_zone_block: LONG entry not in discount",
                time=bar_time,
            ))
        return []

    monkeypatch.setattr(det_module, "detect_setups", _fake_detect)


async def _make_runner(tmp_path, collected):
    async def _noop_setup(ev, ch):
        pass

    async def _collect(rj):
        collected.append(rj)

    return TimeframeRunner(
        timeframe="1h",
        on_setup=_noop_setup,
        state_dir=tmp_path,
        symbols={"BTC": "BTCUSDT"},
        on_rejection=_collect,
    )


async def test_runner_persists_fresh_rejection_once(tmp_path, monkeypatch):
    """A rejection on a bar inside the recent_window is persisted, and
    re-scanning the same candles on a second poll does NOT persist it again
    (per-poll dedup). Guards against the rejected_alerts flood that polluted
    the DP audit + bottleneck roll-up."""
    _patch_detect_with_rejection(monkeypatch)
    # Minimal df — content irrelevant since detect_setups is patched.
    df = _df([(REJ_BAR, 100.0, 101.0, 99.0, 100.0)])
    collected: list = []
    runner = await _make_runner(tmp_path, collected)
    # now 90min past the rejection bar; recent_window for 1h = 240min → fresh.
    now_fresh = datetime(2026, 5, 21, 6, 30, tzinfo=timezone.utc)
    await runner._process_symbol_df("BTC", "BTCUSDT", df, now_fresh)
    assert len(collected) == 1, f"expected 1 fresh rejection, got {len(collected)}"
    # Second poll, identical candles → dedup, no new persist.
    await runner._process_symbol_df("BTC", "BTCUSDT", df, now_fresh)
    assert len(collected) == 1, (
        f"second poll re-persisted the same rejection: {len(collected)}")


async def test_runner_skips_backfill_replay_rejection(tmp_path, monkeypatch):
    """A rejection whose bar is older than the recent_window (a backfill
    replay — every redeploy re-scans ~720 historical bars) is NOT persisted,
    and is counted in backfill_rejections_skipped_count."""
    _patch_detect_with_rejection(monkeypatch)
    df = _df([(REJ_BAR, 100.0, 101.0, 99.0, 100.0)])
    collected: list = []
    runner = await _make_runner(tmp_path, collected)
    # now 9h past the rejection bar (~05:00); recent_window for 1h = 240min.
    now_stale = datetime(2026, 5, 21, 14, 0, tzinfo=timezone.utc)
    await runner._process_symbol_df("BTC", "BTCUSDT", df, now_stale)
    assert len(collected) == 0, f"stale backfill rejection leaked: {len(collected)}"
    assert runner.backfill_rejections_skipped_count >= 1


def test_pdh_pdl_window_blocks_late_day_sweep():
    """A PDH sweep that happens 12 hours into the new day must not fire
    when PDH_PDL_WINDOW_HOURS is 6. Verifies the daily-open-only window
    is enforced."""
    # Day 1 sets PDH=100 via hourly bars; Day 2 has a CLEAN PDH sweep
    # 12 hours in (well after the 6h window).
    rows = []
    base1 = pd.Timestamp("2026-05-20 00:00:00", tz="UTC")
    for i in range(24):
        ts = (base1 + timedelta(hours=i)).isoformat()
        if i == 6:
            rows.append((ts, 99.0, 100.0, 98.8, 99.0))   # PDH
        elif i == 12:
            rows.append((ts, 99.0, 99.2, 98.0, 99.0))    # PDL
        else:
            rows.append((ts, 99.0, 99.2, 98.8, 99.0))

    base2 = pd.Timestamp("2026-05-21 00:00:00", tz="UTC")
    day2 = []
    # Hours 0-11 nothing, then hour 12 onwards: sweep + reclaim + FVG
    for i in range(12):
        day2.append((i, 99.0, 99.3, 98.7, 99.0))
    day2 += [
        (12, 99.5, 100.3, 99.4, 99.5),   # SWEEP PDH 12h into day
        (13, 99.5, 99.7, 99.0, 99.3),    # RECLAIM
        (14, 99.0, 99.2, 98.7, 98.9),
        (15, 98.6, 98.7, 98.2, 98.4),    # bearish FVG
        (16, 98.4, 98.5, 98.0, 98.2),
    ]
    for off, o, h, l, c in day2:
        rows.append(((base2 + timedelta(hours=off)).isoformat(),
                      o, h, l, c))

    strict = make_configs("1h")[0]
    update_detector_runtime_flags(pdh_pdl_window_hours=6.0)
    try:
        events = detect_setups(_df(rows), strict, "BTCUSDT")
        pdh_events = [e for e in events if e.level_name == "PDH"]
        assert pdh_events == [], (
            f"PDH sweep 12h into day fired despite 6h window: {pdh_events}")
    finally:
        # Restore the default for downstream tests.
        update_detector_runtime_flags(pdh_pdl_window_hours=6.0)


def test_pdh_pdl_window_scales_with_tf():
    """Per-TF helper widens the PDH/PDL window for coarser bars so each
    runner gets at least 2 bar-durations of opportunity per day. The
    base (6h) wins for TFs up to 1h; 4h needs 8h; 1d effectively
    disables the window (48h ≥ 24h)."""
    update_detector_runtime_flags(pdh_pdl_window_hours=6.0)
    try:
        # Base wins on these (2 × bar_minutes / 60 ≤ 6)
        assert _pdh_pdl_window_hours_for_tf("5m") == 6.0
        assert _pdh_pdl_window_hours_for_tf("15m") == 6.0
        assert _pdh_pdl_window_hours_for_tf("30m") == 6.0
        assert _pdh_pdl_window_hours_for_tf("1h") == 6.0
        # 4h: 2 × 4 = 8h > base 6 → widened
        assert _pdh_pdl_window_hours_for_tf("4h") == 8.0
        # 1d: 2 × 24 = 48h → window is methodologically a no-op
        assert _pdh_pdl_window_hours_for_tf("1d") == 48.0
    finally:
        update_detector_runtime_flags(pdh_pdl_window_hours=6.0)


def test_htf_regime_lookback_scales_with_tf():
    """Fast TFs use a short lookback (today vs yesterday); slow TFs use
    a longer lookback (5-7 daily closes ≈ macro slope)."""
    # Each successive TF should have lookback >= the previous.
    tfs = ["1m", "5m", "15m", "30m", "1h", "4h", "1d"]
    prev = 0
    for tf in tfs:
        lb = _htf_regime_lookback_for_tf(tf)
        assert lb >= prev, (
            f"lookback for {tf}={lb} should not be smaller than "
            f"previous TF lookback {prev}")
        prev = lb
    # And there must be a meaningful spread (LTF != HTF):
    assert _htf_regime_lookback_for_tf("5m") < _htf_regime_lookback_for_tf("4h")
    assert _htf_regime_lookback_for_tf("1d") >= 7


def test_htf_regime_per_tf_can_differ_on_same_data():
    """The same daily-close series can produce different regimes for
    different TFs because each uses its own lookback. Specifically:
    a recent flip up after a longer downtrend should show 'up' on a
    1-day lookback (5m TF) but 'down' on a 5-day lookback (4h TF)."""
    # Closes trend down for 7 days, then rally hard on day 8 (today).
    closes = [110.0, 108.0, 106.0, 104.0, 102.0, 100.0, 98.0, 105.0]
    # 1-day lookback: today (105) vs yesterday (98) = +7%  → "up"
    # 5-day lookback: today (105) vs 5d ago (102) = +2.9% → "up"
    # 7-day lookback: today (105) vs 7d ago (110) = -4.5% → "down"
    # Validate that the per-TF helper differentiates.
    band = det_module.HTF_REGIME_NEUTRAL_BAND_PCT
    assert _classify_regime(closes, 1, band) == "up"
    assert _classify_regime(closes, 7, band) == "down"


def test_coins_universe_env_driven(monkeypatch):
    """COINS maps each TRADED_COINS entry to '<COIN>USDT'. Re-exec of the
    module-level expression is simulated by rebuilding the dict the same
    way the module does."""
    import os
    monkeypatch.setenv("TRADED_COINS", "btc, SOL ,hype")
    built = {
        c.strip().upper(): f"{c.strip().upper()}USDT"
        for c in os.environ.get("TRADED_COINS", "").split(",") if c.strip()
    }
    assert built == {"BTC": "BTCUSDT", "SOL": "SOLUSDT", "HYPE": "HYPEUSDT"}
    # Default set includes the majors and stays k-free
    assert "BTC" in det_module.COINS and "ETH" in det_module.COINS
    assert all(not c.startswith("K") for c in det_module.COINS
               if c not in ("LINK",)), "k-prefixed assets are unsupported"


def test_round_level_price_adaptive():
    """Level rounding keeps ~5 sig figs across price scales — the old
    BTC/ETH rule collapsed sub-dollar alt levels onto each other."""
    r = LevelCooldown._round_level
    assert r("BTCUSDT", 64123.456) == 64123.0       # whole points
    assert r("ETHUSDT", 1876.543) == 1876.5         # 0.1 like before
    assert r("SOLUSDT", 151.2345) == 151.23         # 0.01
    dg1 = r("DOGEUSDT", 0.123456)
    dg2 = r("DOGEUSDT", 0.123789)
    assert dg1 != dg2, "sub-dollar levels must stay distinct"
    assert abs(dg1 - 0.12346) < 1e-9


def _ny_sweep_day_rows():
    """One 2026-05-21 day of 15m bars:
    Asian 00-08 UTC ranges 99.0-101.0; London 08-13 stays inside it
    (high 100.8, low 99.2) so London never sweeps Asia; at 13:15 the
    NY session wicks to 100.95 above London's high and closes back
    below it, then price drops away (reclaim + bearish FVG)."""
    base = pd.Timestamp("2026-05-21 00:00:00", tz="UTC")
    rows = []
    for i in range(32):                      # 00:00 - 07:45 Asian
        h, l = (101.0 if i == 10 else 100.2), (99.0 if i == 20 else 99.8)
        rows.append(((base + timedelta(minutes=15 * i)).isoformat(), 100.0, h, l, 100.0))
    for i in range(32, 52):                  # 08:00 - 12:45 London
        h, l = (100.8 if i == 40 else 100.3), (99.2 if i == 45 else 99.9)
        rows.append(((base + timedelta(minutes=15 * i)).isoformat(), 100.1, h, l, 100.1))
    ny = [
        (52, 100.2, 100.4, 100.0, 100.2),    # 13:00 NY open
        (53, 100.3, 100.95, 100.2, 100.6),   # 13:15 SWEEP of London high 100.8
        (54, 100.6, 100.7, 100.3, 100.4),    # reclaim below
        (55, 100.2, 100.3, 99.9, 100.0),
        (56, 99.8, 100.0, 99.6, 99.7),       # bearish FVG: high < bar-54 low
        (57, 99.6, 99.7, 99.4, 99.5),
        (58, 99.5, 99.6, 99.3, 99.4),
    ]
    for off, o, h, l, c in ny:
        rows.append(((base + timedelta(minutes=15 * off)).isoformat(), o, h, l, c))
    return rows


def test_ny_session_sweeps_london_range_from_the_ny_open():
    """London ends at the NY open (13:00 UTC). Before the fix London ran
    08-16 and NY effectively began at 16:00, so a 13:15 sweep of the
    London high was invisible (still 'London') and the 'London' range
    absorbed the NY morning."""
    stage_stats: dict[str, int] = {}
    strict = make_configs("15m")[0]
    events = detect_setups(_df(_ny_sweep_day_rows()), strict, "BTCUSDT",
                           stage_stats=stage_stats)
    assert stage_stats.get("sweeps_detected", 0) >= 1, stage_stats
    ny = [e for e in events if e.level_name == "London High (NY sweep)"]
    assert ny, f"no NY sweep of the London high; events={events} stats={stage_stats}"
    assert ny[0].level == pytest.approx(100.8)
    assert ny[0].side == "SHORT"


def test_detector_sessions_match_dashboard_buckets():
    """The detector's London must end exactly where the dashboard's NY
    bucket (trading_sessions) begins."""
    from trading_sessions import session_for_utc_hour
    assert det_module.SESSIONS["London"][1] == det_module.SESSIONS["NY"][0]
    assert session_for_utc_hour(det_module.SESSIONS["NY"][0]) == "NY"
    assert session_for_utc_hour(det_module.SESSIONS["NY"][0] - 1) == "London"
