"""
Liquidity sweep + reclaim + FVG detector — multi-timeframe Python port of the
original Pine logic.

Polls Hyperliquid candles across multiple timeframes (5m, 15m, 30m, 1h, 4h, 1d)
and emits FULL_SETUP events when the canonical ICT sequence is detected:
  sweep of liquidity level -> reclaim through level -> FVG within N bars.

Each timeframe runs strict + loose configs in parallel. Detector logic is
identical across timeframes; what changes per-TF is the candle interval, the
fetch window, the polling cadence, and the reclaim/FVG bar windows (smaller
counts at HTF because 20 bars on 1d is 20 days).

Caveat at HTF: session-sweep concepts (Asian/London/NY) degrade above 1h because
sessions are shorter than a few bars. PDH/PDL and prev 4H levels still fire on
HTF but session sweeps will be rare-to-nonexistent. This is by design — keeping
the algorithm uniform makes cross-timeframe comparisons meaningful.
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import os
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Literal

import httpx
import pandas as pd

log = logging.getLogger("detector")

Channel = Literal["strict", "loose"]

# ---------------------------------------------------------------------------
# Timeframes
# ---------------------------------------------------------------------------
# Hyperliquid candle intervals we support.
TIMEFRAMES: list[str] = ["5m", "15m", "30m", "1h", "4h", "1d"]

# Per-timeframe defaults. Reclaim and FVG windows shrink at HTF because 20
# bars on 1d is 20 days — far too long for a "prompt" reclaim.
@dataclass(frozen=True)
class TimeframeDefaults:
    interval: str          # Hyperliquid interval string
    fetch_bars: int        # how many bars to pull per poll
    poll_seconds: int      # how often to poll
    reclaim_within: int    # max bars between sweep and reclaim
    fvg_within: int        # max bars between reclaim and FVG
    cooldown_minutes: int  # min minutes between alerts on the same level


TF_DEFAULTS: dict[str, TimeframeDefaults] = {
    "1m":  TimeframeDefaults("1m",  720, 30,   20, 10,  30),
    "5m":  TimeframeDefaults("5m",  576, 45,   16, 8,   60),
    "15m": TimeframeDefaults("15m", 192, 60,   12, 6,   120),
    "30m": TimeframeDefaults("30m", 240, 120,  10, 5,   240),
    "1h":  TimeframeDefaults("1h",  240, 300,  8,  4,   360),
    "4h":  TimeframeDefaults("4h",  180, 600,  6,  3,   720),
    "1d":  TimeframeDefaults("1d",  90,  1800, 5,  3,   1440),
}

# Minimum risk distance as fraction of entry price. From journal §5.7 (original)
# and recalibrated 2026-05-18: the original implementation used a flat per-(symbol,TF)
# points table (BTC 15m=200, 30m=250, ...) which became a market-regime trap when BTC
# dropped from ~$95k to ~$78k — same point thresholds = much larger % of price, and
# 100% of candidates started getting rejected as "risk_too_tight". A percentage-of-entry
# floor auto-scales with price, treats BTC/ETH symmetrically, and matches the actual
# constraint (round-trip friction = % of notional, not points).
# 2026-05-22: lowered 0.10% → 0.08%. In a tight, shallow-sweep regime the 0.10%
# floor was again rejecting ~100% of candidates (rejection log was wall-to-wall
# risk_too_tight at 0.05-0.09%). 0.08% still covers Hyperliquid round-trip taker
# fees (~0.05-0.06%) with margin and still filters the genuinely tiny ~0.05%
# scalp-chop setups. Override via the MIN_RISK_PCT_OF_ENTRY env var.
MIN_RISK_PCT_OF_ENTRY: float = float(os.environ.get("MIN_RISK_PCT_OF_ENTRY", "0.0008"))

# Minimum stop-loss distance as fraction of entry price. From journal §5.8:
# tight SLs (15-25pt on 1m) get hit by ordinary wicks; floor SL distance at
# ~0.05% of price (BTC: ~$40 at $80k, ETH: ~$1 at $2k) before checking risk.
MIN_SL_PCT_OF_ENTRY: float = float(os.environ.get("MIN_SL_PCT_OF_ENTRY", "0.0005"))

# Hard ceiling on R:R for TP1. The methodology spec says 2R, but the journal
# (§5.4) found TP1 often 30-50pt too ambitious on counter-trend setups. Anything
# below this floor is rejected entirely — alert is too low-quality to fire.
MIN_RR_FLOOR: float = float(os.environ.get("MIN_RR_FLOOR", "1.5"))

# How far past the sweep extreme to place the SL, as fraction of entry
# price. Default 0.05% — minimal structural buffer per ICT methodology.
# Raise to widen all stops: at 0.0020 (=0.20%) most setups in tight-range
# regimes naturally clear the fee-math floor (MIN_RISK_PCT_OF_ENTRY)
# without lowering it. TPs scale with SL via R-multiples, so a wider
# buffer also extends TP1/2/3 — fewer-but-fatter trades.
# Override via SL_BUFFER_PCT_BEYOND_SWEEP env var or live engine_state.
SL_BUFFER_PCT_BEYOND_SWEEP: float = float(
    os.environ.get("SL_BUFFER_PCT_BEYOND_SWEEP", "0.0005"))

# Hours from the start of a new daily candle during which PDH/PDL sweeps
# are considered fresh enough to fire. Beyond this window, a sweep of
# yesterday's high/low is just price chop unrelated to the daily-open
# liquidity grab the methodology targets. ICT references a "first 4-6
# hours of the new day" rule of thumb; 6h gives a comfortable margin.
# Setting to 24 (or higher) effectively disables this window.
#
# The effective window scales with TF — coarser bars need a wider
# window so each scanner gets at least 2 bars of opportunity per day.
# Computed as max(PDH_PDL_WINDOW_HOURS, 2 × bar_duration_hours), so:
#   5m / 15m / 30m / 1h → 6h (base wins)
#   4h → 8h (2 × 4h ≥ 6h, 2 bars within window)
#   1d → 48h (always within window — methodologically a no-op)
PDH_PDL_WINDOW_HOURS: float = float(
    os.environ.get("PDH_PDL_WINDOW_HOURS", "6.0"))


def _pdh_pdl_window_hours_for_tf(tf: str) -> float:
    """Effective PDH/PDL freshness window in hours for `tf`. Scales the
    base window up on HTFs so a runner with 4h or 1d bars still gets at
    least two scans per day inside the window."""
    base = PDH_PDL_WINDOW_HOURS
    bar_minutes = INTERVAL_MINUTES.get(tf, 60)
    return max(base, 2.0 * bar_minutes / 60.0)


# HTF regime filter — when True (live: engine_state.htf_regime_filter),
# rejects LONG candidates when the daily trend is bearish and SHORT
# candidates when bullish. The regime is computed from each coin's 1d
# candles by the 1d runner and cached in _HTF_REGIME_CACHE for other
# runners to read. The LOOKBACK SCALES PER TF — short-TF entries care
# about recent daily action (1-2 day lookback), longer-TF entries
# care about the macro daily slope (5-7 day lookback). Small moves
# within ±HTF_REGIME_NEUTRAL_BAND_PCT of the lookback anchor are
# treated as "neutral" (no filter applied — fail-open).
HTF_REGIME_FILTER_ENABLED: bool = (
    os.environ.get("HTF_REGIME_FILTER_ENABLED", "false").lower() == "true")
HTF_REGIME_LOOKBACK_BARS: int = int(
    os.environ.get("HTF_REGIME_LOOKBACK_BARS", "5"))
HTF_REGIME_NEUTRAL_BAND_PCT: float = float(
    os.environ.get("HTF_REGIME_NEUTRAL_BAND_PCT", "0.005"))

# Per-TF lookback (in 1d bars) for the HTF regime slope. Faster TFs
# respond to faster regime shifts; slower TFs want the macro picture.
# A 1m / 5m trader cares about today's daily intraday vs yesterday's
# close (1-bar lookback ≈ 24h); a 1d trader cares about the weekly
# slope (7-bar lookback ≈ 1 week).
HTF_REGIME_LOOKBACK_BY_TF: dict[str, int] = {
    "1m":  1,
    "5m":  1,
    "15m": 2,
    "30m": 2,
    "1h":  3,
    "4h":  5,
    "1d":  7,
}


def _htf_regime_lookback_for_tf(tf: str) -> int:
    """Per-TF lookback in daily bars. Falls back to
    HTF_REGIME_LOOKBACK_BARS for unknown TFs."""
    return HTF_REGIME_LOOKBACK_BY_TF.get(tf, HTF_REGIME_LOOKBACK_BARS)

# Discount/Premium zone filter — when True, LONG candidates must enter
# in "discount" (entry below the dealing-range midpoint) and SHORT
# candidates in "premium" (entry above the midpoint). The dealing
# range adapts during the session: starts as PDH/PDL, widens to
# include today's high/low as the day progresses.
DISCOUNT_PREMIUM_FILTER_ENABLED: bool = (
    os.environ.get("DISCOUNT_PREMIUM_FILTER_ENABLED", "false").lower()
    == "true")

# How the DP dealing range is anchored. The discount/premium PRINCIPLE
# (buy discount, sell premium) is methodology; the range ANCHOR is an
# implementation choice:
#   'expanded'   — max(today_high, PDH) / min(today_low, PDL). Original
#                  behaviour. On trending days the prior day's extreme
#                  drags the midpoint away from current price action,
#                  so fresh same-day setups read as wrong-side and get
#                  rejected (DP audit: ~90% of trusted rejections would
#                  pass under today-only).
#   'today_only' — today's high/low only. Midpoint tracks the current
#                  day's actual dealing range.
DP_ZONE_RANGE_SOURCE: str = (
    os.environ.get("DP_ZONE_RANGE_SOURCE", "expanded").strip().lower())

# Per-coin daily-close cache. Updated by the 1d runner at the end of
# each scan; read by non-1d runners on each detect_setups call. Each
# runner derives its OWN TF-scoped regime from the cached closes using
# _htf_regime_lookback_for_tf. Storing closes (not a single regime
# string) is what lets a 5m runner see "24h trend" while the 4h runner
# sees "5-day trend" off the same data.
# Structure: {coin_upper: [close_0, close_1, ..., close_n]}
# Missing key = first 1d poll hasn't run yet (treat as 'neutral').
_HTF_CLOSE_CACHE: dict[str, list[float]] = {}


def compute_htf_regime(df_1d: "pd.DataFrame",
                        lookback_bars: int = HTF_REGIME_LOOKBACK_BARS,
                        neutral_band_pct: float = HTF_REGIME_NEUTRAL_BAND_PCT,
                        ) -> str:
    """Classify the current HTF regime from daily candles.

    Returns 'up' / 'down' / 'neutral' based on the % change between the
    latest close and the close `lookback_bars` ago. Moves smaller than
    `neutral_band_pct` either direction are 'neutral' — no filter
    applied, because the trend isn't established enough to lean on.

    Empty or too-short DataFrames return 'neutral' (fail-open: a missing
    regime shouldn't accidentally block all trades)."""
    if df_1d is None or df_1d.empty or len(df_1d) < lookback_bars + 1:
        return "neutral"
    try:
        last = float(df_1d["close"].iloc[-1])
        ref = float(df_1d["close"].iloc[-lookback_bars - 1])
    except (KeyError, IndexError, TypeError, ValueError):
        return "neutral"
    if ref <= 0:
        return "neutral"
    change = (last - ref) / ref
    if change > neutral_band_pct:
        return "up"
    if change < -neutral_band_pct:
        return "down"
    return "neutral"


def _classify_regime(closes: list[float], lookback_bars: int,
                      neutral_band_pct: float) -> str:
    """Inner classifier — operates on a raw close list so callers can
    scope by lookback per-TF without rebuilding a DataFrame each time."""
    if not closes or len(closes) < lookback_bars + 1:
        return "neutral"
    try:
        last = float(closes[-1])
        ref = float(closes[-lookback_bars - 1])
    except (TypeError, ValueError, IndexError):
        return "neutral"
    if ref <= 0:
        return "neutral"
    change = (last - ref) / ref
    if change > neutral_band_pct:
        return "up"
    if change < -neutral_band_pct:
        return "down"
    return "neutral"


def update_htf_closes_for_coin(coin: str, df_1d: "pd.DataFrame") -> None:
    """Publish the daily-close series for a coin so non-1d runners can
    derive their own TF-scoped regime. Called by the 1d runner after
    each scan. Keeps only the last 30 closes — enough for any lookback
    we'd reasonably use."""
    if df_1d is None or df_1d.empty:
        return
    try:
        closes = [float(x) for x in df_1d["close"].tolist()][-30:]
    except (KeyError, TypeError, ValueError):
        return
    if closes:
        _HTF_CLOSE_CACHE[coin.upper()] = closes


def get_htf_regime_for_coin_at_tf(coin: str, tf: str) -> str | None:
    """Return the HTF regime AS SCOPED FOR `tf`. Different TFs use
    different lookbacks (see HTF_REGIME_LOOKBACK_BY_TF) so a fast TF
    can react to a daily flip even while a slow TF still reports the
    macro trend. Returns None when the 1d runner hasn't seeded the
    close cache yet (fail-open)."""
    closes = _HTF_CLOSE_CACHE.get(coin.upper())
    if not closes:
        return None
    lookback = _htf_regime_lookback_for_tf(tf)
    return _classify_regime(closes, lookback, HTF_REGIME_NEUTRAL_BAND_PCT)


def update_detector_runtime_flags(*,
                                    htf_regime_filter: bool | None = None,
                                    discount_premium_filter: bool | None = None,
                                    pdh_pdl_window_hours: float | None = None,
                                    dp_zone_range_source: str | None = None,
                                    ) -> None:
    """Live-toggle the methodology gates without a restart. Called from
    /admin/engine/config when the operator flips a flag in the dashboard.
    Each None arg leaves the current value unchanged."""
    global HTF_REGIME_FILTER_ENABLED, DISCOUNT_PREMIUM_FILTER_ENABLED
    global PDH_PDL_WINDOW_HOURS, DP_ZONE_RANGE_SOURCE
    if htf_regime_filter is not None:
        HTF_REGIME_FILTER_ENABLED = bool(htf_regime_filter)
    if discount_premium_filter is not None:
        DISCOUNT_PREMIUM_FILTER_ENABLED = bool(discount_premium_filter)
    if pdh_pdl_window_hours is not None and pdh_pdl_window_hours > 0:
        PDH_PDL_WINDOW_HOURS = float(pdh_pdl_window_hours)
    if dp_zone_range_source is not None:
        src = str(dp_zone_range_source).strip().lower()
        if src in ("expanded", "today_only"):
            DP_ZONE_RANGE_SOURCE = src


def update_detector_thresholds(*, min_risk_pct: float | None = None,
                                  min_sl_pct: float | None = None,
                                  min_rr_floor: float | None = None,
                                  sweep_age_caps: dict[str, int] | None = None,
                                  sl_buffer_pct: float | None = None) -> None:
    """Live-tuning hook called from webhook_receiver's refresh task. Lets the
    operator dial detector strictness from the dashboard without a redeploy.
    Values of None or <= 0 are ignored (caller should pass None to mean
    'leave alone', and the store's get_engine_config translates DB NULL to
    None so the env-driven default sticks).

    Race-safety: the detector runner reads these as plain module globals
    inside detect_setups(), which runs synchronously inside an async task.
    Updates from this setter and reads from the runner can't interleave —
    Python's GIL makes simple float assignments atomic."""
    global MIN_RISK_PCT_OF_ENTRY, MIN_SL_PCT_OF_ENTRY, MIN_RR_FLOOR, SL_BUFFER_PCT_BEYOND_SWEEP
    if min_risk_pct is not None and min_risk_pct > 0:
        MIN_RISK_PCT_OF_ENTRY = float(min_risk_pct)
    if min_sl_pct is not None and min_sl_pct > 0:
        MIN_SL_PCT_OF_ENTRY = float(min_sl_pct)
    if min_rr_floor is not None and min_rr_floor > 0:
        MIN_RR_FLOOR = float(min_rr_floor)
    if sl_buffer_pct is not None and sl_buffer_pct > 0:
        SL_BUFFER_PCT_BEYOND_SWEEP = float(sl_buffer_pct)
    if sweep_age_caps:
        # Per-TF caps. Merge — unspecified TFs keep their existing value.
        # Caller passes only TFs the operator chose to override.
        for tf, val in sweep_age_caps.items():
            try:
                ival = int(val)
                if ival > 0:
                    MAX_SWEEP_AGE_BY_TF[tf] = ival
            except (TypeError, ValueError):
                continue


def current_detector_thresholds() -> dict[str, Any]:
    """Diagnostic readback — used by the health/diagnose endpoints so the
    operator can see what values the detector is actually using right now."""
    return {
        "min_risk_pct_of_entry": MIN_RISK_PCT_OF_ENTRY,
        "min_sl_pct_of_entry": MIN_SL_PCT_OF_ENTRY,
        "min_rr_floor": MIN_RR_FLOOR,
        "sl_buffer_pct_beyond_sweep": SL_BUFFER_PCT_BEYOND_SWEEP,
        "max_sweep_age_by_tf": dict(MAX_SWEEP_AGE_BY_TF),
    }

# Wall-clock cap on sweep staleness. Late-firing setups (sweep hours ago,
# reclaim only just happened) historically underperform — see journal §5.6.
#
# Per-TF caps: tuned to roughly 12-24 bars of the TF, because that's how
# long sweep liquidity stays "fresh" structurally per ICT methodology.
# A 5m sweep loses meaning fast (markets revert); a 1d sweep stays
# relevant for a week. Override via MAX_SWEEP_AGE_<TF> env vars.
MAX_SWEEP_AGE_BY_TF: dict[str, int] = {
    "1m":  int(os.environ.get("MAX_SWEEP_AGE_1M",  "60")),    # 60 bars
    "5m":  int(os.environ.get("MAX_SWEEP_AGE_5M",  "120")),   # 24 bars — current LTF baseline
    "15m": int(os.environ.get("MAX_SWEEP_AGE_15M", "240")),   # 16 bars — 4h relevance
    "30m": int(os.environ.get("MAX_SWEEP_AGE_30M", "360")),   # 12 bars — 6h relevance
    "1h":  int(os.environ.get("MAX_SWEEP_AGE_1H",  "720")),   # 12 bars — half-day
    "4h":  int(os.environ.get("MAX_SWEEP_AGE_4H",  "2880")),  # 12 bars — 2-day relevance
    "1d":  int(os.environ.get("MAX_SWEEP_AGE_1D",  "10080")), # 7 bars  — 1 week
}
# Legacy single-value constant, kept for backward compat with any code
# still importing it. Equals the 5m default.
MAX_SWEEP_AGE_MINUTES: int = MAX_SWEEP_AGE_BY_TF["5m"]


def _sweep_age_cap_for(tf: str) -> int:
    """Look up the sweep-age cap for a TF; fall back to MAX_SWEEP_AGE_MINUTES
    if the TF isn't in the table (defensive — shouldn't happen with current
    config but harmless if a new TF gets added)."""
    return MAX_SWEEP_AGE_BY_TF.get(tf, MAX_SWEEP_AGE_MINUTES)


# ---------------------------------------------------------------------------
# Channel config — per (timeframe, strict|loose)
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class ChannelConfig:
    name: Channel
    timeframe: str
    timing_min: int       # max minutes from session open for session-sweep to count
    dev_pct: float        # max deviation as fraction of prior range %
    fvg_within: int       # bars between reclaim and FVG
    reclaim_within: int   # bars between sweep and reclaim
    min_rr: float


def make_configs(timeframe: str) -> tuple[ChannelConfig, ...]:
    """Build the channel configs for a given timeframe.

    Returns a tuple of ChannelConfig — currently strict-only. The loose
    channel was retired (research-only, never traded, cost $ in grader
    calls + detector compute without delivering tradeable signal).
    Callers iterate the tuple; the receiver / engine / dashboard accept
    only 'strict' going forward. Historical loose rows in alerts /
    journal_entries remain — analytics queries naturally filter to
    strict via the default channel filter.
    """
    d = TF_DEFAULTS[timeframe]
    strict = ChannelConfig(
        name="strict", timeframe=timeframe,
        timing_min=120, dev_pct=0.30,
        fvg_within=d.fvg_within, reclaim_within=d.reclaim_within, min_rr=2.0,
    )
    return (strict,)


# UTC session hours (start, end). End is exclusive. Sessions must not
# overlap: each bar belongs to the first match, so the old London
# (8, 16) swallowed 13:00-16:00. That pushed the effective NY open to
# 16:00 UTC (NY sweeps looked for 3h late) and let the NY morning set
# the "London" high/low. London ends at the NY open, matching the
# dashboard's Session Edge buckets (trading_sessions.py).
SESSIONS: dict[str, tuple[int, int]] = {
    "Asian":  (0, 8),
    "London": (8, 13),
    "NY":     (13, 21),
}

SWEEP_CHAIN: list[tuple[str, str]] = [
    ("London", "Asian"),
    ("NY", "London"),
]

# Per-TF liquidity scope. The methodology (ICT / Liquidity Conceptives)
# pairs each trade timeframe with a specific liquidity tier — sweeping
# a daily level (PDH/PDL) on a 5m chart is a daily-scale setup that
# happens to be visible on 5m, NOT a 5m setup. The entry/SL math at
# 5m granularity is mechanically too tight to survive the daily
# resolution that follows the sweep.
#
# Each TF only scans the level tiers appropriate to its scale:
#   - sessions (Asian/London/NY): every TF (already gated by the
#     in-session timing window; appropriate as scalp liquidity)
#   - prev_4h:  30m and above (4H levels are intraday-swing scale)
#   - daily (PDH/PDL): 1h and above (daily levels are swing scale)
#
# Below the threshold, that level tier is silently skipped. This is
# the fix for the 2026-06 LONG-bias bleed where 17 of 23 LONG alerts
# in 48h all swept PDL on intraday TFs and got continuation-stopped.
LEVEL_TF_GATE: dict[str, set[str]] = {
    "session": {"1m", "5m", "15m", "30m", "1h", "4h", "1d"},
    "prev_4h": {"30m", "1h", "4h", "1d"},
    "daily":   {"1h", "4h", "1d"},
}


def _level_allowed_for_tf(category: str, tf: str) -> bool:
    """True if `category` ('session'|'prev_4h'|'daily') should fire on `tf`.
    Unknown categories pass through (forward-compat for new level types)."""
    tfs = LEVEL_TF_GATE.get(category)
    return True if tfs is None else tf in tfs


# Traded universe. Overridable without a code change via TRADED_COINS
# (comma-separated HL coin names, e.g. "BTC,ETH,SOL"). Each coin maps to
# its detector symbol "<COIN>USDT" — dedup keys, journal rows, charts,
# and the engine's _coin_from_symbol all round-trip through that suffix.
#
# Default = the perennial high-volume HL majors. Check the live ranking
# with 📊 Top Volume Coins (/admin/top_volume_coins) and adjust the env
# var to match — HL volume leadership rotates, especially outside the
# top ~6. Deliberately excludes k-prefixed assets (kPEPE, kBONK …):
# several pipeline paths compare symbols case-insensitively and the
# lowercase 'k' would silently mismatch.
_DEFAULT_TRADED_COINS = "BTC,ETH,SOL,HYPE,XRP,DOGE,SUI,AVAX,LINK,AAVE"
COINS: dict[str, str] = {
    c.strip().upper(): f"{c.strip().upper()}USDT"
    for c in os.environ.get("TRADED_COINS", _DEFAULT_TRADED_COINS).split(",")
    if c.strip()
}


# ---------------------------------------------------------------------------
# Event type
# ---------------------------------------------------------------------------
@dataclass
class FullSetup:
    symbol: str
    side: str             # "LONG" or "SHORT"
    level_name: str
    level: float
    deviation_pct: float
    sweep_extreme: float
    fvg_top: float
    fvg_bot: float
    entry: float
    sl: float
    tp1: float
    tp2: float
    tp3: float
    rr: float
    time: str                  # FVG-fire timestamp, "YYYY-MM-DD HH:MM:SS" UTC
    timeframe: str             # "1m", "15m", etc.
    sweep_ts: str = ""         # original sweep bar timestamp, UTC
    tp_partial: float = 0.0    # 1R partial-profit target (move SL→BE on fill)
    risk_pts: float = 0.0      # abs(entry - sl), informational
    dedup_key: str = ""

    def as_alert_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d.pop("dedup_key", None)
        d.pop("timeframe", None)  # not part of TVAlert schema
        d["type"] = "FULL_SETUP"
        return d


# ---------------------------------------------------------------------------
# Hyperliquid client
# ---------------------------------------------------------------------------
# Approximate minutes per bar for each Hyperliquid interval. Used to size the
# fetch window correctly when caller specifies bar count.
INTERVAL_MINUTES: dict[str, int] = {
    "1m": 1, "5m": 5, "15m": 15, "30m": 30,
    "1h": 60, "2h": 120, "4h": 240, "8h": 480, "12h": 720,
    "1d": 1440, "3d": 4320, "1w": 10080,
}


async def fetch_candles(coin: str, interval: str = "1m", bars: int = 720) -> pd.DataFrame | None:
    """Fetch the last `bars` candles at `interval` for `coin` from Hyperliquid.

    Returns a DataFrame with a UTC DatetimeIndex and columns
    open/high/low/close/volume (float). Returns None on any failure.
    """
    mins_per_bar = INTERVAL_MINUTES.get(interval)
    if mins_per_bar is None:
        log.warning("Unknown interval %s", interval)
        return None

    end_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    start_ms = end_ms - bars * mins_per_bar * 60 * 1000
    payload = {
        "type": "candleSnapshot",
        "req": {"coin": coin, "interval": interval, "startTime": start_ms, "endTime": end_ms},
    }
    try:
        async with httpx.AsyncClient(timeout=15) as c:
            r = await c.post("https://api.hyperliquid.xyz/info", json=payload)
            if r.status_code != 200:
                log.warning("Hyperliquid non-200 for %s/%s: %s %s", coin, interval, r.status_code, r.text[:200])
                return None
            rows = r.json()
            if not rows:
                return None
            df = pd.DataFrame(rows)
            df["time"] = pd.to_datetime(df["t"].astype("int64"), unit="ms", utc=True)
            df = df.rename(columns={"o": "open", "h": "high", "l": "low", "c": "close", "v": "volume"})
            df = df[["time", "open", "high", "low", "close", "volume"]].astype(
                {"open": float, "high": float, "low": float, "close": float, "volume": float}
            )
            df.set_index("time", inplace=True)
            df.sort_index(inplace=True)
            # Drop the most recent bar — it may still be in progress.
            if len(df) > 1:
                df = df.iloc[:-1]
            return df
    except Exception as e:
        log.warning("Hyperliquid fetch failed for %s/%s: %s", coin, interval, e)
        return None


# ---------------------------------------------------------------------------
# Detector core
# ---------------------------------------------------------------------------
def _symbol_short(symbol: str) -> str:
    """Map 'BTCUSDT' / 'ETHUSDT' / 'BTCUSDT.P' / 'BTCUSD' to short code."""
    s = symbol.replace(".P", "").replace("PERP", "")
    if s.endswith("USDT"):
        s = s[:-4]
    elif s.endswith("USD"):
        s = s[:-3]
    return s


@dataclass
class RejectedSetup:
    """Logged when a candidate setup fails validation. Caller decides where to
    persist these (typically rejected_alerts table)."""
    symbol: str
    timeframe: str
    channel: str
    side: str
    sweep_name: str
    sweep_level: float
    entry: float
    sl: float
    tp1: float
    reason: str
    time: str


def _build_setup(
    symbol: str, sweep_is_high: bool, sweep_level: float, sweep_name: str,
    sweep_dev_pct: float, sweep_extreme: float, fvg_top: float, fvg_bot: float,
    cfg: ChannelConfig, ts: pd.Timestamp, sweep_ts: pd.Timestamp,
    rejections: list[RejectedSetup] | None = None,
) -> FullSetup | None:
    """Build a FullSetup from sweep + FVG inputs, applying all validation gates.

    Returns None and (optionally) appends to `rejections` when the candidate
    fails any of:
      - inverted SL/TP geometry (LONG with SL>=entry, SHORT with SL<=entry)
      - non-monotonic TP ladder
      - risk distance below symbol/TF floor (§5.7)
      - R:R below MIN_RR_FLOOR (§5.4 — TP1 too tight after SL widening)
    """
    side = "SHORT" if sweep_is_high else "LONG"
    entry = (fvg_top + fvg_bot) / 2
    time_str = ts.strftime("%Y-%m-%d %H:%M:%S")
    sweep_ts_str = sweep_ts.strftime("%Y-%m-%d %H:%M:%S")

    def _reject(reason: str) -> None:
        if rejections is not None:
            rejections.append(RejectedSetup(
                symbol=symbol, timeframe=cfg.timeframe, channel=cfg.name, side=side,
                sweep_name=sweep_name, sweep_level=round(sweep_level, 4),
                entry=round(entry, 4), sl=0.0, tp1=0.0, reason=reason, time=time_str,
            ))

    # Initial SL from sweep_extreme + structural buffer (configurable
    # via SL_BUFFER_PCT_BEYOND_SWEEP). Widening this is the right lever
    # in tight-range regimes — pushes the natural SL distance past the
    # MIN_RISK_PCT_OF_ENTRY fee floor without weakening that filter.
    if sweep_is_high:
        sl = sweep_extreme + sweep_extreme * SL_BUFFER_PCT_BEYOND_SWEEP
    else:
        sl = sweep_extreme - sweep_extreme * SL_BUFFER_PCT_BEYOND_SWEEP

    # §5.8 Floor SL distance at MIN_SL_PCT_OF_ENTRY of entry. Widening here
    # makes the SL more conservative, not less.
    min_sl_dist = entry * MIN_SL_PCT_OF_ENTRY
    if sweep_is_high:
        sl = max(sl, entry + min_sl_dist)
    else:
        sl = min(sl, entry - min_sl_dist)

    # §5.1 Geometry validity check — defensive, in case the FVG reference
    # candle (h0 / l0) ended up on the wrong side of the sweep extreme.
    if sweep_is_high and sl <= entry:
        _reject(f"inverted_geometry SHORT: sl={sl:.4f} <= entry={entry:.4f}")
        return None
    if (not sweep_is_high) and sl >= entry:
        _reject(f"inverted_geometry LONG: sl={sl:.4f} >= entry={entry:.4f}")
        return None

    sl_dist = abs(entry - sl)

    # §5.7 Minimum risk as fraction of entry price. Floor auto-scales with price
    # so BTC moving from $95k → $78k doesn't silently invalidate the threshold.
    #
    # Precision-safe comparison: when min_sl_pct == min_risk_pct, the widening
    # step pushes sl_dist to exactly `entry * min_pct`. Float math then makes
    # the round-trip (entry + delta - entry) lose precision by ~1e-9 relative,
    # which spuriously triggers a 'risk_too_tight' rejection for the exact
    # boundary case. math.isclose absorbs that noise — only reject when the
    # value is meaningfully below floor.
    floor = entry * MIN_RISK_PCT_OF_ENTRY
    if sl_dist < floor and not math.isclose(sl_dist, floor, rel_tol=1e-9):
        sl_pct = sl_dist / entry * 100
        floor_pct = MIN_RISK_PCT_OF_ENTRY * 100
        _reject(f"risk_too_tight: sl_dist={sl_dist:.2f}pt ({sl_pct:.3f}%) < min {floor:.2f}pt ({floor_pct:.2f}%) for {_symbol_short(symbol)}/{cfg.timeframe}")
        return None

    # Compute the TP ladder — partial @ 1R, then 2R/3R/4R per ICT methodology.
    if sweep_is_high:
        tp_partial = entry - sl_dist * 1.0
        tp1 = entry - sl_dist * cfg.min_rr
        tp2 = entry - sl_dist * (cfg.min_rr + 1)
        tp3 = entry - sl_dist * (cfg.min_rr + 2)
    else:
        tp_partial = entry + sl_dist * 1.0
        tp1 = entry + sl_dist * cfg.min_rr
        tp2 = entry + sl_dist * (cfg.min_rr + 1)
        tp3 = entry + sl_dist * (cfg.min_rr + 2)

    # §5.4 / §5.1 Monotonic TP ladder + R:R floor
    if sweep_is_high:
        if not (entry > tp1 > tp2 > tp3):
            _reject(f"SHORT TP ladder not strictly decreasing: entry={entry}, tp1={tp1}, tp2={tp2}, tp3={tp3}")
            return None
    else:
        if not (entry < tp1 < tp2 < tp3):
            _reject(f"LONG TP ladder not strictly increasing: entry={entry}, tp1={tp1}, tp2={tp2}, tp3={tp3}")
            return None
    # Precision-safe (see risk_too_tight check above). The R:R is computed
    # as a division which compounds the same float-precision noise — when
    # cfg.min_rr equals MIN_RR_FLOOR, the boundary case can spuriously
    # reject. math.isclose absorbs it.
    tp1_rr = abs(tp1 - entry) / sl_dist
    if tp1_rr < MIN_RR_FLOOR and not math.isclose(tp1_rr, MIN_RR_FLOOR, rel_tol=1e-9):
        _reject(f"rr_too_low: tp1_rr={tp1_rr:.2f} < {MIN_RR_FLOOR}")
        return None

    dedup_key = f"{symbol}:{cfg.timeframe}:{cfg.name}:{sweep_name}:{sweep_level:.4f}:{time_str}"
    return FullSetup(
        symbol=symbol, side=side, level_name=sweep_name,
        level=round(sweep_level, 4),
        deviation_pct=round(sweep_dev_pct, 4),
        sweep_extreme=round(sweep_extreme, 4),
        fvg_top=round(fvg_top, 4), fvg_bot=round(fvg_bot, 4),
        entry=round(entry, 4), sl=round(sl, 4),
        tp1=round(tp1, 4), tp2=round(tp2, 4), tp3=round(tp3, 4),
        rr=cfg.min_rr, time=time_str, timeframe=cfg.timeframe,
        sweep_ts=sweep_ts_str, tp_partial=round(tp_partial, 4),
        risk_pts=round(sl_dist, 4), dedup_key=dedup_key,
    )


def detect_setups(
    df: pd.DataFrame, cfg: ChannelConfig, symbol_out: str,
    rejections: list[RejectedSetup] | None = None,
    stage_stats: dict[str, int] | None = None,
    htf_regime: str | None = None,
) -> list[FullSetup]:
    """Run the bar-by-bar detector. Works on any timeframe (1m through 1d).

    Session-related timing constraints use real timestamps (not bar counts) so
    they degrade gracefully at HTF instead of misfiring.

    If `rejections` is provided, _build_setup will append RejectedSetup records
    for late-stage gate failures.

    If `stage_stats` is provided, it will be populated with per-stage counts
    (sweeps_detected, reclaims_after_sweep, fvgs_found, candidates_built).
    Pass an empty dict; the function mutates it in place. Used by the
    detector verbose mode / replay endpoint to surface 'did the detector
    SEE this stage even if no candidate was built?'
    """
    def _bump(key: str) -> None:
        if stage_stats is not None:
            stage_stats[key] = stage_stats.get(key, 0) + 1
    if df.empty or len(df) < 5:
        return []

    if df.index.tz is None:
        df = df.copy()
        df.index = df.index.tz_localize("UTC")

    bars: list[tuple[pd.Timestamp, float, float, float, float]] = list(
        zip(df.index, df["open"].astype(float), df["high"].astype(float),
            df["low"].astype(float), df["close"].astype(float))
    )
    n = len(bars)

    # Session state
    sess_frozen: dict[str, tuple[float, float]] = {}
    sess_cur_name: str | None = None
    sess_cur_high = float("-inf")
    sess_cur_low = float("inf")
    sess_open_ts: pd.Timestamp | None = None

    # PDH/PDL state
    pdh: float | None = None
    pdl: float | None = None
    cur_day: date | None = None
    cur_day_high = float("-inf")
    cur_day_low = float("inf")

    # Prev 4H state
    p4h_high: float | None = None
    p4h_low: float | None = None
    cur_4h_start: pd.Timestamp | None = None
    cur_4h_high = float("-inf")
    cur_4h_low = float("inf")

    # Active sweep/reclaim/FVG state
    sweep_active = False
    sweep_level = 0.0
    sweep_name = ""
    sweep_is_high = False
    sweep_bar = 0
    sweep_extreme = 0.0
    sweep_dev_pct = 0.0
    reclaim_bar: int | None = None

    events: list[FullSetup] = []

    for i in range(n):
        ts, _, h, l, c = bars[i]

        # ---- day roll ----
        d = ts.date()
        if cur_day is None:
            cur_day = d
        elif d != cur_day:
            pdh, pdl = cur_day_high, cur_day_low
            cur_day = d
            cur_day_high = float("-inf")
            cur_day_low = float("inf")
        cur_day_high = max(cur_day_high, h)
        cur_day_low = min(cur_day_low, l)

        # ---- 4H roll ----
        h4 = (ts.hour // 4) * 4
        h4_start = ts.replace(hour=h4, minute=0, second=0, microsecond=0)
        if cur_4h_start is None:
            cur_4h_start = h4_start
        elif h4_start != cur_4h_start:
            p4h_high, p4h_low = cur_4h_high, cur_4h_low
            cur_4h_start = h4_start
            cur_4h_high = float("-inf")
            cur_4h_low = float("inf")
        cur_4h_high = max(cur_4h_high, h)
        cur_4h_low = min(cur_4h_low, l)

        # ---- session transition ----
        hour = ts.hour
        new_sess_name: str | None = None
        for sname, (s_start, s_end) in SESSIONS.items():
            if s_start <= hour < s_end:
                new_sess_name = sname
                break
        if new_sess_name != sess_cur_name:
            if sess_cur_name is not None and sess_cur_high > float("-inf"):
                sess_frozen[sess_cur_name] = (sess_cur_high, sess_cur_low)
            sess_cur_name = new_sess_name
            sess_cur_high = float("-inf")
            sess_cur_low = float("inf")
            sess_open_ts = ts if new_sess_name else None
        if new_sess_name:
            sess_cur_high = max(sess_cur_high, h)
            sess_cur_low = min(sess_cur_low, l)

        # ---- sweep detection ----
        new_sweep: tuple[str, float, bool, float] | None = None

        def _high_sweep(level: float, range_pct: float) -> float | None:
            if level <= 0 or range_pct <= 0:
                return None
            if h <= level or c >= level:
                return None
            dev = (h - level) / level * 100.0
            return dev if dev <= cfg.dev_pct * range_pct else None

        def _low_sweep(level: float, range_pct: float) -> float | None:
            if level <= 0 or range_pct <= 0:
                return None
            if l >= level or c <= level:
                return None
            dev = (level - l) / level * 100.0
            return dev if dev <= cfg.dev_pct * range_pct else None

        # Session sweeps — only within timing window after session open.
        # Uses real timestamps so it works at any timeframe.
        if (sess_cur_name and sess_open_ts is not None
                and _level_allowed_for_tf("session", cfg.timeframe)):
            mins_into_sess = (ts - sess_open_ts).total_seconds() / 60.0
            if mins_into_sess <= cfg.timing_min:
                for next_sess, prior_sess in SWEEP_CHAIN:
                    if sess_cur_name != next_sess or prior_sess not in sess_frozen:
                        continue
                    ph, pl = sess_frozen[prior_sess]
                    if pl <= 0:
                        continue
                    rng_pct = (ph - pl) / pl * 100.0
                    dev = _high_sweep(ph, rng_pct)
                    if dev is not None:
                        new_sweep = (f"{prior_sess} High ({next_sess} sweep)", ph, True, dev)
                        break
                    dev = _low_sweep(pl, rng_pct)
                    if dev is not None:
                        new_sweep = (f"{prior_sess} Low ({next_sess} sweep)", pl, False, dev)
                        break

        # PDH/PDL sweeps — daily-scale liquidity, only fires on 1h+ TFs.
        # On lower TFs the resulting SL is mechanically too tight to
        # survive the daily resolution that follows the sweep. Also
        # gated to the first PDH_PDL_WINDOW_HOURS of the new day —
        # late-day sweeps of yesterday's H/L are chop, not the
        # liquidity grab the methodology targets.
        if (new_sweep is None and pdh is not None and pdl is not None and pdl > 0
                and _level_allowed_for_tf("daily", cfg.timeframe)):
            day_start = ts.replace(hour=0, minute=0, second=0, microsecond=0)
            hours_into_day = (ts - day_start).total_seconds() / 3600.0
            if hours_into_day <= _pdh_pdl_window_hours_for_tf(cfg.timeframe):
                rng = (pdh - pdl) / pdl * 100.0
                dev = _high_sweep(pdh, rng)
                if dev is not None:
                    new_sweep = ("PDH", pdh, True, dev)
                else:
                    dev = _low_sweep(pdl, rng)
                    if dev is not None:
                        new_sweep = ("PDL", pdl, False, dev)

        # Prev 4H sweeps — within (timingMin/8) minutes of the 4H bar open.
        # Intraday-swing liquidity, only fires on 30m+ TFs.
        if (new_sweep is None and p4h_high is not None and p4h_low is not None
                and p4h_low > 0 and cur_4h_start is not None
                and _level_allowed_for_tf("prev_4h", cfg.timeframe)):
            mins_into = (ts - cur_4h_start).total_seconds() / 60.0
            if mins_into <= cfg.timing_min / 8:
                rng = (p4h_high - p4h_low) / p4h_low * 100.0
                dev = _high_sweep(p4h_high, rng)
                if dev is not None:
                    new_sweep = ("Prev 4H High", p4h_high, True, dev)
                else:
                    dev = _low_sweep(p4h_low, rng)
                    if dev is not None:
                        new_sweep = ("Prev 4H Low", p4h_low, False, dev)

        # HTF regime gate. is_high (sweep above level) ⇒ SHORT candidate;
        # !is_high (sweep below) ⇒ LONG candidate. Reject the sweep
        # outright when the daily trend is against the candidate's side.
        # Skipped silently when regime is None / 'neutral' — fail-open.
        if new_sweep is not None and HTF_REGIME_FILTER_ENABLED and htf_regime in ("up", "down"):
            is_high_check = new_sweep[2]
            cand_side = "SHORT" if is_high_check else "LONG"
            if (cand_side == "LONG" and htf_regime == "down") or \
               (cand_side == "SHORT" and htf_regime == "up"):
                if rejections is not None:
                    rejections.append(RejectedSetup(
                        symbol=symbol_out, timeframe=cfg.timeframe,
                        channel=cfg.name, side=cand_side,
                        sweep_name=new_sweep[0], sweep_level=new_sweep[1],
                        entry=None, sl=None, tp1=None,
                        reason=f"htf_regime_block: {cand_side} blocked by "
                                f"daily {htf_regime}trend",
                        time=ts.strftime("%Y-%m-%d %H:%M:%S"),
                    ))
                new_sweep = None

        if new_sweep is not None:
            # Post-reclaim setups are protected from interruption — see comment
            # in single-TF version. Wider configs would otherwise paradoxically
            # find FEWER setups than tighter ones.
            if not sweep_active or reclaim_bar is None:
                name, lvl, is_high, dev = new_sweep
                sweep_active = True
                sweep_level = lvl
                sweep_name = name
                sweep_is_high = is_high
                sweep_bar = i
                sweep_extreme = h if is_high else l
                sweep_dev_pct = dev
                reclaim_bar = None
                _bump("sweeps_detected")
                _bump("high_sweeps_detected" if is_high else "low_sweeps_detected")

        # ---- reclaim ----
        if sweep_active and reclaim_bar is None and i > sweep_bar:
            if i - sweep_bar > cfg.reclaim_within:
                sweep_active = False
            elif sweep_is_high and c < sweep_level:
                reclaim_bar = i
                _bump("reclaims_after_sweep")
                _bump("high_reclaims")
            elif (not sweep_is_high) and c > sweep_level:
                reclaim_bar = i
                _bump("reclaims_after_sweep")
                _bump("low_reclaims")

        # Discount/Premium zone helper — built fresh on each FVG hit using
        # the dealing range as of THIS bar. Range adapts during the day:
        # at session start it's mostly the prior day's PDH/PDL; later
        # today's printed high/low expands it. Returns True when the
        # entry passes the zone filter (or the filter is disabled /
        # range is too tight to be meaningful).
        def _dp_zone_allows(entry: float, is_short: bool) -> bool:
            if not DISCOUNT_PREMIUM_FILTER_ENABLED:
                return True
            highs = [cur_day_high]
            lows = [cur_day_low]
            # 'expanded' anchors the range to the 2-day extreme (PDH/PDL
            # included); 'today_only' tracks the current day's dealing
            # range so the midpoint follows price on trending days.
            if DP_ZONE_RANGE_SOURCE != "today_only":
                if pdh is not None:
                    highs.append(pdh)
                if pdl is not None:
                    lows.append(pdl)
            range_high = max(highs)
            range_low = min(lows)
            # Reject pathological / too-tight ranges (< 0.3% of entry).
            # With such a tight range, "discount" and "premium" are within
            # spread distance and the filter would be arbitrary noise.
            if entry <= 0 or range_high <= range_low:
                return True
            range_pct = (range_high - range_low) / entry
            if range_pct < 0.003:
                return True
            midpoint = (range_high + range_low) / 2.0
            # LONG entry needs discount (below midpoint); SHORT needs
            # premium (above midpoint). Equal-to is treated as allowed.
            return entry <= midpoint if not is_short else entry >= midpoint

        # ---- FVG ----
        if sweep_active and reclaim_bar is not None and i >= 2:
            bars_since_reclaim = i - reclaim_bar
            if bars_since_reclaim > cfg.fvg_within:
                sweep_active = False
                reclaim_bar = None
            else:
                _, _, h0, l0, _ = bars[i - 2]
                sweep_ts = bars[sweep_bar][0]
                if sweep_is_high:
                    if h < l0:
                        _bump("fvgs_found")
                        _bump("high_fvgs")
                        _bump("candidates_built")
                        _bump("short_candidates_built")
                        # SHORT: entry is l0 (top of bearish FVG)
                        if _dp_zone_allows(l0, is_short=True):
                            ev = _build_setup(symbol_out, True, sweep_level, sweep_name,
                                              sweep_dev_pct, sweep_extreme, l0, h,
                                              cfg, ts, sweep_ts, rejections=rejections)
                            if ev is not None:
                                events.append(ev)
                        elif rejections is not None:
                            rejections.append(RejectedSetup(
                                symbol=symbol_out, timeframe=cfg.timeframe,
                                channel=cfg.name, side="SHORT",
                                sweep_name=sweep_name, sweep_level=sweep_level,
                                entry=l0, sl=None, tp1=None,
                                reason=("dp_zone_block: SHORT entry not in "
                                        f"premium [{DP_ZONE_RANGE_SOURCE}]"),
                                time=ts.strftime("%Y-%m-%d %H:%M:%S"),
                            ))
                        sweep_active = False
                        reclaim_bar = None
                else:
                    if l > h0:
                        _bump("fvgs_found")
                        _bump("low_fvgs")
                        _bump("candidates_built")
                        _bump("long_candidates_built")
                        # LONG: entry is h0 (bottom of bullish FVG)
                        if _dp_zone_allows(h0, is_short=False):
                            ev = _build_setup(symbol_out, False, sweep_level, sweep_name,
                                              sweep_dev_pct, sweep_extreme, l, h0,
                                              cfg, ts, sweep_ts, rejections=rejections)
                            if ev is not None:
                                events.append(ev)
                        elif rejections is not None:
                            rejections.append(RejectedSetup(
                                symbol=symbol_out, timeframe=cfg.timeframe,
                                channel=cfg.name, side="LONG",
                                sweep_name=sweep_name, sweep_level=sweep_level,
                                entry=h0, sl=None, tp1=None,
                                reason=("dp_zone_block: LONG entry not in "
                                        f"discount [{DP_ZONE_RANGE_SOURCE}]"),
                                time=ts.strftime("%Y-%m-%d %H:%M:%S"),
                            ))
                        sweep_active = False
                        reclaim_bar = None

    return events


# ---------------------------------------------------------------------------
# Per-level cooldown — see journal §5.2
# ---------------------------------------------------------------------------
class LevelCooldown:
    """Suppress repeat alerts on the same level within a cooldown window.

    Keyed by (symbol, level_name_canonical, level_rounded, side, timeframe,
    channel). The cooldown duration is per-TF and lives in TF_DEFAULTS. State
    persists to disk so restarts don't open the floodgates.

    Note: level_name is canonicalized to its base (e.g. "Asian High (London
    sweep)" → "Asian High") so that the same swept level doesn't dodge the
    cooldown by appearing under a different session-context label.
    """

    def __init__(self, path: Path) -> None:
        self.path = path
        self.last_fire: dict[str, str] = self._load()  # key → ISO timestamp

    @staticmethod
    def _canonical_level(level_name: str) -> str:
        return level_name.split("(", 1)[0].strip() if level_name else level_name

    @staticmethod
    def _round_level(symbol: str, level: float) -> float:
        # Price-adaptive: ~5 significant figures so cooldown/dedup level
        # matching stays meaningful across price scales. BTC (~60000) →
        # whole points, ETH (~2000) → 0.1, SOL (~150) → 0.01, DOGE
        # (~0.12) → 5dp. The old BTC/ETH-specific rule collapsed every
        # sub-dollar alt level to one decimal — all DOGE session levels
        # would have deduped into each other.
        if not level or level <= 0:
            return level
        dp = max(0, 4 - int(math.floor(math.log10(abs(level)))))
        return round(level, dp)

    def _key(self, symbol: str, level_name: str, level: float, side: str,
             timeframe: str, channel: str) -> str:
        # channel is part of the key so strict and loose cooldowns are
        # independent — otherwise whichever channel processes a level first
        # claims it and suppresses the other (strict starves loose).
        return "|".join([
            symbol, self._canonical_level(level_name),
            f"{self._round_level(symbol, level):.2f}", side, timeframe, channel,
        ])

    def is_suppressed(self, symbol: str, level_name: str, level: float, side: str,
                      timeframe: str, channel: str, now: datetime) -> tuple[bool, str | None]:
        cooldown_min = TF_DEFAULTS[timeframe].cooldown_minutes
        key = self._key(symbol, level_name, level, side, timeframe, channel)
        last_iso = self.last_fire.get(key)
        if not last_iso:
            return False, None
        try:
            last = datetime.fromisoformat(last_iso)
        except ValueError:
            return False, None
        delta = now - last
        if delta < timedelta(minutes=cooldown_min):
            return True, f"cooldown {delta.total_seconds()/60:.0f}min < {cooldown_min}min"
        return False, None

    def record_fire(self, symbol: str, level_name: str, level: float, side: str,
                    timeframe: str, channel: str, now: datetime) -> None:
        key = self._key(symbol, level_name, level, side, timeframe, channel)
        self.last_fire[key] = now.isoformat()
        self._save()

    def _load(self) -> dict[str, str]:
        if self.path.exists():
            try:
                return json.loads(self.path.read_text())
            except Exception:
                return {}
        return {}

    def _save(self) -> None:
        # Trim to the most-recent 4000 entries to bound the file size.
        if len(self.last_fire) > 4000:
            sorted_items = sorted(self.last_fire.items(), key=lambda kv: kv[1], reverse=True)
            self.last_fire = dict(sorted_items[:4000])
        try:
            self.path.write_text(json.dumps(self.last_fire))
        except Exception as e:
            log.warning("LevelCooldown could not persist state: %s", e)


# ---------------------------------------------------------------------------
# Per-timeframe runner (one per TF, handles strict + loose for that TF)
# ---------------------------------------------------------------------------
class TimeframeRunner:
    """Polls one timeframe across all symbols and runs strict+loose configs."""

    def __init__(
        self,
        timeframe: str,
        on_setup: Callable[[FullSetup, Channel], Awaitable[None]],
        state_dir: Path,
        symbols: dict[str, str] | None = None,
        recent_window_minutes: int | None = None,
        on_rejection: Callable[[RejectedSetup], Awaitable[None]] | None = None,
        candle_cache: Any = None,
    ) -> None:
        self.timeframe = timeframe
        self.on_setup = on_setup
        self.on_rejection = on_rejection
        self.state_dir = state_dir
        self.state_dir.mkdir(exist_ok=True)
        self.fired_path = state_dir / f"fired_setups_{timeframe}.json"
        self.fired: set[str] = self._load_fired()
        self.cooldown = LevelCooldown(state_dir / f"cooldown_{timeframe}.json")
        self.symbols = symbols or COINS
        self.configs = make_configs(timeframe)
        self.tf_defaults = TF_DEFAULTS[timeframe]
        self.candle_cache = candle_cache
        # Recent window: 4x the bar period by default, so a freshly-deployed
        # service still picks up the most recent legitimate setups but doesn't
        # flood Discord with multi-day-old ones.
        bar_minutes = INTERVAL_MINUTES[self.tf_defaults.interval]
        self.recent_window = timedelta(minutes=recent_window_minutes or max(10, bar_minutes * 4))
        self.last_poll: str | None = None
        self.poll_count = 0
        self.last_error: str | None = None
        self.suppressed_count = 0
        self.rejected_count = 0
        # Dedup-by-fired-set: a candidate's dedup_key already in
        # self.fired. Was silently `continue` with no counter — made
        # "37 candidates built, 0 fires, 0 cooldown-suppressed" look
        # like the pipeline was broken when really every candidate
        # was just a re-detection of an already-fired setup.
        self.deduped_count = 0
        # Stale-window skip: candidate's bar timestamp older than the
        # recent_window cutoff. Also was silent. Distinguishes "no
        # fresh setups" from "dedup eating everything."
        self.skipped_recent_window_count = 0
        # Dispatched to on_setup: incremented BEFORE the success-path
        # callback fires. Compared against the DB alerts count to
        # detect silent failures inside process_alert (entry_unreachable
        # writing elsewhere, AI grader timeout, etc.). dispatched > DB
        # alerts is the smoking gun for "candidate passed every gate
        # but never made it to the alerts table."
        self.dispatched_count = 0
        self.stale_count = 0
        self._first_run = True
        # Rejection persistence dedup. detect_setups re-scans the FULL
        # candle history on every poll, so the same historical near-miss
        # is re-emitted every poll — and re-flooded on every redeploy's
        # backfill (~720 bars/TF). Without a gate, rejected_alerts fills
        # with replayed duplicates that poison every rejection analytic
        # (DP audit, side-bias, bottleneck roll-up). Keyed by rejection
        # identity → bar timestamp; pruned to the recent_window each poll
        # so it stays bounded. See the persistence loop below.
        self._recent_reject_keys: dict[str, datetime] = {}
        self.backfill_rejections_skipped_count = 0
        # Per-stage detection counters (cumulative across polls within this
        # process lifetime). Lets the operator see 'detector saw N sweeps,
        # M reclaims, K FVGs' even when zero alerts pass all gates.
        self.stage_stats: dict[str, int] = {
            "sweeps_detected": 0,
            "reclaims_after_sweep": 0,
            "fvgs_found": 0,
            "candidates_built": 0,
            # Per-side counters — so the operator can verify the
            # detector is treating both directions symmetrically. If
            # high_sweeps_detected and low_sweeps_detected diverge
            # without the price action explaining it, that's a real
            # code bias. If they diverge AND price action shows the
            # market making more lows than highs (or vice versa),
            # the asymmetry is market regime, not bug.
            "high_sweeps_detected": 0,
            "low_sweeps_detected": 0,
            "high_reclaims": 0,
            "low_reclaims": 0,
            "high_fvgs": 0,
            "low_fvgs": 0,
            "short_candidates_built": 0,
            "long_candidates_built": 0,
        }

    def _load_fired(self) -> set[str]:
        if self.fired_path.exists():
            try:
                return set(json.loads(self.fired_path.read_text()))
            except Exception:
                return set()
        return set()

    def _save_fired(self) -> None:
        keep = list(self.fired)[-2000:]
        try:
            self.fired_path.write_text(json.dumps(keep))
        except Exception as e:
            log.warning("[%s] Could not persist fired set: %s", self.timeframe, e)

    async def poll_once(self) -> None:
        """Poll all symbols at this TF — fallback REST path (no WS cache).

        When candle_cache is provided, this is still called periodically as a
        safety-net (every ~5 min) to catch anything the WS may have missed.
        The cache.get_candles() path is preferred when available; REST is the
        backup.
        """
        self.poll_count += 1
        now = datetime.now(timezone.utc)
        for coin, symbol_out in self.symbols.items():
            df = None
            if self.candle_cache is not None:
                df = self.candle_cache.get_candles(coin, self.tf_defaults.interval)
            if df is None or df.empty:
                df = await fetch_candles(coin, interval=self.tf_defaults.interval,
                                         bars=self.tf_defaults.fetch_bars)
            if df is None or df.empty:
                continue
            await self._process_symbol_df(coin, symbol_out, df, now)
        self._save_fired()
        self._first_run = False

    async def _on_ws_close(self, coin: str, interval: str, df: pd.DataFrame) -> None:
        """Listener invoked by WSCandleCache when a fresh bar closes for our TF.

        Hyperliquid fires this within ~1s of the actual bar close, so this is
        the low-latency path. We re-resolve symbol_out (the exchange-format
        symbol) from the COINS mapping.
        """
        symbol_out = self.symbols.get(coin)
        if not symbol_out:
            return  # not a symbol we're tracking
        if df is None or df.empty:
            return
        self.poll_count += 1
        now = datetime.now(timezone.utc)
        try:
            await self._process_symbol_df(coin, symbol_out, df, now)
            self.last_error = None
        except Exception as e:
            self.last_error = f"{type(e).__name__}: {e}"
            log.exception("[%s] WS close handler failed for %s: %s",
                          self.timeframe, coin, e)
        else:
            # Persist fired set incrementally — only on the WS path; the REST
            # path saves at the end of poll_once.
            self._save_fired()
            self._first_run = False

    async def _process_symbol_df(self, coin: str, symbol_out: str,
                                  df: pd.DataFrame, now: datetime) -> None:
        """Per-symbol detection + dispatch — shared between REST poll and WS event."""
        cutoff = now - self.recent_window
        self.last_poll = now.isoformat()
        # The 1d runner is the authoritative source for HTF context.
        # It publishes the daily-close series so each non-1d runner
        # can derive its OWN TF-scoped regime (5m → 1-day lookback,
        # 4h → 5-day lookback, etc.).
        if self.timeframe == "1d":
            try:
                update_htf_closes_for_coin(coin, df)
            except Exception:
                log.exception("[%s] HTF close publish failed for %s",
                              self.timeframe, coin)
        # Each runner reads the regime SCOPED FOR ITS OWN TF — different
        # lookback per TF means a 5m runner sees today-vs-yesterday
        # while the 4h runner sees the 5-day macro slope. Same daily
        # data, TF-appropriate interpretation.
        regime_for_call = get_htf_regime_for_coin_at_tf(coin, self.timeframe)
        for cfg in self.configs:
            rejections: list[RejectedSetup] = []
            try:
                # Accumulate per-stage counts so the operator can verify the
                # detector is seeing sweeps/reclaims/FVGs even if zero
                # candidates pass all gates.
                events = detect_setups(df, cfg, symbol_out,
                                       rejections=rejections,
                                       stage_stats=self.stage_stats,
                                       htf_regime=regime_for_call)
            except Exception as e:
                log.exception("[%s] detect_setups failed for %s %s: %s",
                              self.timeframe, coin, cfg.name, e)
                continue

            # Persist rejections (geometry/risk/RR/zone violations) for
            # analytics — but only LIVE near-misses, not backfill replays.
            #
            # detect_setups re-scans the full candle window every poll, so
            # the same historical rejection is re-found on every poll and
            # re-flooded on every redeploy's backfill. Two guards mirror the
            # accepted-events path: (1) recent_window cutoff — skip rejections
            # whose bar is older than `cutoff`; (2) identity dedup — log each
            # unique rejection once while its bar stays fresh. Prune the
            # dedup map to the window first so it stays bounded.
            self._recent_reject_keys = {
                k: v for k, v in self._recent_reject_keys.items() if v >= cutoff
            }
            for rj in rejections:
                rej_ts: datetime | None = None
                if rj.time:
                    try:
                        rej_ts = datetime.strptime(
                            rj.time, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
                    except ValueError:
                        rej_ts = None
                # Stale (backfill replay) — bar older than the fresh window.
                if rej_ts is not None and rej_ts < cutoff:
                    self.backfill_rejections_skipped_count += 1
                    continue
                # Already logged this exact near-miss while its bar is fresh.
                rkey = f"{rj.side}|{rj.sweep_name}|{rj.entry}|{rj.time}|{rj.reason[:32]}"
                if rkey in self._recent_reject_keys:
                    continue
                if rej_ts is not None:
                    self._recent_reject_keys[rkey] = rej_ts
                self.rejected_count += 1
                if self.on_rejection:
                    try:
                        await self.on_rejection(rj)
                    except Exception:
                        log.exception("[%s] on_rejection dispatch failed", self.timeframe)

            for ev in events:
                if ev.dedup_key in self.fired:
                    self.deduped_count += 1
                    continue
                ev_ts = datetime.strptime(ev.time, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
                # First-run window suppression: don't flood Discord with old setups
                if self._first_run and ev_ts < cutoff:
                    self.skipped_recent_window_count += 1
                    self.fired.add(ev.dedup_key)
                    continue
                if ev_ts < cutoff:
                    self.skipped_recent_window_count += 1
                    log.info("[%s] Skipping stale setup %s (age %s)",
                             self.timeframe, ev.dedup_key, now - ev_ts)
                    self.fired.add(ev.dedup_key)
                    continue

                # §5.6 Late-fire on stale sweeps — reject if sweep happened
                # too long ago relative to the TF's sweep-age cap.
                if ev.sweep_ts:
                    try:
                        sweep_dt = datetime.strptime(ev.sweep_ts, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
                        age_min = (now - sweep_dt).total_seconds() / 60.0
                        tf_cap = _sweep_age_cap_for(self.timeframe)
                        if age_min > tf_cap:
                            log.info("[%s] Skipping late-fire setup (sweep %dmin ago, max %d): %s",
                                     self.timeframe, int(age_min), tf_cap, ev.dedup_key)
                            self.stale_count += 1
                            self.fired.add(ev.dedup_key)
                            if self.on_rejection:
                                try:
                                    await self.on_rejection(RejectedSetup(
                                        symbol=ev.symbol, timeframe=ev.timeframe, channel=cfg.name,
                                        side=ev.side, sweep_name=ev.level_name, sweep_level=ev.level,
                                        entry=ev.entry, sl=ev.sl, tp1=ev.tp1,
                                        reason=f"late_fire: sweep was {int(age_min)}min ago (max {tf_cap})",
                                        time=ev.time,
                                    ))
                                except Exception:
                                    pass
                            continue
                    except ValueError:
                        pass

                # §5.2 Per-level cooldown — same level on the same side won't
                # fire again within the per-TF cooldown window.
                suppressed, reason = self.cooldown.is_suppressed(
                    ev.symbol, ev.level_name, ev.level, ev.side, self.timeframe, cfg.name, now
                )
                if suppressed:
                    log.info("[%s] Suppressed by cooldown (%s): %s",
                             self.timeframe, reason, ev.dedup_key)
                    self.suppressed_count += 1
                    self.fired.add(ev.dedup_key)
                    continue

                self.fired.add(ev.dedup_key)
                self.cooldown.record_fire(ev.symbol, ev.level_name, ev.level,
                                          ev.side, self.timeframe, cfg.name, now)
                log.info("[%s] FULL_SETUP: %s", self.timeframe, ev.dedup_key)
                # Increment BEFORE dispatch so a crash inside on_setup
                # still leaves a paper trail: dispatched_count > DB
                # alerts means process_alert is silently failing.
                self.dispatched_count += 1
                try:
                    await self.on_setup(ev, cfg.name)
                except Exception as e:
                    log.exception("[%s] on_setup dispatch failed for %s: %s",
                                  self.timeframe, ev.dedup_key, e)

    async def run_loop(self) -> None:
        """Main run loop. Two modes:

        - With WS cache: idle indefinitely (events drive detection via
          _on_ws_close listener), plus a SAFETY_NET_POLL_SEC backup REST
          poll to catch anything WS missed (connection blip mid-bar, etc.)
        - Without WS cache: classic REST polling on poll_seconds cadence.
        """
        if self.candle_cache is not None:
            # Subscribe each symbol×TF channel to our close handler.
            for coin in self.symbols.keys():
                self.candle_cache.subscribe(coin, self.tf_defaults.interval, self._on_ws_close)
            safety_net_sec = max(300, self.tf_defaults.poll_seconds * 4)
            log.info("[%s] WS-driven mode: %d symbol(s) subscribed; safety-net REST poll every %ds",
                     self.timeframe, len(self.symbols), safety_net_sec)
            while True:
                try:
                    await asyncio.sleep(safety_net_sec)
                    await self.poll_once()
                    self.last_error = None
                except asyncio.CancelledError:
                    log.info("[%s] Detector loop cancelled", self.timeframe)
                    raise
                except Exception as e:
                    self.last_error = f"{type(e).__name__}: {e}"
                    log.exception("[%s] safety-net poll failed: %s", self.timeframe, e)
        else:
            interval = self.tf_defaults.poll_seconds
            log.info("[%s] REST polling mode: poll=%ds, fetch=%d bars, recent_window=%s",
                     self.timeframe, interval, self.tf_defaults.fetch_bars, self.recent_window)
            while True:
                try:
                    await self.poll_once()
                    self.last_error = None
                except asyncio.CancelledError:
                    log.info("[%s] Detector loop cancelled", self.timeframe)
                    raise
                except Exception as e:
                    self.last_error = f"{type(e).__name__}: {e}"
                    log.exception("[%s] poll_once failed: %s", self.timeframe, e)
                await asyncio.sleep(interval)

    def status(self) -> dict[str, Any]:
        return {
            "timeframe": self.timeframe,
            "poll_count": self.poll_count,
            "last_poll": self.last_poll,
            "fired_count": len(self.fired),
            "suppressed_by_cooldown": self.suppressed_count,
            "rejected_by_validation": self.rejected_count,
            "skipped_stale_sweeps": self.stale_count,
            "deduped_by_fired_set": self.deduped_count,
            "skipped_recent_window": self.skipped_recent_window_count,
            "dispatched_to_on_setup": self.dispatched_count,
            "stage_stats": dict(self.stage_stats),
            "last_error": self.last_error,
            "poll_seconds": self.tf_defaults.poll_seconds,
            "fetch_bars": self.tf_defaults.fetch_bars,
            "cooldown_minutes": self.tf_defaults.cooldown_minutes,
            "data_source": "ws" if self.candle_cache is not None else "rest",
        }


# Convenience for /debug/scan callers
def get_config(timeframe: str, channel: Channel) -> ChannelConfig:
    """Return the strict-channel config for a given timeframe.
    Loose retired — channel param ignored (kept for signature compat
    with older callers / tests). Always returns strict."""
    cfgs = make_configs(timeframe)
    return cfgs[0]  # strict
