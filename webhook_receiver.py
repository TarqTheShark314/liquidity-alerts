"""
Multi-timeframe alert receiver and grader.

Architecture:
- 6 timeframes: 5m, 15m, 30m, 1h, 4h, 1d
- 2 channels per TF: strict (eventually-tradeable) + loose (research-only)
- 12 Discord channels total, one webhook URL per (TF, channel)

Each (TF, channel) pair runs the same detection logic with different thresholds.
The TimeframeRunner background tasks (one per TF) poll Hyperliquid at TF-appropriate
intervals, emit FULL_SETUP events, and dispatch to process_alert() which handles
gating + chart render + AI grading + Discord routing.

Env vars (per (timeframe, channel)):
  DISCORD_WEBHOOK_URL_{TF}_{CHANNEL}
  e.g. DISCORD_WEBHOOK_URL_1M_STRICT, DISCORD_WEBHOOK_URL_15M_LOOSE, etc.
For 1m, legacy DISCORD_WEBHOOK_URL_STRICT / _LOOSE are accepted as fallback.

Daily strict alert cap (MAX_ALERTS_PER_DAY_STRICT, default 2) applies per
(TF, strict) channel independently. Loose channels never gate.
"""
from __future__ import annotations

import asyncio
import base64
import contextlib
import hmac
import io
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal

import httpx
import pandas as pd
import mplfinance as mpf
from anthropic import Anthropic
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from pydantic import BaseModel

from detector import (
    COINS,
    TIMEFRAMES,
    FullSetup,
    RejectedSetup,
    TimeframeRunner,
    detect_setups,
    fetch_candles,
    get_config,
)
from dashboard import (Store, alert_to_row, backfill_from_jsonl,
                         daily_summary_loop, make_router)
from journal import JournalStore, make_journal_router, auto_lessons_loop
from tz import fmt_et, now_et_date, ET
from ws_candle_cache import WSCandleCache
from trade_monitor import TradeMonitor
from execution import EngineConfig, ExecutionEngine, Reconciler
from execution.models import OrderResult, PreTradeRejection

Channel = Literal["strict", "loose"]

# ----------------------------- config -----------------------------
TV_SECRET = os.environ.get("TV_WEBHOOK_SECRET", "change-me")
# Phase A (auto-trading prep): a SEPARATE secret for state-changing admin
# endpoints (engine kill switch, /admin/reset, /admin/restore, /loss, /reset).
# Empty string = admin endpoints disabled (deploy hasn't been configured yet).
# Always sent via X-Admin-Secret header — never in URL query — so it doesn't
# leak into browser history, referer headers, Railway access logs, or any
# reverse-proxy logs. Compared with hmac.compare_digest to avoid timing oracles.
ADMIN_SECRET = os.environ.get("ADMIN_SECRET", "")
# Refuse to boot with the default placeholder secret in production. This
# catches the "I forgot to set the env var on Railway" failure mode before
# the app starts accepting requests.
if TV_SECRET == "change-me":
    raise RuntimeError(
        "TV_WEBHOOK_SECRET is unset (still the default 'change-me'). Refusing to "
        "start. Generate one with: openssl rand -hex 32, then set it on Railway."
    )
ANTHROPIC_KEY = os.environ.get("ANTHROPIC_API_KEY", "")
# Model used to grade alerts. Defaults to Claude Opus 4.8 (latest as of
# 2026-05). Override via the ANTHROPIC_MODEL env var on Railway to switch
# without a redeploy of code.
ANTHROPIC_MODEL = os.environ.get("ANTHROPIC_MODEL", "claude-opus-4-8")
MAX_ALERTS_PER_DAY_STRICT = int(os.environ.get("MAX_ALERTS_PER_DAY_STRICT", "2"))
MAX_LOSSES_PER_DAY = int(os.environ.get("MAX_LOSSES_PER_DAY", "2"))
# An FVG entry is a retracement limit. If price has already run more than this
# many R-multiples away from the entry by the time the alert fires, the
# retracement is implausible — the setup has "left without you". Strict-channel
# alerts past this distance are suppressed; loose still posts (flagged). Tunable.
MAX_ENTRY_DIST_R = float(os.environ.get("MAX_ENTRY_DIST_R", "1.0"))
# Deviation floor — alerts whose sweep wick (as % of price) is below this
# threshold are dropped before grading. The audit showed shallow-deviation
# sweeps (≤0.10%) cluster in the loss tail — they get run over rather than
# reclaimed. Default 0.05% kills the noise-level "wasn't really a sweep"
# tail without touching the +0.97R / +1.00R / +1.72R winners (all at
# dev ≥0.08%). Live-tunable via /admin/engine/config (min_deviation_pct).
# Set to 0 (env or live config) to disable.
MIN_DEVIATION_PCT = float(os.environ.get("MIN_DEVIATION_PCT", "0.05"))
LOG_DIR = Path(os.environ.get("LOG_DIR", "./alert_logs"))
LOG_DIR.mkdir(exist_ok=True)
DETECTOR_ENABLED = os.environ.get("DETECTOR_ENABLED", "true").lower() in ("1", "true", "yes")
# Hyperliquid WebSocket candle stream — when enabled, detector reads from the
# in-memory cache and only falls back to REST as a safety net every ~5min.
# Default on (free, lower latency, more reliable). Set WS_ENABLED=false to
# revert to pure REST polling.
WS_ENABLED = os.environ.get("WS_ENABLED", "true").lower() in ("1", "true", "yes")
ENABLED_TIMEFRAMES = [
    tf.strip() for tf in os.environ.get("ENABLED_TIMEFRAMES", ",".join(TIMEFRAMES)).split(",")
    if tf.strip() in TIMEFRAMES
]

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("receiver")
# Bound the grading call hard: a hung Anthropic request must self-terminate.
# The SDK default is a 10-minute timeout with retries — far too long for a
# latency-critical alert path, and (pre-async-refactor) a hang here would
# block the entire event loop. 90s + one retry caps worst-case exposure.
anthropic_client = (
    Anthropic(api_key=ANTHROPIC_KEY, timeout=90.0, max_retries=1)
    if ANTHROPIC_KEY else None
)

# Visible startup warning if LOG_DIR appears ephemeral — without a Railway
# Volume the SQLite DB gets wiped on every redeploy.
_log_dir_env = os.environ.get("LOG_DIR", "")
_resolved_log_dir = str(LOG_DIR.resolve())
if not _log_dir_env or not _resolved_log_dir.startswith(("/data", "/mnt", "/var/lib", "/srv")):
    log.warning(
        "PERSISTENCE: LOG_DIR=%s appears ephemeral. Data will be WIPED on the "
        "next Railway redeploy. Mount a Volume at /data and set LOG_DIR=/data.",
        _resolved_log_dir,
    )
else:
    log.info("PERSISTENCE: LOG_DIR=%s (looks persistent)", _resolved_log_dir)

# Dashboard storage layer — single SQLite file alongside the JSONL alert logs.
dashboard_store = Store(LOG_DIR / "dashboard.db")
# Journal layer shares the same DB file; ALTERs and seeds run on first init.
journal_store = JournalStore(LOG_DIR / "dashboard.db")


def get_discord_url(timeframe: str, channel: Channel) -> str:
    """Resolve the Discord webhook URL for a (timeframe, channel) pair.

    Preferred: DISCORD_WEBHOOK_URL_{TF}_{CHANNEL} (e.g. _5M_STRICT, _15M_LOOSE).
    The scalp TF migrated 1m → 5m: if no _5M_ webhook is configured, fall back
    to the retired _1M_ webhook so the switch needs no Discord reconfiguration.
    Legacy fallback for the scalp TF: DISCORD_WEBHOOK_URL_STRICT / _LOOSE.
    """
    tf_key = timeframe.upper()
    ch_key = channel.upper()
    primary = os.environ.get(f"DISCORD_WEBHOOK_URL_{tf_key}_{ch_key}", "")
    if primary:
        return primary
    if timeframe == "5m":
        # Inherit the retired 1m scalp webhook when a 5m-specific one isn't set.
        inherited = os.environ.get(f"DISCORD_WEBHOOK_URL_1M_{ch_key}", "")
        if inherited:
            return inherited
        legacy = os.environ.get(f"DISCORD_WEBHOOK_URL_{ch_key}", "")
        if legacy:
            return legacy
        if channel == "strict":
            return os.environ.get("DISCORD_WEBHOOK_URL", "")  # very-legacy single-URL var
    return ""


# ----------------------------- state (per timeframe + channel) -----------------------------
class ChannelState:
    def __init__(self) -> None:
        # ET date so the 2-trades-per-day cap rolls at ET midnight, not UTC.
        # The trader is in ET; UTC midnight is 8pm ET, which would reset the
        # cap mid-evening.
        self.date = now_et_date()
        self.alerts_sent = 0
        self.losses = 0
        self.muted = False

    def maybe_roll(self) -> None:
        today = now_et_date()
        if today != self.date:
            self.date = today
            self.alerts_sent = 0
            self.losses = 0
            self.muted = False


_states: dict[tuple[str, Channel], ChannelState] = {}


def state_for(timeframe: str, channel: Channel) -> ChannelState:
    key = (timeframe, channel)
    if key not in _states:
        _states[key] = ChannelState()
    return _states[key]


# ----------------------------- admin auth (Phase A) -----------------------------
def _actor_ip(req: Request) -> str:
    """Best-effort client IP for audit logging. Railway sits behind a trusted
    proxy that sets X-Forwarded-For — informational only, not security-decisive
    (an attacker who can set XFF can also forge it, but we never auth on it)."""
    xff = req.headers.get("X-Forwarded-For", "")
    if xff:
        return xff.split(",")[0].strip()
    return req.client.host if req.client else "?"


def require_admin(req: Request) -> str:
    """Dependency that enforces admin auth on a request and returns the actor
    IP for the endpoint to pass into the audit log. Three modes:

      * ADMIN_SECRET unset on the deploy -> 503 (admin disabled, not 401, so
        misconfigurations are obvious rather than indistinguishable from a
        bad password attempt).
      * Header missing or wrong          -> 401.
      * Header matches                   -> returns actor IP.

    Header-only (never URL query) so the secret doesn't leak via browser
    history, referer, or proxy access logs. Constant-time compare prevents
    timing-based credential extraction."""
    if not ADMIN_SECRET:
        raise HTTPException(
            status_code=503,
            detail="admin endpoints disabled — set ADMIN_SECRET env var on the deploy",
        )
    provided = req.headers.get("X-Admin-Secret", "")
    if not provided or not hmac.compare_digest(provided, ADMIN_SECRET):
        raise HTTPException(
            status_code=401,
            detail="missing or invalid X-Admin-Secret header",
        )
    return _actor_ip(req)


# ----------------------------- schemas -----------------------------
class TVAlert(BaseModel):
    type: str
    symbol: str
    side: str | None = None
    level_name: str | None = None
    level: float | None = None
    deviation_pct: float | None = None
    sweep_extreme: float | None = None
    fvg_top: float | None = None
    fvg_bot: float | None = None
    entry: float | None = None
    sl: float | None = None
    tp1: float | None = None
    tp2: float | None = None
    tp3: float | None = None
    rr: float | None = None
    time: str
    # Detector-only fields (None for hand-rolled curl payloads)
    sweep_ts: str | None = None
    tp_partial: float | None = None
    risk_pts: float | None = None
    # Wall-clock timestamp the alert was dispatched (UTC ISO). Distinct from
    # `time` which is the FVG-fire bar's OPEN time. Used to surface real
    # end-to-end latency in the Discord embed.
    fired_at: str | None = None


# ----------------------------- chart data (for grading visualization) -----------------------------
async def fetch_chart_ohlcv(symbol: str, timeframe: str = "1m", bars: int | None = None) -> pd.DataFrame | None:
    """Fetch OHLCV for chart rendering. Uses the alert's native timeframe so the
    grader sees the same bars the detector saw."""
    coin = symbol.replace(".P", "").replace("PERP", "")
    if coin.endswith("USDT"):
        coin = coin[:-4]
    elif coin.endswith("USD"):
        coin = coin[:-3]
    # Default: render ~90 bars of context for any TF
    if bars is None:
        bars = 90
    df = await fetch_candles(coin, interval=timeframe, bars=bars)
    if df is None or df.empty:
        return None
    # mplfinance expects capitalized columns
    return df.rename(columns={"open": "Open", "high": "High", "low": "Low", "close": "Close", "volume": "Volume"})


async def fetch_live_price(symbol: str) -> float | None:
    """Near-live price for `symbol`: the in-progress 1m close from the WS cache
    when available (truest live tick), else the most recent REST 1m close.
    Used to surface entry distance and gate setups whose entry price has run."""
    coin = symbol.replace(".P", "").replace("PERP", "")
    if coin.endswith("USDT"):
        coin = coin[:-4]
    elif coin.endswith("USD"):
        coin = coin[:-3]
    cache: WSCandleCache | None = getattr(app.state, "candle_cache", None)
    if cache is not None:
        df = cache.get_candles(coin, "1m", drop_in_progress=False)
        if df is not None and not df.empty:
            return float(df["close"].iloc[-1])
    df = await fetch_candles(coin, interval="1m", bars=3)
    if df is None or df.empty:
        return None
    return float(df["close"].iloc[-1])


# ----------------------------- chart generation -----------------------------
def make_chart(df: pd.DataFrame, alert: TVAlert, timeframe: str) -> bytes | None:
    """Wrapper that swallows chart-render errors so the live alert
    pipeline never fails on a chart issue. Callers that want the
    underlying error should use `_render_chart` directly."""
    png, _err = _render_chart(df, alert, timeframe)
    return png


def _render_chart(df: pd.DataFrame, alert: TVAlert,
                    timeframe: str) -> tuple[bytes | None, str | None]:
    """Real chart renderer. Returns (png_bytes, error_string).

    On success: (bytes, None). On failure: (None, "<class>: <msg>").
    The error string lets admin endpoints (e.g. /admin/regrade_alert)
    surface chart failures without reverse-engineering Railway logs.
    """
    try:
        # Convert the UTC-aware DatetimeIndex to ET, then strip the tz so
        # mplfinance renders ET wall-clock times on the x-axis (it ignores
        # tzinfo on aware indices and uses container-local time otherwise).
        df = df.copy()
        # Defensive tz handling: tz_convert raises TypeError on tz-naive
        # indexes. Reconstructed-alert paths sometimes lose the tz info
        # round-tripping through DataFrame copies, so localize first if
        # the index isn't tz-aware.
        if df.index.tz is None:
            df.index = df.index.tz_localize("UTC")
        df.index = df.index.tz_convert("America/New_York").tz_localize(None)
        hlines = {"hlines": [], "colors": [], "linestyle": "--", "linewidths": 1}
        if alert.level:
            hlines["hlines"].append(alert.level); hlines["colors"].append("yellow")
        if alert.entry:
            hlines["hlines"].append(alert.entry); hlines["colors"].append("white")
        if alert.sl:
            hlines["hlines"].append(alert.sl); hlines["colors"].append("red")
        if alert.tp1:
            hlines["hlines"].append(alert.tp1); hlines["colors"].append("lime")

        fills = []
        if alert.fvg_top and alert.fvg_bot:
            fills.append(dict(
                y1=alert.fvg_bot, y2=alert.fvg_top, alpha=0.3,
                color="cyan" if alert.side == "LONG" else "magenta"
            ))

        buf = io.BytesIO()
        mc = mpf.make_marketcolors(up="white", down="blue", wick="inherit", edge="inherit")
        style = mpf.make_mpf_style(base_mpf_style="nightclouds", marketcolors=mc, gridstyle=":")
        # hlines requires at least one entry — pass None when empty so
        # mplfinance doesn't choke on the empty levels list (regrade
        # alerts reconstructed from DB rows that have no level/entry/sl
        # would hit this path).
        #
        # IMPORTANT — mplfinance's hlines + fill_between validators
        # REJECT None. We must either pass a valid value or OMIT the
        # kwarg entirely. Build a plot_kwargs dict so we can
        # conditionally include only the args that have data.
        # Regrade alerts (reconstructed from the alerts DB row) have no
        # fvg_top/fvg_bot — so fill_between is always omitted there.
        plot_kwargs: dict[str, Any] = {
            "type": "candle",
            "style": style,
            "volume": False,
            "figsize": (12, 6),
            "title": (f"{alert.symbol} {timeframe} (ET) | {alert.type} | "
                       f"{alert.side or '-'} | dev "
                       f"{alert.deviation_pct or 0:.2f}%"),
            "savefig": dict(fname=buf, dpi=110, bbox_inches="tight"),
        }
        if hlines["hlines"]:
            plot_kwargs["hlines"] = hlines
        if fills:
            plot_kwargs["fill_between"] = fills
        mpf.plot(df, **plot_kwargs)
        buf.seek(0)
        data = buf.read()
        if not data:
            return None, "matplotlib produced empty buffer"
        return data, None
    except Exception as e:
        log.exception("Chart generation failed: %s", e)
        return None, f"{type(e).__name__}: {e}"


# ----------------------------- grading -----------------------------
GRADING_RUBRIC = """You are grading a crypto trading setup detected by an automated system based on the ICT / Liquidity Conceptives methodology. Look at the chart and the alert data, then grade the setup.

The detector has already verified the mechanical preconditions (sweep + reclaim + FVG within range, R:R math). Your job is to judge the QUALITY of what fired, not whether it fired. Be willing to grade A+ when the setup is genuinely clean — being conservative across the board hides the real signal in the noise.

==========================
GRADING CRITERIA (tiered)
==========================

— PRIMARY (the methodology's core thesis — these determine the grade) —

1. SWEEP QUALITY: Did price cleanly wick beyond the swept level (yellow dashed line) and close back inside on the sweep candle? Clean = visible wick that pokes through, body closes back. Body that closed beyond and stayed = failed sweep / breakout, not the setup.

2. RECLAIM: After the sweep, did price close back through the level decisively? Decisive = strong-bodied candle, ideally with follow-through. Weak = barely closing back, wicking around the level, no momentum.

3. FVG QUALITY: The Fair Value Gap (cyan/magenta shaded box) should be visible with a clear 3-candle imbalance and meaningful size relative to recent ATR. Microscopic FVG = the engine has nothing to retrace into.

— SECONDARY (quality boosters — push the grade up or down by one tier) —

4. DEVIATION: Wick beyond level should be SHORT. Deep wick = breakout momentum, not a sweep. The deviation_pct is provided; under 0.3% on session levels, under 1.3% on daily levels is good. Above those = downgrade.

5. TIMING: Sweep early in a new session/range (first 60-120 min) = on-thesis. Deep into a session or after multi-hour chop = downgrade.

6. R:R AND ENTRY DISTANCE: Sound R:R, entry not already overrun. The detector enforces minimum R:R, but extremely tight R:R or entry already deep in the FVG is a downgrade.

— TERTIARY (tiebreakers — only matter at grade boundaries) —

7. MARKET STRUCTURE: Clean reversal forming (lower-high on shorts, higher-low on longs after reclaim) > choppy ranging.

8. CONTEXT / CONFLUENCE: Setup at or near a major prior high/low, HTF S/R, or session boundary > setup in the middle of nowhere.

==========================
GRADES
==========================

GRADES ARE RELATIVE to the population of charts THIS detector fires — not
to textbook examples from trading courses. You are ranking this setup
against the other real, imperfect crypto setups this system produces all
day. "A+" means "among the cleanest this detector gets", NOT "certain
winner". A textbook-perfect chart is not the bar; the bar is the top of
this population.

- A+ : The 3 PRIMARY criteria (clean sweep, decisive reclaim, valid FVG) are all met, AND at least 2 of the secondary criteria are clearly favorable. The top ~10% of charts like these. A minor imperfection on a tertiary criterion is acceptable — do NOT withhold A+ over context nitpicks if the core thesis is intact.

- A  : All 3 primary criteria met, secondary criteria mixed. Or 2 of 3 primary criteria clearly met with a single minor primary weakness (e.g. reclaim slightly weak but FVG and sweep are clean). Top 25-30%.

- B  : Tradeable but compromised. One primary criterion is genuinely weak (e.g. reclaim hugs the level, FVG is small, sweep wick deep). Or multiple secondary criteria are unfavorable. The setup might work but the edge is thinner. Roughly 35% of setups.

- C  : Marginal. Two primary criteria are weak, or the setup looks like a chop reversal rather than a thesis-driven sweep. Roughly 20% of setups.

- Fail : The defining methodology criterion isn't actually there — e.g. body closed beyond the level (breakout, not sweep), no FVG visible, no reclaim ever happened. Roughly 5-10% of setups.

==========================
DISTRIBUTION ANCHOR
==========================
Over a large sample of detector-fired alerts, the rough breakdown should look like: ~10% A+, 25-30% A, 35% B, 20% C, 5-10% Fail. If you find yourself grading nearly everything B/C because you're hedging, you're not doing the job — push genuinely clean setups to A or A+ even when a tertiary detail isn't perfect. Likewise, push genuinely broken setups to Fail; downgrading to C to be polite hides bad detector behavior.

==========================
CONFIDENCE
==========================
`confidence` is your estimated probability (0-100) that this setup reaches
TP1 before stop-loss. It is NOT how sure you are of your own grade — it is
how likely the TRADE works.

BASE RATE — calibrate to reality, not to optimism: across this system's
live history, roughly 40% of alerts that fill reach TP1 before SL. Even
the strongest setups in this population have run ~50-55%, and the weakest
~25-30%. A 70%+ claim is almost never justified on charts like these, and
a grade must never require one. The bands below reflect that reality —
confidence must land in the band matching the grade so the two never
contradict:
  A+   : 55-100
  A    : 45-70
  B    : 35-55
  C    : 20-45
  Fail : 0-25
A "Fail" with high confidence is a contradiction — if the setup looks likely
to reach TP1, it is not a Fail. Grade and confidence must agree. Grade FIRST
from the visual criteria above, then state the confidence honestly within
the grade's band — do not pick a confidence and back into the grade.

==========================
OUTPUT
==========================
Respond ONLY with valid JSON:
{
  "grade": "A+" | "A" | "B" | "C" | "Fail",
  "confidence": 0-100,
  "reasoning": "2-4 sentences explaining the grade",
  "key_weakness": "single biggest concern, or 'none'",
  "key_strength": "single biggest strength"
}"""


def _extract_json_from_text(text: str) -> dict | None:
    """Robust JSON extraction from a model response. Handles:
      - Plain JSON (default)
      - Code fences (``` ... ``` or ```json ... ```)
      - Preamble text before the JSON ("Looking at this chart, ..." {...})
      - Postamble after the JSON
      - Empty / whitespace-only responses (returns None)

    Strategy: find the first '{' that opens a balanced JSON object and
    parse from there to the matching '}'. Skips any wrapping fences,
    reasoning text, or other content.

    Returns the parsed dict, or None if no valid JSON object was found.
    Never raises — caller decides what to do with None.
    """
    if not text or not text.strip():
        return None
    s = text.strip()
    # Strip leading/trailing code fences when present
    if s.startswith("```"):
        # Drop the opening fence line (may be "```" or "```json")
        first_newline = s.find("\n")
        if first_newline != -1:
            s = s[first_newline + 1:]
        else:
            s = s[3:]
        # Drop trailing fence if present
        if s.rstrip().endswith("```"):
            s = s.rstrip()[:-3]
    s = s.strip()
    # Find the first '{' — anything before is preamble we discard.
    first_brace = s.find("{")
    if first_brace == -1:
        return None
    # Walk forward tracking brace depth (respecting strings) to find
    # the matching closing brace. Robust to nested objects.
    depth = 0
    in_string = False
    escape = False
    end_idx = -1
    for i in range(first_brace, len(s)):
        ch = s[i]
        if escape:
            escape = False
            continue
        if ch == "\\" and in_string:
            escape = True
            continue
        if ch == '"' and not escape:
            in_string = not in_string
            continue
        if in_string:
            continue
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                end_idx = i + 1
                break
    if end_idx == -1:
        return None
    candidate = s[first_brace:end_idx]
    try:
        return json.loads(candidate)
    except json.JSONDecodeError:
        return None


async def grade_setup(alert: TVAlert, chart_png: bytes, timeframe: str) -> dict[str, Any] | None:
    if not anthropic_client:
        return None
    # 45s budget — vision calls usually 5-30s; cap so a stuck call doesn't
    # silently delay every alert behind it. Anthropic SDK default is 60s.
    GRADER_TIMEOUT_S = 45.0
    # 1000 tokens of headroom — old 600 cap left no room if the model
    # added any reasoning preamble before emitting the JSON, which could
    # truncate the JSON mid-object and produce empty/invalid output.
    GRADER_MAX_TOKENS = 1000
    raw_text = ""
    try:
        b64 = base64.standard_b64encode(chart_png).decode("utf-8")
        def _call():
            return anthropic_client.messages.create(
                model=ANTHROPIC_MODEL,
                max_tokens=GRADER_MAX_TOKENS,
                messages=[{
                    "role": "user",
                    "content": [
                        {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": b64}},
                        {"type": "text", "text": (
                            f"{GRADING_RUBRIC}\n\n"
                            f"--- ALERT DATA (timeframe: {timeframe}) ---\n"
                            f"{alert.model_dump_json(indent=2)}\n\n"
                            f"Respond with ONLY the JSON object — no preamble, "
                            f"no explanation outside the 'reasoning' field, no "
                            f"code fence wrapping. Start your response with '{{'."
                        )},
                    ],
                }],
            )
        # Run the synchronous Anthropic call off the event loop. Vision grading
        # can take 5-30s; awaiting it inline would block every other detector,
        # WS handler, and alert dispatch — serializing all alert delivery and
        # introducing multi-minute lag under any concurrency.
        try:
            msg = await asyncio.wait_for(
                asyncio.to_thread(_call), timeout=GRADER_TIMEOUT_S)
        except asyncio.TimeoutError:
            log.warning("Grading TIMEOUT after %ds for %s [%s] — alert "
                          "will post without grade",
                          int(GRADER_TIMEOUT_S), alert.symbol, timeframe)
            return None
        raw_text = msg.content[0].text if msg.content else ""
        parsed = _extract_json_from_text(raw_text)
        if parsed is None:
            log.warning(
                "Grading JSON extract failed for %s [%s] — model "
                "returned %d chars: %r",
                alert.symbol, timeframe, len(raw_text), raw_text[:400])
            return None
        # Validate required fields. Model may emit JSON that's parseable
        # but missing 'grade' key — surface that distinctly.
        if "grade" not in parsed:
            log.warning(
                "Grading missing 'grade' field for %s [%s] — got keys: %s",
                alert.symbol, timeframe, list(parsed.keys()))
            return None
        return parsed
    except Exception as e:
        log.exception("Grading failed for %s [%s]: %s — raw: %r",
                       alert.symbol, timeframe, e, raw_text[:300])
        return None


# ----------------------------- formatters -----------------------------
def format_discord(a: TVAlert, grade: dict | None, gated: bool, chart_png: bytes | None,
                   timeframe: str, channel: Channel,
                   live_price: float | None = None, entry_dist: float | None = None,
                   entry_dist_pct: float | None = None, unreachable: bool = False) -> dict:
    emoji = "🟢" if a.side == "LONG" else "🔴" if a.side == "SHORT" else "⚪"
    channel_tag = "🎯" if channel == "strict" else "🔬"
    title = f"{channel_tag} {emoji} {a.type} — {a.symbol} [{timeframe}]"
    if gated:
        title = "⚠️ [GATED] " + title

    grade_emoji = {"A+": "🌟", "A": "✅", "B": "🟨", "C": "🟧", "Fail": "❌"}.get(
        grade["grade"] if grade else "", "❓"
    )
    grade_line = ""
    if grade:
        grade_line = f"\n{grade_emoji} **AI Grade: {grade['grade']}** ({grade.get('confidence', '?')}% conf)"
        grade_line += f"\n*{grade.get('reasoning', '')}*"
        if grade.get("key_strength"):
            grade_line += f"\n✓ Strength: {grade['key_strength']}"
        if grade.get("key_weakness") and grade["key_weakness"].lower() != "none":
            grade_line += f"\n✗ Weakness: {grade['key_weakness']}"
    else:
        # Grader returned None — surface this loudly so the operator
        # knows it's a failure, not just an ungraded alert. The engine
        # will refuse to trade when allowed_grades doesn't include
        # '(none)' so this is safe by default, but silent failures
        # hide useful debugging signal.
        grade_line = ("\n⚠️ **AI Grade: FAILED** — grader returned no response "
                       "(timeout / API error / rate limit / parse failure). "
                       "Engine will refuse to trade unless `(none)` is in "
                       "allowed_grades. Check Railway logs for 'Grading failed'.")

    lines = [
        f"**TF/Channel:** `{timeframe} / {channel.upper()}`"
        + ("  ⚠️ research only — never trade" if channel == "loose" else ""),
        f"**Side:** {a.side or 'n/a'}",
        f"**Level:** {a.level_name} @ {a.level}",
    ]
    if a.deviation_pct is not None:
        lines.append(f"**Deviation:** {a.deviation_pct:.3f}%")
    if a.entry is not None:
        lines.append(f"**Entry (FVG mid):** {a.entry}  _— limit, wait for retrace_")
        if live_price is not None:
            side = "above" if a.entry >= live_price else "below"
            dist_txt = ""
            if entry_dist is not None and entry_dist_pct is not None:
                dist_txt = f"  ·  entry {entry_dist_pct:.2f}% ({entry_dist:.0f}) {side}"
            lines.append(f"**Live price:** {live_price:g}{dist_txt}")
        if unreachable:
            lines.append("⚠️ **STALE ENTRY** — price has already run; FVG retrace "
                          "unlikely. Research only — do not chase.")
        lines.append(f"**SL:** {a.sl}  |  **TP1:** {a.tp1}  |  **TP2:** {a.tp2}  |  **TP3:** {a.tp3}")
        if a.tp_partial is not None:
            # Methodology: 50% off at +1R, move SL→BE, runner for TP2/TP3
            lines.append(f"**🎯 Partial @ +1R:** {a.tp_partial}  _→ then SL to BE_")
        lines.append(f"**Target R:R (TP1):** {a.rr}")
        if a.sl is not None and a.entry > 0:
            sl_pct = abs(a.entry - a.sl) / a.entry * 100
            if sl_pct > 0:
                lev_1 = 1.0 / sl_pct
                lev_2 = 2.0 / sl_pct
                hl_max = 50
                cap_note = " *(capped at 50x)*" if max(lev_1, lev_2) > hl_max else ""
                lines.append(
                    f"**Leverage:** ~{min(lev_1, hl_max):.1f}x @ 1% risk · "
                    f"~{min(lev_2, hl_max):.1f}x @ 2% risk{cap_note}"
                )
    # Display all times in ET. a.time is the FVG-fire bar's OPEN timestamp
    # (UTC, naive "YYYY-MM-DD HH:MM:SS"); fmt_et parses it as UTC and renders ET.
    lines.append(f"_bar open: {fmt_et(a.time, with_label=False)} (ET)_")
    if a.sweep_ts:
        lines.append(f"_sweep at {fmt_et(a.sweep_ts, with_label=False)} (ET)_")
    # Real fire timestamp + latency from bar close. Bar close = bar open + TF.
    # If this number creeps into multi-second / minute territory, the pipeline
    # is queueing — that's a system bug, not a methodology trade-off.
    if a.fired_at:
        try:
            fired = datetime.fromisoformat(a.fired_at)
            tf_min = {"1m":1,"5m":5,"15m":15,"30m":30,"1h":60,"4h":240,"1d":1440}.get(timeframe, 1)
            bar_open = datetime.strptime(a.time, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
            bar_close = bar_open + timedelta(minutes=tf_min)
            lag_s = int((fired - bar_close).total_seconds())
            lag_str = f"+{lag_s}s" if lag_s >= 0 else f"{lag_s}s"
            lines.append(f"_fired: {fmt_et(fired.strftime('%Y-%m-%d %H:%M:%S'), with_label=False)} (ET) · {lag_str} after bar close_")
        except (ValueError, TypeError):
            pass
    lines.append(grade_line)

    if channel == "loose":
        color = 0x9b59b6
    elif a.side == "LONG":
        color = 0x2ecc71
    elif a.side == "SHORT":
        color = 0xe74c3c
    else:
        color = 0x95a5a6
    if gated:
        color = 0xf39c12
    if grade and grade.get("grade") == "Fail":
        color = 0x95a5a6

    embed = {"title": title, "description": "\n".join(lines), "color": color}
    if chart_png:
        embed["image"] = {"url": "attachment://chart.png"}
    return {"embeds": [embed]}


async def send_discord(payload: dict, chart_png: bytes | None,
                        timeframe: str, channel: Channel) -> dict[str, Any] | None:
    """Post an alert to its TF/channel Discord webhook.

    Returns the metadata needed for outcome-reply notifications:
        {webhook_url, message_id, channel_id, guild_id}
    or None if Discord wasn't configured or the post failed.

    Implementation detail: appends ?wait=true so Discord returns the
    full message object (id + channel_id + guild_id) instead of an
    empty 204. We need those IDs to construct the jump-to URL the
    reconciler embeds in outcome notifications, and to post follow-up
    messages into the same channel.
    """
    url = get_discord_url(timeframe, channel)
    if not url:
        log.warning("No Discord URL configured for %s/%s", timeframe, channel)
        return None
    # Append wait=true so Discord returns the message object. Preserve
    # any pre-existing query string.
    post_url = url + ("&" if "?" in url else "?") + "wait=true"
    async with httpx.AsyncClient(timeout=15) as c:
        if chart_png:
            files = {"chart.png": ("chart.png", chart_png, "image/png")}
            r = await c.post(post_url,
                              data={"payload_json": json.dumps(payload)},
                              files=files)
        else:
            r = await c.post(post_url, json=payload)
        r.raise_for_status()
        try:
            msg = r.json() if r.content else {}
        except (json.JSONDecodeError, ValueError):
            msg = {}
    if not msg.get("id"):
        return None
    return {
        "webhook_url": url,  # store WITHOUT wait=true — used for replies later
        "message_id": str(msg["id"]),
        "channel_id": str(msg.get("channel_id") or "") or None,
        "guild_id": str(msg.get("guild_id") or "") or None,
    }


# ----------------------------- alert processing -----------------------------
async def process_alert(alert: TVAlert, timeframe: str, channel: Channel, source: str) -> dict[str, Any]:
    """Shared pipeline: gating, chart, grade, log, Discord post."""
    # Loose channel was retired — silently drop any straggling loose
    # alerts (e.g. /debug/scan endpoints, replay tooling). Skipping
    # here means no chart render, no grading API call, no Discord
    # post — the dominant cost-cut of the loose removal. Tested
    # callers (the detector runner) no longer emit loose at all.
    if channel == "loose":
        return {"ok": True, "timeframe": timeframe, "channel": "loose",
                "source": source, "dropped": "loose_channel_retired"}
    st = state_for(timeframe, channel)
    st.maybe_roll()

    # --- live price + FVG-entry reachability (FULL_SETUP only) ---
    # Live engine config overrides the env-var default for
    # MAX_ENTRY_DIST_R so the operator can tune the freshness gate
    # from the dashboard without a redeploy. NULL in the DB falls
    # back to the env value (default 1.0R).
    live_cfg = dashboard_store.get_engine_config()
    cfg_dist_r = live_cfg.get("max_entry_dist_r")
    effective_dist_r = float(cfg_dist_r) if cfg_dist_r is not None else MAX_ENTRY_DIST_R

    # --- deviation floor (FULL_SETUP only, strict channel only) ---
    # Drop alerts whose sweep wick is microscopic — the loss tail clusters
    # at dev_pct ≤0.10% (the 06/11 cluster all sat at 0.0016-0.10), winners
    # cluster at dev ≥0.08%. Floor runs BEFORE grading + chart render so we
    # don't pay the API cost on noise. Loose channel is not gated — it's
    # research-only and the operator may want to see the full population.
    cfg_min_dev = live_cfg.get("min_deviation_pct")
    effective_min_dev = float(cfg_min_dev) if cfg_min_dev is not None else MIN_DEVIATION_PCT
    if (channel == "strict" and alert.type == "FULL_SETUP"
            and effective_min_dev > 0
            and alert.deviation_pct is not None
            and alert.deviation_pct < effective_min_dev):
        try:
            journal_store.add_rejected({
                "symbol": alert.symbol, "timeframe": timeframe, "channel": channel,
                "side": alert.side, "sweep_name": alert.level_name,
                "sweep_level": alert.level, "entry": alert.entry, "sl": alert.sl,
                "tp1": alert.tp1,
                "bar_ts": alert.time,
                "reason": (f"deviation_below_floor: "
                           f"dev_pct {alert.deviation_pct:.4f}% < "
                           f"floor {effective_min_dev:.4f}% — "
                           f"shallow sweep, likely run-over not reclaim"),
            })
        except Exception as e:
            log.warning("rejected-log failed [%s/%s]: %s", timeframe, channel, e)
        log.info("Dropped shallow-deviation strict setup %s [%s]: dev %.4f%% < %.4f%%",
                 alert.symbol, timeframe, alert.deviation_pct, effective_min_dev)
        return {"ok": True, "timeframe": timeframe, "channel": channel,
                "source": source, "dropped": "deviation_below_floor"}

    live_price: float | None = None
    entry_dist: float | None = None
    entry_dist_pct: float | None = None
    unreachable = False
    if alert.type == "FULL_SETUP" and alert.entry:
        live_price = await fetch_live_price(alert.symbol)
        if live_price:
            entry_dist = abs(alert.entry - live_price)
            entry_dist_pct = entry_dist / alert.entry * 100.0
            risk = abs(alert.entry - alert.sl) if alert.sl else 0.0
            if risk > 0 and entry_dist > effective_dist_r * risk:
                unreachable = True

    # Strict channel must be actionable: drop a setup whose entry price has
    # already run too far for the FVG retracement to be plausible. Logged to
    # the rejected table so it stays visible in the journal.
    if unreachable and channel == "strict":
        try:
            journal_store.add_rejected({
                "symbol": alert.symbol, "timeframe": timeframe, "channel": channel,
                "side": alert.side, "sweep_name": alert.level_name,
                "sweep_level": alert.level, "entry": alert.entry, "sl": alert.sl,
                "tp1": alert.tp1,
                "bar_ts": alert.time,
                "reason": (f"entry_unreachable: live {live_price:g} is "
                           f"{entry_dist_pct:.2f}% ({entry_dist:.0f}) from FVG entry "
                           f"{alert.entry:g} — retrace implausible"),
            })
        except Exception as e:
            log.warning("rejected-log failed [%s/%s]: %s", timeframe, channel, e)
        log.info("Dropped unreachable strict setup %s [%s]: entry %g, live %g",
                 alert.symbol, timeframe, alert.entry, live_price)
        return {"ok": True, "timeframe": timeframe, "channel": channel,
                "source": source, "dropped": "entry_unreachable"}

    gated = False
    if channel == "strict" and alert.type == "FULL_SETUP":
        if st.muted or st.alerts_sent >= MAX_ALERTS_PER_DAY_STRICT:
            gated = True
        else:
            st.alerts_sent += 1
    elif channel == "loose":
        st.alerts_sent += 1

    chart_png = None
    grade = None
    if alert.type == "FULL_SETUP":
        df = await fetch_chart_ohlcv(alert.symbol, timeframe=timeframe, bars=90)
        if df is not None and not df.empty:
            chart_png = make_chart(df, alert, timeframe)
            if chart_png:
                grade = await grade_setup(alert, chart_png, timeframe)

    log_path = LOG_DIR / f"{st.date.isoformat()}.jsonl"
    with log_path.open("a") as f:
        f.write(json.dumps({
            "ts": datetime.now(timezone.utc).isoformat(),
            "timeframe": timeframe,
            "channel": channel,
            "source": source,
            "alert": alert.model_dump(),
            "grade": grade,
            "gated": gated,
        }) + "\n")

    # Mirror into SQLite for the dashboard layer. Only FULL_SETUPs are
    # dashboarded — and only from the Hyperliquid detector. Legacy /tv
    # (TradingView) alerts are a parallel feed of the same setups; counting
    # them double-inflates the stats and splits each instrument into
    # spot/perp symbols. /tv still logs to JSONL + posts to Discord above;
    # it just no longer pollutes the detector's validation dataset.
    if alert.type == "FULL_SETUP" and source != "tv":
        try:
            alert_dict = alert.model_dump()
            row = alert_to_row(alert_dict, timeframe, channel, grade, gated, source)
            # Detector-only fields → carry through so the journal sees them
            row["sweep_ts"] = alert.sweep_ts
            row["tp_partial"] = alert.tp_partial
            row["risk_pts"] = alert.risk_pts
            row["channel_type"] = channel.upper()
            row["level_type"] = alert.level_name
            dashboard_store.upsert_alert(row)
            # Journal side: assign ping number + create the editable entry row
            journal_store.assign_ping_number(row["dedup_key"], channel)
            journal_store.ensure_entry(row["dedup_key"], row)
            # Fail-graded setups → shadow-track them so the journal can show
            # how they would have performed. Isolated table; never hits real stats.
            if grade and grade.get("grade") == "Fail":
                journal_store.add_shadow_trade(row)
        except Exception as e:
            log.warning("dashboard/journal upsert failed [%s/%s]: %s", timeframe, channel, e)

        # Phase B: hand the setup to the execution engine. The engine is
        # best-effort — never blocks or breaks the alert path. It reads
        # engine_state.mode (kill switch) fresh on every call, applies
        # channel/grade gates + risk caps, and (if mode != 'off') submits an
        # order. All exceptions are caught inside engine.process_setup.
        engine = getattr(app.state, "engine", None)
        engine_result: Any = None
        if engine is not None:
            try:
                engine_result = await engine.process_setup(row)
            except Exception as e:
                log.warning("engine.process_setup raised [%s/%s]: %s", timeframe, channel, e)

        # If the engine REJECTED the alert at a pre-trade gate (no order
        # ever touched the exchange), close the journal_entries row so it
        # doesn't linger in Open Positions.
        #
        # IMPORTANT: ONLY auto-close on PreTradeRejection. An OrderResult
        # with status='error' or 'rejected' is unreliable — the engine's
        # cleanup path may report 'cancelled' even when HL didn't actually
        # ack the cancel (the limit could still be resting). Closing the
        # journal in that case would falsely mark a live HL order as
        # 'Closed' in the dashboard. Better to leave the journal open;
        # the reconciler reads exchange truth every 5s and will close
        # the journal when the actual order resolves.
        #
        # engine_result=None covers two cases that also don't close:
        #   1. Engine mode = off (paper-tracker behavior, let TradeMonitor watch)
        #   2. Engine raised an exception (already logged; don't compound)
        skip_reason: str | None = None
        if isinstance(engine_result, PreTradeRejection):
            skip_reason = f"Engine skipped: {engine_result.reason}"
        elif engine_result is None:
            # None is ambiguous: mode-off (no claim row → leave for the
            # paper tracker), a lost idempotency race (row owned by the
            # other in-flight call → leave alone), OR process_setup died
            # with an exception AFTER claiming (row says error:* and
            # nothing will ever stamp the journal → the BTC-ghost case:
            # same-second twins serialize through the order lock and the
            # loser can error out under state the winner just changed).
            # Only the error case gets stamped here.
            skip_reason = _engine_error_skip_reason(
                dashboard_store.get_execution(row["dedup_key"]))
        if skip_reason:
            try:
                journal_store.close_trade(
                    dedup_key=row["dedup_key"],
                    result=skip_reason[:100],
                    r_realized=0.0,
                    close_price=float(row.get("entry") or 0),
                )
            except Exception as e:
                log.warning("close journal on engine skip failed [%s/%s]: %s",
                             timeframe, channel, e)

    # Legacy TradingView /tv feed: paper-track it in its own isolated table for
    # the TV-vs-detector comparison view. It never touches real stats and (see
    # below) never posts to Discord — it's a silent background feed.
    elif alert.type == "FULL_SETUP" and source == "tv":
        try:
            row = alert_to_row(alert.model_dump(), timeframe, channel, grade, gated, source)
            row["level_type"] = alert.level_name
            journal_store.add_tv_trade(row)
        except Exception as e:
            log.warning("tv_trades record failed [%s/%s]: %s", timeframe, channel, e)

    # The /tv feed is silent — the Hyperliquid detector is the alert source;
    # /tv only feeds the comparison table, so it must not double the pings.
    # dedup_key of the row built in the FULL_SETUP block above. Used
    # below to map the Discord message to the alert so the reconciler
    # can post threaded outcome replies.
    discord_track_dedup_key: str | None = None
    if alert.type == "FULL_SETUP" and source != "tv" and not gated:
        try:
            discord_track_dedup_key = row["dedup_key"]  # type: ignore[name-defined]
        except (NameError, KeyError, TypeError):
            discord_track_dedup_key = None

    if source != "tv":
        payload = format_discord(alert, grade, gated, chart_png, timeframe, channel,
                                 live_price=live_price, entry_dist=entry_dist,
                                 entry_dist_pct=entry_dist_pct, unreachable=unreachable)
        try:
            posted = await send_discord(payload, chart_png, timeframe, channel)
            # Record the message metadata so the reconciler can post
            # threaded outcome replies (entry filled, TP hits, SL, close)
            # into the same channel with a jump-to link to the alert.
            # Strict channel only — loose is research-only and shouldn't
            # generate outcome pings.
            if (posted and channel == "strict"
                    and discord_track_dedup_key):
                try:
                    dashboard_store.record_discord_message(
                        alert_dedup_key=discord_track_dedup_key,
                        webhook_url=posted["webhook_url"],
                        message_id=posted["message_id"],
                        channel_id=posted.get("channel_id"),
                        guild_id=posted.get("guild_id"),
                    )
                except Exception as e:
                    log.warning("discord_messages record failed for %s: %s",
                                  discord_track_dedup_key, e)
        except Exception as e:
            log.error("Discord send failed [%s/%s/%s]: %s", timeframe, channel, source, e)

    return {"ok": True, "timeframe": timeframe, "channel": channel, "source": source,
            "grade": grade, "gated": gated}


# Strong references to in-flight fire-and-forget alert tasks. asyncio only
# holds weak refs to tasks, so a task with no other reference can be garbage
# collected mid-run. Keep them here until they finish.
_bg_tasks: set[asyncio.Task[Any]] = set()


def _track_bg_task(task: asyncio.Task[Any]) -> None:
    _bg_tasks.add(task)

    def _done(t: asyncio.Task[Any]) -> None:
        _bg_tasks.discard(t)
        if not t.cancelled():
            exc = t.exception()
            if exc is not None:
                log.error("Background alert task failed: %r", exc)

    task.add_done_callback(_done)


def _make_detector_callback(timeframe: str):
    async def _on_setup(ev: FullSetup, channel: Channel) -> None:
        alert = TVAlert(**ev.as_alert_dict())
        alert.fired_at = datetime.now(timezone.utc).isoformat()
        # Fire-and-forget: chart render + AI grading + Discord can take many
        # seconds; awaiting them inline blocks the WS close handler and the
        # next bar's detection. Dedup + cooldown are already recorded in the
        # detector before this callback runs, so duplicate alerts aren't a risk.
        _track_bg_task(
            asyncio.create_task(process_alert(alert, timeframe, channel, source="detector"))
        )
    return _on_setup


def _engine_error_skip_reason(executed_row: dict | None) -> str | None:
    """Skip-reason for the engine-returned-None case, from the alert's
    executed_setups row. Pure function (unit-tested).

    Returns a journal-stamp string ONLY when the row proves the engine
    claimed the alert and then terminally failed (result 'error:*').
    'pending' = another call is in flight; 'placed'/'rejected:*' = owned
    and handled elsewhere; no row = engine never claimed it (mode off /
    pre-claim exception) and the paper tracker owns the journal row."""
    if not executed_row:
        return None
    res = (executed_row.get("result") or "")
    if res.startswith("error:"):
        return f"Engine skipped: {res[:80]}"
    return None


async def _on_detector_rejection(rj: RejectedSetup) -> None:
    """Persist a detector-side rejection (geometry/risk/RR/staleness) to the
    rejected_alerts table so /journal can surface it.

    `ts` is wall-clock at persistence (when the rejection was logged).
    `bar_ts` is the source bar's timestamp from the candle stream — distinct
    from `ts` because backfill replays (detector startup processing hundreds
    of historical bars in seconds) write rejections with wall-clock=now but
    bar_ts pointing at the actual old bar. Audits that reconstruct context
    (dealing range, regime, etc.) need bar_ts to look up the correct candles."""
    try:
        journal_store.add_rejected({
            "ts": datetime.now(timezone.utc).isoformat(),
            "bar_ts": rj.time,
            "symbol": rj.symbol, "timeframe": rj.timeframe, "channel": rj.channel,
            "side": rj.side, "sweep_name": rj.sweep_name, "sweep_level": rj.sweep_level,
            "entry": rj.entry, "sl": rj.sl, "tp1": rj.tp1, "reason": rj.reason,
        })
    except Exception as e:
        log.warning("rejection persist failed: %s", e)


def _outage_gap_minutes(heartbeat_iso: str | None,
                          now: "datetime | None" = None) -> float | None:
    """Minutes since the reconciler's last recorded tick, or None when no
    heartbeat exists (first boot after this feature deploys — nothing to
    recover against). Pure function, unit-tested."""
    if not heartbeat_iso:
        return None
    try:
        hb = datetime.fromisoformat(heartbeat_iso.replace("Z", "+00:00"))
        if hb.tzinfo is None:
            hb = hb.replace(tzinfo=timezone.utc)
    except (ValueError, AttributeError):
        return None
    now = now or datetime.now(timezone.utc)
    return max(0.0, (now - hb).total_seconds() / 60.0)


OUTAGE_RECOVERY_MIN_GAP_MINUTES = float(
    os.environ.get("OUTAGE_RECOVERY_MIN_GAP_MINUTES", "10"))
OUTAGE_RECOVERY_ENABLED = (
    os.environ.get("OUTAGE_RECOVERY_ENABLED", "true").lower() == "true")


async def _run_outage_recovery(reconciler, gap_minutes: float) -> None:
    """Post-outage self-recovery. While the app is down, positions keep
    living on HL (brackets rest on the exchange) and some close with
    nobody watching; the DB wakes up still saying 'open'. This sweep
    replaces the manual runbook (⏩ Force Reconcile Tick → 🧹 Close
    Ghosts → 🔁 Recompute R from HL) that previously required an
    operator to notice the drift and press three buttons.

    Sequence (evidence-preferring order — exchange-truth R beats any
    manual/zeroed close):
      1. wait ~90s so the WS cache backfills and normal ticks resolve
         everything that still has fresh fill evidence
      2. one explicit reconcile pass
      3. close orphan journals (dashboard-open, HL-verifiably-flat)
      4. recompute R from HL closedPnl over the outage window
      5. audit row + Discord summary of what was repaired

    Every step is best-effort; a failure logs and continues — recovery
    must never take down the app it's recovering."""
    summary: dict[str, Any] = {"gap_minutes": round(gap_minutes, 1)}
    try:
        await asyncio.sleep(90)
        try:
            counters = await reconciler.reconcile_once()
            summary["reconcile"] = counters
        except Exception as e:
            summary["reconcile_error"] = str(e)
            log.exception("outage recovery: reconcile pass failed")
        try:
            orphans = await admin_close_orphan_journals(
                dry_run=False, max_age_minutes=10,
                actor_ip="outage_recovery")
            summary["orphans_closed"] = (orphans.get("closed_count")
                                          or orphans.get("would_close_count")
                                          or 0)
        except Exception as e:
            summary["orphans_error"] = str(e)
            log.exception("outage recovery: close_orphan_journals failed")
        try:
            lookback_days = max(2, min(14, int(gap_minutes / 1440) + 2))
            rres = await admin_reconcile_r_from_hl(
                days=lookback_days, dry_run=False,
                actor_ip="outage_recovery")
            summary["r_recomputed"] = rres.get("changed_count", 0)
        except Exception as e:
            summary["r_recompute_error"] = str(e)
            log.exception("outage recovery: reconcile_r_from_hl failed")

        log.warning("OUTAGE RECOVERY complete: %s", summary)
        try:
            dashboard_store.log_admin_action(
                "outage_recovery", actor_ip=None, details=summary)
        except Exception:
            log.exception("outage recovery: audit write failed")
        # Discord summary — plain content, strict channel (the operator's
        # main feed). Best-effort.
        try:
            url = os.environ.get("DISCORD_WEBHOOK_URL_STRICT", "")
            if url:
                rec = summary.get("reconcile", {}) or {}
                msg = (f"🛠 **Outage recovery ran** — app was down "
                       f"~{gap_minutes/60:.1f}h.\n"
                       f"Reconciled: {rec.get('closed', 0)} closed, "
                       f"{rec.get('phantoms', 0)} phantoms swept · "
                       f"Ghost journals closed: {summary.get('orphans_closed', 'n/a')} · "
                       f"R recomputed from HL: {summary.get('r_recomputed', 'n/a')}.\n"
                       f"Verify Open Positions matches HL; details in the audit log.")
                async with httpx.AsyncClient(timeout=8.0) as c:
                    await c.post(url, json={"content": msg})
        except Exception:
            log.exception("outage recovery: Discord summary failed")
    except asyncio.CancelledError:
        raise
    except Exception:
        log.exception("outage recovery: unexpected failure (app unaffected)")


# ----------------------------- lifespan / app -----------------------------
@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    runners: list[TimeframeRunner] = []
    tasks: list[asyncio.Task[None]] = []
    candle_cache: WSCandleCache | None = None

    # Self-heal any orphaned alerts (rows in `alerts` without a matching
    # `journal_entries` row) before serving traffic. Orphans arise from
    # backfill_from_jsonl and from transient errors mid-process_alert.
    try:
        repaired = journal_store.repair_missing_entries()
        if repaired:
            log.warning("Repaired %d orphaned alert(s) missing journal entries", repaired)
    except Exception as e:
        log.warning("repair_missing_entries failed on startup: %s", e)

    # Strip legacy /tv (TradingView) alerts from the validation dataset — they
    # are a parallel feed of the same setups and double-count / split symbols.
    try:
        purged = journal_store.purge_source("tv")
        if purged.get("alerts"):
            log.warning("Purged legacy /tv contamination: %s", purged)
    except Exception as e:
        log.warning("purge_source('tv') failed on startup: %s", e)

    # Build the WS cache BEFORE spawning runners so we can pass it in. Backfill
    # synchronously so the detector has full history available immediately,
    # then run() supervisor as a background task that handles reconnects.
    monitor: TradeMonitor | None = None
    if DETECTOR_ENABLED and WS_ENABLED:
        # Ensure 1m is in the channel set even if user disabled it via
        # ENABLED_TIMEFRAMES — the monitor needs minute-resolution OHLC to
        # detect intra-bar SL/TP touches accurately.
        cache_intervals = list(dict.fromkeys(ENABLED_TIMEFRAMES + ["1m"]))
        candle_cache = WSCandleCache(
            symbols=list(COINS.keys()),
            intervals=cache_intervals,
            max_bars=720,
        )
        try:
            await candle_cache.backfill(fetch_candles)
        except Exception as e:
            log.exception("WS cache backfill failed: %s — runners will rely on REST safety-net", e)
        # Build + attach the auto-monitor BEFORE cache.run() so the 1m
        # subscriptions are registered when the WS connects.
        monitor = TradeMonitor(store=journal_store, symbols=list(COINS.keys()))
        monitor.attach(candle_cache)
        tasks.append(asyncio.create_task(candle_cache.run()))
        log.info("Spawned WS candle cache supervisor (%d channels) + TradeMonitor",
                 len(cache_intervals) * len(COINS))
    app.state.candle_cache = candle_cache
    app.state.trade_monitor = monitor

    if DETECTOR_ENABLED:
        for tf in ENABLED_TIMEFRAMES:
            runner = TimeframeRunner(
                timeframe=tf,
                on_setup=_make_detector_callback(tf),
                state_dir=LOG_DIR,
                on_rejection=_on_detector_rejection,
                candle_cache=candle_cache,
            )
            runners.append(runner)
            tasks.append(asyncio.create_task(runner.run_loop()))
        mode = "WS-driven" if candle_cache else "REST polling"
        log.info("Spawned %d detector runners (%s) for timeframes %s",
                 len(runners), mode, ENABLED_TIMEFRAMES)
    else:
        log.info("Detector disabled by DETECTOR_ENABLED env")
    app.state.runners = runners

    # Daily AI summary task — generates once per UTC day, cached to SQLite.
    # Dashboard "Refresh" button bypasses the cache for on-demand updates.
    if anthropic_client:
        tasks.append(asyncio.create_task(daily_summary_loop(anthropic_client, dashboard_store)))
        tasks.append(asyncio.create_task(auto_lessons_loop(anthropic_client, journal_store)))
        log.info("Spawned daily AI summary + auto-lessons tasks")

    # Phase B: execution engine. Starts in whatever mode engine_state has on
    # disk (default 'off' for fresh deploys). The engine is best-effort —
    # if construction fails the alert pipeline continues without it.
    engine: ExecutionEngine | None = None
    try:
        engine = ExecutionEngine(
            dashboard_store, EngineConfig.from_env(),
            admin_secret=ADMIN_SECRET,
        )
        await engine.start()
        log.info("ExecutionEngine ready (mode=%s, network=%s, has_creds=%s)",
                 dashboard_store.get_engine_mode()["mode"],
                 engine.cfg.network, engine.cfg.has_credentials)
    except Exception as e:
        log.exception("ExecutionEngine failed to start: %s — trading disabled", e)
    app.state.engine = engine

    # Background task: push dashboard-set detector thresholds into the
    # detector module every 10s. Safe to run on every deploy (no-op when
    # the user hasn't overridden anything — the helper ignores None).
    async def _detector_threshold_refresh():
        from detector import (update_detector_thresholds,
                              update_detector_runtime_flags)
        while True:
            try:
                cfg = dashboard_store.get_engine_config()
                update_detector_thresholds(
                    min_risk_pct=cfg.get("min_risk_pct_of_entry"),
                    min_sl_pct=cfg.get("min_sl_pct_of_entry"),
                    min_rr_floor=cfg.get("min_rr_floor"),
                    sweep_age_caps=cfg.get("sweep_age_caps") or None,
                    sl_buffer_pct=cfg.get("sl_buffer_pct_beyond_sweep"),
                )
                update_detector_runtime_flags(
                    htf_regime_filter=cfg.get("htf_regime_filter"),
                    discount_premium_filter=cfg.get("discount_premium_filter"),
                    pdh_pdl_window_hours=cfg.get("pdh_pdl_window_hours"),
                    dp_zone_range_source=cfg.get("dp_zone_range_source"),
                )
            except Exception:
                log.exception("detector threshold refresh failed (continuing)")
            await asyncio.sleep(10.0)

    if DETECTOR_ENABLED:
        tasks.append(asyncio.create_task(_detector_threshold_refresh()))

    # Phase B3: reconciliation loop. Only spawn if there's a live HL client
    # to reconcile against — paper-only / no-creds deploys don't need it.
    # journal_store passed in so the reconciler can close the matching
    # journal entry when a live_order resolves (keeps the Open Positions
    # dashboard section in sync with exchange truth).
    reconciler: Reconciler | None = None
    if engine is not None and engine.client is not None:
        # client_resolver: bridges the reconciler to the engine's per-sub
        # HL client cache so each sub's open_orders / positions / cancels
        # go to the right exchange instance. Without this, sub-account
        # trades wouldn't reconcile.
        async def _resolve_client(sub_id: int | None):
            try:
                return engine._get_client_for_sub(sub_id)
            except Exception:
                log.exception("client_resolver: failed for sub_id=%s", sub_id)
                return None
        reconciler = Reconciler(
            dashboard_store, engine.client,
            poll_interval_s=30.0,
            journal_store=journal_store,
            default_timeout_multiplier=engine.cfg.unfilled_limit_timeout_multiplier,
            client_resolver=_resolve_client,
        )
        # Outage detection: read the heartbeat BEFORE the loop's first
        # tick overwrites it. If the app was down longer than the
        # threshold, spawn the self-recovery sweep (replaces the manual
        # three-button runbook).
        pre_heartbeat = None
        try:
            pre_heartbeat = dashboard_store.get_reconciler_heartbeat()
        except Exception:
            log.exception("outage detection: heartbeat read failed")
        tasks.append(asyncio.create_task(reconciler.run()))
        log.info("Reconciler spawned")
        gap = _outage_gap_minutes(pre_heartbeat)
        if (OUTAGE_RECOVERY_ENABLED and gap is not None
                and gap >= OUTAGE_RECOVERY_MIN_GAP_MINUTES):
            log.warning("Outage detected: reconciler silent for %.1f min "
                         "(threshold %.0f) — spawning recovery sweep",
                         gap, OUTAGE_RECOVERY_MIN_GAP_MINUTES)
            tasks.append(asyncio.create_task(
                _run_outage_recovery(reconciler, gap)))
    app.state.reconciler = reconciler

    # Auto-rebalance background task. Periodically re-distributes
    # transferable perp USDC across enabled sub-accounts so the
    # operator doesn't have to click ⚖️ Rebalance Subs manually
    # after every cluster of trades. Reads config fresh every loop
    # so live toggles take effect on the next tick without restart.
    #
    # Defaults if config knobs are unset:
    #   - interval: 12 hours
    #   - min delta: $50 (skip rebalance if max-min across pool < this)
    #   - refuse_if_positions: True
    # Disabled by default; operator opts in via /admin/engine/config
    # auto_rebalance_enabled=true.
    if engine is not None and engine.client is not None:
        async def _run_auto_rebalance_iteration(
                force_now: bool = False,
                dry_run_only: bool = False) -> dict[str, Any]:
            """One auto-rebalance iteration. Returns a structured
            decision dict describing what happened so the test endpoint
            can surface the exact state the background loop would see.

            Args:
                force_now: bypass the last_run_at throttle (test-only).
                dry_run_only: never apply, return the preview decision.
                    Useful for a "what would auto do right now?" probe.

            Returns dict keys:
                decision: "disabled" / "throttled" / "preview_failed" /
                          "no_transferables" / "spread_below_min" /
                          "applied" / "dry_run_preview"
                spread_usd: max-min across subs (when computable)
                min_delta_usd, interval_hours, refuse_if_positions: config
                applied: list (when applied)
                errors / warnings: lists
                next_eligible_at: when the loop would next run
            """
            cfg = dashboard_store.get_engine_config()
            enabled = bool(cfg.get("auto_rebalance_enabled"))
            interval_hours = cfg.get("auto_rebalance_interval_hours") or 12.0
            min_delta = cfg.get("auto_rebalance_min_delta_usd") or 50.0
            refuse_if_positions = cfg.get("auto_rebalance_refuse_if_positions")
            if refuse_if_positions is None:
                refuse_if_positions = True
            last_run = cfg.get("auto_rebalance_last_run_at")
            now = datetime.now(timezone.utc)
            base: dict[str, Any] = {
                "config": {
                    "enabled": enabled,
                    "interval_hours": interval_hours,
                    "min_delta_usd": min_delta,
                    "refuse_if_positions": refuse_if_positions,
                    "last_run_at": last_run,
                },
                "force_now": force_now,
                "dry_run_only": dry_run_only,
            }
            if not enabled and not force_now:
                return {**base, "decision": "disabled"}
            # Throttle (skipped when force_now=True)
            if not force_now and last_run:
                try:
                    lr = datetime.fromisoformat(
                        last_run.replace("Z", "+00:00"))
                    if lr.tzinfo is None:
                        lr = lr.replace(tzinfo=timezone.utc)
                    age_h = (now - lr).total_seconds() / 3600.0
                    if age_h < interval_hours:
                        return {**base, "decision": "throttled",
                                "hours_since_last_run": round(age_h, 2),
                                "next_eligible_in_hours":
                                    round(interval_hours - age_h, 2)}
                except (ValueError, AttributeError, TypeError):
                    pass
            # Preview: dry-run the rebalance to compute spread
            try:
                preview = await admin_rebalance_subs(
                    dry_run=True,
                    min_transfer_usd=0.25,
                    ignore_positions=not refuse_if_positions,
                    include_master=False,
                    actor_ip="auto-rebalance",
                )
            except HTTPException as e:
                return {**base, "decision": "preview_failed",
                        "error": f"HTTPException: {e.detail}"}
            except Exception as e:
                log.exception("auto_rebalance: preview failed")
                return {**base, "decision": "preview_failed",
                        "error": f"{type(e).__name__}: {e}"}
            if not isinstance(preview, dict) or not preview.get("ok"):
                # Likely refused (open positions). Mark last_run unless
                # we're force_now (test mode shouldn't pollute the
                # throttle).
                if not force_now:
                    dashboard_store.update_engine_config(
                        auto_rebalance_last_run_at=now.isoformat())
                return {**base, "decision": "preview_refused",
                        "preview_response": preview}
            snapshot = preview.get("snapshot") or []
            # Spread metric (May 2026): use account_value, not
            # transferable. transferable swings with locked-collateral
            # state (positions/orders), so a sub with a $30 order would
            # look "imbalanced" to the throttle even when its total
            # equity is on target. account_value is stable across the
            # order-resolution cycle, which is exactly the property the
            # min-delta throttle should be measuring.
            equity_values = [s.get("account_value") for s in snapshot
                              if s.get("name") != "master"
                              and s.get("account_value") is not None]
            # Fallback to transferable for legacy snapshots / probe-failed
            # responses where account_value isn't populated.
            if not equity_values:
                equity_values = [s.get("transferable", 0) or 0
                                  for s in snapshot
                                  if s.get("name") != "master"]
            if not equity_values:
                if not force_now:
                    dashboard_store.update_engine_config(
                        auto_rebalance_last_run_at=now.isoformat())
                return {**base, "decision": "no_transferables",
                        "preview": preview}
            spread = max(equity_values) - min(equity_values)
            base["spread_usd"] = round(spread, 2)
            base["target_per_account"] = preview.get("target_per_account")
            base["preview_snapshot"] = snapshot
            if spread < min_delta:
                if not force_now:
                    dashboard_store.update_engine_config(
                        auto_rebalance_last_run_at=now.isoformat())
                return {**base, "decision": "spread_below_min",
                        "would_skip_reason": (
                            f"spread ${spread:.2f} < min_delta "
                            f"${min_delta:.2f}")}
            if dry_run_only:
                # Preview-only mode: report what would apply, don't apply
                return {**base, "decision": "dry_run_preview",
                        "would_apply_transfers": preview.get("transfers"),
                        "note": ("If this were a real iteration, "
                                  "the rebalance would apply the "
                                  "transfers above.")}
            # Apply
            log.info(
                "auto_rebalance: spread $%.2f ≥ min_delta $%.2f "
                "— applying rebalance (force_now=%s)",
                spread, min_delta, force_now)
            try:
                result = await admin_rebalance_subs(
                    dry_run=False,
                    min_transfer_usd=0.25,
                    ignore_positions=not refuse_if_positions,
                    include_master=False,
                    actor_ip="auto-rebalance",
                )
                applied_count = sum(
                    1 for a in (result.get("applied") or [])
                    if a.get("applied"))
                n_errors = len(result.get("errors") or [])
                dashboard_store.log_admin_action(
                    "auto_rebalance_apply", actor_ip=None,
                    details={
                        "applied": applied_count,
                        "errors": n_errors,
                        "spread_before_usd": round(spread, 2),
                        "target": result.get("target_per_account"),
                        "force_now": force_now,
                    },
                )
            except Exception as e:
                log.exception("auto_rebalance: apply failed")
                if not force_now:
                    dashboard_store.update_engine_config(
                        auto_rebalance_last_run_at=now.isoformat())
                return {**base, "decision": "apply_failed",
                        "error": f"{type(e).__name__}: {e}"}
            if not force_now:
                dashboard_store.update_engine_config(
                    auto_rebalance_last_run_at=now.isoformat())
            return {**base, "decision": "applied",
                    "result": result,
                    "applied_count": applied_count,
                    "errors_count": n_errors}

        # Expose the helper on app.state so admin endpoints can call it.
        app.state.run_auto_rebalance_iteration = _run_auto_rebalance_iteration

        async def _auto_rebalance_loop():
            # Initial delay so first run doesn't fire during startup
            # noise (lets engine + reconciler settle, sub-clients
            # build, etc.).
            await asyncio.sleep(60.0)
            while True:
                try:
                    cfg = dashboard_store.get_engine_config()
                    if not bool(cfg.get("auto_rebalance_enabled")):
                        await asyncio.sleep(60.0)
                        continue
                    result = await _run_auto_rebalance_iteration(
                        force_now=False)
                    decision = result.get("decision")
                    # Sleep until next eligible window (throttle-aware).
                    # Cap to 1 hour so a config change (interval dropped
                    # from 24h → 1h) takes effect within an hour.
                    interval_hours = result.get("config", {}).get(
                        "interval_hours", 12.0)
                    if decision == "throttled":
                        next_in_h = result.get("next_eligible_in_hours") or 1.0
                        wait_s = max(60.0, min(next_in_h * 3600.0, 3600.0))
                    elif decision == "disabled":
                        wait_s = 60.0
                    else:
                        wait_s = min(interval_hours * 3600.0, 3600.0)
                    await asyncio.sleep(wait_s)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("auto_rebalance: loop iteration failed")
                    await asyncio.sleep(300.0)
        tasks.append(asyncio.create_task(_auto_rebalance_loop()))
        log.info("Auto-rebalance background task spawned (opt-in; "
                  "set auto_rebalance_enabled=true to activate)")

    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        for task in tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task


app = FastAPI(title="Liquidity Conceptives Alert Relay (multi-TF)", lifespan=lifespan)
app.include_router(make_router(dashboard_store, anthropic_client, TV_SECRET,
                                repair_journal=journal_store.repair_missing_entries))
app.include_router(make_journal_router(journal_store, TV_SECRET, anthropic_client))


@app.get("/")
async def root():
    runners: list[TimeframeRunner] = getattr(app.state, "runners", [])
    channel_status: dict[str, dict[str, Any]] = {}
    for tf in ENABLED_TIMEFRAMES:
        for ch in ("strict", "loose"):
            st = state_for(tf, ch)
            st.maybe_roll()
            channel_status[f"{tf}-{ch}"] = {
                "alerts_sent_today": st.alerts_sent,
                "muted": st.muted,
                "losses_today": st.losses,
                "discord_configured": bool(get_discord_url(tf, ch)),
                "max_alerts": MAX_ALERTS_PER_DAY_STRICT if ch == "strict" else None,
            }
    cache: WSCandleCache | None = getattr(app.state, "candle_cache", None)
    monitor: TradeMonitor | None = getattr(app.state, "trade_monitor", None)
    open_count = len(journal_store.list_open_trades()) if journal_store else 0
    return {
        "ok": True,
        "auto_grading": bool(anthropic_client),
        "anthropic_model": ANTHROPIC_MODEL if anthropic_client else None,
        "enabled_timeframes": ENABLED_TIMEFRAMES,
        "detector_enabled": DETECTOR_ENABLED,
        "ws_enabled": WS_ENABLED,
        "runners": [r.status() for r in runners],
        "channels": channel_status,
        "candle_cache": cache.status() if cache else None,
        "trade_monitor": ({**monitor.status(), "open_trades": open_count}
                           if monitor else {"enabled": False, "open_trades": open_count}),
        "persistence": _persistence_info(),
        "now_et": fmt_et(datetime.now(timezone.utc)),
    }


def _persistence_info() -> dict[str, Any]:
    """Heuristic check: is LOG_DIR likely backed by a persistent Railway Volume?

    On Railway, the container filesystem is wiped on every redeploy. Mounting
    a Volume at e.g. /data and setting LOG_DIR=/data is the canonical fix.
    We can't truly verify persistence from inside the container — but the
    default `./alert_logs` path is almost certainly ephemeral, and an
    absolute path under /data, /mnt, /var/lib, /srv is likely a mount.
    """
    log_dir_env = os.environ.get("LOG_DIR", "")
    resolved = str(LOG_DIR.resolve())
    likely_persistent = bool(log_dir_env) and resolved.startswith(("/data", "/mnt", "/var/lib", "/srv"))
    return {
        "log_dir": resolved,
        "log_dir_env": log_dir_env or "(unset — using default)",
        "likely_persistent": likely_persistent,
        "warning": (
            "LOG_DIR is not on a known persistent mount. SQLite and JSONL "
            "files will be WIPED on every redeploy. Mount a Railway Volume "
            "at /data and set LOG_DIR=/data to persist."
        ) if not likely_persistent else None,
        "db_size_bytes": (LOG_DIR / "dashboard.db").stat().st_size
            if (LOG_DIR / "dashboard.db").exists() else 0,
    }


# ----------------------------- admin: backup / restore -----------------------------
@app.get("/admin/backup")
async def admin_backup(actor_ip: str = Depends(require_admin)):
    """Download a snapshot zip of the SQLite DB + per-TF state files.

    Use this BEFORE every redeploy if you don't have a persistent volume.
    Restore via POST /admin/restore with the same zip.

    Auth: X-Admin-Secret header."""
    dashboard_store.log_admin_action("backup_download", actor_ip)
    import io, zipfile
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        # DB file (run a SQLite backup to a temp path to get a consistent
        # snapshot even if writers are active)
        import sqlite3, tempfile
        db_path = LOG_DIR / "dashboard.db"
        if db_path.exists():
            with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp:
                tmp_path = tmp.name
            src = sqlite3.connect(str(db_path))
            dst = sqlite3.connect(tmp_path)
            with dst:
                src.backup(dst)
            dst.close()
            src.close()
            zf.write(tmp_path, arcname="dashboard.db")
            Path(tmp_path).unlink(missing_ok=True)
        # Per-TF fired/cooldown state files
        for p in sorted(LOG_DIR.glob("fired_setups_*.json")):
            zf.write(p, arcname=p.name)
        for p in sorted(LOG_DIR.glob("cooldown_*.json")):
            zf.write(p, arcname=p.name)
        # Today's JSONL (recent log)
        today = now_et_date().isoformat()
        today_log = LOG_DIR / f"{today}.jsonl"
        if today_log.exists():
            zf.write(today_log, arcname=today_log.name)
    buf.seek(0)
    fname = f"backup_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.zip"
    return Response(
        content=buf.read(),
        media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="{fname}"'},
    )


@app.post("/admin/restore")
async def admin_restore(req: Request, actor_ip: str = Depends(require_admin)):
    """Restore a backup zip produced by /admin/backup. Overwrites the current
    DB and state files. Pass the zip as the raw request body.

    Auth: X-Admin-Secret header."""
    import io, zipfile
    body = await req.body()
    if not body:
        raise HTTPException(status_code=400, detail="empty body — POST the zip as raw bytes")
    try:
        zf = zipfile.ZipFile(io.BytesIO(body))
    except zipfile.BadZipFile:
        raise HTTPException(status_code=400, detail="body is not a valid zip")
    restored = []
    for name in zf.namelist():
        # Refuse anything that looks like a path-traversal attempt
        if name.startswith("/") or ".." in name:
            continue
        target = LOG_DIR / name
        target.parent.mkdir(exist_ok=True, parents=True)
        target.write_bytes(zf.read(name))
        restored.append(name)
    dashboard_store.log_admin_action(
        "backup_restore", actor_ip,
        details={"file_count": len(restored), "files": restored[:20]},
    )
    return {"ok": True, "restored": restored,
            "note": "Restart the service for in-memory state (cooldown, fired_setups) to reload."}


@app.post("/admin/reset")
async def admin_reset_data(
    actor_ip: str = Depends(require_admin),
    confirm: bool = Query(False, description="Set true to actually delete"),
    backup: bool = Query(True, description="Auto-backup DB before wiping"),
):
    """Wipe alerts, journal entries, rejected setups, trades, AI summaries, and
    the detector's fired-set / cooldown state files. Preserves lessons_learned
    (curated content) and the schema itself.

    Use ?confirm=false (default) for a dry-run that reports counts. Use
    ?confirm=true to actually delete. Backups go to LOG_DIR/backups/ unless
    backup=false.

    Auth: X-Admin-Secret header.
    """

    # Compute counts BEFORE deletion so we can return them in dry-run mode AND
    # in the final response.
    counts: dict[str, int] = {}
    state_files: list[str] = []
    try:
        with journal_store._conn() as c:
            for tbl in ("alerts", "journal_entries", "rejected_alerts",
                         "journal_ai_summary", "ai_summaries", "trades",
                         "live_orders", "executed_setups"):
                try:
                    counts[tbl] = c.execute(f"SELECT COUNT(*) AS n FROM {tbl}").fetchone()["n"]
                except Exception:
                    counts[tbl] = 0  # table may not exist (e.g. trades on fresh deploy)
            counts["lessons_learned_preserved"] = c.execute(
                "SELECT COUNT(*) AS n FROM lessons_learned"
            ).fetchone()["n"]
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"count query failed: {e}")

    # Surface a warning if HL still has live positions — the reset wipes
    # local metadata but NOT the exchange. Without this check, a reset
    # while positions are open silently orphans them from the dashboard.
    hl_positions_warning: str | None = None
    engine = getattr(app.state, "engine", None)
    if engine and engine.client:
        try:
            clients = await asyncio.wait_for(_fetch_engine_clients(engine), timeout=4.0)
            async def _count(c):
                try:
                    pp = await asyncio.wait_for(c.list_open_positions(), timeout=3.0)
                    return len(pp or [])
                except Exception:
                    return 0
            counts_per = await asyncio.gather(*(_count(c) for c in clients.values()))
            pos_total = sum(counts_per)
            if pos_total > 0:
                hl_positions_warning = (
                    f"⚠️ HL still has {pos_total} open position(s). Reset wipes "
                    f"local DB only — your positions stay on the exchange. After "
                    f"reset, POST /admin/import_hl_positions to re-import them so "
                    f"they appear in Open Positions again."
                )
        except Exception:
            pass

    # Detector state files
    for pattern in ("fired_setups_*.json", "cooldown_*.json"):
        for p in sorted(LOG_DIR.glob(pattern)):
            state_files.append(p.name)

    if not confirm:
        return {
            "ok": True, "dry_run": True,
            "would_delete": counts,
            "would_delete_files": state_files,
            "would_preserve": ["lessons_learned", "schema"],
            "hl_positions_warning": hl_positions_warning,
            "hint": "POST again with &confirm=true to execute. Backup is on by default.",
        }

    # Backup first
    backup_path: str | None = None
    if backup:
        try:
            import sqlite3, shutil
            backup_dir = LOG_DIR / "backups"
            backup_dir.mkdir(exist_ok=True)
            stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
            backup_path = str(backup_dir / f"dashboard_pre-reset_{stamp}.db")
            src = sqlite3.connect(str(LOG_DIR / "dashboard.db"))
            dst = sqlite3.connect(backup_path)
            with dst:
                src.backup(dst)
            dst.close()
            src.close()
            log.warning("Pre-reset backup written to %s", backup_path)
        except Exception as e:
            raise HTTPException(status_code=500, detail=f"backup failed (aborting reset): {e}")

    # Execute the wipe. Order matters only loosely (no FKs enforced),
    # but child-before-parent reads naturally.
    try:
        with journal_store._conn() as c:
            for tbl in ("live_orders", "executed_setups", "journal_entries",
                         "rejected_alerts", "journal_ai_summary",
                         "ai_summaries", "trades", "alerts"):
                try:
                    c.execute(f"DELETE FROM {tbl}")
                except Exception as e:
                    log.warning("Failed to clear %s: %s", tbl, e)
            # Reset autoincrement counters so new IDs start from 1
            try:
                c.execute("DELETE FROM sqlite_sequence WHERE name NOT IN ('lessons_learned')")
            except Exception:
                pass
    except Exception as e:
        raise HTTPException(status_code=500,
                            detail=f"wipe failed after backup at {backup_path}: {e}")

    # Clear detector state files
    files_deleted = []
    for pattern in ("fired_setups_*.json", "cooldown_*.json"):
        for p in sorted(LOG_DIR.glob(pattern)):
            try:
                p.unlink()
                files_deleted.append(p.name)
            except Exception as e:
                log.warning("Failed to delete %s: %s", p, e)

    # Reset in-memory detector state on each runner (fired set, cooldowns, counters)
    runners: list[TimeframeRunner] = getattr(app.state, "runners", [])
    for r in runners:
        r.fired.clear()
        try:
            r.cooldown._state.clear()  # type: ignore[attr-defined]
        except Exception:
            pass
        r.poll_count = 0
        r.suppressed_count = 0
        r.rejected_count = 0
        r.stale_count = 0
        r._first_run = True  # so next poll silently suppresses any old setups still in the WS cache history
    # Reset daily channel state too
    for st in _states.values():
        st.alerts_sent = 0
        st.losses = 0
        st.muted = False

    log.warning("ADMIN RESET executed by client. Deleted: %s. Backup: %s",
                counts, backup_path or "(skipped)")
    dashboard_store.log_admin_action(
        "admin_reset", actor_ip,
        details={
            "deleted_counts": counts,
            "deleted_files": files_deleted,
            "backup_path": backup_path,
            "runners_reset": len(runners),
        },
    )
    return {
        "ok": True, "dry_run": False,
        "deleted": counts,
        "deleted_files": files_deleted,
        "preserved": {"lessons_learned": counts.get("lessons_learned_preserved", 0)},
        "backup_path": backup_path,
        "runners_reset": len(runners),
        "hl_positions_warning": hl_positions_warning,
    }


@app.post("/loss")
async def report_loss(n: int = 1, timeframe: str = "5m", channel: Channel = "strict",
                      actor_ip: str = Depends(require_admin)):
    """Manual loss reporter. Specify the (timeframe, channel) you took a loss on.
    Defaults to 5m strict.

    Auth: X-Admin-Secret header. (Previously unauthed; gated in Phase A
    because this endpoint can mute alerts and — once the execution engine
    lands — will gate trading too.)"""
    st = state_for(timeframe, channel)
    st.maybe_roll()
    st.losses += n
    if st.losses >= MAX_LOSSES_PER_DAY:
        st.muted = True
    dashboard_store.log_admin_action(
        "loss_report", actor_ip,
        details={"n": n, "timeframe": timeframe, "channel": channel,
                 "losses_today": st.losses, "muted": st.muted},
    )
    return {"timeframe": timeframe, "channel": channel, "losses_today": st.losses, "muted": st.muted}


@app.post("/reset")
async def reset(timeframe: str | None = Query(None), channel: Channel | None = Query(None),
                actor_ip: str = Depends(require_admin)):
    """Reset daily counters. With no args resets everything.

    Auth: X-Admin-Secret header. (Previously unauthed.)"""
    keys = list(_states.keys())
    for (tf, ch) in keys:
        if (timeframe is None or tf == timeframe) and (channel is None or ch == channel):
            st = _states[(tf, ch)]
            st.alerts_sent = 0
            st.losses = 0
            st.muted = False
    dashboard_store.log_admin_action(
        "daily_counter_reset", actor_ip,
        details={"timeframe": timeframe, "channel": channel,
                 "states_reset": len([k for k in keys
                     if (timeframe is None or k[0] == timeframe)
                     and (channel is None or k[1] == channel)])},
    )
    return {"ok": True}


# ----------------------------- admin: execution engine kill switch -----------------
class EngineModeRequest(BaseModel):
    """Payload for POST /admin/engine."""
    mode: str  # "off" | "paper" | "live"


@app.get("/admin/engine")
async def admin_engine_get(actor_ip: str = Depends(require_admin)):
    """Current execution-engine mode + when/by-whom it last changed.

    Phase A: engine doesn't exist yet, so this is the kill switch in advance —
    a flag the future trading code will check before placing any order. Default
    is 'off'. Phase B will wire the engine to actually read this value.

    Auth: X-Admin-Secret header."""
    return {"ok": True, **dashboard_store.get_engine_mode()}


@app.post("/admin/engine")
async def admin_engine_set(body: EngineModeRequest,
                            actor_ip: str = Depends(require_admin)):
    """Atomically change the execution-engine mode. The mode is persisted to
    SQLite (engine_state table) and survives restarts. Trading code reads this
    value before every order; setting it to 'off' is the kill switch.

    When transitioning to 'off', also calls engine.cancel_all() so live orders
    are reaped within the same request rather than at the next reconciliation
    pass. Best-effort: a failed cancel doesn't reverse the mode change.

    Refuses to transition to 'live' if Hyperliquid credentials aren't
    configured — better to fail loudly here than at the first FULL_SETUP.

    Auth: X-Admin-Secret header."""
    before = dashboard_store.get_engine_mode()
    engine = getattr(app.state, "engine", None)

    # Refuse 'live' without creds (defense in depth — engine.process_setup
    # would also reject, but a clear 400 at the mode-change endpoint avoids
    # operator confusion of "I set live but it's not trading").
    if body.mode == "live":
        if engine is None or not engine.cfg.has_credentials:
            dashboard_store.log_admin_action(
                "engine_mode_change", actor_ip,
                details={"requested": body.mode, "before": before["mode"]},
                result="rejected: HL credentials missing",
            )
            raise HTTPException(
                status_code=400,
                detail="cannot enter live mode: HYPERLIQUID_ACCOUNT_ADDRESS and "
                       "HYPERLIQUID_AGENT_KEY must be set on the deploy",
            )

    try:
        after = dashboard_store.set_engine_mode(body.mode, actor_ip)
    except ValueError as e:
        dashboard_store.log_admin_action(
            "engine_mode_change", actor_ip,
            details={"requested": body.mode, "before": before["mode"]},
            result=f"rejected: {e}",
        )
        raise HTTPException(status_code=400, detail=str(e))

    cancel_count = 0
    if body.mode == "off" and before["mode"] != "off" and engine is not None:
        try:
            cancel_count = await engine.cancel_all()
        except Exception as e:
            log.exception("kill-switch cancel_all failed: %s", e)

    dashboard_store.log_admin_action(
        "engine_mode_change", actor_ip,
        details={"before": before["mode"], "after": after["mode"],
                 "cancelled_orders": cancel_count},
    )
    log.warning("ENGINE MODE: %s -> %s (by %s, cancelled %d)",
                before["mode"], after["mode"], actor_ip, cancel_count)
    return {"ok": True, "before": before, "after": after,
            "cancelled_orders": cancel_count}


@app.get("/admin/audit")
async def admin_audit(limit: int = Query(100, ge=1, le=1000),
                      actor_ip: str = Depends(require_admin)):
    """Recent admin-action audit log. Append-only.

    Auth: X-Admin-Secret header."""
    return {"ok": True, "audit": dashboard_store.list_admin_audit(limit=limit)}


def _compute_config_eras(audit_rows: list[dict],
                          merge_minutes: float = 15.0) -> list[dict]:
    """Turn admin-audit rows into strategy 'eras' — one boundary per real
    settings change. Pure function (unit-testable).

    Boundaries come from:
      - engine_config_update rows: diff of details.before vs details.after,
        key by key. Rows whose before == after (form saved with no change)
        are NOT boundaries.
      - engine_mode_change rows (result='ok'): mode flip (off/paper/live)
        changes what trades exist, so it starts an era too.

    Consecutive boundaries within `merge_minutes` collapse into one era
    (operator saving the form three times while dialing in = one change
    session, not three one-minute eras). Later values win per key; the
    'from' of the first change in the burst is kept so the merged diff
    reads as first→last.

    Returns eras ASCENDING by ts: [{ts, changes: {key: {from, to}}}]."""
    boundaries: list[dict] = []
    for row in sorted(audit_rows, key=lambda r: r.get("ts") or ""):
        action = row.get("action")
        if (row.get("result") or "ok") != "ok":
            continue
        try:
            details = json.loads(row.get("details") or "{}")
        except (json.JSONDecodeError, TypeError):
            continue
        changes: dict[str, dict] = {}
        if action == "engine_config_update":
            before = details.get("before") or {}
            after = details.get("after") or {}
            if not isinstance(before, dict) or not isinstance(after, dict):
                continue
            for k in set(before) | set(after):
                if before.get(k) != after.get(k):
                    changes[k] = {"from": before.get(k), "to": after.get(k)}
        elif action == "engine_mode_change":
            b, a = details.get("before"), details.get("after")
            if a is not None and b != a:
                changes["mode"] = {"from": b, "to": a}
        if not changes:
            continue
        boundaries.append({"ts": row.get("ts"), "changes": changes})

    # Merge bursts: boundary joins the previous era if within merge window.
    merged: list[dict] = []
    for b in boundaries:
        if merged:
            try:
                prev_dt = datetime.fromisoformat(
                    merged[-1]["ts"].replace("Z", "+00:00"))
                cur_dt = datetime.fromisoformat(
                    b["ts"].replace("Z", "+00:00"))
                gap_min = (cur_dt - prev_dt).total_seconds() / 60.0
            except (ValueError, AttributeError):
                gap_min = merge_minutes + 1
            if gap_min <= merge_minutes:
                for k, ch in b["changes"].items():
                    if k in merged[-1]["changes"]:
                        # keep the original 'from', take the newest 'to'
                        merged[-1]["changes"][k]["to"] = ch["to"]
                        # A→B→A inside one burst = no net change
                        if (merged[-1]["changes"][k]["from"]
                                == merged[-1]["changes"][k]["to"]):
                            del merged[-1]["changes"][k]
                    else:
                        merged[-1]["changes"][k] = ch
                continue
        merged.append({"ts": b["ts"], "changes": dict(b["changes"])})
    return [m for m in merged if m["changes"]]


def _summarize_agent_key(signer: str | None, agents: list,
                          now_ms: int, warn_days: float = 14.0) -> dict:
    """Pure helper: match a signing address against an HL extraAgents
    list. HL PRUNES expired agents from the list, so a signer that is
    absent has expired or was never approved — either way, every order
    it signs fails with 'User or API Wallet ... does not exist.'"""
    if not signer:
        return {"status": "no_key_configured", "days_left": None,
                "valid_until": None}
    want = signer.lower()
    for a in agents or []:
        if str((a or {}).get("address") or "").lower() != want:
            continue
        vu = (a or {}).get("validUntil")
        try:
            vu_ms = int(vu)
        except (TypeError, ValueError):
            return {"status": "approved_no_expiry", "days_left": None,
                    "valid_until": None, "agent_name": a.get("name")}
        days = (vu_ms - now_ms) / 86_400_000
        status = ("EXPIRED" if days <= 0
                  else "EXPIRES_SOON" if days < warn_days
                  else "valid")
        return {"status": status, "days_left": round(days, 1),
                "valid_until": datetime.fromtimestamp(
                    vu_ms / 1000, timezone.utc).isoformat(),
                "agent_name": a.get("name")}
    return {"status": "NOT_APPROVED_OR_EXPIRED", "days_left": None,
            "valid_until": None}


def _check_sub_address(stored: str, hl_sub_names: dict[str, str] | None) -> str:
    """Pure helper: is a Slot's stored address one of the master's real
    HL sub-accounts? hl_sub_names maps lowercase address -> HL name, or
    is None when the HL query failed (then we can't say)."""
    if not stored:
        return "MISSING"
    if hl_sub_names is None:
        return "unverified"
    return "ok" if stored.lower() in hl_sub_names else "NOT_A_SUBACCOUNT"


@app.get("/admin/agent_key_status")
async def admin_agent_key_status(actor_ip: str = Depends(require_admin)):
    """Agent (API wallet) key health for the master + every enabled sub.

    HL agent keys are approved for AT MOST 180 days. When one expires,
    every order signed with it dies at signature validation with
    {'status': 'err', 'response': 'User or API Wallet ... does not
    exist.'} — info reads keep working, so the dashboard looks healthy
    while placements silently fail. This endpoint derives each client's
    signing address from its configured private key, queries HL's
    extraAgents list for the account (and the master's list as a
    fallback, since master-approved agents may sign for subaccounts),
    and reports per-account validity + days left. Read-only."""
    engine = getattr(app.state, "engine", None)
    if engine is None or engine.client is None:
        raise HTTPException(503, "engine not initialized (mode off or no credentials)")
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    accounts: list[tuple[str, int | None, Any]] = [("master", None, engine.client)]
    for sub in dashboard_store.list_sub_accounts(only_enabled=True):
        sid = int(sub["id"])
        accounts.append((str(sub["name"]), sid, engine._get_client_for_sub(sid)))
    master_agents = await engine.client.list_approved_agents()
    hl_subs = await engine.client.list_hl_sub_accounts()
    hl_sub_names: dict[str, str] = {}
    if hl_subs is not None:
        for hs in hl_subs:
            a = str((hs or {}).get("subAccountUser") or "").lower()
            if a:
                hl_sub_names[a] = str((hs or {}).get("name") or "")
    sub_rows = {int(s_["id"]): s_ for s_ in
                dashboard_store.list_sub_accounts(only_enabled=True)}
    results = []
    for name, sid, client in accounts:
        row: dict[str, Any] = {"account": name, "sub_account_id": sid}
        if sid is not None:
            stored = str((sub_rows.get(sid) or {}).get("address") or "")
            row["address"] = stored
            row["address_check"] = _check_sub_address(
                stored, hl_sub_names if hl_subs is not None else None)
            row["hl_name"] = hl_sub_names.get(stored.lower())
            if client is engine.client:
                # The engine could not build this sub's own client and
                # handed back the MASTER client: trades meant for this
                # sub would land on the master account.
                row["status"] = "FELL_BACK_TO_MASTER"
                results.append(row)
                continue
        if client is None:
            row["status"] = "no_client"
            results.append(row)
            continue
        signer = client.signer_address()
        row["signer"] = signer
        if (sid is not None and signer
                and str(row.get("address") or "").lower() == signer.lower()):
            row["address_check"] = "ADDRESS_IS_AGENT_WALLET"
        own = (master_agents if client is engine.client
               else await client.list_approved_agents())
        info = _summarize_agent_key(signer, own, now_ms)
        if (info["status"] == "NOT_APPROVED_OR_EXPIRED"
                and client is not engine.client):
            fallback = _summarize_agent_key(signer, master_agents, now_ms)
            if fallback["status"] not in ("NOT_APPROVED_OR_EXPIRED",
                                           "no_key_configured"):
                info = {**fallback, "approved_on": "master"}
        row.update(info)
        results.append(row)
    dead = [r for r in results if r.get("status") in
            ("EXPIRED", "NOT_APPROVED_OR_EXPIRED", "no_key_configured",
             "no_client", "FELL_BACK_TO_MASTER")]
    soon = [r for r in results if r.get("status") == "EXPIRES_SOON"]
    bad_addr = [r for r in results if r.get("address_check") in
                ("NOT_A_SUBACCOUNT", "ADDRESS_IS_AGENT_WALLET")]
    if bad_addr:
        names = ", ".join(str(r["account"]) for r in bad_addr)
        verdict = (f"❌ {len(bad_addr)} sub-account(s) have the WRONG address "
                   f"stored ({names}) — not one of your Hyperliquid "
                   "sub-accounts. Orders routed there cannot trade the real "
                   "sub. Fix: Sub-accounts → Edit each → set Address to the "
                   "sub's own address (Hyperliquid → Sub-Accounts page), NOT "
                   "the API wallet address. Leave the key field blank to keep "
                   "the new key.")
        if dead:
            verdict += f" Also: {len(dead)} account(s) cannot sign."
    elif dead:
        names = ", ".join(str(r["account"]) for r in dead)
        verdict = (f"❌ {len(dead)} account(s) cannot sign orders ({names}) — "
                   "agent key expired, revoked, or never approved. Every order "
                   "on them fails with 'User or API Wallet does not exist'. "
                   "Fix: Hyperliquid app → API → generate + approve a NEW agent "
                   "wallet for each (max 180 days), then paste the new private "
                   "key into the dashboard Sub-accounts form (for subs) or "
                   "update HYPERLIQUID_AGENT_KEY on Railway + redeploy (master).")
    elif soon:
        names = ", ".join(f"{r['account']} ({r['days_left']}d)" for r in soon)
        verdict = (f"⚠️ agent keys expiring soon: {names}. Rotate before they "
                   "lapse — expired keys fail every order until replaced.")
    else:
        verdict = "✅ all signers approved and not near expiry."
    return {"ok": True, "verdict": verdict, "warn_days": 14,
            "accounts": results}


@app.get("/admin/top_volume_coins")
async def admin_top_volume_coins(limit: int = Query(15, ge=5, le=50),
                                   actor_ip: str = Depends(require_admin)):
    """Live HL perp universe ranked by 24h notional volume, with each
    coin's protocol leverage cap and whether it's in the traded set.

    The traded universe is env-driven (TRADED_COINS on Railway — comma-
    separated coin names; restart applies). This endpoint is the ground
    truth for choosing that list: volume leadership outside the top ~6
    rotates weekly, so check before editing."""
    payload = {"type": "metaAndAssetCtxs"}
    try:
        async with httpx.AsyncClient(timeout=15) as c:
            r = await c.post("https://api.hyperliquid.xyz/info", json=payload)
            r.raise_for_status()
            meta, ctxs = r.json()
    except Exception as e:
        return {"ok": False, "error": f"HL meta fetch failed: {e}"}

    ranked = []
    for asset, ctx in zip(meta.get("universe", []), ctxs):
        if asset.get("isDelisted"):
            continue
        try:
            vlm = float(ctx.get("dayNtlVlm", 0) or 0)
        except (TypeError, ValueError):
            vlm = 0.0
        ranked.append({
            "coin": asset.get("name"),
            "day_notional_volume_usd": round(vlm),
            "max_leverage": asset.get("maxLeverage"),
            "enabled": asset.get("name") in COINS,
        })
    ranked.sort(key=lambda r: -r["day_notional_volume_usd"])
    top = ranked[:limit]
    enabled_missing_rank = [c for c in COINS
                            if c not in {r["coin"] for r in top}]
    return {
        "ok": True,
        "traded_coins": sorted(COINS),
        "top_by_volume": top,
        "enabled_but_below_topN": enabled_missing_rank,
        "note": ("To change the traded set: set TRADED_COINS on Railway "
                 "(comma-separated coin names, e.g. 'BTC,ETH,SOL,HYPE') "
                 "and redeploy. k-prefixed assets (kPEPE …) are not "
                 "supported — case-sensitive symbol paths."),
    }


@app.get("/admin/config_eras")
async def admin_config_eras(days: int = Query(30, ge=1, le=180),
                             actor_ip: str = Depends(require_admin)):
    """Strategy performance per settings era. Every real config/mode change
    (from the admin audit) starts a new era; each era reports the closed
    trades whose ALERTS were born under those settings (attribution by
    alert ts, not close ts — the config that created the trade owns its
    outcome, even if it closed after the next change).

    This answers 'I changed a few knobs and now I don't know how each
    variant performed' — the era list IS the experiment log."""
    since = datetime.now(timezone.utc) - timedelta(days=days)
    since_iso = since.isoformat()

    audit_rows = [r for r in dashboard_store.list_admin_audit(limit=1000)
                  if (r.get("ts") or "") >= since_iso]
    eras = _compute_config_eras(audit_rows)

    # Baseline era: window start → first change (or now if no changes).
    spans: list[dict] = []
    prev_ts = since_iso
    prev_changes: dict | None = None  # baseline has no diff
    for era in eras:
        spans.append({"start": prev_ts, "end": era["ts"],
                      "changes": prev_changes})
        prev_ts = era["ts"]
        prev_changes = era["changes"]
    spans.append({"start": prev_ts, "end": None, "changes": prev_changes})

    now_iso = datetime.now(timezone.utc).isoformat()
    out = []
    for span in spans:
        stats = dashboard_store.era_stats(span["start"], span["end"])
        end_iso = span["end"] or now_iso
        try:
            dur_h = (datetime.fromisoformat(end_iso.replace("Z", "+00:00"))
                     - datetime.fromisoformat(
                         span["start"].replace("Z", "+00:00"))
                     ).total_seconds() / 3600.0
        except (ValueError, AttributeError):
            dur_h = None
        out.append({
            "start": span["start"],
            "end": span["end"],  # null = current era
            "duration_hours": round(dur_h, 1) if dur_h is not None else None,
            "changes": span["changes"],  # null = baseline (window start)
            "stats": stats,
        })
    out.reverse()  # newest era first for display
    return {"ok": True, "window_days": days, "era_count": len(out),
            "eras": out,
            "note": ("Stats attribute trades to the era whose settings "
                     "CREATED them (alert ts), so a trade that closes "
                     "after a knob change still counts toward the era "
                     "it was born in. 'changes: null' = baseline era "
                     "(settings state at window start).")}


class EngineConfigRequest(BaseModel):
    """Payload for POST /admin/engine/config. All fields optional; pass only
    what you want to change. Pass [] to clear list fields (disables that
    gate / reverts to env default). For numeric fields: 0 = clear back to
    env default OR 'unlimited' for the count caps. Detector threshold
    fields (min_risk_pct_of_entry, min_sl_pct_of_entry, min_rr_floor) take
    fractional values (0.0008 = 0.08%)."""
    allowed_strategies: list[str] | None = None
    risk_pct_per_trade: float | None = None
    max_position_usd: float | None = None
    min_account_equity_usd: float | None = None
    max_concurrent_positions: int | None = None
    max_trades_per_day: int | None = None
    allowed_grades: list[str] | None = None
    min_risk_pct_of_entry: float | None = None
    min_sl_pct_of_entry: float | None = None
    min_rr_floor: float | None = None
    max_entry_slippage_r: float | None = None
    unfilled_limit_timeout_multiplier: float | None = None
    default_leverage: int | None = None
    sweep_age_caps: dict[str, int] | None = None
    sl_buffer_pct_beyond_sweep: float | None = None
    allowed_side: str | None = None
    htf_regime_filter: bool | None = None
    discount_premium_filter: bool | None = None
    pdh_pdl_window_hours: float | None = None
    max_entry_dist_r: float | None = None
    min_deviation_pct: float | None = None
    auto_rebalance_enabled: bool | None = None
    auto_rebalance_interval_hours: float | None = None
    auto_rebalance_min_delta_usd: float | None = None
    auto_rebalance_refuse_if_positions: bool | None = None
    be_trail_at_1r: bool | None = None
    correlated_entry_window_minutes: float | None = None
    dp_zone_range_source: str | None = None
    profit_lock_trigger_r: float | None = None
    profit_lock_level_r: float | None = None
    correlated_entry_scope: str | None = None
    blocked_level_types: list[str] | None = None
    maker_tps: bool | None = None
    bracket_heal: bool | None = None
    allowed_sessions: list[str] | None = None


@app.get("/admin/engine/config")
async def admin_engine_config_get(actor_ip: str = Depends(require_admin)):
    """Current live-tunable engine config. Falls back to env defaults where
    not overridden. The dashboard reads this to populate the strategy
    checkboxes + risk inputs."""
    engine = getattr(app.state, "engine", None)
    live = dashboard_store.get_engine_config()
    env_defaults: dict[str, Any] = {}
    if engine is not None:
        from detector import current_detector_thresholds
        det = current_detector_thresholds()
        env_defaults = {
            "risk_pct_per_trade": engine.cfg.risk_pct_per_trade,
            "max_position_usd": engine.cfg.max_position_usd,
            "min_account_equity_usd": engine.cfg.min_account_equity_usd,
            "max_concurrent_positions": engine.cfg.max_concurrent_positions,
            "max_trades_per_day": engine.cfg.max_trades_per_day,
            "allowed_channels": list(engine.cfg.allowed_channels),
            "allowed_grades": list(engine.cfg.allowed_grades),
            "min_risk_pct_of_entry": det["min_risk_pct_of_entry"],
            "min_sl_pct_of_entry": det["min_sl_pct_of_entry"],
            "min_rr_floor": det["min_rr_floor"],
            "sl_buffer_pct_beyond_sweep": det.get("sl_buffer_pct_beyond_sweep"),
            "max_entry_slippage_r": engine.cfg.max_entry_slippage_r,
            "unfilled_limit_timeout_multiplier": engine.cfg.unfilled_limit_timeout_multiplier,
            "default_leverage": engine.cfg.default_leverage,
            "max_entry_dist_r": MAX_ENTRY_DIST_R,
            "min_deviation_pct": MIN_DEVIATION_PCT,
        }
    return {
        "ok": True,
        "live": live,
        "env_defaults": env_defaults,
        "available_timeframes": list(TIMEFRAMES),
    }


@app.post("/admin/engine/config")
async def admin_engine_config_set(body: EngineConfigRequest,
                                    actor_ip: str = Depends(require_admin)):
    """Update live engine config. Audited; takes effect on the next setup
    (engine re-reads on every process_setup call)."""
    try:
        before = dashboard_store.get_engine_config()
        after = dashboard_store.update_engine_config(
            allowed_strategies=body.allowed_strategies,
            risk_pct_per_trade=body.risk_pct_per_trade,
            max_position_usd=body.max_position_usd,
            min_account_equity_usd=body.min_account_equity_usd,
            max_concurrent_positions=body.max_concurrent_positions,
            max_trades_per_day=body.max_trades_per_day,
            allowed_grades=body.allowed_grades,
            min_risk_pct_of_entry=body.min_risk_pct_of_entry,
            min_sl_pct_of_entry=body.min_sl_pct_of_entry,
            min_rr_floor=body.min_rr_floor,
            max_entry_slippage_r=body.max_entry_slippage_r,
            unfilled_limit_timeout_multiplier=body.unfilled_limit_timeout_multiplier,
            default_leverage=body.default_leverage,
            sweep_age_caps=body.sweep_age_caps,
            sl_buffer_pct_beyond_sweep=body.sl_buffer_pct_beyond_sweep,
            allowed_side=body.allowed_side,
            htf_regime_filter=body.htf_regime_filter,
            discount_premium_filter=body.discount_premium_filter,
            pdh_pdl_window_hours=body.pdh_pdl_window_hours,
            max_entry_dist_r=body.max_entry_dist_r,
            min_deviation_pct=body.min_deviation_pct,
            auto_rebalance_enabled=body.auto_rebalance_enabled,
            auto_rebalance_interval_hours=body.auto_rebalance_interval_hours,
            auto_rebalance_min_delta_usd=body.auto_rebalance_min_delta_usd,
            auto_rebalance_refuse_if_positions=body.auto_rebalance_refuse_if_positions,
            be_trail_at_1r=body.be_trail_at_1r,
            correlated_entry_window_minutes=body.correlated_entry_window_minutes,
            dp_zone_range_source=body.dp_zone_range_source,
            profit_lock_trigger_r=body.profit_lock_trigger_r,
            profit_lock_level_r=body.profit_lock_level_r,
            correlated_entry_scope=body.correlated_entry_scope,
            blocked_level_types=body.blocked_level_types,
            maker_tps=body.maker_tps,
            bracket_heal=body.bracket_heal,
            allowed_sessions=body.allowed_sessions,
        )
        # Push the new methodology gates to the live detector globals
        # so changes take effect on the next poll (no restart needed).
        if (body.htf_regime_filter is not None
                or body.discount_premium_filter is not None
                or body.pdh_pdl_window_hours is not None
                or body.dp_zone_range_source is not None):
            try:
                from detector import update_detector_runtime_flags
                update_detector_runtime_flags(
                    htf_regime_filter=body.htf_regime_filter,
                    discount_premium_filter=body.discount_premium_filter,
                    pdh_pdl_window_hours=body.pdh_pdl_window_hours,
                    dp_zone_range_source=body.dp_zone_range_source,
                )
            except Exception:
                log.exception("immediate methodology-gate apply failed")
        # Apply sweep age cap changes immediately to the live detector
        # globals so the next poll uses the new caps without waiting for
        # the 10s refresh loop.
        if body.sweep_age_caps is not None:
            try:
                from detector import update_detector_thresholds
                update_detector_thresholds(sweep_age_caps=body.sweep_age_caps or None)
            except Exception:
                log.exception("immediate sweep_age_caps apply failed")
        # Push immediately into the detector module so the change takes
        # effect on the next scan — don't wait for the 10s refresh tick.
        try:
            from detector import update_detector_thresholds
            update_detector_thresholds(
                min_risk_pct=after.get("min_risk_pct_of_entry"),
                min_sl_pct=after.get("min_sl_pct_of_entry"),
                min_rr_floor=after.get("min_rr_floor"),
                sl_buffer_pct=after.get("sl_buffer_pct_beyond_sweep"),
            )
        except Exception as e:
            log.warning("detector threshold push failed (will retry via background loop): %s", e)
    except ValueError as e:
        dashboard_store.log_admin_action(
            "engine_config_update", actor_ip,
            details={"requested": body.model_dump(exclude_none=True)},
            result=f"rejected: {e}",
        )
        raise HTTPException(status_code=400, detail=str(e))
    dashboard_store.log_admin_action(
        "engine_config_update", actor_ip,
        details={"before": before, "after": after},
    )
    log.warning("ENGINE CONFIG: %s -> %s (by %s)", before, after, actor_ip)
    return {"ok": True, "before": before, "after": after}


@app.get("/admin/detector_activity")
async def admin_detector_activity(hours: int = Query(24, ge=0, le=168),
                                    minutes: int = Query(0, ge=0, le=1440),
                                    actor_ip: str = Depends(require_admin)):
    """Per-timeframe detector activity report for the last N hours+minutes.
    Use `minutes` for sub-hour granularity (e.g., minutes=15 to see only
    the last 15 minutes of activity). When both set, the totals add
    (hours=1&minutes=30 = last 90 min).

    Shows each runner's runtime state plus how many alerts vs near-misses
    it has produced — useful for proving the detector is actively scanning
    when the alert feed has gone quiet.

    'Alerts' = FULL_SETUPs that passed every detector gate (sweep + timing
    + dev + reclaim + FVG + RR) and made it to Discord.

    'Rejections' = setups where one of those gates failed (e.g., sweep
    found but no reclaim, FVG never formed, RR too low). These never
    fire Discord but DO confirm the detector is scanning live data.

    Auth: X-Admin-Secret header."""
    total_minutes = hours * 60 + minutes
    if total_minutes < 1:
        total_minutes = 60  # default 1h if both zero
    since_iso = (datetime.now(timezone.utc)
                 - timedelta(minutes=total_minutes)).isoformat()
    runners = getattr(app.state, "runners", [])

    # Pull recent rejections from journal store (TradeMonitor + detector both
    # write here)
    rej_by_tf: dict[str, dict[str, int]] = {}
    try:
        with journal_store._conn() as c:
            rows = c.execute(
                "SELECT timeframe, reason, COUNT(*) AS n FROM rejected_alerts "
                "WHERE ts >= ? GROUP BY timeframe, reason", [since_iso],
            ).fetchall()
            for r in rows:
                tf = r["timeframe"] or "?"
                rej_by_tf.setdefault(tf, {})[r["reason"] or "(unknown)"] = r["n"]
    except Exception as e:
        log.warning("detector_activity: rejection query failed: %s", e)

    # Pull recent alerts from dashboard store
    alerts_by_tf: dict[str, int] = {}
    try:
        with dashboard_store._conn() as c:
            rows = c.execute(
                "SELECT timeframe, COUNT(*) AS n FROM alerts WHERE ts >= ? "
                "GROUP BY timeframe", [since_iso],
            ).fetchall()
            for r in rows:
                alerts_by_tf[r["timeframe"] or "?"] = r["n"]
    except Exception as e:
        log.warning("detector_activity: alerts query failed: %s", e)

    # Per-TF deltas: compare the runners' current cumulative counters
    # against a snapshot persisted at the last detector_activity call.
    # Lets the operator see if the upstream pipeline is actually MOVING
    # (sweeps/reclaims/FVGs accumulating in real time) — not just the
    # lifetime totals. Without this, "lifetime: 49969 sweeps" looks the
    # same whether the detector saw 1000 sweeps today or 0 today.
    snap_path = LOG_DIR / ".detector_pulse_snapshot.json"
    prior_snap: dict[str, Any] = {}
    snap_age_seconds: float | None = None
    try:
        if snap_path.exists():
            prior_snap = json.loads(snap_path.read_text())
            try:
                snap_ts = datetime.fromisoformat(
                    prior_snap.get("ts", "").replace("Z", "+00:00"))
                snap_age_seconds = (datetime.now(timezone.utc) - snap_ts).total_seconds()
            except Exception:
                snap_age_seconds = None
    except Exception:
        log.warning("detector_activity: prior snapshot unreadable", exc_info=True)
    prior_by_tf = {r.get("timeframe"): r for r in prior_snap.get("per_tf", [])}

    per_tf: list[dict[str, Any]] = []
    current_snapshot_runners: list[dict[str, Any]] = []
    for runner in runners:
        tf = runner.timeframe
        rejections = rej_by_tf.get(tf, {})
        # Per-runner runtime state: who's actually polling vs zombie.
        stat = runner.status() if hasattr(runner, "status") else {}
        last_poll = stat.get("last_poll")
        if last_poll:
            try:
                lp = datetime.fromisoformat(last_poll.replace("Z", "+00:00"))
                if lp.tzinfo is None:
                    lp = lp.replace(tzinfo=timezone.utc)
                last_poll_age_seconds = (datetime.now(timezone.utc) - lp).total_seconds()
            except Exception:
                last_poll_age_seconds = None
        else:
            last_poll_age_seconds = None

        # Delta vs prior snapshot
        prior = prior_by_tf.get(tf, {})
        stage_now = stat.get("stage_stats") or {}
        stage_prior = prior.get("stage_stats") or {}
        stage_delta = {k: int(stage_now.get(k, 0)) - int(stage_prior.get(k, 0))
                       for k in set(stage_now) | set(stage_prior)}
        delta = {
            "polls": (int(stat.get("poll_count") or 0)
                      - int(prior.get("poll_count") or 0)),
            "fires": (int(stat.get("fired_count") or 0)
                      - int(prior.get("fired_count") or 0)),
            "suppressed_by_cooldown": (
                int(stat.get("suppressed_by_cooldown") or 0)
                - int(prior.get("suppressed_by_cooldown") or 0)),
            "stale": (int(stat.get("skipped_stale_sweeps") or 0)
                      - int(prior.get("skipped_stale_sweeps") or 0)),
            "rejected_validation": (
                int(stat.get("rejected_by_validation") or 0)
                - int(prior.get("rejected_by_validation") or 0)),
            "deduped_by_fired_set": (
                int(stat.get("deduped_by_fired_set") or 0)
                - int(prior.get("deduped_by_fired_set") or 0)),
            "skipped_recent_window": (
                int(stat.get("skipped_recent_window") or 0)
                - int(prior.get("skipped_recent_window") or 0)),
            "stage_stats": stage_delta,
        }
        # Window-scoped dispatch delta — the honest input for the
        # silent-failure check. The lifetime dispatched counter false-
        # positives any TF that EVER dispatched a setup against a window
        # with 0 alerts. Only populate when the prior snapshot carried
        # the field (else None → frontend skips the check on the first
        # post-deploy call rather than treating delta == lifetime).
        prior_dispatched = prior.get("dispatched_to_on_setup")
        delta["dispatched"] = (
            int(stat.get("dispatched_to_on_setup") or 0) - int(prior_dispatched)
            if prior_dispatched is not None else None)

        per_tf.append({
            "timeframe": tf,
            "alive": runner.last_error is None,
            "last_error": runner.last_error,
            "stale_count": runner.stale_count,
            "last_poll": last_poll,
            "last_poll_age_seconds": last_poll_age_seconds,
            "poll_count": stat.get("poll_count"),
            "fired_count_lifetime": stat.get("fired_count"),
            "suppressed_by_cooldown_lifetime": stat.get("suppressed_by_cooldown"),
            "rejected_count_lifetime": stat.get("rejected_by_validation"),
            "deduped_by_fired_set_lifetime": stat.get("deduped_by_fired_set"),
            "skipped_recent_window_lifetime": stat.get("skipped_recent_window"),
            "dispatched_to_on_setup_lifetime": stat.get("dispatched_to_on_setup"),
            "stage_stats": stage_now,
            "alerts_in_window": alerts_by_tf.get(tf, 0),
            "rejections_in_window": sum(rejections.values()),
            "rejection_reasons": dict(sorted(
                rejections.items(), key=lambda kv: -kv[1])),
            "delta_since_last_snapshot": delta,
        })
        # Capture for the new snapshot
        current_snapshot_runners.append({
            "timeframe": tf,
            "poll_count": stat.get("poll_count") or 0,
            "fired_count": stat.get("fired_count") or 0,
            "suppressed_by_cooldown": stat.get("suppressed_by_cooldown") or 0,
            "skipped_stale_sweeps": stat.get("skipped_stale_sweeps") or 0,
            "rejected_by_validation": stat.get("rejected_by_validation") or 0,
            "deduped_by_fired_set": stat.get("deduped_by_fired_set") or 0,
            "skipped_recent_window": stat.get("skipped_recent_window") or 0,
            "dispatched_to_on_setup": stat.get("dispatched_to_on_setup") or 0,
            "stage_stats": dict(stage_now),
        })

    # Persist a new snapshot for the next call to delta against
    try:
        snap_path.parent.mkdir(parents=True, exist_ok=True)
        snap_path.write_text(json.dumps({
            "ts": datetime.now(timezone.utc).isoformat(),
            "per_tf": current_snapshot_runners,
        }))
    except Exception:
        log.warning("detector_activity: failed to write snapshot", exc_info=True)

    total_alerts = sum(r["alerts_in_window"] for r in per_tf)
    total_rejections = sum(r["rejections_in_window"] for r in per_tf)
    # Aggregate reasons across all TFs
    agg_reasons: dict[str, int] = {}
    for tfs in rej_by_tf.values():
        for reason, n in tfs.items():
            agg_reasons[reason] = agg_reasons.get(reason, 0) + n

    # =========================================================
    # Enhanced audit sections (current_state, funnel, fill_rate)
    # =========================================================

    # --- Current regime state per symbol ---
    # Surfaces HTF regime classification + the active gates so the
    # operator can correlate observed rejections with the live filter
    # configuration. Falls back to "unknown" when the 1d runner hasn't
    # seeded the cache yet.
    try:
        from detector import (get_htf_regime_for_coin_at_tf,
                              HTF_REGIME_LOOKBACK_BY_TF,
                              HTF_REGIME_NEUTRAL_BAND_PCT,
                              _HTF_CLOSE_CACHE,
                              HTF_REGIME_FILTER_ENABLED,
                              DISCOUNT_PREMIUM_FILTER_ENABLED,
                              DP_ZONE_RANGE_SOURCE,
                              PDH_PDL_WINDOW_HOURS)
        htf_state: dict[str, Any] = {}
        for coin in COINS:
            closes = _HTF_CLOSE_CACHE.get(coin) or []
            # Compute regime + pct-change for the 1h scope (representative
            # of the typical trading TF). The dashboard can render
            # additional scopes if useful, but one is enough for the
            # "what's the trend right now" question.
            regime_1h = get_htf_regime_for_coin_at_tf(coin, "1h")
            pct_change = None
            lookback = HTF_REGIME_LOOKBACK_BY_TF.get("1h", 3)
            if len(closes) > lookback:
                try:
                    last = float(closes[-1])
                    ref = float(closes[-lookback - 1])
                    if ref > 0:
                        pct_change = (last - ref) / ref * 100.0
                except (TypeError, ValueError, IndexError):
                    pct_change = None
            htf_state[coin] = {
                "regime_1h": regime_1h or "unknown",
                "pct_change_1h_scope": (round(pct_change, 2)
                                          if pct_change is not None else None),
                "lookback_bars_1h": lookback,
                "neutral_band_pct": HTF_REGIME_NEUTRAL_BAND_PCT * 100,
                "cache_size": len(closes),
            }
        live_cfg = dashboard_store.get_engine_config()
        engine_mode = dashboard_store.get_engine_mode().get("mode", "off")
        current_state = {
            "engine_mode": engine_mode,
            "htf_regime": htf_state,
            "active_filters": {
                "htf_regime_filter": HTF_REGIME_FILTER_ENABLED,
                "discount_premium_filter": DISCOUNT_PREMIUM_FILTER_ENABLED,
                "dp_zone_range_source": DP_ZONE_RANGE_SOURCE,
                "pdh_pdl_window_hours": PDH_PDL_WINDOW_HOURS,
                "min_deviation_pct": (live_cfg.get("min_deviation_pct")
                                        or MIN_DEVIATION_PCT),
                "max_entry_dist_r": (live_cfg.get("max_entry_dist_r")
                                       or MAX_ENTRY_DIST_R),
                "allowed_grades": live_cfg.get("allowed_grades"),
                "allowed_side": live_cfg.get("allowed_side") or "both",
                "allowed_strategies": live_cfg.get("allowed_strategies") or [],
                "max_trades_per_day": live_cfg.get("max_trades_per_day"),
                "max_concurrent_positions": live_cfg.get("max_concurrent_positions"),
            },
        }
    except Exception as e:
        log.warning("detector_activity: current_state build failed: %s", e)
        current_state = {"error": str(e)}

    # --- Pipeline funnel: candidates → fired → engine → filled → resolved ---
    # Walks the alert lifecycle for the time window so the operator can
    # see WHERE in the pipeline alerts are dying (detector gates, engine
    # gates, fills, resolution). Critical for tuning decisions — knowing
    # "5 fired, 2 filled, 1 expired, 1 lost" is more actionable than
    # "5 alerts total".
    try:
        with dashboard_store._conn() as c:
            # candidates_built = sum of stage_stats across all runners
            # for the window. Approximated using the lifetime delta vs
            # prior snapshot — accurate to the snapshot interval.
            total_candidates_delta = 0
            total_fired_delta = 0
            for r in per_tf:
                stage_delta = (r.get("delta_since_last_snapshot") or {}).get("stage_stats") or {}
                total_candidates_delta += int(stage_delta.get("candidates_built") or 0)
                total_fired_delta += int(stage_delta.get("dispatched_to_on_setup") or 0)

            # Alerts that hit the DB (passed detector + receiver gates)
            alerts_in_db = c.execute(
                "SELECT COUNT(*) AS n FROM alerts "
                "WHERE ts >= ? AND dedup_key NOT LIKE 'import:%' "
                "  AND channel = 'strict'",
                [since_iso]
            ).fetchone()["n"] or 0

            # Engine attempts: executed_setups rows for alerts in window
            engine_attempts = c.execute(
                "SELECT COUNT(*) AS n FROM executed_setups es "
                "JOIN alerts a ON a.dedup_key = es.alert_dedup_key "
                "WHERE a.ts >= ?", [since_iso]
            ).fetchone()["n"] or 0
            engine_placed = c.execute(
                "SELECT COUNT(*) AS n FROM executed_setups es "
                "JOIN alerts a ON a.dedup_key = es.alert_dedup_key "
                "WHERE a.ts >= ? AND es.result IN ('placed','pending')",
                [since_iso]
            ).fetchone()["n"] or 0
            engine_rejected = c.execute(
                "SELECT COUNT(*) AS n FROM executed_setups es "
                "JOIN alerts a ON a.dedup_key = es.alert_dedup_key "
                "WHERE a.ts >= ? AND es.result NOT IN ('placed','pending')",
                [since_iso]
            ).fetchone()["n"] or 0
            # Top engine reject reasons
            engine_reject_rows = c.execute(
                "SELECT es.result, COUNT(*) AS n "
                "FROM executed_setups es "
                "JOIN alerts a ON a.dedup_key = es.alert_dedup_key "
                "WHERE a.ts >= ? AND es.result NOT IN ('placed','pending') "
                "GROUP BY es.result ORDER BY n DESC LIMIT 10",
                [since_iso]
            ).fetchall()

            # Fill outcomes: live_orders status counts for engine-placed
            # alerts in window
            fill_rows = c.execute(
                "SELECT lo.status, COUNT(*) AS n "
                "FROM live_orders lo "
                "JOIN alerts a ON a.dedup_key = lo.alert_dedup_key "
                "WHERE a.ts >= ? GROUP BY lo.status",
                [since_iso]
            ).fetchall()
            fills_by_status = {r["status"]: r["n"] for r in fill_rows}

            # Time-to-resolve: avg seconds from placed_at → closed_at,
            # for filled+closed rows. Approximates "how long did the
            # trade take to play out" — useful for tuning the unfilled-
            # limit timeout multiplier and gauging trade pace.
            ttr_row = c.execute(
                "SELECT AVG(strftime('%s', lo.closed_at) - "
                "           strftime('%s', lo.placed_at)) AS avg_s, "
                "       MIN(strftime('%s', lo.closed_at) - "
                "           strftime('%s', lo.placed_at)) AS min_s, "
                "       MAX(strftime('%s', lo.closed_at) - "
                "           strftime('%s', lo.placed_at)) AS max_s, "
                "       COUNT(*) AS n "
                "FROM live_orders lo "
                "JOIN alerts a ON a.dedup_key = lo.alert_dedup_key "
                "WHERE a.ts >= ? AND lo.closed_at IS NOT NULL "
                "  AND lo.placed_at IS NOT NULL "
                "  AND lo.status IN ('filled','closed')",
                [since_iso]
            ).fetchone()

            # Per-TF fill breakdown
            tf_fill_rows = c.execute(
                "SELECT a.timeframe, "
                "  SUM(CASE WHEN lo.status IN "
                "      ('filled','closed') THEN 1 ELSE 0 END) AS filled, "
                "  SUM(CASE WHEN lo.status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled, "
                "  SUM(CASE WHEN lo.status IN "
                "      ('submitted','open') THEN 1 ELSE 0 END) AS pending, "
                "  COUNT(*) AS total "
                "FROM live_orders lo "
                "JOIN alerts a ON a.dedup_key = lo.alert_dedup_key "
                "WHERE a.ts >= ? GROUP BY a.timeframe",
                [since_iso]
            ).fetchall()

            # Final resolution: journal_entries for alerts in window
            resolution_rows = c.execute(
                "SELECT je.result, COUNT(*) AS n, "
                "       SUM(je.r_realized) AS r_sum, "
                "       AVG(je.r_realized) AS r_avg "
                "FROM journal_entries je "
                "JOIN alerts a ON a.dedup_key = je.alert_dedup_key "
                "WHERE a.ts >= ? AND je.closed_at IS NOT NULL "
                "GROUP BY je.result ORDER BY n DESC",
                [since_iso]
            ).fetchall()

        pipeline_funnel = {
            "candidates_built_delta": total_candidates_delta,
            "dispatched_to_receiver_delta": total_fired_delta,
            "alerts_in_db_strict": alerts_in_db,
            "engine_attempts": engine_attempts,
            "engine_placed": engine_placed,
            "engine_rejected_pretrade": engine_rejected,
            "engine_rejection_reasons": [
                {"reason": r["result"], "count": r["n"]}
                for r in engine_reject_rows
            ],
            "live_order_status": fills_by_status,
            "resolutions": [
                {"result": r["result"], "count": r["n"],
                 "r_sum": round(r["r_sum"] or 0, 2),
                 "r_avg": round(r["r_avg"] or 0, 2)}
                for r in resolution_rows
            ],
        }

        # Fill-rate audit (operator question: of fired, how many filled?)
        total_orders = sum(fills_by_status.values()) or 0
        filled_count = (fills_by_status.get("filled", 0)
                        + fills_by_status.get("closed", 0))
        cancelled_count = fills_by_status.get("cancelled", 0)
        pending_count = (fills_by_status.get("submitted", 0)
                         + fills_by_status.get("open", 0))
        fill_rate_pct = ((filled_count / total_orders * 100.0)
                         if total_orders > 0 else None)
        fill_rate_audit = {
            "engine_orders": total_orders,
            "filled": filled_count,
            "unfilled_cancelled_or_expired": cancelled_count,
            "still_pending": pending_count,
            "fill_rate_pct": (round(fill_rate_pct, 1)
                              if fill_rate_pct is not None else None),
            "time_to_resolve_seconds": ({
                "avg": round(float(ttr_row["avg_s"]), 1)
                if ttr_row and ttr_row["avg_s"] is not None else None,
                "min": int(ttr_row["min_s"])
                if ttr_row and ttr_row["min_s"] is not None else None,
                "max": int(ttr_row["max_s"])
                if ttr_row and ttr_row["max_s"] is not None else None,
                "samples": ttr_row["n"] if ttr_row else 0,
            }),
            "per_tf": [
                {"timeframe": r["timeframe"],
                 "total": r["total"], "filled": r["filled"],
                 "cancelled": r["cancelled"], "pending": r["pending"],
                 "fill_rate_pct": (round(r["filled"] / r["total"] * 100.0, 1)
                                     if r["total"] > 0 else None)}
                for r in tf_fill_rows
            ],
        }
    except Exception as e:
        log.warning("detector_activity: funnel/fill_rate build failed: %s", e)
        pipeline_funnel = {"error": str(e)}
        fill_rate_audit = {"error": str(e)}

    # --- Top bottleneck summary ---
    # Identifies the single biggest gate killing alerts so the operator
    # has a clear tuning target. Computed from agg_reasons + engine
    # rejection reasons.
    bottleneck_summary: list[dict[str, Any]] = []
    for reason, n in sorted(agg_reasons.items(), key=lambda kv: -kv[1])[:5]:
        pct = (n / total_rejections * 100.0) if total_rejections > 0 else 0
        # Map common reasons to tuning hint
        hint = _bottleneck_tuning_hint(reason)
        bottleneck_summary.append({
            "reason": reason,
            "count": n,
            "pct_of_total_rejections": round(pct, 1),
            "tuning_hint": hint,
        })

    return {
        "ok": True,
        "window_hours": hours,
        "window_minutes": total_minutes,
        "since": since_iso,
        "snapshot_age_seconds": snap_age_seconds,
        "snapshot_note": (
            "delta_since_last_snapshot fields show what's accumulated "
            "since the last /admin/detector_activity call. If a stage "
            "shows delta=0 over a 5+ minute snapshot age, that stage is "
            "STALLED — useful for diagnosing 'why no alerts today' when "
            "lifetime totals look healthy. First call has no prior "
            "snapshot, so deltas equal lifetime — call again after "
            "waiting a few minutes."),
        "per_timeframe": per_tf,
        "totals": {
            "alerts": total_alerts,
            "rejections": total_rejections,
            "by_reason": dict(sorted(agg_reasons.items(), key=lambda kv: -kv[1])),
        },
        "current_state": current_state,
        "pipeline_funnel": pipeline_funnel,
        "fill_rate_audit": fill_rate_audit,
        "bottleneck_summary": bottleneck_summary,
    }


def _bottleneck_tuning_hint(reason: str) -> str:
    """Map a rejection reason to a short tuning hint. Keeps the
    operator's tuning conversation grounded — instead of just seeing
    'htf_regime_block: 12,847 SHORT blocked', they get a directional
    'disable htf_regime_filter or wait for regime flip' next to it."""
    r = (reason or "").lower()
    if "htf_regime_block" in r:
        return ("HTF regime gate. Disable via /admin/engine/config "
                "htf_regime_filter=false, OR wait for regime flip. "
                "Methodology-aligned: NO.")
    if "dp_zone_block" in r:
        return ("Discount/premium zone gate (methodology-aligned). "
                "Disable via discount_premium_filter=false to allow "
                "mid-range FVGs — but loses LC range theory edge.")
    if "risk_too_tight" in r:
        return ("SL distance below min_sl_pct_of_entry floor. "
                "Increase min_sl_pct via /admin/engine/config or "
                "widen sl_buffer_pct_beyond_sweep — both reduce "
                "near-miss rejects on tight retests.")
    if "deviation_below_floor" in r:
        return ("Shallow-sweep filter (default 0.05%). Lower "
                "min_deviation_pct via engine config if you want "
                "to recover the dropped tail.")
    if "entry_unreachable" in r:
        return ("Receiver freshness gate. Raise max_entry_dist_r "
                "(default 1.0R) to recover alerts where price "
                "ran a bit before reaching the receiver.")
    if "late_fire" in r or "stale" in r:
        return ("Sweep aged past timing window. Raise timing_min "
                "or sweep_age_caps per TF — but late-fire alerts "
                "have weaker edge.")
    if "rr_too_low" in r:
        return ("R:R below 2.0 floor. Methodology floor — leave "
                "alone unless you want lower-quality TPs.")
    if "level_type_blocked" in r:
        return ("Operator-curated level blocklist. The level keeps "
                "alerting + grading (paper-tracked) so its performance "
                "stays measurable; remove it from blocked_level_types "
                "to trade it again.")
    if "margin_insufficient" in r:
        return ("Even shrunk to fit the sub's margin at the coin's leverage "
                "cap, the position would be under the $60 floor. Top up "
                "the sub, or accept that very tight-stop setups on "
                "low-leverage coins can't be traded at this size.")
    if "session_blocked" in r:
        return ("Session filter: the alert fired in a session you've "
                "switched off (allowed_sessions). It still alerts + "
                "grades so the session stays measurable; tick it again "
                "in Execution Engine config to trade it.")
    if "correlated_entry" in r:
        return ("Correlated-entry guard: same (level, side) already "
                "traded within the window on another symbol/TF. "
                "Working as designed (one idea, one trade) — lower "
                "correlated_entry_window_minutes only if you want "
                "doubled exposure on correlated sweeps.")
    if "cooldown" in r:
        return ("Per-(symbol, level, side, TF) cooldown firing. "
                "Reduce dedup window or wait — duplicate prevention.")
    return ""


@app.get("/admin/audit_ai_grader")
async def admin_audit_ai_grader(
    days: int = Query(60, ge=1, le=365),
    source: str | None = Query(None),
    actor_ip: str = Depends(require_admin),
):
    """Real calibration audit of the AI grader. Does grade predict
    outcomes? Is confidence well-calibrated? Is the grader paying
    its own way?

    `source` filters the underlying trade population:
      - 'engine': only closes that have a live_orders row (real HL
                  fills the engine actually placed).
      - 'paper':  only closes WITHOUT a live_orders row (TradeMonitor
                  candle-touch paper outcomes — the population that
                  drives the +R paper edge).
      - None / 'all': everything (default — original behaviour).

    Comparing the engine and paper slices is the way to determine
    whether a paper-profitable methodology is being eaten by
    slippage / fills / direction filtering at the engine layer, or
    whether the grader itself behaves differently on real money.

    Pulls every closed trade in the window with its grade + confidence
    + r_realized, then runs the standard calibration tests:

      1. WR + Avg R per grade — does grade ORDINALLY rank outcomes?
         Healthy grader: A+ WR > A WR > B WR > C WR > Fail WR.
         Broken: WR roughly flat across grades or non-monotonic.

      2. Brier score by grade — squared error between confidence%/100
         and actual outcome (1=win, 0=loss). Lower = better. A grader
         with no information has Brier = 0.25 (always predicting 50%).

      3. Reliability buckets — group trades by confidence bin
         (0-40, 40-60, 60-80, 80-100). Compare avg confidence in
         bin to actual win rate. Calibrated: avg conf == WR. Over-
         confident: avg conf > WR.

      4. Cost vs edge estimate — % of trades where Fail-graded
         would have won (false negatives) AND A+/A graded that
         lost (false positives).

    Verdict logic in line with what the AI summary already
    suggested: ignore grade if it's not adding value, retrain/
    re-prompt if it is."""
    since = (datetime.now(timezone.utc)
             - timedelta(days=days)).isoformat()

    src = (source or "all").strip().lower()
    if src not in {"all", "engine", "paper"}:
        raise HTTPException(
            status_code=400,
            detail="source must be one of: all, engine, paper")

    source_clause = ""
    if src == "engine":
        source_clause = (
            "  AND EXISTS (SELECT 1 FROM live_orders lo "
            "              WHERE lo.alert_dedup_key = je.alert_dedup_key) ")
    elif src == "paper":
        source_clause = (
            "  AND NOT EXISTS (SELECT 1 FROM live_orders lo "
            "                  WHERE lo.alert_dedup_key = je.alert_dedup_key) ")

    with journal_store._conn() as jc:
        jc.execute("ATTACH DATABASE ? AS dash",
                    [str(dashboard_store.db_path)])
        try:
            rows = jc.execute(f"""
                SELECT je.alert_dedup_key,
                       je.r_realized, je.result, je.closed_at,
                       a.grade, a.grade_confidence,
                       a.timeframe, a.channel, a.side, a.symbol
                FROM journal_entries je
                JOIN dash.alerts a ON a.dedup_key = je.alert_dedup_key
                WHERE je.closed_at >= ?
                  AND je.r_realized IS NOT NULL
                  AND a.channel = 'strict'
                  AND a.dedup_key NOT LIKE 'import:%'
                  AND a.grade IS NOT NULL
                {source_clause}
            """, [since]).fetchall()
            rows = [dict(r) for r in rows]
        finally:
            jc.execute("DETACH DATABASE dash")

    out: dict[str, Any] = {
        "ok": True, "days": days, "since": since,
        "source_filter": src,
        "n_trades": len(rows),
    }

    if len(rows) < 5:
        out["verdict"] = (
            f"⚠ Only {len(rows)} closed graded trades in {days}d "
            f"(source={src}) — audit needs at least 20-30 trades for "
            "meaningful signal. Widen the window, change source, or "
            "wait for more data.")
        return out

    GRADES = ["A+", "A", "B", "C", "Fail"]

    # 1. WR + Avg R per grade
    by_grade: dict[str, dict[str, Any]] = {}
    for g in GRADES:
        bucket = [r for r in rows if r.get("grade") == g]
        if not bucket:
            continue
        wins = sum(1 for r in bucket if (r.get("r_realized") or 0) > 0)
        losses = sum(1 for r in bucket if (r.get("r_realized") or 0) < 0)
        scratches = sum(1 for r in bucket
                        if (r.get("r_realized") or 0) == 0)
        decided = wins + losses
        total_r = sum((r.get("r_realized") or 0) for r in bucket)
        gross_won = sum((r.get("r_realized") or 0) for r in bucket
                        if (r.get("r_realized") or 0) > 0)
        gross_lost = sum((r.get("r_realized") or 0) for r in bucket
                         if (r.get("r_realized") or 0) < 0)
        pf = (gross_won / abs(gross_lost)) if gross_lost < 0 else (
            999.0 if gross_won > 0 else 0.0)
        # Avg confidence among this grade's trades — should be inside
        # the grade's defined band, drift indicates prompt slippage.
        confs = [r.get("grade_confidence") for r in bucket
                 if r.get("grade_confidence") is not None]
        avg_conf = sum(confs) / len(confs) if confs else None
        by_grade[g] = {
            "n": len(bucket),
            "wins": wins, "losses": losses, "scratches": scratches,
            "win_rate": round(wins / decided * 100, 1) if decided else 0,
            "avg_r": round(total_r / len(bucket), 3) if bucket else 0,
            "total_r": round(total_r, 2),
            "profit_factor": round(pf, 2),
            "avg_confidence": round(avg_conf, 1) if avg_conf else None,
        }
    out["by_grade"] = by_grade

    # 2. Ordinality test — does WR rank correctly as A+ → A → B → C → Fail?
    grade_order = [g for g in GRADES if g in by_grade]
    ordinality_pairs = []  # (lower_grade, higher_grade, wr_lower, wr_higher, correct)
    for i in range(len(grade_order) - 1):
        higher = grade_order[i]
        lower = grade_order[i + 1]
        if by_grade[higher]["n"] >= 3 and by_grade[lower]["n"] >= 3:
            wr_hi = by_grade[higher]["win_rate"]
            wr_lo = by_grade[lower]["win_rate"]
            ordinality_pairs.append({
                "higher": higher, "lower": lower,
                "wr_higher": wr_hi, "wr_lower": wr_lo,
                "correctly_ranked": wr_hi >= wr_lo,
            })
    out["ordinality_pairs"] = ordinality_pairs
    correct_pairs = sum(1 for p in ordinality_pairs if p["correctly_ranked"])
    out["ordinality_score"] = (
        f"{correct_pairs}/{len(ordinality_pairs)}" if ordinality_pairs
        else "n/a (insufficient samples per grade)")

    # 3. Brier score (calibration accuracy)
    # Per-trade error: (confidence/100 - outcome)^2 where outcome is
    # 1 for win, 0 for loss. Lower = better. Random = 0.25.
    brier_scored = [r for r in rows
                    if r.get("grade_confidence") is not None
                    and (r.get("r_realized") or 0) != 0]
    if brier_scored:
        brier = sum(
            ((r["grade_confidence"] / 100.0)
              - (1 if (r.get("r_realized") or 0) > 0 else 0)) ** 2
            for r in brier_scored
        ) / len(brier_scored)
        out["brier_score"] = round(brier, 4)
        out["brier_interpretation"] = (
            "0.25 = no signal (random); 0.15 = decent; 0.10 = good; "
            ">0.25 = WORSE than random (grader systematically wrong)")
    else:
        out["brier_score"] = None

    # 4. Reliability buckets (calibration diagram)
    BINS = [(0, 40), (40, 60), (60, 80), (80, 101)]
    reliability = []
    for (lo, hi) in BINS:
        bucket = [r for r in brier_scored
                  if lo <= r["grade_confidence"] < hi]
        if len(bucket) >= 3:
            avg_conf = sum(r["grade_confidence"] for r in bucket) / len(bucket)
            actual_wr = (
                sum(1 for r in bucket if (r.get("r_realized") or 0) > 0)
                / len(bucket) * 100
            )
            reliability.append({
                "conf_bin": f"{lo}-{hi}",
                "n": len(bucket),
                "avg_confidence": round(avg_conf, 1),
                "actual_wr": round(actual_wr, 1),
                "delta_overconfident": round(avg_conf - actual_wr, 1),
            })
    out["reliability_buckets"] = reliability

    # 5. Verdict
    verdict_lines: list[str] = []
    if ordinality_pairs:
        if correct_pairs == len(ordinality_pairs):
            verdict_lines.append(
                f"✅ Grade ordinality holds ({correct_pairs}/"
                f"{len(ordinality_pairs)} pairs ranked correctly). "
                "Higher grades genuinely produce better outcomes.")
        elif correct_pairs == 0:
            verdict_lines.append(
                f"🚨 Grade ordinality FAILS ({correct_pairs}/"
                f"{len(ordinality_pairs)} pairs correct). The AI "
                "grader is anti-correlated with outcomes. Either "
                "retrain/re-prompt, or A/B test ignoring grade "
                "entirely and trading on TF+level+deviation.")
        else:
            verdict_lines.append(
                f"⚠ Grade ordinality is mixed ({correct_pairs}/"
                f"{len(ordinality_pairs)} pairs correct). Grader is "
                "noisy — not adding clear signal but not "
                "anti-correlated either.")

    if out.get("brier_score") is not None:
        b = out["brier_score"]
        if b > 0.25:
            verdict_lines.append(
                f"🚨 Brier score {b:.3f} is WORSE than random "
                "(0.250). Grader's confidence is systematically "
                "wrong — high confidence trades lose more than "
                "low confidence trades.")
        elif b > 0.22:
            verdict_lines.append(
                f"⚠ Brier score {b:.3f} ≈ random (0.250). "
                "Grader's confidence carries near-zero signal.")
        else:
            verdict_lines.append(
                f"✅ Brier score {b:.3f} beats random (0.250) — "
                "grader's confidence has some predictive value.")

    # Cost analysis
    a_plus_n = by_grade.get("A+", {}).get("n", 0)
    fail_n = by_grade.get("Fail", {}).get("n", 0)
    if a_plus_n + fail_n >= 5:
        a_plus_wr = by_grade.get("A+", {}).get("win_rate", 0)
        fail_wr = by_grade.get("Fail", {}).get("win_rate", 0)
        if a_plus_wr < fail_wr:
            verdict_lines.append(
                f"🚨 A+ WR ({a_plus_wr}%) < Fail WR ({fail_wr}%). "
                "The grader is INVERTED on this sample.")

    out["verdict"] = " ".join(verdict_lines) if verdict_lines else (
        "Insufficient grade-vs-outcome separation to render a clear "
        "verdict — accumulate more trades.")

    return out


@app.get("/admin/audit_engine_closes")
async def admin_audit_engine_closes(
    days: int = Query(14, ge=1, le=365),
    actor_ip: str = Depends(require_admin),
):
    """Aggregate breakdown of every engine close in the window — answers
    'what mechanic is closing my trades?' across the population, in
    contrast with /admin/diagnose_sl_losses which deep-dives one trade.

    Engine close = a journal_entries row whose alert_dedup_key has at
    least one live_orders row (so the engine actually placed something
    on HL, not just paper-tracked).

    Returns three grouped views:

    A. By close result (TP1 hit / SL hit / Time-out / Bot Error / ...):
       n, avg R, total R, avg time-in-trade (hours), be_moved %, TP-hit
       %. This is the headline — if 80% of closes are 'Time-out' at
       -0.7R, the engine is bleeding to stale-position exits, not SL.

    B. By side: LONG vs SHORT performance, lets you see if one side is
       100% loser and the other was simply not taken (direction bias
       confounding the 0-WR signal).

    C. Entry slippage stats: avg_fill_price vs alert.entry. If engine
       consistently fills 0.2%+ off the limit price, R math is broken
       from bar 0 — every SL hit overshoots by that much.

    D. SL overshoot: when result is SL hit, how far past the SL trigger
       did the close print? Quantifies stop-slippage across all SL
       hits without needing an HL API call per row.

    All scoped to strict channel, excludes synthetic imports.
    """
    since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()

    with journal_store._conn() as jc:
        jc.execute("ATTACH DATABASE ? AS dash",
                    [str(dashboard_store.db_path)])
        try:
            rows = jc.execute("""
                SELECT je.alert_dedup_key,
                       je.opened_at, je.closed_at,
                       je.r_realized, je.result, je.result_source,
                       je.close_price, je.size_usd, je.net_pnl_usd,
                       a.side, a.symbol, a.timeframe, a.grade,
                       a.entry AS alert_entry, a.sl AS alert_sl,
                       a.tp1 AS alert_tp1,
                       lo.avg_fill_price, lo.price AS lo_limit_price,
                       lo.be_moved, lo.tps_hit, lo.status AS lo_status
                FROM journal_entries je
                JOIN dash.alerts a ON a.dedup_key = je.alert_dedup_key
                JOIN (
                    SELECT alert_dedup_key,
                           avg_fill_price, price, be_moved,
                           tps_hit, status,
                           ROW_NUMBER() OVER (PARTITION BY alert_dedup_key
                                              ORDER BY id DESC) AS rn
                    FROM dash.live_orders
                ) lo ON lo.alert_dedup_key = je.alert_dedup_key AND lo.rn = 1
                WHERE je.closed_at >= ?
                  AND je.r_realized IS NOT NULL
                  AND a.channel = 'strict'
                  AND a.dedup_key NOT LIKE 'import:%'
            """, [since]).fetchall()
            rows = [dict(r) for r in rows]
        finally:
            jc.execute("DETACH DATABASE dash")

    out: dict[str, Any] = {
        "ok": True, "days": days, "since": since,
        "n_engine_closes": len(rows),
    }

    if not rows:
        out["verdict"] = (
            f"No engine closes in last {days}d. Either the engine is "
            "paused or no trades have closed yet in this window.")
        return out

    # Helper: time in trade in hours
    def _hours_in(opened: str, closed: str) -> float | None:
        try:
            o = datetime.fromisoformat(opened.replace("Z", "+00:00"))
            c = datetime.fromisoformat(closed.replace("Z", "+00:00"))
            return (c - o).total_seconds() / 3600.0
        except Exception:
            return None

    # Helper: signed entry slippage in basis points (negative = better
    # than limit, positive = worse). For LONG, fill > limit is worse.
    # For SHORT, fill < limit is worse. Normalise so positive ⇒ worse.
    def _entry_slip_bps(side: str, limit_px: float | None,
                         fill_px: float | None) -> float | None:
        if not limit_px or not fill_px:
            return None
        diff = fill_px - limit_px
        if (side or "").upper() == "SHORT":
            diff = -diff
        return (diff / limit_px) * 10_000.0

    # Helper: SL overshoot in R-units. close_price - sl signed by side.
    # The R denominator is |entry - sl|. Positive = close was beyond SL
    # (slippage cost extra R).
    def _sl_overshoot_r(side: str, sl: float | None,
                         entry: float | None,
                         close_px: float | None) -> float | None:
        if not sl or not entry or not close_px:
            return None
        r_denom = abs(entry - sl)
        if r_denom <= 0:
            return None
        if (side or "").upper() == "LONG":
            overshoot = sl - close_px  # close below SL ⇒ overshoot
        else:
            overshoot = close_px - sl  # close above SL ⇒ overshoot
        return overshoot / r_denom

    def _avg(xs: list[float]) -> float | None:
        xs2 = [x for x in xs if x is not None]
        if not xs2:
            return None
        return sum(xs2) / len(xs2)

    def _median(xs: list[float]) -> float | None:
        xs2 = sorted(x for x in xs if x is not None)
        if not xs2:
            return None
        n = len(xs2)
        return xs2[n // 2] if n % 2 else (xs2[n//2 - 1] + xs2[n//2]) / 2.0

    # Pre-compute per-row derived fields
    for r in rows:
        r["_hours"] = _hours_in(r.get("opened_at") or "",
                                 r.get("closed_at") or "")
        r["_slip_bps"] = _entry_slip_bps(
            r.get("side"), r.get("lo_limit_price"),
            r.get("avg_fill_price"))

    # A. Group by close result
    by_result: dict[str, dict[str, Any]] = {}
    for r in rows:
        key = r.get("result") or "(NULL)"
        bucket = by_result.setdefault(key, {
            "rows": [], "rs": [], "hours": [], "be_moved": 0,
            "tps_hit_any": 0,
        })
        bucket["rows"].append(r)
        bucket["rs"].append(r.get("r_realized"))
        bucket["hours"].append(r["_hours"])
        if r.get("be_moved"):
            bucket["be_moved"] += 1
        if (r.get("tps_hit") or 0) > 0:
            bucket["tps_hit_any"] += 1
    by_result_out = []
    for key, b in sorted(by_result.items(),
                          key=lambda kv: -len(kv[1]["rows"])):
        n = len(b["rows"])
        wins = sum(1 for x in b["rs"] if (x or 0) > 0)
        losses = sum(1 for x in b["rs"] if (x or 0) < 0)
        total_r = sum((x or 0) for x in b["rs"])
        by_result_out.append({
            "result": key, "n": n,
            "wins": wins, "losses": losses,
            "win_rate": round(wins / n * 100, 1) if n else 0,
            "avg_r": round(total_r / n, 3) if n else 0,
            "total_r": round(total_r, 2),
            "avg_hours_in_trade": (
                round(_avg(b["hours"]), 2)
                if _avg(b["hours"]) is not None else None),
            "be_moved_pct": round(b["be_moved"] / n * 100, 1) if n else 0,
            "any_tp_hit_pct": round(b["tps_hit_any"] / n * 100, 1) if n else 0,
        })
    out["by_result"] = by_result_out

    # B. Group by side
    by_side: dict[str, dict[str, Any]] = {}
    for r in rows:
        side = (r.get("side") or "?").upper()
        bucket = by_side.setdefault(side, {"rs": [], "n": 0,
                                             "results": {}})
        bucket["rs"].append(r.get("r_realized"))
        bucket["n"] += 1
        res = r.get("result") or "(NULL)"
        bucket["results"][res] = bucket["results"].get(res, 0) + 1
    by_side_out = []
    for side, b in by_side.items():
        n = b["n"]
        wins = sum(1 for x in b["rs"] if (x or 0) > 0)
        losses = sum(1 for x in b["rs"] if (x or 0) < 0)
        total_r = sum((x or 0) for x in b["rs"])
        by_side_out.append({
            "side": side, "n": n,
            "wins": wins, "losses": losses,
            "win_rate": round(wins / n * 100, 1) if n else 0,
            "avg_r": round(total_r / n, 3) if n else 0,
            "total_r": round(total_r, 2),
            "top_results": dict(sorted(b["results"].items(),
                                        key=lambda kv: -kv[1])[:5]),
        })
    out["by_side"] = by_side_out

    # C. Entry slippage stats
    slips = [r["_slip_bps"] for r in rows if r["_slip_bps"] is not None]
    if slips:
        slips_sorted = sorted(slips)
        out["entry_slippage_bps"] = {
            "n": len(slips),
            "mean": round(sum(slips) / len(slips), 2),
            "median": round(_median(slips), 2),
            "p90_worst": round(slips_sorted[int(len(slips) * 0.9)], 2),
            "p10_best": round(slips_sorted[int(len(slips) * 0.1)], 2),
            "interp": (
                "positive = fill WORSE than limit price (you paid up); "
                "1 bps = 0.01%. Healthy: |median| < 5 bps. "
                ">20 bps median = chasing limits poorly or "
                "slippage-fill model is mis-set."),
        }
    else:
        out["entry_slippage_bps"] = None

    # D. SL overshoot stats — only on rows whose result reads like SL hit
    sl_rows = [r for r in rows
               if (r.get("result") or "").upper().startswith("SL")]
    if sl_rows:
        overshoots = [
            _sl_overshoot_r(r.get("side"), r.get("alert_sl"),
                             r.get("alert_entry"), r.get("close_price"))
            for r in sl_rows
        ]
        overshoots = [x for x in overshoots if x is not None]
        if overshoots:
            os_sorted = sorted(overshoots)
            out["sl_overshoot_r"] = {
                "n": len(overshoots),
                "mean": round(sum(overshoots) / len(overshoots), 3),
                "median": round(_median(overshoots), 3),
                "p90_worst": round(os_sorted[int(len(overshoots)*0.9)], 3),
                "interp": (
                    "Positive = close printed BEYOND the SL trigger "
                    "(slippage cost extra R). Healthy: median ~0. "
                    ">0.15R median = consistent stop slippage, R math "
                    "for these trades is genuinely worse than -1."),
            }

    # E. Verdict synthesis
    verdict_lines: list[str] = []
    n_total = len(rows)

    # Top close reasons
    top_result = by_result_out[0] if by_result_out else None
    if top_result:
        pct = round(top_result["n"] / n_total * 100, 1)
        verdict_lines.append(
            f"Top close mechanic: '{top_result['result']}' "
            f"({top_result['n']}/{n_total} = {pct}%, "
            f"avg {top_result['avg_r']:+.2f}R, "
            f"WR {top_result['win_rate']}%).")

    # If wins are zero across the board
    n_wins = sum(1 for r in rows if (r.get("r_realized") or 0) > 0)
    if n_wins == 0:
        verdict_lines.append(
            f"🚨 0 wins across {n_total} engine closes. Either no "
            "trade reached TP1 (close mechanic firing before TP), "
            "or TP1 limits aren't filling on touch.")

    # Time-out bleed check
    timeout_bucket = next(
        (r for r in by_result_out if r["result"] == "Time-out"), None)
    if timeout_bucket and timeout_bucket["n"] / n_total > 0.3:
        pct = round(timeout_bucket["n"] / n_total * 100, 1)
        verdict_lines.append(
            f"⚠ {pct}% of closes are Time-out (max-hold expiry) at "
            f"avg {timeout_bucket['avg_r']:+.2f}R. The engine is "
            "force-flattening before SL — either the max-hold is too "
            "short for the strategy's TF, or entries are mis-priced "
            "and trades drift without resolution.")

    # Entry slippage check
    if out.get("entry_slippage_bps"):
        med_slip = out["entry_slippage_bps"]["median"]
        if med_slip > 20:
            verdict_lines.append(
                f"🚨 Median entry slippage {med_slip:.1f} bps "
                "(>0.2%). Trades start underwater — every SL hit is "
                "deeper than -1R from the start.")
        elif med_slip > 10:
            verdict_lines.append(
                f"⚠ Median entry slippage {med_slip:.1f} bps. "
                "Eats ~10% of R on every trade.")

    # SL overshoot check
    if out.get("sl_overshoot_r"):
        med_over = out["sl_overshoot_r"]["median"]
        if med_over > 0.15:
            verdict_lines.append(
                f"🚨 Median SL overshoot {med_over:+.2f}R. Stops "
                "slip badly past trigger — the recorded -1R is "
                "actually closer to {:.2f}R on average.".format(
                    -1.0 - med_over))
        elif med_over > 0.05:
            verdict_lines.append(
                f"⚠ Median SL overshoot {med_over:+.2f}R — modest "
                "stop slippage.")

    # Side imbalance check
    if len(by_side_out) >= 1:
        top_side = max(by_side_out, key=lambda x: x["n"])
        if top_side["n"] / n_total > 0.85:
            verdict_lines.append(
                f"⚠ {round(top_side['n']/n_total*100,1)}% of engine "
                f"closes are {top_side['side']}. Side bias still "
                "active — comparison vs paper is confounded by "
                "regime; rerun audit after direction filter has been "
                "off for ≥1 full week of mixed-side fills.")

    out["verdict"] = (" ".join(verdict_lines)
                      if verdict_lines
                      else "No standout close-mechanic anomaly. "
                           "The losses match the SL/TP model.")
    return out


TP1_PIERCE_R = 0.05  # price must trade this far THROUGH TP1 to count

# HL serves only the most recent ~5000 candles per interval, so 1m data
# reaches back ~3.5 days. Pick the finest interval whose history still
# covers the trade's start (coarser candles -> more 'ambiguous' results).
_REPLAY_INTERVALS = (("1m", 60_000), ("5m", 300_000), ("15m", 900_000),
                     ("1h", 3_600_000))


def _replay_interval(start_ms: int, now_ms: int | None = None) -> str:
    now_ms = now_ms or int(datetime.now(timezone.utc).timestamp() * 1000)
    for name, ms in _REPLAY_INTERVALS:
        if (now_ms - start_ms) / ms <= 4800:
            return name
    return "1h"


def _replay_tp1(side: str, entry: float, sl: float, tp1: float,
                candles: list[dict]) -> dict:
    """Pure helper: replay a trade against candles (HL shape: t/h/l in
    strings). Starts when price first reaches the entry (the limit fill),
    then reports which came first: TP1 (pierced by TP1_PIERCE_R) or SL.
    'ambiguous' = both inside one candle. Also returns MFE in R up to
    the first resolution."""
    is_long = side.upper() in ("LONG", "BUY")
    risk = abs(entry - sl)
    if risk <= 0:
        return {"filled": False, "first": "bad_geometry", "mfe_r": None}
    pierce = TP1_PIERCE_R * risk
    tp_line = tp1 + pierce if is_long else tp1 - pierce
    filled = False
    mfe = 0.0
    for c in candles:
        try:
            h, lo = float(c["h"]), float(c["l"])
        except (KeyError, TypeError, ValueError):
            continue
        if not filled:
            if (is_long and lo <= entry) or (not is_long and h >= entry):
                filled = True
            else:
                continue
        fav = (h - entry) if is_long else (entry - lo)
        mfe = max(mfe, fav / risk)
        hit_tp = h >= tp_line if is_long else lo <= tp_line
        hit_sl = lo <= sl if is_long else h >= sl
        if hit_tp and hit_sl:
            return {"filled": True, "first": "ambiguous",
                    "mfe_r": round(mfe, 2), "t": c.get("t")}
        if hit_tp:
            return {"filled": True, "first": "tp1",
                    "mfe_r": round(mfe, 2), "t": c.get("t")}
        if hit_sl:
            return {"filled": True, "first": "sl",
                    "mfe_r": round(mfe, 2), "t": c.get("t")}
    return {"filled": filled, "first": "neither",
            "mfe_r": round(mfe, 2) if filled else None}


def _iso_ms(s: str | None) -> int | None:
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


@app.get("/admin/audit_tp_reach")
async def admin_audit_tp_reach(
    days: int = Query(14, ge=1, le=60),
    split: str | None = Query(None, description="ISO time to split before/after; default = last sub-account key save"),
    actor_ip: str = Depends(require_admin),
):
    """Did price reach TP1 — and did the bot get paid when it did?

    Replays every closed strict engine trade against Hyperliquid candles
    from the entry fill to the close: which came first, TP1 (traded
    through by 0.05R) or the stop. Then compares with what was actually
    paid (tps_hit TP1 bit).

    - reached TP1 + paid       -> orders worked
    - reached TP1 + NOT paid   -> the TP order was missing/dead: a real
                                  execution fault ("secretly wrong")
    - stopped before TP1       -> price never got there: market, not
                                  mechanics
    Split before/after `split` (default: the last time sub-account keys
    were saved, i.e. the key rotation) and per timeframe. Read-only."""
    engine = getattr(app.state, "engine", None)
    if engine is None or engine.client is None:
        raise HTTPException(503, "engine not initialized")
    from execution.engine import _coin_from_symbol
    since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()

    if not split:
        with dashboard_store._conn() as c:
            r = c.execute(
                "SELECT ts FROM admin_audit WHERE action = 'sub_account_upsert' "
                "ORDER BY ts DESC LIMIT 1").fetchone()
        split = r["ts"] if r else None
    split_ms = _iso_ms(split)

    with journal_store._conn() as jc:
        jc.execute("ATTACH DATABASE ? AS dash", [str(dashboard_store.db_path)])
        try:
            rows = [dict(r) for r in jc.execute("""
                SELECT je.alert_dedup_key, je.r_realized, je.result,
                       je.closed_at,
                       a.side, a.symbol, a.timeframe, a.level_name,
                       a.entry AS alert_entry, a.sl AS alert_sl,
                       a.tp1 AS alert_tp1,
                       lo.placed_at, lo.sub_account_id, lo.tp1_oid,
                       lo.tps_hit, lo.be_moved, lo.avg_fill_price
                FROM journal_entries je
                JOIN dash.alerts a ON a.dedup_key = je.alert_dedup_key
                JOIN (
                    SELECT alert_dedup_key, placed_at, sub_account_id,
                           tp1_oid, tps_hit, be_moved, avg_fill_price,
                           ROW_NUMBER() OVER (PARTITION BY alert_dedup_key
                                              ORDER BY id DESC) AS rn
                    FROM dash.live_orders
                    -- 'closed' = the entry filled and the trade finished.
                    -- avg_fill_price can't be the filter: HL's orderStatus
                    -- reply carries no avgPx, so it is almost always NULL.
                    WHERE status IN ('closed', 'filled')
                ) lo ON lo.alert_dedup_key = je.alert_dedup_key AND lo.rn = 1
                WHERE je.closed_at >= ?
                  AND je.r_realized IS NOT NULL
                  AND je.result NOT LIKE 'Engine skipped:%'
                  AND a.channel = 'strict'
                  AND a.dedup_key NOT LIKE 'import:%'
                ORDER BY je.closed_at
            """, [since]).fetchall()]
        finally:
            jc.execute("DETACH DATABASE dash")

    trades = []
    for r in rows:
        try:
            entry = float(r["alert_entry"]); sl = float(r["alert_sl"])
            tp1 = float(r["alert_tp1"])
        except (TypeError, ValueError):
            continue
        start = _iso_ms(r["placed_at"]); end = _iso_ms(r["closed_at"])
        if start is None or end is None or end <= start:
            continue
        interval = _replay_interval(start)
        coin = _coin_from_symbol(r["symbol"])
        try:
            candles = await engine.client._call(
                engine.client._info.candles_snapshot,
                coin, interval, start, end + 60_000)
        except Exception as e:
            trades.append({"key": r["alert_dedup_key"], "error": f"{type(e).__name__}: {e}"})
            continue
        rep = _replay_tp1(r["side"], entry, sl, tp1, candles or [])
        if not rep["filled"]:
            trades.append({"key": r["alert_dedup_key"], "coin": coin,
                           "tf": r["timeframe"], "opened": r["placed_at"],
                           "interval": interval, "candles": len(candles or []),
                           "unreplayable": "no candle reached the entry price"})
            continue
        paid = bool(int(r["tps_hit"] or 0) & 1)
        first = rep["first"]
        if first == "tp1":
            category = "reached_tp1_paid" if paid else "REACHED_TP1_NOT_PAID"
        elif first == "sl":
            category = "stopped_before_tp1"
        else:
            category = first
        trades.append({
            "key": r["alert_dedup_key"], "coin": coin,
            "tf": r["timeframe"], "side": r["side"],
            "level": r["level_name"], "sub": r["sub_account_id"],
            "opened": r["placed_at"], "closed": r["closed_at"],
            "r": r["r_realized"], "paid_tp1": paid,
            "tp1_order": bool(r["tp1_oid"]),
            "first": first, "mfe_r": rep["mfe_r"], "category": category,
            "interval": interval,
            "period": ("after" if split_ms and start >= split_ms
                       else "before" if split_ms else "all"),
        })

    def _summ(ts: list[dict]) -> dict:
        ok = [t for t in ts if "category" in t]
        cats: dict[str, int] = {}
        for t in ok:
            cats[t["category"]] = cats.get(t["category"], 0) + 1
        reached = cats.get("reached_tp1_paid", 0) + cats.get("REACHED_TP1_NOT_PAID", 0)
        wins = sum(1 for t in ok if (t["r"] or 0) > 0)
        return {"n": len(ok), "wins": wins,
                "net_r": round(sum((t["r"] or 0) for t in ok), 2),
                "reached_tp1": reached,
                "reached_tp1_pct": round(reached / len(ok) * 100, 1) if ok else None,
                "paid_when_reached_pct": (round(cats.get("reached_tp1_paid", 0)
                                                / reached * 100, 1) if reached else None),
                "categories": cats}

    by_period = {p: _summ([t for t in trades if t.get("period") == p])
                 for p in ("before", "after", "all")
                 if any(t.get("period") == p for t in trades)}
    tfs = sorted({t.get("tf") for t in trades if t.get("tf")})
    by_tf = {tf: {p: _summ([t for t in trades if t.get("tf") == tf
                            and t.get("period") == p])
                  for p in by_period}
             for tf in tfs}
    unpaid = [t for t in trades if t.get("category") == "REACHED_TP1_NOT_PAID"]
    n_ok = sum(1 for t in trades if "category" in t)
    coverage = {"closed_trades_found": len(rows), "replayed": n_ok,
                "errors": sum(1 for t in trades if "error" in t),
                "unreplayable": sum(1 for t in trades if "unreplayable" in t)}
    if not n_ok:
        verdict = f"No replayable engine trades in the last {days}d."
    elif n_ok < 10 and not unpaid:
        verdict = (f"⚠️ Inconclusive: only {n_ok} trade(s) could be replayed "
                   f"(of {len(rows)} found). No unpaid TP1 hits among them, "
                   "but that's too few to clear the orders. Try more days.")
    elif unpaid:
        verdict = (f"❌ {len(unpaid)} trade(s) traded THROUGH TP1 before the "
                   "stop but were never paid at TP1 — the take-profit order "
                   "was missing or dead. That is an execution fault, not the "
                   "market. Details listed below; send them to Claude.")
    else:
        verdict = ("✅ Every trade that reached TP1 was paid. The losers "
                   "stopped out before price ever reached TP1, so the "
                   "orders worked — the losses are the market, not the bot.")
    return {"ok": True, "days": days, "split": split, "verdict": verdict,
            "coverage": coverage,
            "by_period": by_period, "by_tf": by_tf,
            "unpaid": unpaid, "trades": trades}


def _collect_trade_fills(account_fills: list[dict], trade_oids: list[str],
                         coin: str, lo_ms: int | None,
                         hi_ms: int | None) -> list[dict]:
    """Every HL fill belonging to one trade, from its own account's fills.

    - All fills whose oid OR parentOid is one of the trade's orders (an
      order that fills in 9 pieces contributes all 9).
    - Plus closing fills on the trade's coin inside [lo_ms, hi_ms] that
      carry no recorded oid (manual closes, liquidations, dust sweeps).
      Matched by bare coin ("SUI"), never the alert symbol ("SUIUSDT").
    Deduplicated by HL trade id when present."""
    wanted = {str(o) for o in trade_oids if o}
    out: list[dict] = []
    seen: set = set()

    def _key(f: dict):
        tid = f.get("tid")
        if tid is not None:
            return ("tid", tid)
        return ("f", f.get("oid"), f.get("time"), f.get("sz"), f.get("px"))

    for f in account_fills:
        if str(f.get("oid") or "") in wanted or str(f.get("parentOid") or "") in wanted:
            k = _key(f)
            if k not in seen:
                seen.add(k); out.append(f)
    if coin and lo_ms is not None and hi_ms is not None:
        for f in account_fills:
            if str(f.get("coin") or "") != coin:
                continue
            try:
                t = int(f.get("time", 0) or 0)
                cp = float(f.get("closedPnl", 0) or 0)
            except (TypeError, ValueError):
                continue
            if t < lo_ms or t > hi_ms:
                continue
            is_close = (str(f.get("dir") or "").startswith("Close")
                        or (not f.get("dir") and cp != 0))
            if not is_close:
                continue
            k = _key(f)
            if k not in seen:
                seen.add(k); out.append(f)
    return out


@app.get("/admin/audit_tp_placement")
async def admin_audit_tp_placement(
    days: int = Query(14, ge=1, le=365),
    actor_ip: str = Depends(require_admin),
):
    """Diagnose why engine trades show anyTP%=0 while paper claims TP1
    hits routinely.

    For every engine-fired alert in the window (live_orders row exists)
    cross-tab:

      1. TP-leg ORDER presence: was tp1_oid / tp2_oid / tp3_oid actually
         set on the row? NULL means the bracket placement code never
         submitted the leg (a B3 placement bug); populated means HL
         accepted the order and we need to ask why it didn't fire.

      2. TP-leg FIRE state: tps_hit bitmap. 0 = no TP fired. Bit-0 = TP1,
         bit-1 = TP2, bit-2 = TP3. Combined with be_moved (bool) this
         tells us whether the reconciler observed any TP fill.

      3. Cross-tab vs outcome: among LOSS rows, what fraction had
         TP1 placed vs not? If LOSS rows consistently have tp1_oid
         set but tps_hit=0, the order existed but price never reached
         it → regime, not bug. If LOSS rows consistently have
         tp1_oid NULL, the engine is closing trades naked (SL only).

      4. Engine config / mode timeline: every engine_mode_change and
         engine_config_update from admin_audit in the window, so the
         operator can correlate the bleed with config events (e.g. the
         direction filter wasn't applied yet, allowed_grades was
         widened on a specific date, leverage was bumped, etc.).

    Strict channel, no synthetic imports.
    """
    since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()

    with journal_store._conn() as jc:
        jc.execute("ATTACH DATABASE ? AS dash",
                    [str(dashboard_store.db_path)])
        try:
            rows = jc.execute("""
                SELECT je.alert_dedup_key, je.r_realized, je.result,
                       je.opened_at, je.closed_at,
                       a.side, a.symbol, a.timeframe, a.grade,
                       a.entry AS alert_entry, a.sl AS alert_sl,
                       a.tp1 AS alert_tp1, a.tp2 AS alert_tp2,
                       a.tp3 AS alert_tp3,
                       lo.id AS lo_id, lo.status AS lo_status,
                       lo.exchange_order_id, lo.sl_oid,
                       lo.tp1_oid, lo.tp2_oid, lo.tp3_oid,
                       lo.tps_hit, lo.be_moved,
                       lo.avg_fill_price, lo.qty, lo.error_msg
                FROM journal_entries je
                JOIN dash.alerts a ON a.dedup_key = je.alert_dedup_key
                JOIN (
                    SELECT alert_dedup_key, id, status,
                           exchange_order_id, sl_oid,
                           tp1_oid, tp2_oid, tp3_oid,
                           tps_hit, be_moved, avg_fill_price, qty,
                           error_msg,
                           ROW_NUMBER() OVER (PARTITION BY alert_dedup_key
                                              ORDER BY id DESC) AS rn
                    FROM dash.live_orders
                ) lo ON lo.alert_dedup_key = je.alert_dedup_key AND lo.rn = 1
                WHERE je.closed_at >= ?
                  AND a.channel = 'strict'
                  AND a.dedup_key NOT LIKE 'import:%'
            """, [since]).fetchall()
            rows = [dict(r) for r in rows]
        finally:
            jc.execute("DETACH DATABASE dash")

    out: dict[str, Any] = {
        "ok": True, "days": days, "since": since,
        "n_engine_closes": len(rows),
    }

    if not rows:
        out["verdict"] = (
            f"No engine closes in last {days}d — nothing to audit.")
        return out

    # 1. TP-leg ORDER presence — was the oid populated at all?
    n = len(rows)
    sl_placed = sum(1 for r in rows if r.get("sl_oid"))
    tp1_placed = sum(1 for r in rows if r.get("tp1_oid"))
    tp2_placed = sum(1 for r in rows if r.get("tp2_oid"))
    tp3_placed = sum(1 for r in rows if r.get("tp3_oid"))
    entry_filled = sum(1 for r in rows if r.get("avg_fill_price"))

    out["leg_placement"] = {
        "n_total": n,
        "entry_filled": {"n": entry_filled,
                          "pct": round(entry_filled / n * 100, 1)},
        "sl_placed":    {"n": sl_placed,
                          "pct": round(sl_placed / n * 100, 1)},
        "tp1_placed":   {"n": tp1_placed,
                          "pct": round(tp1_placed / n * 100, 1)},
        "tp2_placed":   {"n": tp2_placed,
                          "pct": round(tp2_placed / n * 100, 1)},
        "tp3_placed":   {"n": tp3_placed,
                          "pct": round(tp3_placed / n * 100, 1)},
        "interp": (
            "100% expected on all legs once entry fills. Anything <100% "
            "means the bracket placement code didn't submit that leg — "
            "either filtered out, errored, or skipped."),
    }

    # 2. TP-leg FIRE state — tps_hit bitmap distribution + be_moved
    def _tp_bits(mask: int) -> dict:
        mask = int(mask or 0)
        return {
            "tp1": bool(mask & 1),
            "tp2": bool(mask & 2),
            "tp3": bool(mask & 4),
        }

    tp1_fired = sum(1 for r in rows if int(r.get("tps_hit") or 0) & 1)
    tp2_fired = sum(1 for r in rows if int(r.get("tps_hit") or 0) & 2)
    tp3_fired = sum(1 for r in rows if int(r.get("tps_hit") or 0) & 4)
    be_moved = sum(1 for r in rows if r.get("be_moved"))
    any_tp_fired = sum(1 for r in rows if (r.get("tps_hit") or 0) > 0)

    out["leg_fires"] = {
        "tp1_fired": {"n": tp1_fired,
                      "pct": round(tp1_fired / n * 100, 1)},
        "tp2_fired": {"n": tp2_fired,
                      "pct": round(tp2_fired / n * 100, 1)},
        "tp3_fired": {"n": tp3_fired,
                      "pct": round(tp3_fired / n * 100, 1)},
        "be_moved":  {"n": be_moved,
                      "pct": round(be_moved / n * 100, 1)},
        "any_tp":    {"n": any_tp_fired,
                      "pct": round(any_tp_fired / n * 100, 1)},
        "interp": (
            "tp1_fired% should ROUGHLY match per-grade WR from paper "
            "if the methodology + execution are coherent. "
            "0% means TPs simply aren't being touched OR aren't "
            "filling on touch."),
    }

    # 3. TP-presence × outcome cross-tab. Group rows by (tp1_placed_bool,
    # tps_hit_bit0_bool, result). Tells us: of LOSSes, was the TP1
    # order even on the book? of WINs, did TP1 actually fill?
    cross: dict[str, dict] = {}
    for r in rows:
        result = r.get("result") or "(NULL)"
        tp1_on = bool(r.get("tp1_oid"))
        tp1_hit = bool(int(r.get("tps_hit") or 0) & 1)
        if tp1_on and tp1_hit:
            label = "TP1 placed + fired"
        elif tp1_on and not tp1_hit:
            label = "TP1 placed, never fired"
        elif not tp1_on and tp1_hit:
            label = "TP1 NOT placed but fired (?!)"
        else:
            label = "TP1 not placed, not fired"
        bucket = cross.setdefault(label, {"by_result": {}, "n": 0})
        bucket["n"] += 1
        bucket["by_result"][result] = bucket["by_result"].get(result, 0) + 1
    cross_out = []
    for label, b in sorted(cross.items(), key=lambda kv: -kv[1]["n"]):
        cross_out.append({
            "scenario": label,
            "n": b["n"],
            "pct": round(b["n"] / n * 100, 1),
            "by_result": b["by_result"],
        })
    out["tp1_state_by_outcome"] = cross_out

    # 4. Sample of rows with TP NOT placed — shows the error_msg if
    # the engine recorded one (e.g. "rejected: price too close to mark")
    no_tp_samples = []
    for r in rows:
        if not r.get("tp1_oid"):
            no_tp_samples.append({
                "dedup_key": r.get("alert_dedup_key"),
                "symbol": r.get("symbol"),
                "side": r.get("side"),
                "timeframe": r.get("timeframe"),
                "grade": r.get("grade"),
                "result": r.get("result"),
                "r_realized": r.get("r_realized"),
                "lo_status": r.get("lo_status"),
                "error_msg": r.get("error_msg"),
                "sl_placed": bool(r.get("sl_oid")),
                "entry": r.get("alert_entry"),
                "tp1": r.get("alert_tp1"),
                "avg_fill_price": r.get("avg_fill_price"),
            })
    out["sample_no_tp1_oid"] = no_tp_samples[:15]

    # 5. Engine config / mode timeline from admin_audit
    try:
        with dashboard_store._conn() as c:
            audit_rows = [dict(r) for r in c.execute(
                "SELECT ts, actor_ip, action, details, result "
                "FROM admin_audit "
                "WHERE ts >= ? "
                "  AND action IN ('engine_mode_change', "
                "                   'engine_config_update') "
                "ORDER BY ts ASC", [since]).fetchall()]
        # Distill config diffs so the operator doesn't have to read
        # a giant JSON blob — just show the keys that changed.
        timeline = []
        for r in audit_rows:
            try:
                details = json.loads(r.get("details") or "{}")
            except Exception:
                details = {}
            if r["action"] == "engine_config_update":
                before = details.get("before") or {}
                after = details.get("after") or {}
                diffs = {}
                for k in set(before) | set(after):
                    if before.get(k) != after.get(k):
                        diffs[k] = {"before": before.get(k),
                                    "after": after.get(k)}
                summary = (
                    "config: " + ", ".join(
                        f"{k}={v['before']!r}→{v['after']!r}"
                        for k, v in diffs.items())
                    if diffs else "config: (no change)")
            else:
                summary = (
                    "mode: " + str(details.get("mode") or details))
            timeline.append({
                "ts": r["ts"], "actor_ip": r["actor_ip"],
                "action": r["action"], "summary": summary,
                "result": r["result"],
            })
        out["engine_config_timeline"] = timeline
    except Exception:
        log.exception("audit_tp_placement: admin_audit query failed")
        out["engine_config_timeline"] = []

    # 6. Verdict synthesis
    verdict_lines: list[str] = []
    tp1_pct = out["leg_placement"]["tp1_placed"]["pct"]
    sl_pct = out["leg_placement"]["sl_placed"]["pct"]
    entry_pct = out["leg_placement"]["entry_filled"]["pct"]
    any_tp_pct = out["leg_fires"]["any_tp"]["pct"]

    if entry_pct < 100:
        verdict_lines.append(
            f"⚠ Entry fill rate {entry_pct}% (not 100). Some rows "
            "represent unfilled limits — verify these are 'Time-out' "
            "closes and not part of the loss count.")

    if tp1_pct == 0:
        verdict_lines.append(
            "🚨 0% of engine trades had a TP1 order placed on HL. "
            "Bracket placement is fully broken — likely a B3 "
            "tp1_oid wiring regression. Trades are running naked "
            "with SL only.")
    elif tp1_pct < 50:
        verdict_lines.append(
            f"🚨 Only {tp1_pct}% of engine trades had a TP1 order "
            "placed. Half the population is running with no TP1 "
            "leg — partial bracket placement bug. Check error_msg "
            "on the sample_no_tp1_oid rows.")
    elif tp1_pct < 95:
        verdict_lines.append(
            f"⚠ {tp1_pct}% TP1 placement rate (expected ~100%). "
            "Some legs are failing — investigate error_msg.")

    if sl_pct < 95 and entry_pct > 50:
        verdict_lines.append(
            f"🚨 SL placement rate {sl_pct}% — trades are running "
            "without a stop. This is the real risk hole.")

    if tp1_pct > 90 and any_tp_pct == 0:
        verdict_lines.append(
            "🚨 TP1 IS placed on HL but 0 TPs ever fired. Either "
            "the reconciler isn't observing fills (query_order_status "
            "regression), or price never reached TP in this window "
            "(check tp1_state_by_outcome — if 'TP1 placed, never "
            "fired' shows only LOSS results, it's regime, not a bug).")

    if out.get("engine_config_timeline"):
        verdict_lines.append(
            f"ℹ {len(out['engine_config_timeline'])} engine "
            "config/mode events in window — see timeline below to "
            "correlate with the bleed.")
    else:
        verdict_lines.append(
            "ℹ No engine config/mode changes in window — config has "
            "been static, so the bleed isn't a recent setting flip.")

    out["verdict"] = " ".join(verdict_lines) if verdict_lines else (
        "TP placement looks healthy; investigate elsewhere.")
    return out


@app.get("/admin/audit_tp_attribution")
async def admin_audit_tp_attribution(
    days: int = Query(30, ge=1, le=365),
    actor_ip: str = Depends(require_admin),
):
    """Diagnose reconciler tp-fill observability gaps.

    For every recently-closed engine trade, compare the recorded
    `live_orders.tps_hit` bitmap (which TPs the reconciler observed)
    against the EXPECTED bitmap inferred from `r_realized`. When the
    methodology produces +2.75R, all three TPs must have fired; if
    tps_hit only shows TP1+TP2 (binary 011 = 3), the reconciler
    missed the TP3 update.

    Expected R per outcome (engine splits 50/25/25 at TP1/TP2/TP3):
      - TP1 only (runner reverses to BE):  ~+1.00R
      - TP1 + TP2 (runner reverses to BE): ~+1.75R
      - TP1 + TP2 + TP3 (full run):        ~+2.75R
      - Direct SL:                          ~-1.00R

    Per row:
      - dedup_key, symbol, side, timeframe, opened_at, closed_at
      - result (WIN / LOSS / BREAKEVEN / ...)
      - r_realized
      - tps_hit (decimal + binary form for readability)
      - expected_tps_hit (decimal + binary, inferred from r_realized)
      - mismatch flag + reason

    Summary surfaces:
      - n_total closed engine trades
      - n_mismatched (tps_hit < expected)
      - dominant mismatch pattern (e.g., '15× TP3 missing on WIN trades')

    Strict channel, no synthetic imports, engine-only (must have a
    live_orders row — paper-tracker trades are excluded because they
    have no tps_hit to compare against).
    """
    since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()

    with journal_store._conn() as jc:
        jc.execute("ATTACH DATABASE ? AS dash",
                    [str(dashboard_store.db_path)])
        try:
            rows = jc.execute("""
                SELECT je.alert_dedup_key, je.opened_at, je.closed_at,
                       je.result, je.r_realized,
                       a.side, a.symbol, a.timeframe, a.grade,
                       lo.tps_hit, lo.be_moved
                FROM journal_entries je
                JOIN dash.alerts a ON a.dedup_key = je.alert_dedup_key
                JOIN (
                    SELECT alert_dedup_key, tps_hit, be_moved,
                           ROW_NUMBER() OVER (PARTITION BY alert_dedup_key
                                              ORDER BY id DESC) AS rn
                    FROM dash.live_orders
                ) lo ON lo.alert_dedup_key = je.alert_dedup_key AND lo.rn = 1
                WHERE je.closed_at >= ?
                  AND je.r_realized IS NOT NULL
                  AND a.channel = 'strict'
                  AND a.dedup_key NOT LIKE 'import:%'
            """, [since]).fetchall()
            rows = [dict(r) for r in rows]
        finally:
            jc.execute("DETACH DATABASE dash")

    out: dict[str, Any] = {
        "ok": True, "days": days, "since": since,
        "n_total": len(rows),
    }

    if not rows:
        out["verdict"] = (
            f"No engine closes in last {days}d — nothing to attribute.")
        return out

    def _expected_bits(r: float) -> int:
        """Infer which TP bits SHOULD be set given r_realized.
        Tolerance of ±0.3R around each threshold accommodates slippage
        and runner exits between targets.
          r >= +2.45R → 7 (TP1+TP2+TP3)
          r >= +1.45R → 3 (TP1+TP2)
          r >= +0.5R  → 1 (TP1 only / TP1+BE)
          else        → 0
        """
        if r is None:
            return 0
        if r >= 2.45:
            return 7
        if r >= 1.45:
            return 3
        if r >= 0.5:
            return 1
        return 0

    def _bits_str(n: int) -> str:
        return f"{n} ({n:03b})" if n is not None else "—"

    mismatched: list[dict] = []
    aligned: list[dict] = []
    missing_tp3_count = 0
    missing_tp2_count = 0
    missing_tp1_count = 0
    extra_bits_count = 0

    for r in rows:
        actual = int(r.get("tps_hit") or 0)
        r_real = float(r.get("r_realized") or 0)
        expected = _expected_bits(r_real)
        # A "missing bit" means expected has a bit that actual doesn't.
        # An "extra bit" means actual has one that expected doesn't —
        # usually fine (reconciler is more aggressive than R math).
        missing = expected & ~actual
        extra = actual & ~expected
        record = {
            "dedup_key": r.get("alert_dedup_key"),
            "symbol": r.get("symbol"),
            "side": r.get("side"),
            "timeframe": r.get("timeframe"),
            "grade": r.get("grade"),
            "opened_at": r.get("opened_at"),
            "closed_at": r.get("closed_at"),
            "result": r.get("result"),
            "r_realized": round(r_real, 3),
            "tps_hit_actual": actual,
            "tps_hit_actual_binary": f"{actual:03b}",
            "tps_hit_expected": expected,
            "tps_hit_expected_binary": f"{expected:03b}",
            "missing_bits": missing,
            "extra_bits": extra,
            "be_moved": bool(r.get("be_moved")),
        }
        if missing:
            if missing & 4: missing_tp3_count += 1
            if missing & 2: missing_tp2_count += 1
            if missing & 1: missing_tp1_count += 1
            mismatched.append(record)
        else:
            if extra:
                extra_bits_count += 1
            aligned.append(record)

    out["n_mismatched"] = len(mismatched)
    out["n_aligned"] = len(aligned)
    out["missing_tp3_count"] = missing_tp3_count
    out["missing_tp2_count"] = missing_tp2_count
    out["missing_tp1_count"] = missing_tp1_count
    out["extra_bits_count"] = extra_bits_count

    # Sort mismatched newest-first, cap to 50 — enough for the
    # operator to see patterns without bloating the response.
    mismatched.sort(key=lambda x: x.get("closed_at") or "", reverse=True)
    out["mismatched_sample"] = mismatched[:50]

    # Verdict synthesis
    verdict_lines: list[str] = []
    pct_mis = round(len(mismatched) / len(rows) * 100, 1) if rows else 0

    if not mismatched:
        verdict_lines.append(
            f"✅ All {len(rows)} closed engine trades have tps_hit "
            "consistent with their r_realized. Reconciler is observing "
            "TP fills correctly.")
    else:
        verdict_lines.append(
            f"⚠ {len(mismatched)}/{len(rows)} ({pct_mis}%) closed "
            "trades have tps_hit BELOW what r_realized implies — "
            "reconciler likely missed TP-fill updates on those.")

    if missing_tp3_count >= 1:
        verdict_lines.append(
            f"🚨 {missing_tp3_count} trades hit TP3 (r >= +2.45R) but "
            "tps_hit doesn't show bit 2 (TP3). This is the canonical "
            "reconciler miss — TP3 trigger fires on HL, position closes "
            "in profit, reconciler writes 'WIN' but doesn't observe the "
            "TP3 leg's fill before the position disappears.")

    if missing_tp2_count >= 1:
        verdict_lines.append(
            f"⚠ {missing_tp2_count} trades reached TP2 (r >= +1.45R) "
            "without bit 1 (TP2) set. Same observability gap, one TP "
            "earlier.")

    if missing_tp1_count >= 1:
        verdict_lines.append(
            f"⚠ {missing_tp1_count} trades reached TP1 (r >= +0.5R) "
            "without bit 0 (TP1) set. Rare but worth investigating.")

    if extra_bits_count >= 3 and not missing_tp3_count and not missing_tp2_count:
        verdict_lines.append(
            f"ℹ {extra_bits_count} trades have MORE bits set than "
            "r_realized would imply — this is benign (reconciler "
            "observed fills then the runner reversed on the next leg, "
            "leaving the bit set but cutting profit).")

    if mismatched:
        verdict_lines.append(
            "Fix path: reconciler should re-query all TP order statuses "
            "before writing the close — currently it may write the "
            "journal close while leg trigger fills are still in flight.")

    out["verdict"] = " ".join(verdict_lines)

    return out


@app.post("/admin/fix_tp_attribution")
async def admin_fix_tp_attribution(
    days: int = Query(30, ge=1, le=365),
    dry_run: bool = Query(True),
    dedup_key: str | None = Query(
        None,
        description="If set, only fix THIS specific trade. Otherwise "
                    "bulk-fix every mismatched trade in the window."),
    actor_ip: str = Depends(require_admin),
):
    """Apply the TP Attribution audit's findings: for each engine
    close where tps_hit BELOW what r_realized implies, set tps_hit
    to the expected value derived from r_realized.

    Use case: the reconciler fix only prevents FUTURE mismatches.
    For historical trades that already have wrong tps_hit (e.g., +2.70R
    WIN with tps_hit=3 instead of 7), this endpoint backfills the
    correct bitmap so the TP Progression Funnel and Trade Outcomes
    Detail attribute the trade to its actual TP bucket.

    Methodology math (same as /admin/audit_tp_attribution):
      r >= +2.45R  →  set tps_hit = 7 (TP1+TP2+TP3 full run)
      r >= +1.45R  →  set tps_hit = 3 (TP1+TP2)
      r >= +0.5R   →  set tps_hit = 1 (TP1 only / TP1+BE)
      r <  +0.5R   →  no change (loss path doesn't need backfill)

    Only RAISES bits — never clears existing bits. If actual tps_hit
    has MORE bits than expected (rare; benign), leaves alone.

    Strict + engine-only. Dry-run by default."""
    since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()

    where_dedup = ""
    where_params: list[Any] = [since]
    if dedup_key:
        where_dedup = " AND je.alert_dedup_key = ? "
        where_params.append(dedup_key)

    with journal_store._conn() as jc:
        jc.execute("ATTACH DATABASE ? AS dash",
                    [str(dashboard_store.db_path)])
        try:
            rows = jc.execute(f"""
                SELECT je.alert_dedup_key, je.r_realized, je.result,
                       je.closed_at, a.side, a.symbol, a.timeframe,
                       lo.id AS lo_id, lo.tps_hit
                FROM journal_entries je
                JOIN dash.alerts a ON a.dedup_key = je.alert_dedup_key
                JOIN (
                    SELECT alert_dedup_key, id, tps_hit,
                           ROW_NUMBER() OVER (PARTITION BY alert_dedup_key
                                              ORDER BY id DESC) AS rn
                    FROM dash.live_orders
                ) lo ON lo.alert_dedup_key = je.alert_dedup_key AND lo.rn = 1
                WHERE je.closed_at >= ?
                  AND je.r_realized IS NOT NULL
                  AND a.channel = 'strict'
                  AND a.dedup_key NOT LIKE 'import:%'
                  {where_dedup}
            """, where_params).fetchall()
            rows = [dict(r) for r in rows]
        finally:
            jc.execute("DETACH DATABASE dash")

    def _expected_bits(r: float) -> int:
        if r is None:
            return 0
        if r >= 2.45:
            return 7
        if r >= 1.45:
            return 3
        if r >= 0.5:
            return 1
        return 0

    fixes: list[dict] = []
    skipped: list[dict] = []
    errors: list[str] = []

    for r in rows:
        actual = int(r.get("tps_hit") or 0)
        r_real = float(r.get("r_realized") or 0)
        expected = _expected_bits(r_real)
        # Only fix when expected has bits actual doesn't (missing bits).
        # NEVER clear bits — if actual has MORE than expected, leave alone
        # (the reconciler observed something the R math didn't capture,
        # which is benign).
        missing = expected & ~actual
        if not missing:
            skipped.append({
                "dedup_key": r.get("alert_dedup_key"),
                "symbol": r.get("symbol"),
                "r_realized": round(r_real, 3),
                "actual": actual,
                "expected": expected,
                "reason": "no missing bits",
            })
            continue
        new_tps_hit = actual | expected  # union; never clear
        change = {
            "dedup_key": r.get("alert_dedup_key"),
            "symbol": r.get("symbol"),
            "side": r.get("side"),
            "timeframe": r.get("timeframe"),
            "r_realized": round(r_real, 3),
            "result": r.get("result"),
            "tps_hit_before": actual,
            "tps_hit_before_binary": f"{actual:03b}",
            "tps_hit_after": new_tps_hit,
            "tps_hit_after_binary": f"{new_tps_hit:03b}",
            "bits_set": missing,
            "bits_set_binary": f"{missing:03b}",
        }
        if dry_run:
            fixes.append({**change, "would_fix": True})
            continue
        try:
            with dashboard_store._conn() as dc:
                dc.execute(
                    "UPDATE live_orders SET tps_hit = ? WHERE id = ?",
                    [new_tps_hit, r.get("lo_id")])
            fixes.append({**change, "fixed": True})
        except Exception as e:
            errors.append(
                f"{r.get('alert_dedup_key')}: {type(e).__name__}: {e}")
            log.exception("fix_tp_attribution: update failed for %s",
                          r.get("alert_dedup_key"))

    if not dry_run:
        dashboard_store.log_admin_action(
            "fix_tp_attribution", actor_ip,
            details={"days": days, "dedup_key_filter": dedup_key,
                      "fixed": len(fixes), "skipped": len(skipped),
                      "errors": len(errors)},
        )

    return {
        "ok": True, "dry_run": dry_run, "days": days,
        "n_total": len(rows),
        "n_fixed": len(fixes), "n_skipped": len(skipped),
        "n_errors": len(errors),
        "fixes": fixes,
        "skipped_sample": skipped[:10],
        "errors": errors,
        "hint": ("Re-run /admin/audit_tp_attribution after this completes "
                 "— mismatched count should drop to ~0. The TP Progression "
                 "Funnel re-attributes trades on the next page load."),
    }


@app.get("/admin/audit_side_bias")
async def admin_audit_side_bias(
    days: int = Query(14, ge=1, le=365),
    actor_ip: str = Depends(require_admin),
):
    """Walk the full pipeline and report LONG vs SHORT distribution at
    every stage, so the operator can pinpoint where any side bias
    enters (detector / engine gate / actual fills / outcomes).

    Stages:
      1. detected:   alerts table (every FULL_SETUP the detector fired)
      2. graded:     alerts table, grouped by AI grade
      3. tradeable:  alerts where engine produced ANY result row
                     (executed_setups row exists)
      4. placed:     executed_setups rows with result='placed' or
                     starts with 'pending' (engine actually placed)
      5. rejected:   executed_setups rows starting with 'rejected:'
                     grouped by reason × side
      6. filled:     live_orders rows with status='filled' or 'closed'
      7. closed:     journal_entries with r_realized set, by outcome

    Verdict logic:
      - If detected ratio is close to 50/50 but later stages drift
        long, the BIAS comes from grading / engine / market regime
        filtering shorts post-detection.
      - If detected is already lopsided, it's either the detector
        or the market regime (sweeps below lows are more common in
        an uptrend, sweeps above highs in a downtrend).

    All metrics scoped to the strict channel by default (the channel
    the operator actually trades). Loose alerts are research-only and
    would muddy the audit.
    """
    since = (datetime.now(timezone.utc)
             - timedelta(days=days)).isoformat()

    def _side_split(rows: list[dict], key: str = "side") -> dict:
        longs = sum(1 for r in rows if (r.get(key) or "").upper() == "LONG")
        shorts = sum(1 for r in rows if (r.get(key) or "").upper() == "SHORT")
        unknown = len(rows) - longs - shorts
        total = longs + shorts
        return {
            "long": longs, "short": shorts, "unknown": unknown,
            "total_with_side": total,
            "long_pct": round(longs / total * 100, 1) if total else 0,
            "short_pct": round(shorts / total * 100, 1) if total else 0,
        }

    out: dict[str, Any] = {"ok": True, "days": days, "since": since}

    # Stage 1+2: detected + graded (alerts table, strict only)
    with dashboard_store._conn() as c:
        all_alerts = [dict(r) for r in c.execute(
            "SELECT dedup_key, side, grade, level_name, symbol, timeframe "
            "FROM alerts "
            "WHERE ts >= ? AND channel = 'strict' "
            "  AND dedup_key NOT LIKE 'import:%' "
            "ORDER BY ts DESC", [since]).fetchall()]
    out["detected"] = _side_split(all_alerts)
    by_grade: dict[str, dict] = {}
    for grade in ("A+", "A", "B", "C", "Fail", "(none)"):
        bucket = [a for a in all_alerts
                  if (a.get("grade") or "(none)") == grade]
        if bucket:
            by_grade[grade] = _side_split(bucket)
    out["detected_by_grade"] = by_grade

    # Per-level-name split — exposes "all the long alerts came from
    # Asian Low (London sweep)" vs "shorts came from Asian High..."
    by_level: dict[str, dict] = {}
    for a in all_alerts:
        lv = a.get("level_name") or "(none)"
        by_level.setdefault(lv, []).append(a)
    out["detected_by_level"] = {
        lv: _side_split(rows) for lv, rows in by_level.items()
    }

    # Stage 3+4+5: engine decisions (executed_setups joined to alerts)
    with dashboard_store._conn() as c:
        engine_rows = [dict(r) for r in c.execute(
            "SELECT a.dedup_key, a.side, a.grade, es.result, es.details "
            "FROM alerts a "
            "JOIN executed_setups es ON es.alert_dedup_key = a.dedup_key "
            "WHERE a.ts >= ? AND a.channel = 'strict' "
            "  AND a.dedup_key NOT LIKE 'import:%' "
            "ORDER BY a.ts DESC", [since]).fetchall()]
    out["tradeable"] = _side_split(engine_rows)
    placed = [r for r in engine_rows
              if (r.get("result") or "").startswith(("placed", "pending"))]
    rejected = [r for r in engine_rows
                if (r.get("result") or "").startswith("rejected:")]
    out["placed"] = _side_split(placed)
    out["rejected_overall"] = _side_split(rejected)

    # Receiver-side rejections (BEFORE engine) — entry_unreachable
    # and similar drops written to rejected_alerts. These are
    # invisible to the executed_setups-based funnel above. In a
    # trending tape, this gate often kills SHORTs (or LONGs)
    # whose thesis is playing out fast — the FVG entry is
    # already too far from current to plausibly retrace.
    try:
        with journal_store._conn() as jc:
            recv_rows = [dict(r) for r in jc.execute(
                "SELECT side, reason "
                "FROM rejected_alerts "
                "WHERE ts >= ? AND channel = 'strict'",
                [since]).fetchall()]
        out["receiver_rejected_overall"] = _side_split(recv_rows)
        # Group by reason prefix (entry_unreachable, late_fire, etc.)
        by_recv_reason: dict[str, list] = {}
        for r in recv_rows:
            reason_full = r.get("reason") or "unknown"
            # Take first colon-prefix as the bucket name
            bucket = reason_full.split(":", 1)[0].strip() or "unknown"
            by_recv_reason.setdefault(bucket, []).append(r)
        out["receiver_rejected_by_reason"] = {
            bucket: _side_split(rows)
            for bucket, rows in sorted(by_recv_reason.items(),
                                        key=lambda kv: -len(kv[1]))
        }
    except Exception:
        log.exception("audit_side_bias: rejected_alerts query failed")
        out["receiver_rejected_overall"] = {"long": 0, "short": 0,
                                              "total_with_side": 0,
                                              "long_pct": 0, "short_pct": 0}
        out["receiver_rejected_by_reason"] = {}

    # Reject reasons × side — reveals if shorts are getting rejected
    # at a specific gate (sl_too_tight, strategy_not_enabled, etc.)
    rej_by_reason: dict[str, dict] = {}
    for r in rejected:
        reason = (r.get("result") or "")[len("rejected:"):].split(":", 1)[0].strip()
        reason = reason or "unknown"
        rej_by_reason.setdefault(reason, []).append(r)
    out["rejected_by_reason"] = {
        reason: _side_split(rows)
        for reason, rows in sorted(rej_by_reason.items(),
                                    key=lambda kv: -len(kv[1]))
    }

    # Engine mode change timeline — explains gaps where alerts fired
    # but no executed_setups row was written (mode='off' returns
    # None silently). Pull from admin_audit.
    try:
        with dashboard_store._conn() as c:
            mode_changes = [dict(r) for r in c.execute(
                "SELECT ts, action, actor_ip, details "
                "FROM admin_audit "
                "WHERE ts >= ? AND action = 'engine_mode_change' "
                "ORDER BY ts ASC", [since]).fetchall()]
        out["engine_mode_changes"] = mode_changes
    except Exception:
        log.exception("audit_side_bias: admin_audit query failed")
        out["engine_mode_changes"] = []

    # Missing alerts: those that fired (in `alerts`) but have NO
    # executed_setups row AND are NOT in rejected_alerts. These got
    # silently dropped — most likely the engine was in mode='off'
    # when they arrived, OR they were duplicate dedup_keys claimed
    # by a prior call to process_alert. Surface their TF/grade/side
    # breakdown so the operator can correlate with mode-change times.
    with dashboard_store._conn() as c:
        missing_rows = [dict(r) for r in c.execute("""
            SELECT a.dedup_key, a.ts, a.side, a.grade, a.timeframe
            FROM alerts a
            WHERE a.ts >= ? AND a.channel = 'strict'
              AND a.dedup_key NOT LIKE 'import:%'
              AND NOT EXISTS (
                  SELECT 1 FROM executed_setups es
                  WHERE es.alert_dedup_key = a.dedup_key
              )
            ORDER BY a.ts ASC
        """, [since]).fetchall()]
    # Cross-reference: exclude alerts that ARE in rejected_alerts
    # (entry_unreachable etc. — those didn't reach engine for a
    # legitimate reason, not silent drop).
    try:
        with journal_store._conn() as jc:
            recv_rejected_dks = {
                r["alert_dedup_key"] for r in jc.execute(
                    "SELECT DISTINCT alert_dedup_key FROM rejected_alerts "
                    "WHERE ts >= ?", [since]).fetchall()
            }
    except Exception:
        recv_rejected_dks = set()
    truly_missing = [r for r in missing_rows
                     if r["dedup_key"] not in recv_rejected_dks]
    out["alerts_with_no_engine_row"] = _side_split(truly_missing)
    # Per-TF breakdown of missing — reveals if the strategy allowlist
    # is excluding some (TF, ch) pairs
    by_tf: dict[str, dict] = {}
    for r in truly_missing:
        tf = r.get("timeframe") or "(none)"
        by_tf.setdefault(tf, []).append(r)
    out["alerts_with_no_engine_row_by_tf"] = {
        tf: _side_split(rows) for tf, rows in sorted(by_tf.items())
    }

    # Stage 6: filled (live_orders × alerts)
    with dashboard_store._conn() as c:
        filled_rows = [dict(r) for r in c.execute(
            "SELECT a.dedup_key, a.side, lo.status "
            "FROM alerts a "
            "JOIN live_orders lo ON lo.alert_dedup_key = a.dedup_key "
            "WHERE a.ts >= ? AND a.channel = 'strict' "
            "  AND a.dedup_key NOT LIKE 'import:%' "
            "  AND lo.status IN ('filled', 'closed') ",
            [since]).fetchall()]
    out["filled"] = _side_split(filled_rows)

    # Stage 7: closed trades + WR by side
    with journal_store._conn() as jc:
        jc.execute("ATTACH DATABASE ? AS dash",
                    [str(dashboard_store.db_path)])
        try:
            closed_rows = [dict(r) for r in jc.execute("""
                SELECT a.side, je.r_realized, je.result
                FROM journal_entries je
                JOIN dash.alerts a ON a.dedup_key = je.alert_dedup_key
                WHERE je.closed_at >= ?
                  AND je.r_realized IS NOT NULL
                  AND a.channel = 'strict'
                  AND a.dedup_key NOT LIKE 'import:%'
                  AND EXISTS (
                      SELECT 1 FROM dash.live_orders lo
                      WHERE lo.alert_dedup_key = je.alert_dedup_key
                  )
            """, [since]).fetchall()]
        finally:
            jc.execute("DETACH DATABASE dash")
    out["closed"] = _side_split(closed_rows)
    # WR + total R per side on closed trades
    def _outcome_summary(rows: list[dict]) -> dict:
        wins = sum(1 for r in rows if (r.get("r_realized") or 0) > 0)
        losses = sum(1 for r in rows if (r.get("r_realized") or 0) < 0)
        total_r = round(sum((r.get("r_realized") or 0) for r in rows), 2)
        decided = wins + losses
        return {
            "n": len(rows), "wins": wins, "losses": losses,
            "win_rate": round(wins / decided * 100, 1) if decided else 0,
            "total_r": total_r,
        }
    out["closed_by_side"] = {
        "LONG": _outcome_summary([r for r in closed_rows
                                    if (r.get("side") or "").upper() == "LONG"]),
        "SHORT": _outcome_summary([r for r in closed_rows
                                     if (r.get("side") or "").upper() == "SHORT"]),
    }

    # Verdict — interpret the bias-entry-point from the per-stage data
    verdict_lines: list[str] = []
    det = out["detected"]
    if det["total_with_side"] < 5:
        verdict_lines.append(
            f"⚠ Too few alerts ({det['total_with_side']}) in {days}d to "
            "make a confident verdict. Widen the window.")
    else:
        det_long_pct = det["long_pct"]
        if 40 <= det_long_pct <= 60:
            verdict_lines.append(
                f"✅ Detector is balanced — {det_long_pct}% LONG out of "
                f"{det['total_with_side']} alerts.")
        elif det_long_pct > 60:
            verdict_lines.append(
                f"⚠ Detector skew: {det_long_pct}% LONG out of "
                f"{det['total_with_side']} alerts. The market regime is "
                "producing more sweep-below-low patterns. Check the "
                "level breakdown below for which level type is "
                "dominating.")
        else:
            verdict_lines.append(
                f"⚠ Detector skew: {100 - det_long_pct}% SHORT out of "
                f"{det['total_with_side']} alerts. Market is producing "
                "more sweep-above-high patterns.")

    placed_data = out["placed"]
    if placed_data["total_with_side"] >= 4:
        diff = placed_data["long_pct"] - det["long_pct"]
        if abs(diff) > 20:
            verdict_lines.append(
                f"🚨 Engine + receiver filters are amplifying the skew: "
                f"detection is {det['long_pct']}% LONG but placed trades "
                f"are {placed_data['long_pct']}% LONG (delta {diff:+.0f}pp). "
                "Check rejected_by_reason (engine-side) AND "
                "receiver_rejected_by_reason (pre-engine) below.")
        else:
            verdict_lines.append(
                f"✅ Engine treats both sides ~equally (placed "
                f"{placed_data['long_pct']}% LONG vs detected "
                f"{det['long_pct']}% LONG).")

    # Receiver-side bias check (the hidden filter)
    recv = out.get("receiver_rejected_overall") or {}
    if recv.get("total_with_side", 0) >= 5:
        recv_short_pct = recv.get("short_pct") or 0
        det_short_pct = det.get("short_pct") or 0
        # Disproportionate filtering: SHORTs are <20% of detections but
        # >50% of receiver rejections (or vice versa)
        if det_short_pct > 0 and recv_short_pct >= det_short_pct * 1.5:
            verdict_lines.append(
                f"🚨 PRE-ENGINE FILTER BIAS: SHORTs are "
                f"{det_short_pct:.0f}% of detections but "
                f"{recv_short_pct:.0f}% of receiver-side rejections "
                f"(entry_unreachable / late_fire / etc). In a trending "
                "tape this happens when the FVG entry is too far from "
                "current price by the time the receiver processes it — "
                "the SHORTs that would have worked are getting filtered "
                "because the thesis already played out. Loosen "
                "MAX_ENTRY_DIST_R env var to let more through.")
        elif det_short_pct > 0 and recv_short_pct < det_short_pct * 0.5:
            verdict_lines.append(
                f"🚨 PRE-ENGINE FILTER BIAS: LONGs disproportionately "
                f"filtered ({100-det_short_pct:.0f}% of detections but "
                f"{100-recv_short_pct:.0f}% of receiver rejections).")
    out["verdict"] = " ".join(verdict_lines)

    return out


@app.post("/admin/sync_shadow_trades")
async def admin_sync_shadow_trades(
    dry_run: bool = Query(True),
    days: int = Query(90, ge=1, le=365),
    actor_ip: str = Depends(require_admin),
):
    """Reconcile the Journal's 'What If' section (shadow_trades) against
    the source of truth (Fail-graded alerts). Drift sources:

      A. Fail-graded alerts with no matching shadow_trades row
         (= the receiver crashed mid-flow, or the alert arrived via
         a path that bypasses /tv like backfill or import_hl_positions)
      B. shadow_trades rows with NULL entry/sl/tp1 (the monitor's
         evaluator skips these so they sit OPEN forever, inflating
         the 'still open' count and never producing a hypothetical R)

    Dry-run reports both categories with samples. Apply mode:
      - For (A): inserts the missing shadow_trades row
      - For (B): deletes the dud rows (they have no recoverable data)

    Audited."""
    since = (datetime.now(timezone.utc)
             - timedelta(days=days)).isoformat()
    out: dict[str, Any] = {"ok": True, "dry_run": dry_run, "days": days}

    with journal_store._conn() as jc:
        jc.execute("ATTACH DATABASE ? AS dash",
                    [str(dashboard_store.db_path)])
        try:
            # (A) Find Fail-graded alerts that don't have a shadow row
            missing = jc.execute("""
                SELECT a.dedup_key, a.ts, a.symbol, a.side, a.timeframe,
                       a.channel, a.grade, a.grade_confidence,
                       a.entry, a.sl, a.tp1, a.tp2, a.tp3, a.level_name
                FROM dash.alerts a
                WHERE a.grade = 'Fail'
                  AND a.ts >= ?
                  AND NOT EXISTS (
                      SELECT 1 FROM shadow_trades s
                      WHERE s.alert_dedup_key = a.dedup_key
                  )
                ORDER BY a.ts DESC
            """, [since]).fetchall()
            missing = [dict(r) for r in missing]

            # Of those, how many ALSO have the geometry needed for the
            # monitor to evaluate them? Rows without entry/sl/tp1 can't
            # be tracked even if we insert them.
            insertable = [r for r in missing
                          if r.get("entry") is not None
                          and r.get("sl") is not None
                          and r.get("tp1") is not None
                          and r.get("side") in ("LONG", "SHORT")]
            untrackable = [r for r in missing
                           if r not in insertable]

            # (B) Find existing shadow rows with NULL geometry — the
            # monitor's filter at list_open_shadow_trades drops them
            # so they sit OPEN forever, inflating the "still open" count
            duds = jc.execute("""
                SELECT alert_dedup_key, opened_at, symbol, side,
                       timeframe, entry, sl, tp1
                FROM shadow_trades
                WHERE closed_at IS NULL
                  AND opened_at >= ?
                  AND (entry IS NULL OR sl IS NULL OR tp1 IS NULL
                       OR side NOT IN ('LONG', 'SHORT'))
                ORDER BY opened_at DESC
            """, [since]).fetchall()
            duds = [dict(r) for r in duds]

            out["missing_count"] = len(missing)
            out["insertable_count"] = len(insertable)
            out["untrackable_count"] = len(untrackable)
            out["duds_count"] = len(duds)
            out["sample_insertable"] = insertable[:20]
            out["sample_untrackable"] = untrackable[:10]
            out["sample_duds"] = duds[:10]

            if dry_run:
                out["hint"] = (
                    "Re-run with dry_run=false to apply: inserts "
                    "the insertable rows + deletes the duds. "
                    "Untrackable rows are reported but not touched "
                    "(no entry/sl/tp1 to recover).")
                return out

            # Apply: insert missing, delete duds
            now_iso = datetime.now(timezone.utc).isoformat()
            inserted = 0
            for r in insertable:
                try:
                    jc.execute(
                        "INSERT OR IGNORE INTO shadow_trades "
                        "(alert_dedup_key, symbol, side, timeframe, "
                        " channel, grade, grade_confidence, entry, sl, "
                        " tp1, tp2, tp3, level_name, opened_at) "
                        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        [r["dedup_key"], r["symbol"], r["side"],
                          r["timeframe"], r["channel"], r["grade"],
                          r["grade_confidence"], r["entry"], r["sl"],
                          r["tp1"], r["tp2"], r["tp3"],
                          r["level_name"], r.get("ts") or now_iso])
                    inserted += 1
                except Exception:
                    log.exception(
                        "sync_shadow_trades: insert failed for %s",
                        r["dedup_key"])

            deleted = 0
            if duds:
                dks = [r["alert_dedup_key"] for r in duds]
                for i in range(0, len(dks), 500):
                    chunk = dks[i:i+500]
                    placeholders = ",".join("?" * len(chunk))
                    cur = jc.execute(
                        f"DELETE FROM shadow_trades "
                        f"WHERE alert_dedup_key IN ({placeholders}) "
                        f"  AND (entry IS NULL OR sl IS NULL "
                        f"       OR tp1 IS NULL "
                        f"       OR side NOT IN ('LONG', 'SHORT'))",
                        chunk)
                    deleted += cur.rowcount

            out["inserted"] = inserted
            out["deleted_duds"] = deleted
        finally:
            jc.execute("DETACH DATABASE dash")

    dashboard_store.log_admin_action(
        "sync_shadow_trades", actor_ip,
        details={"inserted": out.get("inserted", 0),
                  "deleted_duds": out.get("deleted_duds", 0),
                  "untrackable": out.get("untrackable_count", 0)},
    )
    out["hint"] = ("What If section now reflects all Fail-graded "
                    "alerts that have evaluable geometry. The next "
                    "monitor tick will evaluate the newly-inserted "
                    "rows against current candles.")
    return out


@app.post("/admin/purge_paper_closes")
async def admin_purge_paper_closes(
    dry_run: bool = Query(True),
    older_than_hours: int = Query(0, ge=0, le=24*365,
        description="Only purge rows closed more than this many hours ago. "
                    "0 = no age cutoff (every paper-only close eligible)."),
    actor_ip: str = Depends(require_admin),
):
    """Hard-delete journal_entries rows that came from TradeMonitor's
    candle-touch paper-tracking (result_source='monitor') AND have
    no matching live_orders row — i.e., the engine never traded the
    alert but the monitor still wrote a phantom -1R close when price
    touched the recorded SL.

    These rows are pure noise: they describe outcomes for alerts that
    never made it to HL, and now that Recently Closed defaults to
    'engine traded only' source they're already hidden. Purging
    removes them from the journal entirely so even the 'All alerts'
    view stays clean.

    Safety:
      - Only touches result_source='monitor' rows (never engine closes)
      - Only when live_orders has no matching row (never traded)
      - Closed_at must be present (only resolved rows; never deletes
        an open journal)
      - Audited

    Dry-run by default. Returns counts + sample of what would be
    deleted so you can verify before applying.
    """
    cutoff = (datetime.now(timezone.utc)
              - timedelta(hours=older_than_hours))
    cutoff_iso = cutoff.isoformat()
    with journal_store._conn() as jc:
        jc.execute("ATTACH DATABASE ? AS dash",
                    [str(dashboard_store.db_path)])
        try:
            rows = jc.execute("""
                SELECT je.alert_dedup_key, je.closed_at, je.r_realized,
                       je.result, je.result_source, je.net_pnl_usd,
                       a.symbol, a.side, a.timeframe, a.channel
                FROM journal_entries je
                LEFT JOIN dash.alerts a ON a.dedup_key = je.alert_dedup_key
                WHERE je.closed_at IS NOT NULL
                  AND je.result_source = 'monitor'
                  AND je.closed_at <= ?
                  AND NOT EXISTS (
                      SELECT 1 FROM dash.live_orders lo
                      WHERE lo.alert_dedup_key = je.alert_dedup_key
                  )
                ORDER BY je.closed_at DESC
            """, [cutoff_iso]).fetchall()
            rows = [dict(r) for r in rows]

            if dry_run:
                # Bucket the candidates by result for an at-a-glance
                # summary — most should be -1R "SL hit" / "SL hit
                # (pullback)" but the operator should see the mix.
                by_result: dict[str, int] = {}
                total_r = 0.0
                for r in rows:
                    by_result[r.get("result") or "(null)"] = (
                        by_result.get(r.get("result") or "(null)", 0) + 1)
                    try:
                        total_r += float(r.get("r_realized") or 0)
                    except (TypeError, ValueError):
                        pass
                return {
                    "ok": True, "dry_run": True,
                    "candidates_count": len(rows),
                    "by_result": dict(sorted(
                        by_result.items(), key=lambda kv: -kv[1])),
                    "phantom_r_sum": round(total_r, 2),
                    "sample": rows[:30],
                    "hint": ("Re-run with dry_run=false to delete. "
                              "Safe — only touches result_source='monitor' "
                              "rows that have NO live_orders match."),
                }

            # Apply: delete the rows
            deleted_count = 0
            if rows:
                dedup_keys = [r["alert_dedup_key"] for r in rows]
                # Chunked DELETE to avoid SQLite parameter limit (999)
                for i in range(0, len(dedup_keys), 500):
                    chunk = dedup_keys[i:i+500]
                    placeholders = ",".join("?" * len(chunk))
                    cur = jc.execute(
                        f"DELETE FROM journal_entries "
                        f"WHERE alert_dedup_key IN ({placeholders}) "
                        f"  AND result_source = 'monitor'",
                        chunk)
                    deleted_count += cur.rowcount
        finally:
            jc.execute("DETACH DATABASE dash")

    dashboard_store.log_admin_action(
        "purge_paper_closes", actor_ip,
        details={"deleted": deleted_count,
                  "older_than_hours": older_than_hours},
    )
    return {
        "ok": True, "dry_run": False,
        "deleted_count": deleted_count,
        "hint": ("Recently Closed is now scrubbed of phantom paper "
                  "closes. Refresh the dashboard to confirm."),
    }


@app.post("/admin/close_orphan_journals")
async def admin_close_orphan_journals(
    dry_run: bool = Query(True),
    max_age_minutes: int = Query(30, ge=0, le=60*24*90,
        description="Only close orphans whose journal opened >= this many minutes ago. "
                    "0 = no age guard (immediate close eligible)."),
    actor_ip: str = Depends(require_admin),
):
    """Close journal entries that appear open in 📍 Open Positions but
    aren't backed by any live HL position (and aren't backed by an
    active live_orders row). These are 'glitched' / 'orphan' rows that
    survived past their actual close — typical causes:
      - reconciler restarted before stamping the journal close
      - manual close on HL UI without the close being reconciled
      - import flow that landed in a journal-open state but the HL
        position was never opened

    Safety:
      1. live_orders most-recent row must be terminal (closed /
         cancelled / rejected / error) OR not exist at all
      2. The journal must be at least max_age_minutes old (default 30
         min) — protects fresh trades the engine just placed
      3. HL must show NO open position for the (sub, coin) — if HL
         still has a position, it's not an orphan; route to
         /admin/reopen_active_journals instead

    Dry-run by default. Returns the candidate list with reasoning so
    you can verify before applying. Closes as
    result='Orphan - HL position not found' with r_realized=0.
    """
    engine = getattr(app.state, "engine", None)
    if engine is None:
        raise HTTPException(503, "engine not initialized")
    clients = await _fetch_engine_clients(engine)
    if not clients:
        return {"ok": False, "error": "no HL clients available"}

    # Pull live HL positions concurrently per sub. Capture direction
    # (LONG / SHORT from szi sign) so we can match correctly — without
    # this, an ETH LONG position on sub=2 would falsely match every
    # ETH SHORT journal on the same sub, hiding real ghosts.
    async def _fetch_pos(sid, c):
        try:
            pp = await c.list_open_positions()
            by_coin: dict[str, str] = {}
            for p in (pp or []):
                coin_key = str(p.get("coin", ""))
                try:
                    szi = float(p.get("szi", 0) or 0)
                except (TypeError, ValueError):
                    szi = 0.0
                if not coin_key or szi == 0:
                    continue
                by_coin[coin_key] = "LONG" if szi > 0 else "SHORT"
            return sid, by_coin, None
        except Exception as e:
            return sid, {}, f"{type(e).__name__}: {e}"
    results = await asyncio.gather(
        *(_fetch_pos(sid, c) for sid, c in clients.items()),
        return_exceptions=False,
    )
    # hl_positions_by_sub[sub_id][coin] -> "LONG"/"SHORT"
    hl_positions_by_sub: dict[Any, dict[str, str]] = {}
    fetch_errors: list[str] = []
    subs_with_fetch_error: set = set()
    for sid, by_coin, err in results:
        if err:
            fetch_errors.append(f"sub={sid}: {err}")
            subs_with_fetch_error.add(sid)
        hl_positions_by_sub[sid] = by_coin

    # Open journals + their most-recent live_orders status + alert info.
    # NO opened_at filter at the SQL level — surface every open journal
    # in the diagnostic so the operator can see which ones are too
    # young to close. Age guard is applied per-candidate below.
    now = datetime.now(timezone.utc)
    cutoff_dt = now - timedelta(minutes=max_age_minutes)
    with journal_store._conn() as jc:
        jc.execute(f"ATTACH DATABASE ? AS dash",
                    [str(dashboard_store.db_path)])
        try:
            # LEFT JOIN to alerts so journals whose alerts row is
            # missing (orphan journals — common cause of the same
            # ghost-position drift this endpoint fixes) still get
            # inspected. Symbol/side/timeframe is then parsed from
            # the dedup_key prefix as fallback.
            rows = jc.execute("""
                SELECT je.alert_dedup_key, je.opened_at,
                       a.symbol, a.side, a.timeframe, a.channel,
                       lo.status AS lo_status,
                       lo.sub_account_id AS lo_sub_id
                FROM journal_entries je
                LEFT JOIN dash.alerts a ON a.dedup_key = je.alert_dedup_key
                LEFT JOIN (
                    SELECT alert_dedup_key, status, sub_account_id, symbol,
                           ROW_NUMBER() OVER (PARTITION BY alert_dedup_key
                                              ORDER BY id DESC) AS rn
                    FROM dash.live_orders
                ) lo ON lo.alert_dedup_key = je.alert_dedup_key AND lo.rn = 1
                WHERE je.closed_at IS NULL
                  AND (je.status IS NULL
                       OR je.status IN ('Tradeable', 'Research Only'))
                ORDER BY je.opened_at ASC
            """).fetchall()
            rows = [dict(r) for r in rows]
            # Also pull lo.symbol per row in case alerts.symbol is NULL.
            # (We don't have lo.symbol in the row yet because the
            # subquery didn't expose it. Re-query for each missing row
            # is wasteful, so do one pass to grab a coin map.)
            coin_map_rows = jc.execute("""
                SELECT alert_dedup_key,
                       symbol AS lo_symbol
                FROM dash.live_orders
                WHERE alert_dedup_key IN (
                    SELECT alert_dedup_key FROM journal_entries
                    WHERE closed_at IS NULL
                )
                GROUP BY alert_dedup_key
            """).fetchall()
            coin_map = {r["alert_dedup_key"]: r["lo_symbol"]
                        for r in coin_map_rows}
        finally:
            jc.execute("DETACH DATABASE dash")

    TERMINAL_STATUSES = {"closed", "cancelled", "rejected", "error"}
    ACTIVE_STATUSES = {"submitted", "open", "filled"}

    def _coin_from_dedup_key(dk: str) -> str:
        """dedup_key format: '{symbol}:{tf}:{ch}:{level}:...'
        Pull the prefix and strip USDT/USDC/USD/PERP."""
        if not dk:
            return ""
        prefix = dk.split(":", 1)[0].upper()
        for sfx in ("PERP", "USDT", "USDC", "USD"):
            if prefix.endswith(sfx):
                return prefix[:-len(sfx)]
        return prefix

    def _tf_from_dedup_key(dk: str) -> str:
        """dedup_key format: '{symbol}:{tf}:{ch}:...'"""
        parts = (dk or "").split(":")
        return parts[1] if len(parts) > 1 else ""

    def _ch_from_dedup_key(dk: str) -> str:
        parts = (dk or "").split(":")
        return parts[2] if len(parts) > 2 else ""

    candidates: list[dict] = []
    for r in rows:
        dk = r["alert_dedup_key"]
        # Resolve coin from alerts.symbol → live_orders.symbol → dedup_key
        symbol = r["symbol"] or coin_map.get(dk) or ""
        lo_status = r["lo_status"]
        lo_sub = r["lo_sub_id"]
        coin = symbol.upper() if symbol else ""
        for sfx in ("PERP", "USDT", "USDC", "USD"):
            if coin.endswith(sfx):
                coin = coin[:-len(sfx)]
                break
        # Final fallback: parse from dedup_key prefix
        if not coin:
            coin = _coin_from_dedup_key(dk)

        base = {
            "dedup_key": dk,
            "symbol": symbol, "coin": coin,
            "side": r["side"],
            "timeframe": r["timeframe"] or _tf_from_dedup_key(dk),
            "channel": r["channel"] or _ch_from_dedup_key(dk),
            "opened_at": r["opened_at"],
            "live_order_status": lo_status,
            "live_order_sub": lo_sub,
            "alert_row_missing": r["symbol"] is None,
            "eligible": False,
        }

        # Age guard: protect fresh entries the engine just placed
        # (sub-second window between order submission and HL acking).
        try:
            opened_dt = datetime.fromisoformat(
                str(r["opened_at"]).replace("Z", "+00:00"))
            age_min = round((now - opened_dt).total_seconds() / 60.0, 1)
        except Exception:
            opened_dt = None
            age_min = None
        base["age_minutes"] = age_min
        if opened_dt is not None and opened_dt > cutoff_dt:
            base["skip_reason"] = (
                f"journal opened {age_min}min ago, age guard requires "
                f"{max_age_minutes}min — protects fresh trades. Set "
                "age=0 to override.")
            candidates.append(base); continue

        # AUTHORITATIVE check: cross-check HL position state. HL truth
        # wins over local live_orders status — a live_orders row stuck
        # at status='open'/'filled' when HL has no matching position
        # is itself a symptom of the same drift we're trying to fix.
        # Match requires BOTH coin AND direction (LONG/SHORT) so an
        # ETH LONG on sub=2 doesn't falsely satisfy an ETH SHORT
        # ghost journal on the same sub.
        journal_side = (r.get("side") or "").upper()
        all_subs = list(hl_positions_by_sub.keys())
        hl_has_position = False
        which_sub = None
        wrong_side_subs: list = []  # for diagnostic
        for sid in all_subs:
            hl_dir = hl_positions_by_sub.get(sid, {}).get(coin)
            if not hl_dir:
                continue
            if hl_dir == journal_side:
                hl_has_position = True
                which_sub = sid
                break
            wrong_side_subs.append((sid, hl_dir))
        if hl_has_position:
            base["skip_reason"] = (
                f"HL has live {coin} {journal_side} position on "
                f"sub={which_sub} — this isn't an orphan. If the "
                "journal is currently closed instead, run ♻ Reopen Stuck.")
            candidates.append(base); continue

        # Refuse to mark as orphan if the routing sub's HL fetch
        # failed — we don't actually know if HL has the position.
        # Bias toward NOT closing when in doubt.
        if lo_sub in subs_with_fetch_error:
            base["skip_reason"] = (
                f"HL fetch failed for sub={lo_sub} (the routing sub "
                f"for this trade) — can't confirm HL has no {coin} "
                "position. Re-run when HL is reachable.")
            candidates.append(base); continue
        # When no specific sub was attributed, require ALL subs to
        # have fetched cleanly before declaring orphan (defensive
        # — the position could be on any sub).
        if lo_sub is None and subs_with_fetch_error:
            base["skip_reason"] = (
                f"row has no sub attribution and "
                f"{len(subs_with_fetch_error)} sub(s) failed to "
                "fetch — can't rule out HL position on those subs.")
            candidates.append(base); continue

        # HL has nothing matching this journal's direction. It's an
        # orphan regardless of local live_orders status — the
        # live_orders row is just stale. Note wrong-direction
        # positions in the reason for transparency.
        wrong_side_note = ""
        if wrong_side_subs:
            ws = ", ".join(f"sub={sid} {d}" for sid, d in wrong_side_subs)
            wrong_side_note = (f" (HL DOES have {coin} but in the wrong "
                                f"direction: {ws} — different position, "
                                f"not this journal's)")
        base["eligible"] = True
        if lo_status is None:
            base["close_reason"] = (
                f"no live_orders row ever existed and HL has no "
                f"{coin} {journal_side} position — paper-tracked or "
                f"abandoned journal{wrong_side_note}")
        elif lo_status in ACTIVE_STATUSES:
            base["close_reason"] = (
                f"local live_orders.status={lo_status} but HL has NO "
                f"{coin} {journal_side} position{wrong_side_note} — "
                f"local state is stale (manual close on HL UI, "
                f"liquidation, or reconciler missed the close). "
                f"Closing journal AND marking live_orders closed.")
            base["also_close_live_order"] = True
        else:
            base["close_reason"] = (
                f"live_orders.status={lo_status} (terminal) and HL "
                f"has no {coin} {journal_side} position"
                f"{wrong_side_note} — clean orphan")
        candidates.append(base)

    eligible = [c for c in candidates if c.get("eligible")]
    if dry_run:
        return {
            "ok": True, "dry_run": True,
            "candidates_count": len(candidates),
            "would_close_count": len(eligible),
            "max_age_minutes": max_age_minutes,
            "candidates": candidates,
            "fetch_errors": fetch_errors,
            "hint": ("Re-run with dry_run=false to actually close. "
                      "Each row's skip_reason explains why it was "
                      "excluded if any."),
        }

    closed_list: list[dict] = []
    errors: list[str] = []
    now_iso = datetime.now(timezone.utc).isoformat()
    for cand in eligible:
        try:
            ok = journal_store.close_trade(
                dedup_key=cand["dedup_key"],
                result="Orphan - HL position not found",
                r_realized=0.0,
                close_price=0.0,
                result_source="cleanup_orphan",
            )
            # If live_orders was stuck at an active status, sync that
            # too so the row doesn't keep showing in 📡 Live Positions
            # OR get reconciled again on the next tick.
            if ok and cand.get("also_close_live_order"):
                try:
                    with dashboard_store._conn() as dc:
                        dc.execute(
                            "UPDATE live_orders SET status='closed', "
                            "closed_at=?, error_msg=? "
                            "WHERE alert_dedup_key=? "
                            "AND status IN ('submitted','open','filled')",
                            [now_iso,
                              "cleanup: HL had no position when journal was closed as orphan",
                              cand["dedup_key"]])
                except Exception:
                    log.exception(
                        "close_orphan_journals: live_orders sync failed for %s",
                        cand["dedup_key"])
            if ok:
                closed_list.append(cand)
        except Exception as e:
            errors.append(f"{cand['dedup_key']}: {type(e).__name__}: {e}")
            log.exception("close_orphan_journals: failed for %s",
                          cand["dedup_key"])
    dashboard_store.log_admin_action(
        "close_orphan_journals", actor_ip,
        details={"closed": len(closed_list), "errors": len(errors),
                  "candidates": len(candidates)},
    )
    return {
        "ok": True, "dry_run": False,
        "closed_count": len(closed_list),
        "closed": closed_list,
        "errors": errors,
        "fetch_errors": fetch_errors,
        "hint": ("Refresh Open Positions — the closed rows should be "
                  "gone. Recently Closed will now show them with "
                  "result='Orphan - HL position not found'."),
    }


@app.get("/admin/candle_cache_status")
async def admin_candle_cache_status(actor_ip: str = Depends(require_admin)):
    """Surface the WS candle cache's connection + per-channel freshness.

    Use when detector_activity shows ✅ stages incrementing but every
    candidate landing in stale-window — that pattern means the
    detector keeps re-scanning the same frozen dataframe. If
    latest_bars age_seconds are huge (especially compared to the bar
    interval), the WS cache has stalled and bar closes aren't arriving.
    """
    cache = getattr(app.state, "candle_cache", None)
    if cache is None:
        return {"ok": False, "error": "no candle cache (REST-only mode or detector disabled)"}
    st = cache.status()
    # Annotate each channel with a freshness verdict
    expected_max_age = {  # acceptable lag in seconds per interval
        "1m": 120, "5m": 600, "15m": 1800, "30m": 3600,
        "1h": 7200, "4h": 28800, "1d": 172800,
    }
    stale_channels: list[str] = []
    for ch, bar in (st.get("latest_bars") or {}).items():
        if bar.get("empty"):
            stale_channels.append(f"{ch}: no bars")
            continue
        interval = ch.split("/")[-1]
        max_age = expected_max_age.get(interval, 7200)
        age = bar.get("age_seconds", 0) or 0
        if age > max_age:
            stale_channels.append(f"{ch}: latest bar {int(age)}s old (max {max_age}s)")
    verdict = (
        "🚨 STALE CACHE: bar closes haven't arrived for the channels below. "
        "Detector is re-scanning frozen data — that's why every candidate "
        "lands in stale-window. WS connection likely dropped silently."
        if stale_channels
        else "✅ Cache is fresh — all channels within expected lag."
    )
    return {
        "ok": True,
        "verdict": verdict,
        "stale_channels": stale_channels,
        "connected": st.get("connected"),
        "reconnect_count": st.get("reconnect_count"),
        "message_count": st.get("message_count"),
        "last_message_at_epoch": st.get("last_message_at"),
        "channel_count": len(st.get("channels") or []),
        "latest_bars": st.get("latest_bars"),
    }


@app.get("/admin/diagnose_tp_placement_failures")
async def admin_diagnose_tp_placement_failures(
    days: int = Query(2, ge=1, le=30),
    actor_ip: str = Depends(require_admin),
):
    """Check whether the 50/25/25 split change is causing TP2/TP3
    placement failures on small sub accounts. The engine logs
    'tp{i} placement <status>: <error>' to executed_setups.result
    when a TP can't be placed (e.g., qty × entry below HL's $10
    minimum order value). When that happens the engine rolls back
    the whole trade — entry is cancelled, no position opens,
    nothing surfaces in Open Positions.

    Returns counts per (tp_index, sub, coin) plus the raw error
    strings so you can see the actual HL rejection reason."""
    since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
    out: dict[str, Any] = {"ok": True, "since": since, "days": days}
    with dashboard_store._conn() as c:
        rows = c.execute(
            "SELECT es.alert_dedup_key, es.ts, es.result, es.details, "
            "       a.symbol, a.entry, a.sl, a.side, a.timeframe "
            "FROM executed_setups es "
            "LEFT JOIN alerts a ON a.dedup_key = es.alert_dedup_key "
            "WHERE es.ts >= ? "
            "  AND (es.result LIKE '%tp1 placement%' "
            "    OR es.result LIKE '%tp2 placement%' "
            "    OR es.result LIKE '%tp3 placement%') "
            "ORDER BY es.ts DESC", [since]).fetchall()
    rows = [dict(r) for r in rows]
    by_index: dict[int, int] = {1: 0, 2: 0, 3: 0}
    failures: list[dict] = []
    for r in rows:
        rs = r.get("result") or ""
        idx = None
        for i in (1, 2, 3):
            if f"tp{i} placement" in rs:
                idx = i; break
        if idx:
            by_index[idx] += 1
        # Try to parse the sub from details JSON
        sub_label = None
        try:
            d = json.loads(r.get("details") or "{}")
            sub_label = d.get("sub_account_name") or d.get("sub")
        except Exception:
            pass
        failures.append({
            "ts": r.get("ts"),
            "dedup_key": r.get("alert_dedup_key"),
            "symbol": r.get("symbol"),
            "side": r.get("side"),
            "timeframe": r.get("timeframe"),
            "entry": r.get("entry"),
            "sl": r.get("sl"),
            "tp_index": idx,
            "result": rs[:200],
            "sub": sub_label,
        })
    out["failures_count"] = len(failures)
    out["by_tp_index"] = by_index
    out["failures"] = failures[:50]
    # Verdict
    tp2_fails = by_index[2] + by_index[3]
    tp1_fails = by_index[1]
    if len(failures) == 0:
        out["verdict"] = ("✅ Zero TP placement failures in the window. "
                           "The 50/25/25 split is NOT causing executions "
                           "to abort. The detector-side dedup is the only "
                           "cause of fewer signals.")
    elif tp2_fails > 0 and tp1_fails == 0:
        out["verdict"] = (
            f"🚨 {tp2_fails} TP2/TP3 placement failures but {tp1_fails} TP1 "
            "failures. Strongly consistent with the 25% legs falling below "
            "HL's $10 min order value on small sub accounts — the 50/25/25 "
            "split's likely culprit. Either widen sub equity, drop legs to "
            "33/33/34, or skip TP2/TP3 entirely on small accounts.")
    elif tp1_fails > 0:
        out["verdict"] = (
            f"⚠ {tp1_fails} TP1 failures + {tp2_fails} TP2/TP3 failures. "
            "Failures span the full bracket, so the issue isn't the 25% "
            "leg specifically — likely an HL/coin lot-size issue or a "
            "credentials problem on the affected sub. Check the raw "
            "error strings in 'failures' below.")
    return out


@app.post("/admin/clear_fired_set")
async def admin_clear_fired_set(
    timeframe: str = Query(..., description="TF to clear (5m/15m/30m/1h/4h/1d) or 'all'"),
    dry_run: bool = Query(True),
    reset_counters: bool = Query(True,
        description="Also reset runner stage_stats + dispositional counters "
                    "(poll/deduped/stale/rejected/etc.) so the next "
                    "/admin/detector_activity shows post-clear behavior "
                    "without lifetime accumulator confusion. Also deletes "
                    "the pulse snapshot so first-call Δ values aren't "
                    "comparing current=0 against the old prior."),
    actor_ip: str = Depends(require_admin),
):
    """Clear the per-TF fired_setups_<tf>.json so the detector treats
    previously-fired setups as fresh again. Use when Diagnose Detector
    Activity shows '🚨 ALL deduped by fired_setups.json' — meaning the
    detector keeps finding the same old setups and silently skipping
    them, blocking any new alerts.

    Also clears the in-memory `fired` set on the matching runner(s)
    so the next poll re-evaluates without restart. When reset_counters
    is true (default), zeros out the lifetime stage/disposition
    counters so the next detector_activity call reads as 'fresh'
    rather than mixing pre-clear and post-clear history.

    Idempotent. Audited. Risk: if cleared while the same setup is
    still actionable, it'll re-fire. Run during quiet periods or
    accept one duplicate alert.
    """
    runners = getattr(app.state, "runners", [])
    log_dir = Path(os.environ.get("LOG_DIR", "./alert_logs"))
    targets: list[Any] = []
    if timeframe == "all":
        targets = list(runners)
    else:
        targets = [r for r in runners if r.timeframe == timeframe]
    if not targets:
        return {"ok": False, "error": f"no runner matches timeframe={timeframe}"}

    # The dispositional counters defined on TimeframeRunner. Keep this
    # list in sync with TimeframeRunner.__init__ — anything reset here
    # must also be initialised there so the runner survives a reset.
    COUNTER_ATTRS = (
        "poll_count", "suppressed_count", "rejected_count",
        "deduped_count", "skipped_recent_window_count",
        "dispatched_count", "stale_count",
        "backfill_rejections_skipped_count",
    )

    actions: list[dict] = []
    for runner in targets:
        tf = runner.timeframe
        fired_path = log_dir / f"fired_setups_{tf}.json"
        memory_count = len(getattr(runner, "fired", set()))
        file_exists = fired_path.exists()
        # Snapshot of the pre-clear counter values, for the audit log
        pre_counters = {
            attr: int(getattr(runner, attr, 0)) for attr in COUNTER_ATTRS
        }
        pre_stage_total = sum(
            int(v) for v in (getattr(runner, "stage_stats", {}) or {}).values()
        )
        action = {
            "timeframe": tf,
            "memory_count": memory_count,
            "file_path": str(fired_path),
            "file_exists": file_exists,
            "pre_counters": pre_counters,
            "pre_stage_total": pre_stage_total,
        }
        if not dry_run:
            try:
                runner.fired = set()
                if file_exists:
                    fired_path.unlink()
                action["cleared"] = True
                if reset_counters:
                    for attr in COUNTER_ATTRS:
                        try:
                            setattr(runner, attr, 0)
                        except Exception:
                            log.exception(
                                "clear_fired_set: reset attr %s failed "
                                "for tf=%s", attr, tf)
                    # Zero every key in stage_stats in-place so the
                    # detect_setups _bump() helper continues to find
                    # the keys it expects.
                    stage = getattr(runner, "stage_stats", None)
                    if isinstance(stage, dict):
                        for k in list(stage.keys()):
                            stage[k] = 0
                    # Clear the rejection-dedup map so post-clear near-misses
                    # re-log fresh (mirrors wiping the fired set for events).
                    if isinstance(getattr(runner, "_recent_reject_keys", None), dict):
                        runner._recent_reject_keys.clear()
                    action["counters_reset"] = True
            except Exception as e:
                action["error"] = f"{type(e).__name__}: {e}"
                log.exception("clear_fired_set: failed for tf=%s", tf)
        actions.append(action)

    # When counters were reset, also delete the pulse snapshot — the
    # /admin/detector_activity endpoint computes Δ as (current -
    # prior_snapshot) and a stale snapshot would make the first
    # post-reset call show large negative deltas (current=0 vs
    # prior=accumulated). Deleting forces a fresh snapshot on the
    # next detector_activity call.
    if not dry_run and reset_counters:
        snap_path = log_dir / ".detector_pulse_snapshot.json"
        if snap_path.exists():
            try:
                snap_path.unlink()
            except Exception:
                log.exception("clear_fired_set: pulse snapshot unlink failed")

    dashboard_store.log_admin_action(
        "clear_fired_set", actor_ip,
        details={"timeframe": timeframe, "dry_run": dry_run,
                  "reset_counters": reset_counters,
                  "affected": len(actions)},
    )
    return {
        "ok": True, "dry_run": dry_run,
        "reset_counters": reset_counters,
        "actions": actions,
        "hint": ("Re-run Diagnose Detector Activity after a couple "
                  "minutes — deduped delta should drop to ~0 and "
                  "fires delta should pick up. Counters were "
                  "reset" if reset_counters else "Counters were NOT "
                  "reset — lifetime numbers will still include "
                  "pre-clear history."),
    }


@app.get("/admin/detector_replay")
async def admin_detector_replay(
    timeframe: str = Query("15m"),
    symbol: str = Query("BTC"),
    bars: int = Query(200, ge=20, le=2000),
    channel: str = Query("strict"),
    actor_ip: str = Depends(require_admin),
):
    """Run the detector against the last `bars` candles for `symbol`/`timeframe`
    and return everything it sees — sweeps, reclaims, FVGs, candidates, and
    final accepted/rejected outcomes. Read-only: no DB writes, no Discord, no
    side effects. Lets you verify the detector is finding setups by manually
    cross-referencing with a chart at the same timestamps.

    Returns:
      stage_stats: cumulative counts per stage for the window
      events: candidates that survived to the FullSetup stage (accepted)
      rejections: RejectedSetup records (gate failures)
    """
    from detector import detect_setups, make_configs, fetch_candles
    coin = symbol.replace("USDT", "").replace("PERP", "").upper()
    df = await fetch_candles(coin, interval=timeframe, bars=bars)
    if df is None or df.empty:
        return {"ok": False, "error": f"could not fetch {timeframe} candles for {symbol}"}
    strict_cfg, loose_cfg = make_configs(timeframe)
    cfg = strict_cfg if channel == "strict" else loose_cfg
    stage_stats: dict[str, int] = {}
    rejections: list = []
    try:
        events = detect_setups(df, cfg, coin, rejections=rejections,
                                stage_stats=stage_stats)
    except Exception as e:
        return {"ok": False, "error": f"detect_setups failed: {type(e).__name__}: {e}"}
    return {
        "ok": True,
        "symbol": coin,
        "timeframe": timeframe,
        "channel": channel,
        "bars_fetched": len(df),
        "window_start": df.index[0].isoformat() if len(df) else None,
        "window_end": df.index[-1].isoformat() if len(df) else None,
        "stage_stats": stage_stats,
        "candidates": [
            {"time": e.time, "sweep_ts": e.sweep_ts, "side": e.side,
             "level": e.level, "level_name": e.level_name,
             "entry": e.entry, "sl": e.sl, "tp1": e.tp1,
             "rr": e.rr, "deviation_pct": e.deviation_pct,
             "dedup_key": e.dedup_key}
            for e in events
        ],
        "rejections": [
            {"time": r.time, "sweep_ts": r.sweep_ts, "side": r.side,
             "level_name": r.sweep_name, "reason": r.reason}
            for r in rejections
        ],
        "note": ("Read-only detector replay over the last N bars. No DB writes, "
                 "no Discord. stage_stats: sweeps→reclaims→fvgs→candidates. "
                 "Compare candidate timestamps with your charting tool."),
    }


@app.post("/admin/test_discord")
async def admin_test_discord(actor_ip: str = Depends(require_admin)):
    """Send a small test message to every configured Discord webhook so the
    operator can verify each channel is actually delivering. Sends in
    parallel; returns per-channel status (HTTP code or error).

    The test message is plain content (no embed, no chart) — just enough
    that you'll see it in Discord and know the wiring works. Channels
    that aren't configured are skipped.

    Auth: X-Admin-Secret header. Audited."""
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    payload = {"content": f"🧪 Test ping from dashboard at {ts}. "
                          f"If you can see this, the webhook is wired correctly."}

    async def _ping(label: str, url: str) -> dict[str, Any]:
        try:
            async with httpx.AsyncClient(timeout=8.0) as client:
                r = await client.post(url, json=payload)
            return {
                "channel": label,
                "ok": 200 <= r.status_code < 300,
                "status_code": r.status_code,
                "detail": (r.text[:120] if not (200 <= r.status_code < 300) else None),
            }
        except Exception as e:
            return {"channel": label, "ok": False,
                    "error": f"{type(e).__name__}: {e}"}

    tasks: list[Any] = []
    for tf in TIMEFRAMES:
        for ch in ("STRICT", "LOOSE"):
            url = os.environ.get(f"DISCORD_WEBHOOK_URL_{tf.upper()}_{ch}")
            if url:
                tasks.append(_ping(f"{tf}/{ch.lower()}", url))
    # Legacy 1m fallback webhooks
    for legacy_key, label in (("DISCORD_WEBHOOK_URL_STRICT", "1m/strict (legacy)"),
                                ("DISCORD_WEBHOOK_URL_LOOSE", "1m/loose (legacy)")):
        ns_key = legacy_key.replace("URL_", "URL_1M_")
        if os.environ.get(legacy_key) and not os.environ.get(ns_key):
            tasks.append(_ping(label, os.environ[legacy_key]))

    if not tasks:
        dashboard_store.log_admin_action(
            "test_discord", actor_ip,
            details={"reason": "no webhooks configured"}, result="warn",
        )
        return {"ok": False, "error": "no Discord webhooks configured",
                "results": []}

    results = await asyncio.gather(*tasks)
    n_ok = sum(1 for r in results if r["ok"])
    n_fail = len(results) - n_ok
    dashboard_store.log_admin_action(
        "test_discord", actor_ip,
        details={"total": len(results), "ok": n_ok, "failed": n_fail,
                 "failures": [r for r in results if not r["ok"]]},
        result="ok" if n_fail == 0 else "warn",
    )
    return {
        "ok": n_fail == 0,
        "total": len(results),
        "succeeded": n_ok,
        "failed": n_fail,
        "results": results,
    }


async def _fetch_engine_clients(engine) -> dict:
    """Return {sub_id_or_None: client} for master + every enabled sub
    with a healthy sub-client. Used by /admin/health, /admin/hl_performance,
    and cleanup paths so equity/positions/orders are summed across ALL
    accounts the engine actually controls (not just master).

    Subs whose client falls back to master (broken agent key) are excluded
    to avoid double-counting master's stats.

    Master is OMITTED from the result when its client is None (credentials
    missing / start() failed). Previously this returned {None: None, ...}
    and every downstream call (import, rebalance, cleanup) crashed with
    'NoneType has no attribute X' on the master entry. Subs with their
    own agent keys still work independently — operators with broken
    master creds can keep using subs."""
    clients: dict = {}
    if engine.client is not None:
        clients[None] = engine.client
    try:
        for sub in dashboard_store.list_sub_accounts(only_enabled=True):
            sid = int(sub["id"])
            try:
                c = engine._get_client_for_sub(sid)
                if c is None:
                    continue  # broken sub, skip
                # Skip subs that fall back to master only when master is
                # actually present — otherwise they'd be wrongly dropped.
                if engine.client is not None and c is engine.client:
                    continue
                clients[sid] = c
            except Exception:
                log.exception("_fetch_engine_clients: sub=%s build failed", sid)
    except Exception:
        log.exception("_fetch_engine_clients: list_sub_accounts failed")
    return clients


async def _sum_engine_equity(engine) -> tuple[float, dict[int | None, float]]:
    """Live-fetch equity from master + every enabled sub, return
    (total, per_account_breakdown). Failures on individual accounts
    contribute 0 to the total but are still recorded in the breakdown
    (as None) for visibility."""
    clients = await _fetch_engine_clients(engine)
    per_account: dict[int | None, float] = {}
    total = 0.0
    for sid, client in clients.items():
        try:
            v = await client.get_account_equity_usd()
            per_account[sid] = float(v)
            total += float(v)
        except Exception:
            log.exception("_sum_engine_equity: sub=%s failed", sid)
            per_account[sid] = None  # type: ignore[assignment]
    return total, per_account


async def _gather_engine_positions(engine) -> list[dict]:
    """Live-fetch open positions across master + every enabled sub.
    Each position dict is annotated with sub_account_id so the caller
    can show which account holds the position."""
    clients = await _fetch_engine_clients(engine)
    out: list[dict] = []
    for sid, client in clients.items():
        try:
            positions = await client.list_open_positions()
        except Exception:
            log.exception("_gather_engine_positions: sub=%s failed", sid)
            continue
        for p in positions or []:
            p_copy = dict(p)
            p_copy["sub_account_id"] = sid
            out.append(p_copy)
    return out


@app.get("/admin/health")
async def admin_health(actor_ip: str = Depends(require_admin)):
    """Comprehensive system-health snapshot. Walks every layer of the
    pipeline (detector -> WS cache -> grader -> engine -> reconciler ->
    HL -> data flow) and reports OK/WARN/FAIL per component, with an
    overall status that's the worst of all components.

    Used by the dashboard's '🏥 Health' button as a one-glance verify
    that everything is operational before the operator walks away.
    Read-only — fires no orders, makes no state changes.

    Auth: X-Admin-Secret header."""
    components: dict[str, dict[str, Any]] = {}

    def _ok(detail: str = "", **extra: Any) -> dict[str, Any]:
        return {"status": "ok", "detail": detail, **extra}
    def _warn(detail: str, **extra: Any) -> dict[str, Any]:
        return {"status": "warn", "detail": detail, **extra}
    def _fail(detail: str, **extra: Any) -> dict[str, Any]:
        return {"status": "fail", "detail": detail, **extra}

    # ---- Engine + HL ----
    engine = getattr(app.state, "engine", None)
    if engine is None:
        components["engine"] = _fail("not initialized")
    else:
        mode_info = dashboard_store.get_engine_mode()
        mode = mode_info.get("mode", "off")
        if mode == "off":
            components["engine_mode"] = _warn(f"mode={mode} (no trades will fire)",
                                                 value=mode)
        else:
            components["engine_mode"] = _ok(f"mode={mode}", value=mode)
        # Credentials
        if engine.cfg.has_credentials:
            components["hl_credentials"] = _ok("ACCOUNT_ADDRESS + AGENT_KEY set",
                                                 network=engine.cfg.network)
        else:
            components["hl_credentials"] = _fail(
                "HYPERLIQUID_ACCOUNT_ADDRESS / HYPERLIQUID_AGENT_KEY missing")
        # Equity (only if credentials present). Sums master + every
        # enabled sub-account so multi-sub deploys don't appear as $0
        # when master holds only fee dust.
        if engine.cfg.has_credentials and engine.client is not None:
            try:
                total_eq, per_acct = await _sum_engine_equity(engine)
                if total_eq > 0:
                    n_subs = sum(1 for k in per_acct if k is not None)
                    label = (f"${total_eq:.2f} (master + {n_subs} subs)"
                              if n_subs > 0 else f"${total_eq:.2f}")
                    components["hl_equity"] = _ok(label, value=total_eq)
                else:
                    components["hl_equity"] = _warn(
                        "$0 across master + subs — deposit USDC or check addresses")
            except Exception as e:
                components["hl_equity"] = _fail(f"query failed: {e}")
            # Mark prices
            for coin in COINS:
                try:
                    px = await engine.client.get_mark_price(coin)
                    components[f"hl_mark_{coin.lower()}"] = _ok(f"${px}", value=px)
                except Exception as e:
                    components[f"hl_mark_{coin.lower()}"] = _fail(f"query failed: {e}")
        # Strategy allowlist
        live = dashboard_store.get_engine_config()
        strats = live.get("allowed_strategies") or []
        if not strats:
            components["strategies"] = _warn(
                "no strategies enabled — engine will reject every alert",
                value=[])
        else:
            components["strategies"] = _ok(f"{len(strats)} enabled", value=strats)

    # ---- Reconciler ----
    reconciler = getattr(app.state, "reconciler", None)
    if reconciler is None:
        if engine and engine.client:
            components["reconciler"] = _warn("not spawned (creds present but no task)")
        else:
            components["reconciler"] = _ok("not spawned (paper/no-creds deploy)")
    elif reconciler._stop.is_set():
        components["reconciler"] = _fail("stopped")
    else:
        components["reconciler"] = _ok("running")

    # ---- Detector runners ----
    runners = getattr(app.state, "runners", [])
    if not runners:
        components["detector"] = _warn("no runners spawned (DETECTOR_ENABLED=false?)")
    else:
        any_err = [(r.timeframe, r.last_error) for r in runners if r.last_error]
        stale_high = [(r.timeframe, r.stale_count) for r in runners if r.stale_count > 5]
        details: dict[str, Any] = {"count": len(runners),
                                     "timeframes": [r.timeframe for r in runners]}
        if any_err:
            components["detector"] = _fail(
                f"{len(any_err)} runner(s) with errors: " +
                ", ".join(f"{tf}: {e[:60]}" for tf, e in any_err),
                **details)
        elif stale_high:
            components["detector"] = _warn(
                f"high stale_count on: " + ", ".join(f"{tf}({n})" for tf, n in stale_high),
                **details)
        else:
            components["detector"] = _ok(f"{len(runners)} runners clean", **details)

    # ---- WS candle cache ----
    cache = getattr(app.state, "candle_cache", None)
    if cache is None:
        components["ws_cache"] = _warn("no WS cache (REST-only mode)")
    else:
        try:
            stat = cache.status()
            if not stat.get("connected"):
                components["ws_cache"] = _fail("disconnected",
                    reconnects=stat.get("reconnect_count"))
            else:
                # Two-part check:
                # 1. Did we receive ANY WS message recently? If not, the
                #    socket is silent (zombie).
                # 2. For each channel, is the current bar's open time within
                #    2x the interval? The bar age grows linearly until
                #    rollover — a 1d bar at 23:59 UTC legitimately has
                #    ~86400s age. Only flag when a rollover has been missed.
                import datetime as _dt
                now_ts = _dt.datetime.now(_dt.timezone.utc).timestamp()
                last_msg = stat.get("last_message_at")
                msg_age = (now_ts - last_msg) if last_msg else 9999
                if msg_age > 60:
                    components["ws_cache"] = _warn(
                        f"connected but no WS messages in {msg_age:.0f}s (socket may be silent)",
                        msg_age_seconds=msg_age)
                else:
                    # Per-channel staleness: bar age vs expected interval.
                    stale = []
                    for ch_key, bar in (stat.get("latest_bars") or {}).items():
                        if not isinstance(bar, dict) or "age_seconds" not in bar:
                            continue
                        interval = ch_key.split("/")[-1]
                        unit = interval[-1].lower()
                        try:
                            n = int(interval[:-1])
                        except ValueError:
                            continue
                        secs_per_unit = {"m": 60, "h": 3600, "d": 86400}.get(unit, 60)
                        expected_max = n * secs_per_unit * 2  # 2x interval tolerance
                        if bar["age_seconds"] > expected_max:
                            stale.append((ch_key, bar["age_seconds"], expected_max))
                    if stale:
                        components["ws_cache"] = _warn(
                            "stale: " + ", ".join(
                                f"{c} (age {a:.0f}s, expected <{e}s)"
                                for c, a, e in stale[:3]),
                            stale_count=len(stale))
                    else:
                        n_ch = len(stat.get("latest_bars") or {})
                        components["ws_cache"] = _ok(
                            f"connected, last msg {msg_age:.0f}s ago, {n_ch} channels fresh",
                            msg_age_seconds=msg_age)
        except Exception as e:
            components["ws_cache"] = _fail(f"status query failed: {e}")

    # ---- AI grader ----
    if anthropic_client is None:
        components["ai_grader"] = _warn(
            "ANTHROPIC_API_KEY not set — alerts won't be auto-graded")
    else:
        # Silent-failure check: client is initialized but is it actually
        # producing A+ verdicts? If the grader hasn't issued a single A+
        # despite a steady alert stream, it's either pathologically
        # conservative or the prompt is broken. Either way the operator
        # needs to know — A+ is the methodology's high-conviction tier
        # and a zero rate means the trade-quality gate is off.
        try:
            with dashboard_store._conn() as c:
                row7 = c.execute(
                    "SELECT "
                    "  SUM(CASE WHEN grade IS NOT NULL THEN 1 ELSE 0 END) AS graded, "
                    "  SUM(CASE WHEN grade = 'A+' THEN 1 ELSE 0 END) AS aplus "
                    "FROM alerts "
                    "WHERE ts >= datetime('now','-7 days') "
                    "  AND dedup_key NOT LIKE 'import:%'"
                ).fetchone()
            graded7 = row7["graded"] or 0
            aplus7 = row7["aplus"] or 0
            if graded7 >= 30 and aplus7 == 0:
                # ≥30 graded alerts and zero A+ in 7d — grader is
                # likely miscalibrated. Audit GRADING_RUBRIC or lower
                # the A+ threshold.
                components["ai_grader"] = _warn(
                    f"0 A+ verdicts across {graded7} graded alerts in 7d "
                    f"— grader may be miscalibrated (audit rubric / "
                    f"lower A+ threshold)",
                    graded_7d=graded7, aplus_7d=aplus7)
            elif graded7 >= 30 and aplus7 / graded7 < 0.02:
                # ≥30 graded and A+ rate < 2% — marginal but suspicious
                components["ai_grader"] = _warn(
                    f"only {aplus7} A+ across {graded7} graded alerts in 7d "
                    f"(< 2%) — grader may be over-conservative",
                    graded_7d=graded7, aplus_7d=aplus7)
            else:
                components["ai_grader"] = _ok(
                    f"client OK · {aplus7} A+ / {graded7} graded (7d)",
                    graded_7d=graded7, aplus_7d=aplus7)
        except Exception as e:
            components["ai_grader"] = _ok(
                f"client OK (calibration check failed: {type(e).__name__})")

    # ---- Discord webhooks ----
    discord_count = 0
    discord_pairs = []
    for tf in TIMEFRAMES:
        for ch in ("STRICT", "LOOSE"):
            if os.environ.get(f"DISCORD_WEBHOOK_URL_{tf.upper()}_{ch}"):
                discord_count += 1
                discord_pairs.append(f"{tf}/{ch.lower()}")
    # Legacy 1m fallback
    if os.environ.get("DISCORD_WEBHOOK_URL_STRICT") and "1m/strict" not in discord_pairs:
        discord_count += 1
        discord_pairs.append("1m/strict (legacy)")
    if os.environ.get("DISCORD_WEBHOOK_URL_LOOSE") and "1m/loose" not in discord_pairs:
        discord_count += 1
        discord_pairs.append("1m/loose (legacy)")
    if discord_count == 0:
        components["discord"] = _fail("no Discord webhooks configured")
    elif discord_count < len(TIMEFRAMES):
        components["discord"] = _warn(
            f"{discord_count} configured (less than 2x{len(TIMEFRAMES)} TFs)",
            configured=discord_pairs)
    else:
        components["discord"] = _ok(f"{discord_count} webhooks configured",
                                       configured_count=discord_count)

    # ---- Data flow ----
    try:
        with dashboard_store._conn() as c:
            recent_alerts = c.execute(
                "SELECT COUNT(*) AS n FROM alerts WHERE ts >= datetime('now','-1 day')"
            ).fetchone()["n"]
            recent_engine = c.execute(
                "SELECT COUNT(*) AS n FROM trades WHERE notes LIKE 'engine-auto:%' "
                "AND opened_at >= datetime('now','-7 days')"
            ).fetchone()["n"]
            open_engine = c.execute(
                "SELECT COUNT(*) AS n FROM live_orders WHERE status IN ('submitted','open','filled')"
            ).fetchone()["n"]
        # 0 alerts in 24h is informational — quiet markets or fresh deploys
        # legitimately have no triggers. Only WARN-flag if 0 alerts AND
        # there's also no detector activity (e.g., runners errored / WS down).
        # Otherwise just report the count as OK.
        components["recent_alerts_24h"] = _ok(
            f"{recent_alerts} alerts" + (" (quiet market — informational)"
                                          if recent_alerts == 0 else ""),
            count=recent_alerts)
        components["engine_trades_7d"] = _ok(f"{recent_engine}", count=recent_engine)
        components["open_engine_positions"] = _ok(f"{open_engine}", count=open_engine)
    except Exception as e:
        components["data_flow"] = _fail(f"DB query failed: {e}")

    # ---- Aggregate ----
    statuses = [c["status"] for c in components.values()]
    if "fail" in statuses:
        overall = "fail"
    elif "warn" in statuses:
        overall = "warn"
    else:
        overall = "ok"
    n_fail = statuses.count("fail")
    n_warn = statuses.count("warn")
    summary = (
        "All systems operational" if overall == "ok"
        else f"{n_fail} critical issue(s), {n_warn} warning(s)" if overall == "fail"
        else f"{n_warn} warning(s) — review before relying on the system"
    )

    return {
        "ok": overall != "fail",
        "status": overall,
        "summary": summary,
        "components": components,
    }


@app.post("/admin/recompute_journal_r")
async def admin_recompute_journal_r(
    dry_run: bool = Query(False),
    actor_ip: str = Depends(require_admin),
):
    """One-time migration to backfill journal_entries with the new
    Phase B9 fields (size_usd, sub_account_id, result_source) by
    looking up the matching trades row and live_orders row per
    alert_dedup_key.

    Also recomputes r_realized for journal entries that were closed
    manually (set to 0 / NULL by old cleanup endpoints) — uses the
    actual close_price vs alerts.entry/sl to compute the real R.

    dry_run=True returns the proposed changes without writing.
    Audited. Idempotent — safe to re-run."""
    changes: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    with dashboard_store._conn() as c:
        # Walk every closed journal entry
        rows = c.execute("""
            SELECT je.alert_dedup_key, je.result, je.r_realized,
                   je.close_price, je.size_usd, je.sub_account_id,
                   je.result_source,
                   a.entry, a.sl, a.side
            FROM journal_entries je
            JOIN alerts a ON a.dedup_key = je.alert_dedup_key
            WHERE je.closed_at IS NOT NULL
        """).fetchall()
    for r in rows:
        dk = r["alert_dedup_key"]
        proposed: dict[str, Any] = {}
        # Look up trades row for engine origin + size_usd
        with dashboard_store._conn() as c:
            trade = c.execute(
                "SELECT r_realized, size_usd, notes "
                "FROM trades WHERE alert_dedup_key=? "
                "ORDER BY closed_at DESC LIMIT 1", [dk],
            ).fetchone()
        # Look up live_orders for sub_account_id + qty fallback
        with dashboard_store._conn() as c:
            lo = c.execute(
                "SELECT sub_account_id, qty, filled_qty, avg_fill_price, price "
                "FROM live_orders WHERE alert_dedup_key=? "
                "ORDER BY id DESC LIMIT 1", [dk],
            ).fetchone()
        # Backfill size_usd
        if r["size_usd"] is None:
            if trade and trade["size_usd"]:
                proposed["size_usd"] = float(trade["size_usd"])
            elif lo:
                qty = lo["filled_qty"] or lo["qty"] or 0
                px = lo["avg_fill_price"] or lo["price"] or 0
                if qty and px:
                    proposed["size_usd"] = float(qty) * float(px)
        # Backfill sub_account_id
        if r["sub_account_id"] is None and lo and lo["sub_account_id"]:
            proposed["sub_account_id"] = int(lo["sub_account_id"])
        # Backfill result_source
        if r["result_source"] is None:
            if trade and trade["notes"] and "engine-auto" in trade["notes"]:
                proposed["result_source"] = "reconciler"
            else:
                # Default to 'monitor' — TradeMonitor was the historical
                # writer for non-engine closes
                proposed["result_source"] = "monitor"
        # Recompute r_realized if currently 0 or NULL and we have data
        if (r["r_realized"] in (None, 0, 0.0)) and r["close_price"] and r["entry"] and r["sl"]:
            entry = float(r["entry"])
            sl_dist = abs(entry - float(r["sl"]))
            if sl_dist > 0:
                cp = float(r["close_price"])
                # R from close: (close - entry)/risk for LONG, inverse for SHORT
                if r["side"] == "LONG":
                    new_r = (cp - entry) / sl_dist
                else:
                    new_r = (entry - cp) / sl_dist
                # Only propose if meaningfully different (avoid no-op writes)
                if abs(new_r - (r["r_realized"] or 0)) > 0.01:
                    proposed["r_realized"] = round(new_r, 4)
        if not proposed:
            skipped.append({"dedup_key": dk, "reason": "no_change_needed"})
            continue
        if not dry_run:
            sets = ",".join(f"{k}=?" for k in proposed)
            vals = list(proposed.values()) + [dk]
            try:
                with dashboard_store._conn() as c:
                    c.execute(
                        f"UPDATE journal_entries SET {sets} WHERE alert_dedup_key=?",
                        vals,
                    )
            except Exception as e:
                proposed["error"] = f"{type(e).__name__}: {e}"
        changes.append({"dedup_key": dk, "changes": proposed})
    dashboard_store.log_admin_action(
        "recompute_journal_r", actor_ip,
        details={"dry_run": dry_run,
                 "changed_count": len(changes),
                 "skipped_count": len(skipped)},
    )
    return {
        "ok": True,
        "dry_run": dry_run,
        "changed_count": len(changes),
        "skipped_count": len(skipped),
        "changes": changes[:50],
        "skipped": skipped[:10],
        "note": ("Backfills journal_entries.size_usd / sub_account_id / "
                 "result_source from trades and live_orders tables. "
                 "Recomputes r_realized=0 entries from actual close_price. "
                 "Run with dry_run=true to preview."),
    }


@app.post("/admin/cleanup_open_positions")
async def admin_cleanup_open_positions(actor_ip: str = Depends(require_admin)):
    """Wrapper: enforce a 25s outer timeout so Railway's ~30s proxy timeout
    can't 502 the response. Returns partial progress on any failure rather
    than propagating an exception."""
    try:
        return await asyncio.wait_for(
            _cleanup_open_positions_inner(actor_ip),
            timeout=25.0,
        )
    except asyncio.TimeoutError:
        log.error("cleanup_open_positions: timed out after 25s")
        return {
            "ok": False,
            "error": "Cleanup exceeded 25s — Hyperliquid may be slow. Retry; "
                     "each attempt is idempotent so partial progress isn't lost.",
        }
    except Exception as e:
        log.exception("cleanup_open_positions: unexpected error")
        return {"ok": False, "error": f"{type(e).__name__}: {e}"}


async def _cleanup_open_positions_inner(actor_ip: str | None):
    """Three-pass resync between local DB and Hyperliquid:

    PASS 0 (resync from HL): query HL for open orders + positions.
        For any live_orders row marked 'cancelled'/'error'/'rejected'
        whose exchange_order_id IS still resting on HL (or whose symbol
        has an active position), CORRECT the local status back to
        'open'/'filled'. This unsticks the bug where cleanup reported
        success without HL acking the cancel.

    PASS 1 (close stale journals): close journal entries that are still
        'open' but were definitively rejected by the engine AND have no
        live presence on the exchange.

    PASS 2 (reopen wrongly-closed journals): journal entries that were
        prematurely closed by the old auto-close bug while their HL
        order is still live get reopened.

    Audited."""
    closed = []
    skipped_for_safety = []
    resynced_to_active = []
    # ---- PASS 0: cross-check 'cancelled'/'error' live_orders against HL ----
    # The cleanup-lied bug left some live_orders.status='cancelled' even
    # though HL didn't ack the cancel. Pull HL truth (concurrent calls
    # with a tight outer timeout) and correct local state before the
    # close/reopen passes run.
    pass0_error: str | None = None
    engine = getattr(app.state, "engine", None)
    if engine and engine.client:
        # With sub-account routing, orders/positions can live on ANY of
        # the enabled subs OR master. Iterate every client so cleanup
        # sees the full picture (otherwise stuck sub-account orders
        # would never be auto-detected as orphans).
        hl_open_orders: list = []
        hl_positions: list = []
        try:
            clients = await asyncio.wait_for(
                _fetch_engine_clients(engine), timeout=4.0)
            async def _fetch_for(c):
                oo, pp = await asyncio.gather(
                    c.list_open_orders(), c.list_open_positions(),
                    return_exceptions=False)
                return oo or [], pp or []
            results = await asyncio.wait_for(
                asyncio.gather(*(_fetch_for(c) for c in clients.values()),
                                return_exceptions=True),
                timeout=12.0,
            )
            for r in results:
                if isinstance(r, Exception):
                    log.warning("cleanup Pass 0: per-client fetch failed: %s", r)
                    continue
                oo, pp = r
                hl_open_orders.extend(oo)
                hl_positions.extend(pp)
        except asyncio.TimeoutError:
            pass0_error = "HL queries timed out after 12s — Pass 0 skipped"
            log.warning("cleanup Pass 0: HL queries timed out")
        except Exception as e:
            pass0_error = f"HL query error: {type(e).__name__}: {e}"
            log.exception("cleanup Pass 0: HL query failed")
        if not pass0_error:
            hl_oids = {str(o.get("oid", "")) for o in (hl_open_orders or [])
                       if o.get("oid")}
            hl_position_coins = {
                str(p.get("coin", "")) for p in (hl_positions or [])
                if p.get("coin") and float(p.get("szi", 0) or 0) != 0
            }
            try:
                with dashboard_store._conn() as c:
                    suspect = c.execute(
                        "SELECT id, alert_dedup_key, exchange_order_id, symbol, status "
                        "FROM live_orders WHERE status IN ('cancelled','error','rejected')"
                    ).fetchall()
            except Exception as e:
                pass0_error = f"DB query for suspect rows failed: {e}"
                log.exception("cleanup Pass 0: suspect query failed")
                suspect = []
            for row in suspect:
                try:
                    oid = row["exchange_order_id"]
                    coin = row["symbol"]
                    new_status: str | None = None
                    if oid and str(oid) in hl_oids:
                        new_status = "open"
                    elif coin and coin in hl_position_coins:
                        new_status = "filled"
                    if not new_status:
                        continue
                    dashboard_store.update_live_order(
                        row["id"], status=new_status, error_msg=None,
                    )
                    try:
                        journal_store.update_entry(
                            row["alert_dedup_key"],
                            closed_at=None, result="Pending",
                            close_price=None, r_realized=None,
                        )
                    except Exception:
                        log.exception("resync: journal reopen failed for %s",
                                       row["alert_dedup_key"])
                    resynced_to_active.append({
                        "dedup_key": row["alert_dedup_key"],
                        "symbol": coin,
                        "from_status": row["status"],
                        "to_status": new_status,
                        "oid": str(oid) if oid else None,
                    })
                except Exception as e:
                    log.warning("cleanup Pass 0: row failed for %s: %s",
                                 row.get("alert_dedup_key"), e)

    # ---- PASS 1: close stale journal entries ----
    # After Pass 0 ran successfully against HL, any live_orders row still
    # in 'error' status means HL definitively does NOT have that order
    # (otherwise Pass 0 would have promoted it to 'open' or 'filled'). So
    # we can treat 'error' as safe-to-close when Pass 0 succeeded.
    hl_check_succeeded = (pass0_error is None
                          and engine is not None
                          and engine.client is not None)
    safe_lo_statuses = (("cancelled", "rejected", "error", None)
                        if hl_check_succeeded
                        else ("cancelled", "rejected", None))
    with dashboard_store._conn() as c:
        rows = c.execute(
            "SELECT es.alert_dedup_key, es.result, "
            "  (SELECT lo.status FROM live_orders lo "
            "   WHERE lo.alert_dedup_key = es.alert_dedup_key "
            "   ORDER BY lo.id DESC LIMIT 1) AS lo_status "
            "FROM executed_setups es "
            "WHERE es.result LIKE 'rejected:%' OR es.result LIKE 'error:%'"
        ).fetchall()
    for r in rows:
        dedup_key = r["alert_dedup_key"]
        result_text = r["result"]
        lo_status = r["lo_status"]
        # Safety gate: only close if we're confident nothing is live on HL.
        # safe_lo_statuses is broader when Pass 0 successfully verified
        # against HL ('error' becomes safe because Pass 0 would have
        # promoted to 'open'/'filled' if HL still had the order).
        is_safe = (
            result_text.startswith("rejected:")
            or lo_status in safe_lo_statuses
        )
        if not is_safe:
            skipped_for_safety.append({
                "dedup_key": dedup_key, "engine_result": result_text,
                "live_order_status": lo_status,
            })
            continue
        try:
            with journal_store._conn() as jc:
                je = jc.execute(
                    "SELECT 1 FROM journal_entries WHERE alert_dedup_key=? "
                    "AND closed_at IS NULL", [dedup_key],
                ).fetchone()
            if not je:
                continue
            ok = journal_store.close_trade(
                dedup_key=dedup_key,
                result=f"Engine skipped: {result_text[:80]}",
                r_realized=0.0,
                close_price=0.0,
            )
            if ok:
                closed.append({"dedup_key": dedup_key, "reason": result_text})
        except Exception as e:
            log.warning("cleanup: failed for %s: %s", dedup_key, e)
    dashboard_store.log_admin_action(
        "cleanup_open_positions", actor_ip,
        details={"closed_count": len(closed),
                 "skipped_for_safety_count": len(skipped_for_safety)},
    )
    # Second pass: RE-OPEN journal entries that were incorrectly closed
    # (by the old aggressive auto-close bug) while their live_orders row
    # still shows the position as active on HL.
    reopened = []
    with dashboard_store._conn() as c:
        active_orders = c.execute(
            "SELECT alert_dedup_key, status FROM live_orders "
            "WHERE status IN ('submitted','open','filled')"
        ).fetchall()
    for r in active_orders:
        dedup_key = r["alert_dedup_key"]
        try:
            with journal_store._conn() as jc:
                je = jc.execute(
                    "SELECT closed_at, result FROM journal_entries "
                    "WHERE alert_dedup_key=?", [dedup_key],
                ).fetchone()
            if not je or je["closed_at"] is None:
                continue  # already open or no journal row — nothing to do
            # Only re-open if the close reason looks like the auto-close
            # bug (engine-skipped pre-fix). Don't re-open trades closed
            # legitimately by the reconciler or TradeMonitor.
            old_result = (je["result"] or "")
            if not old_result.lower().startswith(("engine skipped:", "engine error:")):
                continue
            ok = journal_store.update_entry(
                dedup_key,
                closed_at=None,
                result="Pending",
                close_price=None,
                r_realized=None,
            )
            if ok:
                reopened.append({"dedup_key": dedup_key,
                                  "was_closed_as": old_result})
        except Exception as e:
            log.warning("cleanup reopen: failed for %s: %s", dedup_key, e)

    # PASS 3 (phantom-close revert): journal entries closed by TradeMonitor
    # via candle-touch detection on alerts whose engine LIMIT NEVER FILLED.
    # The monitor saw a TP-side bar wick and recorded a phantom 2R win
    # even though the entry never executed on HL. Fixed going forward in
    # journal.list_open_trades, but historical rows need reverting.
    #
    # Criteria: live_orders.status is 'submitted' or 'open' (entry not
    # filled yet) AND journal_entries.closed_at is NOT NULL. These are
    # unambiguous phantom closes — no real trade happened.
    phantom_reverted = []
    with dashboard_store._conn() as c:
        unfilled_orders = c.execute(
            "SELECT alert_dedup_key FROM live_orders "
            "WHERE status IN ('submitted', 'open')"
        ).fetchall()
    for r in unfilled_orders:
        dedup_key = r["alert_dedup_key"]
        try:
            with journal_store._conn() as jc:
                je = jc.execute(
                    "SELECT closed_at, result, r_realized FROM journal_entries "
                    "WHERE alert_dedup_key=?", [dedup_key],
                ).fetchone()
            if not je or je["closed_at"] is None:
                continue  # not closed -> nothing to revert
            old_result = (je["result"] or "")
            old_r = je["r_realized"]
            ok = journal_store.update_entry(
                dedup_key,
                closed_at=None,
                result="Pending",
                close_price=None,
                r_realized=None,
            )
            if ok:
                phantom_reverted.append({
                    "dedup_key": dedup_key,
                    "was_closed_as": old_result,
                    "phantom_r": old_r,
                })
        except Exception as e:
            log.warning("phantom revert: failed for %s: %s", dedup_key, e)

    dashboard_store.log_admin_action(
        "cleanup_open_positions", actor_ip,
        details={"closed_count": len(closed),
                 "reopened_count": len(reopened),
                 "resynced_to_active_count": len(resynced_to_active),
                 "phantom_reverted_count": len(phantom_reverted),
                 "skipped_for_safety_count": len(skipped_for_safety)},
    )
    return {
        "ok": True,
        "closed_count": len(closed),
        "reopened_count": len(reopened),
        "resynced_to_active_count": len(resynced_to_active),
        "phantom_reverted_count": len(phantom_reverted),
        "closed": closed[:50],
        "reopened": reopened[:50],
        "resynced_to_active": resynced_to_active[:50],
        "phantom_reverted": phantom_reverted[:50],
        "skipped_for_safety": skipped_for_safety[:50],
        "pass0_error": pass0_error,
        "note": ("resynced_to_active: live_orders rows the engine thought "
                 "were cancelled but HL still has them — local status "
                 "corrected and journal re-opened. "
                 "reopened: journal entries that were prematurely closed "
                 "by the old auto-close bug while their HL order is live. "
                 "phantom_reverted: journal entries closed by TradeMonitor "
                 "candle-touch on alerts whose engine limit never filled — "
                 "phantom wins/losses removed from analytics."),
    }


class SubAccountUpsertRequest(BaseModel):
    """Add or edit a sub-account record. agent_key is optional —
    when blank/null, the master account's agent signs for this
    sub-account (Hyperliquid supports this via the subAccountUser
    field on order actions). When set, it's Fernet-encrypted with
    ADMIN_SECRET before persisting."""
    id: int | None = None  # set on edit, blank on create
    name: str
    address: str
    agent_key: str | None = None
    enabled: bool = True
    allocation_priority: int = 100
    notes: str | None = None


@app.get("/admin/sub_accounts")
async def admin_list_sub_accounts(actor_ip: str = Depends(require_admin)):
    """List configured sub-accounts. Agent keys never returned — only
    a 'has_agent_key' boolean."""
    return {"ok": True, "sub_accounts": dashboard_store.list_sub_accounts()}


@app.post("/admin/sub_accounts")
async def admin_upsert_sub_account(body: SubAccountUpsertRequest,
                                     actor_ip: str = Depends(require_admin)):
    """Create or edit a sub-account. Agent key (if provided) is encrypted
    at rest with a key derived from ADMIN_SECRET. Audited."""
    if not ADMIN_SECRET:
        raise HTTPException(503, "ADMIN_SECRET must be set on the deploy")
    try:
        if body.id:
            update_fields = {
                "name": body.name, "address": body.address,
                "enabled": body.enabled,
                "allocation_priority": body.allocation_priority,
                "notes": body.notes,
            }
            if body.agent_key is not None:
                update_fields["agent_key"] = body.agent_key
            ok = dashboard_store.update_sub_account(
                body.id, admin_secret=ADMIN_SECRET, **update_fields,
            )
            if not ok:
                raise HTTPException(404, f"sub-account id {body.id} not found")
            new_id = body.id
        else:
            new_id = dashboard_store.add_sub_account(
                name=body.name, address=body.address,
                agent_key=body.agent_key, admin_secret=ADMIN_SECRET,
                allocation_priority=body.allocation_priority,
                notes=body.notes,
            )
    except ValueError as e:
        raise HTTPException(400, str(e))
    # Drop cached sub-account client so the engine rebuilds it on the
    # next alert with the new config (address / agent key may have changed).
    engine = getattr(app.state, "engine", None)
    if engine is not None and body.id:
        engine.invalidate_sub_client_cache(body.id)
    dashboard_store.log_admin_action(
        "sub_account_upsert", actor_ip,
        details={"id": new_id, "name": body.name, "address": body.address,
                 "enabled": body.enabled},
    )
    return {"ok": True, "id": new_id}


@app.post("/admin/sub_accounts/{sub_id}/toggle")
async def admin_toggle_sub_account(sub_id: int, enabled: bool,
                                     actor_ip: str = Depends(require_admin)):
    """Flip the enabled flag on a sub-account. Quick kill switch — when
    set False, engine routing skips this sub for new trades (existing
    trades on it continue running until they resolve naturally). When
    set True again, engine resumes routing to it per priority order.

    Also invalidates the engine's client cache so the next trade routed
    here uses fresh creds."""
    if not ADMIN_SECRET:
        raise HTTPException(503, "ADMIN_SECRET must be set on the deploy")
    existing = dashboard_store.get_sub_account(sub_id)
    if not existing:
        raise HTTPException(404, f"sub-account {sub_id} not found")
    try:
        ok = dashboard_store.update_sub_account(
            sub_id, admin_secret=ADMIN_SECRET, enabled=enabled,
        )
    except Exception as e:
        raise HTTPException(400, f"toggle failed: {type(e).__name__}: {e}")
    engine = getattr(app.state, "engine", None)
    if engine is not None:
        try:
            engine.invalidate_sub_client_cache(sub_id)
        except Exception:
            log.exception("toggle: invalidate_sub_client_cache failed for sub=%s", sub_id)
    dashboard_store.log_admin_action(
        "sub_account_toggle", actor_ip,
        details={"id": sub_id, "enabled": enabled},
    )
    return {"ok": True, "id": sub_id, "enabled": enabled}


@app.delete("/admin/sub_accounts/{sub_id}")
async def admin_delete_sub_account(sub_id: int,
                                     actor_ip: str = Depends(require_admin)):
    """Remove a sub-account record. live_orders rows that reference it
    remain — only the config row is deleted."""
    ok = dashboard_store.delete_sub_account(sub_id)
    if not ok:
        raise HTTPException(404, f"sub-account id {sub_id} not found")
    engine = getattr(app.state, "engine", None)
    if engine is not None:
        engine.invalidate_sub_client_cache(sub_id)
    dashboard_store.log_admin_action(
        "sub_account_delete", actor_ip, details={"id": sub_id},
    )
    return {"ok": True}


@app.get("/admin/diagnostics")
async def admin_diagnostics(actor_ip: str = Depends(require_admin)):
    """Surfaces everything the engine sees about Hyperliquid so the
    operator can debug 'engine says $0 but my wallet shows $X' issues.
    Includes the configured network, account address, the agent's
    derived address (so you can verify it matches what you approved on
    HL), and the raw user_state + a sample mark price.

    Auth: X-Admin-Secret header."""
    engine = getattr(app.state, "engine", None)
    out: dict[str, Any] = {
        "ok": True,
        "engine_initialized": engine is not None,
        "has_credentials": engine.cfg.has_credentials if engine else False,
    }
    if engine is None:
        return out
    out["config"] = {
        "network": engine.cfg.network,
        "account_address": engine.cfg.account_address,
        "min_account_equity_usd": engine.cfg.min_account_equity_usd,
        "risk_pct_per_trade": engine.cfg.risk_pct_per_trade,
        "max_position_usd": engine.cfg.max_position_usd,
    }
    out["live_config"] = dashboard_store.get_engine_config()
    # The detector module's current effective thresholds — what the
    # detector ACTUALLY uses right now, after any dashboard overrides
    # have been pushed in by the refresh task. Operator sees this in
    # the diagnose popup to verify their save took effect.
    try:
        from detector import current_detector_thresholds
        out["detector_thresholds"] = current_detector_thresholds()
    except Exception as e:
        out["detector_thresholds_error"] = str(e)

    if engine.client is None:
        # Surface retry-loop status so the operator can tell whether
        # the engine is trying to recover or has given up.
        if engine.cfg.has_credentials:
            attempts = getattr(engine, "_client_retry_attempts", 0)
            retry_task = getattr(engine, "_client_retry_task", None)
            retry_alive = bool(retry_task and not retry_task.done())
            if retry_alive:
                out["client_retry_status"] = (
                    f"retrying ({attempts} attempt{'s' if attempts != 1 else ''} "
                    "so far) — HL client init failing. Check Railway logs for "
                    "'HyperliquidClient build failed' to see the underlying error."
                )
            elif attempts > 0:
                out["client_retry_status"] = (
                    f"retry loop exited after {attempts} attempt(s) without "
                    "success. Engine.start() may need to be re-invoked or the "
                    "process restarted."
                )
            else:
                out["client_retry_status"] = (
                    "retry loop never started — engine.start() may not have run "
                    "or has_credentials was False at start time."
                )
            out["note"] = (
                "engine.client is None despite credentials being set — HL "
                "initialization failed. See client_retry_status above and "
                "Railway logs."
            )
        else:
            out["note"] = (
                "engine.client is None — HYPERLIQUID_ACCOUNT_ADDRESS or "
                "HYPERLIQUID_AGENT_KEY missing on Railway. Set both and "
                "redeploy."
            )
        return out

    try:
        out["agent_address"] = engine.client.agent_address()
    except Exception as e:
        out["agent_address_error"] = str(e)

    # Common misconfiguration: operator pasted the agent's address into
    # HYPERLIQUID_ACCOUNT_ADDRESS. Agents never hold funds, so the SDK
    # then reads $0 equity and the engine rejects with min_equity. Flag
    # this prominently — it's a 30-second fix once spotted but invisible
    # without diagnostics.
    if (out.get("agent_address") and
            out["agent_address"].lower() == (engine.cfg.account_address or "").lower()):
        out["warnings"] = out.get("warnings", []) + [
            "MISCONFIGURATION: HYPERLIQUID_ACCOUNT_ADDRESS matches the agent's "
            "derived address. These must be DIFFERENT wallets — account_address "
            "is your funded main wallet, agent_key signs trades for it. Set "
            "HYPERLIQUID_ACCOUNT_ADDRESS to the wallet holding your USDC."
        ]

    # The number the engine ACTUALLY uses for pre-trade checks + sizing.
    # Goes through the same fallback chain (marginSummary -> crossMargin ->
    # spot USDC for unified accounts) as the live trading path.
    try:
        out["effective_equity_usd"] = await engine.client.get_account_equity_usd()
    except Exception as e:
        out["effective_equity_error"] = f"{type(e).__name__}: {e}"

    try:
        raw_state = await engine.client.get_raw_user_state()
        out["raw_user_state"] = raw_state
        # Convenience extractions
        ms = raw_state.get("marginSummary", {}) if isinstance(raw_state, dict) else {}
        cms = raw_state.get("crossMarginSummary", {}) if isinstance(raw_state, dict) else {}
        out["computed_equity_usd"] = float(ms.get("accountValue", 0) or 0)
        out["cross_equity_usd"] = float(cms.get("accountValue", 0) or 0)
        out["withdrawable_usd"] = float(raw_state.get("withdrawable", 0) or 0)
        out["positions_count"] = len(raw_state.get("assetPositions", []) or [])
        # Top-level keys + types so the operator can see what shape HL
        # actually returned (the engine's extraction logic targets specific
        # keys — if they're missing, this tells us where to look).
        if isinstance(raw_state, dict):
            out["raw_user_state_keys"] = sorted(raw_state.keys())
        # Per-position leverage info (informational — engine doesn't set
        # this; HL applies the account's per-asset leverage setting).
        ap = raw_state.get("assetPositions", []) if isinstance(raw_state, dict) else []
        leverage_info = []
        for entry in ap:
            pos = entry.get("position", {}) if isinstance(entry, dict) else {}
            lev = pos.get("leverage", {}) if isinstance(pos, dict) else {}
            if pos.get("coin"):
                leverage_info.append({
                    "coin": pos.get("coin"),
                    "szi": pos.get("szi"),
                    "leverage_type": lev.get("type") if isinstance(lev, dict) else None,
                    "leverage_value": lev.get("value") if isinstance(lev, dict) else None,
                    "margin_used": pos.get("marginUsed"),
                    "unrealized_pnl": pos.get("unrealizedPnl"),
                })
        out["open_position_leverage"] = leverage_info
    except Exception as e:
        out["user_state_error"] = f"{type(e).__name__}: {e}"

    # Spot state too — unified accounts may report balances under the
    # spot endpoint rather than user_state.
    try:
        spot = await engine.client.get_raw_spot_state()
        out["raw_spot_state"] = spot
        if isinstance(spot, dict):
            balances = spot.get("balances") or spot.get("spotBalances") or []
            out["spot_balances_summary"] = [
                {"coin": b.get("coin"), "total": b.get("total"),
                 "hold": b.get("hold")}
                for b in balances if isinstance(b, dict)
            ]
    except Exception as e:
        out["spot_state_error"] = f"{type(e).__name__}: {e}"

    try:
        out["btc_mark"] = await engine.client.get_mark_price("BTC")
    except Exception as e:
        out["btc_mark_error"] = f"{type(e).__name__}: {e}"

    # Sub-account roster + live equity probe. Stored equity (from
    # reconciler) shows what the dashboard normally displays; live_check
    # makes a fresh HL call NOW to surface 'agent key not approved' /
    # 'address wrong' errors immediately in Diagnose without waiting for
    # the next reconciler tick.
    try:
        subs_meta = dashboard_store.list_sub_accounts()
        sub_results = []
        for sm in subs_meta:
            entry = {
                "id": sm["id"], "name": sm["name"], "address": sm["address"],
                "enabled": bool(sm["enabled"]),
                "has_agent_key": bool(sm["has_agent_key"]),
                "last_seen_equity": sm.get("last_seen_equity"),
                "last_seen_at": sm.get("last_seen_at"),
            }
            try:
                sub_client, fail_reason = engine._get_client_for_sub_with_reason(
                    int(sm["id"]))
                if sub_client is None or sub_client is engine.client:
                    # Resolver fell back to master — surface the SPECIFIC
                    # reason so operator knows what to fix (decrypt
                    # failed vs no key vs constructor exception, etc.)
                    entry["live_check_error"] = (
                        f"sub-client fallback: {fail_reason or 'unknown'}"
                    )
                else:
                    entry["live_check_equity"] = await sub_client.get_account_equity_usd()
                    # Pull raw marginSummary + spot side-by-side so we can
                    # tell whether the equity is in perp margin (good) or
                    # spot-only (HL will reject perp orders).
                    try:
                        raw = await sub_client.get_raw_user_state()
                        ms = raw.get("marginSummary", {}) if isinstance(raw, dict) else {}
                        cms = raw.get("crossMarginSummary", {}) if isinstance(raw, dict) else {}
                        entry["perp_margin_value"] = float(ms.get("accountValue", 0) or 0)
                        entry["perp_cross_margin_value"] = float(cms.get("accountValue", 0) or 0)
                        entry["withdrawable"] = float(raw.get("withdrawable", 0) or 0) if isinstance(raw, dict) else 0
                    except Exception as e:
                        entry["raw_state_error"] = f"{type(e).__name__}: {e}"
                    try:
                        spot = await sub_client.get_raw_spot_state()
                        usdc = 0.0
                        for b in (spot.get("balances") if isinstance(spot, dict) else []) or []:
                            if isinstance(b, dict) and b.get("coin") == "USDC":
                                usdc = float(b.get("total", 0) or 0)
                                break
                        entry["spot_usdc"] = usdc
                    except Exception as e:
                        entry["spot_state_error"] = f"{type(e).__name__}: {e}"
            except Exception as e:
                entry["live_check_error"] = f"{type(e).__name__}: {e}"
            sub_results.append(entry)
        out["sub_accounts"] = sub_results
    except Exception as e:
        out["sub_accounts_error"] = f"{type(e).__name__}: {e}"

    # Unfilled-limit aging snapshot: shows the operator what the
    # reconciler is seeing, so they can verify why a limit hasn't been
    # cancelled yet (or confirm it's about to be).
    try:
        TF_SECONDS = {"1m": 60, "5m": 300, "15m": 900, "30m": 1800,
                      "1h": 3600, "4h": 14400, "1d": 86400}
        live_cfg = dashboard_store.get_engine_config()
        mult = (live_cfg.get("unfilled_limit_timeout_multiplier")
                or engine.cfg.unfilled_limit_timeout_multiplier or 5.0)
        rows = dashboard_store.list_live_orders(only_open=True, limit=200)
        unfilled = [r for r in rows
                    if r.get("status") in ("submitted", "open")]
        now = datetime.now(timezone.utc)
        aging = []
        for r in unfilled:
            placed = r.get("placed_at") or ""
            try:
                ts = datetime.fromisoformat(placed.replace("Z", "+00:00"))
                age_s = (now - ts).total_seconds()
            except Exception:
                age_s = None
            tf = r.get("timeframe") or "?"
            timeout_s = (TF_SECONDS.get(tf, 0) * mult) if tf in TF_SECONDS else None
            aging.append({
                "id": r.get("id"),
                "symbol": r.get("symbol"),
                "side": r.get("side"),
                "timeframe": tf,
                "age_seconds": round(age_s, 1) if age_s is not None else None,
                "timeout_seconds": timeout_s,
                "will_expire": (age_s is not None and timeout_s is not None
                                and age_s > timeout_s),
                "status": r.get("status"),
                "entry_oid": r.get("exchange_order_id"),
            })
        out["unfilled_limit_aging"] = aging
        out["unfilled_limit_multiplier"] = mult
    except Exception as e:
        out["unfilled_limit_aging_error"] = f"{type(e).__name__}: {e}"

    return out


@app.get("/admin/hl_performance")
async def admin_hl_performance(days: int = Query(14, ge=1, le=365),
                                actor_ip: str = Depends(require_admin)):
    """Live HL account performance + realized $ P&L from engine trades.

    Combines three data sources:
      * Current equity: live from HL via the engine client
      * Unrealized P&L: live from HL's open positions
      * Realized P&L: computed from our trades table (engine-auto rows
                       only), using r_realized × notional × stop_pct

    Period filter applies to realized P&L only — current/unrealized are
    always 'now'."""
    since = datetime.now(timezone.utc) - timedelta(days=days)
    engine = getattr(app.state, "engine", None)
    out: dict[str, Any] = {
        "ok": True,
        "since": since.isoformat(),
        "days": days,
    }

    # --- Live HL state (summed across master + all enabled subs) ---
    # Before sub-accounts: only master was queried, so multi-sub deploys
    # showed $1.27 equity / 0 positions even with $200 on subs.
    out["current_equity_usd"] = None
    out["unrealized_pnl_usd"] = 0.0
    out["open_positions_count"] = 0
    out["positions"] = []
    out["equity_by_account"] = {}
    if engine and engine.client:
        try:
            total_eq, per_acct = await _sum_engine_equity(engine)
            out["current_equity_usd"] = round(total_eq, 2)
            # Resolve sub names for human-readable breakdown
            sub_names = {None: "master"}
            try:
                for s in dashboard_store.list_sub_accounts():
                    sub_names[int(s["id"])] = s.get("name") or f"sub-{s['id']}"
            except Exception:
                pass
            out["equity_by_account"] = {
                sub_names.get(sid, f"sub-{sid}"): (round(v, 2) if v is not None else None)
                for sid, v in per_acct.items()
            }
        except Exception as e:
            out["equity_error"] = str(e)
        try:
            positions = await _gather_engine_positions(engine)
            unrl_total = 0.0
            pos_summary = []
            for p in positions or []:
                try:
                    upnl = float(p.get("unrealizedPnl", 0) or 0)
                except (TypeError, ValueError):
                    upnl = 0.0
                unrl_total += upnl
                sid = p.get("sub_account_id")
                pos_summary.append({
                    "coin": p.get("coin"),
                    "size": p.get("szi"),
                    "entry_px": p.get("entryPx"),
                    "unrealized_pnl_usd": round(upnl, 2),
                    "margin_used": p.get("marginUsed"),
                    "leverage": (p.get("leverage", {}) or {}).get("value"),
                    "account": sub_names.get(sid, "master" if sid is None else f"sub-{sid}"),
                })
            out["unrealized_pnl_usd"] = round(unrl_total, 2)
            out["open_positions_count"] = len(pos_summary)
            out["positions"] = pos_summary
        except Exception as e:
            out["positions_error"] = str(e)

    # --- Realized $ P&L from our journal table (canonical source) ---
    # Use 'all' so both Reconciler-closed (bracket fills) AND
    # TradeMonitor-closed (candle touches) trades are counted. Filtering
    # to 'engine' would exclude most actual trades on accounts where
    # TradeMonitor is the active close path.
    # NOTE: this is computed from OUR journal_entries — may diverge from
    # HL's actual realized P&L if our DB is out of sync. The HL truth
    # is fetched below from user_fills.
    try:
        out["realized"] = dashboard_store.realized_pnl_summary(since, source="all")
    except Exception as e:
        out["realized_error"] = str(e)
        out["realized"] = {"totals": {"trades": 0, "realized_usd": 0,
                                       "total_r": 0, "win_rate": 0},
                            "by_symbol": [], "by_outcome": []}

    # --- Realized P&L SOURCE OF TRUTH: HL's actual fills ---
    # Pulls each account's user_fills since the window start, sums
    # closedPnl - fee. This is what HL UI shows for realized P&L
    # regardless of whether our journal_entries are correct.
    out["realized_pnl_hl_usd"] = 0.0
    out["realized_pnl_hl_gross"] = 0.0
    out["realized_pnl_hl_fees"] = 0.0
    out["realized_pnl_hl_fills"] = 0
    out["realized_pnl_hl_by_account"] = {}
    if engine and engine.client:
        start_time_ms = int(since.timestamp() * 1000)
        async def _hl_pnl(label: str, client):
            try:
                return label, await client.get_realized_pnl_since(start_time_ms)
            except Exception as e:
                return label, {"error": f"{type(e).__name__}: {e}"}
        coroutines = [_hl_pnl("master", engine.client)]
        # All enabled subs in parallel
        for sub in dashboard_store.list_sub_accounts(only_enabled=True):
            sid = int(sub["id"])
            sub_client = engine._get_client_for_sub(sid)
            if sub_client is None or sub_client is engine.client:
                continue
            coroutines.append(_hl_pnl(sub["name"], sub_client))
        try:
            results = await asyncio.gather(*coroutines, return_exceptions=False)
        except Exception as e:
            results = []
            out["realized_pnl_hl_error"] = str(e)
        total_net = 0.0
        total_gross = 0.0
        total_fees = 0.0
        total_fills = 0
        by_account: dict[str, dict] = {}
        for label, data in results:
            if "error" in data:
                by_account[label] = {"error": data["error"]}
                continue
            by_account[label] = {
                "net_usd": data["realized_pnl_usd"],
                "gross_usd": data["gross_realized_pnl_usd"],
                "fees_usd": data["total_fees_usd"],
                "fills": data["fill_count"],
            }
            total_net += data["realized_pnl_usd"]
            total_gross += data["gross_realized_pnl_usd"]
            total_fees += data["total_fees_usd"]
            total_fills += data["fill_count"]
        out["realized_pnl_hl_usd"] = round(total_net, 2)
        out["realized_pnl_hl_gross"] = round(total_gross, 2)
        out["realized_pnl_hl_fees"] = round(total_fees, 2)
        out["realized_pnl_hl_fills"] = total_fills
        out["realized_pnl_hl_by_account"] = by_account

    # Net (rough): HL realized + unrealized
    if out["current_equity_usd"] is not None:
        out["net_pnl_usd"] = round(
            (out.get("realized_pnl_hl_usd") or 0)
            + (out["unrealized_pnl_usd"] or 0), 2,
        )
    return out


@app.post("/admin/transfer_subs_to_perps")
async def admin_transfer_subs_to_perps(
    leave_in_spot: float = Query(0.10, ge=0.0, le=10.0,
                                    description="USDC amount to LEAVE in spot per sub (for gas/fees buffer). Default 0.10."),
    actor_ip: str = Depends(require_admin),
):
    """For each enabled sub-account with USDC sitting in spot but $0
    in perps margin, transfer (spot_USDC - leave_in_spot) from spot
    to perps. One-click fix for the 'insufficient margin' error
    pattern on non-unified sub-accounts.

    Skips:
      * Subs already with perp margin > 0 (no transfer needed)
      * Subs with sub-client broken (can't sign on their behalf)
      * Subs with spot USDC <= leave_in_spot (nothing to move)

    Returns per-sub outcome. Audited."""
    engine = getattr(app.state, "engine", None)
    if engine is None:
        raise HTTPException(503, "engine not initialized")
    results = []
    for sub in dashboard_store.list_sub_accounts(only_enabled=True):
        sid = int(sub["id"])
        sub_name = sub["name"]
        entry: dict[str, Any] = {"sub_account_id": sid, "name": sub_name,
                                  "address": sub["address"]}
        try:
            sub_client = engine._get_client_for_sub(sid)
            if sub_client is None or sub_client is engine.client:
                entry["status"] = "skipped_broken_subclient"
                results.append(entry)
                continue
            # Check current state
            raw = await sub_client.get_raw_user_state()
            perp_value = float(raw.get("marginSummary", {}).get("accountValue", 0) or 0)
            cross_value = float(raw.get("crossMarginSummary", {}).get("accountValue", 0) or 0)
            if perp_value > 0 or cross_value > 0:
                entry["status"] = "skipped_already_in_perps"
                entry["perp_value"] = max(perp_value, cross_value)
                results.append(entry)
                continue
            spot = await sub_client.get_raw_spot_state()
            spot_usdc = 0.0
            for b in (spot.get("balances") if isinstance(spot, dict) else []) or []:
                if isinstance(b, dict) and b.get("coin") == "USDC":
                    spot_usdc = float(b.get("total", 0) or 0)
                    break
            transfer_amt = round(spot_usdc - leave_in_spot, 4)
            if transfer_amt <= 0:
                entry["status"] = "skipped_no_spot_to_move"
                entry["spot_usdc"] = spot_usdc
                results.append(entry)
                continue
            # Do the transfer
            resp = await sub_client.usd_class_transfer(transfer_amt, to_perp=True)
            entry["transferred"] = transfer_amt
            entry["hl_response"] = resp
            entry["status"] = "ok" if (isinstance(resp, dict)
                                         and resp.get("status") == "ok") else "transfer_failed"
        except Exception as e:
            entry["status"] = "error"
            entry["error"] = f"{type(e).__name__}: {e}"
        results.append(entry)
    dashboard_store.log_admin_action(
        "transfer_subs_to_perps", actor_ip,
        details={"leave_in_spot": leave_in_spot,
                 "results": [{"id": r.get("sub_account_id"),
                              "status": r.get("status"),
                              "transferred": r.get("transferred")}
                             for r in results]},
    )
    return {"ok": True, "leave_in_spot": leave_in_spot, "results": results}


@app.post("/admin/sweep_spot_to_perp")
async def admin_sweep_spot_to_perp(
    dry_run: bool = Query(True),
    min_sweep_usd: float = Query(1.0, ge=0.0, le=100.0,
                                   description="Skip accounts with spot USDC below this (dust threshold)"),
    actor_ip: str = Depends(require_admin),
):
    """Diagnose accounts with stranded spot USDC and attempt to sweep it
    into the perp wallet via usd_class_transfer.

    HARD LIMITATION: HL's usdClassTransfer is a USER-SIGNED action
    (sign_user_signed_action in the SDK), not agent-signable.
    The agent we use for automated trading CANNOT sign it. Calls
    will fail with 'Must deposit before performing actions. User:
    <agent_address>' — HL treats the agent itself as the user (which
    has $0), refuses the move.

    This endpoint is therefore mostly DIAGNOSTIC: it lists which
    accounts have spot USDC stranded, with explicit instructions
    that the spot→perp move must be done MANUALLY on HL UI per
    sub. It will still attempt the SDK call (in case HL ever
    enables agent-signed spot moves), but flags every 'Must
    deposit' error as 'user_signature_required'.

    Once perp wallets are funded (one-time manual operation per
    sub), the standard /admin/rebalance_subs flow handles all
    ongoing redistribution via subAccountTransfer (which IS
    agent-signable).

    Safety:
      - dry_run=true (default) previews; flip to false to attempt
      - Skips accounts with spot USDC below min_sweep_usd
      - Audited via dashboard_store.log_admin_action
    """
    engine = getattr(app.state, "engine", None)
    if engine is None or engine.client is None:
        raise HTTPException(500, "engine/client unavailable — live mode not configured")
    master = engine.client

    accounts: list[dict[str, Any]] = [{
        "sub_account_id": None,
        "name": "master",
        "address": master.cfg.account_address.lower(),
        "client": master,
    }]
    for sub in dashboard_store.list_sub_accounts(only_enabled=True):
        sid = int(sub["id"])
        sub_client = engine._get_client_for_sub(sid)
        if sub_client is None or sub_client is master:
            accounts.append({
                "sub_account_id": sid, "name": sub["name"],
                "address": sub["address"].lower(),
                "client": None, "probe_error": "sub_client_unavailable",
            })
            continue
        accounts.append({
            "sub_account_id": sid, "name": sub["name"],
            "address": sub["address"].lower(),
            "client": sub_client,
        })

    async def _probe_spot(acct):
        if acct.get("client") is None:
            return {**acct, "spot_usdc": None,
                    "probe_error": acct.get("probe_error", "no_client")}
        c = acct["client"]
        try:
            spot_state = await c._call(c._info.spot_user_state, acct["address"])
        except Exception as e:
            return {**acct, "spot_usdc": None,
                    "probe_error": f"spot_user_state: {type(e).__name__}: {e}"}
        spot_usdc = 0.0
        for b in (spot_state.get("balances")
                   if isinstance(spot_state, dict) else []) or []:
            if isinstance(b, dict) and b.get("coin") == "USDC":
                try:
                    spot_usdc = float(b.get("total", 0) or 0)
                except (TypeError, ValueError):
                    pass
                break
        return {**acct, "spot_usdc": round(spot_usdc, 6),
                "probe_error": None}

    probed = await asyncio.gather(*(_probe_spot(a) for a in accounts))

    plan: list[dict[str, Any]] = []
    for p in probed:
        if p.get("probe_error"):
            plan.append({"name": p["name"], "address": p["address"],
                         "spot_usdc": None, "action": "skip",
                         "reason": p["probe_error"]})
            continue
        s = p["spot_usdc"] or 0.0
        if s < min_sweep_usd:
            plan.append({"name": p["name"], "address": p["address"],
                         "spot_usdc": s, "action": "skip",
                         "reason": f"below min_sweep_usd ({min_sweep_usd})"})
            continue
        plan.append({"name": p["name"], "address": p["address"],
                     "spot_usdc": s, "action": "sweep",
                     "amount": s})

    manual_instructions = (
        "HL requires user-signed authorization for spot→perp transfer. "
        "Agents cannot sign this action class — only your master wallet can. "
        "For each account listed below, you must MANUALLY move USDC from "
        "spot → perp on HL UI: log in, switch to the account, find the "
        "spot wallet's 'Transfer to Perp' button, move the USDC. After "
        "every sub has perp USDC, /admin/rebalance_subs handles all "
        "ongoing redistribution automatically (subAccountTransfer IS "
        "agent-signable). This is a HL security boundary, not a code "
        "limitation."
    )

    if dry_run:
        return {
            "ok": True, "dry_run": True,
            "manual_action_required": True,
            "instructions": manual_instructions,
            "n_accounts": len(plan),
            "n_to_sweep": sum(1 for p in plan if p["action"] == "sweep"),
            "total_sweep_usd": round(
                sum(p.get("amount", 0) or 0 for p in plan if p["action"] == "sweep"),
                2),
            "plan": plan,
            "hint": ("This is a DIAGNOSTIC dry-run. Apply mode would "
                      "still fail with 'Must deposit' because the agent "
                      "can't sign usdClassTransfer. Do the moves on HL UI "
                      "manually, then click ⚖️ Rebalance Subs."),
        }

    # Apply mode — will likely fail with user_signature_required errors,
    # but we attempt in case HL ever enables agent-signed spot moves.
    applied: list[dict[str, Any]] = []
    errors: list[str] = []
    user_sig_required_count = 0
    for p in plan:
        if p["action"] != "sweep":
            applied.append(p)
            continue
        client = next((a["client"] for a in accounts
                        if a.get("address") == p["address"]
                        and a.get("client") is not None), None)
        if client is None:
            errors.append(f"{p['name']}: client unavailable post-probe")
            applied.append({**p, "applied": False,
                             "error": "client unavailable"})
            continue
        try:
            resp = await client.usd_class_transfer(
                amount=float(p["amount"]), to_perp=True)
            ok = isinstance(resp, dict) and resp.get("status") == "ok"
            # Specific detect: "Must deposit before performing actions"
            # is HL's signature for user-signed action attempted by agent.
            is_user_sig_err = (
                isinstance(resp, dict)
                and resp.get("status") == "err"
                and "must deposit" in str(resp.get("response", "")).lower()
            )
            if is_user_sig_err:
                user_sig_required_count += 1
                applied.append({**p, "applied": False,
                                 "error_class": "user_signature_required",
                                 "hl_response": resp,
                                 "note": ("HL requires master-wallet "
                                           "signature for spot→perp. Do "
                                           "this transfer on HL UI manually.")})
            else:
                applied.append({**p, "applied": ok,
                                 "hl_response": resp,
                                 "hl_response_status":
                                     resp.get("status") if isinstance(resp, dict) else "?"})
            if not ok and not is_user_sig_err:
                errors.append(f"{p['name']}: HL response {resp}")
        except Exception as e:
            errors.append(f"{p['name']}: {type(e).__name__}: {e}")
            log.exception("sweep: usd_class_transfer failed for %s", p["name"])
            applied.append({**p, "applied": False,
                             "error": f"{type(e).__name__}: {e}"})

    dashboard_store.log_admin_action(
        "sweep_spot_to_perp", actor_ip,
        details={
            "n_swept": sum(1 for a in applied if a.get("applied")),
            "n_failed": len(errors),
            "n_user_sig_required": user_sig_required_count,
            "total_swept_usd": round(
                sum(a.get("amount", 0) or 0 for a in applied
                    if a.get("applied")), 2),
        },
    )

    completion_hint = (
        f"{user_sig_required_count} account(s) need MANUAL spot→perp "
        f"transfer on HL UI. Open HL, switch to each listed account, "
        f"move USDC from spot wallet to perp. After that's done across "
        f"all subs, click ⚖️ Rebalance Subs to redistribute."
    ) if user_sig_required_count > 0 else (
        "Sweep complete. Re-run /admin/diagnostics to see updated "
        "perp balances, then /admin/rebalance_subs."
    )

    return {
        "ok": True, "dry_run": False,
        "manual_action_required": user_sig_required_count > 0,
        "instructions": (manual_instructions
                            if user_sig_required_count > 0 else None),
        "n_accounts": len(plan),
        "n_swept": sum(1 for a in applied if a.get("applied")),
        "n_user_sig_required": user_sig_required_count,
        "n_errors": len(errors),
        "applied": applied,
        "errors": errors,
        "hint": completion_hint,
    }


@app.post("/admin/auto_rebalance_test")
async def admin_auto_rebalance_test(
    dry_run_only: bool = Query(True,
        description="True (default): preview decision + plan, don't apply. False: actually run a real apply (force-bypassing the throttle)."),
    actor_ip: str = Depends(require_admin),
):
    """Verify the auto-rebalance loop end-to-end by running one
    iteration on demand.

    Runs the EXACT SAME code path the background task uses (the
    `_run_auto_rebalance_iteration` helper bound to app.state), with
    `force_now=True` to bypass the last_run_at throttle. Returns the
    decision the loop would have made + the data it based that
    decision on.

    Default (dry_run_only=true): previews the decision and the
    transfers that would execute. Doesn't move any funds. Doesn't
    update auto_rebalance_last_run_at — so the next scheduled run
    is unaffected. Safe to run repeatedly to watch state evolve.

    dry_run_only=false: actually applies the transfers (like a
    forced auto-run). Does NOT update last_run_at (so the loop's
    timing is preserved). Use this when you want to verify the
    apply path itself works.

    Useful before flipping auto_rebalance_enabled=true so you can
    see exactly what the loop will do.

    Auth: X-Admin-Secret header.
    """
    runner = getattr(app.state, "run_auto_rebalance_iteration", None)
    if runner is None:
        raise HTTPException(
            503,
            "Auto-rebalance helper not initialized — engine.client may "
            "be missing or live mode isn't configured.")
    result = await runner(force_now=True, dry_run_only=dry_run_only)
    return {"ok": True, **result}


@app.post("/admin/rebalance_subs")
async def admin_rebalance_subs(
    dry_run: bool = Query(True),
    min_transfer_usd: float = Query(0.25, ge=0.0, le=100.0,
                                     description="Skip moves below this amount (avoids dust transfers). Lowered from 1.0→0.25 default because the $1 threshold could leave fund-side asymmetry — many subs slightly over target (e.g. +$0.80 each) get skipped while the pushes to under-funded subs proceed, draining master before the pulls can replenish it."),
    ignore_positions: bool = Query(True,
                                    description="Legacy no-op (May 2026): the rebalance now equalizes account_value (total perp equity), which correctly accounts for locked collateral behind positions and resting orders. The over-fund race that this flag previously guarded against by refusing is fixed mathematically. Kept for API backwards compatibility; the param is ignored."),
    include_master: bool = Query(False,
                                  description="If false (default), master is EXCLUDED from the pool — only subs get balanced. Master is just the routing hub. Set true to include master as a balanced participant."),
    actor_ip: str = Depends(require_admin),
):
    """Even out total perp equity (account_value) across enabled sub-accounts.

    Default model: master is a ROUTING HUB only. Its balance is not
    part of the math — subs get evened out among themselves. Master
    temporarily holds funds while we pull from over-funded subs and
    redistribute to under-funded ones; per-leg deltas net to zero on
    master if every transfer succeeds. Set include_master=true to
    treat master as a balanced participant (gets a 1/(N+1) share).

    Math (May 2026 — equalizes account_value, not transferable)
    ----------------------------------------------------------
    For each account we read three numbers from HL:
      transferable     = marginSummary.withdrawable  (free cash —
                         the bucket subAccountTransfer can move)
      account_value    = marginSummary.accountValue  (total perp
                         equity: free cash + locked collateral +
                         unrealized PnL)
      locked_collateral = account_value - transferable
                          (implicit reservation backing positions,
                          resting orders, and maintenance buffer)

    target = sum(account_value) / n_subs
    delta_total = target - account_value
      - delta_total > 0 → master → sub (push delta_total)
      - delta_total < 0 → sub → master, capped at sub.transferable
                          (can't move locked money)

    Why account_value, not transferable
    -----------------------------------
    Using transferable causes the over-fund race: a sub with a $30
    limit order shows ~$30 lower withdrawable, the rebalance tops it
    up, then the order resolves and the freed $30 piles on top —
    leaving that sub above target by ~$30. Using account_value, the
    locked $30 is already counted toward the sub's share of the pie,
    so no over-funding occurs regardless of order/position state.

    Partial executions
    ------------------
    If a pull (sub → master) needs more than the sub's free cash
    (because most of its equity is locked), the executable transfer
    is capped at transferable and the plan entry is marked
    `cap_reason`. The next rebalance run will finish the job once the
    locked collateral frees up (order fills or cancels, position
    closes). The response's `partial_executions` count flags how many
    legs hit this cap.

    Behavior knobs
    --------------
      - min_transfer_usd: skip dust moves below this absolute amount
      - dry_run=true: preview only
      - include_master=true: master joins as a balanced participant
      - HL has no sub↔sub transfer; all moves route through master
      - ignore_positions: legacy no-op kept for API back-compat
    """
    engine = getattr(app.state, "engine", None)
    if engine is None or engine.client is None:
        raise HTTPException(503, "engine/master client not initialized")
    master = engine.client

    # Build the list of accounts we'll rebalance. Master comes first; subs
    # use only_enabled=True (disabled subs stay out).
    accounts: list[dict[str, Any]] = [{
        "sub_account_id": None,
        "name": "master",
        "address": master.cfg.account_address.lower(),
        "client": master,
    }]
    for sub in dashboard_store.list_sub_accounts(only_enabled=True):
        sid = int(sub["id"])
        sub_client = engine._get_client_for_sub(sid)
        if sub_client is None or sub_client is master:
            # Broken agent key — skip but log it; can't read true state
            accounts.append({
                "sub_account_id": sid, "name": sub["name"],
                "address": sub["address"].lower(),
                "client": None, "error": "sub_client_unavailable",
            })
            continue
        accounts.append({
            "sub_account_id": sid, "name": sub["name"],
            "address": sub["address"].lower(),
            "client": sub_client,
        })

    # Read transferable USDC + open-position state for each account
    # concurrently.
    #
    # IMPORTANT — subAccountTransfer moves PERP-wallet USDC, not spot.
    # In UNIFIED mode, USDC sat in spot and perp's `withdrawable`
    # read ~$0; we read spot total + subtracted margin as a workaround.
    # In MANUAL mode (the post-2026-06 default for automated traders)
    # spot and perp are separate, so `subAccountTransfer` ONLY sees
    # what's in perp's withdrawable bucket. Computing transferable
    # from spot total over-estimates wildly and produces "Insufficient
    # balance for withdrawal" errors.
    #
    # So we probe BOTH wallets:
    #   - spot_usdc   = spot wallet's USDC (cosmetic / stuck balance)
    #   - perp_withdr = perp wallet's withdrawable USDC (what we can
    #                   actually move via subAccountTransfer)
    # The 'transferable' used for the rebalance plan is perp_withdr.
    # Spot USDC is surfaced as 'stranded' if non-zero — operator needs
    # to /admin/sweep_spot_to_perp first to make it transferable.
    async def _probe(acct):
        if acct.get("client") is None:
            return {**acct, "transferable": None, "spot_usdc": None,
                    "perp_withdrawable": None,
                    "account_value": None, "locked_collateral": None,
                    "margin_used": None, "has_position": False,
                    "n_positions": 0,
                    "has_open_orders": False, "n_open_orders": 0,
                    "probe_error": acct.get("error", "no_client")}
        c = acct["client"]
        # Three concurrent reads:
        #   - spot_user_state    → spot USDC (stranded in Manual mode)
        #   - user_state         → perp withdrawable + filled positions
        #   - open_orders        → resting orders (lock collateral but
        #                          szi==0, so they're invisible to
        #                          assetPositions). Without this read,
        #                          the rebalance refusal check misses
        #                          them and silently over-funds the sub.
        results = await asyncio.gather(
            c._call(c._info.spot_user_state, acct["address"]),
            c._call(c._info.user_state, acct["address"]),
            c._call(c._info.open_orders, acct["address"]),
            return_exceptions=True,
        )
        spot_state, perp_state, oo_state = results
        if isinstance(spot_state, BaseException):
            return {**acct, "transferable": None, "spot_usdc": None,
                    "perp_withdrawable": None,
                    "account_value": None, "locked_collateral": None,
                    "margin_used": None, "has_position": False,
                    "n_positions": 0,
                    "has_open_orders": False, "n_open_orders": 0,
                    "probe_error": f"spot_user_state: {type(spot_state).__name__}: {spot_state}"}
        if isinstance(perp_state, BaseException):
            return {**acct, "transferable": None, "spot_usdc": None,
                    "perp_withdrawable": None,
                    "account_value": None, "locked_collateral": None,
                    "margin_used": None, "has_position": False,
                    "n_positions": 0,
                    "has_open_orders": False, "n_open_orders": 0,
                    "probe_error": f"user_state: {type(perp_state).__name__}: {perp_state}"}
        # Open-orders read is non-fatal — if it fails we degrade to a
        # warning rather than aborting the whole probe. Conservative
        # default: assume orders may exist (set has_open_orders=True so
        # the refusal check blocks until the operator resolves it).
        oo_probe_warning: str | None = None
        if isinstance(oo_state, BaseException):
            oo_probe_warning = (
                f"open_orders read failed: {type(oo_state).__name__}: {oo_state}"
            )
            open_orders_list: list = []
            has_open_orders_conservative = True
        else:
            open_orders_list = oo_state if isinstance(oo_state, list) else []
            has_open_orders_conservative = bool(open_orders_list)
        # Spot wallet USDC (stranded in Manual mode until sweep_spot_to_perp)
        spot_usdc = 0.0
        for b in (spot_state.get("balances") if isinstance(spot_state, dict) else []) or []:
            if isinstance(b, dict) and b.get("coin") == "USDC":
                try:
                    spot_usdc = float(b.get("total", 0) or 0)
                except (TypeError, ValueError):
                    pass
                break
        # Perp wallet state
        perp_withdrawable = 0.0
        account_value = 0.0
        margin_used = 0.0
        positions: list = []
        if isinstance(perp_state, dict):
            ms = perp_state.get("marginSummary") or {}
            # `withdrawable` is the top-level perp-wallet free USDC field
            # HL returns. This is the EXACT amount subAccountTransfer
            # can pull. Falls back to accountValue - totalMarginUsed if
            # the field is missing (older API responses).
            try:
                perp_withdrawable = float(
                    perp_state.get("withdrawable", 0) or 0)
            except (TypeError, ValueError):
                perp_withdrawable = 0.0
            try:
                margin_used = float(ms.get("totalMarginUsed", 0) or 0)
            except (TypeError, ValueError):
                margin_used = 0.0
            # accountValue = total perp equity (free + locked + unrealized
            # PnL). This is what the rebalancer equalizes — withdrawable
            # alone causes the over-fund race because it under-reports any
            # sub with collateral locked behind a position OR resting order.
            try:
                account_value = float(ms.get("accountValue", 0) or 0)
            except (TypeError, ValueError):
                account_value = 0.0
            if perp_withdrawable <= 0:
                # Fallback for shapes where withdrawable isn't surfaced
                perp_withdrawable = max(0.0, account_value - margin_used)
            if account_value <= 0:
                # Fallback for the inverse shape (withdrawable set,
                # accountValue missing). Approximate as free + locked
                # margin — misses unrealized PnL but better than 0.
                account_value = perp_withdrawable + margin_used
            positions = [
                ap.get("position", {})
                for ap in (perp_state.get("assetPositions", []) or [])
                if float((ap.get("position") or {}).get("szi", 0) or 0) != 0
            ]
        # `transferable` = perp_withdrawable (the bucket subAccountTransfer
        # actually moves from — caps each per-leg transfer).
        # `account_value` = the metric we equalize across subs.
        # `locked_collateral` = account_value - transferable, the implicit
        # reservation backing positions + resting orders + maintenance buffer.
        transferable = max(0.0, perp_withdrawable)
        total_equity = max(0.0, account_value)
        locked_collateral = max(0.0, total_equity - transferable)
        return {**acct,
                "transferable": round(transferable, 6),
                "account_value": round(total_equity, 6),
                "locked_collateral": round(locked_collateral, 6),
                "spot_usdc": round(spot_usdc, 6),
                "perp_withdrawable": round(perp_withdrawable, 6),
                "margin_used": round(margin_used, 6),
                "has_position": bool(positions),
                "n_positions": len(positions),
                "has_open_orders": has_open_orders_conservative,
                "n_open_orders": len(open_orders_list),
                "probe_warning": oo_probe_warning,
                "probe_error": None}

    probed = await asyncio.gather(*(_probe(a) for a in accounts))

    probe_errors = [(p["name"], p["probe_error"]) for p in probed if p.get("probe_error")]
    # CRITICAL: failed-probe accounts must NOT be included in the
    # rebalance pool. Including them with transferable=0 would inflate
    # the imbalance and pull excess cash off the working accounts.
    usable = [p for p in probed if p.get("probe_error") is None]
    accounts_with_positions = [p for p in usable if p.get("has_position")]
    accounts_with_open_orders = [p for p in usable if p.get("has_open_orders")]
    # Refusal removed (May 2026): the rebalance math now equalizes
    # `account_value` (total perp equity), not `withdrawable`. Locked
    # collateral behind positions or resting orders is captured implicitly
    # as (account_value - transferable), so the math is correct whether
    # or not subs have positions/orders active. Pull-side transfers are
    # capped at each sub's `transferable` so we can't move locked money.
    # `accounts_with_positions` / `accounts_with_open_orders` are kept
    # below only as diagnostic flags surfaced in the response.

    if not usable:
        return {"ok": False, "error": "no_usable_accounts",
                "probe_errors": probe_errors,
                "hint": "Every account's probe failed — check that master + sub agents have valid keys."}

    # The pool is what we're averaging over. By default master is EXCLUDED
    # — it's just the routing hub. With include_master=true master gets
    # an equal share too.
    pool = usable if include_master else [
        p for p in usable if p["sub_account_id"] is not None
    ]
    if not pool:
        return {"ok": False, "error": "no_subs_in_pool",
                "hint": ("No enabled, probeable sub-accounts to rebalance. "
                         "Pass include_master=true to redistribute the "
                         "master balance itself.")}
    # Equalize total perp equity, not just free cash. This is what makes
    # the rebalance "correct regardless of positions/orders" — the locked
    # portion of each sub's equity is part of the same averaged pie.
    total_equity_sum = sum(p["account_value"] for p in pool)
    n = len(pool)
    target = total_equity_sum / n
    # Also surface the legacy "withdrawable-sum" metric so the UI can
    # still show "how much free cash is moving" alongside the new
    # equity-based math.
    total_transferable = sum(p["transferable"] for p in pool)

    # Build the per-account plan. Master always appears in the snapshot
    # (so the operator can see its current balance) but its delta is 0
    # by definition when include_master=false — it's the hub.
    plan = []
    partial_executions = 0  # diagnostic: how many pulls hit the free-cash cap
    for p in usable:
        in_pool = include_master or p["sub_account_id"] is not None
        if not in_pool:
            delta_total = 0.0
            executable = 0.0
            cap_reason: str | None = None
        else:
            delta_total = round(target - p["account_value"], 2)
            free = p["transferable"]  # what subAccountTransfer can move
            if delta_total >= 0:
                # Push from master to sub — master holds the bag, sub
                # always accepts. The master-side cap is enforced later
                # in the apply loop (running master_perp_withdrawable).
                executable = round(delta_total, 2)
                cap_reason = None
            else:
                # Pull from sub to master — capped at sub's free cash.
                # If locked collateral exceeds what we need to pull (i.e.
                # the sub is "over its share" but most of it is locked
                # behind a position/order), the executable transfer is
                # smaller than delta_total. When the position/order
                # resolves and frees up that locked amount, the next
                # rebalance picks up the remainder.
                need = abs(delta_total)
                executable = -round(min(need, free), 2)
                if need > free + 0.005:
                    cap_reason = (f"capped_by_free_cash: need ${need:.2f}, "
                                  f"have ${free:.2f} transferable; "
                                  f"${p['locked_collateral']:.2f} locked")
                    partial_executions += 1
                else:
                    cap_reason = None
        plan.append({
            "sub_account_id": p["sub_account_id"],
            "name": p["name"],
            "current_account_value": p["account_value"],
            "current_transferable": p["transferable"],
            "current_locked": p["locked_collateral"],
            "spot_usdc": p.get("spot_usdc"),
            "margin_used": p.get("margin_used"),
            "target": round(target, 2) if in_pool else None,
            "delta_total": delta_total,
            "executable_transfer": executable,
            "cap_reason": cap_reason,
            "in_pool": in_pool,
            "has_position": p.get("has_position", False),
            "n_positions": p.get("n_positions", 0),
            "has_open_orders": p.get("has_open_orders", False),
            "n_open_orders": p.get("n_open_orders", 0),
        })
    skipped_due_to_probe = [
        {"name": p["name"], "sub_account_id": p["sub_account_id"],
         "probe_error": p["probe_error"]}
        for p in probed if p.get("probe_error")
    ]

    # Compute the executable transfers. Master is the counterparty
    # (not a transfer target — its balance settles by conservation).
    transfers = []
    for entry in plan:
        if entry["sub_account_id"] is None:
            continue  # master is the counterparty
        exec_amount = entry["executable_transfer"]
        if abs(exec_amount) < min_transfer_usd:
            transfers.append({**entry, "action": "skip_below_threshold"})
            continue
        sub_addr = next((a["address"] for a in accounts
                         if a["sub_account_id"] == entry["sub_account_id"]), None)
        transfers.append({
            **entry,
            "action": "master_to_sub" if exec_amount > 0 else "sub_to_master",
            "transfer_usd": abs(exec_amount),
            "sub_address": sub_addr,
        })

    if dry_run:
        return {
            "ok": True, "dry_run": True,
            "include_master": include_master,
            "total_account_value": round(total_equity_sum, 2),
            "total_transferable": round(total_transferable, 2),
            "n_accounts": n,
            "target_per_account": round(target, 2),
            "math": "equalize_account_value",
            "partial_executions": partial_executions,
            "plan": plan,
            "transfers": transfers,
            "skipped_due_to_probe": skipped_due_to_probe,
            "probe_errors": probe_errors,
            # Snapshot exposes both account_value (new target metric) and
            # transferable (legacy / what subAccountTransfer can move) so
            # /dashboard + auto-loop can render per-account state on the
            # new math without breaking older callers reading transferable.
            "snapshot": [{"name": p["name"],
                          "account_value": p.get("account_value"),
                          "transferable": p.get("transferable"),
                          "locked_collateral": p.get("locked_collateral"),
                          "spot_usdc": p.get("spot_usdc"),
                          "perp_withdrawable": p.get("perp_withdrawable"),
                          "margin_used": p.get("margin_used"),
                          "has_position": p["has_position"],
                          "n_positions": p.get("n_positions", 0),
                          "has_open_orders": p.get("has_open_orders", False),
                          "n_open_orders": p.get("n_open_orders", 0),
                          "probe_warning": p.get("probe_warning"),
                          "probe_error": p.get("probe_error")}
                         for p in probed],
            "hint": "Re-run with dry_run=false to execute.",
        }

    # Apply: pull from over-funded subs first, then push to under-funded.
    # Order matters when master's withdrawable is low — we accumulate cash
    # before disbursing.
    #
    # Smart partial-fill: track master's running perp_withdrawable. After
    # pulls accumulate cash, if a push exceeds what master has (due to
    # min_transfer_usd asymmetry stranding small excesses), clip the push
    # to master's available balance and warn — partial fill is better than
    # a hard error that aborts the whole rebalance.
    pulls = [t for t in transfers if t.get("action") == "sub_to_master"]
    pushes = [t for t in transfers if t.get("action") == "master_to_sub"]
    applied: list[dict] = []
    errors: list[str] = []
    warnings_out: list[str] = []
    # Read master's starting perp_withdrawable so we can run the running
    # balance accurately (don't rely on dry-run snapshot which is already
    # stale once pulls fire).
    master_running = next((p.get("perp_withdrawable") or 0
                           for p in probed if p.get("name") == "master"), 0)

    # PULLS first — adds to master's running balance
    for t in pulls:
        try:
            resp = await master.sub_account_transfer(
                sub_address=t["sub_address"],
                usd_amount=t["transfer_usd"],
                is_deposit=False,  # sub → master
            )
            ok = isinstance(resp, dict) and resp.get("status") == "ok"
            applied.append({
                **t,
                "hl_response_status": resp.get("status") if isinstance(resp, dict) else "?",
                "hl_response": resp,
                "applied": ok,
            })
            if ok:
                master_running += t["transfer_usd"]
            else:
                errors.append(f"{t['name']}: HL response {resp}")
        except Exception as e:
            errors.append(f"{t['name']}: {type(e).__name__}: {e}")
            log.exception("rebalance: pull failed for %s", t["name"])
            applied.append({**t, "applied": False,
                            "error": f"{type(e).__name__}: {e}"})

    # PUSHES — clip to master's running balance with a small safety
    # cushion (0.05 keeps a sliver to absorb HL micro-rounding).
    SAFETY_RESERVE_USD = 0.05
    for t in pushes:
        requested = t["transfer_usd"]
        available = max(0.0, master_running - SAFETY_RESERVE_USD)
        actual_usd = min(requested, available)
        if actual_usd < min_transfer_usd:
            # Can't even push min_transfer_usd — skip and warn. This
            # happens when sub-threshold excesses (not pulled) leave
            # master too dry to fund any remaining pushes.
            shortfall = requested - master_running
            warnings_out.append(
                f"{t['name']}: skipped push of ${requested:.2f} — "
                f"master has $${master_running:.2f} after pulls "
                f"(short $${shortfall:.2f}). Lower min_transfer_usd "
                f"to free up sub-threshold excesses, then re-run.")
            applied.append({**t, "applied": False,
                            "skipped_reason": "master_insufficient",
                            "requested_usd": requested,
                            "master_available_usd": round(master_running, 4)})
            continue
        clipped = actual_usd < requested - 0.01
        try:
            resp = await master.sub_account_transfer(
                sub_address=t["sub_address"],
                usd_amount=actual_usd,
                is_deposit=True,  # master → sub
            )
            ok = isinstance(resp, dict) and resp.get("status") == "ok"
            applied_entry = {
                **t,
                "hl_response_status": resp.get("status") if isinstance(resp, dict) else "?",
                "hl_response": resp,
                "applied": ok,
            }
            if clipped:
                applied_entry["partial_fill"] = True
                applied_entry["requested_usd"] = requested
                applied_entry["actual_usd"] = round(actual_usd, 4)
                warnings_out.append(
                    f"{t['name']}: partial fill — requested "
                    f"${requested:.2f}, sent ${actual_usd:.2f} "
                    f"(master out of cash).")
            applied.append(applied_entry)
            if ok:
                master_running -= actual_usd
            else:
                errors.append(f"{t['name']}: HL response {resp}")
        except Exception as e:
            errors.append(f"{t['name']}: {type(e).__name__}: {e}")
            log.exception("rebalance: push failed for %s", t["name"])
            applied.append({**t, "applied": False,
                            "error": f"{type(e).__name__}: {e}"})

    dashboard_store.log_admin_action(
        "rebalance_subs", actor_ip,
        details={
            "total_transferable": round(total_transferable, 2),
            "target": round(target, 2),
            "applied_count": sum(1 for a in applied if a.get("applied")),
            "errors": len(errors),
            "warnings": len(warnings_out),
            "min_transfer_usd": min_transfer_usd,
        },
    )
    return {
        "ok": True, "dry_run": False,
        "include_master": include_master,
        "total_account_value": round(total_equity_sum, 2),
        "total_transferable": round(total_transferable, 2),
        "n_accounts": n,
        "target_per_account": round(target, 2),
        "math": "equalize_account_value",
        "partial_executions": partial_executions,
        "applied": applied,
        "errors": errors,
        "warnings": warnings_out,
        "skipped_due_to_probe": skipped_due_to_probe,
        "probe_errors": probe_errors,
        "min_transfer_usd_used": min_transfer_usd,
        "hint": ("Re-fetch /admin/diagnostics or click 📊 Diagnose to verify new "
                 "balances. partial_executions > 0 means one or more pulls were "
                 "capped by free-cash availability — the rebalance will finish "
                 "the job on the next run once locked collateral frees up."),
    }


@app.get("/admin/sub_rotation")
async def admin_sub_rotation(
    limit: int = Query(50, ge=1, le=500),
    actor_ip: str = Depends(require_admin),
):
    """Visibility into how the engine is rotating across sub-accounts.
    Returns:
      * Per-sub stats: total trades, last trade ts, whether currently
        free (no open position) or busy
      * Recent N orders with sub_account_id + symbol + status + ts so
        the operator can see the rotation in action
      * 'Master' is included as a row if any orders went there (legacy
        / fallback cases)

    Use this to confirm trades are distributing across subs as expected
    instead of pinning to Slot 1."""
    # Per-sub aggregates from live_orders
    with dashboard_store._conn() as c:
        agg = c.execute("""
            SELECT
                COALESCE(sub_account_id, -1) AS sid,
                COUNT(*) AS total,
                SUM(CASE WHEN status IN ('submitted','open','filled') THEN 1 ELSE 0 END) AS active,
                MAX(placed_at) AS last_at,
                SUM(CASE WHEN DATE(placed_at) = DATE('now') THEN 1 ELSE 0 END) AS today
            FROM live_orders
            GROUP BY COALESCE(sub_account_id, -1)
        """).fetchall()
    agg_by_sid = {int(r["sid"]): dict(r) for r in agg}
    # Sub metadata
    subs_meta = {int(s["id"]): s for s in dashboard_store.list_sub_accounts()}
    # Build per-sub view
    per_sub = []
    for sid, meta in subs_meta.items():
        a = agg_by_sid.get(sid, {})
        per_sub.append({
            "sub_account_id": sid,
            "name": meta["name"],
            "address": meta["address"],
            "enabled": bool(meta["enabled"]),
            "priority": meta["allocation_priority"],
            "total_orders": a.get("total", 0),
            "active_orders": a.get("active", 0),
            "today_orders": a.get("today", 0),
            "last_at": a.get("last_at"),
            "free": (a.get("active", 0) == 0) and bool(meta["enabled"]),
        })
    # Sort by priority (the order the engine picks them)
    per_sub.sort(key=lambda x: (x["priority"] or 999, x["sub_account_id"]))
    # Master row (sub_account_id NULL → -1 in our map)
    master = agg_by_sid.get(-1)
    master_row = {
        "sub_account_id": None,
        "name": "master",
        "total_orders": master.get("total", 0) if master else 0,
        "active_orders": master.get("active", 0) if master else 0,
        "today_orders": master.get("today", 0) if master else 0,
        "last_at": master.get("last_at") if master else None,
    }
    # Recent orders timeline
    with dashboard_store._conn() as c:
        recent = c.execute(
            "SELECT id, placed_at, symbol, side, qty, price, status, "
            "sub_account_id, alert_dedup_key "
            "FROM live_orders ORDER BY placed_at DESC LIMIT ?",
            [limit],
        ).fetchall()
    recent_rows = []
    for r in recent:
        row = dict(r)
        sid = row.get("sub_account_id")
        row["account_label"] = (subs_meta.get(int(sid), {}).get("name")
                                 if sid is not None else "master")
        recent_rows.append(row)
    return {
        "ok": True,
        "per_sub": per_sub,
        "master": master_row,
        "recent_orders": recent_rows,
    }


@app.get("/admin/pnl_calendar")
async def admin_pnl_calendar(
    days: int = Query(365, ge=1, le=365),
    actor_ip: str = Depends(require_admin),
):
    """Daily P&L calendar from HL fills (master + all enabled subs).

    Pulls user_fills_by_time from each account, groups fills by date
    in Eastern Time (matches the journal calendar's bucketing), sums
    net P&L (closedPnl - fees) per day. Source of truth is HL, NOT
    our journal_entries — so this view matches what HL UI shows even
    if our DB is out of sync.

    Returns:
        calendar: [{ date: 'YYYY-MM-DD', net_usd, gross_usd, fees_usd, fills }]
        totals: { net_usd, gross_usd, fees_usd, fills }
        winning_days, losing_days, breakeven_days, no_activity_days
        best_day, worst_day"""
    engine = getattr(app.state, "engine", None)
    if engine is None:
        raise HTTPException(503, "engine not initialized")

    since = datetime.now(timezone.utc) - timedelta(days=days)
    start_ms = int(since.timestamp() * 1000)

    async def _fetch(label: str, client):
        try:
            fills = await client._call(
                client._info.user_fills_by_time,
                client.cfg.account_address.lower(),
                start_ms,
            )
            return label, fills or []
        except Exception as e:
            return label, {"error": f"{type(e).__name__}: {e}"}

    coros = [_fetch("master", engine.client)]
    for sub in dashboard_store.list_sub_accounts(only_enabled=True):
        sid = int(sub["id"])
        c = engine._get_client_for_sub(sid)
        if c and c is not engine.client:
            coros.append(_fetch(sub["name"], c))

    try:
        results = await asyncio.gather(*coros, return_exceptions=False)
    except Exception as e:
        return {"ok": False, "error": f"fetch_failed: {e}"}

    # Group fills by Eastern-time date (matches the journal calendar's
    # bucketing — a fill at 23:30 ET on day N stays on day N, even
    # though UTC has rolled over).
    by_date: dict[str, dict] = {}
    fetch_errors: list[str] = []
    for label, data in results:
        if isinstance(data, dict) and "error" in data:
            fetch_errors.append(f"{label}: {data['error']}")
            continue
        for f in data:
            try:
                ts_ms = int(f.get("time", 0) or 0)
                pnl = float(f.get("closedPnl", 0) or 0)
                fee = float(f.get("fee", 0) or 0)
            except (TypeError, ValueError):
                continue
            if not ts_ms:
                continue
            dt = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).astimezone(ET)
            date_str = dt.strftime("%Y-%m-%d")
            d = by_date.setdefault(date_str, {
                "net_usd": 0.0, "gross_usd": 0.0,
                "fees_usd": 0.0, "fills": 0,
                "winning_fills": 0, "losing_fills": 0,
            })
            net = pnl - fee
            d["net_usd"] += net
            d["gross_usd"] += pnl
            d["fees_usd"] += fee
            # Count only fills with non-zero PnL (closing fills) — entry
            # fills have pnl=0 and shouldn't pad the activity count
            if pnl != 0:
                d["fills"] += 1
                if pnl > 0:
                    d["winning_fills"] += 1
                else:
                    d["losing_fills"] += 1

    # Build a full date range so empty days are visible too. Use ET
    # "today" as the anchor so day boundaries match the bucketing above.
    today_et = datetime.now(ET).date()
    calendar = []
    for i in range(days):
        date = today_et - timedelta(days=i)
        date_str = date.isoformat()
        entry = by_date.get(date_str, {
            "net_usd": 0.0, "gross_usd": 0.0,
            "fees_usd": 0.0, "fills": 0,
            "winning_fills": 0, "losing_fills": 0,
        })
        calendar.append({
            "date": date_str,
            "net_usd": round(entry["net_usd"], 2),
            "gross_usd": round(entry["gross_usd"], 2),
            "fees_usd": round(entry["fees_usd"], 4),
            "fills": entry["fills"],
            "winning_fills": entry["winning_fills"],
            "losing_fills": entry["losing_fills"],
        })

    # Stats
    winning_days = sum(1 for d in calendar if d["net_usd"] > 0)
    losing_days = sum(1 for d in calendar if d["net_usd"] < 0)
    breakeven_days = sum(1 for d in calendar if d["net_usd"] == 0 and d["fills"] > 0)
    no_activity_days = sum(1 for d in calendar if d["fills"] == 0)

    active_days = [d for d in calendar if d["fills"] > 0]
    best_day = max(active_days, key=lambda d: d["net_usd"], default=None)
    worst_day = min(active_days, key=lambda d: d["net_usd"], default=None)

    return {
        "ok": True,
        "days": days,
        "calendar": calendar,
        "totals": {
            "net_usd": round(sum(d["net_usd"] for d in calendar), 2),
            "gross_usd": round(sum(d["gross_usd"] for d in calendar), 2),
            "fees_usd": round(sum(d["fees_usd"] for d in calendar), 4),
            "fills": sum(d["fills"] for d in calendar),
        },
        "winning_days": winning_days,
        "losing_days": losing_days,
        "breakeven_days": breakeven_days,
        "no_activity_days": no_activity_days,
        "best_day": best_day,
        "worst_day": worst_day,
        "fetch_errors": fetch_errors,
        "note": ("Daily P&L from HL user_fills (NOT our journal_entries). "
                 "Dates in Eastern Time. Source of truth — matches HL UI."),
    }


@app.get("/admin/latest_trade_forensics")
async def admin_latest_trade_forensics(
    actor_ip: str = Depends(require_admin),
):
    """Full forensic dump for the MOST RECENT live_orders row,
    regardless of status. Same payload as /admin/trade_forensics but
    auto-picks the row so the user doesn't have to find the dedup_key.

    Use when 'the trade I just placed looks wrong' and you want all
    the state in one call."""
    with dashboard_store._conn() as c:
        row = c.execute(
            "SELECT alert_dedup_key FROM live_orders "
            "ORDER BY placed_at DESC LIMIT 1"
        ).fetchone()
    if not row:
        return {"ok": False, "error": "no live_orders rows found"}
    dedup_key = row["alert_dedup_key"]
    out: dict[str, Any] = {"ok": True, "dedup_key": dedup_key,
                            "picked_by": "most recent live_orders.placed_at"}
    # DB lookups (same shape as trade_forensics)
    with dashboard_store._conn() as c:
        for tbl in ("alerts", "live_orders", "trades", "executed_setups"):
            try:
                if tbl == "live_orders":
                    rows = c.execute(
                        f"SELECT * FROM {tbl} WHERE alert_dedup_key=? "
                        "ORDER BY id DESC", [dedup_key]).fetchall()
                    out[tbl] = [dict(r) for r in rows]
                elif tbl == "alerts":
                    r = c.execute(
                        f"SELECT * FROM {tbl} WHERE dedup_key=?",
                        [dedup_key]).fetchone()
                    out[tbl] = dict(r) if r else None
                else:
                    rows = c.execute(
                        f"SELECT * FROM {tbl} WHERE alert_dedup_key=? "
                        "ORDER BY id DESC", [dedup_key]).fetchall()
                    out[tbl] = [dict(r) for r in rows]
            except Exception as e:
                out[f"{tbl}_error"] = str(e)
    with journal_store._conn() as c:
        try:
            r = c.execute(
                "SELECT * FROM journal_entries WHERE alert_dedup_key=?",
                [dedup_key]).fetchone()
            out["journal_entries"] = dict(r) if r else None
        except Exception as e:
            out["journal_entries_error"] = str(e)

    # Pull HL truth for the routed sub: open_orders matching our oids,
    # positions on the coin, frontend_open_orders so we can see trigger
    # details.
    symbol = (out.get("alerts") or {}).get("symbol")
    lo_rows = out.get("live_orders") or []
    if lo_rows:
        latest_lo = lo_rows[0]
        sub_id = latest_lo.get("sub_account_id")
        engine = getattr(app.state, "engine", None)
        if engine:
            try:
                c = (engine._get_client_for_sub(sub_id)
                     if sub_id is not None else engine.client)
                if c is not None:
                    our_oids = set()
                    for k in ("exchange_order_id", "sl_oid",
                              "tp1_oid", "tp2_oid", "tp3_oid"):
                        v = latest_lo.get(k)
                        if v:
                            our_oids.add(str(v))
                    try:
                        positions = await c.list_open_positions()
                        out["hl_positions_for_coin"] = [
                            p for p in (positions or [])
                            if str(p.get("coin", "")) == symbol
                        ]
                    except Exception as e:
                        out["hl_positions_error"] = str(e)
                    try:
                        front = await c.list_frontend_open_orders()
                        coin_orders = [
                            o for o in (front or [])
                            if str(o.get("coin", "")) == symbol
                        ]
                        out["hl_open_orders_for_coin"] = coin_orders
                        out["hl_open_orders_matching_our_oids"] = [
                            o for o in coin_orders
                            if str(o.get("oid")) in our_oids
                        ]
                        out["our_oids"] = sorted(our_oids)
                    except Exception as e:
                        out["hl_open_orders_error"] = str(e)
            except Exception as e:
                out["hl_client_error"] = str(e)
    return out


@app.get("/admin/trade_forensics")
async def admin_trade_forensics(
    dedup_key: str = Query(..., description="alert dedup_key (e.g. 'BTCUSDT:5m:strict:PDH:...')"),
    actor_ip: str = Depends(require_admin),
):
    """Full forensic dump for one trade — useful when 'this trade looks
    wrong' and you need to trace exactly what happened.

    Returns:
      - alerts row (entry/sl/tp1-3/grade/timeframe/channel)
      - journal_entries row (result, r_realized, size_usd, closed_at,
        result_source — full closure state)
      - live_orders row(s) (status, oids, sub_account_id, error_msg)
      - trades row (engine-auto outcome)
      - executed_setups row (engine result string + details JSON)
      - audit_log entries mentioning this dedup_key
      - HL state for the routed sub: open_orders matching our oids,
        positions on the coin, user_fills matching our oids"""
    out: dict[str, Any] = {"ok": True, "dedup_key": dedup_key}
    # DB lookups
    with dashboard_store._conn() as c:
        for tbl in ("alerts", "live_orders", "trades", "executed_setups"):
            try:
                if tbl == "live_orders":
                    rows = c.execute(
                        f"SELECT * FROM {tbl} WHERE alert_dedup_key=? ORDER BY id DESC",
                        [dedup_key]).fetchall()
                    out[tbl] = [dict(r) for r in rows]
                elif tbl == "alerts":
                    row = c.execute(
                        f"SELECT * FROM {tbl} WHERE dedup_key=?",
                        [dedup_key]).fetchone()
                    out[tbl] = dict(row) if row else None
                else:
                    row = c.execute(
                        f"SELECT * FROM {tbl} WHERE alert_dedup_key=?",
                        [dedup_key]).fetchone()
                    out[tbl] = dict(row) if row else None
            except Exception as e:
                out[f"{tbl}_error"] = str(e)
    try:
        with journal_store._conn() as c:
            row = c.execute(
                "SELECT * FROM journal_entries WHERE alert_dedup_key=?",
                [dedup_key]).fetchone()
        out["journal_entries"] = dict(row) if row else None
    except Exception as e:
        out["journal_entries_error"] = str(e)
    # Audit log mentions
    try:
        with dashboard_store._conn() as c:
            audits = c.execute(
                "SELECT ts, action, actor_ip, result, details FROM admin_audit "
                "WHERE details LIKE ? ORDER BY ts DESC LIMIT 30",
                [f"%{dedup_key[:20]}%"]).fetchall()
        out["audit_log_mentions"] = [dict(r) for r in audits]
    except Exception as e:
        out["audit_log_error"] = str(e)
    # HL state for the trade's sub × coin
    engine = getattr(app.state, "engine", None)
    if engine and out.get("live_orders"):
        lo = out["live_orders"][0]  # most recent
        coin = lo.get("symbol")
        sid = lo.get("sub_account_id")
        client = engine._get_client_for_sub(sid)
        if client and client is not engine.client or sid is None:
            try:
                hl_oo = await client.list_open_orders()
                our_oids = {str(lo[k]) for k in
                             ("exchange_order_id", "sl_oid", "tp1_oid",
                              "tp2_oid", "tp3_oid") if lo[k]}
                out["hl_open_orders_matching"] = [
                    o for o in hl_oo or [] if str(o.get("oid", "")) in our_oids
                ]
            except Exception as e:
                out["hl_open_orders_error"] = str(e)
            try:
                hl_pos = await client.list_open_positions()
                out["hl_positions_for_coin"] = [
                    p for p in hl_pos or [] if p.get("coin") == coin
                ]
            except Exception as e:
                out["hl_positions_error"] = str(e)
            # Fills since the trade was placed
            placed_at = lo.get("placed_at") or ""
            try:
                from datetime import datetime as _dt
                placed_dt = _dt.fromisoformat(placed_at.replace("Z", "+00:00"))
                start_ms = int(placed_dt.timestamp() * 1000) - 60_000
                trade_oids = [lo[k] for k in
                              ("exchange_order_id", "sl_oid", "tp1_oid",
                               "tp2_oid", "tp3_oid") if lo[k]]
                hl_fills = await client.get_fills_for_oids(
                    [str(o) for o in trade_oids], start_ms)
                out["hl_fills_matching"] = hl_fills
            except Exception as e:
                out["hl_fills_error"] = str(e)
    return out


@app.post("/admin/cleanup_residual_dust")
async def admin_cleanup_residual_dust(
    max_usd: float = Query(5.0, ge=0.0, le=100.0,
                            description="Max notional $ to consider 'dust'. Bigger positions are treated as real trades and NOT closed."),
    dry_run: bool = Query(True),
    actor_ip: str = Depends(require_admin),
):
    """One-shot cleanup of residual dust positions on HL.

    For each enabled sub-account + master, fetches open positions.
    For each position, checks if it's a 'residual':
      1. No active live_orders row exists for this sub × coin
         (status submitted/open/filled). Means no active trade
         tracks it — must be leftover dust from a closed bracket.
      2. Notional |szi × mark| ≤ max_usd. Sanity guardrail to
         avoid closing real positions that aren't tracked
         (e.g., manual trades — operator should handle those).

    Closes matching residuals via reduce-only market order.
    Audited. dry_run=true previews without writing."""
    engine = getattr(app.state, "engine", None)
    if engine is None:
        raise HTTPException(503, "engine not initialized")

    results = []
    closed_count = 0
    skipped_real = 0
    skipped_too_big = 0
    error_count = 0

    async def _inspect(label: str, client, sub_id: int | None):
        nonlocal closed_count, skipped_real, skipped_too_big, error_count
        try:
            positions = await client.list_open_positions()
        except Exception as e:
            results.append({"account": label, "sub_account_id": sub_id,
                             "error": f"list_positions failed: {e}"})
            error_count += 1
            return
        for p in positions or []:
            coin = p.get("coin", "")
            try:
                szi = float(p.get("szi", 0) or 0)
            except (TypeError, ValueError):
                szi = 0.0
            if not coin or szi == 0:
                continue

            # Estimate notional via mark price (rough — for guardrail)
            try:
                mark = await client.get_mark_price(coin)
            except Exception:
                mark = 0
            notional_usd = abs(szi) * float(mark or 0)

            # Check if any active live_orders row tracks this position
            with dashboard_store._conn() as c:
                where_sub = ("sub_account_id IS NULL" if sub_id is None
                             else f"sub_account_id = {int(sub_id)}")
                active_row = c.execute(
                    f"SELECT id, status, alert_dedup_key FROM live_orders "
                    f"WHERE {where_sub} AND symbol = ? AND status IN "
                    f"('submitted', 'open', 'filled') LIMIT 1",
                    [coin],
                ).fetchone()
            if active_row:
                # Real active trade — skip
                skipped_real += 1
                results.append({
                    "account": label, "sub_account_id": sub_id,
                    "coin": coin, "szi": szi,
                    "notional_usd": round(notional_usd, 2),
                    "action": "skipped_active_trade",
                    "live_order_id": active_row["id"],
                })
                continue
            if notional_usd > max_usd:
                # Too big to safely auto-close — operator should review
                skipped_too_big += 1
                results.append({
                    "account": label, "sub_account_id": sub_id,
                    "coin": coin, "szi": szi,
                    "notional_usd": round(notional_usd, 2),
                    "action": "skipped_too_big",
                    "note": f"notional ${notional_usd:.2f} > max ${max_usd:.2f}",
                })
                continue
            # This IS dust — close it (if not dry-run)
            entry: dict[str, Any] = {
                "account": label, "sub_account_id": sub_id,
                "coin": coin, "szi": szi,
                "notional_usd": round(notional_usd, 2),
            }
            if dry_run:
                entry["action"] = "would_close"
            else:
                # szi > 0 = LONG residual, close with SELL (close_is_buy=False)
                close_is_buy = szi < 0
                try:
                    result = await client.close_position_market(
                        coin, close_is_buy, abs(szi))
                    if result.status in ("filled", "open"):
                        entry["action"] = "closed"
                        entry["close_oid"] = result.exchange_order_id
                        closed_count += 1
                    else:
                        entry["action"] = "close_failed"
                        entry["error"] = result.error_msg
                        error_count += 1
                except Exception as e:
                    entry["action"] = "close_exception"
                    entry["error"] = f"{type(e).__name__}: {e}"
                    error_count += 1
            results.append(entry)

    # Walk master + all subs in parallel
    coros = [_inspect("master", engine.client, None)]
    for sub in dashboard_store.list_sub_accounts(only_enabled=True):
        sid = int(sub["id"])
        sub_client = engine._get_client_for_sub(sid)
        if sub_client is None or sub_client is engine.client:
            results.append({"account": sub["name"], "sub_account_id": sid,
                             "error": "sub-client unavailable"})
            error_count += 1
            continue
        coros.append(_inspect(sub["name"], sub_client, sid))
    try:
        await asyncio.gather(*coros)
    except Exception:
        log.exception("cleanup_residual_dust: gather threw")

    dashboard_store.log_admin_action(
        "cleanup_residual_dust", actor_ip,
        details={"dry_run": dry_run, "max_usd": max_usd,
                 "closed_count": closed_count,
                 "skipped_real_count": skipped_real,
                 "skipped_too_big_count": skipped_too_big,
                 "error_count": error_count},
    )
    return {
        "ok": True,
        "dry_run": dry_run,
        "max_usd": max_usd,
        "closed_count": closed_count,
        "skipped_active_trade_count": skipped_real,
        "skipped_too_big_count": skipped_too_big,
        "error_count": error_count,
        "results": results,
        "note": ("Walks every enabled sub + master, lists positions, "
                 "closes residuals (no active live_orders row + below "
                 "max_usd notional). dry_run=true previews. Real trades "
                 "and large positions are skipped for safety."),
    }


@app.post("/admin/force_be_move")
async def admin_force_be_move(
    dry_run: bool = Query(True),
    actor_ip: str = Depends(require_admin),
):
    """For every open live_orders row where TP1 has filled but be_moved
    is still 0 — i.e. the SL didn't get moved to entry after TP1 —
    invoke _maybe_move_sl_to_breakeven directly. Recovers positions
    affected by the query_order_status mis-report bug (where the
    reconciler skipped the BE move because HL's status endpoint
    returned the wrong shape for a triggered fill).

    Dry-run shows which positions would be moved without touching HL.
    Audited."""
    engine = getattr(app.state, "engine", None)
    rec = getattr(app.state, "reconciler", None)
    if engine is None or rec is None:
        raise HTTPException(503, "engine/reconciler not initialized")

    clients = await _fetch_engine_clients(engine)
    if not clients:
        return {"ok": False, "error": "no HL clients available"}

    # Pull active rows that have a bracket placed but no BE move yet.
    # We report every open position with a verdict (eligible / skip
    # reason) so the operator can see WHY a stuck position wasn't
    # picked up — silent skips were hiding the diagnosis.
    rows = dashboard_store.list_live_orders(only_open=True, limit=500)
    # Cache open_orders per sub so we don't re-fetch for every row
    open_oids_by_sub: dict[Any, set[str]] = {}
    # Also fetch coin-level fills per (sub, coin) since multiple rows
    # on the same sub+coin can share the lookup.
    coin_fills_cache: dict[tuple, list[dict]] = {}

    candidates: list[dict] = []
    for row in rows:
        base = {
            "id": row["id"],
            "dedup_key": row.get("alert_dedup_key"),
            "symbol": row.get("symbol"),
            "side": row.get("side"),
            "status": row.get("status"),
            "sub_account_id": row.get("sub_account_id"),
            "be_moved": int(row.get("be_moved") or 0),
            "tps_hit": int(row.get("tps_hit") or 0),
            "sl_oid": row.get("sl_oid"),
            "tp1_oid": row.get("tp1_oid"),
            "eligible": False,
        }

        if row.get("status") in ("submitted", "open"):
            base["skip_reason"] = ("entry hasn't filled yet (status="
                                    f"{row.get('status')}) — no TP can be hit")
            candidates.append(base); continue
        if row.get("be_moved"):
            base["skip_reason"] = "already BE-moved (be_moved=1)"
            candidates.append(base); continue
        if row.get("network") == "paper":
            base["skip_reason"] = "paper mode — no real bracket to move"
            candidates.append(base); continue
        if not row.get("sl_oid"):
            base["skip_reason"] = ("no sl_oid on file — bracket placement "
                                     "likely failed; position may be UNPROTECTED")
            candidates.append(base); continue
        if not row.get("tp1_oid"):
            base["skip_reason"] = "no tp1_oid on file — bracket placement incomplete"
            candidates.append(base); continue

        sid = row.get("sub_account_id")
        client = clients.get(sid) or clients.get(None)
        if client is None:
            base["skip_reason"] = f"no HL client available for sub={sid}"
            candidates.append(base); continue

        # Resolve coin in HL format (BTCUSDT -> BTC) so coin-fills lookup works
        sym_alert = row.get("symbol") or ""
        coin = sym_alert
        for sfx in ("PERP", "USDT", "USDC", "USD"):
            if coin.upper().endswith(sfx):
                coin = coin[: -len(sfx)]
                break

        opened_ms = rec._opened_at_ms(row)

        # 1) Check TP1 fill via oid/parentOid (the reliable path)
        try:
            tp1_fills = await client.get_fills_for_oids(
                [row["tp1_oid"]], opened_ms)
        except Exception as e:
            base["skip_reason"] = (f"get_fills_for_oids failed: "
                                     f"{type(e).__name__}: {e}")
            candidates.append(base); continue

        # 2) If no fills against tp1_oid, also check whether ANY closing
        #    fill happened on the coin during this position's window.
        #    If yes, it's a "TP1 filled via different oid" case — flag
        #    it loudly because the user said the position is stuck.
        coin_key = (sid, coin)
        coin_fills_in_window: list[dict] = []
        if coin_key not in coin_fills_cache:
            try:
                coin_fills_cache[coin_key] = await client.get_fills_for_coin(
                    coin, opened_ms)
            except Exception:
                coin_fills_cache[coin_key] = []
        for f in coin_fills_cache[coin_key]:
            try:
                ts = int(f.get("time") or 0)
                if ts < opened_ms:
                    continue
                cp = float(f.get("closedPnl") or 0)
                if cp != 0:  # closing fill
                    coin_fills_in_window.append(f)
            except (TypeError, ValueError):
                continue

        # 3) Fetch open_orders once per sub
        if sid not in open_oids_by_sub:
            try:
                oo = await client.list_open_orders()
                open_oids_by_sub[sid] = {
                    str(o.get("oid", "")) for o in (oo or [])
                    if isinstance(o, dict)
                }
            except Exception as e:
                base["skip_reason"] = (f"list_open_orders failed: "
                                         f"{type(e).__name__}: {e}")
                candidates.append(base); continue
        open_oids_sub = open_oids_by_sub[sid]

        sl_still_resting = str(row["sl_oid"]) in open_oids_sub
        base["sl_still_resting"] = sl_still_resting

        # If user_fills didn't surface a TP1 fill against the oid,
        # fall back to HL position size — if it's smaller than what we
        # placed, partial TPs have fired even if user_fills aged the
        # records out of its window.
        tp1_qty_from_fills = sum(float(f.get("sz") or 0) for f in tp1_fills)
        original_qty = float(row.get("qty") or 0)
        if tp1_qty_from_fills <= 0:
            # Position-size fallback
            try:
                positions = await client.list_open_positions()
            except Exception as e:
                base["skip_reason"] = (f"list_open_positions failed: "
                                         f"{type(e).__name__}: {e}")
                candidates.append(base); continue
            current_szi = 0.0
            for p in (positions or []):
                if str(p.get("coin", "")) == coin:
                    try:
                        current_szi = abs(float(p.get("szi", 0) or 0))
                    except (TypeError, ValueError):
                        current_szi = 0.0
                    break
            base["current_szi"] = round(current_szi, 6)
            base["original_qty"] = round(original_qty, 6)
            if current_szi <= 0:
                base["skip_reason"] = ("position fully closed on HL (szi=0) "
                                         "but our row hasn't reconciled — wait "
                                         "for next reconciler tick or run "
                                         "Cleanup Open Positions")
                candidates.append(base); continue
            if current_szi >= original_qty * 0.999:
                if coin_fills_in_window:
                    base["coin_closing_fills_count"] = len(coin_fills_in_window)
                    base["skip_reason"] = (
                        f"no fills on tp1_oid={row['tp1_oid']} AND HL position "
                        f"size still ~original ({current_szi:.6f} vs "
                        f"{original_qty:.6f}). {len(coin_fills_in_window)} "
                        f"closing fill(s) on {coin} in window belong to OTHER "
                        f"positions — TP1 truly hasn't fired here yet.")
                else:
                    base["skip_reason"] = (
                        f"TP1 hasn't fired — HL position size "
                        f"{current_szi:.6f} ≈ original {original_qty:.6f}, "
                        "no fills against tp1_oid")
                candidates.append(base); continue
            # FALLBACK PATH: HL position is smaller than original →
            # partial close has happened, BE-move warranted.
            tp1_qty = original_qty - current_szi
            base["fallback_used"] = (
                "user_fills aged out / response truncated — inferred "
                f"TP1-equivalent qty {tp1_qty:.6f} from position-size delta")
        else:
            tp1_qty = tp1_qty_from_fills
        if tp1_qty <= 0:
            base["skip_reason"] = "tp1 fills present but aggregate qty <= 0"
            candidates.append(base); continue

        if not sl_still_resting:
            base["skip_reason"] = (f"SL oid {row['sl_oid']} no longer "
                                     "resting on HL — already fired, "
                                     "cancelled, or oid is stale")
            candidates.append(base); continue

        remaining = original_qty - tp1_qty
        entry_px = float(row.get("avg_fill_price") or row.get("price") or 0)
        if remaining <= 0:
            base["skip_reason"] = (f"remaining qty {remaining:.6f} <= 0 "
                                     "(TP1 sweep already consumed full position)")
            candidates.append(base); continue
        if entry_px <= 0:
            base["skip_reason"] = "no entry fill price on file (avg_fill_price=NULL)"
            candidates.append(base); continue

        base.update({
            "current_sl_oid": row["sl_oid"],
            "tp1_filled_qty": round(tp1_qty, 6),
            "original_qty": round(original_qty, 6),
            "remaining_qty": round(remaining, 6),
            "new_sl_price": round(entry_px, 4),
            "eligible": True,
        })
        candidates.append(base)

    eligible = [c for c in candidates if c.get("eligible")]
    if dry_run:
        return {
            "ok": True, "dry_run": True,
            "candidates_count": len(candidates),
            "would_move_count": len(eligible),
            "candidates": candidates,
            "hint": ("Re-run with dry_run=false to apply. Read skip_reason "
                      "on each non-eligible row to see why it was filtered."),
        }

    moved: list[dict] = []
    errors: list[str] = []
    for cand in eligible:
        row = next((r for r in rows if r["id"] == cand["id"]), None)
        if row is None:
            continue
        sid = row.get("sub_account_id")
        client = clients.get(sid) or clients.get(None)
        try:
            # Reuse cached open_oids (already fetched during scan)
            open_oids = open_oids_by_sub.get(sid) or set()
            await rec._maybe_move_sl_to_breakeven(row, open_oids, client=client)
            # Re-read to confirm
            with dashboard_store._conn() as c:
                fresh = dict(c.execute(
                    "SELECT be_moved, sl_oid FROM live_orders WHERE id=?",
                    [row["id"]]).fetchone())
            if fresh.get("be_moved") == 1:
                moved.append({**cand, "new_sl_oid": fresh["sl_oid"]})
            else:
                errors.append(
                    f"id={row['id']} dedup={row.get('alert_dedup_key')}: "
                    f"BE-move did not set be_moved=1 (helper bailed silently)")
        except Exception as e:
            errors.append(
                f"id={row['id']} dedup={row.get('alert_dedup_key')}: "
                f"{type(e).__name__}: {e}")
            log.exception("force_be_move: failed for id=%s", row.get("id"))

    dashboard_store.log_admin_action(
        "force_be_move", actor_ip,
        details={"moved": len(moved), "errors": len(errors),
                  "candidates": len(candidates)},
    )
    return {
        "ok": True, "dry_run": False,
        "moved_count": len(moved),
        "moved": moved,
        "errors": errors,
        "hint": "Refresh Open Positions — the 🔒BE pill should appear on moved rows.",
    }


@app.get("/admin/diagnose_unfilled")
async def admin_diagnose_unfilled(actor_ip: str = Depends(require_admin)):
    """List every live_orders row in submitted/open status and explain
    whether the reconciler should be expiring it (with reason). Use
    when you have a trade stuck in 'pending fill' that should have
    timed out by now.

    For each row returns:
      - dedup_key, symbol, side, status, age_seconds
      - timeframe_on_row, timeframe_via_alerts (fallback path)
      - effective_timeout_mult, computed_timeout_seconds
      - would_expire (True if reconciler.next_tick would call _expire)
      - reason (human-readable explanation of the would_expire verdict)"""
    engine = getattr(app.state, "engine", None)
    rec = getattr(app.state, "reconciler", None)
    if engine is None or rec is None:
        raise HTTPException(503, "engine/reconciler not initialized")

    # Effective timeout multiplier (mirrors reconciler logic)
    try:
        live_cfg = dashboard_store.get_engine_config()
        timeout_mult = (live_cfg.get("unfilled_limit_timeout_multiplier")
                        or rec.default_timeout_multiplier)
    except Exception:
        timeout_mult = rec.default_timeout_multiplier

    rows = dashboard_store.list_live_orders(only_open=True, limit=500)
    out: list[dict] = []
    for row in rows:
        if row.get("status") not in ("submitted", "open"):
            continue  # 'filled' positions don't have an unfilled-limit timeout
        tf_row = row.get("timeframe")
        tf_alerts = None
        if not tf_row:
            tf_alerts = rec._lookup_tf_from_alerts(row.get("alert_dedup_key"))
        tf_effective = tf_row or tf_alerts
        age_s = rec._row_age_seconds(row)
        timeout_s = (rec._TF_SECONDS[tf_effective] * timeout_mult
                     if tf_effective in rec._TF_SECONDS else None)
        if timeout_s is None:
            would_expire = False
            reason = (f"timeframe unknown (row={tf_row!r}, alerts_lookup={tf_alerts!r}) "
                      "— reconciler skips rows without a TF")
        elif timeout_s <= 0:
            would_expire = False
            reason = f"computed timeout {timeout_s}s <= 0 (mult={timeout_mult})"
        elif age_s > timeout_s:
            would_expire = True
            reason = f"age {age_s:.0f}s > timeout {timeout_s:.0f}s — should expire next reconciler tick"
        else:
            would_expire = False
            remaining = timeout_s - age_s
            reason = (f"not yet expired — age {age_s:.0f}s / timeout {timeout_s:.0f}s "
                      f"(remaining {remaining:.0f}s, ~{remaining/60:.1f}min)")
        out.append({
            "id": row["id"],
            "dedup_key": row.get("alert_dedup_key"),
            "symbol": row.get("symbol"),
            "side": row.get("side"),
            "status": row.get("status"),
            "sub_account_id": row.get("sub_account_id"),
            "placed_at": row.get("placed_at"),
            "age_seconds": round(age_s, 1),
            "timeframe_on_row": tf_row,
            "timeframe_via_alerts": tf_alerts,
            "timeframe_effective": tf_effective,
            "timeout_multiplier": timeout_mult,
            "computed_timeout_seconds": timeout_s,
            "would_expire": would_expire,
            "reason": reason,
        })
    return {
        "ok": True,
        "default_timeout_multiplier": rec.default_timeout_multiplier,
        "effective_timeout_multiplier": timeout_mult,
        "reconciler_poll_interval_s": rec.poll_interval_s,
        "reconciler_active_interval_s": rec.ACTIVE_INTERVAL_S,
        "unfilled_rows": out,
        "note": ("Walks every active live_orders row in submitted/open "
                 "status (filled rows are excluded — they don't have an "
                 "unfilled-limit timeout). 'would_expire'=True means the "
                 "next reconciler tick should expire it; if you see this "
                 "but the row stays put, the reconciler isn't running."),
    }


@app.get("/admin/diagnose_sl_losses")
async def admin_diagnose_sl_losses(
    days: int = Query(14, ge=1, le=90),
    min_r_loss: float = Query(1.0, gt=0.0, le=10.0,
        description="Only inspect closed trades whose r_realized is worse than -min_r_loss"),
    actor_ip: str = Depends(require_admin),
):
    """For every recently-closed losing trade whose realized R is worse
    than -min_r_loss, pull the actual closing fills from HL and compare
    against the recorded SL trigger. Answers: 'why are my losses
    exceeding -1R?' — slippage past the stop, or wrong SL on file?

    Per row:
      - entry / sl recorded on the alert
      - sl_dist_pct: intended 1R distance as % of entry
      - exit_avg: weighted avg of closing fill prices on HL
      - slippage_price: signed price slip past the SL trigger
      - slippage_r: how many extra R the slip cost (positive = worse)
      - r_recorded: what we stored in journal_entries
      - r_from_fills: independently recomputed from HL fills
      - r_delta: r_recorded - r_from_fills (math accuracy check)

    Summary returns a verdict:
      - if median slippage_r > 0.3: stop-slippage is the dominant cause
      - if median r_delta > 0.1: math bug — recorded R disagrees with fills
      - if both small: losses match the -1R model, look elsewhere"""
    engine = getattr(app.state, "engine", None)
    if engine is None:
        raise HTTPException(503, "engine not initialized")
    clients = await _fetch_engine_clients(engine)
    if not clients:
        return {"ok": False, "error": "no HL clients available"}

    # Resolve candidates: closed losers worse than -min_r_loss in the
    # window. Exclude synthetic-import rows (no SL on file → can't
    # diagnose). Pull alert + live_orders columns we need.
    since = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
    with journal_store._conn() as jc:
        jc.execute(f"ATTACH DATABASE ? AS dash", [str(dashboard_store.db_path)])
        try:
            rows = jc.execute(
                "SELECT je.alert_dedup_key, je.opened_at, je.closed_at, "
                "       je.r_realized, je.result, je.net_pnl_usd, je.size_usd, "
                "       a.symbol AS alert_symbol, a.side, a.entry, a.sl, "
                "       a.timeframe, a.channel, "
                "       lo.id AS lo_id, lo.sub_account_id, lo.sl_oid, lo.qty, "
                "       lo.symbol AS lo_symbol, "
                "       lo.avg_fill_price AS lo_avg_fill, lo.tps_hit, lo.be_moved "
                "FROM journal_entries je "
                "JOIN dash.alerts a ON a.dedup_key = je.alert_dedup_key "
                "LEFT JOIN ("
                "  SELECT alert_dedup_key, id, sub_account_id, sl_oid, qty, "
                "         symbol, avg_fill_price, tps_hit, be_moved, "
                "         ROW_NUMBER() OVER (PARTITION BY alert_dedup_key "
                "                            ORDER BY id DESC) AS rn "
                "  FROM dash.live_orders"
                ") lo ON lo.alert_dedup_key = je.alert_dedup_key AND lo.rn = 1 "
                "WHERE je.closed_at >= ? "
                "  AND je.r_realized IS NOT NULL "
                "  AND je.r_realized < ? "
                "  AND je.alert_dedup_key NOT LIKE 'import:%' "
                "  AND a.entry IS NOT NULL AND a.sl IS NOT NULL "
                "ORDER BY je.r_realized ASC LIMIT 50",
                [since, -float(min_r_loss)]).fetchall()
            rows = [dict(r) for r in rows]
        finally:
            jc.execute("DETACH DATABASE dash")

    findings: list[dict] = []
    skipped: list[dict] = []

    def _hl_coin(alert_sym: str | None, lo_sym: str | None) -> str:
        """live_orders.symbol stores HL coin format (BTC/ETH); alerts.symbol
        stores Binance format (BTCUSDT/ETHUSDT). Prefer live_orders; fall
        back to stripping USDT/PERP suffixes from the alert symbol."""
        if lo_sym:
            return str(lo_sym)
        if not alert_sym:
            return ""
        s = str(alert_sym).upper()
        for suffix in ("PERP", "USDT", "USDC", "USD"):
            if s.endswith(suffix):
                return s[:-len(suffix)]
        return s

    for r in rows:
        coin = _hl_coin(r.get("alert_symbol"), r.get("lo_symbol"))
        if not coin:
            skipped.append({"dedup_key": r["alert_dedup_key"],
                             "reason": "could not resolve HL coin symbol"})
            continue
        side = r["side"]
        entry = float(r["entry"])
        sl_alert = float(r["sl"])
        sid = r.get("sub_account_id")
        client = clients.get(sid) or clients.get(None)
        if client is None:
            skipped.append({"dedup_key": r["alert_dedup_key"],
                             "reason": f"no client for sub={sid}"})
            continue

        # Fetch fills from the opened_at window (with 10min grace pre/post)
        try:
            opened_dt = datetime.fromisoformat(
                r["opened_at"].replace("Z", "+00:00"))
            since_ms = int((opened_dt - timedelta(minutes=10)).timestamp() * 1000)
        except Exception:
            skipped.append({"dedup_key": r["alert_dedup_key"],
                             "reason": "bad opened_at timestamp"})
            continue
        try:
            fills = await client.get_fills_for_coin(coin, since_ms)
        except Exception as e:
            skipped.append({"dedup_key": r["alert_dedup_key"],
                             "reason": f"HL fills fetch failed: {type(e).__name__}: {e}"})
            continue

        # Closing fills = those with non-zero closedPnl. For LONG trade
        # closing fills have side='B' on TP/SL (oops, actually side='A'
        # for sell-to-close LONG); for SHORT, side='B'. Just trust the
        # closedPnl marker which is set on closing legs.
        try:
            opened_ms = int(opened_dt.timestamp() * 1000)
            closed_dt = datetime.fromisoformat(
                r["closed_at"].replace("Z", "+00:00")) if r.get("closed_at") else None
            closed_ms = int(closed_dt.timestamp() * 1000) if closed_dt else None
        except Exception:
            opened_ms = since_ms; closed_ms = None
        # Filter to fills inside this position's lifetime (with 60s grace
        # on the close side to catch market closes that fill just after
        # journal closed_at was stamped).
        close_grace_ms = 60_000
        relevant = []
        for f in fills:
            try:
                ts = int(f.get("time") or 0)
            except (TypeError, ValueError):
                continue
            if ts < opened_ms - 5_000:
                continue
            if closed_ms and ts > closed_ms + close_grace_ms:
                continue
            relevant.append(f)

        # Closing fills only — those with closedPnl != 0
        closing = []
        for f in relevant:
            try:
                cp = float(f.get("closedPnl") or 0)
            except (TypeError, ValueError):
                cp = 0.0
            if cp != 0:
                closing.append(f)

        if not closing:
            skipped.append({"dedup_key": r["alert_dedup_key"],
                             "reason": f"no closing fills in window "
                                       f"(opened={r['opened_at']} closed={r.get('closed_at')}, "
                                       f"fills_seen={len(relevant)})"})
            continue

        # Weighted avg exit price + recompute net P&L
        total_close_qty = 0.0
        weighted_px = 0.0
        total_closed_pnl = 0.0
        total_fees = 0.0
        for f in closing:
            try:
                sz = float(f.get("sz") or 0)
                px = float(f.get("px") or 0)
                cp = float(f.get("closedPnl") or 0)
                fee = float(f.get("fee") or 0)
            except (TypeError, ValueError):
                continue
            total_close_qty += sz
            weighted_px += sz * px
            total_closed_pnl += cp
            total_fees += fee
        if total_close_qty <= 0:
            skipped.append({"dedup_key": r["alert_dedup_key"],
                             "reason": "zero closing qty after parse"})
            continue
        exit_avg = weighted_px / total_close_qty
        net_pnl_from_fills = total_closed_pnl - total_fees

        # Risk math
        sl_dist = abs(entry - sl_alert)
        sl_dist_pct = (sl_dist / entry * 100.0) if entry > 0 else 0.0
        dollar_risk = total_close_qty * sl_dist  # what 1R would cost
        r_from_fills = (net_pnl_from_fills / dollar_risk) if dollar_risk > 0 else 0.0

        # Slippage in adverse direction. For LONG: positive = exit BELOW
        # the SL trigger (worse). For SHORT: positive = exit ABOVE
        # trigger (worse).
        if side == "LONG":
            slippage_price = sl_alert - exit_avg  # +ve = exit below SL = worse
        else:
            slippage_price = exit_avg - sl_alert
        slippage_pct = (slippage_price / entry * 100.0) if entry > 0 else 0.0
        slippage_r = (slippage_price / sl_dist) if sl_dist > 0 else 0.0

        findings.append({
            "dedup_key": r["alert_dedup_key"],
            "symbol": coin, "alert_symbol": r.get("alert_symbol"),
            "side": side,
            "timeframe": r["timeframe"], "channel": r["channel"],
            "opened_at": r["opened_at"], "closed_at": r.get("closed_at"),
            "entry": round(entry, 4),
            "sl_alert": round(sl_alert, 4),
            "exit_avg": round(exit_avg, 4),
            "sl_dist_pct": round(sl_dist_pct, 3),
            "slippage_price": round(slippage_price, 4),
            "slippage_pct": round(slippage_pct, 3),
            "slippage_r": round(slippage_r, 3),
            "qty_closed": round(total_close_qty, 6),
            "net_pnl_from_fills": round(net_pnl_from_fills, 2),
            "net_pnl_stored": (round(float(r["net_pnl_usd"]), 2)
                                if r.get("net_pnl_usd") is not None else None),
            "r_recorded": round(float(r["r_realized"]), 3),
            "r_from_fills": round(r_from_fills, 3),
            "r_delta": round(float(r["r_realized"]) - r_from_fills, 3),
            "result": r.get("result"),
            "be_moved": int(r.get("be_moved") or 0),
            "tps_hit_bitmap": int(r.get("tps_hit") or 0),
            "closing_fills_count": len(closing),
        })

    # Verdict logic
    def _median(xs):
        if not xs:
            return 0.0
        xs = sorted(xs)
        n = len(xs)
        return xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2
    slips = [f["slippage_r"] for f in findings]
    deltas = [abs(f["r_delta"]) for f in findings]
    med_slip = _median(slips)
    med_delta = _median(deltas)
    max_slip = max(slips) if slips else 0
    max_delta = max(deltas) if deltas else 0

    verdict_parts = []
    if findings:
        if med_slip > 0.3:
            verdict_parts.append(
                f"📍 PRIMARY CAUSE: stop slippage. Median {med_slip:+.2f}R slip "
                f"past trigger; worst {max_slip:+.2f}R. HL stop-market orders "
                f"fill at next available price after trigger — fast moves and "
                f"thin books drive this. Mitigation: tighten SL by the avg slip, "
                f"or accept the wider effective stop as cost of the system.")
        elif med_delta > 0.1:
            verdict_parts.append(
                f"📍 PRIMARY CAUSE: math drift. Recorded R disagrees with "
                f"HL fills by median {med_delta:+.2f}R (worst {max_delta:+.2f}R). "
                f"Likely the SL stored on the alert doesn't match what was "
                f"actually placed on HL, or position size was bigger than the "
                f"engine intended. Investigate the worst offenders below.")
        else:
            verdict_parts.append(
                f"✅ Losses match expectations within tolerance. Median slip "
                f"{med_slip:+.2f}R, median R-delta {med_delta:+.2f}R. The "
                f"-1R+ losses you're seeing aren't from slippage or math — "
                f"check whether the alert SL itself is set wider than 1R.")
    else:
        verdict_parts.append(
            "No losing trades worse than the threshold found in the window — "
            "nothing to diagnose. Try increasing days or lowering min_r_loss.")

    return {
        "ok": True,
        "window_days": days, "min_r_loss": min_r_loss,
        "verdict": " ".join(verdict_parts),
        "summary": {
            "candidates_inspected": len(rows),
            "successfully_diagnosed": len(findings),
            "skipped": len(skipped),
            "median_slippage_r": round(med_slip, 3),
            "max_slippage_r": round(max_slip, 3),
            "median_r_delta": round(med_delta, 3),
            "max_r_delta": round(max_delta, 3),
        },
        "findings": findings,
        "skipped": skipped,
    }


@app.post("/admin/close_position_now")
async def admin_close_position_now(
    dedup_key: str = Query(..., description="alert_dedup_key of the position to close"),
    dry_run: bool = Query(True),
    actor_ip: str = Depends(require_admin),
):
    """Close an actively-FILLED engine position on HL right now —
    cancels the SL + TP brackets, then submits a reduce-only market
    order for the remaining position size. The reconciler picks up
    the close on its next tick and writes the real outcome
    (`result`, `r_realized`, `net_pnl_usd`) from HL's user_fills.

    Use this from the dashboard's Open Positions Close button when
    you want to flatten a live trade — instead of the manual-R
    modal that exists for paper-tracked entries.

    Refuses if:
      - live_orders row not found for the dedup_key
      - row status is not 'filled' (no real position to close)
      - engine / HL clients aren't available

    Returns the close-order result + the cancelled bracket leg
    statuses. The journal close + R computation runs on the next
    reconciler tick — usually within 30 seconds — not in this
    request, so the dashboard might still show the position as
    open for one more refresh."""
    engine = getattr(app.state, "engine", None)
    if engine is None:
        raise HTTPException(503, "engine not initialized")

    # 1. Find the live_orders row
    with dashboard_store._conn() as c:
        row = c.execute(
            "SELECT id, alert_dedup_key, symbol, side, qty, filled_qty, "
            "       status, sub_account_id, sl_oid, tp1_oid, tp2_oid, tp3_oid "
            "FROM live_orders "
            "WHERE alert_dedup_key = ? AND status IN ('submitted','open','filled') "
            "ORDER BY id DESC LIMIT 1",
            [dedup_key]).fetchone()
    if not row:
        raise HTTPException(
            404, f"no active live_orders row for dedup_key={dedup_key}")
    row = dict(row)
    if row["status"] != "filled":
        raise HTTPException(
            400,
            f"live_orders status is '{row['status']}' (not 'filled') — "
            "use /admin/force_expire_unfilled to cancel a pending entry.")

    sub_id = row.get("sub_account_id")
    clients_by_sub = await _fetch_engine_clients(engine)
    client = clients_by_sub.get(sub_id) or clients_by_sub.get(None)
    if client is None:
        raise HTTPException(
            503, f"no HL client available for sub_account_id={sub_id}")

    coin = row["symbol"]
    # Engine 'side' is BUY for LONG, SELL for SHORT. Reverse for the
    # reduce-only close.
    entry_side_is_buy = row["side"] == "BUY"
    close_side_is_buy = not entry_side_is_buy

    # 2. Pull live HL position size (don't trust the local row blindly —
    # partial TPs may have already taken some off)
    try:
        positions = await client.list_open_positions()
    except Exception as e:
        raise HTTPException(502, f"HL list_open_positions failed: {e}")
    hl_position = None
    for p in positions or []:
        if str(p.get("coin", "")).upper() == coin.upper():
            try:
                szi = float(p.get("szi", 0) or 0)
            except (TypeError, ValueError):
                szi = 0.0
            if szi != 0:
                hl_position = {"coin": coin, "szi": szi}
                break

    if not hl_position:
        raise HTTPException(
            404,
            f"HL has no open {coin} position on sub={sub_id}. The "
            "position may have already closed — run the reconciler "
            "loop (it'll close the journal on the next tick) or refresh "
            "Open Positions.")

    close_qty = abs(hl_position["szi"])

    # 3. Collect bracket legs to cancel
    bracket_oids = [
        (leg, row.get(f"{leg}_oid"))
        for leg in ("sl", "tp1", "tp2", "tp3")
        if row.get(f"{leg}_oid")
    ]

    if dry_run:
        return {
            "ok": True, "dry_run": True,
            "would_cancel_legs": [{"leg": leg, "oid": oid}
                                  for leg, oid in bracket_oids],
            "would_market_close": {
                "coin": coin,
                "qty": close_qty,
                "side": "BUY" if close_side_is_buy else "SELL",
                "reduce_only": True,
            },
            "live_orders_id": row["id"],
            "hl_szi": hl_position["szi"],
            "hint": "Re-run with dry_run=false to actually close.",
        }

    # 4. Cancel bracket legs (best effort — log failures, don't abort)
    cancel_results: list[dict] = []
    for leg, oid in bracket_oids:
        try:
            ok = await client.cancel_order(coin, str(oid))
            cancel_results.append({"leg": leg, "oid": oid,
                                    "result": "ok" if ok else "failed"})
        except Exception as e:
            cancel_results.append({"leg": leg, "oid": oid,
                                    "result": f"error: {type(e).__name__}: {e}"})
            log.exception("close_position_now: cancel of %s=%s failed",
                          leg, oid)

    # 5. Submit reduce-only market close
    close_res = None
    try:
        close_res = await client.close_position_market(
            coin=coin, close_side_is_buy=close_side_is_buy, qty=close_qty)
    except Exception as e:
        log.exception("close_position_now: close_position_market raised")
        raise HTTPException(
            502,
            f"market close failed AFTER cancelling brackets: "
            f"{type(e).__name__}: {e}. Position may now be UNPROTECTED. "
            f"Check HL immediately and either re-submit the close or "
            f"re-arm the SL.")

    # 6. INTENTIONALLY DO NOT UPDATE live_orders here.
    #
    # The reconciler's external-close detection (reconciler.py:255)
    # requires current_status == "filled" to fire. If we set
    # status='closed' ourselves, that branch never triggers, so:
    #   - _write_engine_trade never runs → no R computed from fills
    #   - _close_journal_entry never runs → journal stays open
    #   - Performance section never sees the trade
    #
    # Leaving live_orders alone means:
    #   - status='filled' + HL has no position
    #   - On the next reconciler tick (within EXTERNAL_CLOSE_GRACE_SECONDS,
    #     normally ~30s), the reconciler detects this state, runs its
    #     natural close pipeline (cancels any dangling brackets — no-op
    #     for us since we already did it; computes R from coin-level
    #     user_fills since the close oid isn't in our row; closes the
    #     journal with the real outcome).
    #
    # Trade-off: Open Positions still shows this trade for one
    # reconciler tick. Acceptable for the correctness win — the
    # original behavior was "closed in dashboard but journal never
    # updated", which is much worse than "shows for 30 more seconds."
    log.info(
        "close_position_now: HL close dispatched for %s; reconciler "
        "will close the journal on next tick (live_orders left at "
        "'filled' to trigger external-close detection)",
        dedup_key,
    )

    dashboard_store.log_admin_action(
        "close_position_now", actor_ip,
        details={
            "dedup_key": dedup_key,
            "coin": coin,
            "close_qty": close_qty,
            "close_side": "BUY" if close_side_is_buy else "SELL",
            "close_status": getattr(close_res, "status", None),
            "close_oid": getattr(close_res, "exchange_order_id", None),
            "cancel_results": cancel_results,
        },
    )

    return {
        "ok": True, "dry_run": False,
        "dedup_key": dedup_key,
        "coin": coin,
        "close_qty": close_qty,
        "close_order": (close_res.__dict__
                        if hasattr(close_res, "__dict__") else None),
        "cancelled_legs": cancel_results,
        "hint": ("Reconciler will close the journal and compute R "
                 "from HL fills on its next tick (~30s). Refresh "
                 "Open Positions to confirm."),
    }


@app.get("/admin/diagnose_trade_state")
async def admin_diagnose_trade_state(
    dedup_key: str = Query(...),
    actor_ip: str = Depends(require_admin),
):
    """Dump the FULL state of one trade — live_orders row, journal entry,
    HL position for the symbol, HL fills in the relevant time window —
    so the operator can see exactly why a trade isn't reflecting in
    Performance / Recently Closed.

    Returns a verdict explaining which side(s) of the state machine
    are inconsistent and what the right fix is."""
    engine = getattr(app.state, "engine", None)
    if engine is None:
        raise HTTPException(503, "engine not initialized")

    out: dict[str, Any] = {"ok": True, "dedup_key": dedup_key}

    # 0. executed_setups row — the ENGINE's verdict on this alert. For
    # pre-placement rejections (gates: correlated_entry, grade, caps …)
    # this is the ONLY record that exists: no live_orders row, no HL
    # anything. Its details JSON carries the gate's full reasoning —
    # e.g. correlated_entry names the exact blocking order.
    es = dashboard_store.get_execution(dedup_key)
    if es and es.get("details"):
        try:
            es["details"] = json.loads(es["details"])
        except (json.JSONDecodeError, TypeError):
            pass
    out["executed_setups"] = es

    # 1. live_orders row
    with dashboard_store._conn() as c:
        lo_rows = [dict(r) for r in c.execute(
            "SELECT id, alert_dedup_key, symbol, side, status, "
            "       sub_account_id, placed_at, closed_at, error_msg, "
            "       qty, filled_qty, avg_fill_price, "
            "       sl_oid, tp1_oid, tp2_oid, tp3_oid, "
            "       tps_hit, be_moved, last_reconciled_at "
            "FROM live_orders WHERE alert_dedup_key = ? "
            "ORDER BY id DESC", [dedup_key]).fetchall()]
    out["live_orders"] = lo_rows
    if not lo_rows:
        es_result = (es or {}).get("result") or ""
        if es_result.startswith("rejected:"):
            detail = ""
            d = (es or {}).get("details")
            if isinstance(d, dict):
                detail = str(d.get("detail") or "")
            out["verdict"] = (
                f"Engine REJECTED this alert at a pre-trade gate — no "
                f"order was ever sent. Gate: {es_result[len('rejected:'):]}"
                + (f". Detail: {detail}" if detail else "")
                + ". This is a decision record, not a stuck trade — "
                  "nothing to recover.")
        elif es_result:
            out["verdict"] = (
                f"Engine outcome was '{es_result}' but no live_orders row "
                f"exists. If this is error:* the phantom sweep will close "
                f"the journal; otherwise investigate.")
        else:
            out["verdict"] = (
                f"No live_orders row AND no executed_setups row for "
                f"{dedup_key}. The engine never claimed this alert "
                "(mode was off, or it pre-dates the engine).")
        return out

    latest_lo = lo_rows[0]

    # 2. journal_entries row
    with journal_store._conn() as jc:
        je = jc.execute(
            "SELECT alert_dedup_key, status, result, r_realized, "
            "       opened_at, closed_at, close_price, net_pnl_usd, "
            "       size_usd, result_source "
            "FROM journal_entries WHERE alert_dedup_key = ?",
            [dedup_key]).fetchone()
    out["journal_entry"] = dict(je) if je else None

    # 3. HL position on the symbol (for the right sub)
    sub_id = latest_lo.get("sub_account_id")
    coin = (latest_lo.get("symbol") or "").upper()
    clients = await _fetch_engine_clients(engine)
    client = clients.get(sub_id) or clients.get(None)
    hl_position = None
    hl_position_error = None
    if client is None:
        hl_position_error = f"no HL client for sub_account_id={sub_id}"
    else:
        try:
            positions = await client.list_open_positions()
            for p in positions or []:
                if str(p.get("coin", "")).upper() == coin:
                    try:
                        szi = float(p.get("szi", 0) or 0)
                    except (TypeError, ValueError):
                        szi = 0.0
                    if szi != 0:
                        hl_position = {"coin": coin, "szi": szi,
                                        "entryPx": p.get("entryPx"),
                                        "leverage": p.get("leverage")}
                        break
        except Exception as e:
            hl_position_error = f"{type(e).__name__}: {e}"
    out["hl_position"] = hl_position
    out["hl_position_error"] = hl_position_error

    # 4. Recent HL fills on the coin (helpful to verify the close did fire)
    fills_summary = None
    if client is not None and coin and latest_lo.get("placed_at"):
        try:
            placed_dt = datetime.fromisoformat(
                str(latest_lo["placed_at"]).replace("Z", "+00:00"))
            start_ms = int((placed_dt - timedelta(minutes=10)).timestamp() * 1000)
            try:
                fills = await client.get_fills_for_coin(coin, start_ms)
            except Exception:
                # Fallback: get_fills_for_oids won't work since we
                # need by-coin; use raw user_fills_by_time.
                fills = await client._call(
                    client._info.user_fills_by_time,
                    client.cfg.account_address.lower(),
                    start_ms,
                )
                fills = [f for f in (fills or [])
                          if str(f.get("coin", "")).upper() == coin]
            closing_fills = [
                f for f in (fills or [])
                if float(f.get("closedPnl") or 0) != 0]
            opening_fills = [
                f for f in (fills or [])
                if float(f.get("closedPnl") or 0) == 0
                and float(f.get("sz") or 0) > 0]
            net_pnl = sum(float(f.get("closedPnl", 0) or 0)
                          for f in closing_fills)
            net_fees = sum(float(f.get("fee", 0) or 0) for f in (fills or []))
            fills_summary = {
                "total_fills": len(fills or []),
                "opening_fills": len(opening_fills),
                "closing_fills": len(closing_fills),
                "sum_closedPnl_usd": round(net_pnl, 4),
                "sum_fee_usd": round(net_fees, 4),
                "net_pnl_after_fees_usd": round(net_pnl - net_fees, 4),
            }
        except Exception as e:
            fills_summary = {"error": f"{type(e).__name__}: {e}"}
    out["hl_fills_summary"] = fills_summary

    # 5. Verdict synthesis
    lines: list[str] = []
    lo_status = latest_lo.get("status")
    je_closed = je and je["closed_at"]
    je_result = je["result"] if je else None
    je_r = je["r_realized"] if je else None

    if hl_position:
        lines.append(
            f"🚨 HL STILL HAS THE POSITION (szi={hl_position['szi']}). "
            "Do NOT force-close the journal — the position is alive. "
            "Use /admin/close_position_now to actually close it on HL "
            "first.")
    elif lo_status == "closed" and not je_closed:
        lines.append(
            f"⚠ live_orders.status='closed' but journal_entries.closed_at "
            "is NULL — the reconciler's external-close path didn't "
            "fire (probably because the row was already marked closed "
            "when it scanned). Use /admin/reopen_for_reconciler to "
            "flip the row back to 'filled', then /admin/force_reconcile_tick.")
    elif lo_status == "filled" and not je_closed and hl_position is None:
        lines.append(
            f"⚠ live_orders.status='filled' but HL has no position AND "
            "journal is still open. The reconciler should have detected "
            "this on its last tick. Possible causes: pos_read_trusted=False "
            f"for sub={sub_id} (HL fetch failed), row too fresh "
            "(< 30s old), or the reconciler isn't running. "
            "Try /admin/force_close_journal_now to bypass the reconciler "
            "and close the journal directly from HL fills.")
    elif je_closed and je_result in ("UNKNOWN", "MANUAL_CLOSE"):
        lines.append(
            f"ℹ journal CLOSED with result='{je_result}' (r={je_r}). "
            f"UNKNOWN is filtered from Performance by design (it's a "
            "non-trade outcome). MANUAL_CLOSE shows but may have r=0 "
            "if HL fills couldn't determine the outcome. "
            "Use /admin/reconcile_r_from_hl to recompute R from HL.")
    elif je_closed and je_result and je_r is not None:
        lines.append(
            f"✅ Journal closed correctly: result='{je_result}', "
            f"r_realized={je_r}. Should appear in Performance. If it "
            "doesn't, check the source filter (engine vs paper) and "
            "the time window.")
    else:
        lines.append(
            "State is unusual — paste this whole response back to me "
            "for diagnosis.")

    out["verdict"] = " ".join(lines)
    return out


@app.post("/admin/force_close_journal_now")
async def admin_force_close_journal_now(
    dedup_key: str = Query(...),
    dry_run: bool = Query(True),
    actor_ip: str = Depends(require_admin),
):
    """Bypass the reconciler entirely and close the journal directly
    from HL fills. Use when the reconciler should have closed a journal
    but didn't (sub HL fetch failed, freshness guard, etc.).

    Flow:
      1. Find latest live_orders row for the dedup_key (must NOT
         have HL position alive — refuses otherwise)
      2. Query HL coin-level user_fills since the trade opened
      3. Compute R from closing fills (closedPnl - fees) / risk
      4. Stamp journal_entries with result, r_realized, close_price,
         net_pnl_usd, closed_at
      5. Update live_orders to status='closed'

    dry_run=true previews what would be written without actually
    writing. Audited."""
    engine = getattr(app.state, "engine", None)
    if engine is None:
        raise HTTPException(503, "engine not initialized")

    # 1. live_orders row
    with dashboard_store._conn() as c:
        row = c.execute(
            "SELECT id, alert_dedup_key, symbol, side, status, "
            "       sub_account_id, placed_at, qty, filled_qty, "
            "       avg_fill_price "
            "FROM live_orders WHERE alert_dedup_key = ? "
            "ORDER BY id DESC LIMIT 1", [dedup_key]).fetchone()
    if not row:
        raise HTTPException(404, f"no live_orders row for {dedup_key}")
    row = dict(row)

    # Refuse if HL still has the position — closing the journal would lie
    sub_id = row.get("sub_account_id")
    coin = (row.get("symbol") or "").upper()
    clients = await _fetch_engine_clients(engine)
    client = clients.get(sub_id) or clients.get(None)
    if client is None:
        raise HTTPException(503, f"no HL client for sub_account_id={sub_id}")
    try:
        positions = await client.list_open_positions()
    except Exception as e:
        raise HTTPException(502, f"HL position fetch failed: {e}")
    for p in positions or []:
        if str(p.get("coin", "")).upper() == coin:
            try:
                szi = float(p.get("szi", 0) or 0)
            except (TypeError, ValueError):
                szi = 0.0
            if szi != 0:
                raise HTTPException(
                    409,
                    f"HL still has a {coin} position (szi={szi}). "
                    "Close it first via /admin/close_position_now.")

    # 2. HL fills since trade opened
    placed_dt = datetime.fromisoformat(
        str(row["placed_at"]).replace("Z", "+00:00"))
    start_ms = int((placed_dt - timedelta(minutes=10)).timestamp() * 1000)
    try:
        try:
            fills = await client.get_fills_for_coin(coin, start_ms)
        except Exception:
            raw = await client._call(
                client._info.user_fills_by_time,
                client.cfg.account_address.lower(),
                start_ms,
            )
            fills = [f for f in (raw or [])
                      if str(f.get("coin", "")).upper() == coin]
    except Exception as e:
        raise HTTPException(502, f"HL fills fetch failed: {e}")

    # 3. Compute net P&L and outcome
    closing_fills = [f for f in (fills or [])
                     if float(f.get("closedPnl") or 0) != 0]
    if not closing_fills:
        raise HTTPException(
            422,
            "no closing fills found on HL for this coin in the window. "
            "Either the trade never actually closed on HL, or the time "
            "window missed the fill. Verify the close happened.")
    sum_closed_pnl = sum(float(f.get("closedPnl", 0) or 0)
                         for f in closing_fills)
    sum_fees = sum(float(f.get("fee", 0) or 0) for f in (fills or []))
    net_pnl = sum_closed_pnl - sum_fees

    # 4. R math: need entry + sl from alerts
    with dashboard_store._conn() as c:
        a = c.execute(
            "SELECT entry, sl FROM alerts WHERE dedup_key = ?",
            [dedup_key]).fetchone()
    if not a or a["entry"] is None or a["sl"] is None:
        raise HTTPException(
            422,
            "alerts row missing entry/sl — cannot compute R. "
            "Use /admin/reconcile_r_from_hl after closing.")
    entry_px = float(a["entry"])
    sl_px = float(a["sl"])
    qty = float(row.get("filled_qty") or row.get("qty") or 0)
    sl_dist = abs(entry_px - sl_px)
    if sl_dist == 0 or qty == 0:
        raise HTTPException(422, "sl_dist or qty is 0 — bad data")
    dollar_risk = qty * sl_dist
    r_realized = round(net_pnl / dollar_risk, 4)

    # Outcome string mirrors the reconciler's conventions
    if net_pnl > 0:
        result_str = "WIN"
    elif net_pnl < 0:
        result_str = "LOSS"
    else:
        result_str = "BREAKEVEN"

    # Close price: weighted avg of closing fills
    close_px = None
    try:
        total_sz = sum(float(f.get("sz", 0) or 0) for f in closing_fills)
        if total_sz > 0:
            close_px = sum(
                float(f.get("px", 0) or 0) * float(f.get("sz", 0) or 0)
                for f in closing_fills) / total_sz
    except Exception:
        close_px = None

    now_iso = datetime.now(timezone.utc).isoformat()
    preview = {
        "dedup_key": dedup_key,
        "symbol": coin,
        "result": result_str,
        "r_realized": r_realized,
        "net_pnl_usd": round(net_pnl, 4),
        "sum_closedPnl_usd": round(sum_closed_pnl, 4),
        "sum_fees_usd": round(sum_fees, 4),
        "close_price": round(close_px, 4) if close_px is not None else None,
        "closing_fill_count": len(closing_fills),
        "live_orders_id": row["id"],
    }

    if dry_run:
        return {"ok": True, "dry_run": True, "would_write": preview,
                "hint": "Re-run with dry_run=false to actually close."}

    # 5. Write the journal close + close live_orders
    try:
        ok = journal_store.close_trade(
            dedup_key=dedup_key,
            result=result_str,
            r_realized=r_realized,
            close_price=close_px or 0.0,
            close_ts=datetime.now(timezone.utc),
            size_usd=qty * entry_px,
            sub_account_id=sub_id,
            result_source="manual:force_close_journal_now",
            net_pnl_usd=net_pnl,
        )
        if not ok:
            log.warning(
                "force_close_journal_now: journal_store.close_trade "
                "returned False for %s (already closed?)", dedup_key)
    except Exception as e:
        log.exception("force_close_journal_now: close_trade raised")
        raise HTTPException(500, f"journal close failed: {e}")

    try:
        dashboard_store.update_live_order(
            row["id"], status="closed",
            closed_at=now_iso, last_reconciled_at=now_iso,
        )
    except Exception:
        log.exception("force_close_journal_now: live_orders update failed")

    dashboard_store.log_admin_action(
        "force_close_journal_now", actor_ip,
        details={"dedup_key": dedup_key, **preview},
    )

    return {"ok": True, "dry_run": False, "written": preview,
            "hint": ("Journal closed directly. Refresh Performance + "
                     "Recently Closed to verify.")}


@app.post("/admin/force_reconcile_tick")
async def admin_force_reconcile_tick(
    actor_ip: str = Depends(require_admin),
):
    """Trigger a manual reconciler pass right now, instead of waiting
    for the background loop's next tick (~30s).

    Use when:
      - You just manually closed a position (via /admin/close_position_now
        or the dashboard Close button) and want the journal updated
        without the 30s wait
      - You ran /admin/reopen_for_reconciler and want to verify the
        rows flip to closed properly right now
      - The background reconciler appears stuck (last_reconciled_at
        not advancing) and you want to confirm it can still run

    Runs the same reconcile_once() the background loop runs, returns
    its counters dict ({checked, updated, orphans, ghosts, closed}).
    Audited."""
    rec = getattr(app.state, "reconciler", None)
    if rec is None:
        raise HTTPException(503, "reconciler not initialized")
    try:
        counters = await rec.reconcile_once()
    except Exception as e:
        log.exception("force_reconcile_tick: reconcile_once raised")
        raise HTTPException(500, f"reconcile failed: {type(e).__name__}: {e}")
    dashboard_store.log_admin_action(
        "force_reconcile_tick", actor_ip,
        details={"counters": counters},
    )
    return {
        "ok": True,
        "counters": counters,
        "hint": ("Closed = how many live_orders rows transitioned to "
                 "'closed' this tick. If you expected a specific trade "
                 "to close and counters['closed'] is 0, the row either "
                 "didn't match a close condition (HL still has the "
                 "position?), is too fresh (< 30s old), or the sub's "
                 "HL fetch failed (pos_read_trusted=False)."),
    }


@app.post("/admin/reopen_for_reconciler")
async def admin_reopen_for_reconciler(
    dedup_key: str | None = Query(
        None,
        description="If set, only reopen this specific trade. "
                    "Otherwise, scan for ALL live_orders rows stuck "
                    "by the close_position_now status='closed' bug."),
    dry_run: bool = Query(True),
    actor_ip: str = Depends(require_admin),
):
    """One-shot recovery for the close_position_now status='closed' bug.

    Before commit 1d0134d, /admin/close_position_now marked the
    live_orders row as status='closed' itself. That bypassed the
    reconciler's external-close detection (which requires
    current_status == 'filled' to fire), so:
      - _write_engine_trade never ran  →  no R from HL fills
      - _close_journal_entry never ran →  journal stayed open
      - Performance section never saw the trade

    HL has the position correctly closed; only the local journal
    state is wrong.

    This endpoint flips affected rows back to status='filled' so the
    reconciler picks them up on its next tick and runs the proper
    close pipeline. Targets only rows matching the bug pattern:
      - status='closed'
      - error_msg='manual close via dashboard'

    With dedup_key=None, fixes every stuck row. With dedup_key set,
    only that one (still requires the bug-pattern match — refuses
    rows that were closed for any other reason).

    dry_run=true previews. Audited."""
    where_clauses = [
        "status = 'closed'",
        "error_msg = 'manual close via dashboard'",
    ]
    params: list[Any] = []
    if dedup_key:
        where_clauses.append("alert_dedup_key = ?")
        params.append(dedup_key)
    sql = (
        "SELECT id, alert_dedup_key, symbol, side, sub_account_id, "
        "       status, closed_at, error_msg "
        "FROM live_orders "
        "WHERE " + " AND ".join(where_clauses) + " "
        "ORDER BY id DESC"
    )
    with dashboard_store._conn() as c:
        rows = [dict(r) for r in c.execute(sql, params).fetchall()]

    if not rows:
        return {
            "ok": True, "dry_run": dry_run,
            "candidates": [],
            "count": 0,
            "hint": ("No stuck rows found. Either nothing was affected, "
                     "or the dedup_key you specified doesn't match the "
                     "bug pattern (status='closed' + error_msg='manual "
                     "close via dashboard')."),
        }

    if dry_run:
        return {
            "ok": True, "dry_run": True,
            "candidates": rows,
            "count": len(rows),
            "hint": ("Re-run with dry_run=false to flip these rows "
                     "back to status='filled'. The reconciler will "
                     "then close the journal on its next tick (~30s)."),
        }

    # Apply: flip each row back to 'filled' so the reconciler can
    # detect the external close and run the proper close path.
    fixed: list[dict] = []
    errors: list[str] = []
    for row in rows:
        try:
            with dashboard_store._conn() as c:
                c.execute(
                    "UPDATE live_orders SET "
                    "  status = 'filled', "
                    "  closed_at = NULL, "
                    "  error_msg = NULL "
                    "WHERE id = ? "
                    "  AND status = 'closed' "
                    "  AND error_msg = 'manual close via dashboard'",
                    [row["id"]])
            fixed.append({
                "id": row["id"],
                "dedup_key": row["alert_dedup_key"],
                "symbol": row["symbol"],
                "side": row["side"],
                "was_closed_at": row["closed_at"],
            })
        except Exception as e:
            errors.append(f"id={row['id']}: {type(e).__name__}: {e}")
            log.exception("reopen_for_reconciler: row %s failed", row["id"])

    dashboard_store.log_admin_action(
        "reopen_for_reconciler", actor_ip,
        details={
            "dedup_key": dedup_key, "fixed": len(fixed),
            "errors": len(errors),
        },
    )

    return {
        "ok": True, "dry_run": False,
        "fixed": fixed,
        "errors": errors,
        "count": len(fixed),
        "hint": ("Wait ~30 seconds for the reconciler's next tick. "
                 "It will detect each row as externally-closed, "
                 "compute R from HL user_fills, and close the journal. "
                 "Check Performance + Recently Closed after that."),
    }


@app.post("/admin/force_expire_unfilled")
async def admin_force_expire_unfilled(
    dedup_key: str | None = Query(None, description="If set, force-expire only this trade. Otherwise expire every row diagnose says would_expire=True."),
    dry_run: bool = Query(True),
    actor_ip: str = Depends(require_admin),
):
    """Manual escape hatch: force the unfilled-limit timeout path for
    one (or all stuck-but-should-expire) live_orders rows. Runs the
    same _expire_unfilled the reconciler would run — cancels entry +
    brackets on HL, marks live_orders.status='expired', closes the
    journal as Time-out.

    dry_run=true previews the targets. dedup_key=null targets every
    row diagnose_unfilled says would_expire=True."""
    engine = getattr(app.state, "engine", None)
    rec = getattr(app.state, "reconciler", None)
    if engine is None or rec is None:
        raise HTTPException(503, "engine/reconciler not initialized")

    try:
        live_cfg = dashboard_store.get_engine_config()
        timeout_mult = (live_cfg.get("unfilled_limit_timeout_multiplier")
                        or rec.default_timeout_multiplier)
    except Exception:
        timeout_mult = rec.default_timeout_multiplier

    rows = dashboard_store.list_live_orders(only_open=True, limit=500)
    targets: list[dict] = []
    for row in rows:
        if row.get("status") not in ("submitted", "open"):
            continue
        if dedup_key and row.get("alert_dedup_key") != dedup_key:
            continue
        if not dedup_key:
            # Auto-mode: only expire rows that the reconciler would.
            if not rec._is_unfilled_expired(row, timeout_mult):
                continue
        targets.append(row)

    if dry_run:
        return {
            "ok": True, "dry_run": True,
            "targets": [{
                "id": r["id"], "dedup_key": r.get("alert_dedup_key"),
                "symbol": r.get("symbol"), "side": r.get("side"),
                "status": r.get("status"),
                "age_seconds": round(rec._row_age_seconds(r), 1),
                "timeframe": r.get("timeframe"),
            } for r in targets],
            "count": len(targets),
            "hint": "Re-run with dry_run=false to actually expire them.",
        }

    # Apply
    ts = datetime.now(timezone.utc).isoformat()
    expired: list[dict] = []
    errors: list[str] = []
    clients_by_sub = await _fetch_engine_clients(engine)
    for row in targets:
        sub_id = row.get("sub_account_id")
        client = clients_by_sub.get(sub_id) or engine.client
        try:
            await rec._expire_unfilled(row, ts, client=client)
            expired.append({
                "id": row["id"],
                "dedup_key": row.get("alert_dedup_key"),
                "symbol": row.get("symbol"),
            })
        except Exception as e:
            errors.append(f"id={row['id']} ({row.get('symbol')}): "
                          f"{type(e).__name__}: {e}")
            log.exception("force_expire_unfilled: row id=%s failed", row["id"])
    dashboard_store.log_admin_action(
        "force_expire_unfilled", actor_ip,
        details={"expired": len(expired), "errors": len(errors),
                 "dedup_key_filter": dedup_key},
    )
    return {
        "ok": True, "dry_run": False,
        "expired_count": len(expired),
        "expired": expired,
        "errors": errors,
    }


@app.post("/admin/import_hl_positions")
async def admin_import_hl_positions(
    dry_run: bool = Query(True, description="True = report what WOULD be imported. False = actually create DB rows."),
    actor_ip: str = Depends(require_admin),
):
    """Reverse-sync: pull every open HL position (master + all enabled
    subs) and recreate the minimal local DB rows (alerts +
    journal_entries + live_orders) so they appear in the Open
    Positions section again.

    Use after /admin/reset if you had live positions when you reset —
    the reset wipes local DB metadata but doesn't touch HL itself, so
    your positions get orphaned (live on HL, invisible to the dash).

    Idempotent: if an active live_orders row already covers a coin on
    a sub, we skip (no duplicate rows).

    SL/TP brackets: read from resting trigger orders on the same coin
    & sub. For a LONG, reduce-only sells below entry are classified as
    SL (furthest from entry) and sells above as TP1/2/3 in ascending
    distance. SHORT is mirrored.
    """
    engine = getattr(app.state, "engine", None)
    if engine is None:
        raise HTTPException(503, "engine not initialized")

    clients = await _fetch_engine_clients(engine)
    if not clients:
        return {"ok": False, "error": "no HL clients available"}

    # Auto-backfill alerts from JSONL logs FIRST so the alert-matching
    # query below has historical alerts to match against. Without this,
    # importing right after a /admin/reset (which wipes the alerts
    # table) would always fall through to synthetic 'import:%' keys
    # because the matcher has nothing to match — user reported imports
    # consistently coming in with timeframe='imported' even when the
    # original alert was still on disk in alert_logs/*.jsonl.
    # Idempotent: upsert_alert silently skips dups.
    backfilled_alerts = 0
    try:
        log_dir = Path(os.environ.get("LOG_DIR", "./alert_logs"))
        if log_dir.exists():
            backfilled_alerts = backfill_from_jsonl(dashboard_store, log_dir)
    except Exception:
        log.exception("import_hl_positions: pre-import JSONL backfill failed")

    now = datetime.now(timezone.utc)
    now_iso = now.isoformat()
    now_ms = int(now.timestamp() * 1000)

    # Pull positions + frontend open orders concurrently per client.
    # Frontend endpoint is required — basic list_open_orders strips
    # reduceOnly/triggerPx/isTrigger, which we need to classify
    # bracket triggers.
    async def _fetch(sid, c):
        try:
            pos, orders = await asyncio.gather(
                c.list_open_positions(), c.list_frontend_open_orders(),
                return_exceptions=False,
            )
            return sid, pos or [], orders or [], None
        except Exception as e:
            return sid, [], [], f"{type(e).__name__}: {e}"

    results = await asyncio.gather(
        *(_fetch(sid, c) for sid, c in clients.items()),
        return_exceptions=False,
    )

    # Index existing active live_orders by (sub_id, coin). If a row is
    # present AND its alert_dedup_key has matching alerts + journal_entries
    # rows, the position is fully tracked and we skip. If the live_orders
    # row exists but its alerts/journal rows are MISSING (orphan from a
    # pre-fix /admin/reset that wiped alerts but left live_orders), we
    # repair by recreating the missing parent rows — keying off the
    # existing dedup_key so we don't duplicate the live_orders row.
    with dashboard_store._conn() as c:
        active_rows = c.execute(
            "SELECT lo.id, lo.sub_account_id, lo.symbol, lo.alert_dedup_key, "
            "       a.dedup_key IS NOT NULL AS has_alert, "
            "       je.alert_dedup_key IS NOT NULL AS has_journal "
            "FROM live_orders lo "
            "LEFT JOIN alerts a ON a.dedup_key = lo.alert_dedup_key "
            "LEFT JOIN journal_entries je ON je.alert_dedup_key = lo.alert_dedup_key "
            "WHERE lo.status IN ('submitted','open','filled')"
        ).fetchall()
    active_map: dict[tuple, dict] = {}
    for r in active_rows:
        active_map[(r["sub_account_id"], r["symbol"])] = {
            "dedup_key": r["alert_dedup_key"],
            "has_alert": bool(r["has_alert"]),
            "has_journal": bool(r["has_journal"]),
        }

    # Index sub names for nicer dedup_keys
    sub_names = {None: "master"}
    for sub in dashboard_store.list_sub_accounts(only_enabled=False):
        sub_names[int(sub["id"])] = sub["name"]

    imported: list[dict] = []
    repaired: list[dict] = []
    skipped: list[dict] = []
    errors: list[str] = []

    for sid, positions, orders, err in results:
        label = sub_names.get(sid, f"sub{sid}")
        if err:
            errors.append(f"{label}: {err}")
            continue
        for pos in positions:
            coin = str(pos.get("coin", ""))
            szi = float(pos.get("szi", 0) or 0)
            entry_px = float(pos.get("entryPx", 0) or 0)
            if not coin or szi == 0 or entry_px <= 0:
                continue

            # Three cases:
            #   - fully tracked (live_orders + alerts + journal): skip
            #   - orphan live_orders (parent rows missing): REPAIR by
            #     creating the missing parents under the existing dedup_key
            #   - no live_orders row at all: full import
            existing = active_map.get((sid, coin))
            mode = "import"
            existing_dedup_key: str | None = None
            if existing:
                if existing["has_alert"] and existing["has_journal"]:
                    # "Already tracked" — alerts + journal_entries +
                    # live_orders are all present. But the journal
                    # might still be CLOSED (e.g., after a phantom-
                    # close stamp). If so, this is the recovery path:
                    # reopen the journal so the trade reappears in
                    # Open Positions. Otherwise truly nothing to do.
                    needs_journal_reopen = False
                    try:
                        with journal_store._conn() as jc:
                            jr = jc.execute(
                                "SELECT closed_at FROM journal_entries "
                                "WHERE alert_dedup_key = ?",
                                [existing["dedup_key"]]).fetchone()
                        if jr and jr["closed_at"] is not None:
                            needs_journal_reopen = True
                    except Exception:
                        log.exception(
                            "import_hl_positions: journal lookup "
                            "failed for %s", existing["dedup_key"])
                    if needs_journal_reopen:
                        action = {
                            "sub": label, "sub_id": sid, "coin": coin,
                            "dedup_key": existing["dedup_key"],
                            "mode": "reopen_journal_only",
                            "note": "live_orders + alert already exist "
                                    "but journal_entries was closed — "
                                    "reopening so trade shows in Open "
                                    "Positions.",
                        }
                        if dry_run:
                            repaired.append({**action, "would_reopen": True})
                            continue
                        try:
                            with journal_store._conn() as jc:
                                jc.execute(
                                    "UPDATE journal_entries SET "
                                    "  closed_at = NULL, "
                                    "  result = 'Pending', "
                                    "  r_realized = NULL, "
                                    "  close_price = NULL, "
                                    "  net_pnl_usd = NULL, "
                                    "  status = CASE "
                                    "    WHEN status IN ('Tradeable', 'Research Only') "
                                    "      THEN status "
                                    "    ELSE 'Tradeable' "
                                    "  END, "
                                    "  updated_at = ? "
                                    "WHERE alert_dedup_key = ?",
                                    [now_iso, existing["dedup_key"]])
                            repaired.append({**action, "reopened": True})
                        except Exception as e:
                            errors.append(
                                f"{label}/{coin}: journal reopen failed: "
                                f"{type(e).__name__}: {e}")
                            log.exception(
                                "import_hl_positions: journal reopen "
                                "failed for %s",
                                existing["dedup_key"])
                        continue
                    skipped.append({"sub": label, "coin": coin,
                                    "reason": "already_tracked"})
                    continue
                mode = "repair"
                existing_dedup_key = existing["dedup_key"]

            side = "LONG" if szi > 0 else "SHORT"
            qty = abs(szi)
            notional = qty * entry_px

            # Find reduce-only trigger orders on this coin for SL/TP.
            # Uses frontend_open_orders fields: reduceOnly, triggerPx,
            # isTrigger, side ('A'=ask/sell, 'B'=bid/buy).
            triggers = []
            for o in orders:
                if str(o.get("coin", "")) != coin:
                    continue
                if not (o.get("isTrigger") or o.get("reduceOnly")):
                    continue
                trig_px = o.get("triggerPx")
                if trig_px is None:
                    continue
                try:
                    trig_px_f = float(trig_px)
                except (TypeError, ValueError):
                    continue
                s = str(o.get("side", "")).upper()
                is_buy = s == "B"
                triggers.append({
                    "px": trig_px_f, "is_buy": is_buy,
                    "oid": str(o.get("oid")) if o.get("oid") is not None else None,
                })

            # Classify into SL + TP list. Two refinements over a naive
            # closeness-to-entry mapping:
            #
            # 1. SL detection tolerates BE moves. When the reconciler
            #    moves SL to entry after TP1 fills, the new SL trigger
            #    sits AT entry_px (LONG: sell at entry; SHORT: buy at
            #    entry), not strictly below/above. Using strict
            #    inequalities would miss those and label the BE SL as
            #    "no SL" — wrong. Use a small tolerance (0.05% of entry)
            #    around the at-entry case so BE SLs classify as SL.
            #
            # 2. TPs label from the BOTTOM of the original 3-TP ladder
            #    when fewer than 3 remain. The natural firing order is
            #    TP1 -> TP2 -> TP3 (lowest first for LONG, highest first
            #    for SHORT), so a position imported AFTER TP1 has fired
            #    has only TP2 + TP3 remaining. Naively labeling them by
            #    closeness-to-entry would put TP2's price into our tp1
            #    column, throwing off R math and bracket tracking. Assume
            #    fired TPs are the LOW ones (LONG) / HIGH ones (SHORT)
            #    and label the remaining records as TP(missing+1) onward.
            sl_tol = entry_px * 0.0005  # 0.05%
            sl_px = None; sl_oid = None
            tp_records: list[dict] = []  # [{px, oid}, ...] in TP-N firing order
            if side == "LONG":
                closes = [t for t in triggers if not t["is_buy"]]
                # SL = any close at-or-below entry (incl. BE-moved). Take
                # the lowest such candidate (original SL beats BE SL if
                # both somehow exist).
                sl_cands = sorted(
                    [t for t in closes if t["px"] < entry_px + sl_tol],
                    key=lambda t: t["px"])
                if sl_cands:
                    sl_px = sl_cands[0]["px"]; sl_oid = sl_cands[0]["oid"]
                # TPs = closes strictly above entry by more than tolerance
                tp_records = sorted(
                    [t for t in closes if t["px"] > entry_px + sl_tol],
                    key=lambda t: t["px"])
            else:  # SHORT
                closes = [t for t in triggers if t["is_buy"]]
                sl_cands = sorted(
                    [t for t in closes if t["px"] > entry_px - sl_tol],
                    key=lambda t: t["px"], reverse=True)
                if sl_cands:
                    sl_px = sl_cands[0]["px"]; sl_oid = sl_cands[0]["oid"]
                tp_records = sorted(
                    [t for t in closes if t["px"] < entry_px - sl_tol],
                    key=lambda t: t["px"], reverse=True)

            # Shift remaining triggers to the correct TP slot based on
            # how many TPs have already fired (assumes original bracket
            # had 3 TPs — true for engine-placed trades; imports from
            # custom manual placement may mislabel here, acceptable
            # tradeoff).
            #   3 remaining -> [TP1, TP2, TP3]
            #   2 remaining -> [TP2, TP3]   (TP1 fired)
            #   1 remaining -> [TP3]         (TP1 + TP2 fired)
            #   0 remaining -> []
            ORIGINAL_TPS = 3
            missing_tps = max(0, ORIGINAL_TPS - len(tp_records))
            tp_slots: list[dict | None] = [None] * ORIGINAL_TPS
            for i, rec in enumerate(tp_records):
                slot = i + missing_tps  # shift by number fired
                if slot < ORIGINAL_TPS:
                    tp_slots[slot] = rec

            tp1 = tp_slots[0]["px"] if tp_slots[0] else None
            tp2 = tp_slots[1]["px"] if tp_slots[1] else None
            tp3 = tp_slots[2]["px"] if tp_slots[2] else None
            tp1_oid = tp_slots[0]["oid"] if tp_slots[0] else None
            tp2_oid = tp_slots[1]["oid"] if tp_slots[1] else None
            tp3_oid = tp_slots[2]["oid"] if tp_slots[2] else None

            # Pre-populate tps_hit + be_moved based on what we observed
            # on HL at import time, so Open Positions reflects ✅TPn
            # badges and 🔒BE pill immediately (instead of waiting for
            # the reconciler to figure it out — which it CAN'T, because
            # the fired TP oids no longer exist on HL).
            #
            # tps_hit: bottom bits set for however many TPs are missing
            # from the original 3-TP ladder. missing_tps=1 → bit 0 set
            # (TP1 fired); missing_tps=2 → bits 0+1 set (TP1+TP2 fired).
            tps_hit_initial = (1 << missing_tps) - 1 if missing_tps > 0 else 0
            # be_moved: if SL sits at-or-near entry (within the same
            # 0.05% tolerance the SL classifier uses), the reconciler
            # has already moved it once — flag it so we don't try to
            # move it again, and so the 🔒BE pill renders.
            be_moved_initial = 0
            if sl_px is not None and abs(sl_px - entry_px) <= sl_tol:
                be_moved_initial = 1

            # Try to MATCH this position back to the original alert that
            # triggered it. Without this, every import would carry
            # timeframe='imported' / channel='imported' synthetic values
            # — Per-TF Performance, Symbol Performance, and Methodology
            # validation all lose attribution for imported trades.
            #
            # Match criteria:
            #   - same symbol (HL coin "BTC" -> alert symbol "BTCUSDT")
            #   - same side (LONG/SHORT)
            #   - alert.entry within 0.5% of HL entryPx (slippage band)
            #   - alert.ts within last 7d (covers all TFs up to 1d)
            #   - alert isn't already tracked by an active live_orders row
            #     (otherwise we'd hijack a still-running trade's attribution)
            # If multiple candidates, prefer the alert whose entry is
            # closest to the HL fill price, then most recent.
            matched_alert_dk: str | None = None
            if mode == "import":  # repair already has a dedup_key
                full_symbol = f"{coin}USDT"
                px_tol = entry_px * 0.005  # 0.5% slippage band
                lookback = (datetime.now(timezone.utc)
                            - timedelta(days=7)).isoformat()
                try:
                    with dashboard_store._conn() as cdb:
                        cand_rows = cdb.execute("""
                            SELECT a.dedup_key, a.ts, a.entry, a.timeframe,
                                   a.channel, a.grade
                            FROM alerts a
                            WHERE a.symbol = ?
                              AND a.side = ?
                              AND a.entry IS NOT NULL
                              AND ABS(a.entry - ?) <= ?
                              AND a.ts >= ?
                              AND NOT EXISTS (
                                  SELECT 1 FROM live_orders lo
                                  WHERE lo.alert_dedup_key = a.dedup_key
                                    AND lo.status IN ('submitted','open','filled')
                              )
                            ORDER BY ABS(a.entry - ?) ASC, a.ts DESC
                            LIMIT 1
                        """, [full_symbol, side, entry_px, px_tol,
                              lookback, entry_px]).fetchall()
                    if cand_rows:
                        matched_alert_dk = cand_rows[0]["dedup_key"]
                except Exception:
                    log.exception("import_hl_positions: alert match query failed")

            # In repair mode, reuse the existing live_orders' dedup_key so
            # the existing live_orders row gets its parents back without
            # being orphaned again. Otherwise prefer the matched real alert
            # over a synthetic key — that preserves timeframe/channel/grade
            # attribution for analytics.
            if mode == "repair":
                dedup_key = existing_dedup_key
            elif matched_alert_dk:
                dedup_key = matched_alert_dk
            else:
                dedup_key = f"import:{label}:{coin}:{now_ms}"
            action = {
                "sub": label, "sub_id": sid, "coin": coin, "side": side,
                "qty": qty, "entry": entry_px, "notional_usd": round(notional, 2),
                "sl": sl_px, "tp1": tp1, "tp2": tp2, "tp3": tp3,
                "triggers_found": len(triggers),
                "tps_already_fired": missing_tps,
                "tps_hit_bitmap": tps_hit_initial,
                "be_moved": bool(be_moved_initial),
                "dedup_key": dedup_key,
                "matched_alert": matched_alert_dk is not None,
                "mode": mode,
            }

            if dry_run:
                bucket = repaired if mode == "repair" else imported
                bucket.append({**action, f"would_{mode}": True})
                continue

            try:
                # 1) alerts row. When we matched a real alert, do NOT
                # overwrite it — the original alert already has the
                # correct timeframe/channel/grade/level_name that
                # downstream analytics depend on. Only insert a
                # synthetic alert when we couldn't find a match.
                if mode == "repair" or not matched_alert_dk:
                    dashboard_store.upsert_alert({
                        "dedup_key": dedup_key, "ts": now_iso,
                        "timeframe": "imported", "channel": "imported",
                        "symbol": f"{coin}USDT", "side": side,
                        "level_name": "Imported from HL",
                        "entry": entry_px, "sl": sl_px,
                        "tp1": tp1, "tp2": tp2, "tp3": tp3,
                        "source": "hl_import",
                    })
                # else: matched a real alert — leave alerts row alone.
                # 2) journal_entries row (ensure_entry is idempotent)
                journal_store.ensure_entry(dedup_key, {
                    "channel": "strict", "grade": ""
                })
                # 2b) FORCE the journal row to be OPEN. ensure_entry is
                # idempotent — if the row pre-existed (the original
                # alert's journal), it leaves closed_at alone. But the
                # whole reason we got here is HL still has the position
                # alive; whatever close stamp is on the journal is
                # stale and would hide the trade from Open Positions.
                # Reopen explicitly so list_trades(only_open=True)
                # surfaces it again.
                try:
                    with journal_store._conn() as jc:
                        jc.execute(
                            "UPDATE journal_entries SET "
                            "  closed_at = NULL, "
                            "  result = 'Pending', "
                            "  r_realized = NULL, "
                            "  close_price = NULL, "
                            "  net_pnl_usd = NULL, "
                            "  status = CASE "
                            "    WHEN status IN ('Tradeable', 'Research Only') "
                            "      THEN status "
                            "    ELSE 'Tradeable' "
                            "  END, "
                            "  updated_at = ? "
                            "WHERE alert_dedup_key = ? "
                            "  AND closed_at IS NOT NULL",
                            [now_iso, dedup_key])
                except Exception:
                    log.exception(
                        "import_hl_positions: journal reopen failed "
                        "for %s — live_orders row was imported but "
                        "the trade may not show in Open Positions",
                        dedup_key)
                # 3) live_orders row — only insert in import mode. In
                # repair mode the existing row stays as-is (we already
                # have a valid live_orders pointing at this dedup_key,
                # creating another would duplicate).
                if mode == "import":
                    dashboard_store.add_live_order({
                        "alert_dedup_key": dedup_key,
                        "placed_at": now_iso,
                        "network": "mainnet",
                        "symbol": coin,
                        "side": "BUY" if side == "LONG" else "SELL",
                        "order_type": "MARKET",
                        "qty": qty,
                        "price": entry_px,
                        "sl": sl_px, "tp1": tp1, "tp2": tp2, "tp3": tp3,
                        "sl_oid": sl_oid,
                        "tp1_oid": tp1_oid,
                        "tp2_oid": tp2_oid,
                        "tp3_oid": tp3_oid,
                        "status": "filled",
                        "filled_qty": qty,
                        "avg_fill_price": entry_px,
                        "sub_account_id": sid,
                        "tps_hit": tps_hit_initial,
                        "be_moved": be_moved_initial,
                    })
                else:
                    # repair mode: update the existing live_orders row
                    # so tps_hit / be_moved reflect what HL currently
                    # shows (the existing row may pre-date these columns).
                    if existing_dedup_key:
                        with dashboard_store._conn() as cdb:
                            cdb.execute(
                                "UPDATE live_orders SET tps_hit=?, "
                                "be_moved=? WHERE alert_dedup_key=? "
                                "AND status IN ('submitted','open','filled')",
                                [tps_hit_initial, be_moved_initial,
                                 existing_dedup_key])
                (repaired if mode == "repair" else imported).append(action)
            except Exception as e:
                errors.append(f"{label}/{coin}: {mode} failed: {type(e).__name__}: {e}")
                log.exception("import_hl_positions: %s/%s %s failed",
                              label, coin, mode)

    dashboard_store.log_admin_action(
        "import_hl_positions", actor_ip,
        details={
            "dry_run": dry_run,
            "imported": len(imported),
            "repaired": len(repaired),
            "skipped": len(skipped),
            "errors": len(errors),
        },
    )

    return {
        "ok": True,
        "dry_run": dry_run,
        "backfilled_alerts": backfilled_alerts,
        "imported_count": len(imported),
        "imported": imported,
        "repaired_count": len(repaired),
        "repaired": repaired,
        "skipped_count": len(skipped),
        "skipped": skipped,
        "errors": errors,
        "note": ("Imports OPEN HL positions back into the local DB. "
                 "Auto-backfills the alerts table from alert_logs/*.jsonl "
                 "FIRST so post-reset imports can re-link to original "
                 "alerts (otherwise every position gets timeframe="
                 "'imported'). Three modes: 'import' creates alerts+"
                 "journal+live_orders from scratch; 'repair' rebuilds "
                 "alerts+journal under an existing live_orders' "
                 "dedup_key (for orphans left by a pre-fix /admin/reset); "
                 "'skip' if all 3 rows already exist. Pre-populates "
                 "tps_hit + be_moved from HL state so ✅TPn / 🔒BE "
                 "badges render immediately. dry_run=true previews. "
                 "Idempotent. Synthetic-import alerts use channel="
                 "'imported' / timeframe='imported' so they don't "
                 "pollute Perf metrics."),
    }


@app.post("/admin/relink_synthetic_imports")
async def admin_relink_synthetic_imports(
    dry_run: bool = Query(True),
    px_tol_pct: float = Query(0.5, ge=0.0, le=5.0,
                                description="Entry-price match tolerance in % (default 0.5)"),
    lookback_days: int = Query(14, ge=1, le=365,
                                description="How far back to search for original alerts"),
    actor_ip: str = Depends(require_admin),
):
    """Repair existing imported positions that were created with
    synthetic alerts (dedup_key starting 'import:...') by matching
    them to the original real alerts that triggered them. After
    relinking, the position carries its true timeframe/channel/grade
    in Per-TF Performance, Methodology Validation, and Recently Closed.

    The matching uses the same criteria as the fixed
    /admin/import_hl_positions endpoint: same symbol/side, entry
    within tolerance, alert within lookback window, alert not
    already tracked by another active row. If multiple candidates
    match, takes the closest entry then most recent.

    For each relink:
      1. Find the synthetic 'import:...' alert row + its
         live_orders + journal_entries siblings
      2. Find a matching real alert (one that doesn't already have
         an active live_orders row)
      3. UPDATE live_orders.alert_dedup_key from synthetic -> real
      4. Migrate any journal_entries from synthetic -> real (or
         create the journal row under real if it doesn't exist)
      5. DELETE the synthetic alert + synthetic journal_entries rows

    dry_run=true previews; false applies. Audited."""
    px_tol_frac = px_tol_pct / 100.0
    lookback = (datetime.now(timezone.utc)
                - timedelta(days=lookback_days)).isoformat()

    relinks: list[dict] = []
    no_match: list[dict] = []
    errors: list[str] = []

    with dashboard_store._conn() as c:
        # Find all synthetic-import live_orders rows currently active.
        synthetic_rows = c.execute("""
            SELECT lo.id AS lo_id, lo.alert_dedup_key, lo.symbol, lo.side,
                   lo.price, lo.placed_at, lo.status, lo.sub_account_id
            FROM live_orders lo
            WHERE lo.alert_dedup_key LIKE 'import:%'
              AND lo.status IN ('submitted','open','filled')
        """).fetchall()
        synthetic_rows = [dict(r) for r in synthetic_rows]

    for row in synthetic_rows:
        old_dk = row["alert_dedup_key"]
        symbol = row["symbol"]  # may be "BTC" (old import) or "BTCUSDT" (new)
        side_long_short = "LONG" if row["side"] == "BUY" else "SHORT"
        entry_px = float(row["price"] or 0)
        if entry_px <= 0:
            errors.append(f"{old_dk}: no entry price on live_orders, can't match")
            continue
        # Symbol normalization: real alerts use 'BTCUSDT' / 'ETHUSDT'.
        # Synthetic rows from the pre-fix import used 'BTC' / 'ETH'.
        full_symbol = symbol if symbol.endswith("USDT") else f"{symbol}USDT"
        px_tol = entry_px * px_tol_frac

        with dashboard_store._conn() as c:
            cand_rows = c.execute("""
                SELECT a.dedup_key, a.ts, a.entry, a.timeframe,
                       a.channel, a.grade, a.symbol
                FROM alerts a
                WHERE a.symbol = ?
                  AND a.side = ?
                  AND a.entry IS NOT NULL
                  AND ABS(a.entry - ?) <= ?
                  AND a.ts >= ?
                  AND a.dedup_key NOT LIKE 'import:%'
                  AND NOT EXISTS (
                      SELECT 1 FROM live_orders lo2
                      WHERE lo2.alert_dedup_key = a.dedup_key
                        AND lo2.status IN ('submitted','open','filled')
                  )
                ORDER BY ABS(a.entry - ?) ASC, a.ts DESC
                LIMIT 1
            """, [full_symbol, side_long_short, entry_px, px_tol,
                  lookback, entry_px]).fetchall()

        if not cand_rows:
            no_match.append({
                "old_dedup_key": old_dk,
                "symbol": full_symbol, "side": side_long_short,
                "entry": entry_px,
                "reason": "no candidate alert within tolerance",
            })
            continue

        new_dk = cand_rows[0]["dedup_key"]
        plan = {
            "old_dedup_key": old_dk,
            "new_dedup_key": new_dk,
            "symbol": full_symbol, "side": side_long_short,
            "entry": entry_px,
            "alert_timeframe": cand_rows[0]["timeframe"],
            "alert_channel": cand_rows[0]["channel"],
            "alert_grade": cand_rows[0]["grade"],
            "live_orders_id": row["lo_id"],
        }
        relinks.append(plan)

        if dry_run:
            continue

        # APPLY: stitch live_orders + journal_entries under the real
        # dedup_key, drop the synthetic rows.
        try:
            with dashboard_store._conn() as c:
                # 1. Re-key live_orders
                c.execute(
                    "UPDATE live_orders SET alert_dedup_key=? WHERE id=?",
                    [new_dk, row["lo_id"]])
                # 2. Re-key any existing trades rows
                c.execute(
                    "UPDATE trades SET alert_dedup_key=? WHERE alert_dedup_key=?",
                    [new_dk, old_dk])
            # 3. journal_entries: ensure_entry is idempotent and WON'T
            #    reopen a previously-closed row. If the real alert was
            #    already processed at some point (immediate-close bug,
            #    manual close, anything), its journal entry has
            #    closed_at set — Open Positions filters that out and
            #    the relinked position disappears.
            #
            #    But by definition we're relinking an active HL position
            #    (the import found it alive). So force the journal row
            #    open: ensure_entry first (creates if absent), then
            #    UPDATE closed_at/result back to open state.
            journal_store.ensure_entry(new_dk, {
                "channel": cand_rows[0]["channel"],
                "grade": cand_rows[0]["grade"] or "",
            })
            with journal_store._conn() as c:
                c.execute(
                    "UPDATE journal_entries "
                    "SET closed_at=NULL, result='Pending', r_realized=NULL, "
                    "    close_price=NULL, net_pnl_usd=NULL, "
                    "    updated_at=? "
                    "WHERE alert_dedup_key=?",
                    [datetime.now(timezone.utc).isoformat(), new_dk])
                c.execute(
                    "DELETE FROM journal_entries WHERE alert_dedup_key=?",
                    [old_dk])
            # Also clear closed_at on live_orders if it was set during
            # the buggy close path; status=filled implies active.
            with dashboard_store._conn() as c:
                c.execute(
                    "UPDATE live_orders SET closed_at=NULL, error_msg=NULL "
                    "WHERE id=? AND status IN ('filled','open','submitted')",
                    [row["lo_id"]])
            # 4. Delete the synthetic alert
            with dashboard_store._conn() as c:
                c.execute("DELETE FROM alerts WHERE dedup_key=?", [old_dk])
        except Exception as e:
            errors.append(f"{old_dk} -> {new_dk}: {type(e).__name__}: {e}")
            log.exception("relink_synthetic_imports: failed for %s", old_dk)

    dashboard_store.log_admin_action(
        "relink_synthetic_imports", actor_ip,
        details={"dry_run": dry_run,
                 "relinked": len(relinks),
                 "no_match": len(no_match),
                 "errors": len(errors)},
    )
    return {
        "ok": True, "dry_run": dry_run,
        "relinked_count": len(relinks),
        "relinked": relinks,
        "no_match_count": len(no_match),
        "no_match": no_match,
        "errors": errors,
        "note": ("Repairs synthetic-import rows (dedup_key like 'import:%')  "
                 "by matching them to their original alerts. Restores "
                 "timeframe/channel/grade attribution lost during import. "
                 "Idempotent: re-run after triggering more bad imports."),
    }


@app.post("/admin/sync_tps_from_hl")
async def admin_sync_tps_from_hl(
    dedup_key: str = Query(..., description="The alert dedup_key of the trade"),
    dry_run: bool = Query(True),
    actor_ip: str = Depends(require_admin),
):
    """Recompute live_orders.tps_hit from actual HL fill history.

    Use case: the reconciler's position-size-delta inference (the
    fallback path in _maybe_move_sl_to_breakeven that assumes TP1
    filled if HL position shrunk) set a TP bit incorrectly. Dashboard
    shows 'TP1 hit ✅ / Secured 1R' but HL shows 0 closing fills and
    full position size — no TP actually filled.

    Walks user_fills for the tp1/tp2/tp3 oids on this row's account
    and sets bit N for each TP that has at least one fill recorded
    against it (matched on oid or parentOid — HL trigger children
    have different oids than the parent trigger).

    The fresh value is bit-OR of:
      bit 0 (TP1)  =  any fill matched to tp1_oid
      bit 1 (TP2)  =  any fill matched to tp2_oid
      bit 2 (TP3)  =  any fill matched to tp3_oid

    Setting tps_hit=0 when no fills exist (the common case for this
    fix) is the correct outcome — TPs didn't fire.

    Does NOT touch be_moved. The BE-move could be legitimate (driven
    by the 1R mark trail) even when no TP filled — those are
    independent events.
    """
    engine = getattr(app.state, "engine", None)
    if engine is None:
        raise HTTPException(503, "engine not initialized")

    with dashboard_store._conn() as c:
        lo = c.execute(
            "SELECT id, symbol, sub_account_id, "
            "       tp1_oid, tp2_oid, tp3_oid, tps_hit, placed_at "
            "FROM live_orders WHERE alert_dedup_key = ? "
            "ORDER BY id DESC LIMIT 1", [dedup_key]).fetchone()
    if not lo:
        raise HTTPException(404, f"no live_orders row for dedup_key={dedup_key}")
    lo = dict(lo)

    sub_client = engine._get_client_for_sub(lo.get("sub_account_id"))
    if sub_client is None:
        raise HTTPException(503, "no client for that sub_account_id")

    # Compute the open-ms anchor for the fills query
    try:
        placed_dt = datetime.fromisoformat(
            str(lo["placed_at"]).replace("Z", "+00:00"))
        if placed_dt.tzinfo is None:
            placed_dt = placed_dt.replace(tzinfo=timezone.utc)
        opened_ms = int(placed_dt.timestamp() * 1000)
    except Exception:
        opened_ms = 0

    oids_to_check = []
    for idx, leg in enumerate(("tp1", "tp2", "tp3")):
        bit = 1 << idx
        oid_field = lo.get(f"{leg}_oid")
        if oid_field:
            oids_to_check.append({"bit": bit, "leg": leg, "oid": str(oid_field)})

    if not oids_to_check:
        return {
            "ok": False,
            "error": "no_tp_oids",
            "hint": ("Row has no tp1/tp2/tp3 oids. If you just ran "
                      "🔗 Relink Bracket Oids, re-run that first."),
        }

    try:
        fills = await sub_client.get_fills_for_oids(
            [o["oid"] for o in oids_to_check], opened_ms)
    except Exception as e:
        raise HTTPException(502, f"HL fills fetch failed: {type(e).__name__}: {e}")

    # Build set of seen oids (direct + parent for trigger children)
    seen = set()
    for f in (fills or []):
        seen.add(str(f.get("oid") or ""))
        seen.add(str(f.get("parentOid") or ""))

    new_bits = 0
    per_leg = []
    for o in oids_to_check:
        hit = o["oid"] in seen
        if hit:
            new_bits |= o["bit"]
        per_leg.append({
            "leg": o["leg"],
            "oid": o["oid"],
            "bit": o["bit"],
            "has_fill": hit,
        })

    plan = {
        "dedup_key": dedup_key,
        "live_orders_id": lo["id"],
        "coin": lo["symbol"],
        "sub_account_id": lo.get("sub_account_id"),
        "current_tps_hit": int(lo.get("tps_hit") or 0),
        "new_tps_hit": new_bits,
        "per_leg": per_leg,
        "fills_count": len(fills or []),
        "no_change": int(lo.get("tps_hit") or 0) == new_bits,
    }

    if dry_run:
        return {
            "ok": True, "dry_run": True, "plan": plan,
            "hint": (f"Re-run with dry_run=false to set tps_hit = "
                      f"{new_bits} (was {plan['current_tps_hit']}).")
                      if not plan["no_change"]
                      else "No change needed — tps_hit already matches HL truth.",
        }

    if plan["no_change"]:
        return {
            "ok": True, "applied": False,
            "plan": plan,
            "hint": "No change — tps_hit already matches HL truth.",
        }

    with dashboard_store._conn() as c:
        c.execute("UPDATE live_orders SET tps_hit=? WHERE id=?",
                   [new_bits, lo["id"]])
    dashboard_store.log_admin_action(
        "sync_tps_from_hl", actor_ip,
        details={"dedup_key": dedup_key,
                 "live_orders_id": lo["id"],
                 "old_tps_hit": plan["current_tps_hit"],
                 "new_tps_hit": new_bits,
                 "per_leg": per_leg})
    return {
        "ok": True, "applied": True, "plan": plan,
        "hint": ("Open Positions row should refresh on next page reload. "
                  "Reconciler will compute R math from the corrected "
                  "bitmap going forward."),
    }


@app.post("/admin/relink_bracket_oids")
async def admin_relink_bracket_oids(
    dedup_key: str = Query(..., description="The alert dedup_key of the stuck trade"),
    dry_run: bool = Query(True),
    actor_ip: str = Depends(require_admin),
):
    """Relink a stuck live_orders row to its actual HL bracket oids.

    Use case: the reconciler marked a row 'error' with
    error_msg='exchange does not recognize oid' because the SL/TP
    oids in our DB no longer exist on HL. But operator checks HL UI
    and sees the brackets ARE alive — they just have NEW oids that
    we don't know about (typical cause: a BE-move re-placed the SL,
    we stored the new oid, then a subsequent reconciler glitch
    overwrote it; or the original placement raced with another
    write).

    Flow (always dry-run first):
      1. Look up the live_orders row + alert row by dedup_key
      2. Get the sub's client + position state on HL
      3. Pull frontend_open_orders for that account
      4. Filter to trigger orders on this coin matching the closing
         side of the position (LONG position → closing side SELL)
      5. Classify each: SL has triggerCondition='Below' for LONG /
         'Above' for SHORT; TPs are the inverse
      6. Sort TPs by triggerPx distance from entry; nearest = TP1
      7. Match SL: the single closing-side trigger on the loss
         side
      8. On apply: update live_orders.sl_oid + tp1/2/3_oid, flip
         status='error' → 'filled', clear error_msg, reopen journal

    Safety:
      - Refuses if HL has no position for the coin (would be
        reattaching brackets to nothing)
      - Refuses if HL has 0 trigger orders (no brackets to relink)
      - Refuses if can't identify all 4 brackets unambiguously
        (count + sides must match: 1 SL + 3 TPs, all on the
        closing side, all reduce-only)
      - dry_run=true (default) returns the identification plan
        without writing

    On success, the reconciler picks the row up on next tick and
    resumes normal management.
    """
    engine = getattr(app.state, "engine", None)
    if engine is None:
        raise HTTPException(503, "engine not initialized")

    # Load the trade context
    with dashboard_store._conn() as c:
        lo = c.execute(
            "SELECT id, alert_dedup_key, symbol, side, status, "
            "       sub_account_id, sl_oid, tp1_oid, tp2_oid, tp3_oid, "
            "       qty, filled_qty, avg_fill_price, error_msg "
            "FROM live_orders "
            "WHERE alert_dedup_key = ? ORDER BY id DESC LIMIT 1",
            [dedup_key]).fetchone()
        if not lo:
            raise HTTPException(404, f"no live_orders row for dedup_key={dedup_key}")
        lo = dict(lo)
        a = c.execute(
            "SELECT side, entry, sl, tp1, tp2, tp3 FROM alerts "
            "WHERE dedup_key = ?", [dedup_key]).fetchone()
        if not a:
            raise HTTPException(404, f"no alert row for dedup_key={dedup_key}")
        a = dict(a)

    sub_id = lo.get("sub_account_id")
    sub_client = engine._get_client_for_sub(sub_id)
    if sub_client is None:
        raise HTTPException(503, f"no client for sub_account_id={sub_id}")

    coin = lo["symbol"]
    # Position side from the LONG/SHORT alert. Closing side is the
    # opposite of the entry direction.
    alert_side = (a["side"] or lo["side"] or "").upper()
    if alert_side in ("LONG", "BUY"):
        position_is_long = True
        closing_side = "SELL"  # reduce-only SELLs close a LONG
    elif alert_side in ("SHORT", "SELL"):
        position_is_long = False
        closing_side = "BUY"
    else:
        raise HTTPException(400, f"can't determine position side from {alert_side!r}")

    # Verify HL still has the position
    try:
        positions = await sub_client.list_open_positions()
    except Exception as e:
        raise HTTPException(502, f"HL position fetch failed: {type(e).__name__}: {e}")
    hl_szi = 0.0
    hl_entry = 0.0
    for p in positions or []:
        if str(p.get("coin", "")) == coin:
            try:
                hl_szi = float(p.get("szi", 0) or 0)
                hl_entry = float(p.get("entryPx", 0) or 0)
            except (TypeError, ValueError):
                pass
            break
    if hl_szi == 0:
        raise HTTPException(
            409,
            f"refusing to relink: HL has no position on {coin} "
            f"for sub={sub_id}. Nothing to attach brackets to.")

    # Pull frontend_open_orders to get triggerPx + triggerCondition
    try:
        oos = await sub_client.list_frontend_open_orders()
    except Exception as e:
        raise HTTPException(502, f"HL open_orders fetch failed: {type(e).__name__}: {e}")

    # Filter to closing-side trigger orders for this coin
    candidates = []
    for o in oos or []:
        if str(o.get("coin", "")) != coin:
            continue
        if not o.get("isTrigger"):
            continue
        # Side in HL response is 'A' for ask (SELL) / 'B' for bid (BUY)
        hl_side_letter = str(o.get("side", "")).upper()
        side_norm = "SELL" if hl_side_letter == "A" else "BUY" if hl_side_letter == "B" else ""
        if side_norm != closing_side:
            continue
        try:
            trig_px = float(o.get("triggerPx", 0) or 0)
        except (TypeError, ValueError):
            continue
        candidates.append({
            "oid": str(o.get("oid", "")),
            "triggerPx": trig_px,
            "triggerCondition": str(o.get("triggerCondition", "")),
            "reduceOnly": bool(o.get("reduceOnly")),
            "orderType": str(o.get("orderType", "")),
            "isPositionTpsl": bool(o.get("isPositionTpsl")),
        })

    if not candidates:
        raise HTTPException(
            409,
            f"no closing-side trigger orders found on HL for {coin} "
            f"sub={sub_id}. Operator must verify HL state manually.")

    # Classify: SL fires on the loss side, TPs on the profit side.
    # Use HL's `triggerCondition` string (the direction the trigger
    # fires) rather than price comparison — the latter mis-classifies
    # an SL-at-BE (triggerPx == entry exactly, e.g. after the 1R BE
    # trail) as a TP because `entry < entry` is False.
    #
    # HL triggerCondition values seen in the wild:
    #   "Price below 62916" → fires when mark drops below trigger
    #     - For LONG: loss side → SL
    #     - For SHORT: profit side → TP
    #   "Price above 66287" → fires when mark rises above trigger
    #     - For LONG: profit side → TP
    #     - For SHORT: loss side → SL
    # Case-insensitive substring match on "below" / "above" so any
    # phrasing variant ("Mark below X", "Price below X", etc.) still
    # works.
    sl_candidates = []
    tp_candidates = []
    for c in candidates:
        cond_lower = c["triggerCondition"].lower()
        fires_on_drop = "below" in cond_lower
        fires_on_rise = "above" in cond_lower
        if not (fires_on_drop or fires_on_rise):
            # Can't tell — fall back to price comparison vs entry.
            # Tie (triggerPx == entry) classified as SL (BE-trail case).
            if position_is_long:
                fires_on_drop = c["triggerPx"] <= hl_entry
                fires_on_rise = not fires_on_drop
            else:
                fires_on_rise = c["triggerPx"] >= hl_entry
                fires_on_drop = not fires_on_rise
        if position_is_long:
            # LONG: SL fires on drop, TP fires on rise
            if fires_on_drop:
                sl_candidates.append(c)
            else:
                tp_candidates.append(c)
        else:
            # SHORT: SL fires on rise, TP fires on drop
            if fires_on_rise:
                sl_candidates.append(c)
            else:
                tp_candidates.append(c)

    issues: list[str] = []
    if len(sl_candidates) != 1:
        issues.append(f"expected 1 SL, found {len(sl_candidates)}")
    if len(tp_candidates) != 3:
        issues.append(f"expected 3 TPs, found {len(tp_candidates)}")

    # Sort TPs by distance from entry (nearest = TP1)
    if position_is_long:
        tp_candidates.sort(key=lambda x: x["triggerPx"])
    else:
        tp_candidates.sort(key=lambda x: -x["triggerPx"])

    new_sl_oid = sl_candidates[0]["oid"] if sl_candidates else None
    new_tp_oids = [c["oid"] for c in tp_candidates[:3]] + [None] * (3 - len(tp_candidates))
    new_tp1, new_tp2, new_tp3 = new_tp_oids[0], new_tp_oids[1], new_tp_oids[2]

    plan = {
        "dedup_key": dedup_key,
        "coin": coin,
        "sub_account_id": sub_id,
        "position_side": "LONG" if position_is_long else "SHORT",
        "hl_position": {"szi": hl_szi, "entryPx": hl_entry},
        "current_oids": {
            "sl": lo.get("sl_oid"),
            "tp1": lo.get("tp1_oid"),
            "tp2": lo.get("tp2_oid"),
            "tp3": lo.get("tp3_oid"),
        },
        "discovered_brackets": candidates,
        "proposed_oids": {
            "sl": new_sl_oid,
            "tp1": new_tp1,
            "tp2": new_tp2,
            "tp3": new_tp3,
        },
        "live_orders_row": {
            "id": lo["id"],
            "status": lo["status"],
            "error_msg": lo.get("error_msg"),
        },
        "issues": issues,
    }

    if issues:
        return {
            "ok": False,
            "error": "bracket_count_mismatch",
            "hint": ("Operator must verify HL state manually. Either "
                      "extra orders exist for this coin/sub, or some "
                      "brackets were cancelled. Cancel any unrelated "
                      "orders and re-run."),
            "plan": plan,
        }

    if dry_run:
        return {
            "ok": True,
            "dry_run": True,
            "plan": plan,
            "hint": ("Re-run with dry_run=false to apply: updates "
                      "live_orders.sl/tp1/tp2/tp3_oid, flips "
                      "status='error'→'filled', clears error_msg, "
                      "reopens journal."),
        }

    # Apply
    now_iso = datetime.now(timezone.utc).isoformat()
    with dashboard_store._conn() as c:
        c.execute(
            "UPDATE live_orders "
            "SET sl_oid=?, tp1_oid=?, tp2_oid=?, tp3_oid=?, "
            "    status='filled', closed_at=NULL, error_msg=NULL, "
            "    last_reconciled_at=? "
            "WHERE id=?",
            [new_sl_oid, new_tp1, new_tp2, new_tp3, now_iso, lo["id"]])
    with journal_store._conn() as jc:
        jc.execute(
            "UPDATE journal_entries "
            "SET closed_at=NULL, result='Pending', r_realized=NULL, "
            "    close_price=NULL, net_pnl_usd=NULL, updated_at=? "
            "WHERE alert_dedup_key=?",
            [now_iso, dedup_key])

    dashboard_store.log_admin_action(
        "relink_bracket_oids", actor_ip,
        details={
            "dedup_key": dedup_key,
            "live_orders_id": lo["id"],
            "old_oids": plan["current_oids"],
            "new_oids": plan["proposed_oids"],
        })

    return {
        "ok": True,
        "dry_run": False,
        "applied": True,
        "plan": plan,
        "hint": ("Reconciler will pick up the row on next tick (~30s). "
                  "Position should reappear in Open Positions with R/PnL "
                  "computed correctly. The trade resumes normal management."),
    }


@app.post("/admin/reopen_active_journals")
async def admin_reopen_active_journals(
    dry_run: bool = Query(True),
    actor_ip: str = Depends(require_admin),
):
    """Find positions HL still has alive but our DB shows closed, and
    reopen the journal so they appear in Open Positions again.

    The exact pattern this fixes: a position whose journal_entries row
    got closed (immediate-close bug, false-positive external close,
    relink that landed on a previously-closed journal) but whose HL
    position is verifiably still alive. Without reopening, the position
    is invisible to Open Positions even though HL keeps managing the
    bracket.

    Conservative — only acts on rows where:
      - HL has a position with non-trivial szi on the coin
      - We have a live_orders row whose side matches HL's position side
      - The journal entry exists and is currently closed_at IS NOT NULL

    Sets journal.closed_at=NULL, result='Pending', clears r_realized /
    close_price / net_pnl_usd. The reconciler will re-evaluate from HL
    truth on the next tick.
    """
    engine = getattr(app.state, "engine", None)
    if engine is None:
        raise HTTPException(503, "engine not initialized")

    clients = await _fetch_engine_clients(engine)
    if not clients:
        return {"ok": False, "error": "no HL clients available"}

    # Pull HL positions per sub concurrently
    async def _fetch(sid, c):
        try:
            pp = await c.list_open_positions()
            return sid, pp or [], None
        except Exception as e:
            return sid, [], f"{type(e).__name__}: {e}"
    results = await asyncio.gather(
        *(_fetch(sid, c) for sid, c in clients.items()),
        return_exceptions=False,
    )

    candidates: list[dict] = []
    fetch_errors: list[str] = []
    for sid, positions, err in results:
        if err:
            fetch_errors.append(f"sub={sid}: {err}")
            continue
        for pos in positions:
            coin = str(pos.get("coin", ""))
            try:
                szi = float(pos.get("szi", 0) or 0)
            except (TypeError, ValueError):
                szi = 0.0
            if not coin or szi == 0:
                continue
            hl_side = "BUY" if szi > 0 else "SELL"
            # Find the MOST RECENT live_orders row for this coin/side/sub.
            # CRITICAL: only ONE row per HL position. Without LIMIT 1
            # ordered by recency, the previous version of this query
            # matched every historical closed live_orders for the same
            # coin+side — so a single alive HL position could resurrect
            # N stale journals at once (the 2026-06-09 over-reopen
            # incident where 1 BTC LONG on HL produced 9 dashboard
            # entries).
            with dashboard_store._conn() as c:
                rows = c.execute(
                    "SELECT lo.id AS lo_id, lo.alert_dedup_key, lo.symbol, "
                    "       lo.side, lo.status, lo.placed_at "
                    "FROM live_orders lo "
                    "WHERE lo.sub_account_id IS ? AND lo.symbol = ? "
                    "  AND lo.side = ? "
                    "  AND lo.status IN ('submitted','open','filled','closed') "
                    "ORDER BY lo.id DESC LIMIT 1",
                    [sid, coin, hl_side]).fetchall()
                rows = [dict(r) for r in rows]
            for r in rows:
                # Check journal state for this dedup_key
                with journal_store._conn() as jc:
                    j = jc.execute(
                        "SELECT closed_at, result FROM journal_entries "
                        "WHERE alert_dedup_key=?",
                        [r["alert_dedup_key"]]).fetchone()
                if not j:
                    continue  # no journal row — handled by import_hl_positions
                if j["closed_at"] is None:
                    continue  # already open, nothing to do
                # SAFETY: only reopen RECENT closes with INCONCLUSIVE
                # results. A trade closed days ago with a definitive
                # outcome (TP1 hit, SL hit, WIN with R) was a real
                # resolution and should NOT be resurrected just because
                # HL coincidentally has a same-side position now (could
                # be a brand-new trade reusing the bracket levels).
                try:
                    closed_dt = datetime.fromisoformat(
                        str(j["closed_at"]).replace("Z", "+00:00"))
                    closed_age_hours = (
                        (datetime.now(timezone.utc) - closed_dt)
                        .total_seconds() / 3600.0)
                except Exception:
                    closed_age_hours = 9999.0
                if closed_age_hours > 24.0:
                    continue  # too old to plausibly be a phantom-close
                # Inconclusive results = reconciler couldn't determine
                # what happened. Definitive results (WIN, LOSS, TP*, SL*)
                # should NEVER be reopened automatically.
                INCONCLUSIVE = {"UNKNOWN", "MANUAL_CLOSE", "Pending",
                                 "Time-out", None, ""}
                if j["result"] not in INCONCLUSIVE:
                    continue
                candidates.append({
                    "sub_account_id": sid,
                    "coin": coin,
                    "side": hl_side,
                    "szi": szi,
                    "live_orders_id": r["lo_id"],
                    "live_orders_status": r["status"],
                    "dedup_key": r["alert_dedup_key"],
                    "was_closed_at": j["closed_at"],
                    "was_result": j["result"],
                    "closed_age_hours": round(closed_age_hours, 2),
                })

    if dry_run:
        return {
            "ok": True, "dry_run": True,
            "candidates_count": len(candidates),
            "candidates": candidates,
            "fetch_errors": fetch_errors,
            "hint": "Re-run with dry_run=false to reopen.",
        }

    reopened: list[dict] = []
    errors: list[str] = []
    for c in candidates:
        try:
            now_iso = datetime.now(timezone.utc).isoformat()
            with journal_store._conn() as jc:
                jc.execute(
                    "UPDATE journal_entries "
                    "SET closed_at=NULL, result='Pending', r_realized=NULL, "
                    "    close_price=NULL, net_pnl_usd=NULL, updated_at=? "
                    "WHERE alert_dedup_key=?",
                    [now_iso, c["dedup_key"]])
            with dashboard_store._conn() as dc:
                # If status was 'closed' (the phantom-close case), reset
                # it to 'filled' so the position is treated as alive
                # again. For submitted/open/filled rows, leave status
                # alone — only clear closed_at + error_msg.
                if c.get("live_orders_status") == "closed":
                    dc.execute(
                        "UPDATE live_orders SET closed_at=NULL, "
                        "                       error_msg=NULL, "
                        "                       status='filled' "
                        "WHERE id=?",
                        [c["live_orders_id"]])
                else:
                    dc.execute(
                        "UPDATE live_orders SET closed_at=NULL, error_msg=NULL "
                        "WHERE id=? AND status IN "
                        "      ('submitted','open','filled')",
                        [c["live_orders_id"]])
            reopened.append(c)
        except Exception as e:
            errors.append(f"{c['dedup_key']}: {type(e).__name__}: {e}")
            log.exception("reopen_active_journals: failed for %s", c["dedup_key"])

    dashboard_store.log_admin_action(
        "reopen_active_journals", actor_ip,
        details={"reopened": len(reopened), "errors": len(errors)},
    )
    return {
        "ok": True, "dry_run": False,
        "reopened_count": len(reopened),
        "reopened": reopened,
        "errors": errors,
        "fetch_errors": fetch_errors,
        "hint": "Refresh Open Positions — the reopened trades should appear.",
    }


@app.post("/admin/reconcile_r_from_hl")
async def admin_reconcile_r_from_hl(
    days: int = Query(14, ge=1, le=365),
    dry_run: bool = Query(True),
    actor_ip: str = Depends(require_admin),
):
    """For each journal_entries row where DB $ != HL $, recompute
    r_realized from HL's actual closedPnl. The most reliable way to
    fix R-recording bugs without trying to reconstruct the path.

    Formula: r_realized = HL_net_pnl / (entry × qty × stop_pct)
       where HL_net_pnl = sum(closedPnl - fee) across matching fills
       and qty/entry/sl come from the alert + live_orders join.

    Also fixes result strings:
       - HL says positive net P&L -> result='WIN' (if was UNKNOWN/MANUAL_CLOSE)
       - HL says negative net P&L -> result='LOSS'

    dry_run=true (default): preview without writing.
    Audited."""
    engine = getattr(app.state, "engine", None)
    if engine is None:
        raise HTTPException(503, "engine not initialized")

    since = datetime.now(timezone.utc) - timedelta(days=days)
    start_time_ms = int(since.timestamp() * 1000)

    # Fetch HL fills PER ACCOUNT. A trade's fills are collected only from
    # the account it traded on (see _collect_trade_fills), so another
    # sub trading the same coin at the same time can't leak in. Disabled
    # subs are included: their past trades still need correct R.
    async def _fetch(label: str, client):
        try:
            fills = await client._call(
                client._info.user_fills_by_time,
                client.cfg.account_address.lower(),
                start_time_ms,
            )
            return fills or []
        except Exception:
            log.exception("reconcile_r: fetch fills failed for %s", label)
            return []

    fills_by_account: dict[int | None, list[dict]] = {
        None: await _fetch("master", engine.client)}
    for sub in dashboard_store.list_sub_accounts():
        sid = int(sub["id"])
        sub_client = engine._get_client_for_sub(sid)
        if sub_client is None or sub_client is engine.client:
            continue
        fills_by_account[sid] = await _fetch(sub["name"], sub_client)
    truncated = [str(k) for k, v in fills_by_account.items() if len(v) >= 2000]

    # Get all closed DB trades. Drop the a.sl IS NOT NULL filter — imports
    # have sl=NULL and were being silently skipped, leaving them stuck at
    # 0R/UNKNOWN. When sl is missing we can't compute R (no risk
    # denominator) but we can still set result + net_pnl_usd from the
    # actual HL P&L, which is what the user sees in Recently Closed.
    with dashboard_store._conn() as c:
        rows = c.execute("""
            SELECT je.alert_dedup_key, je.result, je.r_realized,
                   je.closed_at, je.opened_at, je.size_usd,
                   a.entry, a.sl, a.symbol, a.side,
                   lo.exchange_order_id, lo.sl_oid, lo.tp1_oid,
                   lo.tp2_oid, lo.tp3_oid,
                   lo.filled_qty, lo.qty, lo.sub_account_id, lo.placed_at
            FROM journal_entries je
            JOIN alerts a ON a.dedup_key = je.alert_dedup_key
            LEFT JOIN (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY alert_dedup_key
                                             ORDER BY id DESC) AS rn
                FROM live_orders
            ) lo ON lo.alert_dedup_key = je.alert_dedup_key AND lo.rn = 1
            WHERE je.closed_at >= ? AND je.r_realized IS NOT NULL
              AND a.entry IS NOT NULL
        """, [since.isoformat()]).fetchall()

    def _parse_iso_ms(s):
        if not s:
            return None
        try:
            return int(datetime.fromisoformat(
                s.replace("Z", "+00:00")).timestamp() * 1000)
        except Exception:
            return None

    from execution.engine import _coin_from_symbol
    changes = []
    skipped_no_fills = 0
    skipped_already_correct = 0

    for r in rows:
        dk = r["alert_dedup_key"]
        # Collect this trade's recorded oids — entry + SL + TPs
        trade_oids = [str(r[k]) for k in ("exchange_order_id", "sl_oid",
                                           "tp1_oid", "tp2_oid", "tp3_oid")
                      if r[k]]
        opened_ms = (_parse_iso_ms(r["placed_at"]) or _parse_iso_ms(r["opened_at"])
                     or _parse_iso_ms(r["closed_at"]))
        closed_ms = _parse_iso_ms(r["closed_at"])
        account_fills = fills_by_account.get(r["sub_account_id"], [])
        trade_fills = _collect_trade_fills(
            account_fills, trade_oids,
            _coin_from_symbol(r["symbol"]) if r["symbol"] else "",
            (opened_ms - 60_000) if opened_ms is not None else None,
            (closed_ms + 300_000) if closed_ms is not None else None)
        hl_pnl = 0.0
        hl_fees = 0.0
        for f in trade_fills:
            try:
                hl_pnl += float(f.get("closedPnl", 0) or 0)
                hl_fees += float(f.get("fee", 0) or 0)
            except (TypeError, ValueError):
                continue
        matched_fills = len(trade_fills)
        hl_net = hl_pnl - hl_fees
        if matched_fills == 0:
            skipped_no_fills += 1
            continue
        # Compute new R when SL is known. Without SL we still update
        # result + net_pnl_usd, but r_realized stays at the existing
        # value (or 0 if it was 0/NULL).
        entry = float(r["entry"])
        sl_val = r["sl"]
        qty = float(r["filled_qty"] or r["qty"] or 0)
        if qty <= 0 or entry <= 0:
            continue
        if sl_val is not None:
            sl_dist = abs(entry - float(sl_val))
            if sl_dist > 0:
                dollar_risk = qty * sl_dist
                new_r = round(hl_net / dollar_risk, 4) if dollar_risk > 0 else float(r["r_realized"] or 0)
            else:
                new_r = float(r["r_realized"] or 0)
        else:
            # No SL on file (import) — preserve existing R, update only
            # result + net_pnl_usd. R stays 0 honestly: no risk denom.
            new_r = float(r["r_realized"] or 0)
        # Determine new result label
        if hl_net > 0:
            new_result = "WIN"
        elif hl_net < 0:
            new_result = "LOSS"
        else:
            new_result = "BREAKEVEN"
        # Compute correct size_usd
        new_size_usd = round(qty * entry, 4)
        # Check if values actually need updating
        existing_r = float(r["r_realized"] or 0)
        existing_size = float(r["size_usd"] or 0)
        existing_result = r["result"] or ""
        if (abs(existing_r - new_r) < 0.01
                and abs(existing_size - new_size_usd) < 0.01
                and existing_result == new_result):
            skipped_already_correct += 1
            continue
        change = {
            "dedup_key": dk,
            "symbol": r["symbol"],
            "side": r["side"],
            "old_r": existing_r,
            "new_r": new_r,
            "old_result": existing_result,
            "new_result": new_result,
            "old_size_usd": existing_size,
            "new_size_usd": new_size_usd,
            "hl_pnl_net": round(hl_net, 4),
            "matched_fills": matched_fills,
        }
        if not dry_run:
            try:
                with dashboard_store._conn() as c:
                    c.execute(
                        "UPDATE journal_entries SET r_realized=?, "
                        "result=?, size_usd=?, net_pnl_usd=? "
                        "WHERE alert_dedup_key=?",
                        [new_r, new_result, new_size_usd,
                         round(hl_net, 4), dk],
                    )
            except Exception as e:
                change["error"] = f"{type(e).__name__}: {e}"
        changes.append(change)

    dashboard_store.log_admin_action(
        "reconcile_r_from_hl", actor_ip,
        details={"dry_run": dry_run, "days": days,
                 "changed_count": len(changes),
                 "skipped_no_fills": skipped_no_fills,
                 "skipped_already_correct": skipped_already_correct},
    )
    return {
        "ok": True,
        "dry_run": dry_run,
        "changed_count": len(changes),
        "skipped_no_fills": skipped_no_fills,
        "skipped_already_correct": skipped_already_correct,
        "truncated_accounts": truncated,
        "changes": changes[:50],
        "note": ("Recomputes r_realized + result + size_usd for each DB "
                 "trade by querying HL's actual closedPnl. Uses HL truth "
                 "instead of trying to reconstruct from leg fills."),
    }


@app.get("/admin/audit_dp_zone")
async def admin_audit_dp_zone(
    days: int = Query(7, ge=1, le=14),
    actor_ip: str = Depends(require_admin),
):
    """Replay dp_zone_block rejections under a counterfactual range
    definition. Helps decide whether the gate is too strict because
    of how the dealing range is computed.

    Current detector range = max(today_high, PDH), min(today_low, PDL).
    On trending days where today's range exceeds PDH (or undercuts PDL),
    the 2-day expanded range drags the midpoint away from current
    price action, so legitimate FVGs print on the "wrong" side of the
    midpoint and get rejected.

    This audit pulls every dp_zone_block from the window, reconstructs
    day_high / day_low / PDH / PDL from 5m candles at the moment of
    rejection, and re-evaluates the gate under `today_only` range
    (today's high/low only, ignoring PDH/PDL). Reports how many
    rejections would have passed.

    Read-only — does not change runtime or DB state."""
    since = (datetime.now(timezone.utc)
             - timedelta(days=days)).isoformat()

    with journal_store._conn() as c:
        rows = [dict(r) for r in c.execute(
            "SELECT ts, bar_ts, symbol, timeframe, channel, side, sweep_name, "
            "       sweep_level, entry, reason "
            "FROM rejected_alerts "
            "WHERE ts >= ? AND reason LIKE 'dp_zone_block%' "
            "ORDER BY ts ASC",
            [since]).fetchall()]

    if not rows:
        return {
            "ok": True,
            "window_days": days,
            "rejections_total": 0,
            "verdict": "no_data",
            "explanation": (
                f"No dp_zone_block rejections in the last {days}d "
                "(either DP filter is off, or no candidates printed)."),
        }

    # Dedup backfill bursts: the detector re-processes the same historical
    # bars on every Railway restart, producing duplicate rejections with
    # identical (symbol, tf, side, entry, sweep_name). Real live rejections
    # are unique by setup; backfill produces clones milliseconds apart.
    #
    # When bar_ts is populated, dedup by bar_ts (the actual bar's time —
    # multiple replays of the same bar collapse to one).
    # When bar_ts is missing, dedup by (symbol, tf, side, entry,
    # sweep_name) WITHOUT a time bucket — for legacy rows we'd rather
    # under-count than count backfill replays multiple times.
    seen: set = set()
    deduped_rows: list[dict] = []
    duplicates_dropped = 0
    for r in rows:
        bts = r.get("bar_ts")
        if bts:
            key = (r.get("symbol"), r.get("timeframe"), r.get("side"),
                   round(float(r.get("entry") or 0), 4),
                   r.get("sweep_name"), bts)
        else:
            key = (r.get("symbol"), r.get("timeframe"), r.get("side"),
                   round(float(r.get("entry") or 0), 4),
                   r.get("sweep_name"))
        if key in seen:
            duplicates_dropped += 1
            continue
        seen.add(key)
        deduped_rows.append(r)
    rows = deduped_rows

    coins = sorted({(r.get("symbol") or "").replace("USDT", "").replace("USDC", "")
                    for r in rows if r.get("symbol")})
    coins = [c for c in coins if c]

    from detector import fetch_candles
    # 5m bars across (days + 2) gives prior-day context for the
    # earliest rejection in the window. (days+2)*288 stays well under
    # HL's per-request candle cap.
    bars_needed = (days + 2) * 288
    df_cache: dict[str, pd.DataFrame] = {}
    fetch_errors: list[str] = []
    for coin in coins:
        try:
            df = await fetch_candles(coin, interval="5m", bars=bars_needed)
        except Exception as e:
            df = None
            fetch_errors.append(f"{coin}: {e}")
        if df is not None and not df.empty:
            df_cache[coin] = df

    long_total = 0
    short_total = 0
    today_long_pass = 0
    today_short_pass = 0
    # Trusted subset (bar_ts populated — accurate reconstruction).
    trusted_long_total = 0
    trusted_short_total = 0
    trusted_long_pass = 0
    trusted_short_pass = 0
    no_candle_data = 0
    stale_skipped = 0  # rejections with entry far outside reconstructed range
    used_bar_ts = 0
    used_wall_clock = 0
    range_shift_pct: list[float] = []
    by_tf: dict[str, dict] = {}
    examples: list[dict] = []

    def _parse_ts(s: str | None) -> datetime | None:
        if not s:
            return None
        try:
            # bar_ts is "YYYY-MM-DD HH:MM:SS" UTC (no tz); ts column is ISO 8601
            if "T" in s:
                t = datetime.fromisoformat(s.replace("Z", "+00:00"))
            else:
                t = datetime.fromisoformat(s)
        except Exception:
            return None
        if t.tzinfo is None:
            t = t.replace(tzinfo=timezone.utc)
        return t

    for rj in rows:
        # bar_ts is the candle's actual timestamp — needed because backfill
        # replays write rejections with wall-clock ts but bar_ts at the
        # original bar (months old). Without bar_ts the reconstructed
        # dealing range comes from today's candles for an ancient rejection
        # and the replay is meaningless.
        bar_ts = _parse_ts(rj.get("bar_ts"))
        wall_ts = _parse_ts(rj.get("ts"))
        ts = bar_ts or wall_ts
        if ts is None:
            continue
        if bar_ts is not None:
            used_bar_ts += 1
        else:
            used_wall_clock += 1

        coin = (rj.get("symbol") or "").replace("USDT", "").replace("USDC", "")
        df = df_cache.get(coin)
        if df is None or df.empty:
            no_candle_data += 1
            continue

        entry = float(rj.get("entry") or 0.0)
        side = (rj.get("side") or "").upper()
        if entry <= 0 or side not in ("LONG", "SHORT"):
            continue

        df_until = df.loc[df.index <= ts]
        if df_until.empty:
            no_candle_data += 1
            continue

        rej_day = ts.date()
        prev_day = rej_day - timedelta(days=1)
        cur_day_df = df_until[df_until.index.date == rej_day]
        prev_day_df = df_until[df_until.index.date == prev_day]

        if cur_day_df.empty:
            no_candle_data += 1
            continue

        cur_day_high = float(cur_day_df["high"].max())
        cur_day_low = float(cur_day_df["low"].min())
        pdh = float(prev_day_df["high"].max()) if not prev_day_df.empty else None
        pdl = float(prev_day_df["low"].min()) if not prev_day_df.empty else None

        # Expanded (current) range
        highs_exp = [cur_day_high] + ([pdh] if pdh is not None else [])
        lows_exp = [cur_day_low] + ([pdl] if pdl is not None else [])
        rh_exp = max(highs_exp)
        rl_exp = min(lows_exp)
        mid_exp = (rh_exp + rl_exp) / 2.0

        # Sanity filter: if the rejection's entry sits far outside the
        # reconstructed expanded range, the rejection was for a different
        # dealing range than the one we just rebuilt. Almost always means
        # the row is a backfill-replay rejection (wall-clock ts != bar ts)
        # whose bar_ts column wasn't populated yet. Drop these — they
        # poison the replay numbers.
        SANITY_TOLERANCE = 0.01  # entry within ±1% of expanded range bounds
        upper_bound = rh_exp * (1.0 + SANITY_TOLERANCE)
        lower_bound = rl_exp * (1.0 - SANITY_TOLERANCE)
        if entry > upper_bound or entry < lower_bound:
            stale_skipped += 1
            continue

        # Today-only range
        rh_today = cur_day_high
        rl_today = cur_day_low
        mid_today = (rh_today + rl_today) / 2.0

        # Range midpoint shift as % of entry — larger means PDH/PDL
        # are dragging midpoint further from current price action.
        if entry > 0:
            range_shift_pct.append(
                abs(mid_exp - mid_today) / entry * 100.0)

        tf_key = rj.get("timeframe") or "?"
        tfb = by_tf.setdefault(tf_key, {
            "total": 0, "long": 0, "short": 0,
            "today_long_pass": 0, "today_short_pass": 0,
        })
        tfb["total"] += 1

        # Same tight-range bypass the detector uses (< 0.3%).
        range_pct_today = (
            (rh_today - rl_today) / entry if entry > 0 else 0.0)
        tight_range_bypass = range_pct_today < 0.003

        passed_today = False
        is_trusted = bar_ts is not None
        if side == "LONG":
            long_total += 1
            tfb["long"] += 1
            if is_trusted:
                trusted_long_total += 1
            if tight_range_bypass or entry <= mid_today:
                today_long_pass += 1
                tfb["today_long_pass"] += 1
                passed_today = True
                if is_trusted:
                    trusted_long_pass += 1
        else:
            short_total += 1
            tfb["short"] += 1
            if is_trusted:
                trusted_short_total += 1
            if tight_range_bypass or entry >= mid_today:
                today_short_pass += 1
                tfb["today_short_pass"] += 1
                passed_today = True
                if is_trusted:
                    trusted_short_pass += 1

        if passed_today and len(examples) < 10:
            examples.append({
                "ts": rj.get("ts"),
                "symbol": rj.get("symbol"),
                "tf": tf_key,
                "side": side,
                "entry": round(entry, 4),
                "sweep_name": rj.get("sweep_name"),
                "today_range": [round(rl_today, 2), round(rh_today, 2)],
                "expanded_range": [round(rl_exp, 2), round(rh_exp, 2)],
                "mid_today": round(mid_today, 2),
                "mid_expanded": round(mid_exp, 2),
            })

    total_replayed = long_total + short_total
    trusted_total = trusted_long_total + trusted_short_total

    def _med(xs: list[float]) -> float | None:
        if not xs:
            return None
        xs_s = sorted(xs)
        n = len(xs_s)
        if n % 2:
            return xs_s[n // 2]
        return (xs_s[n // 2 - 1] + xs_s[n // 2]) / 2.0

    today_pass_rate = (
        (today_long_pass + today_short_pass) / total_replayed
        if total_replayed else 0.0)
    trusted_pass_rate = (
        (trusted_long_pass + trusted_short_pass) / trusted_total
        if trusted_total else None)

    # The trusted subset (bar_ts populated) is the honest signal. We need
    # at least ~50 trusted samples before treating its pass rate as
    # meaningful; below that, fall back to combined (with stale_skipped
    # already filtered) but flag the result as preliminary.
    TRUSTED_MIN_N = 50
    if trusted_pass_rate is not None and trusted_total >= TRUSTED_MIN_N:
        verdict_rate = trusted_pass_rate
        verdict_basis = "trusted_subset"
    else:
        verdict_rate = today_pass_rate
        verdict_basis = "combined_preliminary"

    if verdict_rate >= 0.30:
        verdict = "significant_impact"
        verdict_note = (
            f"Switching to today-only range would have let "
            f"{verdict_rate:.0%} of dp_zone_block alerts through "
            "— meaningful volume increase. Worth A/B testing before "
            "making it the default.")
    elif verdict_rate >= 0.10:
        verdict = "moderate_impact"
        verdict_note = (
            f"Today-only range would unlock {verdict_rate:.0%} of "
            "dp_zone_block alerts. Modest gain. Whether it helps "
            "depends on win rate of the newly-allowed setups — "
            "current gate is methodology-aligned, looser is not.")
    else:
        verdict = "low_impact"
        verdict_note = (
            f"Only {verdict_rate:.0%} of dp_zone_block alerts "
            "would pass under today-only range. PDH/PDL aren't "
            "dragging the midpoint significantly — the rejections "
            "are real premium-LONG / discount-SHORT setups that "
            "the methodology says to skip.")

    if verdict_basis == "combined_preliminary":
        verdict_note += (
            f" PRELIMINARY: only {trusted_total} rejections have "
            f"bar_ts (need ≥{TRUSTED_MIN_N} for a clean verdict). "
            "Re-run in 1-2 days when bar_ts coverage grows.")

    return {
        "ok": True,
        "window_days": days,
        "rejections_total_raw": len(rows) + duplicates_dropped,
        "duplicates_dropped": duplicates_dropped,
        "rejections_after_dedup": len(rows),
        "replayed": total_replayed,
        "no_candle_data": no_candle_data,
        "stale_skipped": stale_skipped,
        "used_bar_ts": used_bar_ts,
        "used_wall_clock_fallback": used_wall_clock,
        "fetch_errors": fetch_errors,
        "verdict": verdict,
        "verdict_basis": verdict_basis,
        "explanation": verdict_note,
        "trusted_subset": {
            "n": trusted_total,
            "long_passes": trusted_long_pass,
            "long_total": trusted_long_total,
            "short_passes": trusted_short_pass,
            "short_total": trusted_short_total,
            "pass_rate": trusted_pass_rate,
            "note": ("Subset with bar_ts populated — accurate dealing-range "
                     "reconstruction. This is the honest signal."),
        },
        "bar_ts_note": (
            "bar_ts column added recently — older rejections lack it and "
            "fall back to wall-clock ts. Backfill-replay rejections get "
            "deduped by (symbol, tf, side, entry, sweep_name) and the "
            "outliers caught by the entry-outside-range sanity filter. "
            "After 1-2 days of new live rejections, the bar_ts subset "
            "becomes the primary signal."
            if used_wall_clock > 0 else
            "All rejections in this window have bar_ts. Replay is clean."),
        "today_only_replay": {
            "long_passes": today_long_pass,
            "long_total": long_total,
            "long_pass_rate": (
                today_long_pass / long_total if long_total else None),
            "short_passes": today_short_pass,
            "short_total": short_total,
            "short_pass_rate": (
                today_short_pass / short_total if short_total else None),
            "overall_pass_rate": today_pass_rate,
        },
        "range_midpoint_shift": {
            "median_pct_of_entry": _med(range_shift_pct),
            "note": ("How far the midpoint moves when PDH/PDL are "
                     "dropped from the range. Bigger = stronger case "
                     "for today-only mode."),
        },
        "per_timeframe": by_tf,
        "examples_pass_today_only": examples,
    }


@app.get("/admin/audit_pnl_discrepancy")
async def admin_audit_pnl_discrepancy(
    days: int = Query(14, ge=1, le=365),
    tolerance_pct: float = Query(0.05, ge=0.0, le=1.0),
    tolerance_usd: float = Query(0.50, ge=0.0),
    actor_ip: str = Depends(require_admin),
):
    """Compare DB-recorded $ P&L vs HL's actual closedPnl per trade,
    flag divergences. Three kinds of issues surfaced:

    1. **phantom_db**: DB has a closed trade with r_realized but no
       matching HL fill exists. Trade never happened on HL but was
       recorded as if it did (the bug we've been chasing).

    2. **orphan_hl**: HL has a fill (real $ moved) but no matching
       DB row. Either a manual trade on HL UI OR our reconciler
       missed it. Free $ floating around in the books.

    3. **divergent_pnl**: Both exist but DB $ != HL $ beyond
       tolerance. DB math (r_realized × size_usd × stop_pct) is off.

    Tolerance: divergence is flagged if abs(diff) > max(tolerance_usd,
    abs(hl_pnl) × tolerance_pct).

    Run after a few real trades have settled. Audited."""
    engine = getattr(app.state, "engine", None)
    if engine is None:
        raise HTTPException(503, "engine not initialized")
    since = datetime.now(timezone.utc) - timedelta(days=days)
    start_time_ms = int(since.timestamp() * 1000)

    # Step 1: fetch HL fills per account, build oid -> fill map.
    # Each fill has 'oid' (exchange order ID) — same value we stored
    # as exchange_order_id / sl_oid / tp_X_oid on live_orders rows.
    hl_fills_by_oid: dict[str, dict] = {}
    fetch_errors: list[str] = []

    async def _fetch(label: str, client):
        try:
            fills = await client._call(
                client._info.user_fills_by_time,
                client.cfg.account_address.lower(),
                start_time_ms,
            )
            return label, fills or []
        except Exception as e:
            return label, {"error": f"{type(e).__name__}: {e}"}

    coroutines = [_fetch("master", engine.client)]
    for sub in dashboard_store.list_sub_accounts(only_enabled=True):
        sid = int(sub["id"])
        sub_client = engine._get_client_for_sub(sid)
        if sub_client is None or sub_client is engine.client:
            continue
        coroutines.append(_fetch(sub["name"], sub_client))

    try:
        results = await asyncio.gather(*coroutines, return_exceptions=False)
    except Exception as e:
        return {"ok": False, "error": f"fetch_fills_failed: {e}"}

    for label, data in results:
        if isinstance(data, dict) and "error" in data:
            fetch_errors.append(f"{label}: {data['error']}")
            continue
        for fill in data:
            oid = str(fill.get("oid") or "")
            if oid:
                fill["_account_label"] = label
                hl_fills_by_oid[oid] = fill

    matched_oids: set[str] = set()

    # Step 2: get DB closed trades in window, join with live_orders
    # for the order IDs and alerts for entry/sl.
    with dashboard_store._conn() as c:
        rows = c.execute("""
            SELECT je.alert_dedup_key, je.result, je.r_realized,
                   je.closed_at, je.size_usd, je.sub_account_id,
                   a.entry, a.sl, a.symbol, a.side, a.timeframe,
                   lo.exchange_order_id, lo.sl_oid, lo.tp1_oid,
                   lo.tp2_oid, lo.tp3_oid
            FROM journal_entries je
            JOIN alerts a ON a.dedup_key = je.alert_dedup_key
            LEFT JOIN live_orders lo ON lo.alert_dedup_key = je.alert_dedup_key
            WHERE je.closed_at >= ? AND je.r_realized IS NOT NULL
            ORDER BY je.closed_at DESC
        """, [since.isoformat()]).fetchall()

    # Result strings that legitimately mean 'no actual HL trade happened'
    # — engine refused before placing, AI failed, limit expired unfilled,
    # or operator cancelled. These rows SHOULD have r_realized=0 and
    # SHOULD NOT have matching HL fills. Not phantoms; correctly recorded.
    NO_TRADE_RESULTS = {
        "Engine skipped: no_free_subaccount",
        "Engine skipped: max_trades_per_day",
        "Engine skipped: min_equity",
        "Engine skipped: max_concurrent",
        "Engine skipped: daily_loss_cap",
        "Engine skipped: slippage",
        "Engine skipped: sizing_failed",
        "Engine skipped: live_creds_missing",
        "Engine skipped: live_client_unavailable",
        "AI Failed - skipped",
        "Bot Error - unexecutable",
        "Time-out",
        "CANCELLED",
        "Pending",
    }

    phantom_db = []
    benign_no_trade = []  # legitimate non-trades, counted separately
    divergent_pnl = []
    in_agreement = 0

    for r in rows:
        dk = r["alert_dedup_key"]
        # Collect all known oids for this trade
        trade_oids = [r[k] for k in ("exchange_order_id", "sl_oid",
                                      "tp1_oid", "tp2_oid", "tp3_oid")
                      if r[k]]
        trade_oids = [str(o) for o in trade_oids]
        # Sum HL closedPnl for matching fills
        hl_pnl = 0.0
        hl_fees = 0.0
        matched_fills = 0
        for oid in trade_oids:
            if oid in hl_fills_by_oid:
                fill = hl_fills_by_oid[oid]
                try:
                    hl_pnl += float(fill.get("closedPnl", 0) or 0)
                    hl_fees += float(fill.get("fee", 0) or 0)
                    matched_fills += 1
                    matched_oids.add(oid)
                except (TypeError, ValueError):
                    continue
        # Compute DB-side $ P&L
        db_pnl = 0.0
        if r["r_realized"] is not None and r["entry"] and r["sl"]:
            entry = float(r["entry"])
            sl_dist = abs(entry - float(r["sl"]))
            size_usd = r["size_usd"] or 0
            if size_usd and entry > 0:
                db_pnl = float(r["r_realized"]) * float(size_usd) * (sl_dist / entry)
        hl_net = hl_pnl - hl_fees
        if matched_fills == 0:
            # If result label indicates no trade was attempted, this is
            # correctly recorded (not a phantom). Bucket separately so
            # they don't pollute the bug-investigation list.
            row_dict = {
                "dedup_key": dk,
                "symbol": r["symbol"],
                "side": r["side"],
                "timeframe": r["timeframe"],
                "result": r["result"],
                "r_realized": r["r_realized"],
                "db_pnl_usd": round(db_pnl, 2),
                "trade_oids": trade_oids,
                "closed_at": r["closed_at"],
            }
            if r["result"] in NO_TRADE_RESULTS:
                benign_no_trade.append(row_dict)
            else:
                phantom_db.append(row_dict)
        else:
            # Both exist — check tolerance
            diff = db_pnl - hl_net
            tolerance = max(tolerance_usd, abs(hl_net) * tolerance_pct)
            if abs(diff) > tolerance:
                divergent_pnl.append({
                    "dedup_key": dk,
                    "symbol": r["symbol"],
                    "side": r["side"],
                    "timeframe": r["timeframe"],
                    "result": r["result"],
                    "r_realized": r["r_realized"],
                    "db_pnl_usd": round(db_pnl, 2),
                    "hl_pnl_usd": round(hl_net, 2),
                    "hl_gross_usd": round(hl_pnl, 2),
                    "hl_fees_usd": round(hl_fees, 2),
                    "diff_usd": round(diff, 2),
                    "matched_fills": matched_fills,
                    "closed_at": r["closed_at"],
                })
            else:
                in_agreement += 1

    # Step 3: orphan_hl — fills that weren't matched to any DB trade
    orphan_hl = []
    for oid, fill in hl_fills_by_oid.items():
        if oid in matched_oids:
            continue
        try:
            pnl = float(fill.get("closedPnl", 0) or 0)
            fee = float(fill.get("fee", 0) or 0)
        except (TypeError, ValueError):
            pnl = 0
            fee = 0
        if pnl == 0 and fee == 0:
            continue  # skip 0-pnl fills (e.g. entry fills with no P&L)
        orphan_hl.append({
            "oid": oid,
            "coin": fill.get("coin"),
            "side": fill.get("side"),
            "px": fill.get("px"),
            "sz": fill.get("sz"),
            "closedPnl": round(pnl, 2),
            "fee": round(fee, 2),
            "account": fill.get("_account_label"),
            "time_ms": fill.get("time"),
        })

    dashboard_store.log_admin_action(
        "audit_pnl_discrepancy", actor_ip,
        details={"days": days, "phantom_count": len(phantom_db),
                 "benign_count": len(benign_no_trade),
                 "orphan_count": len(orphan_hl),
                 "divergent_count": len(divergent_pnl),
                 "in_agreement": in_agreement},
    )
    return {
        "ok": True,
        "days": days,
        "tolerance": {"pct": tolerance_pct, "usd": tolerance_usd},
        "summary": {
            "db_trades_checked": len(rows),
            "hl_fills_total": len(hl_fills_by_oid),
            "in_agreement": in_agreement,
            "phantom_db_count": len(phantom_db),
            "benign_no_trade_count": len(benign_no_trade),
            "orphan_hl_count": len(orphan_hl),
            "divergent_pnl_count": len(divergent_pnl),
        },
        "phantom_db": phantom_db[:50],
        "benign_no_trade_sample": benign_no_trade[:5],
        "orphan_hl": orphan_hl[:50],
        "divergent_pnl": divergent_pnl[:50],
        "fetch_errors": fetch_errors,
        "note": ("phantom_db: DB has closed trade with non-zero R but no "
                 "HL fill (BUG — fake recorded). "
                 "benign_no_trade: DB has 'no trade happened' label "
                 "(engine skipped/AI failed/time-out/cancelled) — correctly "
                 "recorded with R=0, no HL fill expected. "
                 "orphan_hl: HL fill but no DB row. "
                 "divergent_pnl: both exist but $ differs beyond tolerance."),
    }


@app.get("/admin/equity_breakdown")
async def admin_equity_breakdown(
    actor_ip: str = Depends(require_admin),
):
    """Show the raw fields HL returns for each account (master + subs)
    so we can determine the correct total-equity formula. Returns:
      - withdrawable
      - marginSummary.{accountValue, totalMarginUsed, totalRawUsd, totalNtlPos}
      - crossMarginSummary.{accountValue}
      - positions count + their marginUsed + unrealizedPnl
      - spot USDC total (and hold/free if available)
      - Multiple computed-total methods so we can compare

    Use when 'total equity' on the 💰 panel doesn't match what HL UI
    shows — paste the output so we can fix the formula."""
    engine = getattr(app.state, "engine", None)
    if engine is None:
        raise HTTPException(503, "engine not initialized")
    results = []

    async def _inspect(label: str, client):
        if client is None:
            return {"label": label, "error": "no_client"}
        try:
            state = await client.get_raw_user_state()
        except Exception as e:
            return {"label": label, "error": f"user_state: {e}"}
        try:
            spot = await client.get_raw_spot_state()
        except Exception as e:
            spot = {"_error": str(e)}
        ms = state.get("marginSummary", {}) if isinstance(state, dict) else {}
        cms = state.get("crossMarginSummary", {}) if isinstance(state, dict) else {}
        positions = state.get("assetPositions", []) if isinstance(state, dict) else []
        pos_summary = []
        total_margin = 0.0
        total_unrealized = 0.0
        for p in positions:
            pos = p.get("position", {}) if isinstance(p, dict) else {}
            mu = float(pos.get("marginUsed", 0) or 0)
            unrl = float(pos.get("unrealizedPnl", 0) or 0)
            total_margin += mu
            total_unrealized += unrl
            pos_summary.append({"coin": pos.get("coin"),
                                "szi": pos.get("szi"),
                                "marginUsed": mu,
                                "unrealizedPnl": unrl})
        spot_usdc = 0.0
        for b in (spot.get("balances") if isinstance(spot, dict) else []) or []:
            if isinstance(b, dict) and b.get("coin") == "USDC":
                spot_usdc = float(b.get("total", 0) or 0)
                break
        try:
            withdrawable = float(state.get("withdrawable", 0) or 0)
        except (TypeError, ValueError):
            withdrawable = 0.0
        try:
            account_value = float(ms.get("accountValue", 0) or 0)
        except (TypeError, ValueError):
            account_value = 0.0
        try:
            total_margin_used_ms = float(ms.get("totalMarginUsed", 0) or 0)
        except (TypeError, ValueError):
            total_margin_used_ms = 0.0
        try:
            total_raw_usd = float(ms.get("totalRawUsd", 0) or 0)
        except (TypeError, ValueError):
            total_raw_usd = 0.0

        # Multiple methods. Pick the one matching HL UI.
        methods = {
            "M1: withdrawable + pos_margin + unrealized":
                withdrawable + total_margin + total_unrealized,
            "M2: marginSummary.accountValue":
                account_value,
            "M3: spot_usdc + unrealized":
                spot_usdc + total_unrealized,
            "M4: spot_usdc + pos_margin + unrealized":
                spot_usdc + total_margin + total_unrealized,
            "M5: withdrawable + totalMarginUsed + unrealized":
                withdrawable + total_margin_used_ms + total_unrealized,
            "M6: spot_usdc alone":
                spot_usdc,
            "M7: totalRawUsd + unrealized":
                total_raw_usd + total_unrealized,
        }
        return {
            "label": label,
            "withdrawable": withdrawable,
            "marginSummary.accountValue": account_value,
            "marginSummary.totalMarginUsed": total_margin_used_ms,
            "marginSummary.totalRawUsd": total_raw_usd,
            "crossMarginSummary.accountValue": float(cms.get("accountValue", 0) or 0),
            "spot_usdc_total": spot_usdc,
            "positions": pos_summary,
            "computed_methods": methods,
            "current_returned_by_get_account_equity_usd": await client.get_account_equity_usd(),
        }

    results.append(await _inspect("master", engine.client))
    for sub in dashboard_store.list_sub_accounts(only_enabled=True):
        sid = int(sub["id"])
        sub_client = engine._get_client_for_sub(sid)
        if sub_client is None or sub_client is engine.client:
            results.append({"label": sub["name"], "sub_account_id": sid,
                             "error": "sub-client unavailable"})
            continue
        r = await _inspect(sub["name"], sub_client)
        r["sub_account_id"] = sid
        results.append(r)
    return {"ok": True, "accounts": results}


@app.get("/admin/check_leverage")
async def admin_check_leverage(
    coin: str = Query("BTC"),
    actor_ip: str = Depends(require_admin),
):
    """For each enabled sub-account, return the CURRENT leverage setting
    on HL for the given coin. Useful when the engine is hitting
    'insufficient margin' errors and you need to verify the leverage
    auto-setter actually took effect.

    Reads from user_state.assetPositions or assetPositionsByCoin
    depending on HL response shape. If no position is open on a coin,
    HL doesn't always expose the resting leverage — in that case we
    show 'unknown (no position open)'."""
    engine = getattr(app.state, "engine", None)
    if engine is None:
        raise HTTPException(503, "engine not initialized")
    coin_u = coin.upper()
    results = []
    # Always check master first
    try:
        master_state = await engine.client.get_raw_user_state()
        lev = _extract_leverage(master_state, coin_u)
        results.append({
            "account": "master", "sub_account_id": None,
            "address": engine.cfg.account_address,
            "leverage": lev,
        })
    except Exception as e:
        results.append({
            "account": "master", "sub_account_id": None,
            "error": f"{type(e).__name__}: {e}",
        })
    # Then each enabled sub
    for sub in dashboard_store.list_sub_accounts(only_enabled=True):
        sid = int(sub["id"])
        try:
            sub_client = engine._get_client_for_sub(sid)
            if sub_client is None or sub_client is engine.client:
                results.append({
                    "account": sub["name"], "sub_account_id": sid,
                    "address": sub["address"],
                    "error": "sub-client unavailable (fell back to master)",
                })
                continue
            state = await sub_client.get_raw_user_state()
            lev = _extract_leverage(state, coin_u)
            results.append({
                "account": sub["name"], "sub_account_id": sid,
                "address": sub["address"],
                "leverage": lev,
            })
        except Exception as e:
            results.append({
                "account": sub["name"], "sub_account_id": sid,
                "address": sub["address"],
                "error": f"{type(e).__name__}: {e}",
            })
    return {"ok": True, "coin": coin_u, "results": results}


def _extract_leverage(user_state: dict, coin: str) -> str:
    """Pull current leverage for `coin` from a user_state response. HL
    only exposes leverage when there's a position open OR via a separate
    endpoint we don't currently call. Return a human-readable string."""
    positions = (user_state or {}).get("assetPositions", [])
    for p in positions:
        pos = p.get("position", {})
        if pos.get("coin", "").upper() == coin:
            lev = pos.get("leverage", {})
            value = lev.get("value")
            mode = lev.get("type", "?")
            if value is not None:
                return f"{value}x {mode}"
    return "unknown (no position open — HL doesn't expose resting leverage)"


@app.get("/admin/recent_engine_errors")
async def admin_recent_engine_errors(
    limit: int = Query(20, ge=1, le=100),
    actor_ip: str = Depends(require_admin),
):
    """Return the last N engine executions that ended in 'error:*' state,
    with FULL details (no truncation). Use when the Recent Alerts
    column shows a cryptic 'error' label and you need to see what
    actually happened — typically HL rejection reasons, sub-account
    routing failures, or unprotected-position cleanup outcomes."""
    import json as _json
    with dashboard_store._conn() as c:
        rows = c.execute(
            "SELECT a.dedup_key, a.ts, a.timeframe, a.channel, a.symbol, "
            "a.side, a.entry, a.sl, a.tp1, a.grade, "
            "es.result, es.details "
            "FROM alerts a "
            "JOIN executed_setups es ON es.alert_dedup_key = a.dedup_key "
            "WHERE es.result LIKE 'error%' "
            "ORDER BY es.ts DESC LIMIT ?",
            [limit],
        ).fetchall()
    out = []
    for r in rows:
        item = dict(r)
        # Parse details JSON for readability
        if item.get("details"):
            try:
                item["details"] = _json.loads(item["details"])
            except Exception:
                pass  # leave as raw string
        # Also pull the matching live_orders row if any — it carries
        # exchange_order_id + error_msg from the engine's perspective
        try:
            with dashboard_store._conn() as c2:
                lo = c2.execute(
                    "SELECT id, status, error_msg, exchange_order_id, "
                    "sub_account_id "
                    "FROM live_orders WHERE alert_dedup_key=? "
                    "ORDER BY id DESC LIMIT 1",
                    [item["dedup_key"]],
                ).fetchone()
                if lo:
                    item["live_order"] = dict(lo)
        except Exception:
            pass
        out.append(item)
    return {"ok": True, "errors": out}


@app.get("/admin/positions")
async def admin_positions(closed_limit: int = Query(20, ge=1, le=200),
                          actor_ip: str = Depends(require_admin)):
    """Live positions view: every order currently 'open' or 'submitted'
    against the exchange, plus the last `closed_limit` resolved orders for
    context. Reads live_orders only — the reconciler keeps those rows
    consistent with the exchange every 30s.

    Auth: X-Admin-Secret header."""
    open_orders = dashboard_store.list_live_orders(only_open=True, limit=200)
    all_recent = dashboard_store.list_live_orders(only_open=False, limit=closed_limit + 200)
    closed_states = ("filled", "closed", "cancelled", "rejected", "error")
    closed = [r for r in all_recent if r.get("status") in closed_states][:closed_limit]
    # Enrich with sub-account names so the dashboard can group / label.
    # Single-pass lookup keyed by sub_account_id — avoids N queries.
    sub_name_by_id: dict[int, str] = {}
    try:
        for s in dashboard_store.list_sub_accounts():
            sub_name_by_id[int(s["id"])] = s.get("name") or f"sub-{s['id']}"
    except Exception:
        log.exception("admin_positions: sub-account name lookup failed")
    def _enrich(rows: list[dict]) -> list[dict]:
        for r in rows:
            sid = r.get("sub_account_id")
            r["sub_account_label"] = (sub_name_by_id.get(int(sid)) if sid is not None
                                        else "master")
        return rows
    return {"ok": True,
            "open": _enrich(open_orders),
            "closed": _enrich(closed),
            "sub_names": sub_name_by_id}


class TestTradeRequest(BaseModel):
    """Payload for POST /admin/test_trade.

    Bypasses the detector + grading and feeds a synthetic FULL_SETUP
    straight into engine.process_setup(). Used for testnet smoke testing
    before any real-money deploy. All risk caps and the kill switch still
    apply — this is not a backdoor around safety, just around grading."""
    symbol: str = "BTC"           # Hyperliquid coin code
    side: str = "LONG"             # LONG | SHORT
    entry: float
    sl: float
    tp1: float
    tp2: float
    tp3: float
    grade: str = "A+"              # any value the engine's allowed_grades accepts
    channel: str = "strict"
    dedup_key: str | None = None   # auto-generated if omitted


class SmokeTestRequest(BaseModel):
    """Payload for POST /admin/smoke_test. Defaults to BTC LONG.

    The endpoint computes safe limit-order params relative to the current
    mark price: entry ~0.2% below mark (so it rests, doesn't fill instantly),
    risk = 0.5% of entry, TPs at 2R/3R/4R. Slippage check passes (~0.4R)
    so the engine won't reject the synthetic alert."""
    symbol: str = "BTC"
    side: str = "LONG"


@app.post("/admin/smoke_test")
async def admin_smoke_test(body: SmokeTestRequest = SmokeTestRequest(),
                            actor_ip: str = Depends(require_admin)):
    """One-tap mainnet smoke test. Picks safe params from the current mark
    price and routes them through engine.process_setup, so the entire
    pipeline (rounding, bracket placement, persistence) is exercised
    against the real exchange.

    Requires engine mode in ('live', 'paper'). Returns the order params
    used and the engine's result so the operator can verify on the HL UI.

    Auth: X-Admin-Secret header. Audited."""
    engine = getattr(app.state, "engine", None)
    if engine is None:
        raise HTTPException(503, "execution engine not initialized")

    mode = dashboard_store.get_engine_mode()["mode"]
    if mode == "off":
        raise HTTPException(
            status_code=400,
            detail="engine is off — flip mode to 'paper' or 'live' first",
        )

    # Get mark from the live client; fall back to a reasonable default for
    # paper-mode smoke testing.
    if mode == "live" and engine.client is not None:
        try:
            mark = await engine.client.get_mark_price(body.symbol)
        except Exception as e:
            raise HTTPException(503, f"could not fetch {body.symbol} mark: {e}")
    else:
        # paper mode fallbacks
        mark = {"BTC": 50_000.0, "ETH": 3_000.0}.get(body.symbol, 1.0)

    # Compute params. Entry is just off the current mark so the limit rests
    # but is close enough that slippage_r ~= 0.4 (below the 0.5R cap).
    is_long = body.side.upper() == "LONG"
    entry = round(mark * (0.998 if is_long else 1.002), 2)
    risk = round(entry * 0.005, 2)  # 0.5% of entry
    if is_long:
        sl = round(entry - risk, 2)
        tp1, tp2, tp3 = round(entry + 2*risk, 2), round(entry + 3*risk, 2), round(entry + 4*risk, 2)
    else:
        sl = round(entry + risk, 2)
        tp1, tp2, tp3 = round(entry - 2*risk, 2), round(entry - 3*risk, 2), round(entry - 4*risk, 2)

    # Smoke tests have to pass the strategy gate like everything else,
    # so auto-pick one of the enabled (TF, channel) pairs from the live
    # config. PREFER strict strategies over loose — even if both are
    # enabled, a smoke test through the strict path is more representative
    # of a real production trade (and CLAUDE.md says never trade loose).
    live_cfg = dashboard_store.get_engine_config()
    enabled = live_cfg.get("allowed_strategies") or []
    if not enabled:
        raise HTTPException(
            status_code=400,
            detail="no strategies enabled — pick at least one (TF, channel) "
                   "in the Strategies & risk panel and Save before smoke testing",
        )
    strict_first = [s for s in enabled if s.endswith(":strict")]
    chosen = strict_first[0] if strict_first else enabled[0]
    smoke_tf, smoke_ch = chosen.split(":", 1)

    import secrets
    dedup_key = f"smoke-{secrets.token_hex(6)}"
    alert = {
        "dedup_key": dedup_key,
        "symbol": body.symbol,
        "side": body.side.upper(),
        "entry": entry, "sl": sl, "tp1": tp1, "tp2": tp2, "tp3": tp3,
        "channel": smoke_ch, "grade": "A+",
        "timeframe": smoke_tf,
    }
    # Persist an alerts row so the foreign key chain (trades -> alerts)
    # holds when the reconciler later writes an engine-auto trade row.
    # ALSO create the journal_entries row via ensure_entry so the trade
    # shows up in the dashboard's Open Positions section (which reads
    # from journal_entries, not live_orders). Engine + journal views
    # then mirror each other.
    try:
        alert_row = {
            "dedup_key": dedup_key,
            "ts": datetime.now(timezone.utc).isoformat(),
            "timeframe": smoke_tf, "channel": smoke_ch,
            "symbol": body.symbol, "side": body.side.upper(),
            "level_name": "smoke_test",
            "entry": entry, "sl": sl, "tp1": tp1, "tp2": tp2, "tp3": tp3,
            "source": "smoke", "gated": 0, "grade": "A+",
        }
        dashboard_store.upsert_alert(alert_row)
        journal_store.ensure_entry(dedup_key, alert_row)
    except Exception as e:
        log.warning("smoke_test: alerts/journal row write failed: %s", e)
    result = await engine.process_setup(alert)
    dashboard_store.log_admin_action(
        "smoke_test", actor_ip,
        details={"dedup_key": dedup_key, "symbol": body.symbol,
                 "side": body.side, "mark": mark, "entry": entry,
                 "sl": sl, "tp1": tp1,
                 "result_status": (getattr(result, "status", None)
                                   or getattr(result, "reason", None)
                                   or "none")},
    )
    return {
        "ok": True,
        "mark": mark,
        "params": {"entry": entry, "sl": sl, "tp1": tp1, "tp2": tp2, "tp3": tp3,
                    "dedup_key": dedup_key, "symbol": body.symbol, "side": body.side},
        "result_type": type(result).__name__ if result is not None else "None",
        "result": (result.__dict__ if hasattr(result, "__dict__") else None),
    }


@app.post("/admin/test_trade")
async def admin_test_trade(body: TestTradeRequest,
                            actor_ip: str = Depends(require_admin)):
    """Inject a synthetic setup into the execution engine. NEVER routes
    through the alert pipeline (no Discord post, no journal write) — just
    drives the engine end-to-end so testnet smoke tests can verify order
    placement without waiting for a real FULL_SETUP.

    Auth: X-Admin-Secret header. Audited as 'test_trade'."""
    engine = getattr(app.state, "engine", None)
    if engine is None:
        raise HTTPException(503, "execution engine not initialized")

    # Auto-pick a strategy (prefer strict). Caller can still override
    # channel via body.channel for negative testing.
    live_cfg = dashboard_store.get_engine_config()
    enabled = live_cfg.get("allowed_strategies") or []
    if not enabled:
        raise HTTPException(status_code=400, detail="no strategies enabled")
    strict_first = [s for s in enabled if s.endswith(":strict")]
    chosen = strict_first[0] if strict_first else enabled[0]
    test_tf, default_ch = chosen.split(":", 1)
    chan = body.channel or default_ch

    import secrets
    dedup_key = body.dedup_key or f"test-{secrets.token_hex(6)}"
    alert = {
        "dedup_key": dedup_key,
        "symbol": body.symbol,
        "side": body.side,
        "entry": body.entry,
        "sl": body.sl,
        "tp1": body.tp1, "tp2": body.tp2, "tp3": body.tp3,
        "channel": chan,
        "grade": body.grade,
        "timeframe": test_tf,
    }
    # Persist alerts row for the trades -> alerts FK chain, AND a
    # journal_entries row so the trade appears in the Open Positions
    # dashboard section.
    try:
        alert_row = {
            "dedup_key": dedup_key,
            "ts": datetime.now(timezone.utc).isoformat(),
            "timeframe": test_tf, "channel": chan,
            "symbol": body.symbol, "side": body.side,
            "level_name": "manual_test",
            "entry": body.entry, "sl": body.sl,
            "tp1": body.tp1, "tp2": body.tp2, "tp3": body.tp3,
            "source": "test", "gated": 0, "grade": body.grade,
        }
        dashboard_store.upsert_alert(alert_row)
        journal_store.ensure_entry(dedup_key, alert_row)
    except Exception as e:
        log.warning("test_trade: alerts/journal row write failed: %s", e)
    result = await engine.process_setup(alert)
    dashboard_store.log_admin_action(
        "test_trade", actor_ip,
        details={"dedup_key": dedup_key, "symbol": body.symbol,
                 "side": body.side, "entry": body.entry,
                 "result": (getattr(result, "status", None)
                            or getattr(result, "reason", None)
                            or "none")},
    )
    return {
        "ok": True,
        "dedup_key": dedup_key,
        "result_type": type(result).__name__ if result is not None else "None",
        "result": (result.__dict__ if hasattr(result, "__dict__") else None),
    }


@app.post("/admin/regrade_alert")
async def admin_regrade_alert(
    dedup_key: str = Query(..., description="Alert dedup_key to re-grade"),
    save: bool = Query(False, description="If true, write the new grade back to the alerts row. Default false — preview only."),
    actor_ip: str = Depends(require_admin),
):
    """Re-run the AI grader on an existing alert without touching
    the engine.

    Use case: an alert was posted with no grade (grader silently
    failed) and you want to know what grade it WOULD have gotten.
    Or you want to A/B test a rubric change against historical
    alerts.

    Flow:
      1. Look up alert in `alerts` table by dedup_key
      2. Re-fetch a fresh chart for the alert's symbol/timeframe
         (charts are stateless — same OHLCV data, same render)
      3. Call grade_setup() with the new chart + reconstructed alert
      4. Return the grade result with full diagnostics
      5. If save=true, write grade fields back to the alerts row
         (grade, grade_confidence, grade_reasoning, grade_strength,
         grade_weakness)

    No engine interaction — purely a grader replay. Safe to call
    repeatedly. Audited via dashboard_store.log_admin_action.

    Auth: X-Admin-Secret header.
    """
    if anthropic_client is None:
        raise HTTPException(503, "Grader unavailable — ANTHROPIC_API_KEY not configured.")
    # Look up alert
    with dashboard_store._conn() as c:
        a = c.execute(
            "SELECT * FROM alerts WHERE dedup_key = ?", [dedup_key]
        ).fetchone()
    if not a:
        raise HTTPException(404, f"No alert with dedup_key={dedup_key}")
    # Reconstruct a TVAlert from the row. The grader prompt cares
    # about symbol/side/level/entry/sl/tp/dev — all on alerts table.
    try:
        alert = TVAlert(
            type="FULL_SETUP",
            symbol=a["symbol"],
            side=a["side"],
            level_name=a["level_name"],
            level=a["level"],
            deviation_pct=a["deviation_pct"],
            sweep_extreme=a["sweep_extreme"],
            entry=a["entry"],
            sl=a["sl"],
            tp1=a["tp1"],
            tp2=a["tp2"],
            tp3=a["tp3"],
            rr=a["rr"],
            time=a["ts"][:19].replace("T", " "),  # back to "YYYY-MM-DD HH:MM:SS"
            fired_at=a["ts"],
        )
    except Exception as e:
        raise HTTPException(
            500,
            f"Failed to reconstruct alert from DB row: {type(e).__name__}: {e}")
    timeframe = a["timeframe"]
    # Re-fetch chart
    try:
        df = await fetch_chart_ohlcv(alert.symbol, timeframe=timeframe, bars=90)
    except Exception as e:
        raise HTTPException(
            502,
            f"Chart OHLCV fetch failed: {type(e).__name__}: {e}")
    if df is None or df.empty:
        raise HTTPException(
            502,
            "Chart OHLCV fetch returned empty — coin/TF may be unsupported.")
    try:
        chart_png, chart_err = _render_chart(df, alert, timeframe)
    except Exception as e:
        raise HTTPException(
            500, f"Chart render raised unexpectedly: {type(e).__name__}: {e}")
    if not chart_png:
        # Surface the actual underlying error so the operator doesn't
        # have to dig through Railway logs to find what broke.
        raise HTTPException(
            500,
            f"Chart render returned no PNG. Reason: {chart_err or 'unknown'}. "
            f"DataFrame shape: {df.shape}, index tz: {df.index.tz}, "
            f"alert: symbol={alert.symbol} side={alert.side} "
            f"level={alert.level} entry={alert.entry} sl={alert.sl} "
            f"tp1={alert.tp1} dev={alert.deviation_pct}")
    # Call grader
    grade = await grade_setup(alert, chart_png, timeframe)
    out: dict[str, Any] = {
        "ok": True,
        "dedup_key": dedup_key,
        "alert": {
            "symbol": a["symbol"], "timeframe": a["timeframe"],
            "channel": a["channel"], "side": a["side"],
            "level_name": a["level_name"], "level": a["level"],
            "deviation_pct": a["deviation_pct"],
            "entry": a["entry"], "sl": a["sl"],
            "tp1": a["tp1"], "tp2": a["tp2"], "tp3": a["tp3"],
            "fired_at": a["ts"],
        },
        "original_grade": {
            "grade": a["grade"],
            "confidence": a["grade_confidence"],
            "reasoning": a["grade_reasoning"],
        },
        "regrade_result": grade,
        "regrade_success": grade is not None,
    }
    if save and grade is not None:
        try:
            with dashboard_store._conn() as c:
                c.execute(
                    "UPDATE alerts SET grade=?, grade_confidence=?, "
                    "  grade_reasoning=?, grade_strength=?, grade_weakness=? "
                    "WHERE dedup_key=?",
                    [grade.get("grade"),
                     grade.get("confidence"),
                     grade.get("reasoning"),
                     grade.get("key_strength"),
                     grade.get("key_weakness"),
                     dedup_key])
            out["saved"] = True
        except Exception as e:
            log.exception("regrade_alert: save failed for %s", dedup_key)
            out["saved"] = False
            out["save_error"] = f"{type(e).__name__}: {e}"
    else:
        out["saved"] = False
    dashboard_store.log_admin_action(
        "regrade_alert", actor_ip,
        details={"dedup_key": dedup_key,
                 "save": save,
                 "regrade_success": grade is not None,
                 "new_grade": grade.get("grade") if grade else None,
                 "original_grade": a["grade"]},
    )
    return out


@app.post("/admin/refire_alert")
async def admin_refire_alert(
    dedup_key: str = Query(..., description="Alert dedup_key to re-fire"),
    dry_run: bool = Query(True),
    max_age_hours: float = Query(
        4.0, ge=0.1, le=72.0,
        description="Maximum alert age in hours. Methodology setups "
                    "are time-sensitive; default 4h matches the typical "
                    "session window. Anything older almost certainly has "
                    "stale FVG entry vs current price."),
    skip_entry_check: bool = Query(
        False,
        description="Bypass the entry_unreachable check. Use only when "
                    "you're knowingly placing a limit further from the "
                    "FVG than MAX_ENTRY_DIST_R allows."),
    actor_ip: str = Depends(require_admin),
):
    """Manually re-fire an existing alert through the engine.

    Use case: a phantom-close cancelled a still-actionable alert
    that fired recently (e.g., 30 min ago) and you want to place a
    new order against the same setup without waiting for the
    detector to re-detect (which it won't if the bar pattern has
    already played past the FVG bar window).

    Flow:
      1. Look up the alert in `alerts` table by dedup_key
      2. Validate: strict channel, age within max_age_hours, no
         currently-active live_orders row, live price within
         MAX_ENTRY_DIST_R of FVG entry (unless skip_entry_check)
      3. On apply:
         a. DELETE the executed_setups row (frees idempotency block)
         b. Re-open journal_entries if closed (clear closed_at,
            result, r_realized, close_price, net_pnl_usd)
         c. Call engine.process_setup() with the alert data
         d. Engine applies all standard gates (allowed_side,
            allowed_grades, strategy allowlist, daily caps,
            sub-routing, equity floors) — re-fire ONLY bypasses
            the dedup guard, not the methodology gates

    A rejection at any engine gate (e.g. allowed_side mismatch,
    daily cap hit) returns the rejection reason — the operator
    sees exactly why the engine refused.

    Idempotent on dedup_key. Audited.
    """
    engine = getattr(app.state, "engine", None)
    if engine is None:
        raise HTTPException(503, "execution engine not initialized")

    # 1. Look up alert
    with dashboard_store._conn() as c:
        alert_row = c.execute(
            "SELECT dedup_key, ts, timeframe, channel, symbol, side, "
            "       level_name, level, entry, sl, tp1, tp2, tp3, rr, "
            "       deviation_pct, grade, grade_confidence, source "
            "FROM alerts WHERE dedup_key = ?",
            [dedup_key]).fetchone()
    if not alert_row:
        raise HTTPException(404, f"alert {dedup_key} not found")
    alert_dict = dict(alert_row)

    # 2. Channel gate — re-fire is strict-only per CLAUDE.md's
    # dual-channel discipline rule (loose is research-only,
    # never trade).
    if alert_dict.get("channel") != "strict":
        raise HTTPException(
            400,
            f"refuse to re-fire {alert_dict.get('channel')} channel "
            "alert — loose is research-only by methodology")

    # 3. Age check
    try:
        alert_ts = datetime.fromisoformat(
            str(alert_dict["ts"]).replace("Z", "+00:00"))
        age_hours = (
            (datetime.now(timezone.utc) - alert_ts).total_seconds() / 3600.0)
    except Exception:
        raise HTTPException(400, "alert has invalid ts")
    if age_hours > max_age_hours:
        raise HTTPException(
            400,
            f"alert is {age_hours:.1f}h old (> max {max_age_hours}h). "
            "Methodology setups are time-sensitive — older alerts have "
            "stale FVG entries. Raise max_age_hours explicitly to "
            "override.")

    # 4. Active-position check — refuse if there's an active live_orders
    # row already (avoid duplicate orders for the same alert)
    with dashboard_store._conn() as c:
        active = c.execute(
            "SELECT id, status FROM live_orders "
            "WHERE alert_dedup_key = ? "
            "  AND status IN ('submitted', 'open', 'filled') "
            "ORDER BY id DESC LIMIT 1",
            [dedup_key]).fetchone()
    if active:
        raise HTTPException(
            409,
            f"alert already has an active live_orders row "
            f"(id={dict(active)['id']}, status={dict(active)['status']}). "
            "Close or cancel it before re-firing.")

    # 4b. HL-position safety check — refuse if ANY sub-account has an
    # open HL position on the same coin+side. Engine's _pick_sub_account
    # only checks LOCAL live_orders state; if a position exists on HL
    # but no live_orders row reflects it (e.g. after Close Ghosts
    # cancelled the row but HL still has the position), the picker
    # treats the sub as free and the new order NETS with the existing
    # position on HL — doubling the size. Refuse to refire when HL is
    # in this state; the operator must reconcile first.
    alert_coin = (alert_dict.get("symbol") or "").replace("USDT", "")
    alert_side = (alert_dict.get("side") or "").upper()
    hl_position_conflict = None
    try:
        clients = await _fetch_engine_clients(engine)
    except Exception:
        clients = {}
        log.exception("refire: _fetch_engine_clients failed")
    if clients and alert_coin and alert_side in ("LONG", "SHORT"):
        async def _check(sid, c):
            try:
                positions = await c.list_open_positions()
                return sid, positions or [], None
            except Exception as e:
                return sid, [], f"{type(e).__name__}: {e}"
        try:
            results = await asyncio.wait_for(
                asyncio.gather(*(_check(sid, c) for sid, c in clients.items())),
                timeout=5.0)
        except asyncio.TimeoutError:
            log.warning("refire: HL position check timed out")
            results = []
        for sid, positions, err in results:
            if err:
                continue
            for pos in positions:
                pos_coin = str(pos.get("coin", "")).upper()
                try:
                    szi = float(pos.get("szi", 0) or 0)
                except (TypeError, ValueError):
                    szi = 0.0
                if pos_coin != alert_coin.upper() or szi == 0:
                    continue
                pos_side = "LONG" if szi > 0 else "SHORT"
                if pos_side == alert_side:
                    hl_position_conflict = {
                        "sub_account_id": sid,
                        "coin": pos_coin,
                        "side": pos_side,
                        "szi": szi,
                    }
                    break
            if hl_position_conflict:
                break
    if hl_position_conflict:
        raise HTTPException(
            409,
            f"HL still has a {hl_position_conflict['side']} "
            f"{hl_position_conflict['coin']} position "
            f"(szi={hl_position_conflict['szi']}) on sub="
            f"{hl_position_conflict['sub_account_id']}. Re-firing would "
            "ROUTE TO A FREE SUB but the new order could net with the "
            "existing position on HL (same coin/side aggregates). "
            "Close the existing HL position first OR re-link it to a "
            "tracked live_orders row via /admin/import_hl_positions, "
            "then retry.")

    # 5. Entry reachability check (mirrors process_alert's logic)
    entry_dist_pct = None
    entry_dist_r = None
    live_price = None
    if not skip_entry_check and alert_dict.get("entry"):
        try:
            live_price = await fetch_live_price(alert_dict["symbol"])
        except Exception:
            live_price = None
        if live_price and alert_dict.get("sl"):
            entry_f = float(alert_dict["entry"])
            sl_f = float(alert_dict["sl"])
            entry_dist = abs(entry_f - live_price)
            entry_dist_pct = entry_dist / entry_f * 100.0
            risk = abs(entry_f - sl_f)
            if risk > 0:
                entry_dist_r = entry_dist / risk
                live_cfg_check = dashboard_store.get_engine_config()
                cfg_dist_r = live_cfg_check.get("max_entry_dist_r")
                effective_dist_r = (float(cfg_dist_r)
                                     if cfg_dist_r is not None
                                     else MAX_ENTRY_DIST_R)
                if entry_dist_r > effective_dist_r:
                    raise HTTPException(
                        400,
                        f"entry_unreachable: live {live_price:g} is "
                        f"{entry_dist_pct:.2f}% ({entry_dist_r:.2f}R) "
                        f"from FVG entry {entry_f:g} — exceeds "
                        f"max_entry_dist_r={effective_dist_r}. "
                        "Pass skip_entry_check=true to override.")

    preview = {
        "dedup_key": dedup_key,
        "symbol": alert_dict["symbol"],
        "side": alert_dict["side"],
        "timeframe": alert_dict["timeframe"],
        "grade": alert_dict.get("grade"),
        "alert_ts": alert_dict["ts"],
        "age_hours": round(age_hours, 2),
        "entry": alert_dict["entry"],
        "sl": alert_dict["sl"],
        "tp1": alert_dict["tp1"],
        "tp2": alert_dict["tp2"],
        "tp3": alert_dict["tp3"],
        "live_price": live_price,
        "entry_dist_pct": round(entry_dist_pct, 3) if entry_dist_pct is not None else None,
        "entry_dist_r": round(entry_dist_r, 3) if entry_dist_r is not None else None,
    }

    if dry_run:
        return {
            "ok": True, "dry_run": True,
            "would_refire": preview,
            "hint": "Re-run with dry_run=false to actually place the order.",
        }

    # 6. Clear executed_setups (free idempotency) so engine can place anew
    try:
        with dashboard_store._conn() as c:
            c.execute(
                "DELETE FROM executed_setups WHERE alert_dedup_key = ?",
                [dedup_key])
    except Exception as e:
        log.exception("refire: executed_setups delete failed")
        raise HTTPException(500, f"failed to clear idempotency row: {e}")

    # 7. Re-open journal_entries if closed
    try:
        now_iso = datetime.now(timezone.utc).isoformat()
        with journal_store._conn() as jc:
            jc.execute(
                "UPDATE journal_entries "
                "SET closed_at=NULL, result='Pending', r_realized=NULL, "
                "    close_price=NULL, net_pnl_usd=NULL, updated_at=? "
                "WHERE alert_dedup_key=?",
                [now_iso, dedup_key])
    except Exception:
        log.exception("refire: journal reopen failed")
        # Non-fatal — engine.process_setup will create entries as needed

    # 8. Build alert dict for engine.process_setup
    engine_alert = {
        "dedup_key": dedup_key,
        "symbol": alert_dict["symbol"],
        "side": alert_dict["side"],
        "entry": alert_dict["entry"],
        "sl": alert_dict["sl"],
        "tp1": alert_dict["tp1"],
        "tp2": alert_dict["tp2"],
        "tp3": alert_dict["tp3"],
        "channel": alert_dict["channel"],
        "grade": alert_dict.get("grade"),
        "timeframe": alert_dict["timeframe"],
        "level_name": alert_dict.get("level_name"),
        "rr": alert_dict.get("rr"),
    }

    # 9. Fire it through the engine
    try:
        result = await engine.process_setup(engine_alert)
    except Exception as e:
        log.exception("refire: engine.process_setup raised")
        raise HTTPException(500, f"engine raised: {type(e).__name__}: {e}")

    dashboard_store.log_admin_action(
        "refire_alert", actor_ip,
        details={
            "dedup_key": dedup_key,
            "age_hours": preview["age_hours"],
            "entry_dist_r": preview["entry_dist_r"],
            "skip_entry_check": skip_entry_check,
            "result": (getattr(result, "status", None)
                       or getattr(result, "reason", None)
                       or "none"),
        },
    )

    return {
        "ok": True, "dry_run": False,
        "refired": preview,
        "result_type": type(result).__name__ if result is not None else "None",
        "result": (result.__dict__ if hasattr(result, "__dict__") else None),
        "hint": "Check Open Positions in 10-30s for the new pending limit. "
                "If result is None, engine refused at a gate — check "
                "engine config (allowed_side, allowed_grades, daily cap).",
    }


@app.post("/tv")
async def receive_tv(
    req: Request,
    secret: str = Query(...),
    channel: Channel = Query("strict"),
    timeframe: str = Query("5m"),
):
    """Legacy TradingView webhook endpoint. Kept for manual curl testing.
    Now accepts ?timeframe= so you can inject test alerts for any TF."""
    if secret != TV_SECRET:
        raise HTTPException(status_code=401, detail="bad secret")

    raw = await req.body()
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        data = {"type": "raw", "_raw": raw.decode("utf-8", errors="replace"),
                "time": datetime.now(timezone.utc).isoformat()}

    try:
        alert = TVAlert(**data)
    except Exception as e:
        log.warning("Parse failed [%s/%s]: %s", timeframe, channel, e)
        st = state_for(timeframe, channel); st.maybe_roll()
        log_path = LOG_DIR / f"{st.date.isoformat()}.jsonl"
        with log_path.open("a") as f:
            f.write(json.dumps({
                "ts": datetime.now(timezone.utc).isoformat(),
                "timeframe": timeframe, "channel": channel,
                "data": data, "parse_error": str(e),
            }) + "\n")
        return {"ok": True, "parsed": False, "timeframe": timeframe, "channel": channel}

    return await process_alert(alert, timeframe, channel, source="tv")


@app.get("/debug/scan")
async def debug_scan(
    secret: str = Query(...),
    symbol: str = Query("BTC", description="Hyperliquid coin: BTC or ETH"),
    timeframe: str = Query("5m"),
    channel: Channel = Query("loose"),
    bars: int = Query(720, ge=20, le=2000),
):
    """Run the detector against the last `bars` candles at `timeframe` and
    return every FULL_SETUP it finds, without dedup or firing to Discord."""
    if secret != TV_SECRET:
        raise HTTPException(status_code=401, detail="bad secret")
    if symbol not in COINS:
        raise HTTPException(status_code=400, detail=f"symbol must be one of {list(COINS)}")
    if timeframe not in TIMEFRAMES:
        raise HTTPException(status_code=400, detail=f"timeframe must be one of {TIMEFRAMES}")

    cfg = get_config(timeframe, channel)
    symbol_out = COINS[symbol]

    df = await fetch_candles(symbol, interval=timeframe, bars=bars)
    if df is None or df.empty:
        return {"ok": False, "error": "no candles returned", "events": []}

    events = detect_setups(df, cfg, symbol_out)
    return {
        "ok": True,
        "symbol": symbol,
        "timeframe": timeframe,
        "channel": channel,
        "bars_scanned": len(df),
        "first_bar": df.index[0].isoformat(),
        "last_bar": df.index[-1].isoformat(),
        "event_count": len(events),
        "events": [
            {
                "time": ev.time, "side": ev.side, "level_name": ev.level_name,
                "level": ev.level, "deviation_pct": ev.deviation_pct,
                "sweep_extreme": ev.sweep_extreme,
                "fvg_top": ev.fvg_top, "fvg_bot": ev.fvg_bot,
                "entry": ev.entry, "sl": ev.sl,
                "tp1": ev.tp1, "tp2": ev.tp2, "tp3": ev.tp3,
            }
            for ev in events
        ],
    }
