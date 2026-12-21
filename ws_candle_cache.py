"""
Hyperliquid WebSocket candle cache — keeps an in-memory rolling window of OHLCV
bars per (symbol, interval) and dispatches "bar closed" events to subscribed
listeners as soon as they arrive over the wire.

Design
======
Single persistent connection to wss://api.hyperliquid.xyz/ws. On connect we
subscribe to every (symbol, interval) pair we care about. Hyperliquid streams
both in-progress updates (same open-time `t`, evolving OHLC) and the final
close. We detect a bar close by watching for a NEW open-time arriving — the
previous bar's last-seen state is then frozen and "closed" listeners fire.

REST backfill seeds each cache from `fetch_candles` on startup, so the
detector has the 720-bar / 12-hour history it needs before WS events start
arriving. After that, the cache is maintained entirely by the WS stream.

Reconnect: simple exponential backoff (1s → 30s cap), full re-subscribe on
each successful reconnect. No partial-subscription state; the channel set is
fixed at construction time.

This module does NOT replace `fetch_candles`. The on-demand REST path stays
intact for `/debug/scan`, the safety-net background poll, and any code path
that wants a forced fresh fetch.
"""
from __future__ import annotations

import asyncio
import json
import logging
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Optional

import pandas as pd

try:
    import websockets
    from websockets.exceptions import ConnectionClosed, WebSocketException
    _HAS_WS = True
except ImportError:
    _HAS_WS = False

log = logging.getLogger("ws_candle_cache")

HYPERLIQUID_WS_URL = "wss://api.hyperliquid.xyz/ws"

# Bar duration per Hyperliquid interval string, in seconds. Used by the
# get_candles() staleness guard.
_INTERVAL_SECONDS: dict[str, int] = {
    "1m": 60, "5m": 300, "15m": 900, "30m": 1800,
    "1h": 3600, "4h": 14400, "1d": 86400,
}

# Type alias for the listener signature. Listener receives the (symbol,
# interval) it was registered for plus a DataFrame of the closed-bar
# history (most recent bar at the bottom, in-progress bar EXCLUDED).
CloseListener = Callable[[str, str, pd.DataFrame], Awaitable[None]]


@dataclass
class _Bar:
    """Compact bar representation; lighter than carrying full pandas rows in
    a deque. Converted to DataFrame on demand."""
    t: int      # open time in ms
    o: float
    h: float
    l: float
    c: float
    v: float


class WSCandleCache:
    """Maintains rolling OHLCV cache per (symbol, interval) via Hyperliquid WS.

    Lifecycle:
        cache = WSCandleCache(symbols=["BTC", "ETH"], intervals=["1m", "15m"])
        await cache.backfill(fetch_fn)           # seed from REST
        cache.subscribe("BTC", "1m", on_close)   # register listener
        await cache.run()                         # blocks forever, supervises WS
    """

    def __init__(self, symbols: list[str], intervals: list[str], max_bars: int = 720
                 ) -> None:
        self.symbols = list(symbols)
        self.intervals = list(intervals)
        self.max_bars = max_bars
        # Per-channel rolling deque. Last entry is the in-progress bar.
        self._bars: dict[tuple[str, str], deque[_Bar]] = {
            (s, i): deque(maxlen=max_bars) for s in self.symbols for i in self.intervals
        }
        # Last open-time we processed per channel — used to detect bar rollover.
        self._last_open: dict[tuple[str, str], int] = {}
        self._listeners: dict[tuple[str, str], list[CloseListener]] = defaultdict(list)
        # Connection state
        self._connected = False
        self._last_message_at: float | None = None
        self._reconnect_count = 0
        self._message_count = 0
        self._ws_supported = _HAS_WS
        self._main_loop: asyncio.AbstractEventLoop | None = None

    # ---- public API ----
    def subscribe(self, symbol: str, interval: str, listener: CloseListener) -> None:
        key = (symbol, interval)
        if key not in self._bars:
            raise ValueError(f"Channel {symbol}/{interval} not registered at construction")
        self._listeners[key].append(listener)

    def get_candles(self, symbol: str, interval: str, drop_in_progress: bool = True
                     ) -> pd.DataFrame | None:
        """Return the cached bars as a DataFrame (same shape as fetch_candles).

        By default drops the last (in-progress) bar to match fetch_candles
        semantics — REST already drops it because the request omits the
        partial bar at endTime. WS streams it live.
        """
        key = (symbol, interval)
        bars = self._bars.get(key)
        if not bars:
            return None
        # Staleness guard. If the WS feed stalls (disconnect with slow
        # reconnect, or a zombie "connected but silent" socket), self._bars
        # keeps its last-known bars forever. detector.poll_once() only falls
        # back to REST when this returns None/empty — so a non-empty stale
        # cache silently freezes detection and stops ALL alerts. When the
        # newest bar is older than ~2 intervals, report the cache as
        # unavailable so the caller fetches fresh REST candles instead.
        isec = _INTERVAL_SECONDS.get(interval)
        if isec is not None:
            age = datetime.now(timezone.utc).timestamp() - bars[-1].t / 1000.0
            if age > 2 * isec + 30:
                log.warning("WS cache stale for %s/%s — newest bar %.0fs old "
                            "(>%ds); signalling REST fallback",
                            symbol, interval, age, 2 * isec + 30)
                return None
        rows = list(bars)
        if drop_in_progress and len(rows) > 1:
            rows = rows[:-1]
        if not rows:
            return None
        return _bars_to_df(rows)

    def status(self) -> dict[str, Any]:
        """Public status block. Includes per-channel latest bar so you can
        spot-check the cache against Hyperliquid's UI: latest_close should
        match the live price within a tick or two; age_seconds shows how
        stale the most-recent in-progress bar is."""
        now_ts = datetime.now(timezone.utc).timestamp()
        latest_bars: dict[str, dict[str, Any]] = {}
        for (s, i), d in self._bars.items():
            if not d:
                latest_bars[f"{s}/{i}"] = {"empty": True}
                continue
            last = d[-1]
            bar_ts_sec = last.t / 1000.0
            latest_bars[f"{s}/{i}"] = {
                "open_time_utc": datetime.fromtimestamp(bar_ts_sec, tz=timezone.utc).isoformat(),
                "open":  last.o,
                "high":  last.h,
                "low":   last.l,
                "close": last.c,
                "age_seconds": round(now_ts - bar_ts_sec, 1),
            }
        return {
            "ws_supported": self._ws_supported,
            "connected": self._connected,
            "reconnect_count": self._reconnect_count,
            "message_count": self._message_count,
            "last_message_at": self._last_message_at,
            "channels": [f"{s}/{i}" for s, i in self._bars.keys()],
            "channel_depths": {f"{s}/{i}": len(d) for (s, i), d in self._bars.items()},
            "latest_bars": latest_bars,
        }

    async def backfill(self, fetch_fn: Callable[[str, str, int], Awaitable[pd.DataFrame | None]]
                        ) -> None:
        """Seed every channel with REST data. fetch_fn is detector.fetch_candles
        (passed in to avoid an import cycle).
        """
        log.info("Backfilling %d channels via REST...", len(self._bars))
        ok = 0
        for (sym, iv) in list(self._bars.keys()):
            try:
                df = await fetch_fn(sym, iv, self.max_bars)
                if df is None or df.empty:
                    log.warning("Backfill: empty result for %s/%s", sym, iv)
                    continue
                for ts, row in df.iterrows():
                    bar = _Bar(
                        t=int(ts.timestamp() * 1000),
                        o=float(row["open"]), h=float(row["high"]),
                        l=float(row["low"]), c=float(row["close"]),
                        v=float(row["volume"]),
                    )
                    self._bars[(sym, iv)].append(bar)
                if self._bars[(sym, iv)]:
                    self._last_open[(sym, iv)] = self._bars[(sym, iv)][-1].t
                ok += 1
            except Exception as e:
                log.exception("Backfill failed for %s/%s: %s", sym, iv, e)
        log.info("Backfill complete: %d/%d channels seeded", ok, len(self._bars))

    async def run(self) -> None:
        """Main supervisor loop — connects, subscribes, processes, reconnects."""
        if not self._ws_supported:
            log.warning("websockets library not installed — cache will stay empty after backfill")
            return
        self._main_loop = asyncio.get_running_loop()
        backoff = 1.0
        while True:
            try:
                log.info("WS connecting to %s ...", HYPERLIQUID_WS_URL)
                async with websockets.connect(
                    HYPERLIQUID_WS_URL,
                    ping_interval=20,
                    ping_timeout=10,
                    close_timeout=5,
                    max_size=2**20,
                ) as ws:
                    self._connected = True
                    self._reconnect_count += 1
                    backoff = 1.0  # reset after successful connect
                    log.info("WS connected; subscribing to %d channels", len(self._bars))
                    for (sym, iv) in self._bars.keys():
                        sub_msg = {
                            "method": "subscribe",
                            "subscription": {"type": "candle", "coin": sym, "interval": iv},
                        }
                        await ws.send(json.dumps(sub_msg))
                    log.info("WS subscriptions sent; entering receive loop")
                    async for raw in ws:
                        await self._handle_message(raw)
            except (ConnectionClosed, WebSocketException, OSError) as e:
                log.warning("WS connection error: %s (%s) — reconnecting in %.1fs",
                            type(e).__name__, e, backoff)
            except asyncio.CancelledError:
                log.info("WS supervisor cancelled — closing cleanly")
                raise
            except Exception as e:
                log.exception("WS supervisor unexpected error: %s — reconnecting in %.1fs",
                              e, backoff)
            finally:
                self._connected = False
            try:
                await asyncio.sleep(backoff)
            except asyncio.CancelledError:
                raise
            backoff = min(backoff * 2, 30.0)

    # ---- internals ----
    async def _handle_message(self, raw: Any) -> None:
        try:
            msg = json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            return
        self._message_count += 1
        self._last_message_at = datetime.now(timezone.utc).timestamp()
        # Hyperliquid sends subscriptionResponse on connect — ignore.
        channel = msg.get("channel")
        if channel != "candle":
            return
        d = msg.get("data") or {}
        sym = d.get("s")
        iv = d.get("i")
        key = (sym, iv)
        if key not in self._bars:
            return
        try:
            new_bar = _Bar(
                t=int(d["t"]),
                o=float(d["o"]), h=float(d["h"]),
                l=float(d["l"]), c=float(d["c"]),
                v=float(d.get("v", 0) or 0),
            )
        except (KeyError, TypeError, ValueError) as e:
            log.debug("Skipping malformed candle message: %s (%s)", e, d)
            return

        bars = self._bars[key]
        last_open = self._last_open.get(key)

        if last_open is None:
            # First message ever for this channel (no backfill happened or it
            # was empty). Just seed.
            bars.append(new_bar)
            self._last_open[key] = new_bar.t
            return

        if new_bar.t > last_open:
            # NEW bar arriving — previous bar is closed. Replace last in-cache
            # (which was the in-progress copy) with new in-progress, and fire
            # listeners with the bar we just finalized.
            # The previously-in-progress bar (bars[-1]) is now the closed bar.
            # Append the new in-progress bar.
            bars.append(new_bar)
            self._last_open[key] = new_bar.t
            # Fire listeners with the closed-bar DataFrame (excludes the new
            # in-progress bar we just appended).
            await self._dispatch_close(key)
        elif new_bar.t == last_open:
            # Update to current in-progress bar — replace last entry in place.
            if bars:
                bars[-1] = new_bar
        # else: out-of-order or replay — ignore.

    async def _dispatch_close(self, key: tuple[str, str]) -> None:
        listeners = self._listeners.get(key, [])
        if not listeners:
            return
        df = self.get_candles(*key, drop_in_progress=True)
        if df is None or df.empty:
            return
        sym, iv = key
        for listener in listeners:
            try:
                await listener(sym, iv, df)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.exception("Listener for %s/%s raised: %s", sym, iv, e)


def _bars_to_df(bars: list[_Bar]) -> pd.DataFrame:
    """Convert a list of _Bar to the same DataFrame shape fetch_candles returns."""
    if not bars:
        return pd.DataFrame()
    df = pd.DataFrame({
        "open":   [b.o for b in bars],
        "high":   [b.h for b in bars],
        "low":    [b.l for b in bars],
        "close":  [b.c for b in bars],
        "volume": [b.v for b in bars],
    }, index=pd.to_datetime([b.t for b in bars], unit="ms", utc=True))
    df.index.name = "time"
    return df
