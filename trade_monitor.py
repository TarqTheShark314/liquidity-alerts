"""
TradeMonitor — auto-closes journal entries by watching live prices.

Subscribes to 1m WS candles for every monitored symbol (regardless of the
alert's own TF — a 1h trade still gets minute-resolution outcome detection).
On every 1m bar close, scans open trades for that symbol and compares the
bar's high/low to each trade's SL / TP1 / TP2 / TP3 levels.

Runner close semantics (two-stage, partial at TP1)
==================================================
Stage 1 — full position, original SL:
    SL touched   → "SL hit", -1.0R, closed.
    TP1 touched  → bank 50% at TP1; trade becomes a runner with SL moved to
                   breakeven. NOT closed — it keeps being evaluated.
Stage 2 — runner (remaining 50%, SL at breakeven):
    BE touched   → "TP1 → BE",       1.0R, closed.
    TP2 touched  → "TP1 → TP2",      2.5R, closed.
    TP3 touched  → "TP1 → TP3",      3.0R, closed.
Final r_realized is blended: 0.5*R(TP1) + 0.5*R(runner exit), computed from
the actual level prices. A single bar that runs straight past TP2/TP3
resolves both halves at once.

Same-bar conflict: conservative — the protective stop (SL in stage 1, BE in
stage 2) wins a tie. Never claims a win that may not have happened.

Time-out:
    Open longer than MAX_HOLD_HOURS[timeframe] without resolving → closed
    from the timeout bar's close. In stage 2 the runner half is floored at
    0R (its stop is at breakeven).

Restart resilience
==================
Open trades persist in SQLite (journal_entries with closed_at IS NULL).
On startup, monitor loads all open trades; subsequent 1m closes process
them just like fresh ones. Nothing is held in-memory across restarts.
"""
from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import pandas as pd

log = logging.getLogger("trade_monitor")

# Per-TF max hold (hours) — should mirror journal.MAX_HOLD_HOURS. Duplicated
# here so this module doesn't import journal (one-way dep: monitor uses the
# JournalStore via constructor injection, not via module import).
DEFAULT_MAX_HOLD_HOURS: dict[str, float] = {
    "1m": 1.0, "5m": 3.0, "15m": 6.0, "30m": 12.0, "1h": 24.0, "4h": 96.0, "1d": 168.0,
}


# Marker stored in `result` while a trade is a live runner (mirrors
# journal.RUNNER_RESULT — duplicated to keep this module import-free of journal).
RUNNER_RESULT = "TP1 partial (runner)"


@dataclass
class _Outcome:
    """Result of evaluating a single trade against a single 1m bar.

    partial=True signals that TP1's 50% has just filled — the monitor records
    the partial and the trade continues as a runner (it is NOT closed)."""
    result: str
    r_realized: float
    close_price: float
    partial: bool = False


class TradeMonitor:
    """Subscribes to 1m WS bars, auto-closes open trades on level hits.

    Construct, then call attach(cache) AFTER the cache is built but BEFORE
    cache.run() starts — attach registers listeners. The monitor has no own
    background task; it's purely event-driven by cache close events.
    """

    def __init__(self, store: Any,
                  max_hold_hours: dict[str, float] | None = None,
                  symbols: list[str] | None = None,
                  monitor_interval: str = "1m") -> None:
        self.store = store
        self.max_hold_hours = max_hold_hours or DEFAULT_MAX_HOLD_HOURS
        self.symbols = symbols or ["BTC", "ETH"]
        self.monitor_interval = monitor_interval
        # Stats
        self.bars_processed = 0
        self.trades_closed = 0
        self.last_close_ts: str | None = None
        self.last_error: str | None = None

    def attach(self, cache: Any) -> None:
        """Register the close listener on the WS cache for each monitored symbol."""
        for sym in self.symbols:
            cache.subscribe(sym, self.monitor_interval, self._on_bar_close)
        log.info("TradeMonitor attached: watching %d symbols × %s closes",
                 len(self.symbols), self.monitor_interval)

    async def _on_bar_close(self, symbol: str, interval: str, df: pd.DataFrame) -> None:
        """Called by WSCandleCache when a 1m bar closes for `symbol`."""
        self.bars_processed += 1
        try:
            await self.evaluate_bar(symbol, df)
            self.last_error = None
        except Exception as e:
            self.last_error = f"{type(e).__name__}: {e}"
            log.exception("Monitor evaluation failed for %s: %s", symbol, e)

    async def evaluate_bar(self, symbol: str, df: pd.DataFrame) -> None:
        """Run outcome evaluation for every open trade on `symbol` against the
        most recent closed bar in `df`. Exposed (not _ prefixed) for tests."""
        if df is None or df.empty:
            return
        last_bar = df.iloc[-1]
        bar_high = float(last_bar["high"])
        bar_low = float(last_bar["low"])
        bar_close = float(last_bar["close"])
        bar_ts = df.index[-1].to_pydatetime() if hasattr(df.index[-1], "to_pydatetime") else df.index[-1]
        if bar_ts.tzinfo is None:
            bar_ts = bar_ts.replace(tzinfo=timezone.utc)
        self.last_close_ts = bar_ts.isoformat()

        # Pull open trades for this symbol — re-fetched on every bar so we
        # automatically pick up newly-opened trades without explicit signaling.
        all_open = self.store.list_open_trades()
        symbol_open = [t for t in all_open
                       if (t.get("symbol") or "").upper().startswith(symbol.upper())]
        if not symbol_open:
            return

        now = datetime.now(timezone.utc)
        for trade in symbol_open:
            outcome = self._evaluate_trade(trade, bar_high, bar_low, bar_close, now)
            if outcome is None:
                continue
            if outcome.partial:
                # TP1's 50% filled — bank the partial, trade runs on (SL→BE).
                if self.store.mark_tp1_partial(trade["alert_dedup_key"]):
                    log.info("TP1 partial — %s/%s %s is now a runner (SL→BE)",
                             trade.get("symbol"), trade.get("timeframe"), trade.get("side"))
                continue
            # TradeMonitor doesn't have direct access to filled qty (it
            # operates on candle-touch, not actual fills). size_usd is
            # left None — analytics fall back to entry × qty from alert
            # if needed. sub_account_id likewise unknown at this layer.
            ok = self.store.close_trade(
                dedup_key=trade["alert_dedup_key"],
                result=outcome.result,
                r_realized=round(outcome.r_realized, 4),  # Standard 4-decimal
                close_price=outcome.close_price,
                close_ts=bar_ts,
                result_source="monitor",
            )
            if ok:
                self.trades_closed += 1
                log.info(
                    "Auto-closed %s/%s/%s %s @ level=%s: %s, r=%+.2fR, close_price=%.2f",
                    trade.get("symbol"), trade.get("timeframe"),
                    trade.get("channel"), trade.get("side"),
                    trade.get("level_name"), outcome.result,
                    outcome.r_realized, outcome.close_price,
                )

        # Shadow trades — Fail-graded setups paper-tracked to show how they
        # would have performed. Same evaluation, separate table; never touches
        # real stats. Wrapped so a shadow failure can't break real monitoring.
        try:
            shadow_open = [t for t in self.store.list_open_shadow_trades()
                           if (t.get("symbol") or "").upper().startswith(symbol.upper())]
            for trade in shadow_open:
                outcome = self._evaluate_trade(trade, bar_high, bar_low, bar_close, now)
                if outcome is None:
                    continue
                if outcome.partial:
                    self.store.mark_shadow_tp1_partial(trade["alert_dedup_key"])
                    continue
                self.store.close_shadow_trade(
                    dedup_key=trade["alert_dedup_key"],
                    result=outcome.result,
                    r_realized=outcome.r_realized,
                    close_price=outcome.close_price,
                    close_ts=bar_ts,
                )
        except Exception as e:
            log.warning("shadow-trade evaluation failed for %s: %s", symbol, e)

        # TV trades — legacy TradingView /tv feed, paper-tracked for the
        # TV-vs-detector comparison. Same evaluation, separate table.
        try:
            tv_open = [t for t in self.store.list_open_tv_trades()
                       if (t.get("symbol") or "").upper().startswith(symbol.upper())]
            for trade in tv_open:
                outcome = self._evaluate_trade(trade, bar_high, bar_low, bar_close, now)
                if outcome is None:
                    continue
                if outcome.partial:
                    self.store.mark_tv_tp1_partial(trade["alert_dedup_key"])
                    continue
                self.store.close_tv_trade(
                    dedup_key=trade["alert_dedup_key"],
                    result=outcome.result,
                    r_realized=outcome.r_realized,
                    close_price=outcome.close_price,
                    close_ts=bar_ts,
                )
        except Exception as e:
            log.warning("tv-trade evaluation failed for %s: %s", symbol, e)

    def _timed_out(self, trade: dict[str, Any], now: datetime) -> bool:
        """True if the trade has been open longer than its TF's max-hold."""
        opened_at_str = trade.get("opened_at")
        if not opened_at_str:
            return False
        try:
            opened = datetime.fromisoformat(opened_at_str)
        except (ValueError, TypeError):
            return False
        if opened.tzinfo is None:
            opened = opened.replace(tzinfo=timezone.utc)
        age_h = (now - opened).total_seconds() / 3600.0
        max_h = self.max_hold_hours.get(trade.get("timeframe") or "1h", 24.0)
        return age_h > max_h

    def _evaluate_trade(self, trade: dict[str, Any], bar_high: float, bar_low: float,
                          bar_close: float, now: datetime) -> _Outcome | None:
        """Two-stage runner model. Given a trade and one bar's OHLC, return the
        outcome for this bar, else None.

        Stage 1 (pre-TP1): full position, original SL.
            SL touched           -> "SL hit", -1R, closed.
            TP1 touched          -> partial: bank 50% at TP1 (2R), trade
                                    becomes a runner with SL at breakeven.
                                    (If the same bar already ran to TP2/TP3 it
                                    resolves fully — see below.)
        Stage 2 (runner, `result` == RUNNER_RESULT): remaining 50%, SL at BE.
            BE touched           -> "TP1 -> BE",       1.0R, closed.
            TP2 touched          -> "TP1 -> TP2",      2.5R, closed.
            TP3 touched          -> "TP1 -> TP3",      3.0R, closed.
        Blended R = 0.5*R(TP1) + 0.5*R(runner exit), computed from the actual
        level prices so it tracks whatever ladder the detector produced.
        """
        side = (trade.get("side") or "").upper()
        entry = trade.get("entry")
        sl = trade.get("sl")
        tp1 = trade.get("tp1")
        tp2 = trade.get("tp2")
        tp3 = trade.get("tp3")
        if entry is None or sl is None or tp1 is None:
            return None
        if side not in ("LONG", "SHORT"):
            return None
        risk = abs(entry - sl)
        if risk <= 0:
            return None

        def r_at(price: float) -> float:
            """Realized R if the position exits at `price`."""
            return ((price - entry) if side == "LONG" else (entry - price)) / risk

        def reached(level: float | None) -> bool:
            """True if the bar traded to/through `level` in the profit direction."""
            if level is None:
                return False
            return bar_high >= level if side == "LONG" else bar_low <= level

        runner = (trade.get("result") == RUNNER_RESULT)

        if not runner:
            # ---- Stage 1: full position, original SL. SL wins same-bar ties.
            sl_hit = bar_low <= sl if side == "LONG" else bar_high >= sl
            if sl_hit:
                return _Outcome("SL hit", -1.0, sl)
            # Same-bar cascade: one bar that already ran past TP2/TP3 resolves
            # the partial AND the runner together.
            if reached(tp3):
                return _Outcome("TP1 → TP3", round(0.5 * r_at(tp1) + 0.5 * r_at(tp3), 3), tp3)
            if reached(tp2):
                return _Outcome("TP1 → TP2", round(0.5 * r_at(tp1) + 0.5 * r_at(tp2), 3), tp2)
            if reached(tp1):
                # 50% banked at TP1 — trade becomes a runner (SL → breakeven).
                return _Outcome(RUNNER_RESULT, 0.0, tp1, partial=True)
            if self._timed_out(trade, now):
                return _Outcome("Time-out", round(r_at(bar_close), 3), bar_close)
            return None

        # ---- Stage 2: runner — remaining 50%, SL at breakeven (entry).
        be_hit = bar_low <= entry if side == "LONG" else bar_high >= entry
        if be_hit:  # conservative: BE wins same-bar ties, like SL in stage 1
            return _Outcome("TP1 → BE", round(0.5 * r_at(tp1), 3), entry)
        if reached(tp3):
            return _Outcome("TP1 → TP3", round(0.5 * r_at(tp1) + 0.5 * r_at(tp3), 3), tp3)
        if reached(tp2):
            return _Outcome("TP1 → TP2", round(0.5 * r_at(tp1) + 0.5 * r_at(tp2), 3), tp2)
        if self._timed_out(trade, now):
            # Runner SL is at BE, so the remainder cannot be negative.
            runner_r = max(0.0, r_at(bar_close))
            return _Outcome("TP1 → time-out",
                            round(0.5 * r_at(tp1) + 0.5 * runner_r, 3), bar_close)
        return None

    def status(self) -> dict[str, Any]:
        return {
            "bars_processed": self.bars_processed,
            "trades_closed": self.trades_closed,
            "last_close_ts": self.last_close_ts,
            "last_error": self.last_error,
            "symbols": self.symbols,
            "monitor_interval": self.monitor_interval,
            "max_hold_hours": self.max_hold_hours,
        }
