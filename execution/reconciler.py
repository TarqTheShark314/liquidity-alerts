"""Reconciliation loop: the exchange is the source of truth.

Every N seconds, walk all our open live_orders rows and refresh their status
from Hyperliquid. Catches:

  * Entry that filled while we weren't looking      -> status 'open' -> 'filled'
  * Entry that was cancelled (user from HL UI, or
    HL margin reduction)                            -> status 'open' -> 'cancelled'
  * SL or TP that fired                              -> closes the live_orders row
  * Orphans: a position on the exchange that has no
    corresponding live_orders row                    -> logged, NOT auto-cancelled
                                                       (could be a user trade)
  * Ghosts: a live_orders row in 'open' state whose
    oid the exchange doesn't recognize after N
    minutes                                          -> marked 'error', logged

Also propagates state into the journal: when a live_order closes, the
matching journal_entries row is closed too so the Open Positions dashboard
section reflects exchange truth.

Critically, the reconciler ONLY updates our DB based on exchange truth — it
never places new orders or cancels existing ones except via the explicit
kill-switch path (handled in engine.cancel_all). A buggy reconciler can mis-
track state, but it cannot move money.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from typing import Any

from dashboard import Store
from discord_notify import notify_outcome

log = logging.getLogger("execution.reconciler")

# How long an oid can be missing from open_orders + query_order_status before
# we give up and mark the row as 'error'. Protects against transient HL
# query failures that briefly drop an oid.
GHOST_TOLERANCE_SECONDS = 300

# Grace period after a row is placed before external-close detection can
# fire. HL's position endpoint can lag a fresh fill by a tick or two;
# without this window a just-filled entry whose position hasn't yet
# appeared in user_state would be wrongly marked 'closed externally'.
EXTERNAL_CLOSE_GRACE_SECONDS = 30

# Bracket integrity sweep: a row younger than this is never healed. Covers
# both the engine's persist-row -> place-brackets window (legs are briefly
# NULL by design) and HL open_orders snapshot lag after placement.
BRACKET_HEAL_MIN_AGE_SECONDS = 180


class Reconciler:
    """Stateless reconciler — all state lives in SQLite. Safe to restart."""

    def __init__(self, store: Store, client: Any | None,
                 poll_interval_s: float = 30.0,
                 journal_store: Any | None = None,
                 default_timeout_multiplier: float = 5.0,
                 client_resolver: Any | None = None) -> None:
        self.store = store
        self.client = client
        self.poll_interval_s = poll_interval_s
        # Optional: when provided, the reconciler also closes the matching
        # journal_entries row when a live_order resolves, so the Open
        # Positions dashboard section drops the trade in sync with the
        # exchange. Decoupled (Optional) for test isolation.
        self.journal_store = journal_store
        # Default unfilled-limit timeout multiplier (× TF interval).
        # Live override from engine_state.unfilled_limit_timeout_multiplier
        # takes priority when set.
        self.default_timeout_multiplier = default_timeout_multiplier
        # Optional async callable: sub_account_id -> client. Plumbed in
        # from the engine so the reconciler can query sub-account
        # exchanges directly (each HL sub has its OWN view of orders/
        # positions). Without this, only the master account is reconciled
        # and sub-account trades stay stale in the dashboard. Signature:
        # async def resolver(sub_id: int | None) -> client_or_None
        self.client_resolver = client_resolver
        self._stop = asyncio.Event()

    # Adaptive polling: when there are open positions to track, poll fast
    # so fills/cancels appear in the UI within ~5s. When idle (nothing open),
    # back off to the configured base interval to save API calls. Keeps the
    # dashboard feeling real-time during active trading without burning
    # rate-limit budget when nothing is happening.
    ACTIVE_INTERVAL_S = 5.0

    async def run(self) -> None:
        """Long-running task. Polls until cancelled. Errors are logged and
        swallowed — one bad iteration must not kill the loop."""
        if self.client is None:
            log.info("Reconciler: no HL client (paper-only deploy), skipping")
            return
        log.info("Reconciler: started (idle=%.1fs, active=%.1fs)",
                  self.poll_interval_s, self.ACTIVE_INTERVAL_S)
        try:
            while not self._stop.is_set():
                counters: dict[str, int] = {}
                try:
                    counters = await self.reconcile_once()
                except Exception:
                    log.exception("Reconciler: iteration failed (continuing)")
                # Fast cadence while there's something to track.
                interval = (self.ACTIVE_INTERVAL_S
                            if counters.get("checked", 0) > 0
                            else self.poll_interval_s)
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=interval)
                except asyncio.TimeoutError:
                    pass
        finally:
            log.info("Reconciler: stopped")

    def stop(self) -> None:
        self._stop.set()

    def _sweep_phantom_pendings(self, grace_seconds: float = 180.0) -> int:
        """Close journal rows for alerts whose engine attempt terminally
        failed without an order (see Store.list_phantom_pending_engine_rows).
        Returns count swept. Never raises."""
        if self.journal_store is None:
            return 0
        swept = 0
        try:
            phantoms = self.store.list_phantom_pending_engine_rows(
                grace_seconds=grace_seconds)
        except Exception:
            log.exception("phantom sweep: query failed")
            return 0
        for ph in phantoms:
            try:
                reason = (ph.get("engine_result") or "engine failed")[:80]
                self.journal_store.close_trade(
                    dedup_key=ph["dedup_key"],
                    result=f"Engine skipped: {reason}"[:100],
                    r_realized=0.0,
                    close_price=float(ph.get("entry") or 0),
                )
                swept += 1
                log.warning("phantom sweep: closed journal for %s (%s)",
                             ph["dedup_key"], reason)
            except Exception:
                log.exception("phantom sweep: close failed for %s",
                               ph.get("dedup_key"))
        return swept

    # ------------------------------------------------------------------
    # Single iteration (also called directly from tests)
    # ------------------------------------------------------------------
    async def reconcile_once(self) -> dict[str, int]:
        """Returns a counters dict for visibility / tests."""
        counters = {"checked": 0, "updated": 0, "orphans": 0, "ghosts": 0,
                     "closed": 0, "phantoms": 0}
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        # Liveness heartbeat — stamped at tick START so every exit path
        # counts. On boot, the gap between this stamp and now tells the
        # app how long it was down (outage-recovery trigger).
        try:
            self.store.set_reconciler_heartbeat()
        except Exception:
            log.exception("heartbeat stamp failed (continuing)")

        # 0. Sweep phantom pendings — journal rows still open whose engine
        #    outcome terminally failed (error:*/rejected:*) with no order
        #    ever reaching the exchange. The receiver stamps these inline
        #    on the happy path; this is the backstop for mid-flight
        #    crashes and any historical leaks (e.g. same-second alert
        #    twins where the loser errored after claiming). Without it,
        #    the row masquerades as an open position forever.
        counters["phantoms"] = self._sweep_phantom_pendings()

        # 1. Fetch exchange truth ONCE (snapshot semantics matter — if we
        #    queried per-order we'd race fills against cancels).
        #    For multi-sub-account deploys, each sub has its OWN view of
        #    orders/positions. Iterate every sub_account_id seen in our
        #    open live_orders rows (plus master) and union the results,
        #    tagging each fact with provenance so cancels go to the
        #    right client.
        our_open = self.store.list_live_orders(only_open=True, limit=500)
        active_sub_ids: set[int | None] = {None}  # always include master
        for row in our_open:
            sid = row.get("sub_account_id")
            active_sub_ids.add(sid if sid is not None else None)
        clients_by_sub: dict[int | None, Any] = {None: self.client}
        if self.client_resolver:
            for sid in active_sub_ids:
                if sid is None:
                    continue
                try:
                    sub_client = await self.client_resolver(sid)
                    if sub_client is not None:
                        clients_by_sub[sid] = sub_client
                except Exception:
                    log.exception(
                        "Reconciler: client_resolver failed for sub=%s "
                        "(reconcile of its rows will be skipped this tick)", sid)

        # Per-client snapshot. open_oids keyed by oid alone (HL oids are
        # globally unique across sub-accounts, so a single set suffices
        # for 'is this order still resting?'). pos_szi keyed by
        # (sub_id, coin) because each sub has its own position state.
        open_oids: set[str] = set()
        pos_szi: dict[tuple[int | None, str], float] = {}
        pos_coins_any: set[str] = set()  # legacy compat: 'is this coin held anywhere?'
        pos_fetch_ok: set[int | None] = set()  # subs whose position read succeeded
        for sub_id, client in clients_by_sub.items():
            if client is None:
                continue
            try:
                client_oo = await client.list_open_orders()
                for o in client_oo or []:
                    oid = o.get("oid")
                    if oid is not None:
                        open_oids.add(str(oid))
            except Exception:
                log.exception(
                    "Reconciler: list_open_orders failed for sub=%s", sub_id)
                # Without this client's open_oids we can't safely classify
                # its rows — skip this tick rather than mis-cancel.
                if sub_id is None:
                    return counters
            try:
                client_pos = await client.list_open_positions()
                for p in client_pos or []:
                    coin = p.get("coin")
                    if not coin:
                        continue
                    try:
                        pos_szi[(sub_id, str(coin))] = float(p.get("szi", 0) or 0)
                    except (TypeError, ValueError):
                        pos_szi[(sub_id, str(coin))] = 0.0
                    pos_coins_any.add(str(coin))
                # Mark this sub's position read as TRUSTWORTHY. Only subs
                # in this set are eligible for external-close detection —
                # otherwise a transient fetch failure (caught below) would
                # leave szi defaulting to 0.0 and falsely close live
                # positions.
                pos_fetch_ok.add(sub_id)
            except Exception:
                log.exception(
                    "Reconciler: list_open_positions failed for sub=%s", sub_id)

        # 1b. Read live timeout-multiplier override from engine_state.
        # NULL/0 = use the env-driven default.
        try:
            live_cfg = self.store.get_engine_config()
            timeout_mult = (live_cfg.get("unfilled_limit_timeout_multiplier")
                            or self.default_timeout_multiplier)
        except Exception:
            timeout_mult = self.default_timeout_multiplier

        # 2. Update our live_orders rows.
        our_open = self.store.list_live_orders(only_open=True, limit=500)
        for row in our_open:
            counters["checked"] += 1
            # Unfilled-limit timeout check: for rows still in 'submitted'
            # or 'open' (entry hasn't filled), compute age vs TF-scaled
            # timeout. If exceeded, expire: cancel entry + any placed
            # brackets, close the journal as Time-out.
            if (row.get("status") in ("submitted", "open")
                    and self._is_unfilled_expired(row, timeout_mult)):
                row_sub_id_pre = row.get("sub_account_id")
                await self._expire_unfilled(
                    row, ts,
                    client=clients_by_sub.get(row_sub_id_pre, self.client))
                counters["updated"] += 1
                counters["closed"] += 1
                continue

            row_sub_id = row.get("sub_account_id")
            row_client = clients_by_sub.get(row_sub_id, self.client)
            # Compute position_alive for the ghost-oid path. Use the
            # same pos_szi map we already fetched once per tick. Treat
            # any non-trivial szi on our side as alive (entry was a BUY
            # → LONG → positive szi; entry was SELL → SHORT → negative
            # szi). The 1e-9 threshold filters rounding dust.
            row_symbol_for_pos = row.get("symbol", "")
            position_szi = pos_szi.get((row_sub_id, str(row_symbol_for_pos)), 0.0)
            row_side = (row.get("side") or "").upper()
            if row_side == "BUY":
                row_position_alive = position_szi > 1e-9
            elif row_side == "SELL":
                row_position_alive = position_szi < -1e-9
            else:
                row_position_alive = abs(position_szi) > 1e-9
            # Only trust position_alive when the position read succeeded
            # for this sub. A failed fetch could spuriously report alive=
            # False and re-trigger the bug.
            if row_sub_id not in pos_fetch_ok:
                row_position_alive = False
            new_status, change_details = await self._classify(
                row, open_oids, ts, client=row_client,
                position_alive=row_position_alive)

            # External-close detection: if the row is/was 'filled' but HL
            # no longer shows OUR SIDE of position on the symbol, the
            # position was closed (manually, by SL, by liquidation, or
            # netted out by a manual opposite-direction trade). The
            # reduce-only brackets may still be resting on HL since they
            # don't auto-cancel — we cancel them and mark the row closed.
            #
            # Direction-aware + sub-aware check: szi is keyed by
            # (sub_id, coin) because each HL sub-account has its OWN
            # position state. For an engine LONG (side='BUY'), our
            # position is alive only if szi > 0 ON THE SAME SUB. For
            # SHORT, alive only if szi < 0.
            current_status = new_status or row.get("status")
            symbol = row.get("symbol", "")
            row_side_is_long = row.get("side") == "BUY"
            szi = pos_szi.get((row_sub_id, symbol), 0.0) if symbol else 0.0
            our_side_alive = (
                (row_side_is_long and szi > 0)
                or (not row_side_is_long and szi < 0)
            )
            # Only trust "no position => externally closed" when we
            # actually got a clean position read for this sub this tick.
            # A failed/transient fetch leaves szi defaulting to 0.0, which
            # would otherwise close live positions. Also give a freshly
            # filled entry a grace window — HL's position endpoint can lag
            # the fill by a tick, and we don't want to close a trade the
            # instant it opens before HL reflects the position.
            pos_read_trusted = row_sub_id in pos_fetch_ok
            fresh = self._row_age_seconds(row) < EXTERNAL_CLOSE_GRACE_SECONDS
            if (current_status == "filled" and symbol
                    and not our_side_alive
                    and pos_read_trusted
                    and not fresh):
                log.warning(
                    "Reconciler: %s (id=%s, sub=%s) had position 'filled' on our side "
                    "but HL has no position — treating as externally closed",
                    symbol, row.get("id"), row_sub_id,
                )
                # Cancel any dangling protection brackets — on the right client.
                for leg_key in ("sl_oid", "tp1_oid", "tp2_oid", "tp3_oid"):
                    leg_oid = row.get(leg_key)
                    if leg_oid and str(leg_oid) in open_oids and row_client:
                        try:
                            await row_client.cancel_order(symbol, str(leg_oid))
                        except Exception:
                            log.exception(
                                "ext-close cleanup: cancel of %s=%s failed",
                                leg_key, leg_oid,
                            )
                new_status = "closed"
                change_details = dict(change_details or {})
                change_details.setdefault("closed_at", ts)
                if "error_msg" not in change_details:
                    change_details["error_msg"] = "position closed externally on HL"

            # MASTER GUARD: never write 'closed' on a row whose underlying
            # position HL still shows alive with material size. The earlier
            # checks try to catch the common race shapes (open_orders snapshot
            # lag, fresh-fill grace window) but neither covers the case where
            # _classify's _all_protection_done path returns 'closed' AFTER
            # the grace window expires while HL's open_orders feed is still
            # lagged (rare, but happens during exchange load spikes). The
            # most authoritative signal is the position read itself: if our
            # side is still alive on HL with non-dust notional, brackets MUST
            # be active there even if the open_orders snapshot hasn't caught
            # up — so refuse to close. This is the user-reported "dashboard
            # marks trade closed but it's still open on HL" bug.
            #
            # 'Material' check: a residual szi (e.g. 1e-05 BTC ≈ $0.50 of
            # rounding dust after TPs fired) is technically "alive" but
            # should still close — the dust-cleanup path will sweep the
            # remainder. Only block close when the alive notional exceeds
            # the dust cap.
            #
            # Only enforce when we have a trusted position read. If the
            # read failed (sub_id not in pos_fetch_ok), fall back to the
            # earlier age-based checks.
            entry_px_for_mat = float(row.get("avg_fill_price")
                                     or row.get("price") or 0)
            mat_notional = abs(szi) * entry_px_for_mat if entry_px_for_mat else 0.0
            material_position_alive = (
                our_side_alive
                and mat_notional > self.RESIDUAL_DUST_MAX_USD
            )
            if (new_status == "closed"
                    and row_sub_id in pos_fetch_ok
                    and material_position_alive):
                log.warning(
                    "Reconciler: REFUSING to mark row id=%s (%s sub=%s) as "
                    "closed — HL still shows our position alive (szi=%s, "
                    "notional=$%.2f). Downgrading to 'filled' and re-checking "
                    "next tick.",
                    row.get("id"), symbol, row_sub_id, szi, mat_notional,
                )
                # Entry did fill (that's how we got here) — keep the filled
                # transition but strip the closing parts so the row stays
                # tracked, not closed.
                new_status = "filled"
                if isinstance(change_details, dict):
                    change_details = {
                        k: v for k, v in change_details.items()
                        if k not in ("closed_at", "error_msg")
                    }

            if new_status:
                counters["updated"] += 1
                prior_status = row.get("status")
                self.store.update_live_order(
                    row["id"], status=new_status,
                    last_reconciled_at=ts,
                    **change_details,
                )
                if new_status in ("filled", "cancelled", "closed"):
                    counters["closed"] += 1
                # Entry-filled Discord ping: only on the FIRST transition
                # into 'filled' (prior was 'submitted' or 'open' — the
                # entry just converted). Skip if already filled previously
                # so reconciler tick replays don't re-fire.
                if (new_status == "filled"
                        and prior_status in ("submitted", "open", None)):
                    fill_px = (change_details.get("avg_fill_price")
                                or row.get("avg_fill_price")
                                or row.get("price"))
                    extras: dict[str, Any] = {}
                    if fill_px:
                        try:
                            extras["Fill price"] = f"${float(fill_px):,.4f}"
                        except (TypeError, ValueError):
                            pass
                    self._fire_notify(row, "entry_filled", extras)
                # On 'closed' (bracket fully resolved OR external close),
                # compute outcome + R-realized from the actual exchange
                # fills and write a trades-table row. ALSO close the
                # matching journal_entries row so Open Positions drops it.
                if new_status == "closed":
                    externally_closed = (change_details.get("error_msg") ==
                                          "position closed externally on HL")
                    # CRITICAL: capture any TP fills that landed during
                    # this tick BEFORE writing the journal close. When
                    # all 3 TPs fire in fast succession (or TP3 fires and
                    # immediately closes the position), the normal
                    # _update_tps_hit branch below is skipped because
                    # new_status == 'closed'. Without this call, the
                    # tps_hit bitmap permanently understates which TPs
                    # filled — causing the TP Progression Funnel and
                    # Trade Outcomes Detail to under-attribute (e.g.
                    # +2.70R trade shows tps_hit=3 instead of 7). Re-
                    # reads the row afterward so _write_engine_trade
                    # sees the freshly-updated bitmap if anything else
                    # downstream uses it.
                    try:
                        await self._update_tps_hit(
                            row, open_oids, client=row_client)
                        # Re-fetch the latest tps_hit so the in-memory
                        # row matches what's now in the DB. The result
                        # path doesn't strictly need it (tps_hit lives
                        # in live_orders, queried fresh by the dashboard
                        # via list_trades), but keeping the row dict
                        # consistent avoids subtle bugs in any future
                        # consumer that reads from it.
                        try:
                            with self.store._conn() as _c:
                                fresh = _c.execute(
                                    "SELECT tps_hit FROM live_orders WHERE id = ?",
                                    [row["id"]]).fetchone()
                            if fresh and fresh["tps_hit"] is not None:
                                row["tps_hit"] = int(fresh["tps_hit"])
                        except Exception:
                            log.exception(
                                "Reconciler: tps_hit re-fetch failed for "
                                "id=%s — close path continues with stale "
                                "in-memory bitmap", row.get("id"))
                    except Exception:
                        log.exception(
                            "Reconciler: final _update_tps_hit before "
                            "close failed for id=%s", row.get("id"))
                    try:
                        outcome_pair = await self._write_engine_trade(
                            row, ts, change_details,
                            externally_closed=externally_closed,
                            client=row_client,
                        )
                    except Exception:
                        log.exception(
                            "Reconciler: _write_engine_trade failed for row id=%s",
                            row.get("id"),
                        )
                        outcome_pair = None
                    self._close_journal_entry(row, outcome_pair, ts, change_details)
                    # Discord close notification — fires once per row's
                    # transition into 'closed'. The outcome_pair gives us
                    # WIN/LOSS/MIXED/UNKNOWN + R-realized; the tps_hit
                    # bitmap tells us which TPs fired. Manual closes
                    # (externally_closed=True) get their own event so
                    # the embed reads "MANUALLY CLOSED" rather than the
                    # mechanical WIN/LOSS labels.
                    try:
                        # Classify by actual outcome first. Falling back
                        # to "manual_close" only when (a) externally_closed
                        # AND (b) the outcome was genuinely UNKNOWN — i.e.
                        # the reconciler couldn't link the close to any of
                        # our bracket legs. A LOSS with externally_closed
                        # (HL UI showed position-gone before our SL oid
                        # disappeared from open_orders due to snapshot
                        # lag) IS an SL hit — should ping as sl_hit, not
                        # manual_close.
                        outcome = (outcome_pair[0] if outcome_pair else "") or ""
                        outcome = str(outcome).upper()
                        if externally_closed and outcome == "UNKNOWN":
                            close_event = "manual_close"
                        else:
                            close_event = self._classify_close_event(
                                outcome_pair, row)
                        close_extras = self._build_close_extras(
                            outcome_pair, row)
                        self._fire_notify(row, close_event, close_extras)
                    except Exception:
                        log.exception(
                            "Reconciler: close-notify dispatch failed for id=%s",
                            row.get("id"))
                    # CLEANUP RESIDUAL DUST: when all bracket legs fire,
                    # qty rounding (HL lot size + 1/3 split) can leave a
                    # tiny residual position szi (e.g., 0.00001 BTC =
                    # ~$0.76 of locked margin). Force-close it via
                    # market-reduce-only so the operator isn't left
                    # with a perpetual dust position.
                    if not externally_closed and row_client is not None:
                        residual_szi = pos_szi.get((row_sub_id, symbol), 0.0)
                        if abs(residual_szi) > 0:
                            await self._cleanup_residual_dust(
                                row, residual_szi, row_client)
                # 'cancelled' too — the entry never filled, journal should
                # reflect that the trade never happened.
                elif new_status == "cancelled":
                    self._close_journal_entry(row, ("CANCELLED", 0.0), ts,
                                                change_details)
            else:
                # Still open — just touch the reconciled_at timestamp.
                self.store.update_live_order(row["id"], last_reconciled_at=ts)
            # Breakeven move — two complementary triggers:
            #   1. 1R BE-trail (preferred, when be_trail_at_1r=true):
            #      mark price reached tp_partial (1R from entry). Fires
            #      BEFORE TP1, so the runner has BE protection earlier.
            #      Addresses the observed 67% TP1 reversal rate where
            #      price hit 2R then reverted, leaving the trade at BE
            #      via TP1 fill — instead, 1R trail captures BE at the
            #      first sign of in-the-money.
            #   2. Legacy: TP1 fill (= 2R). Always runs as a backstop in
            #      case the 1R trail missed the move (gap, restart, etc).
            # Both methods guard on be_moved=0 + sl_oid present, and the
            # winner sets be_moved=1 so the loser becomes a no-op.
            # Profit lock runs FIRST and independently of be_moved — it's
            # the rung ABOVE breakeven (a 1R BE-move later upgrades to
            # the +level_r lock when mark reaches the trigger). On
            # success it sets be_moved=1 so the BE handlers below become
            # permanent no-ops for this row (never ratchet DOWN).
            if (new_status not in ("closed", "cancelled", "error")
                    and not row.get("profit_locked")):
                try:
                    await self._maybe_profit_lock_sl(
                        row, self.store.get_engine_config(),
                        client=row_client)
                except Exception:
                    log.exception(
                        "Reconciler: _maybe_profit_lock_sl failed for id=%s",
                        row.get("id"))
            if new_status not in ("closed", "cancelled", "error") and not row.get("be_moved"):
                live_cfg = self.store.get_engine_config()
                if live_cfg.get("be_trail_at_1r"):
                    try:
                        await self._maybe_move_sl_to_breakeven_at_1r(
                            row, client=row_client)
                    except Exception:
                        log.exception(
                            "Reconciler: _maybe_move_sl_to_breakeven_at_1r "
                            "failed for id=%s", row.get("id"))
                # Re-check be_moved — 1R trail may have set it this tick.
                if not row.get("be_moved"):
                    # Pick up fresh be_moved before the TP1 check.
                    try:
                        with self.store._conn() as _c:
                            fresh = _c.execute(
                                "SELECT be_moved FROM live_orders WHERE id = ?",
                                [row["id"]]).fetchone()
                        if fresh and fresh["be_moved"]:
                            row["be_moved"] = int(fresh["be_moved"])
                    except Exception:
                        pass
                if not row.get("be_moved"):
                    try:
                        await self._maybe_move_sl_to_breakeven(
                            row, open_oids, client=row_client)
                    except Exception:
                        log.exception(
                            "Reconciler: _maybe_move_sl_to_breakeven failed for id=%s",
                            row.get("id"))
            # Surface TP fills on the Open Positions row even before the
            # bracket fully resolves. Persists a bitmap so the dashboard
            # doesn't need to re-query HL on every page refresh.
            if new_status not in ("closed", "cancelled", "error"):
                try:
                    await self._update_tps_hit(
                        row, open_oids, client=row_client)
                except Exception:
                    log.exception(
                        "Reconciler: _update_tps_hit failed for id=%s",
                        row.get("id"))
            # Bracket integrity sweep: a live position whose SL or TP
            # leg is missing (never placed — e.g. rejected during the
            # poisoned-meta/429 window) or dead (left the book without a
            # fill) gets the leg re-placed in trigger form. A missing SL
            # is a NAKED position; a missing TP silently skips profit
            # (the observed "SOL hit TP1 but nothing fired" incident).
            if (new_status not in ("closed", "cancelled", "error")
                    and (new_status or row.get("status")) == "filled"
                    and row_sub_id in pos_fetch_ok
                    and row_position_alive):
                try:
                    await self._heal_missing_bracket_legs(
                        row, open_oids, abs(position_szi),
                        client=row_client)
                except Exception:
                    log.exception(
                        "Reconciler: _heal_missing_bracket_legs failed "
                        "for id=%s", row.get("id"))
            # Maker-TP conversion: once the entry is filled, swap the
            # TP1/TP2 trigger legs (fire -> market -> taker fee + trigger
            # slippage) for resting reduce-only LIMIT orders at the same
            # prices (maker fee, exact-price fills). TP3 stays a trigger
            # on purpose: it is over-sized to sweep rounding dust, which
            # only works because dormant triggers don't count against the
            # position the way resting reduce-only limits do. Gated on a
            # trusted position read — the per-leg reduce-only budget check
            # needs a real szi.
            if (new_status not in ("closed", "cancelled", "error")
                    and (new_status or row.get("status")) == "filled"
                    and row_sub_id in pos_fetch_ok):
                try:
                    await self._maybe_convert_tps_to_maker(
                        row, open_oids, abs(position_szi),
                        client=row_client)
                except Exception:
                    log.exception(
                        "Reconciler: _maybe_convert_tps_to_maker failed "
                        "for id=%s", row.get("id"))

        # 3. Orphan detection: a live position with no matching live_orders
        #    row. NEVER auto-cancel — could be a user trade, a manual hedge,
        #    or a stale state we can't reason about. Just log loudly.
        #    Cross-sub: pos_coins_any unions every coin held by ANY tracked
        #    sub-account. our_coins is whatever live_orders rows track.
        our_coins = {r["symbol"] for r in self.store.list_live_orders(only_open=True)}
        orphans = pos_coins_any - our_coins
        if orphans:
            counters["orphans"] = len(orphans)
            log.warning(
                "Reconciler: ORPHAN positions on exchange not in live_orders: %s. "
                "Not auto-cancelling — check manually.", orphans,
            )
            self.store.log_admin_action(
                "reconcile_orphan", actor_ip=None,
                details={"orphan_coins": sorted(orphans)},
                result="warn",
            )

        # 4. Per-sub equity refresh. Each ENABLED sub-account gets its
        #    last_seen_equity written to DB on every tick, so the
        #    dashboard shows balances even before a sub has been traded
        #    on. Best-effort: failures don't affect reconcile.
        if self.client_resolver:
            # Discover all enabled subs (not just ones with active orders).
            try:
                all_subs = self.store.list_sub_accounts(only_enabled=True)
            except Exception:
                log.exception("Reconciler: list_sub_accounts failed")
                all_subs = []
            for sub_meta in all_subs:
                sid = int(sub_meta["id"])
                client = clients_by_sub.get(sid)
                if client is None:
                    try:
                        client = await self.client_resolver(sid)
                    except Exception:
                        log.exception(
                            "Reconciler: equity client_resolver failed for sub=%s", sid)
                        continue
                if client is None:
                    continue
                # CRITICAL: detect master fallback. The engine's
                # _get_client_for_sub silently returns the master client
                # if the sub-client can't be built (bad agent key,
                # missing key, decrypt failure). If we wrote equity here
                # we'd write MASTER's equity into the sub's record —
                # exactly the bug we just hit. Instead: null out the
                # stored equity so the dashboard shows '(never refreshed)'
                # and the operator notices the broken sub.
                if client is self.client:
                    log.warning(
                        "Reconciler: sub=%s fell back to master client — "
                        "agent key broken or not approved on HL. "
                        "Clearing stored equity.", sid)
                    try:
                        self.store.update_sub_account_last_seen(sid, None, ts)
                    except Exception:
                        log.exception(
                            "Reconciler: clear-on-fallback failed for sub=%s", sid)
                    continue
                try:
                    equity = await client.get_account_equity_usd()
                    self.store.update_sub_account_last_seen(sid, equity, ts)
                except Exception:
                    log.exception(
                        "Reconciler: equity refresh failed for sub=%s", sid)

        return counters

    # ------------------------------------------------------------------
    async def _classify(self, row: dict, open_oids: set[str],
                         now_iso: str,
                         client: Any | None = None,
                         position_alive: bool = False) -> tuple[str | None, dict[str, Any]]:
        """Decide if `row` should transition status, and if so to what.
        Returns (new_status_or_None, extra_columns_to_update).

        position_alive: True iff HL still shows OUR SIDE of position
        on the symbol with non-trivial size. Used in the unknownOid
        path — when HL has purged a historical filled entry order
        from queryable state (typical for trades that ran long enough
        that HL drops the filled order from its order index), the
        ghost-oid check would otherwise mark a perfectly-fine alive
        position as 'error'. With position_alive=True we defer to
        reality and keep the row at its current status.

        client param: the exchange client to query (sub-account-specific or
        master). Falls back to self.client for backward compat with tests
        that don't pre-resolve."""
        if client is None:
            client = self.client
        entry_oid = row.get("exchange_order_id") or ""

        # Entry still resting? Easy: it's in open_oids.
        if entry_oid in open_oids:
            return None, {}

        # Entry oid is no longer open. Could be:
        #   * filled (look at the TP/SL oids — if any have FIRED, the
        #     position has gone full lifecycle)
        #   * cancelled
        #   * never-existed / ghost
        order_info = await client.query_order_status(entry_oid) if entry_oid else None
        if order_info is not None:
            # HL responds with {"status": "order"|"unknownOid", "order": {...}}
            api_status = order_info.get("status", "")
            order_body = order_info.get("order", {}) or {}
            # The order object has its own status: "open", "filled", "canceled", etc.
            inner = order_body.get("order", {}).get("status") or order_body.get("status")
            extras: dict[str, Any] = {}
            if inner == "filled":
                # Try to pick up fill price/qty if present
                stats = order_body.get("statusHistory") or []
                extras["closed_at"] = now_iso
                if order_body.get("avgPx"):
                    extras["avg_fill_price"] = float(order_body["avgPx"])
                if order_body.get("totalSz"):
                    extras["filled_qty"] = float(order_body["totalSz"])
                # If any TP/SL no longer in open_oids either, the protection
                # fired and the position is closed. Otherwise still live.
                #
                # CRITICAL FRESHNESS GUARD: HL's open_orders endpoint is
                # eventually-consistent. After bracket triggers are
                # placed (and our SDK call returns success with an oid),
                # there's a brief window where those oids aren't yet in
                # the open_orders snapshot. _all_protection_done would
                # then return True vacuously, classify the trade
                # 'closed' the instant the entry fills, and the close
                # path's residual-dust cleanup would market-close the
                # actual live position. Within the grace window we
                # require positive evidence of resolution: either
                # closing fills already exist, OR the position is gone
                # from HL. Otherwise we stay 'filled' and re-check next
                # tick — by then the feed has propagated.
                if self._all_protection_done(row, open_oids):
                    if self._row_age_seconds(row) < EXTERNAL_CLOSE_GRACE_SECONDS:
                        return "filled", extras
                    return "closed", extras
                return "filled", extras
            if inner in ("canceled", "cancelled", "rejected"):
                extras["closed_at"] = now_iso
                return "cancelled", extras
            if api_status == "unknownOid":
                # Ghost: HL doesn't know this oid. There are TWO distinct
                # causes:
                #
                # A. Real ghost — the entry order was rejected / never
                #    actually placed, OR a placement race left a phantom.
                #    Position will not be alive on HL. After
                #    GHOST_TOLERANCE_SECONDS we mark error so the row
                #    stops cluttering Open Positions.
                #
                # B. Long-running trade — HL eventually purges old FILLED
                #    entry orders from its order-index after some time
                #    (observed: hours to a day on 1h+ TF trades). The
                #    position itself is still alive with brackets resting,
                #    but the entry oid that filled long ago is no longer
                #    queryable. Treating this as 'error' incorrectly
                #    triggers a recovery cascade that loses oid tracking
                #    and miscomputes R math. This was the cause of three
                #    positions disappearing on the operator's account.
                #
                # Disambiguate via `position_alive`: when HL still shows
                # OUR side of position on the symbol, we're in case B.
                # Keep status='filled' (or whatever it currently is) and
                # let the brackets resolve naturally.
                if position_alive:
                    return None, {}
                if self._row_age_seconds(row) > GHOST_TOLERANCE_SECONDS:
                    log.warning("Reconciler: ghost oid=%s row_id=%d — marking error",
                                 entry_oid, row["id"])
                    return "error", {"error_msg": "exchange does not recognize oid",
                                      "closed_at": now_iso}
                return None, {}

        # No info available and oid isn't in open_oids — treat as in-flight
        # for one more cycle. Reconciler is idempotent.
        return None, {}

    # ------------------------------------------------------------------
    # Breakeven-at-1R: move SL to entry when MARK PRICE reaches the 1R
    # in-favor level (= alerts.tp_partial). Fires BEFORE TP1, addresses
    # the observed 67% TP1 reversal rate where price hits 2R then reverts
    # — by then the trade's already at the BE-via-TP1-fill outcome. With
    # 1R trail, BE protection kicks in earlier so reversal trades exit
    # at $0 instead of giving back the partial.
    # ------------------------------------------------------------------
    async def _maybe_move_sl_to_breakeven_at_1r(self, row: dict,
                                                   client: Any | None = None) -> None:
        """Price-driven (not fill-driven) BE move. When current mark
        reaches alerts.tp_partial (1R from entry), cancel the resting
        SL and re-place at entry for the current position size.

        Unlike the TP1-based BE move (which keys off oid disappearance
        from open_orders), this is a polled-mark-price check — we don't
        place a real TP-at-1R order, so there's no fill event to watch.
        Reconciler tick frequency (~30s) is the effective resolution.

        Conditions to fire:
          * row.status == 'filled' (entry actually filled)
          * be_moved not yet set
          * row has sl_oid (bracket placed)
          * Alert row has tp_partial (1R level) set
          * Mark price reached tp_partial in favorable direction:
              LONG (BUY): mark >= tp_partial
              SHORT (SELL): mark <= tp_partial

        Idempotency: be_moved=1 after success; both this and the TP1-
        based BE handler skip when be_moved is set.

        Paper mode skipped (no real bracket to manipulate).
        """
        if client is None:
            client = self.client
        if row.get("network") == "paper" or client is None:
            return
        if row.get("status") != "filled":
            return  # entry not filled yet — nothing to BE-trail
        sl_oid = row.get("sl_oid")
        if not sl_oid:
            return
        # tp_partial lives on the alerts table — fetch by dedup_key.
        dk = row.get("alert_dedup_key")
        if not dk:
            return
        try:
            with self.store._conn() as c:
                a = c.execute(
                    "SELECT tp_partial, side, entry FROM alerts "
                    "WHERE dedup_key = ?", [dk]
                ).fetchone()
        except Exception:
            log.exception("BE-1R: alerts lookup failed for dk=%s", dk)
            return
        if not a or a["tp_partial"] is None:
            return  # alert pre-dates tp_partial OR isn't a FULL_SETUP
        tp_partial = float(a["tp_partial"])
        side = (a["side"] or row.get("side") or "").upper()
        # Map the side flag to a directional check
        # alerts.side is 'LONG'/'SHORT'; live_orders.side is 'BUY'/'SELL'
        if side in ("LONG", "BUY"):
            is_long = True
        elif side in ("SHORT", "SELL"):
            is_long = False
        else:
            return
        # Current mark
        coin = row.get("symbol", "")
        try:
            mark = await client.get_mark_price(coin)
        except Exception:
            log.exception("BE-1R: get_mark_price failed for %s", coin)
            return
        if mark is None or mark <= 0:
            return
        mark = float(mark)
        # Has price crossed tp_partial in our favor?
        if is_long:
            if mark < tp_partial:
                return  # not in the money 1R yet
        else:
            if mark > tp_partial:
                return
        # Trigger BE move. Use current live position size (in case some
        # TPs already filled in the same tick — covers gap-through case).
        try:
            positions = await client.list_open_positions()
        except Exception:
            log.exception("BE-1R: list_open_positions failed")
            return
        current_szi = 0.0
        for p in (positions or []):
            if str(p.get("coin", "")) == coin:
                try:
                    current_szi = abs(float(p.get("szi", 0) or 0))
                except (TypeError, ValueError):
                    current_szi = 0.0
                break
        if current_szi <= 0:
            return  # position closed externally / dust
        original_qty = float(row.get("qty") or 0)
        new_sl_qty = min(current_szi, original_qty) if original_qty > 0 else current_szi
        # SL target = entry. Use actual fill price (more accurate BE).
        entry_px = float(row.get("avg_fill_price") or row.get("price") or 0)
        if entry_px <= 0:
            return
        close_is_buy = (row.get("side") == "SELL")  # closing leg is opposite
        # Cancel old SL first.
        try:
            cancelled = await client.cancel_order(coin, sl_oid)
        except Exception:
            log.exception("BE-1R: cancel of old SL=%s failed", sl_oid)
            return
        if not cancelled:
            log.warning("BE-1R: HL did not ack cancel of SL=%s — aborting "
                          "to avoid double-SL", sl_oid)
            return
        # Place new SL at entry.
        try:
            new_sl = await client.place_trigger_order(
                coin=coin, close_side_is_buy=close_is_buy,
                qty=new_sl_qty, trigger_px=entry_px,
                tpsl="sl", is_market=True,
            )
        except Exception:
            log.exception("BE-1R: place new SL failed — position now "
                            "UNPROTECTED (old SL cancelled). Manual "
                            "intervention required.")
            self.store.log_admin_action(
                "be_move_lost_protection", actor_ip=None,
                details={"alert_dedup_key": dk, "coin": coin,
                         "qty": new_sl_qty, "cancelled_sl": sl_oid,
                         "trigger": "1R_trail"},
                result="critical",
            )
            return
        if new_sl.status not in ("open", "filled"):
            log.error("BE-1R: new SL placement returned %s: %s — "
                       "position UNPROTECTED", new_sl.status,
                       new_sl.error_msg)
            self.store.log_admin_action(
                "be_move_lost_protection", actor_ip=None,
                details={"alert_dedup_key": dk,
                         "new_sl_status": new_sl.status,
                         "error": new_sl.error_msg,
                         "trigger": "1R_trail"},
                result="critical",
            )
            return
        # Success — persist new oid + be_moved flag. Mark row dict in
        # memory so the same tick's TP1 BE check skips immediately.
        self.store.update_live_order(
            row["id"],
            sl_oid=new_sl.exchange_order_id,
            be_moved=1,
        )
        row["be_moved"] = 1
        row["sl_oid"] = new_sl.exchange_order_id
        log.warning(
            "BE-1R move complete for %s: mark=$%.4f hit tp_partial=$%.4f "
            "(LONG=%s) — SL moved to entry $%.4f for qty %.6f",
            dk, mark, tp_partial, is_long, entry_px, new_sl_qty,
        )
        self.store.log_admin_action(
            "breakeven_move", actor_ip=None,
            details={"alert_dedup_key": dk,
                     "trigger": "1R_trail",
                     "mark_at_trigger": mark,
                     "tp_partial": tp_partial,
                     "entry_price": entry_px,
                     "qty_at_be": new_sl_qty,
                     "old_sl_oid": sl_oid,
                     "new_sl_oid": new_sl.exchange_order_id},
        )
        # Discord ping — same event name as the TP1-triggered BE move,
        # so the notification UX is uniform.
        try:
            self._fire_notify(row, "sl_to_be", {
                "Trigger": "1R trail (mark reached partial)",
                "Mark": f"${mark:,.4f}",
                "SL now": f"${entry_px:,.4f} (BE)",
                "Qty": f"{new_sl_qty:.6f}",
            })
        except Exception:
            log.exception("BE-1R: notify dispatch failed for %s", dk)

    async def _maybe_profit_lock_sl(self, row: dict, live_cfg: dict,
                                      client: Any | None = None) -> None:
        """Profit-lock rung ABOVE the BE ladder: when mark reaches
        +trigger_r×R (default operator config: 1.25R), cancel the resting
        SL and re-place it at +level_r×R (e.g. 0.75R) so an in-the-money
        runner can no longer round-trip to a loss OR to flat.

        R unit is the ALERT's geometry (|tp_partial − entry| = 1R on the
        alert's intended stop), matching how the TP ladder was priced —
        NOT the live fill price, so the lock lands consistently with the
        resting TPs.

        Ratchet semantics: fires at most once (profit_locked flag), runs
        regardless of be_moved (a 1R BE-move upgrades to the lock when
        price reaches the trigger), and on success sets be_moved=1 too so
        neither BE handler can ever move the SL back DOWN to entry.

        Same protection-loss discipline as the BE moves: if the old SL
        cancel isn't acked we abort (avoid double SL); if the new
        placement fails after a successful cancel we log a CRITICAL
        audit row — position temporarily unprotected."""
        if client is None:
            client = self.client
        if row.get("network") == "paper" or client is None:
            return
        if row.get("status") != "filled":
            return
        if row.get("profit_locked"):
            return
        sl_oid = row.get("sl_oid")
        if not sl_oid:
            return
        trigger_r = live_cfg.get("profit_lock_trigger_r")
        level_r = live_cfg.get("profit_lock_level_r")
        try:
            trigger_r = float(trigger_r) if trigger_r is not None else None
            level_r = float(level_r) if level_r is not None else None
        except (TypeError, ValueError):
            return
        if not trigger_r or level_r is None or level_r <= 0 or level_r >= trigger_r:
            return  # disabled or misconfigured — never act on a bad pair
        dk = row.get("alert_dedup_key")
        if not dk:
            return
        try:
            with self.store._conn() as c:
                a = c.execute(
                    "SELECT tp_partial, side, entry FROM alerts "
                    "WHERE dedup_key = ?", [dk]).fetchone()
        except Exception:
            log.exception("profit-lock: alerts lookup failed for dk=%s", dk)
            return
        if not a or a["tp_partial"] is None or a["entry"] is None:
            return
        alert_entry = float(a["entry"])
        r_unit = abs(float(a["tp_partial"]) - alert_entry)
        if r_unit <= 0:
            return
        side = (a["side"] or row.get("side") or "").upper()
        if side in ("LONG", "BUY"):
            is_long = True
        elif side in ("SHORT", "SELL"):
            is_long = False
        else:
            return
        coin = row.get("symbol", "")
        try:
            mark = await client.get_mark_price(coin)
        except Exception:
            log.exception("profit-lock: get_mark_price failed for %s", coin)
            return
        if mark is None or mark <= 0:
            return
        mark = float(mark)
        if is_long:
            trigger_px = alert_entry + trigger_r * r_unit
            lock_px = alert_entry + level_r * r_unit
            if mark < trigger_px:
                return
        else:
            trigger_px = alert_entry - trigger_r * r_unit
            lock_px = alert_entry - level_r * r_unit
            if mark > trigger_px:
                return
        # Size the new SL to the live position (TPs may have partially
        # filled), same as the BE moves.
        try:
            positions = await client.list_open_positions()
        except Exception:
            log.exception("profit-lock: list_open_positions failed")
            return
        current_szi = 0.0
        for p in (positions or []):
            if str(p.get("coin", "")) == coin:
                try:
                    current_szi = abs(float(p.get("szi", 0) or 0))
                except (TypeError, ValueError):
                    current_szi = 0.0
                break
        if current_szi <= 0:
            return
        original_qty = float(row.get("qty") or 0)
        new_sl_qty = min(current_szi, original_qty) if original_qty > 0 else current_szi
        close_is_buy = (row.get("side") == "SELL")
        try:
            cancelled = await client.cancel_order(coin, sl_oid)
        except Exception:
            log.exception("profit-lock: cancel of old SL=%s failed", sl_oid)
            return
        if not cancelled:
            log.warning("profit-lock: HL did not ack cancel of SL=%s — "
                          "aborting to avoid double-SL", sl_oid)
            return
        try:
            new_sl = await client.place_trigger_order(
                coin=coin, close_side_is_buy=close_is_buy,
                qty=new_sl_qty, trigger_px=lock_px,
                tpsl="sl", is_market=True,
            )
        except Exception:
            log.exception("profit-lock: place new SL failed — position "
                            "UNPROTECTED (old SL cancelled). Manual "
                            "intervention required.")
            self.store.log_admin_action(
                "profit_lock_lost_protection", actor_ip=None,
                details={"alert_dedup_key": dk, "coin": coin,
                         "qty": new_sl_qty, "cancelled_sl": sl_oid,
                         "lock_px": lock_px},
                result="critical",
            )
            return
        if new_sl.status not in ("open", "filled"):
            log.error("profit-lock: new SL placement returned %s: %s — "
                       "position UNPROTECTED", new_sl.status, new_sl.error_msg)
            self.store.log_admin_action(
                "profit_lock_lost_protection", actor_ip=None,
                details={"alert_dedup_key": dk,
                         "new_sl_status": new_sl.status,
                         "error": new_sl.error_msg},
                result="critical",
            )
            return
        # be_moved=1 alongside profit_locked so the BE handlers can never
        # downgrade the SL back to entry afterwards.
        self.store.update_live_order(
            row["id"],
            sl_oid=new_sl.exchange_order_id,
            profit_locked=1,
            be_moved=1,
        )
        row["profit_locked"] = 1
        row["be_moved"] = 1
        row["sl_oid"] = new_sl.exchange_order_id
        log.warning(
            "profit-lock complete for %s: mark=$%.4f reached +%.2fR — SL "
            "moved to $%.4f (+%.2fR) for qty %.6f",
            dk, mark, trigger_r, lock_px, level_r, new_sl_qty,
        )
        self.store.log_admin_action(
            "profit_lock_move", actor_ip=None,
            details={"alert_dedup_key": dk,
                     "trigger_r": trigger_r, "level_r": level_r,
                     "mark_at_trigger": mark, "lock_px": lock_px,
                     "qty": new_sl_qty, "old_sl_oid": sl_oid,
                     "new_sl_oid": new_sl.exchange_order_id},
        )
        try:
            self._fire_notify(row, "sl_to_be", {
                "Trigger": f"profit lock (mark reached +{trigger_r:g}R)",
                "Mark": f"${mark:,.4f}",
                "SL now": f"${lock_px:,.4f} (+{level_r:g}R locked)",
                "Qty": f"{new_sl_qty:.6f}",
            })
        except Exception:
            log.exception("profit-lock: notify dispatch failed for %s", dk)

    # ------------------------------------------------------------------
    # Breakeven-on-TP1: move SL to entry after first TP fills (Phase B5)
    # ------------------------------------------------------------------
    async def _maybe_move_sl_to_breakeven(self, row: dict,
                                            open_oids: set[str],
                                            client: Any | None = None) -> None:
        """When TP1 fills, cancel the original SL and place a new SL at the
        entry price for the remaining position size. Per CLAUDE.md risk
        rule. Idempotent — only fires once per live_order (be_moved flag).

        Conditions for the move:
          * be_moved not yet set
          * Both sl_oid and tp1_oid exist (bracket was placed)
          * SL oid is still in open_oids (still resting on exchange)
          * TP1 oid is NOT in open_oids (fired or cancelled)
          * TP1 status is actually 'filled' (not cancelled)

        If any condition fails, the move is skipped silently — caller
        retries next tick. Paper-mode rows are skipped (no real bracket
        to manipulate).
        """
        if client is None:
            client = self.client
        if row.get("network") == "paper" or client is None:
            return
        sl_oid = row.get("sl_oid")
        tp1_oid = row.get("tp1_oid")
        if not sl_oid or not tp1_oid:
            return
        if sl_oid not in open_oids:
            return  # SL already fired or gone — too late
        if tp1_oid in open_oids:
            return  # TP1 hasn't resolved yet
        # TP1 oid no longer resting. Confirm it actually filled via
        # user_fills (NOT query_order_status — that endpoint returns
        # inconsistent shapes for triggered orders; HL creates a child
        # market order under a different oid for trigger executions, and
        # the trigger's own status may not show 'filled' even though it
        # executed. Using user_fills with parentOid matching catches
        # both direct and trigger-child fills reliably).
        opened_ms = self._opened_at_ms(row)
        try:
            fills_tp1 = await client.get_fills_for_oids([tp1_oid], opened_ms)
        except Exception:
            log.exception("BE move: get_fills_for_oids failed for tp1_oid=%s", tp1_oid)
            return
        original_qty = float(row.get("qty") or 0)
        coin = row.get("symbol", "")
        tp1_filled_qty = 0.0
        tp1_avg_px = 0.0
        if fills_tp1:
            # Aggregate filled qty + avg fill price from user_fills
            weighted_px = 0.0
            for f in fills_tp1:
                try:
                    sz = float(f.get("sz") or 0)
                    px = float(f.get("px") or 0)
                except (TypeError, ValueError):
                    continue
                tp1_filled_qty += sz
                weighted_px += sz * px
            if tp1_filled_qty > 0:
                tp1_avg_px = weighted_px / tp1_filled_qty
        if tp1_filled_qty <= 0:
            # FALLBACK: user_fills_by_time has a finite response window
            # and aged-out TP1 fills (or fills the API truncated) won't
            # show up. The reliable secondary signal is HL position
            # size: if the current szi is smaller than our original
            # qty, partial closes MUST have happened — including TP1.
            # Without this fallback, BE-move silently skips on older
            # positions and the SL stays at the original price.
            try:
                positions = await client.list_open_positions()
            except Exception:
                log.exception("BE move fallback: list_open_positions failed")
                return
            current_szi = 0.0
            for p in (positions or []):
                if str(p.get("coin", "")) == coin:
                    try:
                        current_szi = abs(float(p.get("szi", 0) or 0))
                    except (TypeError, ValueError):
                        current_szi = 0.0
                    break
            # 0.1% rounding tolerance — don't BE-move on noise.
            if current_szi <= 0 or current_szi >= original_qty * 0.999:
                return  # genuinely no partial fill (or position fully closed)
            tp1_filled_qty = original_qty - current_szi
            tp1_avg_px = float(row.get("tp1") or 0)
            log.warning(
                "BE move fallback: %s tp1_oid=%s has no user_fills but "
                "HL position size %.6f < original %.6f — inferring "
                "TP1-equivalent filled qty %.6f from position delta",
                row.get("alert_dedup_key"), tp1_oid,
                current_szi, original_qty, tp1_filled_qty,
            )
        fill = {"filled_qty": tp1_filled_qty, "avg_fill_price": tp1_avg_px}

        # Compute remaining qty + new SL price.
        original_qty = float(row.get("qty") or 0)
        tp1_filled_qty = float(fill["filled_qty"])
        qty_remaining = original_qty - tp1_filled_qty
        if qty_remaining <= 0:
            log.warning("BE move: qty_remaining=%.6f <= 0 (original=%.6f tp1_filled=%.6f) — "
                         "skipping move, position effectively closed",
                         qty_remaining, original_qty, tp1_filled_qty)
            return
        coin = row.get("symbol", "")
        # Entry side: 'BUY' for LONG. Closing leg is the opposite.
        close_is_buy = (row.get("side") == "SELL")
        # SL target = original entry. Prefer actual fill price (more
        # accurate breakeven) over the limit price (target).
        entry_px = float(row.get("avg_fill_price") or row.get("price") or 0)
        if entry_px <= 0:
            return

        # Cancel old SL first.
        try:
            cancelled = await client.cancel_order(coin, sl_oid)
        except Exception:
            log.exception("BE move: cancel of old SL=%s failed", sl_oid)
            return
        if not cancelled:
            log.warning("BE move: HL did not ack cancel of SL=%s — aborting move "
                         "to avoid double-SL", sl_oid)
            return

        # Place new SL at entry price.
        try:
            new_sl = await client.place_trigger_order(
                coin=coin, close_side_is_buy=close_is_buy,
                qty=qty_remaining, trigger_px=entry_px,
                tpsl="sl", is_market=True,
            )
        except Exception:
            log.exception("BE move: place new SL failed — position now UNPROTECTED "
                           "(old SL cancelled, new SL failed). Manual intervention.")
            # Audit this loudly — operator must close the position or rearm.
            self.store.log_admin_action(
                "be_move_lost_protection", actor_ip=None,
                details={"alert_dedup_key": row.get("alert_dedup_key"),
                         "coin": coin, "qty_remaining": qty_remaining,
                         "cancelled_sl": sl_oid},
                result="critical",
            )
            return
        if new_sl.status not in ("open", "filled"):
            log.error("BE move: new SL placement returned %s: %s — position UNPROTECTED",
                      new_sl.status, new_sl.error_msg)
            self.store.log_admin_action(
                "be_move_lost_protection", actor_ip=None,
                details={"alert_dedup_key": row.get("alert_dedup_key"),
                         "new_sl_status": new_sl.status,
                         "error": new_sl.error_msg},
                result="critical",
            )
            return

        # Success — persist new oid + flag.
        self.store.update_live_order(
            row["id"],
            sl_oid=new_sl.exchange_order_id,
            be_moved=1,
        )
        log.warning(
            "BE move complete for %s: SL cancelled, new SL at entry $%.4f for "
            "remaining qty %.6f (TP1 took %.6f at $%.4f)",
            row.get("alert_dedup_key"), entry_px, qty_remaining,
            tp1_filled_qty, fill.get("avg_fill_price"),
        )
        self.store.log_admin_action(
            "breakeven_move", actor_ip=None,
            details={"alert_dedup_key": row.get("alert_dedup_key"),
                     "entry_price": entry_px,
                     "tp1_qty": tp1_filled_qty,
                     "remaining_qty": qty_remaining,
                     "old_sl_oid": sl_oid,
                     "new_sl_oid": new_sl.exchange_order_id},
        )
        # Discord ping: TP1 hit + SL moved to BE. Operator can mentally
        # mark risk-off; the runner is now playing with house money.
        try:
            avg_fill = fill.get("avg_fill_price")
            tp1_extras = {
                "TP1 fill": (f"${float(avg_fill):,.4f}"
                              if avg_fill is not None else None),
                "TP1 qty": f"{tp1_filled_qty:.6f}",
                "SL now": f"${entry_px:,.4f} (BE)",
                "Runner qty": f"{qty_remaining:.6f}",
            }
            self._fire_notify(row, "tp1_hit",
                                 {k: v for k, v in tp1_extras.items() if v})
            self._fire_notify(row, "sl_to_be", None)
        except Exception:
            log.exception("BE move: notify dispatch failed for %s",
                            row.get("alert_dedup_key"))

    def _intended_sl_price(self, row: dict, live_cfg: dict,
                            alert: Any) -> float | None:
        """Best-reconstruction of where the SL SHOULD currently sit:
        profit-locked rows at the lock level (alert geometry x current
        knobs), BE-moved rows at entry, everything else at the original
        SL. An approximate rung beats a naked position — heals are
        audited loudly either way."""
        sgn = 1.0 if row.get("side") == "BUY" else -1.0
        if row.get("profit_locked") and alert is not None:
            try:
                level_r = float(live_cfg.get("profit_lock_level_r") or 0)
            except (TypeError, ValueError):
                level_r = 0.0
            try:
                if (level_r > 0 and alert["tp_partial"] is not None
                        and alert["entry"] is not None):
                    entry = float(alert["entry"])
                    r_unit = abs(float(alert["tp_partial"]) - entry)
                    if r_unit > 0:
                        return entry + sgn * level_r * r_unit
            except (KeyError, TypeError, ValueError, IndexError):
                pass
        if row.get("be_moved"):
            be = row.get("avg_fill_price") or row.get("price")
            try:
                if be:
                    return float(be)
            except (TypeError, ValueError):
                pass
        sl = row.get("sl")
        if not sl and alert is not None:
            try:
                sl = alert["sl"]
            except (KeyError, TypeError, IndexError):
                sl = None
        try:
            return float(sl) if sl else None
        except (TypeError, ValueError):
            return None

    async def _heal_missing_bracket_legs(self, row: dict,
                                         open_oids: set[str],
                                         position_abs_szi: float,
                                         client: Any | None = None) -> None:
        """Re-place SL/TP legs that should be protecting a live position
        but aren't on the exchange.

        A leg is a heal candidate when its oid is recorded but no longer
        resting, or was never recorded at all (placement rejected — the
        poisoned-meta/429 incident class). Every dead-oid candidate is
        verified against user_fills first: a leg that actually FILLED is
        never touched (tps_hit / the close path own its bookkeeping), and
        a fills-query failure aborts the sweep — never re-place blind.

        Heals are placed in TRIGGER form (the maker-TP converter upgrades
        TP1/TP2 next tick under its own budget checks). SL sizing follows
        the BE/profit-lock convention: min(live position, original qty).
        A healed SL writes a CRITICAL audit row (the position was naked);
        a healed TP writes a warn row. Live knob: engine_state.
        bracket_heal — NULL/1 = on (default), 0 = off.

        Caller guarantees: entry filled, position alive on our side with
        a trusted read. Internal guards: paper rows, client capability,
        and a minimum row age (engine may legitimately still be placing
        brackets for a fresh row; open_orders snapshots lag)."""
        if client is None:
            client = self.client
        if row.get("network") == "paper" or client is None:
            return
        if not callable(getattr(client, "place_trigger_order", None)):
            return
        try:
            live_cfg = self.store.get_engine_config()
        except Exception:
            return
        bh = live_cfg.get("bracket_heal")
        if bh is not None and not bh:
            return  # explicitly disabled
        if self._row_age_seconds(row) < BRACKET_HEAL_MIN_AGE_SECONDS:
            return
        dk = row.get("alert_dedup_key")
        coin = row.get("symbol", "")
        if not dk or not coin or position_abs_szi <= 0:
            return
        tps_hit = int(row.get("tps_hit") or 0)
        legs = (("sl", 0), ("tp1", 1), ("tp2", 2), ("tp3", 4))
        candidates: list[tuple[str, int, str | None]] = []
        for leg, bit in legs:
            if bit and (tps_hit & bit):
                continue  # TP already filled
            oid = row.get(f"{leg}_oid")
            if oid and str(oid) in open_oids:
                continue  # resting — healthy
            candidates.append((leg, bit, str(oid) if oid else None))
        if not candidates:
            return
        # Dead-oid candidates may have just filled (snapshot lag / fill in
        # flight). Verify via fills; on ANY doubt, do nothing this tick.
        oids_to_verify = [oid for _, _, oid in candidates if oid]
        filled_oids: set[str] = set()
        if oids_to_verify:
            try:
                fills = await client.get_fills_for_oids(
                    oids_to_verify, self._opened_at_ms(row))
            except Exception:
                log.exception("bracket-heal: fills verification failed "
                              "for %s — skipping this tick", dk)
                return
            for f in fills or []:
                filled_oids.add(str(f.get("oid") or ""))
                filled_oids.add(str(f.get("parentOid") or ""))
        try:
            with self.store._conn() as c:
                alert = c.execute(
                    "SELECT entry, sl, tp1, tp2, tp3, tp_partial FROM alerts "
                    "WHERE dedup_key = ?", [dk]).fetchone()
        except Exception:
            alert = None
        total = float(row.get("qty") or 0)
        close_is_buy = (row.get("side") == "SELL")
        tp_qty = {"tp1": round(total * 0.50, 6),
                  "tp2": round(total * 0.25, 6),
                  "tp3": total}  # trigger-form over-size, sweeps dust
        for leg, bit, oid in candidates:
            if oid and oid in filled_oids:
                continue  # it filled — bookkeeping paths own it
            if leg == "sl":
                px = self._intended_sl_price(row, live_cfg, alert)
                qty = (min(position_abs_szi, total)
                       if total > 0 else position_abs_szi)
                tpsl = "sl"
                severity = "critical"  # the position was NAKED
            else:
                px = None
                if alert is not None:
                    try:
                        px = float(alert[leg] or 0) or None
                    except (KeyError, TypeError, ValueError, IndexError):
                        px = None
                qty = tp_qty[leg]
                tpsl = "tp"
                severity = "warn"
            if not px or px <= 0 or qty <= 0:
                continue
            try:
                res = await client.place_trigger_order(
                    coin=coin, close_side_is_buy=close_is_buy,
                    qty=qty, trigger_px=px, tpsl=tpsl, is_market=True)
            except Exception:
                res = None
                log.exception("bracket-heal: re-place of %s errored for %s",
                              leg, dk)
            ok = (res is not None and res.status in ("open", "filled")
                  and res.exchange_order_id)
            if ok:
                updates: dict[str, Any] = {f"{leg}_oid": res.exchange_order_id}
                if bit:
                    # If this leg had been maker-converted before dying,
                    # clear its bit so the converter re-upgrades it.
                    tps_maker = int(row.get("tps_maker") or 0)
                    if tps_maker & bit:
                        tps_maker &= ~bit
                        updates["tps_maker"] = tps_maker
                        row["tps_maker"] = tps_maker
                self.store.update_live_order(row["id"], **updates)
                row[f"{leg}_oid"] = res.exchange_order_id
                log.warning(
                    "bracket-heal: re-placed %s for %s at %.6g qty %.6g "
                    "(old oid=%s)", leg, dk, px, qty, oid)
            self.store.log_admin_action(
                "bracket_leg_healed" if ok else "bracket_heal_failed",
                actor_ip=None,
                details={"alert_dedup_key": dk, "coin": coin, "leg": leg,
                         "px": px, "qty": qty, "old_oid": oid,
                         "new_oid": res.exchange_order_id if ok else None,
                         "error": (getattr(res, "error_msg", None)
                                   if res is not None else "exception")},
                result=severity if ok else "critical",
            )

    async def _maybe_convert_tps_to_maker(self, row: dict,
                                           open_oids: set[str],
                                           position_abs_szi: float,
                                           client: Any | None = None) -> None:
        """Convert the TP1/TP2 trigger legs of a FILLED entry to resting
        reduce-only maker limit orders at the same prices.

        Why: trigger TPs execute as market on fire = taker fee (~3x maker)
        plus trigger slippage, so a "2R" winner nets ~1.90R. A resting
        limit fills as maker at the exact price. Fees are the one part of
        the loss-overshoot/win-undershoot drag that is actually fixable —
        the SL must stay a trigger-market, but TPs don't need to trigger.

        Per-leg protocol (idempotent via the tps_maker bitmap, bit 0=TP1,
        bit 1=TP2):
          1. Skip legs already converted, already filled, missing, or no
             longer resting (a fill in flight — _update_tps_hit owns it).
          2. Budget check: resting reduce-only orders must never sum past
             the live position (HL rejects/trims the excess, unlike
             dormant triggers) — skip a leg that would exceed it.
          3. Cancel the trigger; an un-acked cancel aborts the leg (it
             probably just filled).
          4. Place the maker limit. On failure RE-PLACE the original
             trigger so the leg is never lost; if even that fails, write
             a CRITICAL audit row — the position still has its SL, only
             upside automation for that leg is gone.

        Live knob: engine_state.maker_tps — NULL/1 = on (default-on by
        design), 0 = off. Paper rows never convert."""
        if client is None:
            client = self.client
        if row.get("network") == "paper" or client is None:
            return
        # Capability guard BEFORE any cancel: never take a trigger down
        # unless this client can place the maker replacement.
        if not callable(getattr(client, "place_reduce_only_limit", None)):
            return
        tps_maker = int(row.get("tps_maker") or 0)
        tps_hit = int(row.get("tps_hit") or 0)
        if (tps_maker | tps_hit) & 3 == 3:
            return  # both legs already converted or filled
        try:
            live_cfg = self.store.get_engine_config()
            mk = live_cfg.get("maker_tps")
        except Exception:
            mk = None
        if mk is not None and not mk:
            return  # explicitly disabled
        dk = row.get("alert_dedup_key")
        coin = row.get("symbol", "")
        if not dk or not coin:
            return
        try:
            with self.store._conn() as c:
                a = c.execute(
                    "SELECT tp1, tp2 FROM alerts WHERE dedup_key = ?",
                    [dk]).fetchone()
        except Exception:
            log.exception("maker-tp: alerts lookup failed for dk=%s", dk)
            return
        if not a:
            return
        total = float(row.get("qty") or 0)
        if total <= 0:
            return
        # Same leg math as the engine's bracket placement (50/25).
        legs = (
            ("tp1", 1, round(total * 0.50, 6), a["tp1"]),
            ("tp2", 2, round(total * 0.25, 6), a["tp2"]),
        )
        close_is_buy = (row.get("side") == "SELL")
        # Reduce-only budget: start with legs ALREADY converted and still
        # resting (their limits count against the position).
        resting_sum = 0.0
        for leg, bit, leg_qty, _px in legs:
            if (tps_maker & bit) and not (tps_hit & bit):
                resting_sum += leg_qty
        converted: list[str] = []
        for leg, bit, leg_qty, tp_px in legs:
            if (tps_maker & bit) or (tps_hit & bit):
                continue
            oid = row.get(f"{leg}_oid")
            if not oid or str(oid) not in open_oids:
                continue  # never placed, or left the book (fill in flight)
            try:
                tp_px = float(tp_px or 0)
            except (TypeError, ValueError):
                continue
            if tp_px <= 0 or leg_qty <= 0:
                continue
            if resting_sum + leg_qty > position_abs_szi * (1 + 1e-6):
                # Partial fill: a resting limit this size would breach
                # HL's reduce-only budget. Leave the trigger (dormant
                # triggers are exempt); retry once the position grows or
                # earlier legs fill.
                continue
            try:
                cancelled = await client.cancel_order(coin, str(oid))
            except Exception:
                log.exception("maker-tp: cancel of %s=%s failed (%s)",
                              leg, oid, coin)
                continue
            if not cancelled:
                continue  # probably just filled — fills observer owns it
            try:
                res = await client.place_reduce_only_limit(
                    coin=coin, close_side_is_buy=close_is_buy,
                    qty=leg_qty, limit_px=tp_px)
            except Exception:
                res = None
                log.exception("maker-tp: limit placement errored for %s (%s)",
                              leg, coin)
            if (res is not None and res.status in ("open", "filled")
                    and res.exchange_order_id):
                tps_maker |= bit
                self.store.update_live_order(
                    row["id"], tps_maker=tps_maker,
                    **{f"{leg}_oid": res.exchange_order_id})
                row[f"{leg}_oid"] = res.exchange_order_id
                row["tps_maker"] = tps_maker
                resting_sum += leg_qty
                converted.append(leg)
                continue
            # Limit failed after an acked cancel — restore the original
            # trigger form so the leg survives (and retries next tick).
            try:
                restore = await client.place_trigger_order(
                    coin=coin, close_side_is_buy=close_is_buy,
                    qty=leg_qty, trigger_px=tp_px, tpsl="tp", is_market=True)
            except Exception:
                restore = None
                log.exception("maker-tp: trigger restore errored for %s (%s)",
                              leg, coin)
            if (restore is not None and restore.status in ("open", "filled")
                    and restore.exchange_order_id):
                self.store.update_live_order(
                    row["id"], **{f"{leg}_oid": restore.exchange_order_id})
                row[f"{leg}_oid"] = restore.exchange_order_id
            else:
                log.error("maker-tp: %s leg LOST for %s — cancel acked but "
                          "neither limit nor restore placed", leg, dk)
                self.store.log_admin_action(
                    "maker_tp_leg_lost", actor_ip=None,
                    details={"alert_dedup_key": dk, "leg": leg, "coin": coin,
                             "qty": leg_qty, "tp_px": tp_px,
                             "cancelled_oid": str(oid),
                             "limit_error": getattr(res, "error_msg", None)
                             if res is not None else "exception"},
                    result="critical",
                )
        if converted:
            log.info("maker-tp: converted %s to resting maker limits for %s",
                     "+".join(converted), dk)
            self.store.log_admin_action(
                "maker_tp_convert", actor_ip=None,
                details={"alert_dedup_key": dk, "coin": coin,
                         "legs": converted},
                result="ok",
            )

    async def _update_tps_hit(self, row: dict,
                                open_oids: set[str],
                                client: Any | None = None) -> None:
        """Persist a bitmap of which TPs filled so the dashboard can render
        ✅TP1/✅TP2/✅TP3 badges without re-querying HL on every refresh.

        Bit 0 = TP1, bit 1 = TP2, bit 2 = TP3. Idempotent — only writes
        when at least one new bit is added. For each TP whose oid has
        left the open book we confirm via user_fills (with parentOid
        matching to catch trigger-child fills) that it actually filled
        vs was cancelled. CRITICAL: must NOT use query_order_status —
        that endpoint returns inconsistent shapes for triggered orders
        (HL creates a child market order under a different oid; the
        trigger's own status may not say 'filled' even though it did).
        """
        if client is None:
            client = self.client
        if client is None:
            return
        current = int(row.get("tps_hit") or 0)
        new_bits = current
        # Batch the fills query: pull once for all TP oids of this row
        # that left the book and aren't already recorded as hit.
        oids_to_check: list[tuple[int, str]] = []
        for idx, leg in enumerate(("tp1", "tp2", "tp3")):
            bit = 1 << idx
            if new_bits & bit:
                continue
            oid = row.get(f"{leg}_oid")
            if not oid or oid in open_oids:
                continue
            oids_to_check.append((bit, str(oid)))
        if not oids_to_check:
            return
        opened_ms = self._opened_at_ms(row)
        try:
            fills = await client.get_fills_for_oids(
                [oid for _, oid in oids_to_check], opened_ms)
        except Exception:
            log.exception("_update_tps_hit: get_fills_for_oids failed id=%s",
                          row.get("id"))
            return
        # Mark every (bit, oid) that has at least one fill recorded
        # against it as parent or direct oid.
        seen = set()
        for f in fills:
            seen.add(str(f.get("oid") or ""))
            seen.add(str(f.get("parentOid") or ""))
        for bit, oid in oids_to_check:
            if oid in seen:
                new_bits |= bit
        if new_bits != current:
            self.store.update_live_order(row["id"], tps_hit=new_bits)
            # Discord pings for newly-fired TP bits. Fire on bit 0 too —
            # the BE-trail-at-1R path sets be_moved=1 BEFORE TP1 actually
            # fills, so the legacy TP1-fill BE handler short-circuits and
            # never gets to fire tp1_hit. Result: TP1 fills go silent.
            # Idempotency (mark_discord_event_notified) ensures double-
            # fires don't happen when the TP1-fill BE handler also
            # attempts the same event.
            try:
                newly_set = new_bits & ~current
                if newly_set & 1:  # TP1
                    self._fire_notify(row, "tp1_hit", None)
                if newly_set & 2:  # TP2
                    self._fire_notify(row, "tp2_hit", None)
                if newly_set & 4:  # TP3
                    self._fire_notify(row, "tp3_hit", None)
            except Exception:
                log.exception("_update_tps_hit: notify dispatch failed for %s",
                                row.get("alert_dedup_key"))

    def _all_protection_done(self, row: dict, open_oids: set[str]) -> bool:
        """True iff the bracket was placed AND none of its SL/TP oids are
        still resting on the exchange — i.e. the bracket fully resolved.

        CRITICAL: returns False when NO protection oids are recorded on
        the row. That state means 'brackets not placed yet' — the engine
        persists the entry row first (sl_oid/tp_oids NULL), then places +
        records the bracket oids a moment later. A reconciler tick landing
        in that window would otherwise see a freshly-filled entry with no
        resting protection and vacuously return True → the trade gets
        classified 'closed' and written as outcome=UNKNOWN the instant it
        opens. This is the recurring 'trade came in then immediately
        closed/unknown' bug. No bracket recorded => not resolved => keep
        the row 'filled' and watch it; the engine will record the oids on
        a subsequent tick (or the external-close path handles a genuine
        no-bracket close via the szi check)."""
        protection_oids = [row.get(k) for k in
                           ("sl_oid", "tp1_oid", "tp2_oid", "tp3_oid") if row.get(k)]
        if not protection_oids:
            return False
        for oid in protection_oids:
            if oid in open_oids:
                return False
        return True

    # ------------------------------------------------------------------
    # Unfilled-limit timeout (Phase B7)
    # ------------------------------------------------------------------
    _TF_SECONDS = {"1m": 60, "5m": 300, "15m": 900, "30m": 1800,
                   "1h": 3600, "4h": 14400, "1d": 86400}

    def _is_unfilled_expired(self, row: dict, mult: float) -> bool:
        """True iff this unfilled-limit row is older than mult × TF
        interval. Falls back to looking up TF from the alerts table
        if the row's timeframe column is NULL (legacy rows + the
        startup backfill should already handle this, but belt-and-
        suspenders)."""
        tf = row.get("timeframe")
        if not tf:
            tf = self._lookup_tf_from_alerts(row.get("alert_dedup_key"))
            if tf:
                # Cache it onto the row so future iterations are fast,
                # AND persist to the table.
                try:
                    self.store.update_live_order(row["id"], timeframe=tf)
                    row["timeframe"] = tf
                except Exception:
                    log.exception("backfill timeframe on row %s failed", row.get("id"))
        if not tf or tf not in self._TF_SECONDS:
            return False
        timeout_s = self._TF_SECONDS[tf] * mult
        if timeout_s <= 0:
            return False
        age = self._row_age_seconds(row)
        return age > timeout_s

    # Residual is "dust" only if it's a sliver left over from qty
    # rounding on the 1/3 TP split + HL lot size. Anything bigger than
    # this notional is a REAL position and must not be auto-closed.
    # Cap matches the conservative bound used by /admin/cleanup_residual_dust.
    RESIDUAL_DUST_MAX_USD = 5.0

    async def _cleanup_residual_dust(self, row: dict, szi: float,
                                       client: Any) -> None:
        """When a trade's bracket has fully resolved on HL but a tiny
        residual position remains (qty rounding from the 1/3 TP split +
        HL lot size), close it via reduce-only market order.

        Idempotent: HL will reject the order if position is already
        zero. Safe to call repeatedly.

        szi > 0 = LONG residual (close with SELL)
        szi < 0 = SHORT residual (close with BUY)

        DOUBLE-SAFETY GUARDS (added after a reconciler-classification
        race market-closed a brand-new live position):
          1. Skip if the row is younger than EXTERNAL_CLOSE_GRACE_SECONDS.
             A real residual happens AFTER the bracket fires, which is
             always > grace_seconds after placement. A fresh row hitting
             this path means we got a false-positive close upstream —
             refuse to market-close.
          2. Skip if the position notional exceeds RESIDUAL_DUST_MAX_USD.
             This is the explicit cap from the manual endpoint; we apply
             it here too so a misclassified live position can't be
             treated as 'dust'.
        Either guard would have prevented the user-reported incident.
        """
        coin = row.get("symbol", "")
        if not coin:
            return
        qty = abs(szi)
        # Don't try to close below HL's minimum lot size — we'd just
        # get rejected. The dust will eventually decay (HL's risk
        # engine ignores sub-lot residuals).
        if qty < 1e-6:
            return
        if self._row_age_seconds(row) < EXTERNAL_CLOSE_GRACE_SECONDS:
            log.warning(
                "Residual dust cleanup BLOCKED: row id=%s (coin=%s sub=%s) "
                "is fresh (age<%.0fs) — refusing to market-close, this "
                "would close a live position not a real residual",
                row.get("id"), coin, row.get("sub_account_id"),
                EXTERNAL_CLOSE_GRACE_SECONDS,
            )
            return
        entry_px_for_notional = float(row.get("avg_fill_price")
                                      or row.get("price") or 0)
        if entry_px_for_notional > 0:
            notional = qty * entry_px_for_notional
            if notional > self.RESIDUAL_DUST_MAX_USD:
                log.warning(
                    "Residual dust cleanup BLOCKED: row id=%s (coin=%s "
                    "sub=%s) notional $%.2f exceeds dust cap $%.2f — "
                    "refusing to market-close, this is a real position",
                    row.get("id"), coin, row.get("sub_account_id"),
                    notional, self.RESIDUAL_DUST_MAX_USD,
                )
                return
        close_is_buy = szi < 0  # SHORT residual closes with BUY
        log.info(
            "Reconciler: cleaning up residual position %s/%s qty=%.8f szi=%.8f "
            "(coin=%s row_id=%s sub=%s)",
            coin, "BUY" if close_is_buy else "SELL", qty, szi,
            coin, row.get("id"), row.get("sub_account_id"),
        )
        try:
            result = await client.close_position_market(
                coin, close_is_buy, qty)
            if result.status in ("filled", "open"):
                log.info("Residual close ok: row_id=%s oid=%s",
                          row.get("id"), result.exchange_order_id)
                self.store.log_admin_action(
                    "residual_dust_closed", actor_ip=None,
                    details={
                        "row_id": row.get("id"),
                        "coin": coin, "qty": qty, "szi": szi,
                        "sub_account_id": row.get("sub_account_id"),
                        "oid": result.exchange_order_id,
                    },
                )
            else:
                log.warning(
                    "Residual close failed: row_id=%s status=%s err=%s",
                    row.get("id"), result.status, result.error_msg)
        except Exception:
            log.exception(
                "Reconciler: residual cleanup failed for row %s",
                row.get("id"))

    async def _try_cancel(self, symbol: str, oid: str,
                           client: Any | None = None) -> bool:
        """Wrap cancel_order with a try/except + truthiness check.
        Returns True only if HL acknowledged the cancel (status=='ok').

        client: sub-account client for sub-placed orders; falls back to
        self.client for master / tests."""
        if client is None:
            client = self.client
        if client is None:
            return False
        try:
            result = await client.cancel_order(symbol, oid)
            return bool(result)
        except Exception:
            log.exception("cancel of oid=%s on %s failed", oid, symbol)
            return False

    def _lookup_tf_from_alerts(self, dedup_key: str | None) -> str | None:
        if not dedup_key:
            return None
        try:
            with self.store._conn() as c:
                r = c.execute(
                    "SELECT timeframe FROM alerts WHERE dedup_key=?", [dedup_key]
                ).fetchone()
            return r["timeframe"] if r else None
        except Exception:
            return None

    def _alert_info_for_notify(self, row: dict) -> dict[str, Any]:
        """Build the symbol/side/timeframe context for an outcome
        notification's embed title. Reads from alerts table by
        dedup_key when row fields are missing."""
        info: dict[str, Any] = {
            "symbol": row.get("symbol"),
            "side": row.get("side"),
            "timeframe": row.get("timeframe"),
        }
        dk = row.get("alert_dedup_key")
        if dk and (not info["symbol"] or not info["side"] or not info["timeframe"]):
            try:
                with self.store._conn() as c:
                    r = c.execute(
                        "SELECT symbol, side, timeframe FROM alerts "
                        "WHERE dedup_key=?", [dk]
                    ).fetchone()
                if r:
                    info["symbol"] = info["symbol"] or r["symbol"]
                    info["side"] = info["side"] or r["side"]
                    info["timeframe"] = info["timeframe"] or r["timeframe"]
            except Exception:
                pass
        return info

    def _classify_close_event(self, outcome_pair: tuple | None,
                                 row: dict) -> str:
        """Map the reconciler's close outcome onto a Discord event name.

        WIN with TP3 bit set     → tp3_hit (full run)
        WIN with TP2 bit set     → tp2_hit (runner exited at TP2)
        WIN with TP1 bit + BE    → sl_at_be_hit (runner reversed to BE
                                                   after TP1 secured)
        WIN with TP1 only (no BE) → tp1_hit (clean exit at TP1,
                                                pre-runner-model)
        LOSS                      → sl_hit
        anything else             → sl_hit (default — explicit unknowns
                                              still ping so operator sees
                                              SOMETHING)
        """
        tps = int(row.get("tps_hit") or 0)
        be_moved = bool(row.get("be_moved"))
        outcome = (outcome_pair[0] if outcome_pair else "") or ""
        outcome = str(outcome).upper()
        if outcome == "WIN":
            if tps & 4:  # TP3
                return "tp3_hit"
            if tps & 2:  # TP2
                return "tp2_hit"
            if tps & 1:  # TP1
                # TP1 fired and runner is gone — distinguish "ran to BE"
                # from "clean TP1 exit (pre-runner convention)".
                return "sl_at_be_hit" if be_moved else "tp1_hit"
        # LOSS, MIXED, UNKNOWN — all surface as SL ping. MIXED means
        # at least one TP and the SL both filled, which from the
        # operator's POV reads more like an SL outcome.
        return "sl_hit"

    def _build_close_extras(self, outcome_pair: tuple | None,
                              row: dict) -> dict[str, Any]:
        """Compose the inline-field set for a close-event embed.
        Includes realized R, outcome label, and which TPs fired."""
        extras: dict[str, Any] = {}
        if outcome_pair:
            outcome, r_realized = outcome_pair[0], outcome_pair[1]
            if outcome:
                extras["Outcome"] = str(outcome)
            if r_realized is not None:
                try:
                    r_val = float(r_realized)
                    sign = "+" if r_val >= 0 else ""
                    extras["Realized R"] = f"{sign}{r_val:.2f}R"
                except (TypeError, ValueError):
                    pass
        tps = int(row.get("tps_hit") or 0)
        hit_legs = [name for bit, name in
                       ((1, "TP1"), (2, "TP2"), (4, "TP3")) if tps & bit]
        if hit_legs:
            extras["TPs hit"] = " · ".join(hit_legs)
        if row.get("be_moved"):
            extras["SL"] = "moved to BE after TP1"
        return extras

    def _fire_notify(self, row: dict, event: str,
                     extras: dict[str, Any] | None = None) -> None:
        """Schedule a Discord outcome notification for this row's alert
        as a fire-and-forget task. Wrapped so any failure (no dedup_key,
        Discord down, dashboard_store error) never propagates back into
        the reconciler tick."""
        dk = row.get("alert_dedup_key")
        if not dk:
            return
        info = self._alert_info_for_notify(row)
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(notify_outcome(
                self.store, dk, event, info, extras))
        except Exception:
            log.exception("notify_outcome dispatch failed for %s/%s", dk, event)

    async def _expire_unfilled(self, row: dict, ts: str,
                                client: Any | None = None) -> None:
        """Cancel an unfilled limit AND its brackets (SL + TP1/TP2/TP3)
        on HL, mark the row as 'expired', close the journal entry as
        'Time-out'. NO trades row written — no actual trade happened.

        Per-leg cancel results are tracked + audited so the operator
        can verify every leg actually died on HL. Silent cancel
        failures (HL returns ok=false or throws) get re-attempted once
        before being flagged in the error_msg.

        client: sub-account client for sub-placed rows."""
        if client is None:
            client = self.client
        symbol = row.get("symbol", "")
        # leg name -> oid (only legs with an oid)
        legs: dict[str, str] = {}
        if row.get("exchange_order_id"):
            legs["entry"] = str(row["exchange_order_id"])
        for leg in ("sl_oid", "tp1_oid", "tp2_oid", "tp3_oid"):
            if row.get(leg):
                legs[leg.replace("_oid", "")] = str(row[leg])

        results: dict[str, str] = {}  # leg -> 'ok' | 'failed' | 'no_client'
        if not client:
            log.warning("expire_unfilled: no client, skipping HL cancels")
            results = {k: "no_client" for k in legs}
        else:
            for leg, oid in legs.items():
                ok = await self._try_cancel(symbol, oid, client=client)
                if not ok:
                    # One retry — HL sometimes returns transient errors
                    ok = await self._try_cancel(symbol, oid, client=client)
                results[leg] = "ok" if ok else "failed"

        failed_legs = [k for k, v in results.items() if v == "failed"]
        err_msg = "unfilled limit timed out"
        if failed_legs:
            err_msg += f"; cancel failed: {','.join(failed_legs)}"

        self.store.update_live_order(
            row["id"],
            status="expired",
            last_reconciled_at=ts,
            closed_at=ts,
            error_msg=err_msg,
        )
        # Close the journal mirror so Open Positions drops the row.
        if self.journal_store is not None:
            try:
                self.journal_store.close_trade(
                    dedup_key=row["alert_dedup_key"],
                    result="Time-out",
                    r_realized=0.0,
                    close_price=0.0,
                    sub_account_id=row.get("sub_account_id"),
                    result_source="reconciler",
                )
            except Exception:
                log.exception("expire: journal close failed for %s",
                               row.get("alert_dedup_key"))
        log.warning(
            "Reconciler: expired unfilled limit %s/%s (id=%s) — "
            "age exceeded timeout. Cancels: %s",
            symbol, row.get("timeframe"), row.get("id"),
            results,
        )
        # Audit it so the operator can see the cancellation rate AND
        # confirm every bracket leg actually died.
        self.store.log_admin_action(
            "unfilled_limit_expired", actor_ip=None,
            details={
                "dedup_key": row.get("alert_dedup_key"),
                "symbol": symbol,
                "timeframe": row.get("timeframe"),
                "age_seconds": round(self._row_age_seconds(row), 1),
                "leg_cancels": results,
                "failed_legs": failed_legs,
            },
        )
        # Discord ping: limit timed out without filling. Closes the
        # narrative — operator knows the alert ran its course and
        # nothing further will happen on this dedup_key.
        try:
            self._fire_notify(row, "unfilled_expired", {
                "Age": f"{int(self._row_age_seconds(row))}s",
            })
        except Exception:
            log.exception("unfilled_expired: notify dispatch failed for %s",
                            row.get("alert_dedup_key"))

    def _row_age_seconds(self, row: dict) -> float:
        try:
            placed = datetime.fromisoformat(row["placed_at"].replace("Z", "+00:00"))
        except Exception:
            return 0.0
        return (datetime.now(timezone.utc) - placed).total_seconds()

    def _opened_at_ms(self, row: dict) -> int:
        """Best-effort millisecond timestamp of when the position opened,
        for scoping user_fills queries. Falls back to placed_at (entry
        order placement) when avg_fill_time isn't on the row. 10-minute
        grace pre-roll catches fills that landed just before the
        timestamp due to clock skew."""
        for key in ("opened_at", "placed_at"):
            ts = row.get(key)
            if not ts:
                continue
            try:
                dt = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
                return int((dt - timedelta(minutes=10)).timestamp() * 1000)
            except Exception:
                continue
        return 0

    # ------------------------------------------------------------------
    # Engine-trade -> trades table writeback (Phase B5)
    # ------------------------------------------------------------------
    def _close_journal_entry(self, row: dict,
                              outcome_pair: tuple | None,
                              now_iso: str, extras: dict[str, Any]) -> None:
        """Mirror the live_order close into the journal so the Open
        Positions dashboard section reflects exchange truth. Best-effort —
        a failure here doesn't propagate (the live_orders + trades rows
        are already correct, the journal mirror is just for UI sync).

        outcome_pair: (outcome, r_realized) or (outcome, r_realized,
        net_pnl_usd). The 3-tuple form is preferred — it lets the
        journal record HL's actual $ P&L for trades where R math
        doesn't apply (e.g. imports with no SL on file).
        """
        if self.journal_store is None:
            return
        dedup_key = row.get("alert_dedup_key")
        if not dedup_key:
            return
        if outcome_pair is None:
            outcome, r_realized, net_pnl_usd = ("UNKNOWN", 0.0, None)
        elif len(outcome_pair) >= 3:
            outcome, r_realized, net_pnl_usd = (outcome_pair[0], outcome_pair[1], outcome_pair[2])
        else:
            outcome, r_realized = (outcome_pair[0], outcome_pair[1])
            net_pnl_usd = None
        close_price = (extras.get("avg_fill_price")
                       or row.get("avg_fill_price")
                       or row.get("price") or 0)
        # Compute size_usd so journal_entries can serve as canonical
        # source for $-denominated analytics without needing the trades-
        # table join.
        entry_px = float(extras.get("avg_fill_price")
                          or row.get("avg_fill_price")
                          or row.get("price") or 0)
        qty = float(extras.get("filled_qty")
                    or row.get("filled_qty")
                    or row.get("qty") or 0)
        size_usd = entry_px * qty if entry_px and qty else None
        try:
            self.journal_store.close_trade(
                dedup_key=dedup_key,
                result=outcome,
                r_realized=float(r_realized or 0),
                close_price=float(close_price or 0),
                size_usd=size_usd,
                sub_account_id=row.get("sub_account_id"),
                result_source="reconciler",
                net_pnl_usd=net_pnl_usd,
            )
        except Exception:
            log.exception("Reconciler: close_journal_entry failed for %s", dedup_key)

    async def _write_engine_trade(self, row: dict, now_iso: str,
                                   extras: dict[str, Any],
                                   externally_closed: bool = False,
                                   client: Any | None = None,
                                   ) -> tuple[str, float, float | None] | None:
        """When a live_order resolves (bracket fully done), compute the
        outcome + R-realized and write it to the trades table so the
        dashboard analytics include this trade.

        Paper-mode orders are skipped — there's no actual exchange truth
        to query. (Could be added later from the simulated bracket if
        useful for testing the analytics integration.)

        client param: sub-account client for trade rows placed on subs."""
        if row.get("network") == "paper":
            return None

        # PRIMARY PATH: compute outcome from HL's actual user_fills.
        # The trigger-order (SL/TP) fills don't always show as 'filled'
        # via query_order_status — when HL converts a trigger to a market
        # child, the trigger may report status='executed' or similar,
        # which our _extract_fill_data rejects. user_fills_by_time
        # gives us the real fills with closedPnl regardless.
        entry = extras.get("avg_fill_price") or row.get("avg_fill_price") or row.get("price") or 0
        total_qty = extras.get("filled_qty") or row.get("filled_qty") or row.get("qty") or 0

        # Collect all known oids for this trade
        trade_oids = []
        for k in ("exchange_order_id", "sl_oid", "tp1_oid", "tp2_oid", "tp3_oid"):
            v = row.get(k)
            if v:
                trade_oids.append(str(v))

        # Window start = trade opening, with a small safety buffer
        placed_at = row.get("placed_at", now_iso)
        try:
            opened_dt = datetime.fromisoformat(placed_at.replace("Z", "+00:00"))
            opened_ms = int(opened_dt.timestamp() * 1000) - 60_000  # 1-min buffer
        except Exception:
            opened_ms = int(datetime.now(timezone.utc).timestamp() * 1000) - 86_400_000

        hl_fills = []
        if client is not None and trade_oids:
            try:
                hl_fills = await client.get_fills_for_oids(trade_oids, opened_ms)
            except Exception:
                log.exception("_write_engine_trade: get_fills_for_oids failed")

        outcome = "UNKNOWN"
        r_realized = 0.0
        fill_qty = 0.0
        net_pnl_usd = 0.0
        if hl_fills:
            outcome, r_realized, fill_qty, net_pnl_usd = (
                self._compute_outcome_from_hl_fills(row, hl_fills))

        # FALLBACK 1: when by-oid lookup couldn't determine the outcome,
        # re-query by COIN over the same window. The closing fill might
        # be on a market order whose oid we never recorded:
        #   - external close from HL's UI / phantom-close path
        #     (originally why this fallback existed, gated on
        #     externally_closed=True)
        #   - manual close from /admin/close_position_now (dashboard
        #     Close button). The reduce-only market order has a fresh
        #     oid not stored anywhere on live_orders, so by-oid finds
        #     opens only and returns UNKNOWN. The by-coin query DOES
        #     see the close fill with closedPnl set.
        #   - liquidation / netting where HL closed without our trigger
        #
        # Original gate was `outcome == "UNKNOWN" and externally_closed`.
        # The externally_closed requirement was too narrow — manual
        # closes don't always set that flag, depending on which path
        # marked the live_orders row closed. Dropping the gate means
        # ANY UNKNOWN outcome retries via by-coin. Safe because:
        #   (a) if by-oid worked, outcome != UNKNOWN, we skip the fallback
        #   (b) the by-coin query is windowed to opened_ms..now, so it
        #       can't pull fills from unrelated days
        #   (c) _compute_outcome_from_hl_fills aggregates closedPnl
        #       across all closing fills in the window — same behavior
        #       whether the trade was externally closed or normally
        #       SL/TP'd
        if (outcome == "UNKNOWN"
                and client is not None and row.get("symbol")):
            try:
                coin_fills = await client.get_fills_for_coin(
                    row["symbol"], opened_ms)
            except Exception:
                log.exception("_write_engine_trade: get_fills_for_coin failed")
                coin_fills = []
            if coin_fills:
                outcome, r_realized, fill_qty, net_pnl_usd = (
                    self._compute_outcome_from_hl_fills(row, coin_fills))
                if outcome != "UNKNOWN":
                    hl_fills = coin_fills  # so the notes tag is correct

        # FALLBACK 2: if HL fills returned nothing useful, try the
        # legacy per-leg query. Mostly useful for paper mode or if HL's
        # fill stream hasn't caught up yet.
        leg_fills = {}
        if outcome == "UNKNOWN":
            leg_fills = await self._query_leg_fills(row, client=client)
            legacy_outcome, legacy_r = self._compute_outcome(
                row, leg_fills, entry, total_qty)
            if legacy_outcome != "UNKNOWN":
                outcome = legacy_outcome
                r_realized = legacy_r

        if externally_closed and outcome == "UNKNOWN":
            # Truly no fill data anywhere — fill stream not caught up
            # yet, or HL data genuinely missing. Mark for review.
            outcome, r_realized = ("MANUAL_CLOSE", 0.0)

        # Prefer HL-fill-derived qty (most accurate); fall back to row qty
        if fill_qty > 0:
            total_qty = fill_qty
        size_usd = float(entry) * float(total_qty) if entry and total_qty else None

        # notes column tag: which path computed the outcome
        if hl_fills:
            filled_legs = ["hl_fills"]
        else:
            filled_legs = sorted([k for k, v in leg_fills.items() if v])
        ext_tag = ":external_close" if externally_closed else ""
        notes = (f"engine-auto:{row.get('network', 'unknown')}{ext_tag}:"
                 f"oid={row.get('exchange_order_id', '?')} "
                 f"filled=[{','.join(filled_legs) or 'none'}]")

        self.store.upsert_engine_trade(
            row["alert_dedup_key"],
            opened_at=row.get("placed_at", now_iso),
            closed_at=now_iso,
            outcome=outcome,
            r_realized=r_realized,
            size_usd=size_usd,
            notes=notes,
        )
        log.info("Reconciler: wrote engine trade for %s outcome=%s r=%.2f legs=%s",
                  row["alert_dedup_key"], outcome, r_realized or 0, filled_legs)
        # net_pnl_usd may be 0 when fills were unavailable — pass None
        # in that case so the journal column stays NULL (distinguishes
        # "we didn't measure" from "we measured and it was zero").
        return (outcome, r_realized,
                net_pnl_usd if hl_fills else None)

    async def _query_leg_fills(self, row: dict,
                                client: Any | None = None
                                ) -> dict[str, dict[str, float] | None]:
        """For each bracket leg's oid on `row`, query HL and return the
        fill price/qty if that leg filled. Defensive: the SDK response
        shape varies and any failure here just means we report 'leg didn't
        fill' (better to under-report fills than crash the loop).

        client: sub-account-specific client when the row was placed on a
        sub-account; falls back to self.client for master rows + tests."""
        if client is None:
            client = self.client
        out: dict[str, dict[str, float] | None] = {}
        for leg in ("sl", "tp1", "tp2", "tp3"):
            oid = row.get(f"{leg}_oid")
            out[leg] = None
            if not oid:
                continue
            try:
                info = await client.query_order_status(oid)
            except Exception:
                continue
            fill = self._extract_fill_data(info)
            if fill is not None:
                out[leg] = fill
        return out

    @staticmethod
    def _extract_fill_data(info: Any) -> dict[str, float] | None:
        """Defensively pull qty + avg fill price out of HL's query_order
        response. Returns None unless the leg is confirmed filled."""
        if not isinstance(info, dict) or info.get("status") != "order":
            return None
        ob = info.get("order") or {}
        order = ob.get("order") if isinstance(ob.get("order"), dict) else ob
        status = (order.get("status") if isinstance(order, dict) else None) or ob.get("status")
        if status != "filled":
            return None
        # Field locations vary by SDK version — try the common paths.
        qty_raw = (ob.get("totalSz") or order.get("totalSz") or
                   order.get("sz") or ob.get("sz"))
        px_raw = (ob.get("avgPx") or order.get("avgPx") or
                  order.get("limitPx") or ob.get("limitPx"))
        try:
            return {"filled_qty": float(qty_raw), "avg_fill_price": float(px_raw)}
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _compute_outcome_from_hl_fills(
        row: dict, hl_fills: list[dict],
    ) -> tuple[str, float, float, float]:
        """Compute outcome from HL's user_fills (source of truth).

        Returns (result, r_realized, total_qty, net_pnl_usd).

        Logic:
          - opening vs closing fills: classified by HL's own 'dir'
            field ("Open Long" / "Close Short" / ...), falling back to
            the closedPnl sign only when dir is absent. The old
            closedPnl!=0 heuristic misclassified BREAKEVEN exits (an SL
            moved to entry fills with closedPnl exactly 0) as OPENING
            fills — shrinking the risk denominator and inflating wins'
            R by 1/(TP fraction): a TP1-then-BE trade showed ~+2R while
            its real blended outcome (and the $ column) was ~+1R.
          - r_realized = (sum_closedPnl - sum_fees) / dollar_risk
          - dollar_risk = closed_qty × |entry - sl|
          - result label based on sign of net P&L

        Handles trigger order children correctly because get_fills_for_oids
        matches via parentOid. This replaces _compute_outcome which relied
        on query_order_status — that endpoint returns inconsistent data
        for triggered SL/TP fills.

        Falls back to ("UNKNOWN", 0, 0, 0) if data is incomplete.

        Tolerates a missing SL (imported positions that had no SL
        trigger on HL): in that case we still compute net P&L from
        the fills, but r_realized stays 0 because there's no risk
        denominator to express it as R. The outcome (WIN/LOSS/
        BREAKEVEN) is set by the sign of net P&L so the trade
        appears correctly in Recently Closed instead of silently
        becoming UNKNOWN/MANUAL_CLOSE with r=0."""
        entry_target = row.get("price")
        sl = row.get("sl")
        sl_dist = 0.0
        if entry_target is not None and sl is not None:
            try:
                sl_dist = abs(float(entry_target) - float(sl))
            except (TypeError, ValueError):
                sl_dist = 0.0

        net_pnl = 0.0
        fees = 0.0
        opening_qty = 0.0
        closing_qty = 0.0
        for f in hl_fills:
            try:
                sz = float(f.get("sz") or 0)
                fee = float(f.get("fee") or 0)
                cp = float(f.get("closedPnl") or 0)
            except (TypeError, ValueError):
                continue
            fees += fee
            direction = str(f.get("dir") or "")
            if direction.startswith("Open"):
                is_close = False
            elif direction.startswith("Close"):
                is_close = True
            else:
                # dir missing (old fakes / unusual fill shapes): legacy
                # closedPnl heuristic. Wrong for exact-BE closes, but
                # real HL fills always carry dir.
                is_close = cp != 0
            if not is_close and sz > 0:
                opening_qty += sz
            else:
                net_pnl += cp
                closing_qty += sz

        if closing_qty <= 0:
            # Position still open (opens but no closes yet)
            return ("UNKNOWN", 0.0, opening_qty, 0.0)

        net_after_fees = net_pnl - fees
        # R only computable when we have a risk denominator. Without
        # it we still surface the outcome + net $ P&L.
        if sl_dist > 0:
            dollar_risk = closing_qty * sl_dist
            r_realized = round(net_after_fees / dollar_risk, 4) if dollar_risk > 0 else 0.0
        else:
            r_realized = 0.0

        if net_pnl > 0:
            result = "WIN"
        elif net_pnl < 0:
            result = "LOSS"
        else:
            result = "BREAKEVEN"
        return (result, r_realized, opening_qty or closing_qty,
                round(net_after_fees, 4))

    @staticmethod
    def _compute_outcome(row: dict, leg_fills: dict[str, dict | None],
                          entry: float, total_qty: float) -> tuple[str, float]:
        """LEGACY path — kept as fallback only. Computes R from per-leg
        query_order_status responses. Doesn't handle trigger orders
        reliably because their post-fire status may not be 'filled'.
        Prefer _compute_outcome_from_hl_fills which uses user_fills.

        Per-leg R-multiples weighted by fill qty fraction. Outcomes:
            WIN       — at least one TP filled, SL did not
            LOSS      — only SL filled
            MIXED     — both SL and at least one TP filled
            UNKNOWN   — nothing useful filled / data missing
        r_realized is the weighted average R across all filled legs.
        """
        sl = row.get("sl")
        if not entry or not sl or not total_qty or total_qty <= 0:
            return ("UNKNOWN", 0.0)
        side_is_long = row.get("side") == "BUY"
        risk = abs(float(entry) - float(sl))
        if risk <= 0:
            return ("UNKNOWN", 0.0)

        def _r_for_leg(leg: str) -> float:
            if leg == "sl":
                return -1.0
            tp_px = row.get(leg)
            if tp_px is None:
                return 0.0
            if side_is_long:
                return (float(tp_px) - float(entry)) / risk
            return (float(entry) - float(tp_px)) / risk

        weighted_r = 0.0
        any_tp = False
        sl_hit = False
        for leg, fill in leg_fills.items():
            if not fill:
                continue
            weight = min(1.0, float(fill["filled_qty"]) / float(total_qty))
            weighted_r += weight * _r_for_leg(leg)
            if leg.startswith("tp"):
                any_tp = True
            elif leg == "sl":
                sl_hit = True

        if any_tp and sl_hit:
            outcome = "MIXED"
        elif any_tp:
            outcome = "WIN"
        elif sl_hit:
            outcome = "LOSS"
        else:
            outcome = "UNKNOWN"
        return (outcome, round(weighted_r, 4))
