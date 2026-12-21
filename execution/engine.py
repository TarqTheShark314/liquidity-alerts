"""Execution engine: turns FULL_SETUP alerts into Hyperliquid orders.

Lifecycle:
    engine = ExecutionEngine(store, cfg)        # cheap, no exchange calls
    await engine.start()                         # validates creds for live, no-ops otherwise
    await engine.process_setup(alert, mark_px)   # called from process_alert
    await engine.cancel_all()                    # invoked by the kill switch
    await engine.close()                         # on shutdown

Order of operations per process_setup:
    1. Read engine_state.mode (fresh every call — kill switch is immediate).
    2. Mode 'off'                       -> return.
    3. Channel/grade gates              -> return PreTradeRejection.
    4. Idempotency claim                -> if already claimed, return.
    5. Pre-trade caps (concurrent / daily count / equity).
    6. Position sizing.
    7. Slippage check.
    8. Place order (paper: log only; live: hit HL).
    9. Persist outcome to live_orders + executed_setups.

Every step that rejects writes a row into executed_setups with a reason —
the audit trail of WHY a setup didn't fire is as important as the orders
that did, for both calibration and incident response.
"""
from __future__ import annotations

import asyncio
import logging
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from typing import Any

from dashboard import Store
from execution.config import EngineConfig
from execution.models import OrderRequest, OrderResult, PreTradeRejection

log = logging.getLogger("execution.engine")

# Hyperliquid uses bare coin codes ("BTC"), the rest of the system uses
# "BTCUSDT". One place to translate.
def _coin_from_symbol(symbol: str) -> str:
    return symbol.replace("USDT", "").replace("PERP", "").strip() or symbol


class ExecutionEngine:
    def __init__(self, store: Store, cfg: EngineConfig,
                 client: Any | None = None,
                 admin_secret: str | None = None) -> None:
        """`client` is normally None — start() builds the real HL client
        when entering live mode. Tests inject a fake client directly.

        `admin_secret` is the same value used by /admin endpoints; it's
        passed in so the engine can decrypt sub-account agent keys when
        routing trades through them. Without it, sub-accounts that have
        their own agent key (rather than using the master's) can't be
        used — the engine falls back to master-only routing."""
        self.store = store
        self.cfg = cfg
        self._client = client
        self._admin_secret = admin_secret
        # Per-sub-account HL clients, built lazily when an alert is
        # routed to a sub-account. Keyed by sub_account_id (None = master).
        # The 'None' key holds self._client for the master.
        self._sub_clients: dict[int | None, Any] = {}
        # Serializes the pick→persist critical section so concurrent
        # alerts (e.g. 5m strict + 5m loose firing on the same bar)
        # can't BOTH pick the same sub-account before either has
        # persisted a live_orders row. Without this lock, _pick_sub_account
        # races: both flows see the sub as 'free' before either inserts.
        self._order_pick_lock = asyncio.Lock()
        self._started = False
        # Background task that re-attempts HyperliquidClient construction
        # if the initial build at start() fails (e.g. HL unreachable
        # during Railway boot). None until start() spawns it.
        self._client_retry_task: asyncio.Task | None = None
        self._client_retry_attempts = 0

    @property
    def client(self):
        return self._client

    async def start(self) -> None:
        """Build the HL client if we have creds. Safe to call even when
        creds are missing — the engine just operates in paper-only/off
        mode in that case, and switching to live raises a clear error.

        Resilient to transient HL outages at boot: HyperliquidClient's
        __init__ calls /info to load asset metadata. If that call fails
        (HL down, rate limit, fresh-IP block, network hiccup), this
        method catches the exception and leaves _client = None. The
        engine then runs a periodic retry loop until _client succeeds
        or the process is killed — so a brief HL hiccup during Railway
        boot no longer permanently disables the master client until
        the next manual redeploy.
        """
        if self._client is not None:
            self._started = True
            return
        if self.cfg.has_credentials:
            self._build_client()  # may leave _client=None; retry loop kicks in
            if self._client is None and self._client_retry_task is None:
                self._client_retry_task = asyncio.create_task(
                    self._client_retry_loop())
        else:
            log.warning(
                "ExecutionEngine: starting without HL credentials. Paper mode "
                "works; live mode will refuse until HYPERLIQUID_ACCOUNT_ADDRESS "
                "and HYPERLIQUID_AGENT_KEY are set."
            )
        self._started = True

    def _build_client(self) -> bool:
        """Attempt to construct the HyperliquidClient. Returns True on
        success, False on exception. Exception is logged but NOT raised
        so callers (start, retry loop) can keep running. Sanity-checks
        the result (agent-address-equals-account-address misconfig) on
        every successful build."""
        from execution.hyperliquid_client import HyperliquidClient
        try:
            self._client = HyperliquidClient(self.cfg)
        except Exception as e:
            log.warning(
                "ExecutionEngine: HyperliquidClient build failed "
                "(attempt %d): %s: %s — will retry. Trading paused until "
                "client is healthy. Common causes: HL transient outage, "
                "rate limit on fresh deploy, invalid agent key.",
                self._client_retry_attempts + 1, type(e).__name__, e,
            )
            self._client = None
            return False
        log.info("ExecutionEngine: live client ready (network=%s)",
                  self.cfg.network)
        # Sanity check: operator commonly pastes the agent's address
        # into HYPERLIQUID_ACCOUNT_ADDRESS by mistake. Agents never
        # hold funds, so the SDK then reads $0 equity and every trade
        # rejects with min_equity. Catch this before any alert fires.
        try:
            agent_addr = self._client.agent_address().lower()
            if agent_addr == (self.cfg.account_address or "").lower():
                log.error(
                    "HYPERLIQUID MISCONFIG: HYPERLIQUID_ACCOUNT_ADDRESS=%s "
                    "matches the agent's derived address. account_address must "
                    "be your FUNDED MAIN WALLET, not the agent. Trades will all "
                    "reject with min_equity until this is fixed.",
                    self.cfg.account_address,
                )
        except Exception:
            pass
        return True

    async def _client_retry_loop(self) -> None:
        """Periodically retry HyperliquidClient construction until it
        succeeds. Backoff: 5s, 10s, 20s, 40s, then 60s steady. Exits
        on first success — the engine then operates normally.

        Without this, a single transient HL failure during Railway boot
        permanently disables master-routed actions (import, rebalance,
        equity widget, master trades) until the operator manually
        redeploys. With it, the engine self-heals within minutes."""
        # Backoff schedule (seconds). Starts slow enough to avoid
        # hammering HL into a 429 cascade — saw that happen when
        # we retried at 5s+10s right after a transient SDK init
        # failure during boot.
        delays = [10, 20, 40, 60, 120]
        while self._client is None:
            self._client_retry_attempts += 1
            delay = (delays[min(self._client_retry_attempts - 1, len(delays) - 1)]
                     if self._client_retry_attempts <= len(delays)
                     else 60)
            await asyncio.sleep(delay)
            if self._build_client():
                log.info(
                    "ExecutionEngine: client recovered after %d attempts",
                    self._client_retry_attempts,
                )
                return

    async def close(self) -> None:
        # The SDK doesn't currently need explicit cleanup, but keep a hook.
        self._started = False
        # Stop the retry loop if it's still trying.
        if self._client_retry_task and not self._client_retry_task.done():
            self._client_retry_task.cancel()
            try:
                await self._client_retry_task
            except (asyncio.CancelledError, Exception):
                pass

    # ------------------------------------------------------------------
    # Sub-account routing (Phase B6)
    # ------------------------------------------------------------------
    def _pick_sub_account(self) -> tuple[int | None, str]:
        """Choose which (sub-)account to trade through for the next alert.

        Returns (sub_account_id, reason). sub_account_id=None means the
        master account; otherwise the row id of an enabled sub-account
        with no open positions.

        Strategy: 'first free' — iterate enabled sub-accounts ordered by
        allocation_priority asc, return the first with zero open
        live_orders rows. If sub-accounts are configured but none are
        free, returns (None, 'no_free_subaccount') — caller should
        REJECT, not fall back to master.

        Backward compat: if no sub-accounts are configured at all, returns
        (None, 'no_subs_configured') and caller uses the master."""
        subs = self.store.list_sub_accounts(only_enabled=True)
        if not subs:
            return (None, "no_subs_configured")
        for sub in subs:
            open_orders = self.store.list_live_orders_for_sub(
                sub["id"], only_open=True,
            )
            if not open_orders:
                return (sub["id"], "free_subaccount")
        return (None, "no_free_subaccount")

    def _get_client_for_sub(self, sub_account_id: int | None) -> Any:
        """Return the HL client to use for trading on a specific
        sub-account (or master when None). Builds + caches on first use.
        Returns the master client (self._client) if the requested sub
        can't be loaded — caller should not see None unless master
        itself isn't initialized."""
        client, _ = self._get_client_for_sub_with_reason(sub_account_id)
        return client

    def _get_client_for_sub_with_reason(
        self, sub_account_id: int | None,
    ) -> tuple[Any, str | None]:
        """Like _get_client_for_sub but returns (client, failure_reason).
        failure_reason is None on success, else a human-readable string
        like 'agent_key_decrypt_failed' / 'no_agent_key' / 'hl_constructor_failed'.

        Used by diagnostic endpoints to surface WHY a sub fell back to
        master instead of just reporting 'unavailable'."""
        if sub_account_id is None:
            return (self._client, None)
        if sub_account_id in self._sub_clients:
            return (self._sub_clients[sub_account_id], None)
        sub = self.store.get_sub_account(sub_account_id)
        if not sub:
            log.warning("sub-account id=%s not found; falling back to master",
                         sub_account_id)
            return (self._client, "sub_row_not_in_db")
        # Decrypt the per-sub agent key if set, else fall back to master's.
        agent_key = None
        decrypt_attempted = False
        if self._admin_secret:
            try:
                agent_key = self.store.get_sub_account_agent_key(
                    sub_account_id, self._admin_secret,
                )
                decrypt_attempted = True
            except Exception as e:
                log.exception("agent_key decrypt threw for sub=%s", sub_account_id)
                return (self._client, f"agent_key_decrypt_exception:{type(e).__name__}")
        if decrypt_attempted and not agent_key and sub.get("has_agent_key"):
            # Sub HAS an agent key stored, but decryption returned None.
            # Most likely ADMIN_SECRET env was changed since the key was
            # encrypted. Operator needs to re-enter the key.
            return (self._client, "agent_key_decrypt_failed_or_admin_secret_changed")
        if not agent_key:
            agent_key = self.cfg.agent_private_key
        if not agent_key:
            log.error("no agent key available for sub-account id=%s "
                       "(and no master agent key configured); falling back to master",
                       sub_account_id)
            return (self._client, "no_agent_key_configured")
        # Build a sub-account-scoped config + client. Reuses all the risk
        # caps from the main cfg; only network/address/agent change.
        # vault_address=sub["address"] is THE key parameter for sub-account
        # ops: tells the SDK to tag every action with subaccount:<addr> so
        # HL routes orders/transfers to the sub instead of treating the
        # agent itself as the user.
        sub_cfg = EngineConfig(
            network=self.cfg.network,
            account_address=sub["address"],
            agent_private_key=agent_key,
            vault_address=sub["address"],
            risk_pct_per_trade=self.cfg.risk_pct_per_trade,
            max_position_usd=self.cfg.max_position_usd,
            min_account_equity_usd=self.cfg.min_account_equity_usd,
            max_concurrent_positions=self.cfg.max_concurrent_positions,
            max_trades_per_day=self.cfg.max_trades_per_day,
            max_entry_slippage_r=self.cfg.max_entry_slippage_r,
            allowed_grades=self.cfg.allowed_grades,
            allowed_channels=self.cfg.allowed_channels,
            exchange_call_timeout_s=self.cfg.exchange_call_timeout_s,
        )
        try:
            from execution.hyperliquid_client import HyperliquidClient
            client = HyperliquidClient(sub_cfg)
        except Exception as e:
            log.exception("failed to build client for sub-account id=%s; "
                           "falling back to master", sub_account_id)
            return (self._client, f"hl_constructor_failed:{type(e).__name__}:{e}")
        self._sub_clients[sub_account_id] = client
        log.info("Built sub-account client id=%s address=%s",
                  sub_account_id, sub["address"])
        return (client, None)

    def invalidate_sub_client_cache(self, sub_account_id: int | None = None) -> None:
        """Drop cached sub-account clients so they get rebuilt on next use.
        Called when admin updates a sub-account record."""
        if sub_account_id is None:
            self._sub_clients.clear()
        else:
            self._sub_clients.pop(sub_account_id, None)

    # ------------------------------------------------------------------
    # Main entrypoint
    # ------------------------------------------------------------------
    async def process_setup(self, alert: dict[str, Any]) -> OrderResult | PreTradeRejection | None:
        """Called from webhook_receiver.process_alert after a FULL_SETUP has
        been graded + journaled. Returns:
            * None              -> mode is 'off', no action taken (most common).
            * PreTradeRejection -> setup hit a gate, no order placed.
            * OrderResult       -> order was sent (paper or live).
        Never raises — all exceptions caught, logged, and returned as error
        OrderResults. The alert path must continue regardless of engine state.
        """
        try:
            # Serialize concurrent alert processing so two alerts firing
            # on the same bar (5m strict + 5m loose) can't both claim
            # the same free sub-account. Race window was: pick reads
            # live_orders.count → both flows see 0 → both pick Slot 1.
            # Holds the lock through the full inner flow including
            # bracket placement. ~500ms-1s per alert but bulletproof
            # for low-volume deploys (1-10 alerts/day).
            async with self._order_pick_lock:
                return await self._process_setup_inner(alert)
        except Exception as e:
            log.exception("engine.process_setup failed for %s", alert.get("dedup_key"))
            self._record_outcome(alert.get("dedup_key", "?"), "off", f"error:{type(e).__name__}",
                                  {"exception": str(e)})
            return None

    async def _process_setup_inner(self, alert: dict[str, Any]) -> OrderResult | PreTradeRejection | None:
        mode = self.store.get_engine_mode()["mode"]
        dedup_key = alert.get("dedup_key") or alert.get("alert_dedup_key") or ""

        # --- 1. mode off -----------------------------------------------
        if mode == "off":
            return None

        # --- 1b. read live config overrides ---------------------------
        # allowed_strategies and risk/sizing knobs are tunable from the
        # dashboard without a redeploy. Read fresh on every setup so the
        # UI controls take effect immediately, same pattern as the kill
        # switch.
        live_cfg = self.store.get_engine_config()
        allowed_strategies: list[str] = live_cfg.get("allowed_strategies") or []

        # --- 2. grade + strategy gates --------------------------------
        # NOTE: the legacy cfg.allowed_channels gate was removed in favour
        # of the live allowed_strategies allowlist — the latter encodes
        # (timeframe, channel) explicitly. The two used to gate each other
        # and create "the dashboard says it's enabled but the engine says
        # channel_not_allowed" confusion. Strategy allowlist is now the
        # single source of truth for channel selection. The UI shows a
        # confirm dialog on loose-channel selection to enforce the
        # methodology rule from a UX layer.
        # Live override from dashboard takes priority. Empty grade is
        # normalized to "(none)" so it can be explicitly allowed or denied
        # via the allowed_grades knob (e.g., user wants to trade everything
        # graded — A+/A/B/C — but not ungraded alerts).
        grade = alert.get("grade") or "(none)"
        live_allowed_grades = live_cfg.get("allowed_grades")
        allowed_grades = (tuple(live_allowed_grades) if live_allowed_grades
                          else self.cfg.allowed_grades)
        if grade not in allowed_grades:
            return self._reject(dedup_key, mode, "grade_not_allowed",
                                 {"grade": grade, "allowed": list(allowed_grades)})

        # Strategy allowlist: empty = trade nothing (explicit opt-in per
        # (tf, channel) pair). User configures this from the dashboard.
        tf = alert.get("timeframe", "")
        channel = alert.get("channel", "")
        strategy_key = f"{tf}:{channel}"
        if not allowed_strategies:
            return self._reject(dedup_key, mode, "no_strategies_enabled",
                                 {"hint": "enable at least one (timeframe, channel) "
                                          "from the Execution Engine panel"})
        if strategy_key not in allowed_strategies:
            return self._reject(dedup_key, mode, "strategy_not_enabled",
                                 {"strategy": strategy_key,
                                  "enabled": allowed_strategies})

        # --- 2b. direction filter (per-side circuit breaker) ----------
        # Live-tunable from the dashboard. Lets the operator pause one
        # direction without disabling all strategies during a regime
        # that's killing one side (e.g. downtrend + LONG bull-reversal
        # methodology = bleed). 'both' (default) = trade both sides.
        # 'long_only' / 'short_only' = refuse the other direction.
        allowed_side = (live_cfg.get("allowed_side") or "both").lower()
        alert_side = (alert.get("side") or "").upper()
        if allowed_side == "long_only" and alert_side != "LONG":
            return self._reject(dedup_key, mode, "direction_disabled",
                                 {"side": alert_side,
                                  "allowed_side": allowed_side,
                                  "hint": "Side filter set to long_only. "
                                          "Change in Execution Engine config "
                                          "to allow this direction."})
        if allowed_side == "short_only" and alert_side != "SHORT":
            return self._reject(dedup_key, mode, "direction_disabled",
                                 {"side": alert_side,
                                  "allowed_side": allowed_side,
                                  "hint": "Side filter set to short_only. "
                                          "Change in Execution Engine config "
                                          "to allow this direction."})

        # --- 2c. level-type blocklist ----------------------------------
        # Operator-curated list of sweep level types the engine refuses
        # to trade ('<level>' everywhere, '<level>:<tf>' one TF). The
        # detector keeps firing + grading these alerts, so the blocked
        # level's paper performance stays measurable — that data is how
        # an unblock decision gets made later. Born from 'London Low
        # (NY sweep)' running 4W/11L/-11.46R across three eras while
        # being the single busiest level.
        blocked_levels = live_cfg.get("blocked_level_types") or []
        if blocked_levels:
            lvl_name = (alert.get("level_name") or "").strip()
            if lvl_name and (
                    lvl_name in blocked_levels
                    or f"{lvl_name}:{tf}" in blocked_levels):
                return self._reject(dedup_key, mode, "level_type_blocked",
                                     {"level_name": lvl_name,
                                      "timeframe": tf,
                                      "blocked_level_types": blocked_levels,
                                      "hint": "Remove it from the blocklist "
                                              "in Execution Engine config to "
                                              "trade this level again."})

        # --- 2d. session filter -----------------------------------------
        # Trade only the sessions the operator allows, bucketed by the
        # alert's UTC hour exactly like the Session Edge panel (shared
        # trading_sessions module). Born from Asian + Late running
        # 10W/23L/-7.7R while London + NY carried the system (Nov 2026).
        # Blocked alerts still fire, grade and get journaled, so the
        # skipped sessions stay measurable for a later unblock decision.
        allowed_sessions = live_cfg.get("allowed_sessions") or []
        if allowed_sessions:
            from trading_sessions import session_for_ts
            session = session_for_ts(alert.get("ts"))
            if session not in allowed_sessions:
                return self._reject(dedup_key, mode, "session_blocked",
                                     {"session": session,
                                      "allowed_sessions": allowed_sessions,
                                      "hint": "Tick this session in Execution "
                                              "Engine config to trade it."})

        # --- 3. idempotency -------------------------------------------
        # Claim the dedup key BEFORE any further checks. If we reject here
        # we update the row to reflect the rejection; if a prior call already
        # claimed it (claim returns False) we silently skip.
        if not self.store.claim_execution(dedup_key, mode, "pending"):
            log.info("engine: %s already executed, skipping", dedup_key)
            return None

        # --- 4. live-mode creds check ---------------------------------
        if mode == "live" and not self.cfg.has_credentials:
            return self._reject(dedup_key, mode, "live_creds_missing",
                                 {"detail": "HYPERLIQUID_ACCOUNT_ADDRESS and "
                                            "HYPERLIQUID_AGENT_KEY must be set"})
        if mode == "live" and self._client is None:
            return self._reject(dedup_key, mode, "live_client_unavailable", {})

        # --- 4b. pick a (sub-)account to trade through ----------------
        # 'no_free_subaccount' = subs configured but all busy → reject.
        # 'no_subs_configured' / 'free_subaccount' = OK, use the chosen
        # client. Determined ONLY in live/paper mode where we'd actually
        # place an order.
        sub_account_id: int | None = None
        if mode in ("live", "paper"):
            sub_account_id, pick_reason = self._pick_sub_account()
            if pick_reason == "no_free_subaccount":
                return self._reject(dedup_key, mode, "no_free_subaccount",
                                     {"hint": "All configured sub-accounts have "
                                              "open positions. Wait for one to "
                                              "resolve, add more sub-accounts, "
                                              "or disable sub-account routing."})

        # --- 5. pre-trade caps ----------------------------------------
        # Pass dedup_key so the cap check excludes this attempt's own
        # just-claimed 'pending' row from the count. Otherwise the very
        # first trade of the day would self-reject under MAX_TRADES_PER_DAY=1.
        # Pass sub_account_id so equity check uses the SUB's balance,
        # not master's — critical for sub-routed deploys where master
        # holds only fee dust.
        rej = await self._check_caps(mode, current_dedup_key=dedup_key,
                                       sub_account_id=sub_account_id)
        if rej is not None:
            self.store.update_execution_result(dedup_key, f"rejected:{rej.reason}",
                                                {"detail": rej.detail})
            return rej

        # --- 5a. correlated-entry guard --------------------------------
        # One trade idea per (level_name, side) per window. BTC and ETH
        # sweep the same session levels near-simultaneously (June 24:
        # 'London Low (NY sweep)' 5m LONGs fired on both within 1s, both
        # stopped, -3.15R). The same level also fires across TFs on one
        # symbol ('Asian High' 5m + 30m SHORTs). Either way it's one
        # idea carrying multiplied risk.
        corr_rej = self._check_correlated_entry(alert, current_dedup_key=dedup_key)
        if corr_rej is not None:
            self.store.update_execution_result(
                dedup_key, f"rejected:{corr_rej.reason}", {"detail": corr_rej.detail})
            return corr_rej

        # --- 5b. min-SL floor (prevents tight-stop -1.6R+ losses) -----
        sl_rej = self._check_sl_floor(alert)
        if sl_rej is not None:
            self.store.update_execution_result(
                dedup_key, f"rejected:{sl_rej.reason}", {"detail": sl_rej.detail})
            return sl_rej

        # --- 6. sizing -----------------------------------------------
        try:
            qty, equity = await self._position_size(
                alert, mode, sub_account_id=sub_account_id)
        except ValueError as e:
            return self._reject(dedup_key, mode, "sizing_failed", {"detail": str(e)})

        # --- 7. slippage ---------------------------------------------
        slip_rej = await self._check_slippage(alert, mode)
        if slip_rej is not None:
            self.store.update_execution_result(dedup_key, f"rejected:{slip_rej.reason}",
                                                {"detail": slip_rej.detail})
            return slip_rej

        # --- 8. build + place entry order ----------------------------
        # client_for_trade routes through the picked sub-account (or
        # master when no subs configured). The protection bracket below
        # uses the SAME client so SL/TPs end up on the same account.
        client_for_trade = self._get_client_for_sub(sub_account_id)
        req = self._build_order_request(alert, qty, dedup_key)
        # Set leverage on HL for THIS sub × coin BEFORE placing the
        # order. HL defaults to 1x which makes most sub-routed trades
        # hit 'insufficient margin'. Idempotent: HL just acks if the
        # leverage was already set to this value. Best-effort: if the
        # leverage call fails, we proceed anyway — the order will then
        # either succeed (leverage was already adequate) or fail with
        # the same insufficient margin error.
        leverage_result = "skipped (paper or no client)"
        applied_leverage = None
        if mode == "live" and client_for_trade is not None:
            live_cfg = self.store.get_engine_config()
            leverage = (live_cfg.get("default_leverage")
                        or self.cfg.default_leverage or 15)
            # Heal the universe-meta cache BEFORE reading the leverage
            # cap: if the boot-time meta load failed, the cap below reads
            # None, the clamp is skipped, update_leverage over-caps and
            # errors, the coin stays at HL's 1x default, and the entry
            # dies on insufficient margin even on a funded sub. Best
            # effort — on failure the clamp is skipped as before and the
            # place_order preflight refuses cleanly.
            ensure_meta = getattr(client_for_trade, "ensure_coin_meta", None)
            if callable(ensure_meta):
                try:
                    await ensure_meta(req.symbol)
                except Exception:
                    log.exception("Engine: ensure_coin_meta failed for %s",
                                  req.symbol)
            # Clamp to the coin's protocol cap — alts cap below the
            # majors and requesting more errors, then the entry dies on
            # insufficient margin. Fake clients without the accessor
            # (tests) skip the clamp.
            max_lev_fn = getattr(client_for_trade, "max_leverage", None)
            if callable(max_lev_fn):
                cap = max_lev_fn(req.symbol)
                if cap and leverage > cap:
                    log.info("Engine: clamping leverage %sx -> %sx (protocol "
                             "cap for %s)", leverage, cap, req.symbol)
                    leverage = cap
            applied_leverage = leverage
            try:
                ok = await client_for_trade.update_leverage(
                    req.symbol, int(leverage), is_cross=True)
                leverage_result = "ok" if ok else "non_ok_response"
                if not ok:
                    log.warning(
                        "Engine: update_leverage returned non-ok for %s/%sx "
                        "(sub=%s). Proceeding with order — may hit "
                        "insufficient margin.",
                        req.symbol, leverage, sub_account_id)
            except Exception as e:
                leverage_result = f"exception:{type(e).__name__}:{e}"
                log.exception(
                    "Engine: update_leverage exception for %s/%sx (sub=%s)",
                    req.symbol, leverage, sub_account_id)
        # --- 8b. fit the order to the sub's margin --------------------
        # Risk sizing makes the position = risk$ / stop distance, so a
        # tight stop on a coin capped at 10x can ask for more margin than
        # the sub holds (2026-12-02: HYPE ~$1,670 and AVAX ~$1,590 at 10x
        # on ~$140 subs -> HL 'Insufficient margin' on every such setup).
        # Shrink qty to what the sub's equity can carry at the applied
        # leverage, keeping a buffer for fees/mark drift. Orders that
        # already fit are untouched; the shrunk trade simply risks less
        # than the target $ (R stats are unaffected).
        margin_fit: dict[str, Any] | None = None
        if (mode == "live" and applied_leverage and equity
                and req.limit_price):
            max_notional = (float(equity) * float(applied_leverage)
                            * self.MARGIN_FIT_BUFFER)
            notional = req.qty * float(req.limit_price)
            if notional > max_notional:
                fitted_qty = max_notional / float(req.limit_price)
                fitted_notional = fitted_qty * float(req.limit_price)
                margin_fit = {
                    "original_qty": req.qty,
                    "original_notional_usd": round(notional, 2),
                    "fitted_qty": fitted_qty,
                    "fitted_notional_usd": round(fitted_notional, 2),
                    "equity_usd": round(float(equity), 2),
                    "leverage": applied_leverage,
                    "risk_fraction_kept": round(fitted_qty / req.qty, 3),
                }
                if fitted_notional < self.MIN_FITTED_NOTIONAL_USD:
                    self.store.update_execution_result(
                        dedup_key, "rejected:margin_insufficient",
                        {"detail": margin_fit})
                    return PreTradeRejection(
                        "margin_insufficient", str(margin_fit))
                log.warning(
                    "Engine: margin-fit %s qty %.6f -> %.6f ($%.0f -> $%.0f "
                    "notional; equity $%.2f at %sx, sub=%s)",
                    req.symbol, req.qty, fitted_qty, notional,
                    fitted_notional, float(equity), applied_leverage,
                    sub_account_id)
                req = self._build_order_request(alert, fitted_qty, dedup_key)
        if mode == "paper":
            result = OrderResult(
                status="filled",
                exchange_order_id=f"paper-{dedup_key[:12]}",
                filled_qty=req.qty,
                avg_fill_price=req.limit_price,
            )
            log.info("PAPER order: %s %s %.6f @ %s (equity=%.2f, sub_id=%s)",
                     req.side, req.symbol, req.qty, req.limit_price,
                     equity, sub_account_id)
        else:  # live
            assert client_for_trade is not None
            result = await client_for_trade.place_order(req)
            log.warning("LIVE order: %s %s %.6f @ %s -> %s oid=%s (sub_id=%s)",
                        req.side, req.symbol, req.qty, req.limit_price,
                        result.status, result.exchange_order_id, sub_account_id)

        # --- 9. persist entry -----------------------------------------
        order_id = self._persist_order(
            req, result, mode, equity, sub_account_id,
            timeframe=alert.get("timeframe"),
        )

        # --- 10. place SL + TP triggers ------------------------------
        # Every entry MUST have a stop loss attached before the engine
        # considers the trade "placed". Without this, a wrong alert in live
        # mode opens an unbounded-loss position.
        protection_oids: dict[str, str | None] = {
            "sl_oid": None, "tp1_oid": None, "tp2_oid": None, "tp3_oid": None,
        }
        protection_error: str | None = None
        if result.status in ("open", "filled"):
            protection_oids, protection_error = await self._place_protection(
                req, result, mode, client_for_trade,
            )
            # Persist whichever leg oids we got, even on partial failure —
            # the reconciler needs them to track what's resting.
            # CRITICAL: if this UPDATE itself fails (e.g., schema missing
            # the sl_oid columns), the entry has been placed on HL with
            # NO bracket attached. Catch + trigger cleanup. Without this
            # guard, a DB schema bug would leave unprotected positions
            # resting on the exchange.
            try:
                self.store.update_live_order(order_id, **protection_oids)
            except Exception as persist_err:
                log.exception(
                    "CRITICAL: failed to persist protection oids for order %s — "
                    "ENTRY MAY BE UNPROTECTED ON HL. Triggering cleanup.",
                    order_id,
                )
                # Force cleanup to cancel the entry on HL before this
                # function returns. The position must not be left alive.
                protection_error = (
                    f"persist_failed:{type(persist_err).__name__}:{persist_err}"
                )

            if protection_error:
                # Critical: the position (or about-to-be position) is not
                # fully protected. Apply the cleanup path.
                cleanup_status = await self._cleanup_unprotected(
                    req, result, protection_oids, mode, client_for_trade,
                )
                self.store.update_live_order(
                    order_id, status=cleanup_status, error_msg=protection_error,
                )
                self.store.update_execution_result(
                    dedup_key, f"error:protection_failed",
                    {"detail": protection_error, "cleanup": cleanup_status,
                     "entry_oid": result.exchange_order_id, **protection_oids},
                )
                log.error(
                    "PROTECTION FAILED for %s (%s): %s — cleanup=%s",
                    dedup_key, result.status, protection_error, cleanup_status,
                )
                # Audit-log this so the dashboard surfaces it loudly.
                self.store.log_admin_action(
                    "protection_failed", actor_ip=None,
                    details={"dedup_key": dedup_key, "mode": mode,
                             "entry_status": result.status,
                             "entry_oid": result.exchange_order_id,
                             "error": protection_error,
                             "cleanup": cleanup_status},
                    result="critical",
                )
                return OrderResult(
                    status="error", exchange_order_id=result.exchange_order_id,
                    error_msg=protection_error,
                )

        # --- 11. record success ---------------------------------------
        self.store.update_execution_result(
            dedup_key,
            "placed" if result.status in ("submitted", "open", "filled") else f"error:{result.status}",
            {
                "mode": mode, "qty": req.qty, "limit_price": req.limit_price,
                "exchange_order_id": result.exchange_order_id,
                "fill_price": result.avg_fill_price, "error": result.error_msg,
                "sub_account_id": sub_account_id,
                "leverage_applied": applied_leverage,
                "leverage_call_result": leverage_result,
                "margin_fit": margin_fit,
                **protection_oids,
            },
        )
        return result

    # ------------------------------------------------------------------
    # Pre-trade checks
    # ------------------------------------------------------------------
    async def _check_caps(self, mode: str,
                            current_dedup_key: str | None = None,
                            sub_account_id: int | None = None) -> PreTradeRejection | None:
        """Concurrent positions / daily count / equity caps. Reads from
        SQLite for trade counts (truth of what we've fired) and from the
        exchange for equity + open positions (truth of what's live).

        `current_dedup_key` is the attempt currently in flight — its 'pending'
        row in executed_setups already exists by the time this runs, so it
        must be excluded from the count or every first-of-day trade would
        self-reject under MAX_TRADES_PER_DAY=1.

        Caps semantics:
            * dashboard value (int >= 0) overrides env-driven cfg
            * 0 = unlimited (skip the check entirely)
            * None = fall back to env-driven cfg value
        """
        live_cfg = self.store.get_engine_config()

        # Concurrent positions: count our own open live_orders rows in
        # 'submitted'/'open' status. Reconciliation loop keeps these honest.
        concurrent_cap = live_cfg.get("max_concurrent_positions")
        if concurrent_cap is None:
            concurrent_cap = self.cfg.max_concurrent_positions
        if concurrent_cap and concurrent_cap > 0:
            open_orders = self.store.list_live_orders(only_open=True)
            if len(open_orders) >= concurrent_cap:
                return PreTradeRejection(
                    "max_concurrent_positions",
                    f"{len(open_orders)} open >= cap {concurrent_cap}",
                )

        # Daily trade count: UTC midnight rollover. Count today's claims that
        # are 'placed' or 'pending' (in-flight or done), EXCLUDING the
        # current attempt's own row.
        daily_cap = live_cfg.get("max_trades_per_day")
        if daily_cap is None:
            daily_cap = self.cfg.max_trades_per_day
        if daily_cap and daily_cap > 0:
            today_iso = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            execs = [e for e in self.store.list_executions(limit=200)
                      if e.get("ts", "").startswith(today_iso)
                      and e.get("result", "").startswith(("placed", "pending"))
                      and e.get("alert_dedup_key") != current_dedup_key]
            if len(execs) >= daily_cap:
                return PreTradeRejection(
                    "max_trades_per_day",
                    f"{len(execs)} today >= cap {daily_cap}",
                )

        # Equity (live only — paper has no real account). Use the
        # routed sub-account's client when applicable: sizing + caps
        # MUST compare against the account that's actually going to
        # trade, otherwise we size against master's idle balance and
        # send sub-bound orders that violate HL's $10 minimum.
        if mode == "live" and self._client is not None:
            equity_client = self._get_client_for_sub(sub_account_id)
            try:
                equity = await equity_client.get_account_equity_usd()
            except Exception as e:
                return PreTradeRejection("equity_query_failed", str(e))
            # Live override falls back to env-driven cfg floor.
            live_cfg = self.store.get_engine_config()
            min_equity = (live_cfg.get("min_account_equity_usd")
                          or self.cfg.min_account_equity_usd)
            if equity < min_equity:
                return PreTradeRejection(
                    "min_equity",
                    f"equity ${equity:.2f} < floor ${min_equity:.2f}",
                )

        return None

    # Default correlated-entry window when the dashboard knob is unset
    # (NULL). 20 min covers the observed failure modes — same-bar
    # cross-symbol doubles (June 24 pair fired within 1 second) and
    # same-level cross-TF clusters — without blocking a legitimate
    # fresh retest later in the session. Dashboard value 0 disables
    # the guard.
    CORRELATED_ENTRY_WINDOW_MINUTES_DEFAULT = 20.0

    def _check_correlated_entry(self, alert: dict[str, Any],
                                  current_dedup_key: str | None = None,
                                  ) -> PreTradeRejection | None:
        """Reject when another order was placed from the same
        (level_name, side) within the window — on ANY symbol or TF.

        The detector's per-level cooldown already blocks the exact same
        (symbol, level, side, TF, channel); this gate closes the two gaps
        it can't see: the same level swept on a correlated symbol (BTC vs
        ETH), and the same level alerting on multiple TFs at once. Both
        are one trade idea — taking it twice doubles the loss when the
        idea is wrong without doubling the edge when it's right."""
        level_name = (alert.get("level_name") or "").strip()
        side = (alert.get("side") or "").upper()
        if not level_name or side not in ("LONG", "SHORT"):
            return None  # synthetic/test alerts without level info — skip

        live_cfg = self.store.get_engine_config()
        window = live_cfg.get("correlated_entry_window_minutes")
        if window is None:
            window = self.CORRELATED_ENTRY_WINDOW_MINUTES_DEFAULT
        window = float(window)
        if window <= 0:
            return None  # explicitly disabled

        # Scope: 'all_symbols' (default) = one (level, side) idea across
        # the whole universe — BTC taking 'London High SHORT' blocks the
        # ETH/SUI/... copies. 'same_symbol' = each coin may take the idea
        # once; only same-symbol duplicates (e.g. the 5m + 30m pair on
        # one coin) are blocked. Live-tunable so the operator can widen
        # per-wave participation and revert without a deploy.
        scope = (live_cfg.get("correlated_entry_scope")
                 or "all_symbols").strip().lower()
        alert_symbol = (alert.get("symbol") or "").upper()

        try:
            recent = self.store.recent_orders_with_levels(window)
        except Exception as e:
            # Guard is protective, not critical — never block trading on
            # a query failure, but leave a trail.
            log.warning("correlated-entry check failed (skipping): %s", e)
            return None

        for row in recent:
            if current_dedup_key and row.get("alert_dedup_key") == current_dedup_key:
                continue
            row_level = (row.get("level_name") or "").strip()
            row_side = (row.get("side") or "").upper()
            if row_level != level_name or row_side != side:
                continue
            if scope == "same_symbol":
                # alerts-joined symbol ('BTCUSDT'); fall back to the
                # live_orders coin ('BTC') matched by prefix.
                row_symbol = (row.get("symbol") or "").upper()
                row_coin = (row.get("coin") or "").upper()
                if row_symbol:
                    if row_symbol != alert_symbol:
                        continue
                elif not (row_coin and alert_symbol.startswith(row_coin)):
                    continue
            return PreTradeRejection(
                "correlated_entry",
                f"{row.get('symbol') or row.get('coin')} "
                f"{row.get('timeframe') or '?'} {row_side} from "
                f"'{row_level}' placed at {row.get('placed_at')} "
                f"(< {window:g}min ago, scope={scope}) — same idea, "
                f"double risk. Loosen via correlated_entry_scope="
                f"same_symbol or disable via "
                f"correlated_entry_window_minutes=0.",
            )
        return None

    # Per-timeframe minimum SL distance as % of entry. Tight stops on
    # volatile coins get destroyed by HL stop-market slippage: a 0.2%
    # SL with 0.15% slip past the trigger becomes a -1.75R realized
    # loss. The floor below makes slippage a smaller fraction of the
    # stop distance, keeping average loss near the intended -1R.
    # Floors are intentionally TF-scaled — higher TFs have wider
    # natural stops and don't need a tight floor.
    # Share of (equity x leverage) an entry may use. The rest covers
    # fees and mark drift between sizing and fill.
    MARGIN_FIT_BUFFER = 0.85
    # Below this a margin-fitted entry is skipped: HL refuses orders under
    # $10 notional and the 25% TP legs would be far smaller still.
    MIN_FITTED_NOTIONAL_USD = 60.0

    TF_SL_FLOORS_PCT = {
        "5m":  0.004,   # 0.4%
        "15m": 0.005,   # 0.5%
        "30m": 0.006,   # 0.6%
        "1h":  0.007,   # 0.7%
        "4h":  0.008,   # 0.8%
        "1d":  0.010,   # 1.0%
    }

    # NOTE: post-loss cooldown was retired (operator decision —
    # invisible gate, too many missed opportunities). The
    # _check_post_loss_cooldown method, POST_LOSS_R_THRESHOLD,
    # POST_LOSS_COOLDOWN_MINUTES constants, and the DB columns
    # are gone. If you want a similar guard back, build a fresh
    # one — don't resurrect this; the framing assumed paper-mode
    # data that no longer matches the live operating profile.

    def _check_sl_floor(self, alert: dict[str, Any]) -> "PreTradeRejection | None":
        """Reject setups whose SL distance is below the per-TF floor.
        Live override via engine_state.min_sl_pct_of_entry applies
        ACROSS all timeframes when set (a single global floor takes
        priority over the TF-scaled defaults)."""
        try:
            entry = float(alert.get("entry") or 0)
            sl = float(alert.get("sl") or 0)
        except (TypeError, ValueError):
            return None
        if entry <= 0 or sl <= 0:
            return None  # let _position_size raise a clearer error
        sl_pct = abs(entry - sl) / entry
        tf = alert.get("timeframe", "")
        live_cfg = self.store.get_engine_config()
        override = live_cfg.get("min_sl_pct_of_entry")
        if override is not None and float(override) > 0:
            floor = float(override)
            floor_source = "engine config override"
        else:
            floor = self.TF_SL_FLOORS_PCT.get(tf, 0.005)
            floor_source = f"TF-scaled default for {tf}"
        if sl_pct < floor:
            return PreTradeRejection(
                "sl_too_tight",
                (f"SL distance {sl_pct*100:.3f}% < floor "
                 f"{floor*100:.2f}% ({floor_source}). Tight stops "
                 f"compound HL slippage into -1.6R+ losses; this guard "
                 f"keeps avg realized loss near -1R."),
            )
        return None

    async def _position_size(self, alert: dict[str, Any], mode: str,
                                sub_account_id: int | None = None) -> tuple[float, float]:
        """Returns (qty, equity_used). Risk = equity * risk_pct, then qty =
        risk / |entry - sl|, then capped by max_position_usd / entry.

        Reads live overrides from engine_state — risk_pct_per_trade and
        max_position_usd can be tuned from the dashboard without a redeploy.
        Env-driven EngineConfig values are the floor when no override set.

        sub_account_id: equity is queried via the sub's client (not
        master). Without this, a sub with $22 would get sized against
        master's idle $1.27 and the resulting position would be below
        HL's $10 notional minimum -> 'minimum value of $10' rejection."""
        entry = float(alert["entry"])
        sl = float(alert["sl"])
        risk_per_unit = abs(entry - sl)
        if risk_per_unit <= 0:
            raise ValueError(f"non-positive risk_per_unit: entry={entry} sl={sl}")

        if mode == "live" and self._client is not None:
            equity_client = self._get_client_for_sub(sub_account_id)
            equity = await equity_client.get_account_equity_usd()
        else:
            # Paper: assume a $1000 notional account for sizing math. The
            # paper mode is for engine smoke tests, not P&L modelling.
            equity = 1000.0

        live_cfg = self.store.get_engine_config()
        risk_pct = live_cfg.get("risk_pct_per_trade") or self.cfg.risk_pct_per_trade
        # max_position_usd semantics:
        #   None / not set -> use env-driven cfg.max_position_usd
        #   0              -> UNLIMITED (skip the cap, pure risk-pct sizing)
        #   > 0            -> hard USD ceiling on notional
        max_usd = live_cfg.get("max_position_usd")
        if max_usd is None:
            max_usd = self.cfg.max_position_usd

        risk_usd = equity * (risk_pct / 100.0)
        qty = risk_usd / risk_per_unit

        if max_usd and max_usd > 0:
            max_qty = max_usd / entry
            if qty > max_qty:
                log.info("sizing: capped by max_position_usd ($%.2f): %.6f -> %.6f",
                         max_usd, qty, max_qty)
                qty = max_qty

        # Hyperliquid step sizes vary by coin — round to 5 decimals as a
        # safe default. Production code will read szDecimals from the meta
        # endpoint; for Phase B this is a sane floor.
        qty = round(qty, 5)
        if qty <= 0:
            raise ValueError(f"computed qty <= 0 (equity={equity}, risk={risk_per_unit})")
        return qty, equity

    async def _check_slippage(self, alert: dict[str, Any], mode: str) -> PreTradeRejection | None:
        """Slippage check for limit-order entries.

        Two distinct failure modes, handled separately:

          1. Setup invalidated — price has already breached SL. Placing the
             limit now would fill at a worse-than-entry price AND immediately
             trigger SL. Always a reject regardless of slippage tolerance.

          2. Wrong-direction slippage — for LONG, mark is far ABOVE entry
             (we need an unrealistic pullback to fill). For SHORT, mark is
             far BELOW entry (need unrealistic rally). Compared against
             max_entry_slippage_r.

        Notably NOT a reject: mark past entry in the FAVORABLE direction.
        For LONG, mark < entry means the limit would fill immediately at
        a better price than planned — the setup geometry is still valid,
        just front-run. Mirror for SHORT. The previous symmetric check
        rejected these cases too, causing 'slippage_too_high' on otherwise
        actionable setups where price had moved INTO the entry zone.

        Skipped in paper mode (no live mark price needed)."""
        if mode != "live" or self._client is None:
            return None
        entry = float(alert["entry"])
        sl = float(alert["sl"])
        risk = abs(entry - sl)
        if risk <= 0:
            return PreTradeRejection("zero_risk", f"entry={entry} sl={sl}")
        coin = _coin_from_symbol(alert["symbol"])
        try:
            mark = await self._client.get_mark_price(coin)
        except Exception as e:
            return PreTradeRejection("mark_query_failed", str(e))
        side = (alert.get("side") or "LONG").upper()

        # 1. Setup invalidated — price already past SL
        if side == "LONG" and mark <= sl:
            return PreTradeRejection(
                "setup_invalidated",
                f"mark={mark:.4f} <= sl={sl:.4f} (LONG SL breached before entry)",
            )
        if side == "SHORT" and mark >= sl:
            return PreTradeRejection(
                "setup_invalidated",
                f"mark={mark:.4f} >= sl={sl:.4f} (SHORT SL breached before entry)",
            )

        # 2. Wrong-direction slippage (limit needs unreasonable retracement)
        # Live dashboard override > env-driven cfg default. 0 in DB = no
        # override (use env default).
        live_cfg = self.store.get_engine_config()
        slip_cap = (live_cfg.get("max_entry_slippage_r")
                    or self.cfg.max_entry_slippage_r)
        if side == "LONG":
            wrong_dir_slip = mark - entry  # positive = need pullback DOWN to fill
        else:  # SHORT
            wrong_dir_slip = entry - mark  # positive = need rally UP to fill
        if wrong_dir_slip > 0:
            slip_r = wrong_dir_slip / risk
            if slip_r > slip_cap:
                return PreTradeRejection(
                    "slippage_too_high",
                    f"mark={mark:.4f} entry={entry:.4f} side={side} "
                    f"needs {slip_r:.2f}R retracement > cap {slip_cap}R",
                )
        # Else: mark is past entry in the favorable direction — limit fills
        # immediately at a better-than-planned price. No reject.
        return None

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------
    def _build_order_request(self, alert: dict[str, Any], qty: float,
                              dedup_key: str) -> OrderRequest:
        side_long = alert["side"] == "LONG"
        return OrderRequest(
            alert_dedup_key=dedup_key,
            symbol=_coin_from_symbol(alert["symbol"]),
            side="BUY" if side_long else "SELL",
            qty=qty,
            order_type="LIMIT",
            limit_price=float(alert["entry"]),
            sl=float(alert["sl"]),
            tp1=float(alert["tp1"]),
            tp2=float(alert["tp2"]),
            tp3=float(alert["tp3"]),
        )

    def _persist_order(self, req: OrderRequest, res: OrderResult,
                        mode: str, equity: float,
                        sub_account_id: int | None = None,
                        timeframe: str | None = None) -> int:
        return self.store.add_live_order({
            "alert_dedup_key": req.alert_dedup_key,
            "placed_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "network": self.cfg.network if mode == "live" else "paper",
            "symbol": req.symbol,
            "side": req.side,
            "order_type": req.order_type,
            "qty": req.qty,
            "price": req.limit_price,
            "sl": req.sl, "tp1": req.tp1, "tp2": req.tp2, "tp3": req.tp3,
            "exchange_order_id": res.exchange_order_id,
            "status": res.status,
            "filled_qty": res.filled_qty,
            "avg_fill_price": res.avg_fill_price,
            "error_msg": res.error_msg,
            "sub_account_id": sub_account_id,
            "timeframe": timeframe,
        })

    # ------------------------------------------------------------------
    # Protection bracket (SL + 3x TP)
    # ------------------------------------------------------------------
    async def _place_protection(self, req: OrderRequest, entry_res: OrderResult,
                                 mode: str,
                                 client: Any | None = None,
                                 ) -> tuple[dict[str, str | None], str | None]:
        """Submit the SL + 3 TP trigger orders for an entry. Returns
        (oid_map, error_msg). On success error_msg is None; on any failure
        error_msg describes which leg failed. Partial successes still return
        the oid_map for the legs that DID place so cleanup can cancel them."""
        oids: dict[str, str | None] = {
            "sl_oid": None, "tp1_oid": None, "tp2_oid": None, "tp3_oid": None,
        }
        # In paper mode, simulate every leg as "placed" without hitting HL.
        if mode == "paper":
            stub = req.alert_dedup_key[:8]
            oids["sl_oid"] = f"paper-sl-{stub}"
            oids["tp1_oid"] = f"paper-tp1-{stub}"
            oids["tp2_oid"] = f"paper-tp2-{stub}"
            oids["tp3_oid"] = f"paper-tp3-{stub}"
            return oids, None

        # Use the sub-account-scoped client if provided; else master.
        c = client or self._client
        if c is None:
            return oids, "live_client_unavailable"

        # Split qty 50/25/25 across TPs. TP1 takes 50% of the position
        # (the easy-target leg, banks half on first touch), TP2 takes
        # 25%, TP3 is sized at the FULL position to sweep up dust.
        #
        # 50/25/25 was chosen over 33/33/34 because EV math under
        # realistic sweep+reclaim outcome distributions (TP1 hits often,
        # TP3 hits rarely) favors banking more at the easy target.
        # Compounded over 100 trades the difference is ~15% account
        # growth at -1.3R avg loss (see project notes).
        #
        # TP3 is over-sized intentionally: every trigger gets
        # independently rounded to HL's lot size when placed, and three
        # independent floor-roundings can leave a sliver of position
        # unclosed (the "dust" residual). Since all triggers are placed
        # reduce_only=True, HL caps each trigger's actual fill at
        # whatever the position holds at the moment the trigger fires.
        # An over-sized TP3 doesn't over-close — it just sweeps the
        # entire remainder (the 25% slice + rounding dust).
        #
        # Edge behavior:
        #   - Normal sequence (TP1, then TP2, then TP3): TP3's
        #     reduce-only cap == position remaining ~= 25%, exact.
        #   - Gap-through (price spikes past all 3 levels in one bar):
        #     TP1 closes 50%, TP2 closes 25%, TP3 closes the rest.
        #   - TP3 fires alone (rare HL scheduling case): sweeps the
        #     full position at the best TP price — strictly better
        #     than partial fills + dust.
        total = req.qty
        tp1_leg = round(total * 0.50, 6)
        tp2_leg = round(total * 0.25, 6)
        tp_legs = [tp1_leg, tp2_leg, total]
        # Close direction is opposite of entry direction.
        close_is_buy = (req.side == "SELL")

        # SL: full size at the alert's SL price.
        sl_res = await c.place_trigger_order(
            coin=req.symbol, close_side_is_buy=close_is_buy,
            qty=total, trigger_px=req.sl, tpsl="sl", is_market=True,
        )
        if sl_res.status not in ("open", "filled"):
            return oids, f"sl placement {sl_res.status}: {sl_res.error_msg}"
        oids["sl_oid"] = sl_res.exchange_order_id

        # TPs.
        for i, (tp_px, qty) in enumerate(zip([req.tp1, req.tp2, req.tp3], tp_legs), start=1):
            tp_res = await c.place_trigger_order(
                coin=req.symbol, close_side_is_buy=close_is_buy,
                qty=qty, trigger_px=tp_px, tpsl="tp", is_market=True,
            )
            if tp_res.status not in ("open", "filled"):
                return oids, f"tp{i} placement {tp_res.status}: {tp_res.error_msg}"
            oids[f"tp{i}_oid"] = tp_res.exchange_order_id
        return oids, None

    async def _cleanup_unprotected(self, req: OrderRequest, entry_res: OrderResult,
                                    placed_oids: dict[str, str | None],
                                    mode: str,
                                    client: Any | None = None) -> str:
        """Cleanup when protection bracket placement fails partway through.

        Two cases:
          * entry was 'open' (resting limit): cancel the entry + any placed
            triggers. No position exists.
          * entry was 'filled': there IS a real position. Cancel any placed
            triggers, then reduce-only market close the position. NEVER
            leave a live position naked.

        Returns the status to write into live_orders ('cancelled' | 'closed' |
        'error'). Paper mode short-circuits — no actual exchange calls.
        """
        c = client or self._client
        if mode == "paper" or c is None:
            return "cancelled"

        # Always try to cancel any triggers that DID place.
        for oid_key in ("sl_oid", "tp1_oid", "tp2_oid", "tp3_oid"):
            oid = placed_oids.get(oid_key)
            if oid:
                try:
                    await c.cancel_order(req.symbol, oid)
                except Exception:
                    log.exception("cleanup: cancel of %s=%s failed", oid_key, oid)

        if entry_res.status == "open":
            # Position not yet open. Cancel the entry.
            if entry_res.exchange_order_id:
                try:
                    ack = await c.cancel_order(
                        req.symbol, entry_res.exchange_order_id,
                    )
                except Exception:
                    log.exception("cleanup: cancel of entry failed")
                    return "error"
                if not ack:
                    # HL didn't ack the cancel — the limit may STILL be resting.
                    # Reporting 'cancelled' here would be a lie and would cause
                    # the journal to auto-close while the order is live. Return
                    # 'error' so the operator + reconciler treat the row as
                    # 'needs attention'.
                    log.error(
                        "cleanup: HL did not ack cancel of entry oid=%s — "
                        "limit may still be resting on the exchange",
                        entry_res.exchange_order_id,
                    )
                    return "error"
                return "cancelled"
            return "cancelled"

        # entry_res.status == "filled" — position is live and naked. Close it.
        close_is_buy = (req.side == "SELL")
        qty = entry_res.filled_qty or req.qty
        try:
            close_res = await c.close_position_market(
                req.symbol, close_is_buy, qty,
            )
            if close_res.status in ("open", "filled"):
                log.warning("cleanup: closed naked position %s qty=%f", req.symbol, qty)
                return "closed"
            log.error("cleanup: close_position_market returned %s: %s",
                      close_res.status, close_res.error_msg)
            return "error"
        except Exception:
            log.exception("cleanup: close_position_market raised")
            return "error"

    def _reject(self, dedup_key: str, mode: str, reason: str,
                detail: dict[str, Any]) -> PreTradeRejection:
        """Reject a setup that hasn't claimed yet. Records a rejection row in
        executed_setups so the dashboard can see WHY this setup didn't trade
        (different from a no-action 'mode=off' case, which records nothing)."""
        # claim with 'rejected' status — if a prior call already claimed,
        # we don't overwrite (rare; logged).
        if self.store.claim_execution(dedup_key, mode, f"rejected:{reason}", detail):
            pass
        else:
            self.store.update_execution_result(dedup_key, f"rejected:{reason}", detail)
        return PreTradeRejection(reason, str(detail))

    def _record_outcome(self, dedup_key: str, mode: str, result: str,
                        details: dict[str, Any]) -> None:
        if not self.store.claim_execution(dedup_key, mode, result, details):
            self.store.update_execution_result(dedup_key, result, details)

    # ------------------------------------------------------------------
    # Kill-switch helper
    # ------------------------------------------------------------------
    async def cancel_all(self) -> int:
        """Cancel every open order across MASTER AND every enabled sub-
        account. Called by the kill-switch endpoint when transitioning
        to 'off'. Returns total count cancelled.

        Previously only cancelled on master, which left sub-routed
        orders untouched — they'd keep filling after the kill switch."""
        if self._client is None:
            return 0
        total = 0
        # Master first
        try:
            total += await self._client.cancel_all_for_account()
        except Exception:
            log.exception("cancel_all: master failed")
        # Every enabled sub
        try:
            subs = self.store.list_sub_accounts(only_enabled=True)
        except Exception:
            log.exception("cancel_all: list_sub_accounts failed")
            subs = []
        for sub in subs:
            sid = int(sub["id"])
            try:
                sub_client = self._get_client_for_sub(sid)
                if sub_client is None or sub_client is self._client:
                    log.warning("cancel_all: sub=%s client unavailable, skipping", sid)
                    continue
                total += await sub_client.cancel_all_for_account()
            except Exception:
                log.exception("cancel_all: sub=%s failed", sid)
        return total
