"""Async wrapper around the (synchronous) hyperliquid-python-sdk.

Design:
* Lazy-imports the SDK so this module can be imported in test environments
  that don't have hyperliquid-python-sdk installed; the actual SDK objects
  are constructed only inside __init__.
* Each network call runs in asyncio.to_thread with a hard timeout so a
  hung Hyperliquid endpoint never blocks the detector event loop for more
  than EngineConfig.exchange_call_timeout_s.
* The wrapper exposes ONLY the operations the engine needs — adding new
  ones is intentional, not accidental.
* At init time, fetches the universe metadata to cache per-coin
  szDecimals. Order sizes and prices are rounded to those decimals before
  submission — getting this wrong is the most common cause of silent
  "order invalid" rejections from Hyperliquid.
"""
from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Literal

from execution.config import EngineConfig
from execution.models import OrderRequest, OrderResult

log = logging.getLogger("execution.hl")

# Hyperliquid perp price rounding: px must be <= 5 significant figures AND
# <= (MAX_DECIMALS - szDecimals) decimal places. MAX_DECIMALS_PERP = 6.
_MAX_DECIMALS_PERP = 6
_PX_MAX_SIGFIGS = 5

TpSlKind = Literal["sl", "tp"]


class HyperliquidClient:
    def __init__(self, cfg: EngineConfig) -> None:
        if not cfg.has_credentials:
            # Refuse to instantiate with empty creds. Live mode goes through
            # this constructor; if creds are missing the engine must catch
            # this and refuse to enter live mode rather than silently no-op.
            raise RuntimeError(
                "HyperliquidClient requires HYPERLIQUID_ACCOUNT_ADDRESS and "
                "HYPERLIQUID_AGENT_KEY env vars. Refusing to instantiate."
            )
        self.cfg = cfg
        # Lazy import so importing this module never requires the SDK to be
        # present — only constructing a real client does.
        from hyperliquid.exchange import Exchange
        from hyperliquid.info import Info
        from hyperliquid.utils import constants
        from eth_account import Account

        api_url = (
            constants.TESTNET_API_URL if cfg.network == "testnet"
            else constants.MAINNET_API_URL
        )
        wallet = Account.from_key(cfg.agent_private_key)
        # SDK BUG WORKAROUND: hyperliquid.info.Info.__init__ unconditionally
        # iterates spot_meta["universe"] and dereferences spot_meta["tokens"]
        # by index for each entry. When HL's spot meta is briefly
        # inconsistent (a spot pair references a token index that doesn't
        # exist in the tokens array yet — happens transiently when HL
        # adds new spot pairs), the indexing raises IndexError and the
        # whole client construction fails. Since we trade perps only,
        # passing an empty spot_meta short-circuits the loop entirely
        # and the perp-side state we actually use (positions, fills,
        # margin) is untouched. spot_user_state() still works at call
        # time — it's a separate HTTP endpoint that doesn't depend on
        # this metadata.
        empty_spot_meta = {"universe": [], "tokens": []}
        self._info = Info(api_url, skip_ws=True, spot_meta=empty_spot_meta)
        # vault_address: when set (sub-account case), the SDK adds
        # 'subaccount:<addr>' to action signatures so HL routes the
        # action to that wallet instead of the agent's own. Without
        # this, sub-account transfers fail with 'Must deposit before
        # performing actions. User: <agent_addr>'. For master (no
        # vault_address), HL maps the agent to master via the API
        # wallet approval, so no vault tag is needed.
        self._exchange = Exchange(
            wallet, api_url,
            account_address=cfg.account_address,
            vault_address=(cfg.vault_address or None),
            spot_meta=empty_spot_meta,
        )
        # Load + cache szDecimals per coin. Required for correct order sizing
        # AND price rounding (perp px decimals = 6 - szDecimals). Failing
        # here is fatal — we cannot trade without it.
        # szDecimals (order rounding) + per-coin leverage caps, from the
        # universe meta. CLASS-shared (see _shared_* above) so sub-account
        # clients reuse one load. A boot-time failure is no longer fatal
        # drift: ensure_coin_meta() retries lazily before each order, and
        # orders for coins without a cached szDecimals are REFUSED instead
        # of being sent with the 5dp fallback HL rejects as invalid size.
        self._sz_decimals = type(self)._shared_sz_decimals
        self._max_leverage = type(self)._shared_max_leverage
        try:
            self._ingest_meta(self._info.meta())
        except Exception:
            log.exception("Failed to load Hyperliquid universe meta at init — "
                          "will retry lazily before the next order")
        log.info(
            "HyperliquidClient initialized: network=%s agent=%s account=%s coins=%d",
            cfg.network, wallet.address, cfg.account_address, len(self._sz_decimals),
        )

    def max_leverage(self, coin: str) -> int | None:
        """Protocol leverage cap for `coin`, or None when meta didn't load
        (caller should proceed unclamped rather than block the trade)."""
        v = self._max_leverage.get(coin)
        return v if v else None

    # ---- rounding helpers ----
    def _sz_dp(self, coin: str) -> int:
        return self._sz_decimals.get(coin, 5)  # safe default for BTC-like

    def _px_dp(self, coin: str) -> int:
        return max(0, _MAX_DECIMALS_PERP - self._sz_dp(coin))

    def round_size(self, coin: str, qty: float) -> float:
        return round(qty, self._sz_dp(coin))

    def round_price(self, coin: str, px: float) -> float:
        """Round to perp price rules: <= 5 significant figures AND <= px_dp
        decimal places. Whichever is the tighter constraint wins."""
        if px <= 0:
            return px
        # Decimal-place clamp
        dp = self._px_dp(coin)
        rounded_dp = round(px, dp)
        # Significant-figure clamp
        from math import floor, log10
        # number of digits before the decimal point
        magnitude = floor(log10(abs(rounded_dp))) + 1
        # how many decimal places to keep to stay within sig-figs
        keep_dp = max(0, _PX_MAX_SIGFIGS - magnitude)
        rounded_sf = round(rounded_dp, keep_dp)
        # final value satisfies BOTH constraints
        return rounded_sf

    # ---- Read-only queries (Info) ----

    async def get_account_equity_usd(self) -> float:
        """Total account value in USD = spot wallet + perp wallet.

        HL has two distinct wallets per account and the account type
        determines whether they're linked or separate:

        - UNIFIED Account mode (HL's old default, pre-Manual):
            * Spot USDC is the full account equity
            * marginSummary.accountValue MIRRORS the spot balance
              (locked margin is virtual, funds physically stay in spot)
            * Summing spot + accountValue DOUBLE-COUNTS the perp portion
        - MANUAL Account mode (recommended for automated traders):
            * Spot and perp wallets are SEPARATE — different USDC pools
            * marginSummary.accountValue = perp wallet equity only
            * Summing spot + accountValue is the correct total
            * Mid-state (after spot→perp manual moves on some subs)
              produces both > 0 simultaneously

        Detection: if spot ≈ accountValue (within 1% relative), assume
        Unified and return spot. Otherwise sum spot + accountValue.

        Stays roughly constant when a trade opens — locked margin is
        accounted for in accountValue, which equals total perp equity
        including the locked portion.

        History of this function:
          v1: returned accountValue → undercounted in unified
          v2: spot + accountValue → double-counted in unified
          v3: spot if > 0 else accountValue fallback → broke in Manual
              mode when both wallets have funds (mid-sweep states)
          v4 (current): spot + accountValue with Unified-mode detection
              to avoid the double-count case. Correct in both modes."""
        # Spot USDC — primary source
        spot_usdc = 0.0
        fn = getattr(self._info, "spot_user_state", None)
        if callable(fn):
            try:
                spot = await self._call(fn, self.cfg.account_address.lower())
                for b in (spot.get("balances") if isinstance(spot, dict) else []) or []:
                    if isinstance(b, dict) and b.get("coin") == "USDC":
                        spot_usdc = float(b.get("total", 0) or 0)
                        break
            except Exception:
                log.exception("get_account_equity_usd: spot fetch failed")

        # Perp wallet equity via marginSummary.accountValue
        perp_equity = 0.0
        try:
            state = await self._call(self._info.user_state,
                                      self.cfg.account_address.lower())
            if isinstance(state, dict):
                for path in (
                    ("marginSummary", "accountValue"),
                    ("crossMarginSummary", "accountValue"),
                    ("accountValue",),
                ):
                    cur: Any = state
                    ok = True
                    for key in path:
                        if not isinstance(cur, dict) or key not in cur:
                            ok = False
                            break
                        cur = cur[key]
                    if ok:
                        try:
                            val = float(cur)
                            if val > 0:
                                perp_equity = val
                                break
                        except (TypeError, ValueError):
                            continue
        except Exception:
            log.exception("get_account_equity_usd: perp fetch failed")

        # Detect mode and return appropriate total. In Unified mode,
        # spot and perp_equity mirror each other (within rounding) —
        # summing would double-count. In Manual mode, they're separate
        # pools that must be summed.
        if spot_usdc > 0 and perp_equity > 0:
            # Both non-zero — could be either mode. Check if they
            # mirror (Unified) or are distinct (Manual mid-state).
            relative_diff = abs(spot_usdc - perp_equity) / max(spot_usdc, perp_equity)
            if relative_diff < 0.01:
                # Within 1% — Unified mode mirroring. Return one.
                return spot_usdc
            # Distinct — Manual mode with funds in both wallets.
            return spot_usdc + perp_equity
        # Only one wallet has funds — return that side.
        return spot_usdc + perp_equity

    async def get_raw_user_state(self) -> dict[str, Any]:
        """Diagnostic: the raw user_state response for the configured
        account. Used by /admin/diagnostics so the operator can see
        exactly what HL is reporting (helps debug 'engine says $0 but
        my wallet shows $190' issues). Lowercases the address before
        sending because HL is case-insensitive but some SDK paths are
        not."""
        return await self._call(self._info.user_state,
                                 self.cfg.account_address.lower())

    async def get_raw_spot_state(self) -> dict[str, Any]:
        """Diagnostic only — spot account state. For unified accounts the
        SDK's user_state may not be where balances are reported, and the
        funds could be sitting on the spot side. Best-effort: not every
        SDK version exposes spot_user_state."""
        fn = getattr(self._info, "spot_user_state", None)
        if not callable(fn):
            return {"unsupported": "info.spot_user_state not in this SDK version"}
        return await self._call(fn, self.cfg.account_address.lower())

    async def get_fills_for_oids(self, oids: list[str],
                                    since_ms: int) -> list[dict]:
        """Return user_fills matching any of the given order IDs.

        Used by the reconciler to get ACTUAL fill data (with
        closedPnl) instead of relying on query_order_status — which
        returns inconsistent shapes for trigger orders (SL/TP) when
        they fire. The trigger's status may not be 'filled' even
        though it executed; HL creates a child market order under
        a different oid for the actual execution.

        Matches both:
          - fill.oid (exact match: direct fills)
          - fill.parentOid (trigger-order child fills)

        since_ms: window start to limit fill query. Should be the
        trade's opened_at to keep response small."""
        try:
            fills = await self._call(
                self._info.user_fills_by_time,
                self.cfg.account_address.lower(),
                int(since_ms),
            )
        except Exception:
            log.exception("get_fills_for_oids failed")
            return []
        if not isinstance(fills, list):
            return []
        wanted = {str(o) for o in oids if o}
        out = []
        for f in fills:
            if not isinstance(f, dict):
                continue
            oid = str(f.get("oid") or "")
            parent = str(f.get("parentOid") or "")
            if oid in wanted or parent in wanted:
                out.append(f)
        return out

    async def get_fills_for_coin(self, coin: str, since_ms: int) -> list[dict]:
        """Return ALL user_fills on `coin` since since_ms, regardless
        of oid. Used as a fallback when a position closed externally
        (manual close on HL UI, liquidation, opposite-side netting)
        and the closing fill isn't on any oid we know about. The
        per-oid filter in get_fills_for_oids would miss those."""
        try:
            fills = await self._call(
                self._info.user_fills_by_time,
                self.cfg.account_address.lower(),
                int(since_ms),
            )
        except Exception:
            log.exception("get_fills_for_coin failed coin=%s", coin)
            return []
        if not isinstance(fills, list):
            return []
        return [f for f in fills
                if isinstance(f, dict) and str(f.get("coin", "")) == coin]

    async def get_realized_pnl_since(self, start_time_ms: int) -> dict[str, Any]:
        """Sum HL's actual realized P&L from user_fills since start_time_ms.

        Returns:
          {
            "realized_pnl_usd": float,  # net (closedPnl - fee) summed
            "gross_realized_pnl_usd": float,  # closedPnl summed (pre-fee)
            "total_fees_usd": float,
            "fill_count": int,
            "first_fill_ts": int | None,
            "last_fill_ts": int | None,
          }

        Source of truth — pulled directly from HL's fill records, NOT
        computed from our DB. Used by the 💰 panel so realized $ matches
        what HL UI shows even if our journal_entries is out of sync."""
        try:
            fills = await self._call(
                self._info.user_fills_by_time,
                self.cfg.account_address.lower(),
                int(start_time_ms),
            )
        except Exception as e:
            log.exception("get_realized_pnl_since: user_fills_by_time failed")
            return {"error": f"{type(e).__name__}: {e}",
                     "realized_pnl_usd": 0.0,
                     "gross_realized_pnl_usd": 0.0,
                     "total_fees_usd": 0.0, "fill_count": 0,
                     "first_fill_ts": None, "last_fill_ts": None}
        if not isinstance(fills, list):
            return {"realized_pnl_usd": 0.0,
                     "gross_realized_pnl_usd": 0.0,
                     "total_fees_usd": 0.0, "fill_count": 0,
                     "first_fill_ts": None, "last_fill_ts": None}
        gross = 0.0
        fees = 0.0
        first_ts = None
        last_ts = None
        for f in fills:
            try:
                pnl = float(f.get("closedPnl", 0) or 0)
                fee = float(f.get("fee", 0) or 0)
                gross += pnl
                fees += fee
                ts = int(f.get("time", 0) or 0)
                if ts:
                    if first_ts is None or ts < first_ts:
                        first_ts = ts
                    if last_ts is None or ts > last_ts:
                        last_ts = ts
            except (TypeError, ValueError):
                continue
        return {
            "realized_pnl_usd": round(gross - fees, 4),
            "gross_realized_pnl_usd": round(gross, 4),
            "total_fees_usd": round(fees, 4),
            "fill_count": len(fills),
            "first_fill_ts": first_ts,
            "last_fill_ts": last_ts,
        }

    def agent_address(self) -> str:
        """The agent wallet's public address (derived from agent_private_key).
        Diagnostic only — useful for confirming the right agent is approved
        on Hyperliquid."""
        from eth_account import Account
        return Account.from_key(self.cfg.agent_private_key).address

    async def list_open_orders(self) -> list[dict[str, Any]]:
        """All open + trigger orders for the account. Used by the
        reconciler to detect cancels/fills since last poll."""
        return await self._call(self._info.open_orders, self.cfg.account_address) or []

    async def list_frontend_open_orders(self) -> list[dict[str, Any]]:
        """Same as list_open_orders, but uses HL's `frontendOpenOrders`
        endpoint which includes the extra fields needed to classify
        trigger orders: `isTrigger`, `triggerPx`, `triggerCondition`,
        `reduceOnly`, `orderType`, `isPositionTpsl`.

        Use this when you need to tell TP / SL / limit apart (e.g. the
        import-from-HL recovery flow). The reconciler uses the basic
        endpoint because it only needs oids."""
        return await self._call(self._info.frontend_open_orders, self.cfg.account_address) or []

    async def query_order_status(self, oid: str) -> dict[str, Any] | None:
        """Look up an order by oid. Returns the HL order_status response or
        None if not found / malformed."""
        try:
            oid_int = int(oid)
        except (TypeError, ValueError):
            return None
        try:
            return await self._call(self._info.query_order_by_oid,
                                     self.cfg.account_address, oid_int)
        except Exception:
            log.exception("query_order_status failed for oid=%s", oid)
            return None

    async def list_open_positions(self) -> list[dict[str, Any]]:
        """Open perp positions for the main account, as raw HL dicts. Used
        by the engine's pre-trade concurrent-positions cap and by the
        reconciliation loop."""
        state = await self._call(self._info.user_state, self.cfg.account_address)
        out = []
        for ap in state.get("assetPositions", []):
            pos = ap.get("position", {})
            sz = float(pos.get("szi", 0))
            if sz != 0:
                out.append(pos)
        return out

    async def get_mark_price(self, symbol: str) -> float:
        """Latest mark price for a symbol (e.g. 'BTC'). Hyperliquid serves
        these via the `allMids` endpoint as a dict {coin: midpx_str}."""
        mids = await self._call(self._info.all_mids)
        px = mids.get(symbol)
        if px is None:
            raise ValueError(f"no mark price for {symbol!r} in allMids response")
        return float(px)

    # ---- Mutations (Exchange) ----

    async def place_order(self, req: OrderRequest) -> OrderResult:
        """Submit the entry order. Returns OrderResult — never raises for
        protocol-level rejections; only raises for unreachable-exchange /
        timeout. Engine submits SL+TP triggers separately via
        place_trigger_order() after this returns."""
        is_buy = req.side == "BUY"
        order_type: dict[str, Any]
        if req.order_type == "MARKET":
            order_type = {"limit": {"tif": "Ioc"}}  # HL "market" = IOC limit
            limit_px = self.round_price(req.symbol, req.limit_price or 0.0)
        else:
            order_type = {"limit": {"tif": "Gtc"}}
            limit_px = self.round_price(req.symbol, float(req.limit_price or 0.0))
        if not await self.ensure_coin_meta(req.symbol):
            return OrderResult(
                status="rejected", exchange_order_id=None,
                error_msg=f"szDecimals unknown for {req.symbol} (universe "
                          f"meta unavailable) — refusing to send a size HL "
                          f"would reject as invalid")
        qty = self.round_size(req.symbol, req.qty)

        try:
            resp = await self._call(
                self._exchange.order,
                req.symbol, is_buy, qty, limit_px,
                order_type, False,  # reduce_only=False
            )
        except Exception as e:
            log.exception("place_order errored for %s", req.alert_dedup_key)
            return OrderResult(
                status="error", exchange_order_id=None,
                error_msg=f"{type(e).__name__}: {e}",
            )
        return self._parse_order_response(resp, fallback_qty=qty)

    def signer_address(self) -> str | None:
        """Address of the agent wallet this client SIGNS with, derived
        from the configured private key. Distinct from account_address
        (the account being traded): HL validates each order's signature
        against the approved, unexpired agents of that account, and a
        dead agent fails every order with
        {'status': 'err', 'response': 'User or API Wallet ... does not exist.'}"""
        try:
            from eth_account import Account
            return str(Account.from_key(self.cfg.agent_private_key).address)
        except Exception:
            return None

    async def list_approved_agents(self, user_address: str | None = None) -> list[dict]:
        """HL 'extraAgents' info query: the agent wallets currently
        approved for `user_address` (default: this client's account),
        each with name, address and validUntil (ms epoch). HL prunes
        EXPIRED agents from this list, so a signer that is absent has
        expired or was never approved. Agent keys are approved for at
        most 180 days — a system that has traded longer than that WILL
        hit this and needs key rotation."""
        addr = (user_address or self.cfg.account_address or "").lower()
        if not addr:
            return []
        try:
            resp = await self._call(
                self._info.post, "/info", {"type": "extraAgents", "user": addr})
        except Exception:
            log.exception("extraAgents query failed for %s", addr)
            return []
        return resp if isinstance(resp, list) else []

    async def list_hl_sub_accounts(self) -> list[dict] | None:
        """HL 'subAccounts' info query for this client's account: the
        sub-accounts that actually exist under it on Hyperliquid, each
        with 'subAccountUser' (address) and 'name'. Returns None on
        query failure, so callers can tell "couldn't check" apart from
        "has none"."""
        addr = (self.cfg.account_address or "").lower()
        if not addr:
            return None
        try:
            resp = await self._call(
                self._info.post, "/info", {"type": "subAccounts", "user": addr})
        except Exception:
            log.exception("subAccounts query failed for %s", addr)
            return None
        if resp is None:
            return []
        return resp if isinstance(resp, list) else None

    def _parse_order_response(self, resp: Any, fallback_qty: float = 0.0) -> OrderResult:
        """Translate Hyperliquid's {status, response.data.statuses[0]} envelope
        into an OrderResult. Centralized so place_order / place_trigger_order /
        close_position_market all agree on the shape."""
        # HL response format: {"status": "ok"|"err", "response": {...}}
        # On success: response.data.statuses[0] is one of:
        #   {"resting": {"oid": ...}}              -> entry resting
        #   {"filled": {"oid": ..., "totalSz": ..., "avgPx": ...}}  -> immediate fill
        #   {"error": "..."}                        -> exchange refused
        if resp.get("status") != "ok":
            return OrderResult(status="rejected", exchange_order_id=None,
                                error_msg=str(resp), raw_response=resp)
        statuses = resp.get("response", {}).get("data", {}).get("statuses", [])
        if not statuses:
            return OrderResult(status="error", exchange_order_id=None,
                                error_msg="empty statuses array from HL",
                                raw_response=resp)
        s = statuses[0]
        if "error" in s:
            return OrderResult(status="rejected", exchange_order_id=None,
                                error_msg=str(s["error"]), raw_response=resp)
        if "resting" in s:
            return OrderResult(status="open",
                                exchange_order_id=str(s["resting"].get("oid", "")),
                                raw_response=resp)
        if "filled" in s:
            f = s["filled"]
            return OrderResult(
                status="filled",
                exchange_order_id=str(f.get("oid", "")),
                filled_qty=float(f.get("totalSz", fallback_qty)),
                avg_fill_price=float(f.get("avgPx", 0)) or None,
                raw_response=resp,
            )
        return OrderResult(status="submitted", exchange_order_id=None,
                            error_msg=f"unrecognized status shape: {s}",
                            raw_response=resp)

    async def place_trigger_order(self, *, coin: str, close_side_is_buy: bool,
                                   qty: float, trigger_px: float,
                                   tpsl: TpSlKind, is_market: bool = True) -> OrderResult:
        """Submit a reduce-only trigger order (stop loss or take profit).

        On Hyperliquid, TP/SL are independent conditional orders, not bracket
        attachments. They can be placed BEFORE the entry fills — they sit
        dormant until a non-zero position exists, then become eligible to
        fire on mark-price crossing trigger_px.

        is_market=True (default) executes as market on trigger, which gets the
        position closed even in fast markets. False = limit at trigger_px,
        which can miss in a fast-moving sweep — bad for stop losses.
        """
        if not await self.ensure_coin_meta(coin):
            return OrderResult(
                status="rejected", exchange_order_id=None,
                error_msg=f"szDecimals unknown for {coin} (universe meta "
                          f"unavailable) — refusing trigger with a doomed size")
        rounded_qty = self.round_size(coin, qty)
        rounded_px = self.round_price(coin, trigger_px)
        order_type = {
            "trigger": {
                "triggerPx": rounded_px,
                "isMarket": is_market,
                "tpsl": tpsl,  # 'sl' or 'tp'
            }
        }
        # limit_px is ignored by HL when order_type=trigger, but the SDK still
        # requires SOMETHING. Use the trigger price.
        try:
            resp = await self._call(
                self._exchange.order,
                coin, close_side_is_buy, rounded_qty, rounded_px,
                order_type, True,  # reduce_only=True
            )
        except Exception as e:
            log.exception("place_trigger_order errored coin=%s tpsl=%s", coin, tpsl)
            return OrderResult(
                status="error", exchange_order_id=None,
                error_msg=f"{type(e).__name__}: {e}",
            )
        return self._parse_order_response(resp)

    async def place_reduce_only_limit(self, *, coin: str, close_side_is_buy: bool,
                                       qty: float, limit_px: float) -> OrderResult:
        """Resting reduce-only limit order (maker TP).

        A trigger TP fires -> market -> taker fee + trigger slippage. This
        instead RESTS in the book at the exact price and fills as maker
        (~1/3 the fee, zero slippage). MUST only be placed while the
        position exists — HL rejects reduce-only orders that cannot
        reduce, which is why the engine places trigger TPs up-front
        (dormant until fill) and the reconciler converts them to maker
        limits only after the entry fills.

        Tif is Gtc, NOT Alo (post-only): if price has already moved past
        the TP by the time this goes up, the order crosses and fills
        immediately as taker — the same outcome the trigger would have
        produced, instead of an Alo rejection losing the leg."""
        if not await self.ensure_coin_meta(coin):
            return OrderResult(
                status="rejected", exchange_order_id=None,
                error_msg=f"szDecimals unknown for {coin} (universe meta "
                          f"unavailable) — refusing limit with a doomed size")
        rounded_qty = self.round_size(coin, qty)
        rounded_px = self.round_price(coin, limit_px)
        try:
            resp = await self._call(
                self._exchange.order,
                coin, close_side_is_buy, rounded_qty, rounded_px,
                {"limit": {"tif": "Gtc"}}, True,  # reduce_only=True
            )
        except Exception as e:
            log.exception("place_reduce_only_limit errored coin=%s", coin)
            return OrderResult(
                status="error", exchange_order_id=None,
                error_msg=f"{type(e).__name__}: {e}",
            )
        return self._parse_order_response(resp)

    async def close_position_market(self, coin: str, close_side_is_buy: bool,
                                     qty: float) -> OrderResult:
        """Emergency reduce-only market close. Used when protection-order
        placement fails after the entry has filled — we MUST flat the
        position rather than leave it naked."""
        # Best-effort meta heal, but NEVER refuse a close — flattening a
        # naked position beats a guaranteed refusal; worst case HL rejects
        # the size and the caller's error path engages.
        try:
            await self.ensure_coin_meta(coin)
        except Exception:
            pass
        rounded_qty = self.round_size(coin, qty)
        # Aggressive limit price (well past any reasonable spread) so the
        # Ioc fills immediately. For a SELL-to-close, set the limit far
        # below market; for BUY-to-close, far above.
        try:
            mids = await self._call(self._info.all_mids)
            mid = float(mids[coin])
        except Exception as e:
            return OrderResult(status="error", exchange_order_id=None,
                                error_msg=f"close: mid lookup failed: {e}")
        slippage_bps = 50  # 0.5% — fast-market protection
        if close_side_is_buy:
            limit_px = self.round_price(coin, mid * (1 + slippage_bps / 10_000))
        else:
            limit_px = self.round_price(coin, mid * (1 - slippage_bps / 10_000))
        try:
            resp = await self._call(
                self._exchange.order,
                coin, close_side_is_buy, rounded_qty, limit_px,
                {"limit": {"tif": "Ioc"}}, True,  # reduce_only=True
            )
        except Exception as e:
            log.exception("close_position_market errored coin=%s", coin)
            return OrderResult(status="error", exchange_order_id=None,
                                error_msg=f"{type(e).__name__}: {e}")
        return self._parse_order_response(resp)

    async def usd_class_transfer(self, amount: float, to_perp: bool) -> dict:
        """Move USDC between this account's spot and perps wallets.
        to_perp=True: spot -> perps. to_perp=False: perps -> spot.

        Necessary for legacy (non-unified) accounts where the engine
        finds funds in spot but HL rejects perp orders for lack of
        margin. Returns the raw HL response dict so the caller can
        report success/failure."""
        try:
            resp = await self._call(
                self._exchange.usd_class_transfer,
                float(amount), bool(to_perp),
            )
            return resp if isinstance(resp, dict) else {"status": "unknown", "raw": str(resp)}
        except Exception as e:
            log.exception("usd_class_transfer failed amount=%s to_perp=%s",
                          amount, to_perp)
            return {"status": "error", "error": f"{type(e).__name__}: {e}"}

    # Hard cap on a single sub_account_transfer call. Defensive against
    # a units-conversion bug accidentally sending 1,000,000x the intended
    # amount. Raise this if you genuinely need to move > $10k between
    # master and a sub in a single call.
    SUB_ACCOUNT_TRANSFER_CAP_USD = 10_000.0

    async def sub_account_transfer(self, sub_address: str, usd_amount: float,
                                     is_deposit: bool) -> dict:
        """Move perp-wallet USDC between this account and a sub-account.
        Must be called on the MASTER client — sub-scoped clients can't
        initiate. is_deposit=True: master → sub. False: sub → master.

        HL's `usd` field is in micro-USDC (6 decimals): $100 = 100_000_000.
        We accept float USD here and convert with rounding to avoid
        losing/gaining sub-cent dust. Hard-capped at
        SUB_ACCOUNT_TRANSFER_CAP_USD as a units-bug safety net."""
        amount = float(usd_amount)
        if amount <= 0:
            return {"status": "error", "error": "amount must be > 0"}
        if amount > self.SUB_ACCOUNT_TRANSFER_CAP_USD:
            return {"status": "error",
                    "error": f"amount ${amount} exceeds per-call cap "
                             f"${self.SUB_ACCOUNT_TRANSFER_CAP_USD}"}
        usd_micro = int(round(amount * 1_000_000))
        log.warning(
            "sub_account_transfer: sub=%s... amount=$%.2f (%d micro-USDC) is_deposit=%s",
            sub_address[:10], amount, usd_micro, is_deposit,
        )
        try:
            resp = await self._call(
                self._exchange.sub_account_transfer,
                sub_address, bool(is_deposit), usd_micro,
            )
            return resp if isinstance(resp, dict) else {"status": "unknown", "raw": str(resp)}
        except Exception as e:
            log.exception(
                "sub_account_transfer failed sub=%s amount=%s is_deposit=%s",
                sub_address, usd_amount, is_deposit,
            )
            return {"status": "error", "error": f"{type(e).__name__}: {e}"}

    async def update_leverage(self, coin: str, leverage: int,
                                is_cross: bool = True) -> bool:
        """Set the leverage for a coin on this account. Persists on HL.
        Without this, HL defaults to 1x — a sub with $22 trying to
        place an $88 notional position would hit 'insufficient margin'.
        Returns True if HL acknowledged. Idempotent: setting the same
        leverage again is a no-op on HL's side."""
        try:
            resp = await self._call(
                self._exchange.update_leverage, int(leverage), coin, bool(is_cross),
            )
        except Exception:
            log.exception("update_leverage failed coin=%s lev=%s cross=%s",
                          coin, leverage, is_cross)
            return False
        return resp.get("status") == "ok"

    async def cancel_order(self, symbol: str, exchange_order_id: str) -> bool:
        """Best-effort cancel. Returns True if HL acknowledged the cancel."""
        try:
            oid = int(exchange_order_id)
        except ValueError:
            log.warning("cancel_order: non-integer oid %r", exchange_order_id)
            return False
        try:
            resp = await self._call(self._exchange.cancel, symbol, oid)
        except Exception:
            log.exception("cancel_order failed for oid=%s", oid)
            return False
        return resp.get("status") == "ok"

    async def cancel_all_for_account(self) -> int:
        """Cancel every open order on the main account. Used by the kill
        switch. Returns the count of cancels attempted."""
        positions = await self.list_open_positions()  # informational
        # HL doesn't expose a 'cancel all'; iterate open orders.
        open_orders = await self._call(self._info.open_orders, self.cfg.account_address)
        n = 0
        for o in open_orders or []:
            try:
                await self._call(self._exchange.cancel, o["coin"], int(o["oid"]))
                n += 1
            except Exception:
                log.exception("cancel_all: failed on %s", o)
        log.warning("cancel_all_for_account: %d cancels attempted (%d positions open)",
                    n, len(positions))
        return n

    # ---- internals ----

    # Cacheable INFO read methods. The reconciler + every dashboard widget
    # poll these every few seconds — without coalescing, an 11-account
    # setup easily exceeds HL's CloudFront rate limit and gets a cascade
    # of 429s. We cache by (function name, args) with a short TTL so
    # concurrent callers within the window share one fetch. Mutations
    # (place_order, cancel, transfers, leverage updates) are NEVER cached
    # and skip this path entirely.
    _CACHEABLE_INFO_METHODS = frozenset({
        "user_state", "spot_user_state",
        "open_orders", "frontend_open_orders",
        "all_mids", "meta", "spot_meta",
        "query_order_by_oid",
        "user_fills_by_time",
    })
    _CACHE_TTL_SECONDS = 4.0
    # Class-level cache shared across all clients for the same HL account.
    # Key: (network, account_address, method_name, args_tuple). Value:
    # (timestamp, result). Bounded by natural TTL expiry; no LRU needed at
    # this scale.
    _info_cache: dict[tuple, tuple[float, Any]] = {}
    _info_cache_locks: dict[tuple, asyncio.Lock] = {}

    # Universe meta caches are CLASS-shared: one successful load heals
    # master AND every sub-account client, and the lazy reload below can
    # repair a failed boot-time load without a redeploy.
    _shared_sz_decimals: dict[str, int] = {}
    _shared_max_leverage: dict[str, int] = {}
    _meta_reload_lock: asyncio.Lock = asyncio.Lock()
    _meta_last_reload_attempt: float = -1e9
    _META_RETRY_INTERVAL_S = 30.0

    def _ingest_meta(self, meta: dict) -> None:
        """Populate the shared szDecimals + maxLeverage caches from a
        metaAndAssetCtxs/meta payload. Tolerant of partial rows."""
        for asset in (meta or {}).get("universe", []):
            name = asset.get("name")
            if not name:
                continue
            try:
                self._sz_decimals[name] = int(asset.get("szDecimals", 5))
            except (TypeError, ValueError):
                continue
            try:
                lev = int(asset.get("maxLeverage", 0) or 0)
                if lev:
                    self._max_leverage[name] = lev
            except (TypeError, ValueError):
                pass

    async def ensure_coin_meta(self, coin: str) -> bool:
        """Self-healing universe meta. The boot-time load can fail (e.g.
        429 during restart churn) — before this existed, an empty cache
        silently made every size round to the 5dp fallback, which BTC/ETH
        survive by coincidence while coarse-granularity alts (LINK/DOGE/
        AVAX…) got 'Order has invalid size' on EVERY order until the next
        deploy. Reloads meta at most once per _META_RETRY_INTERVAL_S
        across all client instances. Returns True when `coin` has a real
        szDecimals entry."""
        if coin in self._sz_decimals:
            return True
        cls = type(self)
        async with cls._meta_reload_lock:
            if coin in self._sz_decimals:
                return True
            now = time.monotonic()
            if now - cls._meta_last_reload_attempt < cls._META_RETRY_INTERVAL_S:
                return False
            cls._meta_last_reload_attempt = now
            try:
                meta = await self._call(self._info.meta)
                self._ingest_meta(meta)
                log.warning("universe meta reloaded lazily: %d coins cached",
                            len(self._sz_decimals))
            except Exception:
                log.exception("lazy universe meta reload failed — orders for "
                               "uncached coins stay refused until it succeeds")
        return coin in self._sz_decimals

    async def _call(self, fn, *args, **kwargs):
        """Run a sync SDK call off the event loop with a hard timeout.

        Cacheable INFO endpoints get a TTL-coalesced cache so concurrent
        callers (reconciler + multiple dashboard widgets) share one fetch
        instead of hammering HL into rate limits. 429 responses trigger
        a single exponential-backoff retry; persistent 429s raise so the
        caller's existing error path engages.
        """
        method_name = getattr(fn, "__name__", "")
        is_cacheable = (
            method_name in self._CACHEABLE_INFO_METHODS
            and not kwargs  # keep cache keys simple
        )

        if is_cacheable:
            key = (self.cfg.network,
                   (self.cfg.account_address or "").lower(),
                   method_name,
                   tuple(args))
            now = time.monotonic()
            # Fresh cached value? Serve it.
            entry = HyperliquidClient._info_cache.get(key)
            if entry and (now - entry[0]) < self._CACHE_TTL_SECONDS:
                return entry[1]
            # Coalesce concurrent in-flight calls for the same key.
            lock = HyperliquidClient._info_cache_locks.setdefault(
                key, asyncio.Lock())
            async with lock:
                entry = HyperliquidClient._info_cache.get(key)
                if entry and (time.monotonic() - entry[0]) < self._CACHE_TTL_SECONDS:
                    return entry[1]
                result = await self._call_with_429_retry(fn, *args, **kwargs)
                HyperliquidClient._info_cache[key] = (time.monotonic(), result)
                return result

        return await self._call_with_429_retry(fn, *args, **kwargs)

    async def _call_with_429_retry(self, fn, *args, **kwargs):
        """Backoff retries on HL 429 (rate limit). Bar-close waves across
        a 10-coin universe burst 25+ calls in seconds; the original single
        retry proved insufficient (an XRP placement died through it).
        Persistent 429 still raises so callers' error paths engage."""
        last_exc: Exception | None = None
        for delay in (None, 1.5, 3.5):
            if delay is not None:
                await asyncio.sleep(delay)
            try:
                return await asyncio.wait_for(
                    asyncio.to_thread(fn, *args, **kwargs),
                    timeout=self.cfg.exchange_call_timeout_s,
                )
            except Exception as e:
                if "429" not in str(e):
                    raise
                last_exc = e
        raise last_exc  # three 429s in a row — genuinely rate-limited
