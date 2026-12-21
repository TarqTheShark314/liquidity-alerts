"""Execution-engine configuration. Read once from env at startup; the engine
re-reads engine_state.mode from SQLite on every order, so the kill switch is
immediate without restarting."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Literal

Network = Literal["testnet", "mainnet"]


@dataclass(frozen=True)
class EngineConfig:
    # ---- Hyperliquid connection ----
    # testnet by default — code refuses to silently graduate to mainnet.
    # Setting HYPERLIQUID_NETWORK=mainnet is the explicit opt-in step.
    network: Network = "testnet"
    # Account address of the MAIN wallet (the one with the deposit) that the
    # agent acts on behalf of. NOT the agent's own address — that's derived
    # from agent_private_key.
    account_address: str = ""
    # Private key (hex, 0x-prefixed or bare) of the agent wallet generated
    # via approveAgent on Hyperliquid. The agent can place/cancel orders but
    # cannot withdraw — that's the security boundary that makes a hot key
    # acceptable on Railway.
    agent_private_key: str = ""
    # Sub-account / vault address that this agent acts ON BEHALF OF.
    # When set, the SDK adds 'subaccount:<addr>' to action signatures so
    # HL routes actions (orders, transfers, leverage updates) to the
    # sub's wallet instead of the agent's own. Required for sub-account
    # transfers to work — otherwise HL returns 'Must deposit before
    # performing actions' targeting the agent's empty wallet.
    # Empty (default) = master mode (agent acts for master itself,
    # which HL maps via API wallet approval; no vault tag needed).
    vault_address: str = ""

    # ---- Risk caps (defense in depth) ----
    # Percent of account equity to risk per trade. 1.0 = 1% (matches the
    # per-CLAUDE.md risk rule). Floor is on engine.process_setup, not env.
    risk_pct_per_trade: float = 1.0
    # Hard cap on USD position size, regardless of equity * risk_pct math.
    # A safety net for Phase 3's "$100-500/trade until 3 months of paper-
    # matching performance" — set low while learning.
    max_position_usd: float = 500.0
    # Refuse to place an order if account equity drops below this (USD).
    # Defends against trading a withdrawn or near-empty account.
    min_account_equity_usd: float = 50.0
    # Maximum simultaneous open positions (across all symbols). 2 matches
    # the 2-trades-per-day rule but at the position-count layer.
    max_concurrent_positions: int = 2
    # Maximum trades opened per UTC day. The detector dedupes setups but
    # without a count cap, a busy day could spawn many trades.
    max_trades_per_day: int = 4
    # Reject the order if current mark price has drifted from the detector's
    # entry by more than this many risk-units. Catches "the alert is stale,
    # the market has run away". 0.5 = half-R.
    max_entry_slippage_r: float = 0.5

    # ---- Grade gate ----
    # Only place live orders for alerts with grade in this set. Strict-only
    # by convention; the loose channel never trades regardless.
    allowed_grades: tuple[str, ...] = ("A+", "A")
    allowed_channels: tuple[str, ...] = ("strict",)

    # ---- Timeouts ----
    # Each call to Hyperliquid is wrapped with this timeout. The engine never
    # blocks the detector loop for longer than this on a hung exchange call.
    exchange_call_timeout_s: float = 6.0
    # How many TF-intervals an unfilled limit can rest before the
    # reconciler cancels it + its brackets. 5x means a 15m alert's limit
    # is cancelled after ~75 min of unfilled rest. Live-tunable from
    # the dashboard; this is the env-driven fallback.
    unfilled_limit_timeout_multiplier: float = 5.0
    # Leverage the engine sets on HL before each order. HL defaults to
    # 1x — sub-account trades typically hit 'insufficient margin' at
    # 1x because $22 equity only covers ~$22 notional. 15x cross gives
    # ~$330 notional capacity per $22, plenty for typical setups while
    # keeping liquidation distance at ~6.7% (well outside normal SLs).
    default_leverage: int = 15

    @classmethod
    def from_env(cls) -> "EngineConfig":
        """Build config from environment. None of these are required at boot —
        a missing agent key just means live mode will refuse to start (paper
        mode still works). That keeps the deploy bootable for Phase 1 users
        who haven't done the testnet wallet setup yet."""
        net = os.environ.get("HYPERLIQUID_NETWORK", "testnet").lower()
        if net not in ("testnet", "mainnet"):
            raise ValueError(f"HYPERLIQUID_NETWORK must be testnet|mainnet, got {net!r}")
        return cls(
            network=net,  # type: ignore[arg-type]
            account_address=os.environ.get("HYPERLIQUID_ACCOUNT_ADDRESS", "").strip(),
            agent_private_key=os.environ.get("HYPERLIQUID_AGENT_KEY", "").strip(),
            risk_pct_per_trade=float(os.environ.get("RISK_PCT_PER_TRADE", "1.0")),
            max_position_usd=float(os.environ.get("MAX_POSITION_USD", "500")),
            min_account_equity_usd=float(os.environ.get("MIN_ACCOUNT_EQUITY_USD", "50")),
            max_concurrent_positions=int(os.environ.get("MAX_CONCURRENT_POSITIONS", "2")),
            max_trades_per_day=int(os.environ.get("MAX_TRADES_PER_DAY", "4")),
            max_entry_slippage_r=float(os.environ.get("MAX_ENTRY_SLIPPAGE_R", "0.5")),
            unfilled_limit_timeout_multiplier=float(
                os.environ.get("UNFILLED_LIMIT_TIMEOUT_MULTIPLIER", "5.0")),
            default_leverage=int(os.environ.get("DEFAULT_LEVERAGE", "15")),
        )

    @property
    def has_credentials(self) -> bool:
        """True iff live mode can actually run. Used by the engine to refuse
        to transition into live when keys aren't configured."""
        return bool(self.account_address) and bool(self.agent_private_key)
