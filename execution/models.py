"""Data shapes the engine and client speak in. Keep these provider-agnostic
where possible — the Hyperliquid-specific bits stay inside hyperliquid_client.py."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal

OrderSide = Literal["BUY", "SELL"]
OrderType = Literal["LIMIT", "MARKET"]
OrderStatus = Literal["submitted", "open", "filled", "cancelled", "rejected", "error"]


@dataclass(frozen=True)
class OrderRequest:
    """What the engine wants to place. Provider-agnostic; the client wrapper
    translates this into Hyperliquid SDK calls."""
    alert_dedup_key: str
    symbol: str         # coin code, e.g. "BTC" (NOT "BTCUSDT" — Hyperliquid uses bare)
    side: OrderSide
    qty: float          # base units (BTC, ETH)
    order_type: OrderType
    limit_price: float | None  # None for market
    sl: float
    tp1: float
    tp2: float
    tp3: float


@dataclass(frozen=True)
class OrderResult:
    """Outcome of a place-order attempt. The engine writes this into
    live_orders. status="submitted" means the exchange accepted it; "rejected"
    means the exchange refused (e.g. min-size); "error" means we couldn't
    even reach the exchange."""
    status: OrderStatus
    exchange_order_id: str | None
    filled_qty: float = 0.0
    avg_fill_price: float | None = None
    error_msg: str | None = None
    raw_response: dict | None = None


@dataclass(frozen=True)
class PreTradeRejection:
    """Returned by the engine when a setup is rejected before any exchange
    call. Carries the reason for the audit/UI."""
    reason: str
    detail: str = ""
