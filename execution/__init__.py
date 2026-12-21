"""Phase B: auto-trading execution engine.

Public surface:
    from execution import ExecutionEngine, EngineConfig

Mode persistence + kill switch live in dashboard.py (Store.get_engine_mode /
set_engine_mode); this package consumes that flag and turns FULL_SETUP alerts
into Hyperliquid orders.
"""
from execution.config import EngineConfig
from execution.engine import ExecutionEngine
from execution.models import OrderRequest, OrderResult, PreTradeRejection
from execution.reconciler import Reconciler

__all__ = [
    "EngineConfig",
    "ExecutionEngine",
    "OrderRequest",
    "OrderResult",
    "PreTradeRejection",
    "Reconciler",
]
