"""Universe-meta resilience in HyperliquidClient.

Covers the failure that produced live "Order has invalid size." rejections
on LINK/DOGE/AVAX: the boot-time meta() load failed (429 during restart
churn), the szDecimals cache stayed empty, and every size silently fell
back to 5 decimals — which BTC/ETH survive by coincidence while coarse
alts do not. The fix: class-shared caches, a throttled lazy reload
(ensure_coin_meta), order preflights that refuse cleanly instead of
sending a doomed size, and a deeper 429 retry ladder.
"""

import asyncio
from types import SimpleNamespace

import pytest

from execution.hyperliquid_client import HyperliquidClient


META_PAYLOAD = {
    "universe": [
        {"name": "BTC", "szDecimals": 5, "maxLeverage": 40},
        {"name": "LINK", "szDecimals": 1, "maxLeverage": 10},
        {"name": "DOGE", "szDecimals": 0, "maxLeverage": 10},
    ]
}


def _bare_client() -> HyperliquidClient:
    """A client skeleton without the heavy SDK __init__ (no network)."""
    c = HyperliquidClient.__new__(HyperliquidClient)
    # Isolate from the class-shared caches so tests don't pollute each other.
    c._sz_decimals = {}
    c._max_leverage = {}
    c.cfg = SimpleNamespace(exchange_call_timeout_s=5.0)
    return c


@pytest.fixture(autouse=True)
def _reset_reload_throttle():
    HyperliquidClient._meta_last_reload_attempt = -1e9
    yield
    HyperliquidClient._meta_last_reload_attempt = -1e9


# ---------------------------------------------------------------- ingest


def test_ingest_meta_populates_both_caches():
    c = _bare_client()
    c._ingest_meta(META_PAYLOAD)
    assert c._sz_decimals == {"BTC": 5, "LINK": 1, "DOGE": 0}
    assert c._max_leverage == {"BTC": 40, "LINK": 10, "DOGE": 10}


def test_ingest_meta_tolerates_partial_rows():
    c = _bare_client()
    c._ingest_meta({"universe": [
        {"name": "GOOD", "szDecimals": 2, "maxLeverage": 5},
        {"szDecimals": 3},                      # no name
        {"name": "BADSZ", "szDecimals": "x"},   # unparsable szDecimals
        {"name": "NOLEV", "szDecimals": 1, "maxLeverage": None},
    ]})
    assert c._sz_decimals == {"GOOD": 2, "NOLEV": 1}
    assert "BADSZ" not in c._sz_decimals
    assert c._max_leverage == {"GOOD": 5}
    c._ingest_meta(None)  # and a null payload is a no-op, not a crash
    c._ingest_meta({})


# --------------------------------------------------------- ensure_coin_meta


def test_ensure_coin_meta_heals_empty_cache_and_fixes_rounding():
    c = _bare_client()
    calls = {"n": 0}

    async def fake_call(fn, *a, **k):
        calls["n"] += 1
        return META_PAYLOAD

    c._call = fake_call
    c._info = SimpleNamespace(meta=lambda: META_PAYLOAD)

    assert asyncio.run(c.ensure_coin_meta("LINK")) is True
    assert calls["n"] == 1
    # The exact live failure: 1dp coin rounded at the 5dp fallback.
    assert c.round_size("LINK", 20.80312) == 20.8
    assert c.round_size("DOGE", 523.73) == 524.0
    # Cached coin → no further network call.
    assert asyncio.run(c.ensure_coin_meta("DOGE")) is True
    assert calls["n"] == 1


def test_ensure_coin_meta_false_on_failure_and_throttles_reattempts():
    c = _bare_client()
    calls = {"n": 0}

    async def failing_call(fn, *a, **k):
        calls["n"] += 1
        raise RuntimeError("ClientError: (429, ...)")

    c._call = failing_call
    c._info = SimpleNamespace(meta=lambda: None)

    assert asyncio.run(c.ensure_coin_meta("LINK")) is False
    # Within the throttle window the reload is NOT retried (no 429 storm).
    assert asyncio.run(c.ensure_coin_meta("LINK")) is False
    assert calls["n"] == 1

    # After the throttle window expires, it tries again.
    HyperliquidClient._meta_last_reload_attempt = -1e9
    assert asyncio.run(c.ensure_coin_meta("LINK")) is False
    assert calls["n"] == 2


def test_ensure_coin_meta_unknown_coin_false_even_after_good_reload():
    c = _bare_client()

    async def fake_call(fn, *a, **k):
        return META_PAYLOAD

    c._call = fake_call
    c._info = SimpleNamespace(meta=lambda: META_PAYLOAD)
    assert asyncio.run(c.ensure_coin_meta("NOTACOIN")) is False
    # ...but the reload itself still healed the cache for real coins.
    assert c._sz_decimals["LINK"] == 1


def test_shared_cache_heals_sibling_subaccount_clients():
    """One successful load must serve master + every sub client."""
    a = HyperliquidClient.__new__(HyperliquidClient)
    b = HyperliquidClient.__new__(HyperliquidClient)
    shared: dict[str, int] = {}
    a._sz_decimals = b._sz_decimals = shared
    a._max_leverage = b._max_leverage = {}
    a._ingest_meta(META_PAYLOAD)
    assert b._sz_decimals["DOGE"] == 0
    assert asyncio.run(b.ensure_coin_meta("DOGE")) is True  # no _call needed


# ----------------------------------------------------------- 429 retries


def test_429_retry_survives_two_rate_limits(monkeypatch):
    c = _bare_client()
    sleeps: list[float] = []

    async def fast_sleep(s):
        sleeps.append(s)

    monkeypatch.setattr(
        "execution.hyperliquid_client.asyncio.sleep", fast_sleep)

    attempts = {"n": 0}

    def flaky():
        attempts["n"] += 1
        if attempts["n"] <= 2:
            raise RuntimeError("ClientError: (429, None, 'rate limited')")
        return {"ok": True}

    out = asyncio.run(c._call_with_429_retry(flaky))
    assert out == {"ok": True}
    assert attempts["n"] == 3
    assert sleeps == [1.5, 3.5]


def test_429_retry_raises_after_three_429s(monkeypatch):
    c = _bare_client()

    async def fast_sleep(s):
        pass

    monkeypatch.setattr(
        "execution.hyperliquid_client.asyncio.sleep", fast_sleep)

    def always_429():
        raise RuntimeError("ClientError: (429, None, 'rate limited')")

    with pytest.raises(RuntimeError, match="429"):
        asyncio.run(c._call_with_429_retry(always_429))


def test_429_retry_non_429_raises_immediately():
    c = _bare_client()
    attempts = {"n": 0}

    def boom():
        attempts["n"] += 1
        raise ValueError("something unrelated")

    with pytest.raises(ValueError):
        asyncio.run(c._call_with_429_retry(boom))
    assert attempts["n"] == 1
