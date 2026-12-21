# Liquidity Alerts

An automated crypto perpetuals trading system for Hyperliquid, built in Python. It watches live market data, finds a specific liquidity-sweep setup, has Claude grade each setup from a chart image, and manages the full trade lifecycle on the exchange: entry, stop loss, three take-profit legs and moving the stop to breakeven.

It has run live on Hyperliquid mainnet since 2026.

## How it works

```
Hyperliquid WebSocket + REST (1m candles)
        │
        ▼
detector.py ─ per-timeframe runners (5m to 1d) look for sweep → reclaim → fair-value-gap setups,
        │      then apply filters: higher-timeframe trend, session timing, level scope, cooldowns
        ▼
webhook_receiver.py (FastAPI) ─ checks the entry is still reachable, grades the setup with the
        │      Claude vision API, posts it to Discord and hands it to the engine
        ▼
execution/engine.py ─ pre-trade gates (side, grade, daily caps, post-loss cooldown, equity floor),
        │      routes to a free sub-account, places entry + stop + 3 take-profits (50/25/25)
        ▼
execution/reconciler.py ─ 30-second loop that checks local state against the exchange: records fills,
               moves the stop to breakeven after TP1, heals missing bracket orders, catches outside
               closes, and computes R from real fills. A heartbeat lets it detect downtime and run a
               recovery sweep on restart.
```

The dashboard (`/dashboard`) shows open positions, performance, an R curve, take-profit funnel, AI grader calibration and audit tools. `/journal` has a P&L simulator, a trade calendar and per-trade notes.

## Design choices

- **The exchange is the source of truth.** Local records are reconciled against Hyperliquid fills every tick instead of trusted.
- **Safe retries.** Alerts and orders are keyed by a dedup key, so a retried webhook or restart can't double-place a trade.
- **Least-privilege keys.** The bot signs with a Hyperliquid agent key that can trade but can't withdraw. Live mode refuses to start without both the account address and the agent key, and the network defaults to testnet.
- **Everything is auditable.** Admin endpoints (behind a header-only secret) diagnose any single trade, slippage past stop, take-profit attribution and grader calibration, and repair state when needed.
- **Research stays separate.** A looser "research" alert channel exists to tune thresholds and calibrate the grader, and the engine refuses to trade it.

## Stack

Python 3.11, FastAPI, Hyperliquid Python SDK, Anthropic API (Claude vision), SQLite, Discord webhooks, Railway. 270+ pytest tests.

## Run it locally

```bash
pip install -r requirements.txt -r requirements-dev.txt
cp .env.example .env        # fill in your own keys; the engine stays off until enabled
pytest -q
uvicorn webhook_receiver:app --reload --port 8080
```

`CLAUDE.md` is the project memory I keep for AI-assisted development sessions, and `docs/` holds the runbooks.

This is a personal project and not financial advice.
