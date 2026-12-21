# Testnet → Mainnet Runbook

Concrete step-by-step for validating the execution engine on Hyperliquid
testnet **before** depositing real money. This is the protocol-level
smoke-test pass — it catches `szDecimals` / response-shape / SDK-call bugs
that unit tests cannot catch, because unit tests mock the exchange.

Skip this and your first real-money trade is also your first integration test.

---

## Phase 1 — One-time testnet setup (~20 min)

### 1.1. Create + fund the testnet wallet

1. In a private browser tab, go to **app.hyperliquid-testnet.xyz**.
2. Connect any EVM wallet (MetaMask, Rabby, a fresh burner — doesn't
   matter, it's testnet). **Save the wallet address.** This is your
   `HYPERLIQUID_ACCOUNT_ADDRESS`.
3. Click the faucet (it's in the wallet sidebar) to receive testnet
   USDC. You need at least $100 testnet USDC for the smoke tests below.
4. Verify you can see a balance in the Hyperliquid testnet UI.

### 1.2. Generate an agent key

The agent key is a separate keypair that can place + cancel orders **but
cannot withdraw**. It's what we put on Railway, so a compromise of the
Railway env vars cannot drain the account.

1. In the Hyperliquid testnet UI: **Settings → API → Generate Agent Key**
   (or use the SDK's `exchange.approve_agent()` from a one-off script).
2. Save BOTH the agent address and the agent private key. The private
   key is shown once — copy it immediately.

### 1.3. Configure Railway env vars

Set these on the Railway dashboard (Variables tab), then redeploy:

```
HYPERLIQUID_NETWORK=testnet
HYPERLIQUID_ACCOUNT_ADDRESS=0x<main testnet wallet address>
HYPERLIQUID_AGENT_KEY=0x<agent private key from approveAgent>
```

Keep the existing risk caps at defaults for the first run:

```
RISK_PCT_PER_TRADE=1.0
MAX_POSITION_USD=50          # tighter than default for smoke testing
MIN_ACCOUNT_EQUITY_USD=10    # lower for testnet
MAX_CONCURRENT_POSITIONS=1   # one trade at a time during validation
MAX_TRADES_PER_DAY=4
MAX_ENTRY_SLIPPAGE_R=0.5
```

### 1.4. Verify the deploy

Hit the health endpoint or just open the dashboard. In the Execution
Engine panel, the status line under the mode badge should read
`last changed ... by ...` and the mode should still be `OFF`.

Check the Railway logs for this line on startup:

```
ExecutionEngine ready (mode=off, network=testnet, has_creds=True)
Reconciler spawned
```

If `has_creds=False`, the env vars didn't load — fix that before
proceeding.

---

## Phase 2 — Synthetic-alert smoke test (~10 min)

Goal: drive the engine end-to-end with a hand-crafted alert and watch
the order appear on the Hyperliquid testnet UI. This validates rounding,
response parsing, trigger placement, and reconciliation — every code
path that's never been hit against a real exchange.

### 2.1. Flip engine to LIVE

1. Open the dashboard.
2. Click `🔑 Admin secret`, paste your `ADMIN_SECRET`.
3. Click `🟢 LIVE`. Type `LIVE` when prompted.
4. The mode badge should turn red and read `LIVE`. The audit log
   should show a `engine_mode_change` row.

### 2.2. Fire a synthetic LONG setup

Pick an entry price ~0.5% below the current BTC mark on Hyperliquid
testnet, so the limit order rests (doesn't fill instantly). Example
if testnet BTC = $107,000:

```bash
curl -X POST "https://YOUR-RAILWAY-URL/admin/test_trade" \
  -H "X-Admin-Secret: $ADMIN_SECRET" \
  -H "Content-Type: application/json" \
  -d '{
    "symbol": "BTC",
    "side": "LONG",
    "entry": 106500,
    "sl":    106000,
    "tp1":   107500,
    "tp2":   108000,
    "tp3":   108500,
    "grade": "A+"
  }'
```

The response should look like:

```json
{
  "ok": true,
  "dedup_key": "test-abc123...",
  "result_type": "OrderResult",
  "result": { "status": "open", "exchange_order_id": "12345678", ... }
}
```

### 2.3. Verify on Hyperliquid testnet UI

Within ~5 seconds, the Hyperliquid testnet web UI should show:

1. **One resting limit order** at your entry price.
2. **Three reduce-only TP triggers** at tp1/tp2/tp3.
3. **One reduce-only SL trigger** at the SL price.

If any of those are missing → **STOP**. The protection bracket failed.
Check Railway logs for `protection_failed` and the dashboard audit
log for a `critical` row. Do NOT proceed to mainnet until this is
green.

### 2.4. Verify the dashboard

The Live Positions panel should show one row in `Open` state with
`network=testnet`. After 30s, `Reconciled` should populate with a
recent timestamp.

### 2.5. Test the kill switch

1. Click `🛑 KILL` in the Execution Engine panel.
2. Confirm. The mode flips to OFF.
3. On Hyperliquid testnet UI: the entry + all 4 triggers should be
   cancelled within ~5s.
4. Dashboard Live Positions should show the row's `status` move to
   `cancelled` on the next reconcile cycle.

### 2.6. Repeat for a SHORT setup

```bash
curl -X POST "https://YOUR-RAILWAY-URL/admin/test_trade" \
  -H "X-Admin-Secret: $ADMIN_SECRET" \
  -H "Content-Type: application/json" \
  -d '{
    "symbol": "BTC",
    "side": "SHORT",
    "entry": 107500,
    "sl":    108000,
    "tp1":   106500,
    "tp2":   106000,
    "tp3":   105500,
    "grade": "A+"
  }'
```

Same verification as 2.3-2.4. Confirm side translation worked:
trigger orders should be BUY-to-close (the opposite of the SHORT entry).

### 2.7. Test ETH

Repeat 2.2 with `"symbol": "ETH"` and ETH prices. Confirms the
szDecimals lookup works for ETH (which has different precision than
BTC).

---

## Phase 3 — Live-fire from the detector (~24h)

Now we let the actual detector run on testnet for a day.

1. Engine mode: `LIVE` (still on testnet — `HYPERLIQUID_NETWORK=testnet`).
2. Leave it running. The detector emits FULL_SETUP events on real BTC/ETH
   price action; the engine routes A+/A strict alerts to the testnet
   exchange.
3. Watch the dashboard daily:
   - Live Positions panel should show fills as they happen.
   - The audit log should be clean — no `protection_failed` entries.
   - The Railway logs should show no `Reconciler: iteration failed`.

**Exit criteria for Phase 3 → Phase 4 (mainnet):**

- At least 1 alert fired end-to-end, with the position open + bracket
  resting on the exchange.
- At least 1 position resolved (SL or TP fired), and the reconciler
  caught it within 60s.
- Zero `protection_failed` audit entries.
- Zero orphan warnings in the audit log (unless you placed a manual
  trade, which is fine).
- Kill switch tested at least once: flip OFF, confirm orders cancel
  on the exchange.

---

## Phase 4 — Mainnet promotion (small size)

Only after Phase 3 exit criteria are all green.

### 4.1. Funded mainnet wallet + agent key

Do the equivalent of Phase 1.1-1.2 on **mainnet**:

1. app.hyperliquid.xyz (NOT testnet).
2. Deposit USDC. **Start small — $100-$200.** The CLAUDE.md plan says
   $100-500/trade until 3 months of paper-matching performance. The
   initial deposit covers a couple of those trades plus margin buffer.
3. Generate a fresh agent key (do NOT reuse the testnet one — it was
   exposed in logs, console history, etc.).

### 4.2. Swap Railway env vars

```
HYPERLIQUID_NETWORK=mainnet
HYPERLIQUID_ACCOUNT_ADDRESS=0x<mainnet wallet address>
HYPERLIQUID_AGENT_KEY=0x<fresh mainnet agent key>
```

Tighten risk caps for the first week of mainnet:

```
MAX_POSITION_USD=100         # ~$100/trade max
MAX_CONCURRENT_POSITIONS=1   # one trade at a time
MAX_TRADES_PER_DAY=2         # CLAUDE.md rule
```

### 4.3. Redeploy + re-run Phase 2

Repeat the full Phase 2 smoke-test pass on mainnet — same `/admin/test_trade`
calls, same verification. This is paranoid but cheap: mainnet has its
own quirks (different mark prices, possibly different rate limits) and
the first real-money order should be one you triggered on purpose, not
one the detector fired while you were asleep.

After the smoke tests close cleanly, you can let the detector run.

### 4.4. First week monitoring

- Check the dashboard every 4-6 hours.
- Note every trade's outcome.
- Compare against the alerts page — did the engine pick the right alerts?
- Any `protection_failed` audit row = **stop trading immediately** and
  investigate before re-enabling.

### 4.5. Scaling

Per CLAUDE.md Phase 4 plan: "$100-500/trade until 3 months of
paper-matching performance, then scale." Don't bump `MAX_POSITION_USD`
until you've seen 3 months of mainnet performance matching the
testnet/journal expectations.

---

## Rollback

At any point, if something looks wrong:

1. Click `🛑 KILL` on the dashboard, OR
2. `curl -X POST -H "X-Admin-Secret: $ADMIN_SECRET" \
        -H "Content-Type: application/json" \
        -d '{"mode":"off"}' https://YOUR-RAILWAY-URL/admin/engine`

The engine stops placing new orders **immediately** and cancels every
open order on the exchange before the call returns. The audit log row
captures who did it and when.

For total isolation: also remove the `HYPERLIQUID_AGENT_KEY` env var on
Railway and redeploy. Without the agent key, even a re-enabled engine
cannot trade.
