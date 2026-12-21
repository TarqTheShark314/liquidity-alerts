# Session Handoff — Trading System State

**Purpose**: comprehensive context dump for a fresh Claude Code session.
Read this first before making changes. Most context here was hard-won
through specific debugging sessions — the rationale matters.

---

## 1. Project at a glance

Phase 1 alerts-only ICT (Inner Circle Trader) crypto trading system that
graduated into Phase 3 (live execution). Detects sweep + reclaim + FVG
setups on BTC and ETH across 6 timeframes; routes orders to Hyperliquid
sub-accounts with full bracket protection (SL + 3 TPs).

**Current state**: live trading on Hyperliquid mainnet via sub-accounts.
~$200/sub × ~4 active subs. Methodology-aligned with engineering
adaptations for fee economics.

**Source-of-truth doc**: `/CLAUDE.md` in repo root. Read first.

---

## 2. Architecture

```
Hyperliquid public API (1m candles BTC+ETH)
        │
        ▼  polled every 30s
Detector (detector.py)
  - Per-TF runners: 5m, 15m, 30m, 1h, 4h, 1d
  - Two channels per TF: strict, loose (loose = research-only)
  - Stage pipeline: sweep → reclaim → FVG → candidate → alert
        │
        ▼  on_alert callback
Webhook receiver (webhook_receiver.py)
  - process_alert: live price check, slippage, AI grading
  - Routes A+/A grades on strict channel → engine
  - Logs to alerts table, sends Discord notification
        │
        ▼  engine.process_setup
Execution engine (execution/engine.py)
  - Order pick lock (serializes sub-account selection)
  - Strategy gate, grade gate, slippage gate
  - Sub-account picking via _pick_sub_account (first-free)
  - Pre-trade caps + sizing (uses SUB's equity)
  - Updates leverage on HL before placing
  - Places limit entry + SL/TP triggers via per-sub HL client
        │
        ▼  background
Reconciler (execution/reconciler.py)
  - Polls each enabled sub-account every 5-30s
  - Detects fills, cancels, external closes
  - Computes outcome from HL user_fills (NOT query_order_status)
  - Closes journal_entries + writes trades table
  - Refreshes per-sub equity into DB
  - Unfilled-limit timeout (5× TF by default)
```

### Key tables (SQLite)

- **alerts**: every detected setup (dedup_key, entry, sl, tp1-3, grade)
- **executed_setups**: engine outcome per alert (placed / rejected:reason / error)
- **live_orders**: orders placed on HL (sub_account_id, oid, status, etc.)
- **journal_entries** [CANONICAL]: closed trades (r_realized, result, size_usd)
- **trades**: engine-auto trade history (kept in sync with journal_entries)
- **sub_accounts**: configured HL sub-accounts (encrypted agent keys)
- **rejected_setups**: detector-level rejections (debugging only)

### Critical: journal_entries is the canonical close source

After Phase B9 unification (commit `eeaeec1`), `journal_entries` is the
single source of truth for closed trades. Both reconciler and
TradeMonitor write to it. Performance section, stats, recently closed
all read from it. The `trades` table is now a derived/redundant view.

`journal_entries` has these key fields:
- `r_realized` — R-multiple realized
- `result` — WIN / LOSS / BREAKEVEN / MANUAL_CLOSE / Time-out / Engine skipped: X / etc.
- `closed_at` — close timestamp
- `close_price`
- `size_usd` — position notional (for $ P&L math)
- `sub_account_id` — which sub was traded
- `result_source` — 'reconciler' / 'monitor' / 'manual'

---

## 3. Current production config

User is at ~$200/sub × ~4 active subs on mainnet.

### Engine config (live-tunable via dashboard `/admin/engine/config`)

| Field | Value | Source |
|---|---|---|
| Strategies enabled | varies | dashboard |
| Grades enabled | varies | dashboard |
| Risk per trade | 1.5% | dashboard |
| Max position $ | 0 (unlimited) | dashboard |
| Min equity floor $ | 1-50 | dashboard |
| Max concurrent positions | 0 (unlimited) | dashboard |
| Max trades per day | 0 (unlimited) | dashboard — user's choice; methodology says 2 |
| Min risk % of entry | 0.0020 (0.20%) | dashboard |
| Min SL floor % | 0.0020 (0.20%) | dashboard |
| Min R:R floor | 2.0 (or 1.95 for precision) | dashboard |
| Max entry slippage R | 2.0 | dashboard |
| Unfilled-limit timeout | 10× TF | dashboard |
| Default leverage | 20× cross | dashboard |
| Per-TF sweep age caps | defaults | dashboard |

### Detector env defaults (when dashboard fields are blank)

- `MIN_RISK_PCT_OF_ENTRY`: 0.0016 (per latest env)
- `MIN_SL_PCT_OF_ENTRY`: 0.0016
- `MIN_RR_FLOOR`: 2.0
- `MAX_SWEEP_AGE_BY_TF`: 5m=120m, 15m=240m, 30m=360m, 1h=720m, 4h=2880m, 1d=10080m
- `MAX_ALERTS_PER_DAY_STRICT`: 2
- `MAX_LOSSES_PER_DAY`: 2
- `MAX_ENTRY_DIST_R`: 1.0
- `DEFAULT_LEVERAGE`: 15

---

## 4. Sub-account architecture

**Critical concept**: each Hyperliquid sub-account is an isolated trading
unit. The engine routes one trade at a time to each sub. Allows
parallel trades without margin contamination.

### Setup requirements

1. Sub-accounts created on HL UI (separate from master)
2. Each sub has its OWN funded address
3. User generates an **agent (API) key** per sub (separate from sub's wallet key)
4. Agent address must be **approved on HL UI for that specific sub** (Settings → API → Approve API Wallet)
5. Agent private key entered in dashboard 🏦 Sub-accounts panel (Fernet-encrypted with ADMIN_SECRET)
6. **CRITICAL**: SDK must be constructed with `vault_address=sub_address` so HL routes actions to the sub, NOT the agent itself

### Files

- `execution/engine.py:_pick_sub_account` — first-free allocation
- `execution/engine.py:_get_client_for_sub` — lazy-build per-sub client (with vault_address)
- `execution/reconciler.py` — iterates all enabled subs per tick
- `dashboard.py:sub_accounts` table + CRUD
- `webhook_receiver.py:/admin/sub_accounts*` endpoints

### Known sub-account quirks

- **HL unified accounts**: spot USDC = perp margin pool. marginSummary.accountValue is informational only — the locked margin is ALREADY in spot. Adding them double-counts.
- **Total equity formula**: `spot_USDC` (verified empirically against HL UI)
- **Agent transfers blocked**: HL rejects USD class transfers signed by agents. Spot→perps transfer must be done manually by wallet owner.

---

## 5. Major bugs found and fixed in this session

### B1: Sub-account routing race condition (`9819b7a`)
5m strict + 5m loose firing on same bar both landed on Slot 1.
**Fix**: `asyncio.Lock` on engine, serializes pick→persist critical section.

### B2: Equity calculation wrong (`ee4960e`)
Equity appeared to drop 85% when trades fired. Was returning marginSummary.accountValue (perp portion only) instead of spot USDC (full equity on unified accounts).
**Fix**: `total_equity = spot_USDC` (with marginSummary fallback for legacy accounts).

### B3: Realized P&L from DB instead of HL truth (`bce6fa0`)
Performance section computed P&L from journal_entries.r_realized × size_usd, which diverges from HL when DB has bugs.
**Fix**: `get_realized_pnl_since(ms)` queries HL's user_fills_by_time directly. 💰 panel shows HL truth.

### B4: SL hits recording R=0 instead of R=-1 (`f1c3fd4`)
The root-cause bug took multiple iterations to find. Reconciler's `_compute_outcome` used `query_order_status` per leg oid, which returns inconsistent shapes for trigger orders (SL/TP). When HL converts a trigger to a market child, the trigger's status may be `'executed'` / `'triggered'` / `'completed'` — our `_extract_fill_data` only accepted `'filled'`, so it returned None, leg_fills['sl'] = None, sl_hit stayed False or weighted_r came out as 0.
**Fix**: `_compute_outcome_from_hl_fills` reads from user_fills directly. Matches via oid OR parentOid (catches trigger children). Returns proper R from actual closedPnl.

### B5: Performance counting non-trades (`1964037`)
36 trades / 6% win rate reported but 30+ of them were Engine skipped / Time-out / CANCELLED / AI Failed rows. These have r_realized=0 by design but were counted as "trades that didn't win", torpedoing win rate.
**Fix**: `RESOLVED_FILTER` excludes these result strings. Trade counts are now real trades only.

### B6: Schema migration missing for sl_oid columns (`e82e94d`)
DB created before Phase B3 was missing the bracket oid columns. Engine placed orders successfully on HL but UPDATE failed → "no such column: sl_oid" → entry stayed unprotected on HL until unfilled-limit timeout.
**Fix**: ALTER TABLE migrations for sl_oid/tp1_oid/tp2_oid/tp3_oid. Also wrapped the protection persist in try/except so a future schema error triggers cleanup instead of leaving orphan positions.

### B7: Detector float precision in widening (`8f2aaca`)
When `min_sl_pct == min_risk_pct`, the widening step pushed `sl_dist` to exactly `entry * min_pct`. Float math (entry + X - entry doesn't recover X for large entry values) made sl_dist slightly less than floor → spurious `risk_too_tight` rejection.
**Fix**: `math.isclose(sl_dist, floor, rel_tol=1e-9)` absorbs precision noise. Applied to both risk_too_tight and rr_too_low checks.

### B8: Per-TF sweep age caps (`fa2daef`, `e6403a7`)
Global 120-min sweep age cap rejected most HTF setups (30m, 1h, 4h, 1d) because those naturally take longer for the sweep→reclaim→FVG sequence.
**Fix**: Per-TF caps: 5m=120m, 15m=240m, 30m=360m, 1h=720m, 4h=2880m, 1d=10080m. Dashboard-tunable.

### B9: Leverage not set on HL (`4fa40f9`)
HL defaults to 1× leverage. At $22 sub equity, 1.5% risk, even minimum SL setups required margin > equity → "insufficient margin" on every trade.
**Fix**: Engine calls `update_leverage(coin, 15, is_cross=True)` on the sub's exchange before placing each order. Default 15× (now 20× per user override).

### B10: TradeMonitor closing on unfilled limits (`e348775`)
TradeMonitor watched 1m candles for TP/SL touches without checking if the engine's limit order had actually filled on HL. Price wicking up past TP1 → recorded as "+2R win" even though no actual position.
**Fix**: `list_open_trades` excludes alerts with active engine `live_orders` (submitted/open/filled). Reconciler is the source of truth for engine-managed trades.

### Other notable fixes

- Multi-client reconciliation (`b640f82`): reconciler now iterates each sub's client
- HL transfer routing (`cceea34`): vault_address tells HL the action is for the sub
- External-close direction-aware detection (`60974dd`): doesn't fire on opposite-direction manual trades
- Phantom rejections precision fix (`8f2aaca`): math.isclose for boundary values
- mobile-friendly modals (`6d822d9`): native alert() truncated on mobile

---

## 6. Economic framework

### Fee math

HL fees:
- Taker: 0.045%
- Maker: 0.015%
- Round-trip (limit entry + market exit on SL/TP trigger): **0.06%**

**Fee burden as % of R = `0.06% / sl_pct`**

| SL pct | Fee % of R | Breakeven WR at 2.0R |
|---|---|---|
| 0.05% | 120% | impossible |
| 0.10% | 60% | 62% |
| 0.15% | 40% | 52% |
| 0.20% | 30% | 48% |
| 0.25% | 24% | 46% |
| 0.30% | 20% | 45% |
| 0.50% | 12% | 41% |
| 1.00% | 6% | 37% |

**Account size DOES NOT change fee economics.** Fee % of R is fixed by SL%, independent of capital.

### Position sizing math

```
risk_amount = equity × risk_pct
position_notional = risk_amount / sl_pct
margin_required = notional / leverage
min_workable_sl_pct = risk_pct / leverage
```

At 1.5% risk + 20× leverage: min_workable_sl_pct = 0.075%. Below this, margin exceeds equity.

### Expected value per trade

```
E[R] = win_rate × (R_target - fee_pct_of_R) - loss_rate × (1 + fee_pct_of_R)
```

At 55% WR, 2.0R, 0.25% SL: E[R] = +0.41R per trade.
At 55% WR, 2.0R, 0.20% SL: E[R] = +0.35R per trade.

### Capital scaling sensitivity

**Same R math at any size.** What changes with capital:
- $ amount per trade (1.5% × $200 = $3 vs 1.5% × $1000 = $15)
- Psychological tolerance for losses
- HL min notional eligibility (resolved at $200+ for most setups)

**Doesn't change** with capital:
- Fee % per R
- Breakeven win rate
- R:R expectancy
- Methodology gates

---

## 7. Dashboard tools (admin endpoints + buttons)

### Operational
- 🩺 **Diagnose** — full account/equity/config readback (mobile-friendly modal)
- 🩺 **Health** — system health snapshot
- 🔪 **KILL** — cancel all open orders across master + all subs
- 🧪 **Smoke** — fire synthetic alert through full pipeline
- 🔔 **Test Discord** — verify webhooks
- 🧹 **Cleanup** — multi-pass DB cleanup (orphan-detection + revert phantom closes)

### Detector visibility
- 🔍 **Detector** — last N hours/minutes activity (pass/reject counts, stage stats)
- 🎬 **Replay** — run detector against historical bars (read-only)

### Sub-account management
- 🏦 **Sub-accounts** panel — CRUD with encrypted agent keys
- 🔁 **Rotation** — see how engine distributes trades across subs
- ⚖️ **Leverage** — verify HL's current leverage per sub
- 💱 **To Perps** — diagnostic (manual transfer guide for legacy accounts)
- 📊 **Equity Debug** — raw HL fields per account (7 different formulas)

### Performance / P&L analytics
- 🚨 **Errors** — recent engine errors with full details
- 🔍 **Audit P&L** — DB vs HL discrepancy detection
- 🔧 **Fix R from HL** — backfill r_realized from HL fills (canonical source)
- 🔄 **Recompute R** — old-style migration (kept for compatibility)

---

## 8. Per-TF detector parameters

```python
# detector.py
TF_DEFAULTS = {
    "1m": ...,  # poll_seconds, fetch_bars, etc.
    "5m": ...,
    "15m": ...,
    "30m": ...,
    "1h": ...,
    "4h": ...,
    "1d": ...,
}

# channel configs per TF
make_configs(tf) -> (strict, loose):
    timing_min: 120 (strict), 180 (loose)  # max minutes from session open
    dev_pct: 0.30 (strict), 0.45 (loose)   # max sweep deviation as %
    fvg_within: 10 bars
    reclaim_within: 3 bars (some variation)
    min_rr: 2.0 (both)
```

### Sweep age caps (per-TF, env-overridable)
- 1m: 60min, 5m: 120min, 15m: 240min, 30m: 360min
- 1h: 720min, 4h: 2880min, 1d: 10080min

### Detector stages tracked (lifetime + per-window)
- `sweeps_detected`
- `reclaims_after_sweep`
- `fvgs_found`
- `candidates_built`

---

## 9. Hyperliquid integration specifics

### HL SDK quirks

- **`info.user_state(addr)`**: returns marginSummary, crossMarginSummary, assetPositions, withdrawable
- **`info.spot_user_state(addr)`**: returns spot balances (USDC, USDE, USDT0, USDH)
- **`info.user_fills_by_time(addr, start_ms)`**: returns fills with closedPnl, fee, oid, parentOid
- **`exchange.order(coin, is_buy, sz, limit_px, order_type, reduce_only)`**: places order; returns oid
- **`exchange.update_leverage(leverage, coin, is_cross)`**: sets leverage; persists on HL
- **`exchange.usd_class_transfer(amount, to_perp)`**: REQUIRES wallet sig — agents CAN'T do this

### Order types we use

- **Entry**: LIMIT with Gtc tif → maker fill when retracement happens
- **SL/TP**: TRIGGER orders (`order_type={"trigger": {"triggerPx": X, "isMarket": True, "tpsl": "sl"|"tp"}}`) with `reduce_only=True`

### Trigger order quirk (CRITICAL)
When a trigger fires, HL converts it to a market child order with its own oid. The trigger order's status reports as `'executed'` or similar — NOT `'filled'`. Our `_extract_fill_data` rejected anything except `'filled'`, so trigger fills were invisible. Fix: query `user_fills_by_time` and match via `parentOid`.

### Vault address requirement
Sub-accounts need `Exchange(wallet, account_address=sub_addr, vault_address=sub_addr)`. Without `vault_address`, HL treats the agent as the user and rejects transfers + may mis-route orders.

---

## 10. Methodology deviations and trade-offs

Source PDFs say:
- Strict channel: A+/A grades, ≤120min sweep age, 30% dev, 2.0R floor
- Loose channel: A+/A/B/C grades, ≤180min sweep age, 45% dev, 2.0R floor (research only)
- **2 trades per day hard cap** (behavioral)
- 1-2% risk per trade
- SL beyond sweep extreme + small buffer
- TP1=2R, TP2=3R, TP3=4R

Current user config deviations (justified):

| Setting | Methodology | User | Reason |
|---|---|---|---|
| `min_sl_pct` | (none — natural SL) | 0.20% floor | Fee economics |
| `min_rr_floor` | 2.0 | 1.95 | Float precision safety (1.95 absorbs noise) |
| `max_trades_per_day` | 2 | unlimited (0) | Sub-account isolation makes 2/day overly conservative; user choice |
| Loose channel enabled | NEVER | Currently enabled | User wants to test |
| Grades | A+/A only | A+/A/B/C | User wants more volume |
| `max_entry_slippage` | 0.5R default | 2-3R | Catches fast-market valid setups |
| `unfilled_limit_timeout` | (none documented) | 10× TF | More fill chances |

**Each deviation has documented rationale.** Don't revert without understanding the trade-off.

---

## 11. Open issues / future work

### High priority
- None known — last big bug (B4 R calc) was fixed in `f1c3fd4`. Run 🔧 Fix R from HL to backfill historical wrong rows.

### Medium priority
- **Reconciler should refactor _query_leg_fills entirely**: B4 fix uses HL fills as primary but legacy path still exists as fallback. Eventually remove the legacy path.
- **Per-sub strategy filtering**: currently engine picks first-free sub regardless of strategy. Some users want "Slot 1 = 5m only, Slot 2 = 15m only" etc. Would need a `strategy_filter` field per sub.
- **Win rate by grade**: currently aggregated. Per-grade win rate would surface which grade tiers actually deserve trading.
- **Orphan HL fill investigation**: handful of orphan fills in user's audit have no matching DB rows. Need a "recover by oid" tool that fetches HL fill details and creates retrospective journal rows.

### Low priority
- Real-time fill notifications (websocket vs polling)
- HL UI deep-link from dashboard rows
- Better breakeven-move logic (uses current 1:1 R now, could be smarter)
- Funding rate tracking (HL has funding fees we don't account for)

---

## 12. Testing

```bash
# Full suite
python3 -m pytest -q

# Per area
python3 -m pytest tests/test_engine.py -q
python3 -m pytest tests/test_reconciler.py -q
python3 -m pytest tests/test_detector.py -q

# JS syntax check on dashboard.html
node -e "const h=require('fs').readFileSync('dashboard.html','utf8');\
const m=[...h.matchAll(/<script>([\s\S]*?)<\/script>/g)];\
m.forEach((s,i)=>{try{new Function(s[1]);}catch(e){console.log('block '+i+': '+e.message);}});"
```

Current: 141 tests passing across all surfaces.

---

## 13. Common debugging workflows

### "Performance numbers look wrong"
1. Click **🔍 Audit P&L** (1d window)
2. Check categories:
   - `benign_no_trade`: legitimate (engine skipped, time-out, etc.)
   - `phantom_db`: real bug (DB says trade but no HL fill)
   - `orphan_hl`: real trades not in DB (manual / pre-DB)
   - `divergent_pnl`: DB $ != HL $ beyond tolerance
3. If `divergent_pnl > 0`, click **🔧 Fix R from HL** (dry-run first)

### "Equity wrong on dashboard"
1. Click **📊 Equity Debug**
2. Compare each computed_method to HL UI
3. The correct formula is `spot_USDC` (verified) — methods M3/M6 should match

### "Engine error on alert"
1. Click **🚨 Errors** (top of dashboard toolbar)
2. Look at `result` + `error` fields in the error row
3. Common patterns:
   - `insufficient_margin`: leverage too low or sub not transferred to perps
   - `OperationalError`: schema mismatch — re-run migrations on deploy
   - `Order must have minimum value of $10`: position sized too small (HL min)
   - `no_free_subaccount`: all subs busy

### "Detector not firing alerts"
1. Click **🔍 Detector** with `15m` window
2. Check stage_stats (sweeps → reclaims → FVGs → candidates)
3. Check rejection reasons aggregate
4. Common: `late_fire` (sweep too old per per-TF cap), `risk_too_tight` (below SL floor), `rr_too_low` (precision)

### "Discrepancy in R values"
1. Run 🔍 Audit P&L → identify divergent rows
2. Run 🔧 Fix R from HL → dry-run → review → apply
3. After applying, refresh Performance section

---

## 14. Recent commits (chronological newest first)

```
1964037 Performance: exclude no-trade rows from win rate / trade count
f1c3fd4 ROOT CAUSE FIX: use HL user_fills for outcome, not per-leg query
5d753ba Audit P&L improvements + 🔧 Fix R from HL reconciler
ee633eb Add 🔍 Audit P&L button — DB vs HL reconciliation
bce6fa0 Realized P&L pulled from HL fills (source of truth)
ee4960e Equity = spot USDC only (v3, user-corrected)
b4d712b Equity formula: spot USDC + marginSummary.accountValue (verified)
e94ff19 Add 📊 Equity Debug button to find correct total-equity formula
87a4084 Fix: equity drops when trade fires + Performance excludes TradeMonitor closes
98308ae Fix: SL hit on HL was recording r=0 instead of r=-1
60974dd External-close detection: direction-aware ('our side' check)
b640f82 Sub-account integration: multi-client reconciliation + kill toggle + equity tracking
9819b7a Fix race: concurrent alerts can no longer claim the same sub-account
4cfb697 Show raw HL response on transfer failure
cceea34 Set vault_address on sub-account clients so HL routes to the sub
5b0f108 💱 To Perps button: pivot to manual-transfer guide
d55c387 Stop advising spot→perps transfer; unified accounts don't need it
fcf02e0 Add unfilled-limit timeout (auto-cancel stale limits)
e6403a7 Make per-TF sweep-age caps dashboard-tunable
fa2daef Per-TF sweep-age caps; HTF sweeps no longer rejected as late_fire
e348775 Fix: TradeMonitor was logging phantom wins/losses on unfilled engine limits
8f2aaca Fix float-precision phantom rejections in risk_too_tight + rr_too_low
e82e94d CRITICAL: Add missing migrations for sl_oid/tp1_oid/tp2_oid/tp3_oid
4fa40f9 Engine auto-sets leverage before each order (default 15x cross)
16034ee Add detector verification: per-stage counters + replay endpoint
eeaeec1 Unify R-realized on journal_entries (Phase B9 analytics fix)
6d822d9 Mobile-friendly modal for Diagnose / Detector / Errors / Rotation
af3e075 Add 🔁 Rotation button — visibility into sub-account picking
5e16549 Kill switch: cancel orders on EVERY sub-account, not just master
```

---

## 15. Long-term considerations

### Scaling capital
At $200/sub the system works but per-trade $ is small (~$3 risk = ~$0.30-$2 P&L). Scaling to $1000/sub:
- Same parameters mostly apply
- Risk could drop to 1.0% (still meaningful $)
- Leverage could drop to 15× (more buffer)
- SL floor could relax to 0.30% or 0.50% (better fee economics, fewer signals)

### Decision points for next phase
- **Methodology purity vs signal volume**: pure methodology (2.0R, 0.30% SL, strict-only, A+/A) yields ~1-2 alerts/day. User has loosened for more volume. The right answer depends on actual win rates from real data.
- **30 closed trades baseline**: don't make config decisions until 30+ closed trades exist. Use 🔍 Audit P&L + Performance section to compute actual win rate.
- **Other ICT trader's parameters**: user is curious about adopting wider-SL/lower-R:R style (1% SL, 0.5-1.5R targets). Defensible but unverified vs his win rate.

---

## 16. Reading order for a fresh Claude session

1. `/CLAUDE.md` — project memory, methodology source
2. This file (`/docs/SESSION_HANDOFF.md`)
3. `/execution/engine.py` (process_setup flow)
4. `/execution/reconciler.py` (_write_engine_trade, _compute_outcome_from_hl_fills)
5. `/dashboard.py` (RESOLVED_FILTER, realized_pnl_summary, schema)
6. `/journal.py` (close_trade, list_open_trades)
7. `/detector.py` (detect_setups, runner status())

**Don't make changes** until you understand the current state. Most edge cases here have been hit before — check git log + this doc before introducing new behavior.

---

## 17. Decision principles from this session

1. **Don't blindly copy other traders' parameters** — they apply different strategies to different setups. Their R math might not work on your detector's setups.

2. **HL is the source of truth for $ amounts**. DB is the source of truth for strategy attribution (grade, TF, channel, sub).

3. **Filter parameters are profit protectors, not bureaucracy.** Each one exists because removing it has known negative expectancy.

4. **Diagnostic tools > manual debugging.** When equity / P&L / R look wrong, the right answer is a new diagnostic endpoint, not eyeballing the DB.

5. **At any account size, fee % of R = `0.06% / sl_pct`.** Capital doesn't change fee math; SL width does.

6. **30 closed trades minimum before reconfig.** Anything less is sample-size-1 noise.

7. **Per-sub equity for sizing, not master.** The trade is placed on the sub; its equity is what matters for risk.

8. **Methodology hard rules are non-negotiable.** 2-trades-per-day cap, A+/A grades on strict, loose-is-research are explicit in CLAUDE.md.
