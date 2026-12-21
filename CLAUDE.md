# CLAUDE.md — Liquidity Trading Project Memory

This file is the canonical project memory. Any Claude Code session should read this first.

## What this project is

A **live crypto perpetuals trading system** for Hyperliquid, based on the ICT / Liquidity Conceptives methodology. The detector finds sweep+reclaim+FVG setups, an AI grader evaluates them, and the execution engine places real orders with full bracket management (entry limit + SL + 3 TPs) on real money.

**Project is in Phase 4 (live trading) with most of Phase 5's production tooling already built.** The original "Phase 1 alerts-only" framing in the early docs is retroactively complete and out of date — don't anchor advice to it.

**Architecture pivoted from TradingView Pine to Hyperliquid-native (2026-05-15)** — open-ended TV webhook alerts required the Ultimate plan ($800/yr), and using Hyperliquid as both the data source and execution venue is cleaner.

Architecture:
```
Hyperliquid WebSocket + REST  (1m candles for the TRADED_COINS universe)
                │
                ▼  WS bar-close events + safety-net REST polls
    Railway (FastAPI): detector + receiver + engine + reconciler
    │
    ├─ detector.py:
    │    per-TF runners (5m / 15m / 30m / 1h / 4h / 1d) scan
    │    candles for sweep+reclaim+FVG, apply methodology gates:
    │      • level-TF gating (PDH/PDL only on 1h+, Prev 4H on 30m+)
    │      • HTF regime filter (per-TF lookback: 1d for fast TFs,
    │        7d for 1d itself)
    │      • PDH/PDL daily-open window (default 6h, TF-scaled)
    │      • discount/premium zone (configurable)
    │    Cooldowns per (symbol, level, side, TF, channel).
    │
    ├─ webhook_receiver.py:
    │    receives FullSetup events from runners, fetches live price,
    │    drops if entry_unreachable (configurable distance R),
    │    grades via Claude vision, posts to Discord, dispatches to
    │    engine.process_setup().  Exposes /admin/* and /dashboard.
    │
    ├─ execution/engine.py:
    │    sub-account routing (first free by allocation priority),
    │    pre-trade gates (allowed_side, allowed_grades, allowed_strategies,
    │    max_trades_per_day, post-loss cooldown, equity floor),
    │    places entry limit + SL + 3 TPs (50/25/25 leg sizing).
    │
    └─ execution/reconciler.py:
         ~30s tick loop. Observes HL fills, moves SL to BE after TP1,
         handles partial fills, detects external closes, writes
         journal close with R from real HL fills. Stamps a liveness
         heartbeat each tick; on startup, a gap ≥ OUTAGE_RECOVERY_MIN_
         GAP_MINUTES (default 10) auto-runs the post-outage recovery
         sweep (reconcile → close orphan journals → recompute R from
         HL) and posts a Discord summary — no manual runbook needed.
                │
                ├─→ Discord #alerts-strict 🎯 (the trading signal)
                ├─→ Discord #alerts-loose 🔬 (research-only, never trade)
                └─→ Dashboard at /dashboard:
                     Open Positions (Secured R / Total R columns),
                     Performance, Recently Closed, Trade Outcomes Detail,
                     TP Progression Funnel, R curve, AI Summary, audits.
                    /journal: PNL Simulator, Calendar, What-If,
                     TV vs Detector, Lessons Learned.
```

The legacy `/tv` HTTP endpoint and `liquidity_sweep_alerts.pine` are kept for manual curl testing but aren't required for the system to function.

## Project state

- **Phase:** 4 active (live trading), Phase 5 mostly built
- **Exchange:** Hyperliquid mainnet
- **Symbols:** env-driven via `TRADED_COINS` (default: BTC, ETH, SOL, HYPE, XRP, DOGE, SUI, AVAX, LINK, AAVE — the HL volume majors). Check live rankings with 📊 Top Coins / `/admin/top_volume_coins` before editing. k-prefixed assets unsupported (case-sensitive symbol paths).
- **Hosting:** Railway Hobby ($5/mo)
- **Python:** pinned to 3.11 via `.python-version`
- **AI grading:** Claude vision API
- **Sub-account routing:** active
- **Methodology gates active:** HTF regime filter, discount/premium zone (optional), PDH/PDL window, level-TF gating
- **Tests:** 187 passing

## The methodology in one paragraph

Price moves toward liquidity. Institutions need stop clusters to fill orders. Stops cluster at obvious levels: previous highs/lows, session H/L, equal highs/lows. Price "sweeps" these (wicks through, closes back), then reverses. The canonical setup: **sweep → timing window check → deviation check → reclaim (REQUIRED) → FVG forms at reclaim → entry on retracement to FVG**. Stop loss beyond sweep extreme; targets at 2R/3R/4R.

## Core detection rules (encoded in detector.py)

| Rule | Strict value | Loose value | Where enforced |
|---|---|---|---|
| Sweep timing window from session open | ≤ 120 min | ≤ 180 min | `cfg.timing_min` |
| Sweep deviation as % of prior range | ≤ 30% | ≤ 45% | `cfg.dev_pct` |
| Reclaim required | YES (gate) | YES (gate) | Non-negotiable |
| FVG within N bars of reclaim | per-TF (5–10) | per-TF | `cfg.fvg_within` |
| Minimum R:R for TP1 | 2.0 | 2.0 | `cfg.min_rr` |
| HTF regime filter | configurable | configurable | engine_state.htf_regime_filter |
| PDH/PDL window | 6h base, TF-scaled | 6h base, TF-scaled | engine_state.pdh_pdl_window_hours |
| Discount/Premium zone | configurable | configurable | engine_state.discount_premium_filter |
| Per-TF level scope | sessions: all, Prev 4H: 30m+, PDH/PDL: 1h+ | same | `LEVEL_TF_GATE` |
| Session hours (UTC, non-overlapping) | Asian 00–08, London 08–13, NY 13–21 | same | `detector.SESSIONS` (London ends at the NY open; before 2026-12-02 it ran to 16:00, delaying NY sweeps 3h) |

## Risk rules

From `riskmanagementguide.pdf`:
- **Position size:** 1-2% account risk per trade (methodology spec; current user may deviate — reference the spec)
- **Daily trade cap:** 2 trades/day (methodology spec) — engine `max_trades_per_day` knob exists but is currently UNENFORCED if knob isn't set
- **Daily loss cap:** 2 losses → halt for the day — currently NOT implemented as a daily cap; per-trade `post_loss_cooldown` exists instead
- **SL placement:** beyond sweep extreme + `sl_buffer_pct_beyond_sweep`
- **TPs:** TP1 = 2R, TP2 = 3R, TP3 = 4R
- **Leg sizing:** 50% / 25% / 25% at TP1 / TP2 / TP3 (`execution/engine.py:1032`)
- **Maker TPs (default ON, knob `maker_tps`):** engine still places all brackets as triggers; once the entry fills, the reconciler converts TP1/TP2 to resting reduce-only maker limits (same prices, ~1/3 exit fee, no trigger slippage). TP3 stays a trigger — it's over-sized to sweep rounding dust, which resting reduce-only orders can't be. Failed swaps restore the original trigger; a lost leg writes a critical `maker_tp_leg_lost` audit
- **Breakeven:** SL moves to entry when TP1 fills (enforced by reconciler); optional BE-trail at 1R mark (`be_trail_at_1r`)
- **Profit lock (optional):** when mark reaches `profit_lock_trigger_r` (e.g. 1.25R), reconciler ratchets SL to `profit_lock_level_r` (e.g. +0.75R). Fires once, never moves SL backwards, upgrades an earlier BE move. Both knobs live-tunable; blank/0 = disabled

## The dual-channel discipline rule

**The loose channel is research. Never trade it. Ever.**

Engine refuses loose-channel alerts by default. Loose exists to:
1. Detect detector bugs faster
2. A/B test threshold tightness
3. Calibrate the AI grader with more samples

If loose A+ alerts win at the same rate as strict A+ alerts, the strict thresholds can be deliberately loosened in code. Never improvise trades from the loose feed.

## Files in this project (current)

```
lev-auto-cooker/
├── CLAUDE.md                      # THIS FILE - read first
├── detector.py                    # Per-TF runners, methodology gates, regime
├── webhook_receiver.py            # FastAPI, /tv, /admin/*, /dashboard
├── dashboard.py                   # Store, performance metrics, /dashboard/api/*
├── dashboard.html                 # Main dashboard UI
├── trading_sessions.py            # UTC session buckets (Session Edge + allowed_sessions gate)
├── journal.py                     # PNL sim, summary, shadow trades, tv-compare
├── journal.html                   # Journal page (Summary, PNL, Calendar, etc.)
├── trade_monitor.py               # Paper-tracker (candle-touch TP/SL eval)
├── ws_candle_cache.py             # WebSocket candle cache
├── execution/
│   ├── engine.py                  # process_setup, pre-trade gates, place_order
│   ├── reconciler.py              # Tick loop, fill observation, journal close
│   ├── hyperliquid_client.py      # HL SDK wrapper
│   └── config.py                  # EngineConfig, env-var ingestion
├── tests/                         # 187 unit tests
├── docs/                          # SESSION_HANDOFF.md, TESTNET_RUNBOOK.md, etc.
├── alert_logs/                    # JSONL alert log per day
├── .python-version                # 3.11 (pinned for Railway)
├── nixpacks.toml                  # Build config
├── requirements.txt
├── Procfile
└── .env.example
```

## How to help the user

The user is operating a live trading system with real money on Hyperliquid. They:
- Have hands-on trading experience accumulated through running this project
- Want Claude Code to handle git operations, deployments, debugging, and feature design
- Are committed to the dual-channel discipline (loose = research only)
- Are PAST the "Phase 1 / validation" stage — don't hedge advice as if validation hasn't started

When they ask for help:

1. **Always read this file first** before suggesting anything
2. **For git operations:** suggest the exact commands, run them when authorized
3. **For deployment issues:** check Railway logs, check `/admin/health`
4. **For methodology questions:** source of truth is the PDFs; don't invent rules
5. **For "this trade looks wrong" reports:** use the audit endpoints (see below)
6. **For state inconsistencies:** there are diagnostic + recovery tools (also below)
7. **Don't frame advice as "Phase 1" / "validation stage."** Real money is at risk; frame accordingly.
8. **Don't propose features that already exist.** Check the operational tooling list below first.

## Operational tooling (don't re-build these)

The dashboard exposes a large surface of admin tooling. Before proposing new features, check if one of these already does it.

### Audit endpoints (read-only diagnostics)
- `/admin/audit_ai_grader` — calibration, Brier score, per-grade WR (source-filterable)
- `/admin/audit_engine_closes` — close mechanic breakdown, slippage, side bias
- `/admin/audit_tp_placement` — bracket placement vs TP fires
- `/admin/audit_tp_attribution` — finds `tps_hit` bitmap mismatches
- `/admin/audit_side_bias` — pipeline funnel by side
- `/admin/diagnose_sl_losses` — per-trade slippage past SL
- `/admin/diagnose_trade_state` — full state dump for one dedup_key
- `/admin/detector_activity` — per-TF runner stats, per-side roll-up

### Recovery tooling (write — state corrections)
- `/admin/close_position_now` — manual close on HL (dashboard Close button)
- `/admin/force_close_journal_now` — bypass reconciler, close journal from HL fills
- `/admin/reopen_for_reconciler` — recover trades stuck by old close bug
- `/admin/force_reconcile_tick` — manual reconciler pass
- `/admin/reconcile_r_from_hl` — recompute R from HL for already-closed entries
- `/admin/reopen_active_journals` — find dashboard-closed but HL-alive positions
- `/admin/close_orphan_journals` — find dashboard-open but HL-flat positions
- `/admin/import_hl_positions` — adopt HL positions into the local tracking
- `/admin/refire_alert` — re-trigger a recent alert through the engine
- `/admin/fix_tp_attribution` — backfill missing TP bits
- `/admin/clear_fired_set` — wipe detector dedup (+ optional counter reset)

### Live config knobs (dashboard form, no restart needed)
- `allowed_side` (both / long_only / short_only)
- `allowed_grades`, `allowed_strategies`
- `htf_regime_filter`, `discount_premium_filter`
- `pdh_pdl_window_hours`, `max_entry_dist_r`
- `risk_pct_per_trade`, `default_leverage`
- `sl_buffer_pct_beyond_sweep`
- `post_loss_cooldown_minutes`, `post_loss_r_threshold`
- `max_trades_per_day`, `max_concurrent_positions`
- `maker_tps` (TP1/TP2 as resting maker limits; NULL/on by default)
- `bracket_heal` (integrity sweep re-places missing/dead SL+TP legs; NULL/on by default)
- `allowed_sessions` (trade only these sessions by alert UTC hour: Asian 00–07, London 08–12, NY 13–20, Late 21–23; empty = all; buckets shared with Session Edge via `trading_sessions.py`)
- `min_account_equity_usd`, `max_position_usd`

## Common operational scenarios

### "I closed a trade but Performance doesn't show it"
Click 🔬 Diagnose Trade (or 🔍 Locate from Recent Alerts). If verdict says journal closed as UNKNOWN, run 🔁 Recompute R from HL or 🔨 Force Close Journal.

### "I have phantom positions in Open Positions"
Click 🧹 Close Ghosts (dry-run first). For the inverse (HL has position but dashboard doesn't), use 🔁 Reopen Stuck Journals or 📥 Import HL Positions.

### "Alerts aren't firing"
1. Check 🔍 Detector — runners alive, regime not blocking, fired-set not stale
2. Check engine config — allowed_strategies populated, allowed_grades not too tight
3. If `entry_unreachable` rejections are high: bump `max_entry_dist_r`

### "Engine isn't placing trades despite alerts"
1. Check `/admin/engine` — mode='live'? has_credentials=true?
2. Check ⚖️ Audit Side Bias — what's the rejection mix?
3. Check sub-account allocation — any free?

### "Losses are worse than -1R"
Run 📉 Diagnose SL Losses. Distinguishes between slippage past SL (regime / fast tape) vs SL math bug vs leverage-too-high (liquidation before SL).

## Phase progression (updated)

- **Phase 1-3 (complete):** alerts-only with grading → dashboard + analytics → Hyperliquid paper integration
- **Phase 4 (ACTIVE):** Live trading with small size on Hyperliquid mainnet. Sub-account routing live. Full bracket placement live. Audit + recovery tooling built. AI grader audit, methodology gates (HTF regime, discount/premium, PDH/PDL window, level-TF gating) live.
- **Phase 5 (mostly built):** Production dashboard with live P&L, Open Positions (Secured R / Total R), Recently Closed, Performance, Trade Outcomes Detail, TP Progression Funnel, R curve, AI Summary, kill switch.

### Pending work
- ~~Bracket integrity sweep~~ — BUILT: reconciler heals missing/dead SL+TP legs each tick (fill-verified, 3-min age guard, critical audit on SL heals)
- Cross-TF level cooldown (prevent cluster losses on same `(symbol, level_name, side)` across TFs)
- Auto-pause side after losing streak (e.g., flip `allowed_side` when last N trades on one side are losing)
- Drawdown-based risk scaling (auto-reduce `risk_pct_per_trade` after rolling DD threshold)
- Daily trade cap auto-enforcement
- Daily loss cap (2 losses → halt for the day)

### Phase 6 (future research)
- SMT divergence detector (BTC vs ETH)
- HTF order block scanner
- Alts/memes layer

## Useful commands

```bash
# local dev (after setting up .env)
pip install -r requirements.txt
export $(cat .env | xargs)
uvicorn webhook_receiver:app --reload --port 8080

# run tests
python -m pytest tests/ -x -q

# health check
curl http://localhost:8080/

# admin auth pattern (all /admin/* endpoints)
curl -X POST -H "X-Admin-Secret: $ADMIN_SECRET" \
  "https://YOUR-RAILWAY-URL/admin/audit_engine_closes?days=7"

# engine kill switch
curl -X POST -H "X-Admin-Secret: $ADMIN_SECRET" \
  -H "Content-Type: application/json" \
  -d '{"mode":"off"}' https://YOUR-RAILWAY-URL/admin/engine

# review today's logs
tail -f alert_logs/$(date -u +%Y-%m-%d).jsonl | jq .

# git workflow (Railway auto-deploys on push to main)
git status
git diff
git add <files>
git commit -m "descriptive message"
git push -u origin main

# trigger Railway redeploy without code change
git commit --allow-empty -m "redeploy"
git push
```

## Source documents

The methodology comes from these PDFs (originals in the user's Claude project, not in this repo):
- `riskmanagementguide.pdf` — risk rules, 2-trades-per-day, position sizing
- `liquidity_conceptives_the_liquidity_alignment_book.pdf` — entry timeframes per swept level
- `Liquidity_Conceptives_AllinOneICTConcept_RangeLiquidity.pdf` — A+ setup metrics, 4H/D/W/M sweep requirements
- `Liquidity_ConceptivesICT_conceptsPart_One.pdf` — FVG, OB, session foundations
- `Liquidity_ConceptivesICT_conceptsPart_Three.pdf` — BTC macro cycle math
- `Liquidity_ConceptivesICT_conceptsPart_Four.pdf` — sweep timing, height rules, 30% rule
- `Liquidity_ConceptivesSMTDivergence.pdf` — SMT divergence (Phase 6 territory)

If the user wants to add these to the project for context, put them in `reference/`.

## Important reminders

- **This is LIVE TRADING with real money.** Bugs in close paths, R math, or HL integration affect actual P&L.
- **Don't frame advice as Phase 1 / validation.** Reference the project's actual state.
- **The methodology spec is 1-2% risk per trade, 2 trades/day.** The user's current config may deviate; reference the spec rather than the current config when discussing best practice.
- **Dual-channel discipline holds:** loose channel is research only, never traded.
- **Every alert and close is auditable.** Use the audit + diagnose tooling before guessing at causes.
- **The grading prompt lives in `webhook_receiver.py`** under the `GRADING_RUBRIC` constant.

---

**Note to future Claude Code session:** If anything in a new instruction conflicts with this document, ASK THE USER — don't silently override. This file represents accumulated project decisions and reasoning that aren't always obvious from a single prompt.
