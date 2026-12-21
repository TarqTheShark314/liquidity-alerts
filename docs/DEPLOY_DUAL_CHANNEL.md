# Phase 1 Deployment — Dual-Channel Edition

**What's different:** Two parallel alert streams. Strict (the methodology you'll trade) and Loose (3x volume, research only). Single Railway deployment, two Discord channels, four TradingView alerts.

**Total monthly cost:** ~$7 ($5 Railway + ~$2 Anthropic API at higher alert volume)

---

## The discipline rule (read this first)

**The loose channel is research. You never trade it. Ever.**

When you eventually move to execution in Phase 3, only strict-channel alerts are eligible. Loose exists to:
- Detect Pine script bugs faster (more alerts = bugs surface sooner)
- Compare A+ grades across thresholds (does strict actually outperform loose?)
- Calibrate the AI grader (200+ alerts in 2 weeks vs 30-50 single-feed)

If you find yourself wanting to act on a loose-channel A+, that's the system working as a foot-gun. Resist it. The whole reason for separating channels is that the strict thresholds are the spec you'll backtest, refine, and trade. If loose channel results convince you the strict thresholds are wrong, you change them deliberately in code — not by improvising trades.

---

## Step 0 — Preparation (20 min)

### 0a. Discord — TWO webhooks now

Create two channels in Discord:
- `#alerts-strict` 🎯 — your real signal
- `#alerts-loose` 🔬 — your research stream

For each channel: Settings → Integrations → Webhooks → New Webhook → Copy URL.

Save both URLs separately. Treat them as different secrets.

**Tip:** mute notifications on `#alerts-loose` in your Discord client. You want to glance at it during weekly review, not get pinged every hour.

### 0b. Anthropic API key
Same as before — console.anthropic.com → Settings → API Keys → Create. With dual channel running at ~10 alerts/day, budget ~$3-5/month for grading.

### 0c. Webhook secret
```bash
openssl rand -hex 32
```

### 0d. GitHub repo
Push these files to your repo (replace any older versions):
- `webhook_receiver.py` (NEW — dual channel)
- `liquidity_sweep_alerts.pine`
- `requirements.txt`
- `Procfile` (must point at v3 now)

**Procfile contents:**
```
web: uvicorn webhook_receiver:app --host 0.0.0.0 --port $PORT
```

---

## Step 1 — Deploy on Railway (15 min)

1. railway.app → New Project → Deploy from GitHub → pick repo
2. Wait for first build (~3 min)
3. Settings → Networking → Generate Domain → note URL
4. Variables tab — add these:

| Variable | Value |
|---|---|
| `TV_WEBHOOK_SECRET` | your secret from 0c |
| `DISCORD_WEBHOOK_URL_STRICT` | URL of `#alerts-strict` |
| `DISCORD_WEBHOOK_URL_LOOSE` | URL of `#alerts-loose` |
| `ANTHROPIC_API_KEY` | your sk-ant-... key |
| `MAX_ALERTS_PER_DAY_STRICT` | `2` |
| `MAX_LOSSES_PER_DAY` | `2` |

Railway redeploys. Wait 30s.

### Smoke test the deployment

Browser: `https://YOUR-RAILWAY-URL/`

Should return JSON showing `auto_grading: true` and both channels with `discord_configured: true`.

### Send a test alert to each channel

```bash
# strict channel test (should appear in #alerts-strict)
curl -X POST "https://YOUR-RAILWAY-URL/tv?secret=YOUR_SECRET&channel=strict" \
  -H 'Content-Type: application/json' \
  -d '{"type":"FULL_SETUP","symbol":"BTCUSDT","side":"LONG","level_name":"Test Strict","level":67000,"deviation_pct":0.18,"sweep_extreme":66880,"fvg_top":67050,"fvg_bot":67020,"entry":67035,"sl":66870,"tp1":67365,"tp2":67530,"tp3":67695,"rr":2,"time":"2026-05-14 09:32:00"}'

# loose channel test (should appear in #alerts-loose)
curl -X POST "https://YOUR-RAILWAY-URL/tv?secret=YOUR_SECRET&channel=loose" \
  -H 'Content-Type: application/json' \
  -d '{"type":"FULL_SETUP","symbol":"BTCUSDT","side":"SHORT","level_name":"Test Loose","level":68000,"deviation_pct":0.42,"sweep_extreme":68240,"fvg_top":67970,"fvg_bot":67950,"entry":67960,"sl":68260,"tp1":67360,"tp2":67060,"tp3":66760,"rr":2,"time":"2026-05-14 10:15:00"}'
```

Both should produce a chart + AI grade in their respective channels. Confirm this before moving on.

---

## Step 2 — TradingView setup (30 min — 4 alerts total)

You'll add the Pine script TWICE to each chart (once with strict inputs, once with loose), and create one alert per instance. Four alerts in total: BTC-strict, BTC-loose, ETH-strict, ETH-loose.

### 2a. BTC chart setup

1. Open BTCUSDT.P on Binance, 1-minute timeframe
2. Pine Editor → paste `liquidity_sweep_alerts.pine` → Save → name it "Liquidity Sweep Alerts" → Add to chart
3. The indicator should appear with default (strict) settings. Verify the inputs by double-clicking the indicator name in the Data Window:
   - `devPct`: **0.30**
   - `timingMin`: **120**
   - `Alert on FULL setup`: ON
   - `Alert on sweep`: OFF
   - `Alert on reclaim`: OFF
4. **Create the STRICT alert:**
   - Right-click chart → Add alert
   - Condition: "Liquidity Sweep Alerts" → "Any alert() function call"
   - **Webhook URL:** `https://YOUR-RAILWAY-URL/tv?secret=YOUR_SECRET&channel=strict`
   - Message: leave blank
   - Expiration: Open-ended
   - Alert name: `BTC-STRICT`
   - Create
5. **Add the indicator a SECOND time to the same chart:**
   - Click the indicator name at the top → Indicators button → "Liquidity Sweep Alerts" → Add
   - You now have two instances on the chart. The plots will overlap but the levels are the same; only the alert thresholds differ.
6. Double-click the second instance to open its settings:
   - `devPct`: **0.45**
   - `timingMin`: **180**
   - Same other toggles (FULL setup ON, others OFF)
7. **Create the LOOSE alert:**
   - Right-click chart → Add alert
   - Condition: select the **second** "Liquidity Sweep Alerts" instance (TradingView numbers them — pick the one with loose settings)
   - "Any alert() function call"
   - **Webhook URL:** `https://YOUR-RAILWAY-URL/tv?secret=YOUR_SECRET&channel=loose`
   - Message: blank
   - Expiration: Open-ended
   - Alert name: `BTC-LOOSE`
   - Create

### 2b. ETH chart setup

Repeat the entire 2a process on ETHUSDT.P. End state: 4 active alerts.

### 2c. Verify alerts are armed

Top right of TradingView → alarm clock icon. You should see four entries, all marked Active:
- BTC-STRICT
- BTC-LOOSE
- ETH-STRICT
- ETH-LOOSE

If any show Inactive or Expired, click and re-arm.

---

## Step 3 — What to expect

### Volume estimates

| Channel | Symbol | Expected FULL_SETUPs/day |
|---|---|---|
| Strict | BTC | 1-2 |
| Strict | ETH | 1-2 |
| Loose | BTC | 3-6 |
| Loose | ETH | 3-6 |
| **Total** | | **8-16/day** |

Over 2 weeks: ~150-220 graded setups, with ~30-50 of those on the strict channel.

### Discord channel UX

- **`#alerts-strict`** 🎯: Notifications ON. These are the ones that matter. After the 2/day cap, additional alerts arrive flagged `[GATED]` but still graded — they help you see what the system *would* fire if you hadn't hit your cap.
- **`#alerts-loose`** 🔬: Notifications muted. Open it during weekly review. Every alert is graded but never gated.

---

## Step 4 — Weekly review workflow

Once per week (Sunday, 45 min):

**For strict channel:**
1. Open `phase1_alert_grading.xlsx`, "Alert Log" tab
2. Add a row per alert from the past week
3. Mark TP1 hit / SL hit by reviewing the chart in TradingView replay mode
4. Compare AI grade to actual outcome

**For loose channel:**
1. Filter loose alerts by AI grade A+ and A only
2. Add those to a separate sheet ("Loose A+/A only")
3. Same TP1/SL marking
4. Question to answer: *do A+ alerts from the loose feed perform as well as A+ alerts from the strict feed?*
   - **If yes** → the strict thresholds are too tight; we can loosen safely
   - **If no** → the strict thresholds are doing real work; keep them
   - **If unclear after 2 weeks** → keep collecting

---

## Step 5 — Decision after 4 weeks

### Strict channel decision

| Outcome | Next action |
|---|---|
| A+ TP1 hit rate >70%, 1-3 strict alerts/day | **Proceed to Phase 2** — methodology validated |
| A+ TP1 hit rate 50-70% | Tune AI grader + Pine thresholds, run 2 more weeks |
| A+ TP1 hit rate <50% | Methodology not working in current regime; debug or pivot |

### Loose channel decision

| Loose A+ vs Strict A+ outcome | Interpretation |
|---|---|
| Loose A+ wins at same rate as Strict A+ | Strict is too tight; loosen Pine devPct to 0.40 |
| Loose A+ wins less often than Strict A+ | Strict thresholds are correct; don't change |
| Both fail similarly | Methodology issue, not threshold issue |

---

## Troubleshooting

**Only one channel receiving alerts**
- Check Railway logs for "Discord send failed" errors
- Verify both `DISCORD_WEBHOOK_URL_STRICT` and `DISCORD_WEBHOOK_URL_LOOSE` are set
- Visit `/` health endpoint and confirm both show `discord_configured: true`

**Wrong alert going to wrong channel**
- Check the alert's webhook URL in TradingView includes `?channel=strict` or `?channel=loose`
- TradingView sometimes silently truncates long URLs — verify by clicking the alert in the alerts panel

**Loose channel firing way more than expected (>10/day per symbol)**
- The loose thresholds might be too loose; tighten timingMin to 150 in the loose indicator instance
- Or BTC is in a sweeping-heavy regime (e.g. weekend ranging) — wait a few days

**Strict channel firing zero alerts for 5+ days**
- Either market is in a strong trending regime (no sweeps happening) OR
- The Pine logic has a bug. Check the loose channel — if it's firing 30+ alerts and strict is firing 0, the issue is the strict thresholds, not the script.

**Pine indicator is rejected by TradingView ("too many objects")**
- Two instances of the indicator hit drawing limits. Reduce `max_lines_count` from 500 to 200 in the Pine code, or disable some level types (e.g. turn off 4H levels in the loose instance).

---

## Files in this drop

| File | Purpose |
|---|---|
| `webhook_receiver.py` | Dual-channel receiver with auto-grading |
| `liquidity_sweep_alerts.pine` | Same Pine script; you'll add it twice per chart with different inputs |
| `requirements.txt` | Python deps |
| `Procfile` | Tells Railway to run v3 |
| `PATTERN_PRIMER.md` | The 5 visual patterns reference |
| `phase1_alert_grading.xlsx` | Weekly tracking spreadsheet |
| `DEPLOY_DUAL_CHANNEL.md` | This file |

---

## When to check back in

**End of Day 1:** Confirm at least one real alert fired on each channel. Send me a screenshot of one from each — we verify Pine logic is firing on legitimate setups.

**End of Week 1:** Quick check — alert volume reasonable? Any obvious Pine bugs visible (alerts firing on non-sweeps, weird FVG detection)?

**End of Week 2:** First chunk of grading data. We look at AI grade distribution.

**End of Week 4:** Phase 1 decision point.

---

## Final discipline reminder

You committed to: "loose channel is research, never traded."

When week 3 rolls around and the strict channel has been quiet for 2 days, and a juicy A+ shows up in `#alerts-loose`... that's the test. You skip it. You skip it every time. The loose channel doesn't even exist for the purpose of finding trades — it exists for the purpose of validating whether your strict thresholds are correctly calibrated.

If you can't hold this line, tell me now and we go back to single-strict-feed. No shame in it. Mixing the two is how disciplined plans turn into "well I had a feeling about that one."
