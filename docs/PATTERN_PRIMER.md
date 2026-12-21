# The 5 Visual Patterns You Need to Recognize

You don't need to be an expert. You need to recognize five things on a chart. Once these click, you can grade any alert in under 30 seconds.

The good news: the auto-grader will do this for you on every alert. The primer is so you can read its reasoning and learn alongside it.

---

## Pattern 1 — A clean sweep

**What it looks like:** A horizontal line on your chart (the level being swept). Price approaches, a single candle wicks ABOVE the line, but its body CLOSES BACK BELOW the line.

```
                            ↑ wick pokes above level
                            │
        ────────────────────╫────  ← the swept level (e.g. PDH)
                            ║      ← candle body closes back below
                            ║
                       ────╫────
                       │   ║    │
                       └───╨────┘
```

**A clean sweep:**
- Wick is short (less than 30% of the prior range height)
- Body closes back inside FAST (within the same candle, or 1-2 candles max)
- Price doesn't linger above the level

**NOT a clean sweep (breakout instead):**
- Body closes ABOVE the line and stays there for several candles
- Multiple closes above the line = price has "accepted" the new range = trend continuation, not stop hunt

**How to grade it:** Look at the bar where the alert says the sweep happened. If the body closed back inside in 1-2 candles → good. If price spent 5+ candles above the line before coming back → it was a breakout that failed, not a clean sweep. Downgrade.

---

## Pattern 2 — The reclaim

This is the **non-negotiable gate.** No reclaim = no trade. Ever.

**What it looks like:** After a sweep, price closes back THROUGH the level in the opposite direction. The candle body must be on the original side of the line.

```
Sweep candle:           Reclaim candle:
    ↑                       
    │                          
──╫─── level             ──╫─── level
  ║                        ║
  ║                        ║   ← body fully back below
  ║                        ║
```

**Strong reclaim:**
- Candle closes decisively back through, with a real body (not just a doji)
- Reclaim happens within ~20 bars of the sweep
- The reclaim candle often has good momentum (long body, small wick)

**Weak reclaim:**
- Tiny body, price hugs the level
- Took many bars to happen
- Followed by hesitation or another wick back above

**How to grade it:** Was there a clear close back through, or did it just barely peek back? Strong = good. Weak/no reclaim = Fail grade, full stop.

---

## Pattern 3 — The Fair Value Gap (FVG)

The hardest one to spot at first. After a few examples it becomes obvious.

**What it looks like:** Three consecutive candles where the middle one is a strong displacement candle. The "gap" is the empty space between candle 1's wick and candle 3's wick that candle 2 jumped over.

```
Bullish FVG (forms during upward move):
                                              
              ┌──┐  ← candle 3                
              │  │                            
              ─  ── candle 3 low              
              │  │                            
   ╔═════════════╗                            
   ║   FVG ZONE  ║  ← the gap, this is where  
   ║  (buy zone) ║    price often returns      
   ╚═════════════╝                            
        ┌──┐                                  
        │ X│  ← candle 2 (big displacement)   
        │  │                                  
        ─  ── candle 1 high                   
        │  │                                  
   ┌──┐ │  │                                  
   │  │ │  │                                  
   │  │ │  │  ← candle 1                      
   └──┘ └──┘                                  
```

For a bullish FVG: candle 1's high is BELOW candle 3's low. The space between is the gap.
For a bearish FVG: candle 1's low is ABOVE candle 3's high.

**Good FVG:**
- Visible gap — not razor-thin
- Forms on the correct side of the swept level (above for a long after low sweep, below for a short after high sweep)
- Middle candle has a real body (big displacement)

**Weak FVG:**
- Barely a gap, almost zero
- Middle candle has long wicks (not real displacement)

**How to grade it:** The chart from the auto-grader will shade the FVG zone. Is it clearly visible? Or so thin you can barely see it? Bigger and cleaner = better grade.

---

## Pattern 4 — Break of Structure (BoS)

Optional but adds confidence. Did the chart actually shift direction after the reclaim?

**What it looks like:**
- For a LONG setup (after low sweep): Price makes a clear HIGHER HIGH after reclaiming
- For a SHORT setup (after high sweep): Price makes a clear LOWER LOW after reclaiming

```
Before sweep:        After reclaim:
   /\        /\          /\        /\    /\
  /  \      /  \        /  \      /  \  /  \  ← lower highs forming
 /    \    /    \      /    \    /    \/    \    
/      \  /                 ──── price reclaimed level
        \/                  ──── here
         ↑ swept low
```

If you see lower highs forming after the reclaim on a short setup, that's a confirmed BoS. Higher highs after a long reclaim = BoS confirmed.

**How to grade it:** Hard to assess on a fresh alert (BoS often confirms a few candles AFTER the alert fires). But if the chart from the alert clearly shows the structure already shifting before the alert fired, that's a strength.

---

## Pattern 5 — The full sequence (what an A+ looks like)

Put it all together:

```
                                  Price target
                                       │
                                       ▼  (continues in new direction)
                                       
        SWEEP                            
        wicks above              RECLAIM     
        ↓                        candle      
        ╗                         closes back  FVG forms here on
        ║                         below       retracement
   ─────╫─────  level         ──────         ─────────  
        ║                                 ╔══════════╗
        ║                                 ║ FVG zone ║  ← entry
                                          ╚══════════╝
        bars 1-2                  bar 3-5             bars 6-15
```

In the chart from the auto-grader, you should see:
1. A horizontal yellow line (swept level)
2. A candle whose wick crosses it but body closes back
3. A few candles later, price clearly back on the original side
4. A shaded box (cyan for long, magenta for short) marking the FVG
5. A red line (SL) just beyond the wick extreme
6. Green lines (TPs) in the direction of the trade

**A+ checklist (all 6 should be visible):**
- ✅ Clean wick through level with body close-back
- ✅ Wick is SHORT compared to recent range
- ✅ Reclaim candle has a real body
- ✅ FVG is visibly thick, not razor-thin
- ✅ Chart looks like a reversal forming, not chop
- ✅ The level is meaningful (PDH, session H, not random)

If 5/6 → A. If 4/6 → B. If 3/6 → C. If reclaim is missing or weak → Fail regardless.

---

## What the auto-grader's reasoning will teach you

Every alert in Discord will have something like:

> 🌟 **AI Grade: A+** (87% conf)
> *Clean sweep of London high with a 0.18% wick (well under the 30% threshold), followed by a strong reclaim candle with a 0.4% body. FVG is clearly defined and formed at the reclaim. Chart shows structure already starting to roll over.*
> ✓ Strength: Decisive reclaim with strong momentum candle
> ✗ Weakness: none

> 🟧 **AI Grade: C** (62% conf)
> *Sweep occurred but the wick is borderline at 28% of prior range. Reclaim candle is a small doji-like body, not decisive. FVG is present but very thin. Setup could work but lacks conviction.*
> ✓ Strength: Timing within window
> ✗ Weakness: Weak reclaim candle

Read these for 2 weeks. By alert #20 you'll start predicting the grade before reading the reasoning. By alert #50 you'll catch things the grader misses.

---

## How to use this primer

1. Pull up the **Asian session strategy case study** images in `Liquidity_ConceptivesICT_conceptsPart_One.pdf` — they show the textbook patterns
2. Trace your finger across the chart and identify each of the 5 patterns in the example
3. When the first real alert hits Discord, compare its chart against this primer
4. Read the auto-grader's reasoning
5. Repeat for ~20 alerts. The patterns will become visible.

The goal isn't to become a trader — it's to become a good *judge* of whether the system's alerts are real. Once you can judge them, you can decide whether to trust execution to the bot.
