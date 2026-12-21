# Claude Code Quickstart

This project is designed to work well with Claude Code. The `CLAUDE.md` file in the root contains everything Claude Code needs to understand the project, so you can hand off complex work without re-explaining context.

## First time setup in Claude Code

1. Unzip this project somewhere (e.g. `~/projects/liquidity-alerts`)
2. Open the folder in Claude Code: `cd ~/projects/liquidity-alerts && claude`
3. First message to Claude Code:

   > "Read CLAUDE.md to understand the project, then help me set up the deployment. I need to: create a GitHub repo, push this code, deploy to Railway, and configure the environment variables. Walk me through each step."

Claude Code will read the context and guide you through, running git commands as needed.

## Useful prompts for common tasks

### Initial deployment

> "Help me deploy this to Railway. I have a Discord webhook URL for #alerts-strict ready to paste. Walk me through creating the GitHub repo, pushing the code, and setting up Railway with the right environment variables."

### Debugging a Pine alert that looks wrong

> "I got a FULL_SETUP alert in Discord but the chart looks like a breakout, not a sweep. Here's the JSON payload: [paste]. Here's a screenshot of the TradingView chart at that time: [attach]. Help me figure out if the Pine logic has a bug."

### Checking deployment status

> "My alerts seem quiet. Can you check what the deployment is doing? Walk me through pulling the Railway logs and the alert_logs folder."

### Tuning thresholds after observation period

> "I have 4 weeks of data. The strict channel A+ alerts hit TP1 about 65% of the time. Loose A+ alerts hit TP1 about 50%. Based on this and the methodology in CLAUDE.md, should we adjust the thresholds?"

### Adding a feature (Phase 2 work)

> "Read CLAUDE.md. I'm ready to start Phase 2. Add SMT divergence detection to the Pine script — when BTC sweeps a level but ETH doesn't (or vice versa), it should fire a bonus confluence flag in the alert JSON. The detection logic is described in `Liquidity_ConceptivesSMTDivergence.pdf`."

### When something breaks

> "The receiver is returning 500 errors on the smoke test. Here's the Railway log output: [paste]. Help me debug."

## What Claude Code can do for you

- **Git operations**: init, remote setup, commits with clear messages, pushes, branch management
- **GitHub CLI**: create repos, manage secrets, set up Actions if needed
- **Railway CLI**: if installed (`npm i -g @railway/cli`), Claude Code can `railway login`, `railway link`, `railway logs`, `railway up` directly
- **Local testing**: install deps, run the receiver locally, send test alerts, inspect logs
- **Code edits**: any changes to webhook_receiver.py, the Pine script, or new modules
- **Pine script debugging**: explain what each section does, propose fixes when an alert misfires
- **Spreadsheet analysis**: read your `phase1_alert_grading.xlsx`, compute hit rates, suggest tuning

## What Claude Code cannot do for you

- **Click buttons in TradingView UI** — you have to add the Pine to the chart, create alerts, and paste webhook URLs manually
- **Click buttons in the Railway dashboard** — if you don't install the Railway CLI, dashboard actions are manual
- **Trade for you** — there's no execution layer in Phase 1, this is intentional

## Recommended Claude Code settings

For this project, useful slash commands and conventions:

- `/init` — let Claude Code generate its own scratch notes file alongside CLAUDE.md (it'll add a `.claude/` directory)
- Tell Claude Code your preferences early: "I prefer concise responses. Don't restate what you're about to do — just do it and tell me the result."
- For long-running tasks (Railway builds, deploy cycles), Claude Code will wait and report back

## Important reminders

The `CLAUDE.md` at the project root is the **authoritative source** of project decisions. If you ask Claude Code something and it gives an answer that contradicts CLAUDE.md, ask it to re-read CLAUDE.md. Don't accept silent overrides.

When making changes to detection logic (Pine script or grading prompt), commit with descriptive messages so you can roll back if alert quality degrades after a change.
