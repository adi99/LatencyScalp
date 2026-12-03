# Dashboard Operations

The dashboard provides a web interface for controlling the trading bot through an independent supervisor. The trading engine never starts automatically—you must explicitly start it.

## Install

The portable ZIP contains Python source and built frontend. Extract and run:

```powershell
.\scripts\install-local.ps1
.\scripts\start-local.ps1
```

First run asks for admin username and password (stored as scrypt hash in OS credential store). Dashboard runs at http://127.0.0.1:8080.

**Ports:**
- Dashboard: 8080
- Supervisor: 9091
- Engine control: 9090

**Password reset:** `python -m src.dashboard.admin reset`

Closing the dashboard leaves supervisor and engine running. Neither service auto-restarts a failed engine.

## Workflow

1. **Configure:** Add API keys in **Setup → Connections** and adjust **Settings**
2. **Start:** Select shadow (paper) or live mode on Home
   - Live requires confirmation dialog
   - Engine starts paused
3. **Resume:** After verifying feeds, books, and reconciliation
4. **Pause:** Stops new entries, exits continue
5. **Safe Shutdown:** Resolves all positions before stopping
6. **Emergency Exit:** Sells at available bids immediately (no guarantees)

**Command tracking:** UUIDs in `data/operator.db` prevent duplicate commands. Use Retry with same ID on network failures.

**Individual exits:** Click **Exit** on any position, confirm, and engine sells at bid.

## Latency Baseline

Live starts paused and uses quarter-Kelly sizing against available Kalshi cash by default. Choose **Fixed cash percentage** in **Setup → Settings** to size entries from **Cash per entry (%)**. The **Available cash** card reflects pending buy reservations. **Kalshi cash history** shows the exchange-reported cash balance by day. Resume once engine readiness checks pass. Capture a measured baseline to assess live execution or qualify a deployment CLI promotion.

**Baseline requirements:**
- 20+ execution samples
- Positive markouts
- 24-hour validity
- Matching current settings

**Capture baseline:** Operations → **Capture measured baseline** during qualifying live run. Saved to `data/latency-baseline.json`.

**Credentials:** Kalshi connection accepts Upload, Paste, or file path. Keys saved to `data/private-keys/` with restricted permissions (Windows: current account + SYSTEM, POSIX: 0700/0600).

## Analytics

**Performance:** P&L by sport, price age, markouts, skipped entries. Grouped by exit fill. Missing cost basis shown as unavailable.

**Opportunity Funnel:** Tracks evaluations through pipeline stages (edge check, verification, sizing, ranking). Shows rejection reasons per step. Requires event capture.

**Signal Timeline:** Logarithmic view from Pinnacle alert → decision → order → fill → exit with book evolution.

**Markouts:** Kalshi midpoint movement at 100ms, 1s, 5s, 30s after entry fills. Positive = edge was real, negative = adverse selection.

**CSV Export:** Exit fills with timestamps, sport, market, prices, fees, P&L, exit reason. Max 50,000 rows.

**Latency Reports:** P50/P95/P99 for each stage. Max 1,000 signals, 50,000 events.

## Backup & Restore

**Back up:**
- `data/ledger.db` (use `scripts/backup_ledger.py` for consistency)
- `data/operator.db` (`scripts/backup_ledger.py --source data/operator.db`; a plain copy can miss writes still in `operator.db-wal`)
- `data/dashboard-settings.json`
- `.env`
- Private key files in `data/private-keys/`

**Restore:**
1. Safe shutdown and confirm completion
2. Close dashboard and supervisor
3. Preserve current files before replacing
4. Never copy only `.db` files without WAL
5. Re-enter credentials through Connections on new machines
6. Start paused, reconcile, then Resume

**Never** restore to erase unresolved exposure or bypass writer lease.

## Ledger Retention

Engine trims ledger hourly (never touches orders/fills/positions):

| Data | Retention |
| --- | --- |
| Reconciliation | Last 7 days + daily snapshots + discrepancies |
| Raw events | 14 days |
| Analytics events | 400 days |

Disable: `LEDGER_RETENTION_ENABLED=false`

**Shrink database:** After safe shutdown: `sqlite3 data/ledger.db "VACUUM;"`

## Build Release

```powershell
.\.venv\Scripts\python.exe scripts/build_local_release.py --output release/latencyscalp-local.zip
```

Runs tests, production build, and E2E tests before packaging. Includes Python source and built UI (no Node.js needed to run).

## Alerts

The supervisor checks the engine's alerts every 10 seconds and sends each new problem, and its **Resolved** message, to every channel you set up. It runs even when the dashboard page is closed. Home shows which channels deliver (`Alerts: Telegram · Pending: 0`).

### Telegram

1. In Telegram, message **@BotFather**, send `/newbot` and copy the bot token (`123456789:AA…`).
2. Open your new bot and press **Start** (or send it any message).
3. **Setup → Connections → Telegram alerts**: paste the token and click **Find my chat**. It reads who messaged the bot and fills in the chat ID; if several chats did (you and a group), pick one. It saves nothing and does not mark the bot's messages as read.
4. **Save connection** (asks for your password again), then **Test saved connection**: a test message should arrive.

No restart is needed; saved connections are read on every delivery pass.

**What you receive:**
- 🔴 **Urgent** alerts make your phone sound. 🟠 Warnings, ℹ️ info and ✅ **Resolved** messages arrive silently.
- Each message names the problem, what to do, and its code. A message delivered more than 2 minutes late says when it was raised (`Raised 3 h ago`).
- A problem that is raised and clears before any message is delivered is not sent at all. One that could not be delivered for 6 hours is dropped if it has cleared since, or sent dated if it is still active.

**When it does not arrive:** **Setup → Alerts** shows Telegram's own reason, for example `Telegram: Bad Request: chat not found`.
- *Chat not found*: the chat ID is wrong, or nobody pressed Start in that chat. Use **Find my chat** again.
- *Bot was blocked by the user*: unblock the bot in Telegram.
- *Unauthorized / Not Found*: the token is wrong or was revoked in @BotFather; paste the current one.
- *Webhook set*: **Find my chat** cannot read a bot that has a webhook; remove it (`deleteWebhook`) or enter the chat ID yourself.

For these, Telegram is paused until you save a different token or chat ID, so other channels are not held up and Telegram is not retried every 10 seconds. When Telegram rate-limits, the bot waits as long as Telegram asks. Other failures are retried, and a message is never sent twice to a channel that already received it.

**ntfy:** save the topic URL (HTTPS, optional access token) in **Setup → Connections**; urgent alerts use priority 5. Test it the same way.

**Webhook:** set `ALERT_WEBHOOK_URL` (HTTPS) and optional `ALERT_WEBHOOK_TOKEN` in `.env`, then restart the supervisor. Each event is POSTed as JSON with an `Idempotency-Key` header.

**Alert Rules:** Setup → Alerts configures per-alert timing (immediate, or hold 1/5/15/60min) and muting. Recommended: warnings after 5min, info after 15min.

**Severities:**
- **Urgent:** Money/positions at risk
- **Warning:** Trading degraded
- **Info:** Operational notices

Alerts persist in `data/critical-alerts.json`. Muting stops messages but shows in dashboard.
