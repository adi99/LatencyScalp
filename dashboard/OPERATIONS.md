# Local operational release

Milestones 3 and 4 add an independent supervisor, durable command history, safe
shutdown and emergency-exit workflows, local packaging, CSV exports and historical
analytics. The trading engine is never started by opening the dashboard.

Home shows the last managed engine's shutdown reason, exit code and stop time.
Expand Error details for a redacted traceback. Startup validation failures and errors
caught by the engine are retained in `data/engine-process.json`, including failures
that occur after the Start command has completed. A process that disappears without
writing its final report is shown as an unreported termination, not a confirmed safe
shutdown.

## Install and launch

The portable ZIP contains Python source, pinned requirements and the built frontend.
It does not contain Python, credentials, private keys, a virtual environment, logs,
trading databases or machine-specific settings. Windows requires Python 3.13 and
access to the standard Python package index during installation. No Node installation
is required to use a built release.

Extract into a dedicated directory, then run:

```powershell
.\scripts\install-local.ps1
.\scripts\start-local.ps1
```

On first run the launcher asks for the dashboard admin username and password and
stores a scrypt hash in the OS credential store under `latencyscalp-local-admin`. It
reuses a configured CONTROL_PLANE_TOKEN or generates one there, never prints it, and
starts the supervisor in the background. Reset a forgotten password with
`python -m src.dashboard.admin reset`.
The dashboard is at http://127.0.0.1:8080. The supervisor is loopback-only on port 9091;
the engine control plane uses 9090. Ports can be changed with SUPERVISOR_PORT and
CONTROL_PLANE_PORT; the dashboard supports --port. Single-user localhost access is
the deployment boundary of this release; there is no public HTTP deployment mode.

On an existing checkout, build the UI with `npm ci --prefix dashboard` followed by
`npm run build --prefix dashboard`. To run services separately, set the same nonempty
CONTROL_PLANE_TOKEN in their environment and run:

```powershell
.\.venv\Scripts\python.exe -m src.dashboard.supervisor
# Another terminal:
.\.venv\Scripts\python.exe -m src.dashboard
```

Closing the dashboard leaves the supervisor and trading engine alive. Stopping the
supervisor also leaves the engine alive. Neither service automatically restarts a
failed trading process. Engine crashes require inspection and an explicit start.

## Operator workflow

1. Configure Connections and Settings. Other advanced engine settings remain in
   `.env` (copy `.env.example` if needed). Credentials never go into the release ZIP.
2. On Home, select paper trading (the engine's `shadow` mode) or live. Paper trading is selected initially. A live start opens a confirmation dialog that names
   every real-money account; only **Start production** sends the request (the supervisor still rejects a
   live start without its `START LIVE` confirmation field, which the dialog supplies).
   All starts use a writer instance with entries paused.
   Existing engine configuration validation, account restrictions and writer leases
   still apply. The selected mode chooses the matching standard REST and WebSocket
   endpoints and deployment stage. Existing production/tiny-production staging and
   configured risk limits are retained when applicable.
3. Inspect startup, feed, orderbook and reconciliation readiness, then Resume.
4. Pause stops new entries while continuing exits and reconciliation.
5. Safe shutdown blocks entries, resolves orders and retains exchange connectivity
   until positions and uncertain submissions are resolved. Normal exit conditions
   remain in effect while draining.
6. Emergency exit & shutdown prioritizes exits at available same-contract bids.
   Position size is still bounded by available depth. It cannot guarantee a fill,
   price, deadline or successful liquidation. It can escalate a running safe shutdown.
   If the supervisor is unreachable but the engine is not, the dashboard sends the
   emergency exit to the engine's control plane directly. That request is audited
   but has no entry in command history; every other command still needs the supervisor.

The engine control endpoints only acknowledge the request. A shutdown command is
completed only after the matching managed process records a clean exit and releases
its OS lock. If connectivity disappears, the UI shows `needs attention`, not closed
positions. An externally started engine can receive controls, but its final shutdown
cannot be certified through the managed process record.

Commands carry UUIDs and explicit requested/running/completed/failed/needs_attention
states in `data/operator.db`. Retrying the same ID with the same command returns its
record; reusing an ID for another action is rejected. On ambiguous network failures,
use Retry with the same ID and inspect the history before another action. Recovery
never blindly repeats an in-flight command. A held engine lock or occupied control
port prevents another supervised start, even when readiness is unavailable.

Audit history identifies the local session, action, time, outcome and saved
configuration revision. It excludes credentials, request bodies and raw provider
responses. The operator database is an operational record, not a tamper-proof log
against an administrator with filesystem access. Audit rows older than 365 days, and
rows beyond the newest 100,000, are pruned. Pause and resume from Settings are
submitted as supervisor commands, so they need the supervisor and share the
one-operation-at-a-time rule with Operations. An emergency exit supersedes any
operation in progress; the superseded command is marked as needing attention.

## Production setup and individual exits

Live Start does not require a latency baseline and always starts paused. Without a valid baseline, a dashboard live start runs at the `tiny_production` stage (`PRODUCTION_ALLOCATION_FRACTION`, 1% by default), whose Resume needs no baseline, so it can collect one.
Full-production Resume still requires the supervisor's latency gate to pass. Operations
shows the reasons when blocked and provides **Capture measured baseline** for a
qualifying live run. The server reads measured engine telemetry,
checks complete execution samples and positive markouts, and saves calibrated
budgets in `data/latency-baseline.json`. A baseline lasts 24 hours and must match
the current settings. Supply continuously refreshed host time-sync
evidence in `data/clock-sync.json`; see [latency setup](../docs/LATENCY.md#dashboard-baseline-workflow).
Shadow starts, tiny-stage live Resume and risk-reducing controls remain available without a baseline.

The Kalshi connection offers Upload, Paste, and Existing file path options.
Upload and Paste accept unencrypted RSA (2048+ bits) or Ed25519 PEM keys, up to 16 KB. Save connection
creates a uniquely named `.pem` under `data/private-keys` and stores its reference with
the API key ID in the OS credential store. Windows permissions restrict the managed
directory to the current account and SYSTEM; POSIX uses 0700 directories and 0600 files.
Failed imports do not replace the active credential reference. Replaced files are retained
because an already running engine may still use them. Include these files in secure backups;
they are excluded from source releases. Saved credentials apply on the next engine restart.

Run `scripts/start-local.ps1` for the dashboard and supervisor.
In Connections, save Pinnodds and SportsMeld credentials, Kalshi **production**,
and Betfair if required. In Settings, choose `keyring` for UI-stored credentials or `file`
for mounted secrets. Optionally set both a dedicated Kalshi subaccount (1–63) and its
existing order group. If either is missing, trading uses primary account 0 without a
group. Reconciliation and emergency cancellation then cover the primary account.
In Operations, select live; it asks for confirmation in a dialog before starting.
The engine starts paused. Startup configuration failures appear in command history;
Resume still requires reconciliation, feeds, books and risk checks to be ready.

Active positions has an Exit button and a confirmation identifying the market, side,
quantity and account mode. It calls the authenticated running engine directly, without
requiring the supervisor. Only this strategy's managed YES holdings are supported.
The engine verifies the process instance and holding identity, deduplicates the request
ID, blocks new queued entries for that holding and asks the existing exit monitor to
sell at available bid depth. Existing pending sells must resolve before further sells.
The request is accepted before fills occur; it does not declare the position closed.
Position removal and accounting follow confirmed fills. The intent remains active for
partial exits during this process and is cleared when closed. After an engine restart,
inspect reconciled positions and explicitly request any remaining manual exit; stale
requests from the prior process are rejected. Exits do not shut down other markets.
Do not restart an engine with unresolved exposure merely to update it.

## Analytics and exports

Analytics reads the existing trading ledger in read-only mode. Dates are inclusive
UTC calendar dates. Select operating mode and sport; a Performance by Pinnacle price age
table groups the same exits, and Skipped entries
counts why entries were not sent; the sport table always separates
modes. Exits and their allocated fees are grouped by **exit fill**, including partial
exits. Positive-fill rate is not a per-trade win rate. Missing cost basis stays missing
and is excluded from known P&L; the accounting coverage is displayed. Daily known exit
P&L is not account equity or the ledger's daily P&L (entry fees can be charged earlier).

**Opportunity funnel** counts market evaluations (one per market per Pinnacle alert, from
event capture) and how many get through each check in pipeline order: market data, net edge,
signal and contract checks, price verification, sizing against liquidity and execution value,
other checks, ranking, and the final check before sending (submission-time `strategy_decisions`).
Each evaluation records one outcome, so a step's survivors are the previous step's minus its
rejections; the edge step is exact (candidates). Selecting a step lists its rejection reasons;
the edge step also lists near misses (edge rejections within 2¢ of the minimum net edge, 20 most
recent, counted up to 1,000). Entry orders sent and filled, and accounted exit fills in profit,
follow in their own units. Rejection reasons not assigned to a step are shown under Other checks.
Without event capture there are no evaluation records and the funnel says so.

**Signal timeline** (Trades → Signals → Inspect evidence) puts one signal on a logarithmic time
axis from Pinnacle's move (Pinnacle's clock, so the first gap includes clock offset) through
alert, decision, order, fill and exit, with Kalshi's best bid and ask drawn as steps, the Pinnacle
fair value, the entry limit and book milestones (edge gone, converged, depth pulled, someone else
traded). The engine persists each change of a tracked signal's best bid/ask as a `book_quote`
latency observation (at most 64 per signal); quotes bypass the bounded timing window and a full
queue drops only quotes, so they never make timing evidence incomplete. Signals recorded before
this have only the receipt and decision books.

**Markouts after entry fills** shows how far the Kalshi midpoint moved in each fill's favour
100 ms, 1 s, 5 s and 30 s after it, in cents per contract: positive after an entry means the
market moved toward the position (the latency edge was real), negative means adverse selection.
It reads the engine's persisted `execution_samples` of kind `markout` (one per fill and horizon,
recorded only while a fresh Kalshi book gives a midpoint) for the selected dates (by record time),
mode and sport. Entry fills are charted by horizon and tabulated by Pinnacle price age and by sport,
with sample counts, medians, adverse share and the mean after the entry fee; exit fills get one
summary line. Each fill counts once per horizon regardless of size. Samples recorded before fills
stored their side, sport and price age are counted as unclassified, not guessed. More than 200,000
matching samples are refused with a note. Midpoint markouts are not realized returns.

CSV contains the matching exit fills with IDs, UTC timestamps, sport, mode, venue, market, quantity,
prices, allocated costs, fees, known P&L, exit reason and partial/full closure status.
Text cells that could execute spreadsheet formulas are escaped. No raw JSON blobs,
account keys or provider payloads are exported. Export and report queries reject more
than 50,000 matching fills; narrow filters rather than accepting silent truncation.

Execution latency uses the existing durable timing reducer, not browser refresh time.
Reports include sample counts and p50/p95/p99. Cross-machine durations include clock
offset; negative/skewed observations are counted separately. Reduction is bounded to
1,000 matching signals and 50,000 evidence events, without cutting a selected signal's
evidence. Narrow filters if a limit is reached. Signal date refers to signal receipt;
the report can include later lifecycle evidence for that signal.

Competition uses the same bounded evidence. It counts signals where a public
Kalshi trade bought the same contract at or below the entry limit before our order was sent
(`competing_trade`), the time from alert receipt to that trade, our fill rate on orders
sent after such a trade versus orders sent with none, a per-sport breakdown, and the 20
most recent competing trades. Orders that were never sent or have incomplete evidence are
left out of the fill comparison, not counted as clear. Timing across process restarts is
shown as unavailable. It is measurement only and never feeds trading decisions.

Verification counts are recorded checks, not distinct trades. They distinguish
provider, stage, verification mode, operating mode, result and reason. Betfair
records include operating mode and sport. REST confirmations record an unknown
source-update time separately from observation evidence. No modes or outcomes are
reconstructed from assumptions. EVENT_CAPTURE_ENABLED must
be enabled for future persisted verification checks. Empty history is shown as
unavailable, never evidence that every check passed.

## Backup and restore

Retain `data/ledger.db` (or your configured ledger), `data/operator.db`,
`data/dashboard-settings.json`, `.env` and the private-key files referenced by the
credential store. Use the existing `scripts/backup_ledger.py` SQLite backup utility
for a consistent ledger snapshot, including WAL commits. Credentials in the OS store
require the OS's own secure backup process; they are deliberately excluded from ZIPs
and CSVs. Dashboard settings contain opaque keyring references, not the credentials.

For a coordinated restore, first request safe shutdown and confirm completion.
Close the dashboard and supervisor. Preserve a copy of the current files before
replacing them with the same backup generation. Never copy only a live SQLite main
file while ignoring its WAL. Do not restore engine-process.json or any .lock files.
On another computer, re-enter credentials and local key-file paths through Connections;
copied opaque references alone cannot restore keyring entries. Inspect the restored
mode, ledger/account pairing and pending commands before starting. Start paused,
reconcile the exchange, and only then consider Resume. Never use restore to erase
unresolved exchange exposure or to bypass a single-writer lease.

## Ledger retention

The engine that holds the writer lease trims the ledger about once an hour
(`src/storage/retention.py`). It never touches orders, fills, positions, reservations,
accounting or trade records. What it keeps:

| Data | Kept | Setting (default) |
|---|---|---|
| Reconciliation runs | Every run for the last full UTC days; before that, the last run of each UTC day (the bankroll history's daily point) and every run that recorded a discrepancy | `RECONCILIATION_RETENTION_DAYS` (7) |
| Raw captured events (feed, order and fill traffic used only by replay) | Days | `CAPTURE_RETENTION_DAYS` (14) |
| Analytics captured events (strategy evaluations, price verifications, capture session headers) | Days, covering the 367-day analytics range | `CAPTURE_ANALYTICS_RETENTION_DAYS` (400) |

`LEDGER_RETENTION_ENABLED=false` turns it off, and `LEDGER_RETENTION_INTERVAL_SECONDS` (3600)
sets how often it runs. The first pass after an engine start runs one minute in; on a large
backlog it takes a minute or more. It deletes in small batches on its own
connection and checks the writer lease in every batch, so fills are not held up and a
standby or stale engine deletes nothing. Replaying a session that lost events prints a
warning and reports `capture_trimmed`. Take a backup first if you need older replay data.

SQLite reuses the freed space, so the file stops growing but does not shrink. To
shrink it, request safe shutdown, take a backup, then run
`sqlite3 data/ledger.db "VACUUM;"` while the engine, dashboard and supervisor are stopped.

## Build a release

```powershell
npx --prefix dashboard playwright install chromium
.\.venv\Scripts\python.exe scripts/build_local_release.py --output release/latencyscalp-local.zip
```

The release CLI runs `npm ci`, UI unit tests, the production build and Chromium
recovery tests before packaging. A failed check stops the release. CI runs the
same checks on pushes and pull requests, with browser traces retained on failure.
The browser suite mocks APIs and WebSockets; it never submits exchange orders.
The builder uses an explicit source/asset allowlist, rejects symlinks and emits a
SHA-256 sidecar. It refuses to overwrite an existing ZIP. Keep the release separate
from account backups. The package is local deployment tooling, not a signed installer.
# Recovery release gate and external alerts

Run `python scripts/recovery_drills.py` from the source checkout. CI and the local
release CLI require this suite to pass with no skipped tests. Its JUnit report is
written to `.pytest-tmp/recovery-drills.xml` (CI uploads `recovery-drills.xml`).
The suite exercises ambiguous order responses, hard process death during fill
commits, cancel/fill races, reconciliation,
disk-full transaction boundaries, feed-disconnect safeguards, independent exits,
process failure diagnostics, and a real SQLite WAL backup/restore. Assertions
cover order identity, fill deduplication, exposure, fees/cash, and entry blocking.
These are offline fault injections, not evidence of successful recovery from a
physical machine or storage-device failure. Keep exchange sandboxes separate.

Set `ALERT_WEBHOOK_URL` to an HTTPS endpoint and optionally
`ALERT_WEBHOOK_TOKEN` to its bearer token in local `.env`, then restart the
supervisor. It polls engine health without dashboard viewers. Critical and
resolved transitions persist in `data/critical-alerts.json` before sending.
Delivery retries every poll; the receiver must deduplicate the payload `id`
(also `Idempotency-Key`). Redirects are rejected. Payloads contain alert codes
and observation times, not account details or provider error bodies.
Home shows configuration, queued events and delivery errors. No endpoint
is configured by default. Retain the outbox when restoring this installation.

**Telegram and ntfy.** Save a **Telegram alerts** connection (bot token from @BotFather and
the chat ID of a chat that has messaged the bot) or an **ntfy alerts** connection (an HTTPS
topic URL, plus an access token for protected topics) in Setup → Connections; **Test** sends a
real test message. They are stored in the OS credential store like other connections, read by
the supervisor on each delivery pass (no restart), and never loaded into the engine. Each alert
goes to every configured channel; delivery is tracked per channel, so a failing channel is
retried without re-sending to the others. Messages read "🔴 URGENT: Disk space is running out —
What to do: …" with the code; resolutions are sent too. ntfy priority follows severity.

**Setup → Alerts** lists every alert with its severity (urgent: money or positions at risk;
warning: trading degraded; info) and a runbook ("what to do", from
`src/dashboard/alert_catalog.py`), marks active ones, and edits per-alert rules saved in
`data/alert-rules.json` after re-entering the password: send or mute, and send at once or only
after the alert has lasted 1, 5, 15 or 60 minutes. A held alert that clears in time is never sent,
and its resolution is sent only if the alert was. Without rules every alert is sent at once, as
before; **Use recommended timing** holds warnings 5 minutes and info alerts 15. Muting stops
messages only: the alert still shows on Home and in Setup → Alerts. An unreadable rules file
mutes nothing. The alert conditions themselves (latency, loss and disk limits) remain engine
settings. Home's alert notice links to the runbooks.
If the entire host or supervisor is down, it cannot send: an external host-level
watchdog is still required. Configure the OS to restart the supervisor at boot.

Overview explains health, venue books, reconciliation, cash reservations,
uncertain orders and execution suspension. Missing evidence is shown as unknown;
observation time is distinct from the source evidence time. A healthy row does
not bypass per-order freshness, cash/fee, risk or latency checks.
