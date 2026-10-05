# Local operational release

Milestones 3 and 4 add an independent supervisor, durable command history, safe
shutdown and emergency-exit workflows, local packaging, CSV exports and historical
analytics. The trading engine is never started by opening the dashboard.

Operations shows the last managed engine's shutdown reason, exit code and stop time.
Expand Error details for a redacted traceback. Startup validation failures and errors
caught by the engine are retained in `data/engine-process.json`, including failures
that occur after the Start command has completed. A process that disappears without
writing its final report is shown as an unreported termination, not a confirmed safe
shutdown. Older engine runs cannot retroactively supply a missing traceback.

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

The launcher reuses configured DASHBOARD_TOKEN and CONTROL_PLANE_TOKEN. When absent,
it generates them in the OS credential store under `latencyscalp-local-admin`, prints
the dashboard login token, and starts the supervisor in the background. It never
prints the control token. Do not use PowerShell transcript recording for login tokens.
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
2. Open Operations and select shadow, demo or live. Live start requires the exact
   text `START LIVE`. All starts use a writer instance with entries paused.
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
against an administrator with filesystem access. Old direct pause/resume API routes
remain compatible and are audited. Connections and Settings use these direct engine
controls so pause/resume also work without a supervisor; Operations uses durable commands.

## Production setup and individual exits

Kalshi production and demo each offer Upload, Paste, and Existing file path options.
Upload and Paste accept unencrypted RSA PEM keys (2048+ bits, up to 16 KB). Save connection
creates a uniquely named `.pem` under `data/private-keys` and stores its reference with
the API key ID in the OS credential store. Windows permissions restrict the managed
directory to the current account and SYSTEM; POSIX uses 0700 directories and 0600 files.
Failed imports do not replace the active credential reference. Replaced files are retained
because an already running engine may still use them. Include these files in secure backups;
they are excluded from source releases. Saved credentials apply on the next engine restart.

Run `scripts/start-local.ps1` for the real dashboard and supervisor. `--demo` is an
isolated synthetic preview and can never operate a production account.
In Connections, save Kalshi **production**, Pinnodds and SportsMeld credentials (and
Betfair if required). In Settings, choose `keyring` for UI-stored credentials or `file`
for mounted secrets. Optionally set both a dedicated Kalshi subaccount (1–63) and its
existing order group. If either is missing, trading uses primary account 0 without a
group. Reconciliation and emergency cancellation then cover the primary account.
In Operations, Production is selected initially and requires `START LIVE` confirmation.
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
The updated engine must be loaded to expose this capability; an older engine shows
disabled Exit buttons. Do not restart an engine with unresolved exposure merely to update it.

## Analytics and exports

Analytics reads the existing trading ledger in read-only mode. Dates are inclusive
UTC calendar dates. Select operating mode and sport; the sport table always separates
modes. Exits and their allocated fees are grouped by **exit fill**, including partial
exits. Positive-fill rate is not a per-trade win rate. Missing cost basis stays missing
and is excluded from known P&L; the accounting coverage is displayed. Daily known exit
P&L is not account equity or the ledger's daily P&L (entry fees can be charged earlier).

CSV contains the matching exit fills with IDs, UTC timestamps, sport, mode, quantity,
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

Verification counts are recorded checks, not distinct trades. They distinguish
provider, stage, verification mode, operating mode, result and reason. New Betfair
records include operating mode and sport. New REST confirmations record an unknown
source-update time separately from observation evidence. Legacy records remain unknown;
no modes or outcomes are reconstructed from assumptions. EVENT_CAPTURE_ENABLED must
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

## Build a release

```powershell
npm run build --prefix dashboard
.\.venv\Scripts\python.exe scripts/build_local_release.py --output release/latencyscalp-local.zip
```

The builder uses an explicit source/asset allowlist, rejects symlinks and emits a
SHA-256 sidecar. It refuses to overwrite an existing ZIP. Keep the release separate
from account backups. The package is local deployment tooling, not a signed installer.
