# Local trading dashboard

A React + TypeScript dashboard with a separate Python aiohttp service.
It monitors the ledger, stores local configuration and credentials, and proxies authenticated
operator requests to an independent local supervisor. Operations supports explicit engine
start, pause/resume, safe shutdown and emergency exit. See [deployment and operations](OPERATIONS.md)
for the milestone 3 release workflow, command guarantees, backups and milestone 4 analytics.
Settings' pause/resume go through the supervisor's command queue, like Operations, with
inline results. Active positions offers individual Exit requests with confirmation and
position identity checks. Use `scripts/start-local.ps1` to start the dashboard and supervisor;
its first run asks in the terminal for the admin username and password. The engine runs
in paper trading (`shadow`) or live mode.
Ledger access remains read-only; no schema migration is performed.

## Run with your ledger

From the repository root (Node.js 22+ and the project's Python environment):

```powershell
npm ci --prefix dashboard
npm run build --prefix dashboard
.\.venv\Scripts\python.exe -m src.dashboard
```

Create the admin account once with `.\.venv\Scripts\python.exe -m src.dashboard.admin setup`
(the launcher does this on first run), then open http://127.0.0.1:8080 and sign in.
`admin reset` replaces a forgotten password and `admin status` names the account.
Only a scrypt hash of the password is stored, in the OS credential store.
A session is an HttpOnly, same-site cookie plus a session key that the page stores in this
origin's local storage and sends as the `X-Dashboard-Key` header (or, for the WebSocket,
as a `key.` subprotocol). Browsers send cookies to every port on 127.0.0.1, so another
local web app could receive the cookie, but it cannot read this origin's storage; neither
half works alone. A session lasts until sign-out or a password change and never times
out; it survives restarts because `data/dashboard-sessions.json` keeps SHA-256 digests of
the cookie and key (never the values themselves). A live start, an emergency exit and saving or removing a
connection answer `428` until the password is re-entered at `POST /api/session/confirm`;
one confirmation covers one action within 60 seconds. `POST /api/account/password`
changes the password and ends every session. The password and exchange credentials are
never stored in the browser.

The server reads `LEDGER_DATABASE_URL`, `SHADOW_LEDGER_DATABASE_URL` and `CONTROL_PLANE_PORT` from `.env`.
The dashboard calls the engine's `shadow` mode **Paper trading**: orders fill on a paper exchange
against live books, positions are held and exited, and nothing reaches an exchange. The engine,
ledger records, API and command history keep the value `shadow`.
Every view reads the ledger the engine writes, as the engine reports it: paper trading
keeps its fills and positions in the shadow ledger, everything else in the live one. With the
engine offline, the last supervised run's mode decides. The operating bar shows which ledger
is shown ("Paper ledger" or "Live ledger").
It opens SQLite with `mode=ro` and `query_only=ON` in a separate thread.
Missing databases remain missing; the UI reports that the ledger is unavailable.
The bot's existing control plane provides current health and optional position marks.
Stop the bot and history stays readable; quotes and engine health become unavailable.
The updated trading engine must be running for the new position marks and future
exit-accounting enrichment. Do not restart a trading engine with unresolved exposure
just to enable the dashboard; use its normal shutdown/recovery procedure.

Only localhost requests are accepted. Remote hosting and multi-user access are not
part of this release. Use one ledger per account/environment. Mode filters offer all,
live, paper trading, replay and unknown. Records without a recognised mode are labelled
`unknown` and never relabelled as the current mode; bankroll history shows live accounts only.

## Included views

- **Live edge:** every market the strategy evaluated in the last hour (up to 300), from the
  engine's `/status` `live_edges` report (`src/strategy/live_edges.py`). Each evaluation records
  the market's Pinnacle fair value and decision; every status request prices that fair value
  against the current Kalshi book with the bot's own exit-adjusted, fee-adjusted edge, so the gap
  moves between alerts while the fair value changes only on a Pinnacle alert. Rows show fair value,
  bid/ask, spread, gap (fair − ask), net edge, the distance to `MIN_EDGE_THRESHOLD`, Pinnacle price
  age and book age, sorted by net edge. Status: **entry** (clears the minimum on a fresh price and a
  spread within `MAX_BID_ASK_SPREAD`), **near** (within 2¢), **far**, **spread too wide**, **stale
  price** (older than the entry age limit) or **no quote**. It shows what the pricing model sees,
  not a promise of an order: entries also need verification, contract rules, liquidity, sizing and
  risk checks. Read-only, with sport, search and "entry and near only" filters. The dashboard
  forwards only the listed fields, at most 300 rows; an engine without the report shows a notice.
- **Opportunities:** paginated, filterable signal and captured-evaluation records.
  Inspect the eight-stage progression, decision prices, source-to-receipt age,
  modeled execution value, submission rejection
  reasons, gap/fill timing and explicitly linked orders/fills. Missing timestamps
  remain unrecorded. Capture records without signal IDs stay separate. Exit P&L
  is attributed only through an explicit signal/order link; historical exit
  orders often lack it, so a matching ticker or nearby timestamp is insufficient.
  Signal detail rejects evidence above 5,000 rows rather than silently truncating.
  Signals retain execution-value assumptions in their context. Market matched shows when a
  pending SportsMeld match landed for that alert, or that the mapping was already cached
  before the alert arrived. Evaluations record operating mode and sport, so the mode and
  sport filters include them.
- **Exposure:** Active positions shows available cash with observation times,
  ledger-wide reserved buy principal and open cost, same-game gross
  exposure, pending exits, uncertain orders and missing fresh quotes. Optional
  grouping uses recorded game identity and keeps modes separate. Reserved principal
  excludes fees; available cash already deducts pending buys. New engine telemetry
  distinguishes maker-pending/resting, cancel-pending, partial exits and recent
  liquidity deferrals; offline engine evidence remains unavailable.

Every authenticated page includes a sticky operating bar with mode,
engine state, the age of the last successful engine observation, and saved versus
loaded configuration status. Dashboard connectivity, engine readiness and entry
permission are shown separately. Missing or stale evidence never confirms that
the engine stopped or is trading. An engine observation older than ten seconds
is marked stale; successful dashboard refreshes do not reset that age.

The bar offers Pause and an emergency-exit confirmation with last reported engine
position/order counts and separately labelled ledger open cost. Commands use the
supervisor journal and uncertain requests retry their original ID. Expand Review
readiness on any page for prioritized issues, next actions and links to Settings,
Connections or Operations. Passed checks are collapsed. Configuration mismatches
show both revisions; a setting-by-setting historical diff is not available.
Saving settings does not pause an already running strategy. The live latency gate
applies to full-production live Resume, not paper trading, a tiny-stage live run or an automatic trading halt.

- Overview: today's persisted net accounting (UTC day, all modes in this ledger),
  remaining position cost, estimated unrealized P&L with valuation coverage,
  recent exit results and engine/feed health.
- Active positions: held contracts, entry average, fresh bid, recorded target,
  oldest remaining lot age, and pending exits. Entry targets are recorded targets,
  not a claim that the current signal remains valid.
- Orders: paginated recorded orders with limit, requested and filled quantities,
  fees, raw exchange/ledger status, operating mode and record details.
- Trade history: one row per **executed sell fill**, including partial exits.
  Rows distinguish partial exits, fully closed positions, and older exits whose
  closure state is unknown. An accepted order is not a completed trade.
- Removing orders or trades only hides them from these two lists (selected rows or all
  recorded so far; new records still appear). The hidden IDs are kept in the operator
  journal (`hidden_records` in `data/operator.db`); the trading ledger is never written, so
  reconciliation, positions, P&L, Analytics and loss limits are unaffected. **Show hidden**
  lists them, dimmed, with **Restore selected** and **Restore all**. API:
  `POST /api/records/{orders|trades}/{hide|restore}` with `{"ids": [...]}` or `{"all": true}`;
  `GET /api/orders` and `/api/trades` accept `hidden=show`. Hiding is reversible, so it does
  not ask for the password again; it is recorded in audit history.
- Live updates: a full snapshot every two seconds over an authenticated WebSocket.
  Sequence checks avoid duplicate application; reconnect receives authoritative state.
  The UI flags delayed delivery. History pages refresh independently with current filters.

Money is sent as decimal strings; the browser rounds only for display. Exit
records capture proportional cost and entry fees, actual exit fees, net P&L and
closure state in the same ledger transaction as the fill. Records missing those
fields show unavailable accounting. No retrospective P&L is fabricated.
Today's accounting can differ from the sum of today's exit rows because entry fees
are charged when incurred, including fees on positions that remain open.

Unrealized estimates use a fresh executable bid, remaining cost basis, remaining
entry fees, and estimated exit fees. Missing cost/fee/quote information yields
`unavailable`, never a zero or assumed mark. Displayed estimates do not guarantee
full liquidation at the shown bid. Overview statistics include all modes in the ledger;
the mode filter applies to the selected position/order/trade list.

## Development and checks

```powershell
# In separate terminals:
.\.venv\Scripts\python.exe -m src.dashboard
npm run dev --prefix dashboard

# Frontend typecheck and production build:
npm run build --prefix dashboard

# Rendered UI workflow regressions (mocked APIs; no exchange requests):
npm test --prefix dashboard

# Real Chromium recovery workflows (after the production build):
npx --prefix dashboard playwright install chromium
npm run test:e2e --prefix dashboard

# Offline API, read-model and accounting tests:
.\.venv\Scripts\python.exe -m pytest -q tests/dashboard/test_queries.py::TestDashboard
```

The Vite development server proxies `/api` to localhost:8080. Production serves
only compiled files under `dashboard/dist`. Build artifacts and node_modules are ignored;
package-lock.json is committed for reproducible installation.

Read APIs: `GET /api/snapshot`, `GET /api/orders`, `GET /api/trades`,
`GET /api/stream` (WebSocket). History accepts `limit` (1–100), `offset`,
`search` (literal ticker substring) and `mode`.
Session endpoints:

| Endpoint | Purpose |
| --- | --- |
| `POST /api/session` | Sign in with `{ "username": "...", "password": "..." }`. Sets an HttpOnly session cookie and returns a session key, sent afterwards as `X-Dashboard-Key`. `401` for wrong credentials, `429` after 10 failures a minute, `503` when no admin account exists yet. |
| `DELETE /api/session` | Sign out; ends the session and its WebSocket connections. |
| `POST /api/session/confirm` | Re-enter `{ "password": "..." }` before a request that answered `428`; `403` for a wrong password. |
| `POST /api/account/password` | `{ "current_password": "...", "new_password": "..." }`; ends every session. |

The browser's `apiFetch` helper sends the session key and, on a `428`, asks for the
password and retries the request once. The internal `CONTROL_PLANE_TOKEN` is not a
dashboard login credential.


## Milestone 2: local operation

Connections and Settings are available after login with the admin account (see above):
two-part sessions that last until sign-out, logout and a delay on failed logins. The correct
password always works, so password rules (12+ characters) and the scrypt cost are what
stop guessing.
Both the dashboard and engine must use the same CONTROL_PLANE_TOKEN and port. The engine
must have CONTROL_PLANE_ENABLED=true. An offline engine does not prevent configuration
or history access. Engine start/stop and process supervision are provided by milestone 3.

- **Connections:** save Pinnodds, SportsMeld, Betfair Odds and Kalshi
  credentials. Connections live trading needs are marked and
  listed first. Saved values never return from the server to the browser. Entered values
  remain in page memory after saving until navigation or refresh; testing uses the saved
  copy, so save edits before testing. The dashboard uses Windows Credential
  Manager, macOS Keychain, or Secret Service via keyring; unsupported/plaintext backends fail
  closed. The Kalshi connection accepts an uploaded PEM file, a pasted PEM private key,
  or an existing local file path. Imported unencrypted RSA (2048+ bits) or Ed25519 keys are validated,
  saved under `data/private-keys` with restricted permissions and linked automatically.
  Only the API key ID and local key-file reference go into keyring; private-key contents
  are never returned to the browser or recorded in settings or audit history.
  Dedicated routing is optional: provide both a subaccount number (1–63) and an order
  group ID to use that pair. If either is missing, the engine uses primary account 0
  without a group. Saving credentials verifies a complete configured pair; it does not
  auto-select a dedicated account when settings are blank. Verification failures retain
  the explicit pair so startup checks can reject it rather than switch accounts.
  Primary mode skips exchange order-group checks/triggers but retains entry blocking,
  risk limits, reconciliation, and explicit cancellation of the selected account's orders.
  Production uses `KALSHI_SUBACCOUNT` / `KALSHI_ORDER_GROUP_ID`. Settings shows the minimum net edge as a
  percentage (5 = 5%) and stores it as a fraction (`MIN_EDGE_THRESHOLD=0.05`).
  Group verification supports exchange shard zero, matching the engine's controls.
- **Tests:** bounded, explicitly requested provider requests; they never place an order.
  Kalshi reads balance, Pinnodds reads live markets and `/panel/api/me` SSE entitlement,
  SportsMeld checks a sample fixture pair through the always-authenticated `/api/match-events`,
  and Betfair reads account entitlement (https://betfair-odds.com/docs). A successful test
  does not guarantee healthy live feeds. Tests use standard provider origins, not custom
  endpoints, and may consume API quota. Redirects carrying credentials are disabled.
  Pinnodds reports SSE as available, unavailable, or unknown when account metadata cannot
  be verified. It never opens a competing SSE stream (a second connection evicts the engine).
  SportsMeld HTTP 401 means invalid/expired token; 403 means inactive plan or missing
  event-matching permission, which must be resolved with SportsMeld.
- **Sports and settings:** sports to monitor, entry edge, position size, total/event/sport exposure, daily loss,
  exit hold/stop limits and Betfair/REST verification settings are validated and saved atomically in
  data/dashboard-settings.json. Concurrent edits from another session are rejected by
  revision checks. This file contains settings and opaque credential references, not keys.
  Saved overrides take precedence over .env on the next engine startup. Other configuration
  stays in .env; operating mode and trading-account selection are not changed by this UI.
  `.env.example` lists only credentials and the settings you are expected to choose;
  anything unset in both `.env` and Settings uses its built-in default from `config.py`.
- **Apply behavior:** all settings and credential changes require an explicit engine restart.
  The page distinguishes saved from loaded revisions. Saving does not mutate the running
  strategy or its existing exits. Finish open exposure before changing accounts or exit
  settings and restarting: recovered positions otherwise use the new exit settings.
  When a dashboard revision exists, the engine starts with entries paused, reconciles,
  and requires an explicit Resume. Existing configuration validation still runs, including
  live-mode secret-provider, account and risk requirements.
- **Pause/resume:** Pause discards queued buys and keeps exits/reconciliation running.
  Already accepted orders can still fill. Resume requires the loaded revision to match,
  current feed/book/reconciliation readiness, and no execution-quality suspension.
  It never overrides an exit-only halt. The UI reports the engine's actual response.

New APIs (authenticated and same-origin): GET/PUT /api/settings,
PUT/DELETE /api/connections/{name}, POST /api/connections/{name}/test,
POST /api/control/pause and POST /api/control/resume. Operations submits durable
`POST /api/commands` requests to the supervisor; the control routes submit the same
commands and wait up to 15 seconds for the result. Individual exits use
`POST /api/positions/exit`, which goes to the engine directly.
`PUT /api/settings` takes `values` (only the changed settings) and `reset` (names
to remove so they follow the environment again). A saved value that no longer
validates is reported in `invalid_overrides`; the engine refuses to start until it
is replaced or reset.
Credentials inherited from existing environment/file
configuration are labelled as having no dashboard override, not as missing from the engine.

Configuration and operator regression tests:

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests/dashboard/test_product.py::TestDashboardProduct tests/dashboard/test_queries.py::TestDashboard tests/strategy/test_hard_risk.py::TestProductionControls
```

## Milestones 3 and 4

Settings shows a draft change summary, units/descriptions, saved and actual loaded
values, per-override environment resets, and a controlled restart checklist with
positions, orders and uncertain submissions. The settings file atomically keeps
the last 100 configuration saves with the revision change; credential material,
account identifiers and paths are excluded from this history. External edits to
the environment are not revision-history events. Without loaded-setting evidence
from the engine, values show as unavailable rather than assuming the saved revision.

Incidents samples engine status every five seconds while the dashboard **service**
is running, even without a browser connected. It records state transitions in the
operator journal (10,000 retained; latest 200 displayed), separates venue feeds,
books and shared engine conditions, and distinguishes acknowledgement from completed
commands. Timestamps are observation times; downtime, short events between samples,
and unproven causal relationships are not reconstructed. `/api/incidents` and
`/api/diagnostics` require the normal authenticated local session. The diagnostic
JSON includes structured incident logs, safe configuration/revision history, loaded
settings when reachable, and supervised command states; raw engine logs, free-text
provider/command errors, credentials, account identifiers, balances and file paths
are intentionally excluded. This is an evidence bundle, not a full log archive.

Kalshi bankroll history shows cash, holdings value and their
sum for the live account. The engine persists account balances in
its existing reconciliation records; no dashboard tab or external scheduled job
is required. The graph selects the latest reported account timestamp per UTC day
over the last 90 days. Today's point changes with reconciliation; missing days
remain gaps.
An offline engine cannot obtain new daily balances. Balance changes include
funding and valuation changes and must not be read as trading P&L.

The **Kalshi equity** curve plots that daily equity (cash plus Kalshi's holdings value, so
unrealized P&L is included), scaled to its range, with missing days left as breaks. Between two
observations Kalshi cash moves only through fills (buys, sales, fees and settlements, which are
booked as fills) and transfers, so the dashboard subtracts the cash the ledger's fills moved in
that interval; a remainder of at least $1 and 0.5% of equity is marked with a triangle (up:
deposit, down: withdrawal) and listed under **Cash transfers**. Trading on the same account
outside this bot also appears there. Fills are dated by when the ledger recorded them, so a fill
right at an observation can shift a small amount between days; the threshold keeps that from
looking like a transfer.

In paper trading the panel is **Paper equity** instead: the engine's paper starting balance
(`MAX_TOTAL_EXPOSURE`, reported while it runs) plus the paper ledger's cumulative realized P&L at
the end of each accounting day, and a final "Now" point adding unrealized P&L on open positions at
fresh bids (left out while any position lacks one). Without a running engine the curve shows
realized P&L from zero. The funded account's balances are never shown as paper equity.

**Pipeline health** on Home has one card per stage in data-flow order (Pinnodds odds stream →
matching and pricing → Kalshi order books → orders), each with rate, errors and latency (RED), a
status (healthy, degraded, down, idle) and a note on what is wrong. Rates are per minute from
counters the engine samples on each status read, so they show "Measuring…" for the first ten
seconds; errors count the last minute. Latency is the age of the last Pinnodds message, the
alert-to-decision p95, Kalshi's message wait p95 and order acknowledgement p95. The engine state,
readiness and ledger availability sit in its header; it replaces the earlier engine-health card.

Overview has a separate performance mode selector covering its P&L cards, recent
exit chart and holdings. Realized exit P&L sums recorded exit accounting over all
history for that mode, with accounted/total fill coverage; partial exits count.
Daily ledger P&L is the stored UTC-day aggregate. The ledger has no daily mode
breakdown, so this card is unavailable for a single-mode selection. Missing
accounting is never treated as zero. Open-position estimates use fresh bids and
fees, show fresh-quote and valuation coverage, and require the engine mode to
match the recorded holding. Account equity uses Kalshi cash plus marked holdings
from reconciliation, with its account timestamp and live mode;
it includes the whole account and is never replaced by a paper sizing bankroll.

Home shows process status and the engine controls; Setup → Activity log shows durable command history and a paginated operator audit.
It starts the engine in paper trading or live mode. A live start without a valid measured
latency baseline runs at the `tiny_production` stage to collect one; Resume for full
production needs the baseline. Live starts and emergency exits ask for the password again.
Command and audit history each have **Remove selected** and **Remove all**, through
`POST /api/history/{commands|audit}/remove` with `{"ids": [...]}` or `{"all": true}`.
Incidents offers the same for **Current effect** (`incident-effects`, ids are
`[venue, code]` pairs) and **Recorded transitions** (`incidents`). Ongoing effects, observed
in the last 15 seconds, cannot be selected and are kept by **Remove all stale**; only
effects marked STALE are removed, so they do not come back on the next check. Removal
asks for the password again and cannot be undone. Queued or running commands are never
removed, a removed command ID cannot be submitted again, and the removal is itself recorded
in audit history.
Analytics provides UTC date, sport and operating-mode filters, recorded exit-fill performance
(including by Pinnacle price age), skipped-entry reasons, CSV export, execution timing percentiles, competition (who traded the target ask before us)
and captured verification outcomes. Missing historical
accounting or timing stays unavailable. See [OPERATIONS.md](OPERATIONS.md) for scope and limits.
