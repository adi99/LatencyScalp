# Local trading dashboard

A React + TypeScript dashboard with a separate Python aiohttp service.
It monitors the ledger, stores local configuration and credentials, and proxies authenticated
operator requests to an independent local supervisor. Operations supports explicit engine
start, pause/resume, safe shutdown and emergency exit. See [deployment and operations](OPERATIONS.md)
for the milestone 3 release workflow, command guarantees, backups and milestone 4 analytics.
Settings' pause/resume go through the supervisor's command queue, like Operations, with
inline results. Active positions offers individual Exit requests with confirmation and
position identity checks. Use `scripts/start-local.ps1` to start the dashboard and supervisor.
Ledger access remains read-only; no schema migration is performed.

## Run with your ledger

From the repository root (Node.js 22+ and the project's Python environment):

```powershell
npm ci --prefix dashboard
npm run build --prefix dashboard
.\.venv\Scripts\python.exe -m src.dashboard
```

Open http://127.0.0.1:8080 and enter the access token printed by the server.
Optionally set `DASHBOARD_TOKEN` in your environment or `.env` to retain the token
across service restarts. This is a dashboard token, not an exchange API key.
A session is an HttpOnly, same-site cookie plus a session key that the page stores in this
origin's local storage and sends as the `X-Dashboard-Key` header (or, for the WebSocket,
as a `key.` subprotocol). Browsers send cookies to every port on 127.0.0.1, so another
local web app could receive the cookie, but it cannot read this origin's storage; neither
half works alone. Sessions last eight hours. The access token and exchange credentials
are never stored in the browser.

The server reads `LEDGER_DATABASE_URL` and `CONTROL_PLANE_PORT` from `.env`.
It opens SQLite with `mode=ro` and `query_only=ON` in a separate thread.
Missing databases remain missing; the UI reports that the ledger is unavailable.
The bot's existing control plane provides current health and optional position marks.
Stop the bot and history stays readable; quotes and engine health become unavailable.
The updated trading engine must be running for the new position marks and future
exit-accounting enrichment. Do not restart a trading engine with unresolved exposure
just to enable the dashboard; use its normal shutdown/recovery procedure.

Only localhost requests are accepted. Remote hosting and multi-user access are not
part of this release. Use one ledger per account/environment; historical records
without a mode are explicitly labelled `unknown`, never relabelled as the current mode.

## Included views

- Overview: today's persisted net accounting (UTC day, all modes in this ledger),
  remaining position cost, estimated unrealized P&L with valuation coverage,
  recent exit results and engine/feed health.
- Active positions: held contracts, entry average, fresh bid, recorded target,
  oldest remaining lot age, and pending exits. Entry targets are recorded targets,
  not a claim that the current signal remains valid.
- Orders: paginated recorded orders with limit, requested and filled quantities,
  fees, raw exchange/ledger status, operating mode, venue and record details.
- Positions, orders and trades carry a venue tag (Kalshi or Polymarket) and can be filtered
  by venue. Polymarket rows show the outcome and game instead of the `PM-` asset ID, and
  search matches those market names.
- Trade history: one row per **executed sell fill**, including partial exits.
  Rows distinguish partial exits, fully closed positions, and older exits whose
  closure state is unknown. An accepted order is not a completed trade.
- Live updates: a full snapshot every two seconds over an authenticated WebSocket.
  Sequence checks avoid duplicate application; reconnect receives authoritative state.
  The UI flags delayed delivery. History pages refresh independently with current filters.

Money is sent as decimal strings; the browser rounds only for display. New exit
records capture proportional cost and entry fees, actual exit fees, net P&L and
closure state in the same ledger transaction as the fill. Older records without
those fields show unavailable accounting. No retrospective P&L is fabricated.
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
.\.venv\Scripts\python.exe -m pytest -q tests/test_dashboard.py
```

The Vite development server proxies `/api` to localhost:8080. Production serves
only compiled files under `dashboard/dist`. Build artifacts and node_modules are ignored;
package-lock.json is committed for reproducible installation.

Read APIs: `GET /api/snapshot`, `GET /api/orders`, `GET /api/trades`,
`GET /api/stream` (WebSocket). History accepts `limit` (1–100), `offset`,
`search` (literal ticker or market-name substring), `mode`, and `venue`
(`all`, `kalshi` or `polymarket`).
Session endpoints: `POST /api/session` with `{ "token": "..." }` and
`DELETE /api/session`. Logout invalidates the session and its WebSocket connections.


## Milestone 2: local operation

Connections and Settings are available after login. The original single-operator token
login is retained, with eight-hour two-part sessions (see above), logout and a delay on
failed logins. The correct token always works, so a configured DASHBOARD_TOKEN must be
strong (about 80 bits); weak tokens are refused at startup.
Set a stable DASHBOARD_TOKEN to retain your login credential across dashboard restarts.
Both the dashboard and engine must use the same CONTROL_PLANE_TOKEN and port. The engine
must have CONTROL_PLANE_ENABLED=true. An offline engine does not prevent configuration
or history access. Engine start/stop and process supervision are provided by milestone 3.

- **Connections:** save Pinnodds, SportsMeld, Betfair Odds, separate Kalshi demo/production,
  and Polymarket credentials. Connections the chosen trading venues need are marked and
  listed first. Saved values never return from the server to the browser. Entered values
  remain in page memory after saving until navigation or refresh; testing uses the saved
  copy, so save edits before testing. The dashboard uses Windows Credential
  Manager, macOS Keychain, or Secret Service via keyring; unsupported/plaintext backends fail
  closed. Both Kalshi connections accept an uploaded PEM file, a pasted PEM private key,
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
  Production uses `KALSHI_SUBACCOUNT` / `KALSHI_ORDER_GROUP_ID`. Demo always uses the
  primary account (0) without an order group; production routing is never applied to it.
  Older saved demo routing values are ignored. Settings shows the minimum net edge as a
  percentage (5 = 5%) and stores it as a fraction (`MIN_EDGE_THRESHOLD=0.05`).
  Group verification supports exchange shard zero, matching the engine's controls.
  Polymarket offers two cards, and either key is enough: **Polymarket session key**
  (recommended; needs the Deposit Wallet address it was authorized for) and **Polymarket
  private key** (the wallet's own key, with an optional wallet address for legacy Proxy or
  Safe wallets and optional CLOB API key, secret and passphrase). Keys and API credentials
  go to the OS credential store; the wallet address is saved as a plain setting. See
  [docs/POLYMARKET.md](../docs/POLYMARKET.md#signing-keys).
- **Tests:** bounded, explicitly requested provider requests; they never place an order.
  Kalshi reads balance, Polymarket checks region access (geoblock), authenticates the wallet,
  reads its pUSD balance and reports close-only mode, Pinnodds reads live markets and `/panel/api/me` SSE entitlement,
  SportsMeld checks a sample fixture pair through the always-authenticated `/api/match-events`,
  and Betfair reads account entitlement (https://betfair-odds.com/docs). A successful test
  does not guarantee healthy live feeds. Tests use standard provider origins, not custom
  endpoints, and may consume API quota. Redirects carrying credentials are disabled.
  Pinnodds reports SSE as available, unavailable, or unknown when account metadata cannot
  be verified. It never opens a competing SSE stream (a second connection evicts the engine).
  SportsMeld HTTP 401 means invalid/expired token; 403 means inactive plan or missing
  event-matching permission, which must be resolved with SportsMeld.
- **Sports and settings:** trading venues (Kalshi, Polymarket or both, with the connections each
  needs), Polymarket options (lag observer, fill confirmation, maker exits, minimum 24-hour
  volume, entry cut-off after game start), entry edge, position size, total/event/sport exposure, daily loss,
  exit hold/stop limits and Betfair/REST verification settings are validated and saved atomically in
  data/dashboard-settings.json. Concurrent edits from another session are rejected by
  revision checks. This file contains settings and opaque credential references, not keys.
  Saved overrides take precedence over .env on the next engine startup. Other configuration
  stays in .env; operating mode and trading-account selection are not changed by this UI.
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
.\.venv\Scripts\python.exe -m pytest -q tests/test_dashboard_product.py tests/test_dashboard.py tests/test_production_controls.py
```

## Milestones 3 and 4

Operations shows process status, durable command history and a paginated operator audit.
Analytics provides UTC date, sport, operating-mode and venue filters, recorded exit-fill performance
(including by venue and by Pinnacle price age), skipped-entry reasons, CSV export, execution timing percentiles, competition (who traded the target ask before us)
and captured verification outcomes. Missing historical
accounting or timing stays unavailable. See [OPERATIONS.md](OPERATIONS.md) for scope and limits.
