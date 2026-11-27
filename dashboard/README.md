# Local trading dashboard

A React + TypeScript UI served by a Python aiohttp service. It reads the trading ledger read-only, stores settings and credentials, and sends operator commands (start, pause/resume, safe shutdown, emergency exit) to the local supervisor. See [OPERATIONS.md](OPERATIONS.md) for the release package, command guarantees, analytics and backups.

## Run

From the repository root (Node.js 22+ and the project's `.venv`):

```powershell
npm ci --prefix dashboard
npm run build --prefix dashboard
.\.venv\Scripts\python.exe -m src.dashboard.admin setup   # once; start-local.ps1 does this on first run
.\.venv\Scripts\python.exe -m src.dashboard
```

Open http://127.0.0.1:8080 and sign in. `admin reset` replaces a forgotten password; `admin status` names the account. `scripts/start-local.ps1` starts the dashboard and supervisor together.

The service reads `LEDGER_DATABASE_URL`, `SHADOW_LEDGER_DATABASE_URL` and `CONTROL_PLANE_PORT` from `.env`; the dashboard and engine must share `CONTROL_PLANE_TOKEN`. Only localhost requests are accepted.

## How it behaves

- **Sessions.** One admin account; only a scrypt hash of the password is stored, in the OS credential store. A session (HttpOnly cookie plus a key sent as `X-Dashboard-Key`) lasts until sign-out or a password change. A live start, an emergency exit and saving or removing a connection need the password again (`428` until confirmed; one confirmation covers one action within 60 seconds).
- **Ledger.** Paper trading (the engine's `shadow` mode) uses the shadow ledger, everything else the live one; the operating bar says which is shown. The ledger is opened read-only. Missing accounting is shown as unavailable, never as zero.
- **Live updates.** A full snapshot every two seconds over an authenticated WebSocket. An engine observation older than ten seconds is marked stale, and stale evidence never confirms that the engine stopped or is trading.
- **Settings and connections.** Saved in `data/dashboard-settings.json` and the OS keychain; saved values override `.env` and apply on the next engine start, which begins paused and needs **Resume**. Credentials never return to the browser. Connection tests never place orders and may use API quota.
- **Pause** discards queued buys and keeps exits and reconciliation running. **Resume** needs the loaded settings to match, ready feeds, books and reconciliation, and no execution-quality suspension.
- **Hiding records** in Orders and History only hides them from those lists; the ledger, P&L, Analytics and loss limits are unaffected. **Show hidden** restores them.

## Views

| View | Shows |
| --- | --- |
| Overview | P&L, equity, engine controls, latency gate, pipeline health, recent exits, open positions |
| Active positions | Held contracts, entry average, bid, target, lot age, pending exits, cash and exposure |
| Live edge | Markets evaluated in the last hour: fair value against the current book, net edge and status (entry, near, far, spread too wide, stale price, no quote). Read-only; not a promise of an order |
| Orders / Trade history | Recorded orders; one row per executed sell fill, including partial exits |
| Signals | One signal from alert to fills and exits, with a timeline |
| Analytics / Incidents | Performance, markouts, funnel, skipped entries, CSV export; recorded incidents |
| Setup | Settings, Connections, Alerts, Match review, Activity log, Deployment |

## Development and checks

```powershell
# In separate terminals (Vite proxies /api to localhost:8080):
.\.venv\Scripts\python.exe -m src.dashboard
npm run dev --prefix dashboard

npm run build --prefix dashboard          # typecheck and production build
npm test --prefix dashboard               # UI tests with mocked APIs
npx --prefix dashboard playwright install chromium
npm run test:e2e --prefix dashboard       # Chromium workflows, after the build
.\.venv\Scripts\python.exe -m pytest -q tests/dashboard
```

## API

All routes need an authenticated, same-origin session.

| Area | Endpoints |
| --- | --- |
| Session | `POST /api/session` (sign in), `DELETE /api/session` (sign out), `POST /api/session/confirm` (re-enter password), `POST /api/account/password` |
| Read | `GET /api/snapshot`, `/api/orders`, `/api/trades` (`limit`, `offset`, `search`, `mode`, `hidden=show`), `/api/stream` (WebSocket), `/api/opportunities`, `/api/analytics`, `/api/incidents`, `/api/diagnostics`, `/api/exports/trades.csv` |
| Control | `POST /api/commands` (supervisor), `POST /api/control/pause`, `POST /api/control/resume`, `POST /api/positions/exit` (engine) |
| Config | `GET/PUT /api/settings` (`values`, `reset`), `PUT/DELETE /api/connections/{name}`, `POST /api/connections/{name}/test`, `PUT /api/alerts/rules`, `POST/DELETE /api/esports-aliases` |
| History | `POST /api/records/{orders\|trades}/{hide\|restore}`, `POST /api/history/{commands\|audit\|incidents\|incident-effects}/remove` |
