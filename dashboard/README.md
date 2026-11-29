# Dashboard

React + TypeScript UI with Python aiohttp backend. Reads trading ledger (read-only), stores settings/credentials, and controls the engine via supervisor.

## Quick Start

```powershell
npm ci --prefix dashboard
npm run build --prefix dashboard
.\.venv\Scripts\python.exe -m src.dashboard.admin setup   # First run only
.\.venv\Scripts\python.exe -m src.dashboard
```

Access at http://127.0.0.1:8080. Reset password: `python -m src.dashboard.admin reset`

Use `scripts/start-local.ps1` to start dashboard and supervisor together.

## Behavior

- **Sessions:** One admin account, scrypt-hashed password in OS credential store. Session lasts until sign-out or password change. Sensitive actions require password re-entry.
- **Ledger:** Read-only access. Shadow mode uses `SHADOW_LEDGER_DATABASE_URL`, live uses `LEDGER_DATABASE_URL`.
- **Live Updates:** WebSocket snapshots every 2 seconds. Stale (>10s) data marked as such.
- **Settings:** Saved to `data/dashboard-settings.json` and OS keychain. Override `.env`. Apply on next engine start (which begins paused).
- **Pause:** Discards queued buys, keeps exits/reconciliation running.
- **Resume:** Requires matching settings, ready feeds/books/reconciliation, no execution suspension.

## Views

| View | Purpose |
| --- | --- |
| **Overview** | P&L, equity, controls, latency gate, pipeline health, positions |
| **Active Positions** | Holdings with entry avg, bid, target, age, exits |
| **Live Edge** | Markets evaluated in last hour with current pricing |
| **Orders / History** | Recorded orders and executed fills |
| **Signals** | Timeline from alert → fills → exits |
| **Analytics** | Performance, markouts, funnel, skipped entries, CSV |
| **Setup** | Settings, connections, alerts, match review, activity log |

## Development

```powershell
# Terminal 1: Backend
.\.venv\Scripts\python.exe -m src.dashboard

# Terminal 2: Frontend dev server (proxies /api to :8080)
npm run dev --prefix dashboard
```

**Build & Test:**
```powershell
npm run build --prefix dashboard          # Production build
npm test --prefix dashboard               # Unit tests (mocked APIs)
npm run test:e2e --prefix dashboard       # E2E tests (Playwright/Chromium)
.\.venv\Scripts\python.exe -m pytest -q tests/dashboard
```

## API

All routes require authenticated session:

- **Session:** `POST /api/session`, `DELETE /api/session`, `POST /api/session/confirm`, `POST /api/account/password`
- **Data:** `GET /api/snapshot`, `/api/orders`, `/api/trades`, `/api/stream` (WebSocket), `/api/opportunities`, `/api/analytics`
- **Control:** `POST /api/commands`, `/api/control/pause`, `/api/control/resume`, `/api/positions/exit`
- **Config:** `GET/PUT /api/settings`, `PUT/DELETE /api/connections/{name}`, `POST /api/connections/{name}/test`, `PUT /api/alerts/rules`

See [OPERATIONS.md](OPERATIONS.md) for release packaging, analytics details, and backup procedures.
