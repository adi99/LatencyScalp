# Reliability and operations

How the bot protects its records and positions, and how to operate it safely.

## Ledger

Every fill is committed in one SQLite transaction with its order, position, reservations, fees and daily P&L. After a crash the bot restores from the ledger and replays any fill that was never committed, then verifies against Kalshi. Keep the ledger on a local disk, not a network share or synced folder.

```bash
python scripts/migrate.py        # with the bot stopped: backup, then add missing tables
python scripts/backup_ledger.py  # consistent backup while the bot runs
```

Ledgers from older versions are rejected, not converted. Never delete a ledger to get past validation, and never discard the WAL files of a running database. Copy backups to separate storage.

## Reconciliation

In live mode, every `RECONCILIATION_INTERVAL_SECONDS` (5) the bot compares Kalshi's orders, positions, fills, balance and portfolio value with the ledger. Missing fills are replayed. A real divergence or invalid equity blocks new entries at once; exits continue.

## One writer per account

A trading process takes an account-scoped lease in the database; a second writer refuses to start, and a failed renewal blocks entries. Run one trading account on one host with one ledger: separate files or machines cannot coordinate. `INSTANCE_ROLE=standby` gives a monitor-only process.

## Replay

Event capture records feed updates, book and order updates, decisions and the config fingerprint. `replay` plays a capture back through the same code:

```powershell
$env:OPERATING_MODE = "replay"
$env:REPLAY_CAPTURE_SESSION_ID = "capture-session-id"
$env:REPLAY_STRATEGY_FACTORY = "my_replay_bootstrap:build_bot"
python main.py
```

Or standalone, with the order list and a stable digest:

```bash
python scripts/replay_events.py --database-url sqlite+aiosqlite:///./data/ledger.db --session-id SESSION --factory my_replay_bootstrap:build_bot --output replay-result.json
```

## Exchange-side controls

A dedicated Kalshi subaccount (`KALSHI_SUBACCOUNT`) and order group (`KALSHI_ORDER_GROUP_ID`) are optional and used only as a pair. Create the group before live startup and use a subaccount-restricted API key where possible. A triggered or mismatched group puts the process in exit-only mode; investigate and reconcile before restarting, and don't reset the group while the old process runs.

Local limits on open orders, contracts per minute and turnover are rebuilt from the ledger, so a restart does not reset them, and they never block position-reducing sells.

## Control plane

With `CONTROL_PLANE_ENABLED`, the engine listens on `CONTROL_PLANE_HOST:CONTROL_PLANE_PORT`:

| Endpoint | Method | Auth | Meaning |
| --- | --- | --- | --- |
| `/healthz` | GET | none | Process is alive |
| `/readyz` | GET | none | Credentials, feeds, books and reconciliation permit entries |
| `/metrics` | GET | none | Prometheus metrics |
| `/status` | GET | none | Positions, orders, risk use, feeds, mode and alerts |
| `/pause` | POST | bearer token | Stop entries and drop queued ones |
| `/resume` | POST | bearer token | Resume, unless a hard halt is active |
| `/kill` | POST | bearer token | Trigger the order group, cancel resting orders, stay exit-only |

```bash
curl -X POST http://127.0.0.1:9090/kill -H "Authorization: Bearer $CONTROL_PLANE_TOKEN"
```

Alerts (in `/status`, as metrics, and logged as critical) cover reconciliation drift, unmanaged positions, fill conflicts, feed problems, API errors, daily-loss use, latency, unresolved exit exposure, persistence failures and disk space.

## Safe shutdown

Ctrl+C, SIGTERM and a kill-switch trip block new entries and drop unsent buys. Orders are reconciled while the Kalshi streams and exits keep running; if positions or uncertain orders remain, the bot stays exit-only until they are resolved. Repeated `Shutdown incomplete` warnings need attention.

**Do not force-kill the process** because shutdown is slow: that stops fill tracking and exits and can leave exposure unmanaged. If you must intervene, check positions and orders directly on Kalshi.

## Kill switches and circuit breakers

A kill switch blocks entries and shuts the engine down exit-only, as above. It trips on:

- daily loss reached,
- repeated API errors,
- too many unmapped games,
- a high stale-book rate or high mapping latency,
- Pinnodds disconnected or silent beyond `DISCONNECT_GRACE_SECONDS` (195 s for a silent stream by default),
- a position without exit management,
- a fill that disagrees with its order.

Thresholds are in `config.py` (`KILL_SWITCH_*`, `MAX_API_ERRORS`, `MAX_UNMAPPED_EVENTS`). The matching pipeline has its own circuit breaker: repeated failures pause matching, then a limited trial runs. If SportsMeld is down, games wait and nothing trades until matched.

## Execution quality

`/status` reports acknowledgement, fill and cancel latency, slippage, markouts and fee-estimate error. When a rolling `EXECUTION_QUALITY_*` limit is breached, new entries are suspended while exits and reconciliation continue. Resume clears it, and it returns if the breach persists.
