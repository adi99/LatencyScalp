# Reliability

## Ledger

Every fill is committed to SQLite in one transaction with its order, position, fees, and P&L. After a crash, the bot restores from the ledger and replays any uncommitted fills.

**Keep ledger on local disk**—not network shares or synced folders.

```bash
python scripts/migrate.py        # Backup, then add missing tables (bot stopped)
python scripts/backup_ledger.py  # Backup while bot runs
```

Never delete a ledger to bypass validation. Always keep backups in separate storage.

## Reconciliation

Every 5 seconds in live mode, the bot compares Kalshi's orders, positions, fills, and balance with the ledger. Missing fills are replayed. Divergences block new entries immediately; exits continue.

## One Writer Per Account

One trading process per Kalshi account. A second writer is refused. Run one account on one host with one ledger.

Use `INSTANCE_ROLE=standby` for monitor-only processes.

## Control Plane

With `CONTROL_PLANE_ENABLED`, the engine exposes HTTP endpoints on `127.0.0.1:9090`:

| Endpoint | Method | Purpose |
| --- | --- | --- |
| `/healthz` | GET | Process alive |
| `/readyz` | GET | Ready to trade |
| `/metrics` | GET | Prometheus metrics |
| `/status` | GET | Positions, orders, risk, feeds |
| `/pause` | POST | Stop entries |
| `/resume` | POST | Resume trading |
| `/kill` | POST | Emergency exit-only mode |

Authenticated endpoints need bearer token (`CONTROL_PLANE_TOKEN`).

## Safe Shutdown

Ctrl+C or SIGTERM blocks new entries and reconciles orders. The bot stays running until all positions and uncertain orders are resolved.

**Never force-kill** while shutdown is in progress—it stops exit management and can leave exposure unmanaged.

## Kill Switches

Automatically trigger exit-only mode on:
- Daily loss reached
- Repeated API errors
- Pinnodds disconnected >195s
- Position without exit management
- Fill conflicts

Thresholds in `config.py` (`KILL_SWITCH_*`). The matching pipeline has its own circuit breaker for SportsMeld failures.

## Execution Quality Limits

New entries suspend when rolling execution metrics breach `EXECUTION_QUALITY_*` limits. Exits and reconciliation continue. Resume clears it temporarily.