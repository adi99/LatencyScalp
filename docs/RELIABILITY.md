# Reliability and operations

Ledger durability, reconciliation, writer fencing, replay, exchange risk controls, the control plane, shutdown and kill switches.

## Kalshi feed integrity

Subscriptions are confirmed only by replies to the bot's own requests; requests are batched (up to 100 markets) and checked against a 5-second deadline, and the subscription list is re-read every 60 seconds when idle. A rejected, missing or malformed reply stops book updates and makes the bot reconnect and resubscribe, rather than guess which changes took effect.

A malformed price, size, side or sequence number invalidates that book and requests a fresh snapshot. Snapshots are validated in full before replacing a book; a delta that removes more than the available depth is rejected. A book is unavailable to trading until a valid snapshot arrives. A snapshot request that fails or gets no answer within 2 seconds is retried; after three tries the stream reconnects, which resends every book.

Immediate-or-cancel sells carry `reduce_only`, so Kalshi caps them at the held position even if local state is stale. Resting maker exits cannot use it and rely on local reservations.

All Kalshi writes share one token bucket in priority order: exits, cancels and the order-group trigger first, then entries. Entries cannot spend the last 20 write tokens, and an entry passed over eight times is served next.

## Startup

Startup connects to Kalshi and builds the market index before opening the Pinnodds feed. It subscribes to order and fill updates, reconciles exchange state, restores exit monitoring, and starts the background tasks. `OPERATING_MODE=live` is the only switch that allows real orders, and it also requires the control plane and risk validation.

## Durable transactional ledger

Every fill is committed in one database transaction together with its order state, position cost lots, reservations, daily P&L and fees, the trade record and pending follow-up work. After a crash the executor restores from the database and replays any fill that was never committed. There is no in-memory or JSON fallback; startup discards local caches, restores from SQL and verifies against Kalshi.

New databases get the current schema; existing ones are validated. With the bot stopped, `python scripts/migrate.py` makes an integrity-checked backup in `data/backups/` and adds missing tables. Ledgers from older versions are rejected unchanged, not converted. Do not delete a ledger to get past validation.

SQLite is used in every mode, with no database server:

```env
LEDGER_DATABASE_URL=sqlite+aiosqlite:///./data/ledger.db
```

Both Compose files mount `./data` at `/app/data`. The ledger uses WAL journaling and `synchronous=FULL`. Keep it on a local disk, not a network share or synced folder.

`python scripts/backup_ledger.py` makes a consistent, integrity-checked backup while the bot runs and never overwrites an existing one. Copy backups to separate storage. Keep the whole data directory across container replacements, and never discard WAL files of a running database.

## Continuous reconciliation

In live mode, reconciliation runs every `RECONCILIATION_INTERVAL_SECONDS` (5). Each cycle waits for Kalshi's user data to catch up, then compares open orders, positions, recent fills, reservations, balance and portfolio value with the ledger. Missing fills with a known order are replayed. Lag is recorded separately from real drift; a position, order or fill divergence or invalid account equity blocks new entries immediately, while exits continue. Every cycle and discrepancy is stored for review.

Between balance reads, spending capacity follows actual costs, proceeds and fees, with pending buys reserved. Settlement payouts are not credited until the next balance read confirms them. The fee budget reserves estimated entry fees for unfilled parts of pending buys; exits are never blocked by it. Drawdown and the consecutive-loss count use net results after fees and are committed with fills, so a failed commit or duplicate fill cannot count a loss twice.

## Single writer and replay

A writer must take an account-scoped database lease before connecting. The lease's fencing token is carried by every persisted decision and captured event, and stale-token writes are rejected. A second writer refuses to start while the first is healthy, and a failed renewal blocks entries at once. Run one trading account on one host with one SQLite file; separate files or hosts cannot coordinate. `INSTANCE_ROLE=standby` gives a read-only process that monitors positions, orders and balance but cannot write, resume or trade.

Event capture stores normalized Pinnodds updates, Kalshi book and order/fill updates, strategy inputs and rejection reasons, clocks, a secret-free config fingerprint and the Git commit. `shadow` runs live feeds against a paper exchange ([STRATEGY.md](STRATEGY.md#shadow-paper-trading)). `replay` plays a capture in order on a simulated clock through the same callbacks:

```powershell
$env:OPERATING_MODE = "replay"
$env:REPLAY_CAPTURE_SESSION_ID = "capture-session-id"
$env:REPLAY_STRATEGY_FACTORY = "my_replay_bootstrap:build_bot"
python main.py
```

The factory (`package.module:function`) receives `clock=` and returns a bot-like object or an event-handler mapping. The standalone runner also outputs the order list and a stable digest:

```bash
python scripts/replay_events.py --database-url sqlite+aiosqlite:///./data/ledger.db --session-id SESSION --factory my_replay_bootstrap:build_bot --output replay-result.json
```

## Exchange-native risk controls

A dedicated Kalshi subaccount (`KALSHI_SUBACCOUNT`, 1–63) and order group (`KALSHI_ORDER_GROUP_ID`) are optional and used only as a pair; otherwise orders go to primary account 0 without a group, and local limits, reconciliation and cancellation still apply. With a group, startup checks that it is enabled and that its rolling 15-second contract limit matches `KALSHI_ORDER_GROUP_CONTRACT_LIMIT`, and reconciliation keeps polling it. A triggered or mismatched group puts the process in exit-only mode for good.

Create the group in the subaccount before live startup and use a subaccount-restricted API key where possible. Do not reset a triggered group while the old process is running: investigate, reconcile, then restart deliberately.

The local hard-risk gate also limits open-order notional and count, contracts per minute and rolling turnover. These are rebuilt from the ledger on restart, so restarting does not reset them, and they never block position-reducing sells.

## Control plane and observability

Pinnodds `/health` evidence is `unknown`, `healthy`, `degraded` or `expired` (after `PINNODDS_HEALTH_EVIDENCE_TTL_SECONDS`, 30 by default). Only healthy evidence allows new buys. Failed requests and an exhausted REST budget never renew it; exits and reconciliation continue regardless. The Stream plan's sparse health checks cannot keep the default 30-second evidence current, so entries pause between checks; raising the TTL accepts longer periods without verified health.

When enabled, the control plane listens on `CONTROL_PLANE_HOST:CONTROL_PLANE_PORT`:

| Endpoint | Method | Authentication | Meaning |
| --- | --- | --- | --- |
| `/healthz` | GET | none | Process is alive |
| `/readyz` | GET | none | Credentials, feeds, books and reconciliation permit entries |
| `/metrics` | GET | none | Prometheus metrics |
| `/status` | GET | none | Positions, orders, risk use, feed age, mode and alerts |
| `/pause` | POST | bearer token | Stop entries and discard queued entries (reversible) |
| `/resume` | POST | bearer token | Resume, unless a hard halt is active |
| `/kill` | POST | bearer token | Trigger the order group (if configured), cancel resting orders and stay exit-only |

```bash
curl -X POST http://127.0.0.1:9090/kill -H "Authorization: Bearer $CONTROL_PLANE_TOKEN"
```

Alerts (in `/status`, as Prometheus gauges, and logged as critical when they start) cover reconciliation drift, unmanaged positions, fill conflicts, sequence gaps, feed age, repeated API errors, rejection spikes, daily-loss use, pipeline and order-ack latency, unresolved exit-only exposure, persistence failures and disk space. `pinnodds_stream_silent` means no bytes at all for `PINNODDS_STREAM_IDLE_SECONDS`. The age of the last odds update is reported but raises no alert, because Pinnodds only sends drops of 5% or more and a healthy stream can be quiet; stale upstream data raises `pinnodds_upstream_degraded`. Logs carry the run's `strategy_run_id` and order, fill and event IDs.

## Safe shutdown

Ctrl+C, SIGTERM and a kill-switch trip block new entries and discard unsent buys. Submitted orders are reconciled while the Kalshi streams and exit monitor keep running. If positions or uncertain orders remain, the bot stays exit-only until they are resolved; stops and timeouts can sell into partial bid depth, and missing liquidity is retried, not treated as an exit. Repeated `Shutdown incomplete` warnings need attention.

Do not force-kill the process because shutdown is slow: that stops fill tracking and exit management and can leave exposure unmanaged. If you must intervene, check positions and orders directly on Kalshi.

## Kill switches and circuit breakers

A kill switch trips on any condition below. A trip blocks new entries, stops the Pinnodds feed and shuts the engine down; exchange tracking, fill tracking and exits keep running until positions and uncertain orders are resolved, as in a safe shutdown. Thresholds are under [other settings](CONFIGURATION.md#other-settings).

- Daily loss reached.
- Repeated API errors.
- Too many unmapped games.
- A high stale-order-book rate.
- High mapping latency.
- Pinnodds disconnected longer than `DISCONNECT_GRACE_SECONDS`, or silent (no bytes at all) for `PINNODDS_STREAM_IDLE_SECONDS` plus `DISCONNECT_GRACE_SECONDS` (195 s by default). A silent stream is reconnected first, so this trips only if that doesn't help. A stream with no odds moves is not a trip; stale data is caught by `/health` and the per-alert age limit.
- A position without exit management.
- A fill whose direction disagrees with its order.

The mapping pipeline has its own circuit breaker: repeated failures pause mapping, then a limited half-open trial runs. If SportsMeld is unreachable, games stay queued and retry with backoff; nothing trades until it is matched. Doubtful matches are rejected, not traded; see the [rejection reasons](../src/matching/README.md#rejection-reasons).

## Execution quality

`/status` reports acknowledgement, fill and cancel latency; expected versus realized prices; slippage by market, sport and time to start; markouts 100 ms, 1 s, 5 s and 30 s after each fill; fee-estimate error; and fill probability by queue position and book depth, sampled from Kalshi's [queue-position endpoint](https://docs.kalshi.com/api-reference/orders/get-queue-positions-for-orders) while orders rest.

When a rolling `EXECUTION_QUALITY_*` limit is breached ([other settings](CONFIGURATION.md#other-settings)), new entries are suspended; exits, reconciliation and market data continue. An authenticated resume clears the suspension, and it returns if the window still breaches a limit.