# Reliability and operations

Ledger durability, reconciliation, writer fencing, replay, exchange risk controls, the control plane, shutdown and kill switches.

## Startup

Startup initializes the connection and market index of each venue in `TRADING_VENUES` (Kalshi, Polymarket, or both) before opening the Pinnodds feed. Polymarket startup also checks the geoblock and the account's close-only mode and blocks Polymarket entries if either applies. It also subscribes to order and fill updates, reconciles existing exchange state, restores exit monitoring, and starts the cache, statistics, selective-execution, and kill-switch tasks.

Production submission requires explicit `OPERATING_MODE=live` and the existing control-plane and risk validations. A dedicated subaccount (1–63) and order group are optional as a pair: provide both to use them; if either is missing, trading uses primary account 0 without a group.

## Durable transactional ledger

Every fill is committed in one database transaction. Polymarket outcomes are stored under `PM-<asset_id>` tickers, so the venue of each row is recoverable from its ticker and the schema is shared; a Polymarket fill is booked only once its on-chain trade reaches `POLYMARKET_FILL_CONFIRMATION`. The transaction records the unique exchange fill and inbox event, all completed fill-effect checkpoints, order state, exact position cost lots, capital reservations, daily net P&L and fees, the trade record, and pending outbox work. The fill is added to the in-memory duplicate cache only after that commit succeeds. After a crash, the executor restores its caches from the database and replays any fill that was never committed.

The ledger is mandatory: there is no JSON P&L store or in-memory-only fill-processing fallback. Startup discards process-local caches, restores SQL state, and then verifies it against the exchanges. Position reconciliation accepts only the current `ticker`, signed `position_fp`, and `market_exposure_dollars` schema; legacy position fields fail closed.

Startup creates the current schema for a new database and validates existing databases. To upgrade an older ledger, stop the bot and run `python scripts/migrate.py`. The command creates an integrity-checked backup in `data/backups/`, upgrades legacy integer contract quantities and the older accounting schema in a transaction, and preserves existing rows. Unknown schema changes are rejected. Do not delete a ledger to bypass validation.

SQLite is the storage backend for every mode, including live. No database server is required. For a process launched outside Docker, configure:

```env
LEDGER_DATABASE_URL=sqlite+aiosqlite:///./data/ledger.db
```

Both Compose files mount `./data` at `/app/data` and use `/app/data/ledger.db`. The URL is ordinary configuration, not a database-password secret. The ledger uses WAL journaling, `synchronous=FULL`, a five-second lock timeout, and a single pooled connection per process. Short transactions serialize at the database write lock, including lease checks and duplicate-fill checks. Keep the database on a local disk, not a network share or synchronized folder.

Create a consistent backup while the bot is running with `python scripts/backup_ledger.py`. It includes committed WAL records, checks integrity, and never overwrites an existing backup. Copy completed backups to separate storage for disk-failure protection. Preserve the whole data directory across container replacements; never discard WAL files from a running database.

The crash-recovery acceptance matrix is executable with:

```bash
python -m pytest tests/test_transactional_ledger.py -q
```

It force-terminates a child process after every fill-transaction write boundary, reopens the database, replays the fill, and compares the recovered state with an uninterrupted commit.

## Continuous reconciliation

Live mode also runs a reconciliation daemon every five seconds. Each cycle waits for the venues' user-data validation timestamp (the older of the two when both trade, so a lagging venue keeps the snapshot non-authoritative), then compares the merged open orders, positions, recent fills, reservations, balance, and portfolio value with the durable ledger. Polymarket differences while trades are settling on-chain, or within `POLYMARKET_SETTLE_GRACE_SECONDS` of a fill, count as expected lag. Missing fills with known durable order intent are replayed idempotently. API lag is recorded separately from recoverable drift; any caught-up position/order/fill divergence or invalid account equity blocks new entries immediately while exits remain enabled. Every cycle and discrepancy is stored in the reconciliation tables for operator review.

## Single writer and deterministic replay

A writer must atomically acquire an account/subaccount-scoped database lease before connecting. The lease issues a monotonically increasing fencing token, and every persisted strategy decision and captured event carries that token. A healthy owner makes a second writer refuse startup. Failed renewal immediately blocks entries, and stale-token writes are rejected in the database. Run the trading account on one host, with all its instances pointing to the same local SQLite file. Separate files or hosts cannot coordinate the writer lease. Database transactions acquire the SQLite write lock before checking ownership, so concurrent writers cannot race the fencing check. Set `INSTANCE_ROLE=standby` for a read-only process that continuously monitors exchange positions, orders, and balance but cannot write state, resume entries, or submit orders.

The capture stream stores normalized Pinnodds updates, Kalshi order-book snapshots/deltas, order/fill updates, strategy inputs and rejection reasons, wall and monotonic clocks, a secret-free configuration fingerprint, and the Git commit SHA. `shadow` runs the live feeds and strategy but records deterministic orders without submission. `demo` submits to Kalshi's separate demo API. `replay` reads a capture in durable sequence order and advances a simulated clock through the same registered callbacks.

Replay factories use `package.module:function` syntax and receive `clock=`. They return either the normal bot-like object or an event-handler mapping:

```powershell
$env:OPERATING_MODE = "replay"
$env:REPLAY_CAPTURE_SESSION_ID = "capture-session-id"
$env:REPLAY_STRATEGY_FACTORY = "my_replay_bootstrap:build_bot"
python main.py
```

The standalone runner can also emit an order list and stable SHA-256 digest:

```bash
python scripts/replay_events.py --database-url sqlite+aiosqlite:///./data/ledger.db --session-id SESSION --factory my_replay_bootstrap:build_bot --output replay-result.json
```

## Exchange-native risk controls

A dedicated Kalshi subaccount (`KALSHI_SUBACCOUNT`, 1–63) and order group (`KALSHI_ORDER_GROUP_ID`) are optional, and only used as a pair. With both set, every Kalshi order carries both identifiers. Without either, orders go to primary account 0 with no group, and the exchange-side group checks and trigger are skipped; entry blocking, local risk limits, reconciliation and explicit order cancellation still apply. With a group configured, at startup the bot verifies that the group is enabled and its rolling 15-second contract limit matches `KALSHI_ORDER_GROUP_CONTRACT_LIMIT`; reconciliation polls the group thereafter. A triggered or mismatched group permanently puts that process in exit-only mode.

The local hard-risk gate additionally limits open-order notional, open-order count, contracts matched per minute, and rolling turnover. Fill activity is reconstructed from the transactional ledger after restart, so restarting does not replenish these rolling allowances. These checks never prevent position-reducing sells.

To use a group, create it in the dedicated subaccount before live startup and configure its returned ID. Polymarket has no order-group equivalent; its orders are bounded by the same local limits. Use a subaccount-restricted API key when possible. Do not reset a triggered group while the old process is running; investigate the trigger, reconcile, then restart deliberately.

## Control plane and observability

When enabled, the service binds to `CONTROL_PLANE_HOST:CONTROL_PLANE_PORT` and exposes:

| Endpoint | Method | Authentication | Meaning |
| --- | --- | --- | --- |
| `/healthz` | GET | none | Process is alive |
| `/readyz` | GET | none | Credentials/feeds/books/reconciliation permit entries |
| `/metrics` | GET | none | Prometheus text exposition |
| `/status` | GET | none | Positions, orders, risk utilization, feed age, mode, and alerts |
| `/pause` | POST | bearer token | Reversibly stop entries and discard queued entries |
| `/resume` | POST | bearer token | Resume only if no hard halt is active |
| `/kill` | POST | bearer token | Trigger the Kalshi order group (if configured), cancel resting orders on every active venue, and remain exit-only |

Example operator command:

```bash
curl -X POST http://127.0.0.1:9090/kill \
  -H "Authorization: Bearer $CONTROL_PLANE_TOKEN"
```

Prometheus gauges and `/status` alerts cover reconciliation drift, unmanaged positions, fill conflicts, sequence gaps, feed age, repeated API errors, rejection spikes, daily-loss utilization, pipeline/order-ack P95 and P99 latency, unresolved exit-only exposure, persistence failures, and disk space. Newly active alerts are also logged at critical level. Logs include the process `strategy_run_id` and add order/fill/event correlation fields on the corresponding execution paths. The Pinnodds alert is `pinnodds_stream_silent`: no bytes of any kind for `PINNODDS_STREAM_IDLE_SECONDS`. The age of the last usable odds update (`pinnodds_age_seconds`, the dashboard's Signal age, and `latency_scalp_feed_age_seconds`) is reported but raises no alert, because Pinnodds sends drops only when a price moves 5% or more, so it grows on a healthy stream whenever no monitored game moves. Stale upstream data raises `pinnodds_upstream_degraded`, from `/health`.

`OPERATING_MODE` is the only execution switch.

## Safe shutdown

Ctrl+C, SIGTERM, and kill-switch shutdown block new entries and discard unsent buys. Already-submitted orders are reconciled while the venue streams and exit monitor remain active. Shutdown does not flush fresh buys.

If positions or uncertain orders remain, the bot stays in exit-only mode until they are resolved. Stops and timeouts can sell partial visible bid liquidity; missing liquidity is reported and retried, not treated as a successful exit. Repeated `Shutdown incomplete` warnings require operator attention.

Do not force-kill the process merely because shutdown is taking longer than expected. Force-killing stops fill tracking and exit management and can leave exchange exposure unmanaged. Confirm positions and open orders directly on Kalshi or Polymarket if manual intervention is necessary.

`TradeExecutor.stop()` and `emergency_stop()` return a risk report. Callers embedding the executor must keep the event loop, exchange stream, and exit monitor alive whenever `safe_to_disconnect` is false; `LatencyBot` implements this lifecycle.

## Kill switches and circuit breakers

The bot can stop admitting new positions when it detects conditions such as:

- Excessive daily loss.
- Repeated API failures.
- Too many unmapped events.
- A high stale-order-book rate.
- Excessive mapping latency.
- Pinnodds disconnection (longer than `DISCONNECT_GRACE_SECONDS`) or a silent stream: no bytes at all, keep-alives included, for `PINNODDS_STREAM_IDLE_SECONDS` plus `DISCONNECT_GRACE_SECONDS` (75 s by default). A stream that sends nothing for `PINNODDS_STREAM_IDLE_SECONDS` is reconnected first, so this trips only if reconnecting does not help. A quiet stream with no odds updates is not a trip; stale upstream data is caught by `/health` (entries are blocked while it reports degraded) and by the per-alert age limit.
- Loss of position-exit management.
- A disagreement between expected and reported fill direction.

The market-mapping pipeline also has a circuit breaker. Repeated failures temporarily stop mapping calls, after which a limited half-open recovery is attempted. If SportsMeld is unreachable, events stay queued and are retried with backoff; no event is traded until it has been matched.

## Monitoring and diagnostics

Runtime logs include:

- SportsMeld matches, rejections with their reason, and API failures.
- Fee-adjusted edges and rejection reasons.
- Order-book freshness and liquidity failures.
- Queued orders, exchange acknowledgements, fills, and reconciliation.
- Position exits and realized P&L.
- Circuit-breaker and kill-switch transitions.
- Periodic matching, latency, queue, and exposure statistics.

Final statistics are printed after a safe shutdown. Prometheus metrics support is included in the dependency set, while trade metrics are also recorded through the local metrics tracker.

### Execution quality

The executor separately measures whether qualifying opportunities remain worth
executing. `/status` exposes acknowledgement, fill, and cancellation latency
distributions; expected and realized prices; slippage grouped by market, sport,
and time to event start; 100 ms, 1 s, 5 s, and 30 s post-fill markouts; fee
prediction error; and empirical fill probability grouped by queue position and
book depth.

While orders rest, the bot samples Kalshi's [queue-position endpoint](https://docs.kalshi.com/api-reference/orders/get-queue-positions-for-orders).
The rolling thresholds in `.env.example` automatically pause new entries when
execution quality degrades. Position exits, fill reconciliation, and market-data
tracking remain active. An authenticated operator resume clears the suspension;
the engine will pause entries again if the rolling window still breaches a
threshold.
