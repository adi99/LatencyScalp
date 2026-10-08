# Troubleshooting

Common problems and what to check.

## Python or dependency errors after moving the project

Virtual environments are machine-specific. Recreate `.venv` after moving or copying the project; do not reuse one created under another Python installation. Python 3.13 or later is required by the supported Kalshi async SDK.

## Configuration validation fails

Run `python config.py` and address every reported error. Demo and production credentials use separate `KALSHI_DEMO_*` and `KALSHI_PROD_*` names. Production must use a container secret mount or the OS credential store; see [DEPLOYMENT.md](../DEPLOYMENT.md) for rotation, immutable builds, staged promotion, and automatic rollback.

Portfolio admissions enforce cross-event concentration, strategy budgets, volatility
and drawdown sizing, loss cooldowns, fee/turnover budgets, and settlement risk. See
[PORTFOLIO_RISK.md](../PORTFOLIO_RISK.md) for the sizing order, netting rules, metadata
contract, durable state, and operational metrics.

## No events are matched

Not every Pinnodds event has a corresponding Kalshi market. A new game is not traded on its first update while SportsMeld resolves it, which normally takes a second or two.

If matches are missing, check the log for `No Kalshi market for ... : <reason>`. The reasons are `no_kalshi_fixture` (Kalshi lists no game for that sport and date), `no_match` (SportsMeld found no counterpart), `ambiguous_event`, `ambiguous_doubleheader`, `side_assignment`, `request_rejected` and `side_request_rejected` (SportsMeld refused the request; retried after 60 seconds), `duplicate_listing` (Pinnodds lists the game twice; the other listing trades it), `venue_game_taken` (two different Pinnacle games claimed one venue game), `market_type_mismatch` (a two-way feed against a three-way Kalshi market or the reverse), and `unusable_name`. `python scripts/test_sportsmeld.py` verifies your key and plan against the live API; a 401/403 means the token is wrong or has no active plan.

## Order book is not ready or is stale

The bot intentionally has no REST fallback entry path. It waits for a valid WebSocket snapshot and rejects entries when the local book is stale, resynchronizing, malformed, too shallow, or too wide.

## Circuit breaker opens

Inspect preceding errors for invalid feed messages, mapping failures, Kalshi connectivity problems, or an unhealthy market index. The breaker attempts recovery after its configured timeout.

## Dashboard says the supervisor is unavailable

The launcher writes the supervisor's output to `data/supervisor.log`, and the previous run's
to `data/supervisor.previous.log`. A crash, such as port 9091 already being in use, appears
there. To restart it, stop the dashboard and run `scripts/start-local.ps1` again; a running
engine is not affected.

## Engine started from the dashboard exits immediately

The supervisor keeps the managed engine's error output in `data/engine-stderr.log`, and the
previous run's in `data/engine-stderr.previous.log`. When the engine dies before writing its
startup report, for example on an import error or missing dependency, the Start command fails
and Operations shows the end of that output with known secrets redacted. The redaction covers
environment-variable credentials and recognized credential patterns, so check the file before
sharing it.

## Shutdown does not finish

The process is retaining connectivity because positions, submitted orders, or unresolved fills remain. Read the `Shutdown incomplete` message, inspect the Kalshi account, and restore liquidity or intervene manually rather than assuming the exposure is gone.
