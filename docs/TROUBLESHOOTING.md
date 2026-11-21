# Troubleshooting

Common problems and what to check.

## Python or dependency errors after moving the project

Virtual environments are machine-specific. Recreate `.venv` after moving or copying the project; do not reuse one created under another Python installation. Python 3.13 or later is required by the supported Kalshi async SDK.

## Configuration validation fails

Run `python config.py` and address every reported error. Kalshi credentials use the `KALSHI_PROD_*` names. Production must use a container secret mount or the OS credential store; see [DEPLOYMENT.md](../DEPLOYMENT.md) for rotation, immutable builds, staged promotion, and automatic rollback.

## No events are matched

Not every Pinnodds event has a corresponding Kalshi market. The first alert for a new game is held while SportsMeld resolves it (the 500 ms batching delay plus the API round trips) and evaluated as soon as the match lands.

If matches are missing, check the log for `No Kalshi market for ... : <reason>`. The reasons are `no_kalshi_fixture` (Kalshi lists no game for that sport and date), `no_match` (SportsMeld found no counterpart), `ambiguous_event`, `ambiguous_doubleheader`, `side_assignment`, `request_rejected` and `side_request_rejected` (SportsMeld refused the request; retried after 60 seconds), `duplicate_listing` (Pinnodds lists the game twice; the other listing trades it), `start_time_mismatch` (the only candidate game starts more than 90 minutes from Pinnacle's start), `venue_game_contested` (two different Pinnacle games claimed one venue game, so neither keeps it until a rebuild changes the slate), `market_type_mismatch` (a two-way feed against a three-way Kalshi market or the reverse), and `unusable_name`. `python scripts/check_sportsmeld.py` verifies your key and plan against the live API; a 401/403 means the token is wrong or has no active plan.

A rejection is remembered for a day, or until a rebuild of Kalshi's market list changes the games it could be, or the event is rescheduled or renamed. If the normalizer's `timestamp_errors` count rises and no game reaches SportsMeld, the feed is sending start times without a UTC offset; these are rejected rather than read in the machine's local time.

## Games are matched but nothing is entered

Every entry needs a current contract-rule review for its exact Pinnacle event and Kalshi ticker. Without one, each evaluation is rejected with `contract_rules_unverified`, and an out-of-date one with `contract_rules_review_expired` or `contract_rules_changed`. Analytics' skipped entries show these reasons. See [CONTRACT_RULES.md](CONTRACT_RULES.md) for how to write and check reviews. The other common blocks are a missing current price (`VERIFIED_PRICE_MAX_AGE_SECONDS`, see [SIGNAL_VERIFICATION.md](SIGNAL_VERIFICATION.md)), entries paused after startup until **Resume**, and an edge below `MIN_EDGE_THRESHOLD` after the spread and fees.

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