# Troubleshooting

Common problems and what to check.

## Python or dependency errors after moving the project

Virtual environments are machine-specific. Recreate `.venv` after moving or copying the project; do not reuse one created under another Python installation. Python 3.13 or later is required by the supported Kalshi async SDK.

## Configuration validation fails

Run `python config.py` and address every reported error. Demo and production credentials use separate `KALSHI_DEMO_*` and `KALSHI_PROD_*` names. Production must use a container secret mount or the OS credential store; see [DEPLOYMENT.md](../DEPLOYMENT.md) for rotation, immutable builds, staged promotion, and automatic rollback.

Portfolio admissions enforce cross-event concentration, strategy budgets, volatility
and drawdown sizing, loss cooldowns, fee/turnover budgets, and settlement risk. See
[CONFIGURATION.md](CONFIGURATION.md#portfolio-risk) for the sizing order and limits.

Polymarket settings are validated only when Polymarket is chosen in `TRADING_VENUES` (or the lag observer is on). Demo mode requires `TRADING_VENUES=kalshi`, because Polymarket has no demo exchange. Live Polymarket trading needs `POLYMARKET_PRIVATE_KEY` or `POLYMARKET_SESSION_KEY`; a session key also needs `POLYMARKET_WALLET_ADDRESS`.

## No events are matched

Not every Pinnodds event has a corresponding Kalshi or Polymarket market. The first alert for a new game is held while SportsMeld resolves it (the 500 ms batching delay plus the API round trips) and evaluated as soon as the match lands.

If matches are missing, check the log for `No Kalshi market for ... : <reason>` (Polymarket logs the same reasons for its games). The reasons are `no_kalshi_fixture` (Kalshi lists no game for that sport and date), `no_match` (SportsMeld found no counterpart), `ambiguous_event`, `ambiguous_doubleheader`, `side_assignment`, `request_rejected` and `side_request_rejected` (SportsMeld refused the request; retried after 60 seconds), `duplicate_listing` (Pinnodds lists the game twice; the other listing trades it), `venue_game_taken` (two different Pinnacle games claimed one venue game), `market_type_mismatch` (a two-way feed against a three-way Kalshi market or the reverse), and `unusable_name`. `python scripts/check_sportsmeld.py` verifies your key and plan against the live API; a 401/403 means the token is wrong or has no active plan.

## Polymarket entries are blocked or never sent

- **Geoblock or close-only.** At startup the bot checks Polymarket's geoblock and the account's close-only mode; if either applies, Polymarket entries are blocked and exits still run. The dashboard's Polymarket connection test reports both.
- **Below minimum size.** Orders below a market's minimum size are not sent. A partial fill can leave a remainder that cannot be sold on the order book; it is held until the market resolves and listed under `held_to_resolution` in the exit monitor's statistics.
- **Reconciliation divergence.** Use a dedicated wallet: trades made from it outside the bot show up as divergence and block entries. A crash between posting an order and recording its ID leaves a fill that cannot be linked; reconciliation flags it and blocks entries until you review it.
- **Windows App Control.** Smart App Control can block the native files of `pycryptodome`, which the Polymarket SDK uses. Allow them in Windows Security, or run the bot in Docker or WSL.

See [POLYMARKET.md](POLYMARKET.md#known-limits).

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

The process is retaining connectivity because positions, submitted orders, or unresolved fills remain. Read the `Shutdown incomplete` message, inspect the Kalshi or Polymarket account, and restore liquidity or intervene manually rather than assuming the exposure is gone.
