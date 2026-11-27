# Troubleshooting

## Python or dependency errors

Recreate `.venv` after moving or copying the project; virtual environments are machine-specific. Python 3.13 or later is required.

## Configuration validation fails

Run `python config.py` and fix every reported error. Kalshi credentials use the `KALSHI_PROD_*` names. Live mode needs `SECRET_PROVIDER=keyring` or `file` (or credentials saved in the dashboard).

## No events are matched

Not every Pinnodds game has a Kalshi market, and a new game's first alert waits for SportsMeld. Check the log for `No Kalshi market for ... : <reason>`:

| Reason | Meaning |
| --- | --- |
| `no_kalshi_fixture` | Kalshi lists no game for that sport and date |
| `no_match` | SportsMeld found no counterpart (for esports, add an alias in **Setup → Match review**) |
| `ambiguous_event`, `ambiguous_doubleheader`, `side_assignment` | More than one possible game or outcome |
| `start_time_mismatch` | The only candidate starts more than 90 minutes from Pinnacle's start |
| `venue_game_contested` | Two Pinnacle games claimed one Kalshi game |
| `market_type_mismatch` | Two-way feed against a three-way market, or the reverse |
| `request_rejected` | SportsMeld refused the request; retried after 60 seconds |

`python scripts/check_sportsmeld.py` checks your key and plan; a 401 or 403 means a wrong token or inactive plan. Rejections are remembered for a day.

## Games are matched but nothing is entered

Look at **Analytics → Skipped entries**. The common blocks:

- No contract-rule review (`contract_rules_unverified`, `_review_expired`, `_changed`): see [CONTRACT_RULES.md](CONTRACT_RULES.md).
- No current verified price (`current_price_unverified`): see [SIGNAL_VERIFICATION.md](SIGNAL_VERIFICATION.md).
- Entries still paused after startup: press **Resume** on Home.
- Edge below `MIN_EDGE_THRESHOLD` after spread and fees.

## Order book not ready or stale

There is no REST fallback for entries. The bot waits for a valid WebSocket snapshot and rejects entries while a book is stale, resynchronizing, too shallow or too wide.

## Circuit breaker opens

Check the preceding errors for invalid feed messages, mapping failures or Kalshi connectivity problems. It retries on its own after its timeout.

## Dashboard says the supervisor is unavailable

Check `data/supervisor.log` (previous run: `data/supervisor.previous.log`), for example for port 9091 already in use. Stop the dashboard and run `scripts/start-local.ps1` again; a running engine is not affected.

## Engine exits right after Start

Its error output is in `data/engine-stderr.log` (previous run: `data/engine-stderr.previous.log`), and Home shows the end of it. Check the file for secrets before sharing it.

## Shutdown does not finish

Positions, orders or unresolved fills remain. Read the `Shutdown incomplete` message, check the Kalshi account, and intervene manually if needed. Don't force-kill the process.
