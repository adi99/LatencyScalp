# Configuration reference

Important settings and their defaults. `.env.example` and `config.py` hold the complete list and validation rules.

| Variable | Default | Purpose |
| --- | ---: | --- |
| `OPERATING_MODE` | `shadow` | `live`, `demo`, `shadow`, or `replay` |
| `INSTANCE_ROLE` | `writer` | `writer` owns the lease; `standby` is exchange-monitoring-only |
| `SPORTS_TO_MONITOR` | `soccer,tennis,basketball,ice_hockey,american_football,baseball,rugby,volleyball` | All eight SportsMeld sports; comma-separated sports requested from Pinnodds |
| `SPORTSMELD_API_KEY` | unset | SportsMeld token; required except in replay mode |
| `SPORTSMELD_REQUESTS_PER_SECOND` | `3` | Set to your plan's limit (Bettor 3, Scout 15) |
| `SPORTSMELD_MAX_EVENTS_PER_SOURCE` | `50` | Set to your plan's limit (Bettor 50, Scout 500); larger slates are split across requests |
| `SPORTSMELD_NO_MATCH_RETRY_SECONDS` | `3600` | How long an unmatched event waits before SportsMeld is asked again |
| `PINNACLE_MIN_LIMIT` | `0` | Minimum Pinnacle max stake (the alert's `limit`) for an entry; `0` records limits without filtering |
| `PINNACLE_MIN_LIMIT_BY_SPORT` | unset | Per-sport overrides such as `soccer:2000,tennis:500` |
| `PINNACLE_LIMIT_RANK_WEIGHT` | `0.2` | Selective-execution ranking bonus for the largest queued Pinnacle limit; reorders only |
| `PINNACLE_MIN_NVP_MOVE` | `0` | Minimum rise in the alerted outcome's no-vig probability since its previous alert; `0` records without filtering |
| `DEVIG_METHOD` | `multiplicative` | `multiplicative`, `power` (takes relatively more margin from longshots; solved exactly so probabilities sum to 1), or `additive` |
| `MIN_PINNACLE_OVERROUND` | `0.98` | Lowest accepted sum of a book's raw implied probabilities; slightly below 1 allows rebuilt no-vig books |
| `MAX_PINNACLE_OVERROUND` | `1.10` | Highest accepted sum; books above it are rejected as corrupt or incoherent before vig removal |
| `MIN_EDGE_THRESHOLD` | `0.05` | Minimum edge per contract after round-trip fees for the sized order |
| `POLYMARKET_OBSERVER_ENABLED` | `false` | Record Polymarket lag after each alert, read-only (see [POLYMARKET.md](POLYMARKET.md)) |
| `POLYMARKET_OBSERVER_WINDOW_SECONDS` | `30` | How long each alert's Polymarket books are followed (max 300) |
| `TRADING_VENUES` | `kalshi` | `kalshi`, `polymarket` or `both`. With both, each outcome goes to the venue with the better net edge. Polymarket needs shadow or live mode; Polymarket-only needs no Kalshi or SportsMeld key |
| `POLYMARKET_PRIVATE_KEY` | unset | Wallet's own key for signing Polymarket orders. Live mode needs this or `POLYMARKET_SESSION_KEY` |
| `POLYMARKET_SESSION_KEY` | unset | Session key (can trade, never withdraw); signs instead of the private key when both are set. Requires `POLYMARKET_WALLET_ADDRESS` |
| `POLYMARKET_WALLET_ADDRESS` | unset | Deposit Wallet the session key trades for; ignored when the wallet private key signs |
| `POLYMARKET_FILL_CONFIRMATION` | `CONFIRMED` | Book Polymarket fills once on-chain trades are `CONFIRMED` (final) or `MINED` (faster) |
| `POLYMARKET_MAX_GAME_HOURS` | `5` | Polymarket entries stop this long after the scheduled start |
| `POLYMARKET_MIN_DAILY_VOLUME_USD` | `1000` | Minimum 24-hour Polymarket volume for entries |
| `KALSHI_FEE_PRECISION_DOLLARS` | `0.01` | Precision Kalshi rounds each order's fee up to; `0.0001` for direct members |
| `BREAK_EVEN_MIN_HOLD_SECONDS` | `5.0` | How long a position is held before a break-even exit is allowed |
| `PENDING_EXIT_STALE_SECONDS` | `15.0` | Release a pending exit this old when no component still tracks its order, so exit checks resume |
| `MAKER_EXITS_ENABLED` | `false` | Convergence and break-even exits first rest a post-only sell at the ask instead of selling at the bid (see [STRATEGY.md](STRATEGY.md#maker-exits)) |
| `MAKER_EXIT_TIMEOUT_SECONDS` | `5` | Seconds (1–30) before Kalshi expires a resting maker exit; the remainder then sells at the bid |
| `PINNODDS_SSE_URL` | `https://pinnodds.com/odds-drop` | Live drop stream; streams drops of 5% or more (Pinnodds default). Append `?min_drop=N` (floor 1) to change the threshold |
| `MAX_POSITION_SIZE` | `100` | Maximum contracts associated with one market |
| `KELLY_FRACTION` | `0.25` | Fraction of full settlement Kelly used to size entries |
| `MAX_ENTRY_TO_BID_DEPTH_RATIO` | `1.0` | Largest entry relative to the contracts resting at the current bid |
| `MAX_TOTAL_EXPOSURE` | `1000` | Maximum filled plus reserved buy exposure in dollars |
| `MAX_CORRELATED_EXPOSURE` | `300` | Maximum exposure grouped by underlying event |
| `MAX_DAILY_LOSS` | `500` | Stop opening positions after this UTC day's persisted net loss reaches the dollar limit |
| `KALSHI_SUBACCOUNT` | `0` in code | Dedicated strategy subaccount; live mode requires `1`-`63` |
| `KALSHI_ORDER_GROUP_ID` | unset | Existing Kalshi order group attached to every live strategy order |
| `KALSHI_ORDER_GROUP_CONTRACT_LIMIT` | `100` | Expected exchange-side rolling 15-second matched-contract limit |
| `MAX_OPEN_ORDER_NOTIONAL` | `500` | Maximum reserved entry-order notional in dollars |
| `MAX_OPEN_ORDER_COUNT` | `10` | Maximum concurrent entry orders |
| `MAX_CONTRACTS_PER_MINUTE` | `250` | Rolling local matched-contract admission limit |
| `MAX_TURNOVER_DOLLARS` | `5000` | Rolling turnover admission limit |
| `EXCHANGE_LIFECYCLE_POLL_SECONDS` | `15` | Exchange-status and schedule refresh interval |
| `LEDGER_DATABASE_URL` | `sqlite+aiosqlite:///./data/ledger.db` | Permanent SQLite trading ledger on a local disk; one trading host |
| `WRITER_LEASE_TTL_SECONDS` | `15` | Database writer-lease lifetime |
| `WRITER_LEASE_RENEW_INTERVAL_SECONDS` | `5` | Lease renewal cadence; renewal failure suspends entries |
| `EVENT_CAPTURE_ENABLED` | `true` | Persist normalized inputs, calculations, decisions, clocks, config hash, and code SHA |
| `RECONCILIATION_INTERVAL_SECONDS` | `5` | Interval between live ledger/exchange reconciliation cycles |
| `RECONCILIATION_LAG_TIMEOUT_SECONDS` | `5` | Time to wait for Kalshi's user-data view to catch up before classifying expected lag |
| `MIN_DAILY_VOLUME` | `10000` | Minimum contracts traded on the market in the last 24 hours (Kalshi's `volume_24h_fp`) |
| `MARKET_VOLUME_REFRESH_SECONDS` | `300` | How often each market's rolling 24h volume is re-read from Kalshi |
| `MIN_ORDERBOOK_DEPTH` | `50` | Minimum required depth for ordinary entries and exits |
| `MAX_BID_ASK_SPREAD` | `0.03` | Maximum accepted spread in dollars for entries and convergence/break-even exits; stop-loss, timeout and edge-gone exits ignore it |
| `ORDERBOOK_STALENESS_SECONDS` | `2.0` | Maximum order-book age for normal trading |
| `MARKET_STALENESS_BUFFER_SECONDS` | `300` | Do not enter shortly before a market closes |
| `MAX_HOLD_TIME_SECONDS` | `60.0` | Force an exit attempt after this holding time |
| `MAX_LOSS_CENTS` | `5` | Stop-loss movement per contract, in cents |
| `SELECTIVE_EXECUTION` | `true` | Rank qualifying opportunities before execution |
| `KILL_SWITCH_ENABLED` | `true` | Enable operational and loss safety checks |
| `CONTROL_PLANE_ENABLED` | `false` in code | Run the local operator/metrics HTTP service; required in live mode |
| `CONTROL_PLANE_HOST` | `127.0.0.1` | Bind locally unless a trusted authenticated reverse proxy is used |
| `CONTROL_PLANE_PORT` | `9090` | Control-plane HTTP port |
| `CONTROL_PLANE_TOKEN` | unset | Bearer token required by `/pause`, `/resume`, and `/kill` |

See `.env.example` and `config.py` for the complete list, validation rules, endpoint settings, rate limits, fee assumptions, and kill-switch thresholds.
