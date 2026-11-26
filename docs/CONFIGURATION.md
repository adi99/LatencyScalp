# Configuration reference

Important settings and their defaults. `config.py` holds the complete list and validation rules. `.env.example` lists only the credentials and `OPERATING_MODE`; leave everything else unset to use its default, and add a line only for a setting you mean to change.

Settings marked **(fixed)**, plus `BETFAIR_ODDS_MIN_EDGE` (`0.02`), are constants in `config.py` (`FIXED_IN_CODE`): they are not read from `.env`, so change them by editing `config.py`. If one is still set in the environment, startup prints a warning that it is ignored.

Kalshi REST timeouts are `KALSHI_REST_CONNECT_TIMEOUT_SECONDS=1`, `KALSHI_REST_REQUEST_TIMEOUT_SECONDS=2` and `KALSHI_REST_OPERATION_TIMEOUT_SECONDS=5` (connect ≤ request ≤ operation; the operation budget includes token waits and retries). They are safeguards, not measurements: tune them from observed acknowledgement and cancel P95/P99.

Transient failures are retried up to three times with a short jittered backoff (25–50 ms, doubling to 500 ms) within the operation deadline; authentication and validation failures are not. Orders are retried only on an explicit 429, with the same client order ID. A timeout, connection loss, 408, 409 or server error after sending is uncertain: the reservation is kept and that order ID is reconciled instead of resending.

| Variable | Default | Purpose |
| --- | ---: | --- |
| `OPERATING_MODE` | `shadow` | `live`, `shadow`, or `replay` |
| `SHADOW_PAPER_TRADING` | `true` | Shadow mode trades against a paper exchange: fills, held positions and exits on live books ([STRATEGY.md](STRATEGY.md#shadow-paper-trading)). `false` records orders without filling them |
| `SHADOW_LEDGER_DATABASE_URL` | `sqlite+aiosqlite:///./data/ledger-shadow.db` | Shadow paper trading's own ledger. Must differ from `LEDGER_DATABASE_URL` |
| `SHADOW_KALSHI_LATENCY_MS` | `20` (fixed) | Fallback round trip for a Kalshi paper order, used until a live run has recorded 20 acknowledgement latencies (see `SHADOW_LATENCY_PERCENTILE`). The default assumes a VPS in Ohio (AWS us-east-2, where Kalshi's engine reportedly runs) or Chicago; confirm it from live acknowledgement times on that VPS |
| `SHADOW_LATENCY_PERCENTILE` | `95` (fixed) | The paper round trip is this percentile of the newest live run's acknowledgement latencies, read from the live ledger (read-only) at startup. Below 20 samples `SHADOW_KALSHI_LATENCY_MS` is used instead (0 < p ≤ 100) |
| `EXECUTION_REVERSAL_PROBABILITY` | `0.25` | Conditional-on-fill probability of the adverse-price scenario |
| `EXECUTION_REVERSAL_LOSS_CENTS` | `5` | Bid decline in the reversal scenario, in cents per share |
| `EXECUTION_FAILED_EXIT_PROBABILITY` | `0.02` | Conditional-on-fill probability of losing the whole premium when liquidation fails; together with reversal probability must sum to at most 1 |
| `CONTRACT_RULES_FILE` | `data/contract-rules.json` (fixed) | Expiring source/venue payout-rule reviews; missing or changed rules block new entries. See [setup](CONTRACT_RULES.md) |
| `VERIFIED_PRICE_MAX_AGE_SECONDS` | `1` (fixed) | Maximum age of a qualifying REST or independent price observation; recent alerts and incident-only confirmation do not qualify |
| `INSTANCE_ROLE` | `writer` | `writer` owns the lease; `standby` is exchange-monitoring-only |
| `SPORTS_TO_MONITOR` | `soccer,tennis,basketball,ice_hockey,american_football,baseball,rugby,volleyball` | Comma-separated sports requested from Pinnodds: the eight SportsMeld sports, plus `esports` (off by default; matched locally, see [esports](STRATEGY.md#esports)). Any other sport (MMA, boxing, golf, handball, sport 10 "Other") or an unknown name is a configuration error |
| `ESPORTS_TEAM_ALIASES_FILE` | `data/esports-team-aliases.json` | Groups of esports team names that are the same team, for names that differ beyond spelling (`{"version": 1, "teams": [["Natus Vincere", "NAVI"]]}`). Checked every 5 s; a change re-matches every esports game on its next alert. An invalid file is ignored as a whole |
| `SPORTSMELD_API_KEY` | unset | SportsMeld token; required except in replay mode |
| `SPORTSMELD_PLAN` | `bettor` | Your SportsMeld plan: `bettor`, `scout` or `custom` (also chosen with the API key in the dashboard). Every SportsMeld limit comes from the plan: Bettor 3 requests/s, 2 sources and 50 events per source; Scout 15, 5 and 500 |
| `SPORTSMELD_CUSTOM_REQUESTS_PER_SECOND`, `SPORTSMELD_CUSTOM_MAX_SOURCES`, `SPORTSMELD_CUSTOM_MAX_EVENTS_PER_SOURCE` | empty | Required with the `custom` plan: the limits SportsMeld assigned to your token |
| `SPORTSMELD_BATCH_INTERVAL_SECONDS` | `0.5` | How long newly queued events gather into one SportsMeld batch. An event SportsMeld cannot match is asked again when a rebuild of Kalshi's market list changes the games it could be, when the event is rescheduled or renamed, or once the verdict is a day old. Events whose request SportsMeld refused (400/422) are retried after 60 seconds |
| `SPORTSMELD_TIMEOUT_SECONDS` | `10` | Per-request SportsMeld timeout; a timed-out event stays queued and is retried with backoff |
| `KALSHI_MARKET_INDEX_REFRESH_SECONDS` | `600` | How often the Kalshi market list is rebuilt (at least 60), so games listed during the day are matched and their order books followed. Mappings whose markets and look-alike games are unchanged survive a rebuild, and their 24-hour lifetime restarts |
| `PINNACLE_MIN_LIMIT` | `0` | Minimum Pinnacle max stake (the alert's `limit`) for an entry; `0` records limits without filtering. `limit` is not in the Pinnodds field reference: check `limit_present` in the feed stats before setting this. If it is set and 20 alerts arrive without the field, the `pinnacle_limit_field_missing` alert is raised |
| `PINNACLE_MIN_LIMIT_BY_SPORT` | unset | Per-sport overrides such as `soccer:2000,tennis:500` |
| `PINNACLE_LIMIT_RANK_WEIGHT` | `0.2` | Selective-execution ranking bonus for the largest queued Pinnacle limit; reorders only |
| `PINNACLE_MIN_NVP_MOVE` | `0` | Minimum rise in the alerted outcome's no-vig probability since its previous alert; `0` records without filtering |
| `PINNODDS_ENTRY_MAX_AGE_SECONDS` | `5` | Oldest Pinnacle price an entry may be priced from, checked at evaluation (`stale_pinnacle_reference`) and before sending (`stale_pinnacle_signal`); at most `PINNODDS_STALENESS_SECONDS`, which still governs exits and feed health. See [STRATEGY.md](STRATEGY.md#pinnacle-price-age) |
| `DEVIG_METHOD` | `power` | Vig removal for two-way books: `power` (takes relatively more margin from longshots; solved exactly so probabilities sum to 1), `multiplicative`, `additive` or `shin` (identical to `additive` with two outcomes) |
| `DEVIG_CHECK_METHOD_THREE_WAY` | `multiplicative` | Second devig method for three-way books. An entry must also clear `MIN_EDGE_THRESHOLD` with it, or it is rejected as `devig_sensitive_edge`; see [three-way devig robustness](STRATEGY.md#three-way-devig-robustness). `off` disables the check; the same method as `DEVIG_METHOD_THREE_WAY` also skips it |
| `DEVIG_METHOD_THREE_WAY` | `power` | Vig removal for three-way home/draw/away books, same choices. `power` is the method Pinnodds uses for its `nvp`, which three-way alerts are priced from directly, so books from REST snapshots and from alerts get the same fair value. `shin` attributes the margin to insider money and takes more of it from longshots |
| `MIN_PINNACLE_OVERROUND` | `0.98` | Lowest accepted sum of a book's raw implied probabilities; slightly below 1 allows rebuilt no-vig books |
| `MAX_PINNACLE_OVERROUND` | `1.10` | Highest accepted sum; books above it are rejected as corrupt or incoherent before vig removal |
| `MIN_EDGE_THRESHOLD` | `0.05` | Minimum edge per contract after round-trip fees for the sized order |
| `KALSHI_FEE_PRECISION_DOLLARS` | `0.01` | Precision Kalshi rounds each order's fee up to; `0.0001` for direct members |
| `BREAK_EVEN_MIN_HOLD_SECONDS` | `5.0` | How long a position is held before a break-even exit is allowed |
| `PENDING_EXIT_STALE_SECONDS` | `15.0` | Release a pending exit this old when no component still tracks its order, so exit checks resume |
| `STALE_EXIT_BID_MAX_AGE_SECONDS` | `30.0` | Oldest stale book whose last bid stop-loss and timeout exits may still use |
| `EMPTY_BID_STOP_GRACE_SECONDS` | `2.0` | How long a live book's bid side must stay empty before it breaches the stop-loss; `0` breaches at once |
| `MAKER_EXITS_ENABLED` | `false` | Convergence and break-even exits first rest a post-only sell at the ask instead of selling at the bid (see [STRATEGY.md](STRATEGY.md#maker-exits)) |
| `MAKER_EXIT_TIMEOUT_SECONDS` | `5` | Seconds (1–30) before a resting maker exit expires on Kalshi; the remainder then sells at the bid |
| `PINNODDS_PLAN` | `stream` | Pinnodds plan behind the key: `stream`, `pro_sse` or `scale` (the plans with the SSE stream). At engine start the plan is read from the account (`/panel/api/me`) and used instead, with a warning if this disagrees; this value applies only when the account can't be read. A plan without SSE (Trial) or an expired one stops startup. It sets the REST budget and what it is spent on ([SIGNAL_VERIFICATION.md](SIGNAL_VERIFICATION.md#pinnodds-upstream-health)) |
| `PINNODDS_DATA_SILENCE_SECONDS` | `180` | After this long without an odds data frame on the drop stream, `/health` is checked |
| `PINNODDS_PLAN_DETECTION` | `true` | Read the plan from the key's account at engine start (one request, not counted against the REST budget's windows the bot tracks); `false` always uses `PINNODDS_PLAN` |
| `PINNODDS_VOLLEYBALL_BOARD_REFRESH_SECONDS` | `60` | `pro_sse` and `scale` only: how often the live volleyball board is fetched. Alerts file volleyball and handball together under sport 10 "Other", so an alert counts as volleyball only when its game is on that board; an unknown game triggers an early refresh (at most every 10 s) |
| `PINNODDS_STREAM_BOARD_MIN_GAP_SECONDS` | `60` | `stream` only: live sport boards (the plan's only odds REST use) are fetched at startup and then only when an alert names a game they do not list, at most this often per sport |
| `PINNODDS_CONNECT_TIMEOUT_SECONDS` | `5` | Total SSE establishment/error-body deadline; independent of the established stream read-idle timeout |
| `PINNODDS_STREAM_IDLE_SECONDS` | `180` | Reconnect the drop stream after this long without any bytes; the kill switch trips if it stays silent for this plus `DISCONNECT_GRACE_SECONDS`. Pinnodds documents no keep-alives, so a quiet market can be this silent; see `idle_timeout_count` and `keepalive_comments` in the feed stats |
| `PINNODDS_SSE_URL` | `https://pinnodds.com/odds-drop` | Live drop stream; streams drops of 5% or more (Pinnodds default). Append `?min_drop=N` (floor 1) to change the threshold |
| `KELLY_FRACTION` | `0.25` (fixed) | Fraction of full settlement Kelly used to size entries, in (0, 1]. The bankroll is read from the accounts (see `MAX_TOTAL_EXPOSURE`) |
| `MAX_ENTRY_TO_BID_DEPTH_RATIO` | `0.5` | Maximum combined held quantity, pending buys and new entry relative to best-bid depth |
| `URGENT_EXIT_MAX_SLIPPAGE_CENTS` | `2` | Maximum distance below the current best bid for each urgent sell attempt; zero uses the best bid only |
| `MAX_URGENT_EXIT_EXPOSURE` | `100` | Pause all new entries when unresolved urgent-exit quantity at entry cost reaches this dollar amount, scaled by deployment allocation; the affected market is always blocked |
| `URGENT_EXIT_ALERT_SECONDS` | `5` | Alert after an urgent exit remains unresolved for this many seconds |
| `MAX_TOTAL_EXPOSURE` | `1000` | Not a live limit: live bankroll and exposure cap are the Kalshi account's equity, read at startup and each reconciliation. Used only until the first read, and as shadow's starting paper balance |
| `MAX_CORRELATED_EXPOSURE` | `300` (fixed) | Maximum exposure grouped by underlying event |
| `MAX_DAILY_LOSS` | `500` | Stop opening positions after this UTC day's persisted net loss reaches the dollar limit |
| `KALSHI_SUBACCOUNT` | `0` | Optional dedicated subaccount (`1`–`63`). Used only together with `KALSHI_ORDER_GROUP_ID`; if either is missing, orders go to primary account 0 without a group |
| `KALSHI_ORDER_GROUP_ID` | unset | Existing order group in that subaccount, attached to every strategy order and checked at startup and during reconciliation |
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
| `MIN_DAILY_VOLUME` | `10000` | Minimum contracts traded on the Kalshi market in the last 24 hours (`volume_24h_fp`) |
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

## Portfolio risk

`PositionManager` passes every entry through the portfolio engine (`src/strategy/portfolio_risk.py`) while holding its reservation lock, counting filled positions and pending orders. The engine can approve, shrink or reject an entry:

1. Rejects it during a loss cooldown (`consecutive_loss_cooldown`).
2. Scales the size by a capital multiplier: the lower of a volatility factor (`VOLATILITY_TARGET` ÷ observed volatility) and a drawdown factor (1 − drawdown ÷ `MAX_PORTFOLIO_DRAWDOWN`, floored at `DRAWDOWN_FLOOR_MULTIPLIER`), never below `MIN_POSITION_SIZE_MULTIPLIER`.
3. Caps the size to the room left under each exposure limit below, the turnover window and the fee budget. An entry with no room left is rejected as `portfolio_limit` or `fee_budget`.

| Variable | Default | Purpose |
| --- | ---: | --- |
| `MAX_EVENT_EXPOSURE` | `300` | Gross dollars per event |
| `MAX_SPORT_EXPOSURE` | `800` | Gross dollars per sport |
| `MAX_LEAGUE_EXPOSURE` | `600` | Gross dollars per league |
| `MAX_START_BUCKET_EXPOSURE` | `750` | Gross dollars on games in the same start bucket: started, 0–1 h, 1–6 h, 6–24 h or 24 h+ |
| `MAX_LIQUIDITY_ADJUSTED_LOSS` | `1500` | Exposure weighted 1–5× by thin books and wide spreads |
| `MAX_SETTLEMENT_EXPOSURE` | `300` | Exposure in markets awaiting settlement |
| `MAX_UNRESOLVED_EXPOSURE` | `200` | Exposure with unresolved order or fill state |
| `TURNOVER_WINDOW_SECONDS` | `86400` | Window for `MAX_TURNOVER_DOLLARS` and `MAX_FEE_BUDGET_DOLLARS` |
| `MAX_FEE_BUDGET_DOLLARS` | `100` | Fees that may be spent within the turnover window |
| `VOLATILITY_TARGET` | `0.20` | Volatility above which sizes shrink proportionally |
| `MIN_POSITION_SIZE_MULTIPLIER` | `0.10` | Smallest capital multiplier applied |
| `MAX_PORTFOLIO_DRAWDOWN` | `500` | Drawdown from the equity peak at which the drawdown factor reaches its floor |
| `DRAWDOWN_FLOOR_MULTIPLIER` | `0.25` | Smallest drawdown factor |
| `CONSECUTIVE_LOSS_LIMIT` | `3` | Losing exits in a row that start a cooldown |
| `CONSECUTIVE_LOSS_COOLDOWN_SECONDS` | `300` | Cooldown length; exits keep running |
| `DEFAULT_STRATEGY_CAPITAL_BUDGET` | `500` | Gross dollars for a strategy without its own budget |
| `STRATEGY_CAPITAL_BUDGETS_JSON` | `{"latency_scalp": 500}` | Per-strategy budgets |

`MAX_CORRELATED_EXPOSURE` (above) is the sixth exposure cap.

See `config.py` for the complete list, validation rules and endpoint settings.

## Other settings

Settings you rarely need to change. Defaults are safe starting points, not measurements.

**Kill-switch thresholds** (with `KILL_SWITCH_ENABLED`). A trip blocks new entries and shuts the engine down in exit-only mode; see [RELIABILITY.md](RELIABILITY.md#kill-switches-and-circuit-breakers).

| Variable | Default | Purpose |
| --- | ---: | --- |
| `KILL_SWITCH_CHECK_INTERVAL_SECONDS` | `1.0` | How often the conditions below are evaluated |
| `KILL_SWITCH_WINDOW_SECONDS` | `300` | Rolling window for the unmapped-event and API-error counts |
| `MAX_UNMAPPED_EVENTS` | `50` | Distinct alerted games with no Kalshi market within the window (`too_many_unmapped_events`). Duplicate Pinnodds listings and games still awaiting SportsMeld are not counted |
| `MAX_API_ERRORS` | `10` | API errors within the window (`too_many_api_errors`) |
| `MAX_ORDERBOOK_STALE_RATE` | `0.25` | Share of order-book reads found stale (`stale_orderbook_rate_high`), once `MIN_ORDERBOOK_STALE_SAMPLES` reads (default `20`) are observed |
| `MIN_LATENCY_SAMPLES` | `10` | Pipeline-latency samples needed before the P95 is compared with `MAX_PIPELINE_LATENCY_MS` |
| `POSITION_EXIT_MANAGEMENT_GRACE_SECONDS` | `2` | An open position without exit monitoring for this long trips `position_not_exit_managed` |
| `FILL_MISMATCH_KILL_SWITCH` | `true` | Trip on any fill whose direction or metadata disagrees with the order it belongs to (`fill_mismatch_detected`) |

**Execution quality.** With `EXECUTION_QUALITY_ENABLED` (default `true`), new entries are suspended (logged as critical) when the measured execution breaches a limit. Each limit applies only once enough samples exist.

| Variable | Default | Purpose |
| --- | ---: | --- |
| `EXECUTION_QUALITY_MIN_FILLS` | `20` | Fills (and acknowledgement, cancel or adverse-selection samples) needed before the limits below apply |
| `EXECUTION_QUALITY_MAX_ACK_P95_MS` | `1000` | Highest P95 order-acknowledgement latency |
| `EXECUTION_QUALITY_MAX_CANCEL_P95_MS` | `1500` | Highest P95 cancel latency |
| `EXECUTION_QUALITY_MAX_MEAN_SLIPPAGE_CENTS` | `1.0` | Highest mean entry slippage |
| `EXECUTION_QUALITY_MAX_ADVERSE_SELECTION_RATE` | `0.60` | Highest share of fills followed by an adverse price move |
| `EXECUTION_QUALITY_MAX_MEAN_FEE_ERROR_DOLLARS` | `0.01` | Highest mean difference between estimated and Kalshi-reported fees |
| `EXECUTION_QUALITY_MIN_FILL_PROBABILITY` | `0.20` | Lowest observed fill rate of resting orders, once `EXECUTION_QUALITY_MIN_QUEUE_SAMPLES` (default `20`) outcomes exist |
| `EXECUTION_QUALITY_QUEUE_POLL_INTERVAL_SECONDS` | `1.0` | How often resting orders' queue outcomes are sampled |

**Kalshi rate limits and fee fallbacks.** Rate limits are refreshed from the account on connect; these are the starting values. Fees normally come from each series' own fee type and multiplier; the fee values apply only to markets whose fee structure is unknown.

| Variable | Default | Purpose |
| --- | ---: | --- |
| `KALSHI_READ_TOKEN_LIMIT`, `KALSHI_WRITE_TOKEN_LIMIT` | `200`, `100` | Read and write tokens per second (most REST calls cost 10). WebSocket market data does not use them |
| `KALSHI_READ_TOKEN_CAPACITY`, `KALSHI_WRITE_TOKEN_CAPACITY` | the limits | Bucket sizes, i.e. the largest burst |
| `KALSHI_MAKER_FEE_COEFFICIENT` | `0.0175` | Fallback maker rate (a quarter of `KALSHI_FEE_COEFFICIENT`) |
| `KALSHI_MAX_FEE`, `KALSHI_MIN_FEE` | `0.02`, `0.00` | Cap and floor per contract per side for the fallback estimate. The cap is not part of Kalshi's schedule |
| `KALSHI_FEE_FREE_MIN_PRICE`, `KALSHI_FEE_FREE_MAX_PRICE` | `0`, `100` | Prices in cents outside which the fallback charges no fee |

**Feed, ranking and exits.**

| Variable | Default | Purpose |
| --- | ---: | --- |
| `PINNODDS_DROP_BOOK_COHERENCE_SECONDS` | `10` | Largest gap between the two sides' source times for a moneyline rebuilt from separate drop alerts; a wider gap is treated as unsafe |
| `PINNODDS_MAX_CONCURRENT_CALLBACKS` | `100` | Alert callbacks processed at once; further alerts wait |
| `PINNODDS_MAX_CONCURRENT_TASKS` | `1000` | Callback tasks allowed in flight before new alerts are dropped |
| `MAX_TRACKED_OPPORTUNITIES` | `100` | Opportunities held for selective-execution ranking |
| `SELECTIVE_EXECUTION_FLUSH_INTERVAL_SECONDS` | `0.10` | Fallback interval of the ranking loop; a finished odds update wakes it immediately |
| `MIN_SPREAD_LEVELS` | `3` | Minimum price levels in a Kalshi book for the liquidity filter |
| `MIN_HOLD_TIME_SECONDS` | `2.0` | Hold before discretionary small-profit exits are allowed; convergence and edge-gone exits do not wait for it. `MAX_HOLD_TIME_SECONDS` must exceed it |

**Reconciliation, circuit breaker and operations.**

| Variable | Default | Purpose |
| --- | ---: | --- |
| `RECONCILIATION_LAG_POLL_SECONDS` | `0.25` | Poll interval while waiting out `RECONCILIATION_LAG_TIMEOUT_SECONDS` |
| `RECONCILIATION_MAX_FAILURES` | `3` | Consecutive failed reconciliations before the state is reported unsafe |
| `RECONCILIATION_FILL_LIMIT` | `1000` | Fills read from Kalshi per reconciliation |
| `CIRCUIT_BREAKER_FAILURE_THRESHOLD` | `10` | Mapping-pipeline failures within `CIRCUIT_BREAKER_WINDOW_SECONDS` (default `300`) that open the breaker |
| `CIRCUIT_BREAKER_TIMEOUT_SECONDS` | `120` | Time open before a half-open trial |
| `CIRCUIT_BREAKER_SUCCESS_THRESHOLD` | `3` | Successful trials that close it again |
| `WRITER_LEASE_KEY` | derived | Scope of the writer lease. By default a hash of the Kalshi URL, key ID and subaccount, so two engines on one account cannot both trade |
| `MIN_DISK_FREE_BYTES` | `1073741824` (1 GiB) | Free disk below which `disk_space_exhaustion` is raised |
| `LOG_LEVEL` | `INFO` | Diagnostic log level |
| `LOG_FILE` | `./logs/bot.log` | Diagnostic log file |

## Entry submission concurrency

`ENTRY_SUBMISSION_CONCURRENCY` (default `2`, only `1` or `2`) limits entries processed at once across different markets, separately from `MAX_CONCURRENT_ORDERS`. Entries for one market are serialized and exits have their own worker. Use `1` for a latency baseline, and compare queue delay, rate limiting and uncertain outcomes before keeping `2` live ([LATENCY.md](LATENCY.md#entry-concurrency-and-ranking)).

## Diagnostic logging

Console and file logs go through a background queue of `LOG_QUEUE_CAPACITY` (4096) messages; overflow is dropped and counted, never waited on. INFO and DEBUG are sampled to `LOG_SAMPLE_BURST` (10) messages per call site per `LOG_SAMPLE_WINDOW_SECONDS` (1); warnings and errors are not sampled. Counts are in `/status.diagnostic_logging` and the `latency_scalp_logging_*` metrics. Trading records are in the ledger, never only in these logs.

## Kalshi exchange shards

Orders are routed by each market's `exchange_index` from Kalshi's metadata; unknown routing rejects the order rather than assuming shard 0. Fund the shard (and subaccount) you trade before signals arrive: the bot never transfers funds, entries cannot use another shard's cash, and a new shard's balance must be read before it can be traded. Each shard has its own order write budget, including the urgent-exit reserve.

`KALSHI_ORDER_GROUP_ID` is one group, and its shard must match each entry's; markets on other shards are rejected rather than traded without that protection. Exits leave the group off so a triggered group cannot block reducing a position.