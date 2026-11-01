# Configuration reference

Important settings and their defaults. `config.py` holds the complete list and validation rules. `.env.example` lists only the credentials and the settings you are expected to choose; leave everything else unset to use its default.

Kalshi REST calls use `KALSHI_REST_CONNECT_TIMEOUT_SECONDS=1`,
`KALSHI_REST_REQUEST_TIMEOUT_SECONDS=2`, and
`KALSHI_REST_OPERATION_TIMEOUT_SECONDS=5`. They must be finite, positive, and
ordered connect <= request <= operation. The operation budget includes token
waits, validation and all retry backoffs; entry signals can impose an earlier
deadline. These defaults are safeguards, not measurements. Tune them from the
deployment's observed acknowledgement/cancellation P95/P99 and opportunity
lifetimes, leaving headroom for normal variation. Changing a timeout does not
replace the measured live latency gate.

Transient REST failures have at most three retries, starting with a jittered
25–50 ms backoff, doubling with a 500 ms cap and bounded by the operation
deadline. Authentication/validation failures do not retry. Order creation retries
only explicit 429 rejections, with the same client order ID and fresh validation.
A timeout, connection loss, 408, 409 or server error after submission is uncertain:
the bot retains its reservation and reconciles that original ID instead of
resending the order. A deadline reached before submission releases the unsent
intent. Cancels and account reads remain bounded and can retry transient errors.

| Variable | Default | Purpose |
| --- | ---: | --- |
| `OPERATING_MODE` | `shadow` | `live`, `shadow`, or `replay` |
| `SHADOW_PAPER_TRADING` | `true` | Shadow mode trades against a paper exchange: fills, held positions and exits on live books ([STRATEGY.md](STRATEGY.md#shadow-paper-trading)). `false` records orders without filling them |
| `SHADOW_LEDGER_DATABASE_URL` | `sqlite+aiosqlite:///./data/ledger-shadow.db` | Shadow paper trading's own ledger. Must differ from `LEDGER_DATABASE_URL` |
| `SHADOW_KALSHI_LATENCY_MS` | `20` | Simulated round trip for a Kalshi paper order. The default assumes a VPS in Ohio (AWS us-east-2, where Kalshi's engine reportedly runs) or Chicago; confirm it from live acknowledgement times on that VPS |
| `SHADOW_POLYMARKET_LATENCY_MS` | `100` | Simulated round trip for a Polymarket paper order, before the market's own sports delay. The default assumes the same US VPS (about 90 ms to Polymarket's London servers); note Polymarket blocks opening positions from US addresses |
| `SHADOW_POLYMARKET_CONFIRMATION_SECONDS` | `2` | Additional match-to-confirmation wait before paper shares become sellable; hold age still starts at match |
| `SHADOW_POLYMARKET_FAILURE_PROBABILITY` | `0.01` | Probability a matched paper trade fails confirmation and produces no fill |
| `EXECUTION_REVERSAL_PROBABILITY` | `0.25` | Conditional-on-fill probability of the adverse-price scenario |
| `EXECUTION_REVERSAL_LOSS_CENTS` | `5` | Bid decline in the reversal scenario, in cents per share |
| `EXECUTION_FAILED_EXIT_PROBABILITY` | `0.02` | Conditional-on-fill probability of losing the whole premium when liquidation fails; together with reversal probability must sum to at most 1 |
| `CONTRACT_RULES_FILE` | `data/contract-rules.json` | Expiring source/venue payout-rule reviews; missing or changed rules block new entries. See [setup](CONTRACT_RULES.md) |
| `VERIFIED_PRICE_MAX_AGE_SECONDS` | `1` | Maximum age of a qualifying REST or independent price observation; recent alerts and incident-only confirmation do not qualify |
| `MAX_POLYMARKET_DUST_EXPOSURE` | `10` | Maximum dollars of potential unsellable residual premium across holdings and pending buys; `0` blocks entries that could create dust |
| `SHADOW_POLYMARKET_SECONDS_DELAY` | `1` | Minimum sports matching delay, in seconds, that a marketable Polymarket paper order (entry or taker exit) waits, and that shadow admission and the execution-value horizon assume. A market's longer `secondsDelay` still applies. Gamma reports 0 for some games until they go live, so this keeps shadow fills and P&L from assuming an instant match. `0` uses the market's value only |
| `INSTANCE_ROLE` | `writer` | `writer` owns the lease; `standby` is exchange-monitoring-only |
| `SPORTS_TO_MONITOR` | `soccer,tennis,basketball,ice_hockey,american_football,baseball,rugby,volleyball` | All eight SportsMeld sports; comma-separated sports requested from Pinnodds. Only these eight are accepted: games are matched to venue markets through SportsMeld, so any other sport (MMA, boxing, esports, golf, handball, sport 10 "Other") or an unknown name is a configuration error |
| `SPORTSMELD_API_KEY` | unset | SportsMeld token; required except in replay mode |
| `SPORTSMELD_PLAN` | `bettor` | Your SportsMeld plan: `bettor`, `scout` or `custom` (also chosen with the API key in the dashboard). Every SportsMeld limit comes from the plan: Bettor 3 requests/s, 2 sources and 50 events per source; Scout 15, 5 and 500 |
| `SPORTSMELD_CUSTOM_REQUESTS_PER_SECOND`, `SPORTSMELD_CUSTOM_MAX_SOURCES`, `SPORTSMELD_CUSTOM_MAX_EVENTS_PER_SOURCE` | empty | Required with the `custom` plan: the limits SportsMeld assigned to your token |
| `SPORTSMELD_BATCH_INTERVAL_SECONDS` | `0.5` | How long newly queued events gather into one SportsMeld batch. An event SportsMeld cannot match is asked again only when a rebuild of the venue's market list changes the games it could be, or the event is rescheduled. Events whose request SportsMeld refused (400/422) are retried after 60 seconds |
| `KALSHI_MARKET_INDEX_REFRESH_SECONDS` | `600` | How often the Kalshi market list is rebuilt (at least 60), so games listed during the day are matched and their order books followed. Mappings whose markets are unchanged survive a rebuild |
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
| `POLYMARKET_OBSERVER_ENABLED` | `false` | Record Polymarket lag after each alert, read-only (see [POLYMARKET.md](POLYMARKET.md)) |
| `POLYMARKET_OBSERVER_WINDOW_SECONDS` | `30` | How long each alert's Polymarket books are followed (max 300) |
| `TRADING_VENUES` | `kalshi` | `kalshi`, `polymarket` or `both`. With both, each outcome trades on the one venue with the higher estimated net execution value, which must then clear `MIN_EDGE_THRESHOLD` and the other entry checks. Polymarket needs shadow or live mode; Polymarket-only needs no Kalshi key; SportsMeld is always required |
| `POLYMARKET_PRIVATE_KEY` | unset | Wallet's own key for signing Polymarket orders. Live mode needs this or `POLYMARKET_SESSION_KEY` |
| `POLYMARKET_SESSION_KEY` | unset | Session key (can trade, never withdraw); signs instead of the private key when both are set. Requires `POLYMARKET_WALLET_ADDRESS` |
| `POLYMARKET_WALLET_ADDRESS` | unset | Wallet the bot trades for. Required with a session key (its Deposit Wallet). With the wallet private key: required for a legacy Proxy or Safe wallet (accounts created before May 4, 2026); empty means the key's own Deposit Wallet |
| `POLYMARKET_FILL_CONFIRMATION` | `CONFIRMED` | Book Polymarket fills once on-chain trades are `CONFIRMED` (final) or `MINED` (faster) |
| `POLYMARKET_MAX_GAME_HOURS` | `5` | Polymarket entries stop this long after the scheduled start |
| `POLYMARKET_MIN_DAILY_VOLUME_USD` | `1000` | Minimum 24-hour Polymarket volume for entries |
| `KALSHI_FEE_PRECISION_DOLLARS` | `0.01` | Precision Kalshi rounds each order's fee up to; `0.0001` for direct members |
| `BREAK_EVEN_MIN_HOLD_SECONDS` | `5.0` | How long a position is held before a break-even exit is allowed |
| `PENDING_EXIT_STALE_SECONDS` | `15.0` | Release a pending exit this old when no component still tracks its order, so exit checks resume |
| `STALE_EXIT_BID_MAX_AGE_SECONDS` | `30.0` | Oldest stale book whose last bid stop-loss and timeout exits may still use |
| `MAKER_EXITS_ENABLED` | `false` | Convergence and break-even exits first rest a post-only sell at the ask instead of selling at the bid (see [STRATEGY.md](STRATEGY.md#maker-exits)) |
| `MAKER_EXIT_TIMEOUT_SECONDS` | `5` | Seconds (1–30) before a resting maker exit expires (Kalshi) or is cancelled by the bot (Polymarket); the remainder then sells at the bid |
| `POLYMARKET_MAKER_EXITS_ENABLED` | `true` | Maker exits on Polymarket, independent of `MAKER_EXITS_ENABLED`; `false` always sells at the bid (see [POLYMARKET.md](POLYMARKET.md#trading)) |
| `POLYMARKET_ORDER_HEARTBEATS_ENABLED` | `true` | Live only: send order heartbeats every 5 s, so the CLOB cancels all of the wallet's resting orders within 10–15 s if the bot stops |
| `PINNODDS_PLAN` | `stream` | Pinnodds plan behind the key: `stream`, `pro_sse` or `scale` (plans with the SSE drop stream). At engine start the plan is read from the key's account (`/panel/api/me`) and used instead, with a warning if this setting disagrees; this value applies only when the account cannot be read or its plan is not recognised. A plan without the SSE stream (Trial) or an expired one stops startup with an upgrade/renew message. Sets the REST budget and what it is spent on (see [SIGNAL_VERIFICATION.md](SIGNAL_VERIFICATION.md#pinnodds-upstream-health)). On `stream` it is available entirely to live sport boards: no `/health`, gap backfill, per-event snapshots or entry verification. On `pro_sse` and `scale` it covers all of them, with part of each second kept for `/health` |
| `PINNODDS_DATA_SILENCE_SECONDS` | `180` | After this long without an odds data frame on the drop stream, `/health` is checked |
| `PINNODDS_PLAN_DETECTION` | `true` | Read the plan from the key's account at engine start (one request, not counted against the REST budget's windows the bot tracks); `false` always uses `PINNODDS_PLAN` |
| `PINNODDS_VOLLEYBALL_BOARD_REFRESH_SECONDS` | `60` | `pro_sse` and `scale` only: how often the live volleyball board (`/kit/v1/markets?sport_id=14`) is fetched. Stream alerts file volleyball and handball together under sport 10 "Other" with no sub-sport label; an alert is treated as volleyball only when its event is on that board, and an alert for an unknown event triggers an early refresh (at most every 10 s). On `stream` the board has no schedule (see `PINNODDS_STREAM_BOARD_MIN_GAP_SECONDS`) |
| `PINNODDS_STREAM_BOARD_MIN_GAP_SECONDS` | `60` | `stream` only: live sport boards (the plan's only odds REST use) are fetched at startup and then only when an alert names a game they do not list, at most this often per sport |
| `PINNODDS_CONNECT_TIMEOUT_SECONDS` | `5` | Total SSE establishment/error-body deadline; independent of the established stream read-idle timeout |
| `PINNODDS_STREAM_IDLE_SECONDS` | `180` | Reconnect the drop stream after this long without any bytes; the kill switch stops trading if it stays silent for this plus `DISCONNECT_GRACE_SECONDS`. Pinnodds does not document stream keep-alives, so a quiet market can be this silent; the feed stats report `idle_timeout_count` and `keepalive_comments`, and the first idle reconnect with no keep-alive seen logs a warning |
| `PINNODDS_SSE_URL` | `https://pinnodds.com/odds-drop` | Live drop stream; streams drops of 5% or more (Pinnodds default). Append `?min_drop=N` (floor 1) to change the threshold |
| `KELLY_FRACTION` | `0.25` | Fraction of full settlement Kelly used to size entries, in (0, 1]. The bankroll is read from the accounts (see `MAX_TOTAL_EXPOSURE`) |
| `MAX_ENTRY_TO_BID_DEPTH_RATIO` | `0.5` | Maximum combined held quantity, pending buys and new entry relative to best-bid depth |
| `URGENT_EXIT_MAX_SLIPPAGE_CENTS` | `2` | Maximum distance below the current best bid for each urgent sell attempt; zero uses the best bid only |
| `MAX_URGENT_EXIT_EXPOSURE` | `100` | Pause all new entries when unresolved urgent-exit quantity at entry cost reaches this dollar amount, scaled by deployment allocation; the affected market is always blocked |
| `URGENT_EXIT_ALERT_SECONDS` | `5` | Alert after an urgent exit remains unresolved for this many seconds |
| `MAX_TOTAL_EXPOSURE` | `1000` | Not a limit you set for live trading. The bankroll and total-exposure cap are the trading accounts' equity (cash plus open positions, summed over Kalshi and Polymarket), read at startup and on every reconciliation (`RECONCILIATION_INTERVAL_SECONDS`). This value is used only until the first read and, in shadow mode, as the paper exchange's starting balance (paper equity adds the shadow ledger's realized P&L) |
| `MAX_CORRELATED_EXPOSURE` | `300` | Maximum exposure grouped by underlying event |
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
| `MIN_DAILY_VOLUME` | `10000` | Kalshi: minimum contracts traded on the market in the last 24 hours (`volume_24h_fp`). Polymarket uses `POLYMARKET_MIN_DAILY_VOLUME_USD` |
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

`PositionManager` passes every entry through the portfolio engine (`src/strategy/portfolio_risk.py`) while holding its reservation lock, counting filled positions and pending orders on both venues. The engine can approve, shrink or reject an entry:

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

`MAX_CORRELATED_EXPOSURE` (above) is the sixth exposure cap. Exposure for a Polymarket entry is grouped under the game's Kalshi event when it has one, otherwise under the Pinnacle event, so the same game on both venues shares one limit.

See `config.py` for the complete list, validation rules, endpoint settings, rate limits, fee assumptions, and kill-switch thresholds.

## Entry submission concurrency

`ENTRY_SUBMISSION_CONCURRENCY` defaults to `2` and accepts only `1` or `2`.
It limits concurrent entry processing across distinct markets, independently
of `MAX_CONCURRENT_ORDERS` (outstanding reserved orders). Entries for the same
market are serialized; exits have a dedicated worker. Batch mode uses one entry
slot. Use `1` for a latency baseline; compare burst queue delay, rate limiting,
and uncertain execution outcomes before retaining `2` in live operation.

## Diagnostic logging

`LOG_QUEUE_CAPACITY=4096` bounds the shared background console/file logging
queue. Producers never wait for a sink; overflow is dropped and counted.
`LOG_SAMPLE_BURST=10` permits the first ten INFO/DEBUG messages per call site in
each `LOG_SAMPLE_WINDOW_SECONDS=1` window. Warnings and errors bypass sampling,
but still obey the queue bound. Sampling keys are capped at 2,048. Positive
values are required. `/status.diagnostic_logging` and
`latency_scalp_logging_*` metrics expose sampled, overflow, enqueued, emitted,
sink-error and shutdown-drop counts, queue depth, capacity and listener state.
These best-effort diagnostic logs never replace transactional trading records.

## Kalshi exchange shards

Orders use the authoritative `exchange_index` from market metadata. Unknown
or malformed routing rejects submission instead of assuming shard 0. The
index is saved with the order intent and capital reservation before queueing;
cancellation recovers it from saved orders or an authoritative order read.
Portfolio reads remain aggregated across shards.

Fund the required exchange shard and configured subaccount before trading.
The bot does not transfer funds automatically. Balance breakdown amounts are
dollars; the aggregate balance is cents. Restricted keys without a breakdown
use explicitly scoped balance reads for discovered shards. Entries cannot use
another shard's cash, and missing funding evidence prevents admission.
These funding checks apply to live submissions; paper mode retains its
synthetic bankroll behavior.

`KALSHI_ORDER_GROUP_ID` remains a single configured group. Its server-reported
shard must match each entry; markets on other shards are rejected rather than
submitted without the configured protection. Configure a group on the shard
you intend to trade. The kill switch targets that group's actual shard. Exits
omit the entry group so a triggered group cannot prevent reducing inventory.

Single order creates/cancels use independent write budgets per nonzero shard,
including the urgent-exit token reserve. Other writes retain the unscoped
budget. Rate-limit diagnostics include `shard_writes`; cash diagnostics include
`kalshi:<exchange_index>` buckets. After metadata discovers a new shard, its
balance must be observed before entries there can be admitted.
