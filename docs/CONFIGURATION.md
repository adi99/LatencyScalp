# Configuration reference

The settings you are most likely to change. `config.py` has the complete list and validation rules; run `python config.py` to validate. `.env.example` lists only the credentials and `OPERATING_MODE`: leave everything else unset to use its default, and add a line only for a setting you mean to change. Dashboard **Setup → Settings** overrides `.env` on the next engine start.

Settings marked **(fixed)**, plus `BETFAIR_ODDS_MIN_EDGE` (`0.02`), are constants in `config.py` (`FIXED_IN_CODE`) and are not read from `.env`; edit `config.py` to change them. Startup warns if one is still set in the environment.

## Mode and storage

| Variable | Default | Purpose |
| --- | ---: | --- |
| `OPERATING_MODE` | `shadow` | `live`, `shadow` or `replay` |
| `SECRET_PROVIDER` | `environment` | `environment`, `keyring` or `file`. Live mode rejects `environment` |
| `SHADOW_PAPER_TRADING` | `true` | Shadow fills against a paper exchange; `false` records orders without filling them |
| `LEDGER_DATABASE_URL` | `sqlite+aiosqlite:///./data/ledger.db` | Live ledger, on a local disk |
| `SHADOW_LEDGER_DATABASE_URL` | `sqlite+aiosqlite:///./data/ledger-shadow.db` | Shadow ledger; must differ from the live one |
| `SHADOW_KALSHI_LATENCY_MS` | `20` (fixed) | Paper round trip until a live run has 20 acknowledgement samples |
| `SHADOW_LATENCY_PERCENTILE` | `95` (fixed) | Percentile of the latest live run's acknowledgements used as the paper round trip |
| `INSTANCE_ROLE` | `writer` | `standby` monitors only and cannot trade |
| `EVENT_CAPTURE_ENABLED` | `true` | Record inputs and decisions for analytics and replay |

## Feeds and matching

| Variable | Default | Purpose |
| --- | ---: | --- |
| `SPORTS_TO_MONITOR` | the eight SportsMeld sports | `soccer,tennis,basketball,ice_hockey,american_football,baseball,rugby,volleyball`; add `esports` to trade CS2, Dota 2, LoL and Valorant ([esports](STRATEGY.md#esports)) |
| `PINNODDS_PLAN` | `stream` | `stream`, `pro_sse` or `scale`. Read from the account at startup; this applies only when that fails ([plans](SIGNAL_VERIFICATION.md#pinnodds-upstream-health)) |
| `PINNODDS_SSE_URL` | `https://pinnodds.com/odds-drop` | Drop stream (drops of 5%+); append `?min_drop=N` to change the threshold |
| `PINNODDS_ENTRY_MAX_AGE_SECONDS` | `5` | Oldest Pinnacle price an entry may use ([price age](STRATEGY.md#pinnacle-price-age)) |
| `SPORTSMELD_PLAN` | `bettor` | `bettor`, `scout` or `custom` (custom needs the `SPORTSMELD_CUSTOM_*` limits) |
| `ESPORTS_TEAM_ALIASES_FILE` | `data/esports-team-aliases.json` | Esports team-name aliases; reloaded every 5 s |
| `CONTRACT_RULES_FILE` | `data/contract-rules.json` (fixed) | Payout-rule reviews; entries need one ([CONTRACT_RULES.md](CONTRACT_RULES.md)) |
| `VERIFIED_PRICE_MAX_AGE_SECONDS` | `1` (fixed) | Maximum age of the REST or Betfair price an entry needs |
| `BETFAIR_ODDS_VERIFICATION_MODE` | `observe` with a key, else `off` | `off`, `observe` or `enforce` ([Betfair](SIGNAL_VERIFICATION.md#betfair-verification)) |
| `PINNACLE_MIN_LIMIT` | `0` | Minimum Pinnacle max stake for an entry; `0` disables. `PINNACLE_MIN_LIMIT_BY_SPORT` sets it per sport |
| `PINNACLE_MIN_NVP_MOVE` | `0` | Minimum rise in the no-vig probability since the previous alert; `0` disables |
| `DEVIG_METHOD`, `DEVIG_METHOD_THREE_WAY` | `power` | Vig removal: `power`, `multiplicative`, `additive` or `shin` |
| `DEVIG_CHECK_METHOD_THREE_WAY` | `multiplicative` | Second method a three-way entry must also clear; `off` disables |
| `MAX_PINNACLE_OVERROUND` | `1.10` | Reject books whose implied probabilities sum higher (`MIN_PINNACLE_OVERROUND`, `0.98`, is the floor) |

## Entries and sizing

| Variable | Default | Purpose |
| --- | ---: | --- |
| `MIN_EDGE_THRESHOLD` | `0.05` | Minimum net edge per contract after the spread and both fees |
| `MIN_PROFIT_AFTER_FEES` | `0.01` | Minimum modeled net profit per contract |
| `MAX_BID_ASK_SPREAD` | `0.03` | Widest spread for entries and convergence or break-even exits |
| `KELLY_FRACTION` | `0.25` (fixed) | Fraction of full Kelly; the bankroll is the account's equity |
| `MAX_ENTRY_TO_BID_DEPTH_RATIO` | `0.5` | Held, pending and new quantity as a share of best-bid depth |
| `MIN_ORDERBOOK_DEPTH` | `50` | Minimum book depth for entries and ordinary exits |
| `MIN_DAILY_VOLUME` | `10000` | Minimum contracts traded on the market in 24 hours |
| `ORDERBOOK_STALENESS_SECONDS` | `2.0` | Oldest book allowed for trading |
| `MARKET_STALENESS_BUFFER_SECONDS` | `300` | No entries this close to a market's close |
| `ENTRY_SUBMISSION_CONCURRENCY` | `2` | Concurrent entries across markets (`1` or `2`) |
| `EXECUTION_*` | see [EXECUTION_VALUE.md](EXECUTION_VALUE.md) | Execution-model assumptions |
| `KALSHI_FEE_PRECISION_DOLLARS` | `0.01` | Fee rounding; `0.0001` for direct members |

## Exits

| Variable | Default | Purpose |
| --- | ---: | --- |
| `MAX_HOLD_TIME_SECONDS` | `60.0` | Sell after this long |
| `MAX_LOSS_CENTS` | `5` | Stop-loss distance per contract |
| `BREAK_EVEN_MIN_HOLD_SECONDS` | `5.0` | Hold before a break-even exit |
| `EMPTY_BID_STOP_GRACE_SECONDS` | `2.0` | How long an empty bid side must last before it breaches the stop |
| `MAKER_EXITS_ENABLED` | `false` | Try a post-only sell before selling at the bid ([maker exits](STRATEGY.md#maker-exits)) |
| `MAKER_EXIT_TIMEOUT_SECONDS` | `5` | Lifetime of a resting maker exit (1–30) |
| `URGENT_EXIT_MAX_SLIPPAGE_CENTS` | `2` | Furthest below the best bid an urgent sell attempt reaches |
| `MAX_URGENT_EXIT_EXPOSURE` | `100` | Unresolved urgent-exit exposure that blocks all entries |
| `URGENT_EXIT_ALERT_SECONDS` | `5` | Alert after an urgent exit stays unresolved this long |

## Risk limits

| Variable | Default | Purpose |
| --- | ---: | --- |
| `MAX_DAILY_LOSS` | `500` | Stop entries after this UTC-day net loss |
| `MAX_TOTAL_EXPOSURE` | `1000` | Shadow's paper starting balance; live uses the account's equity |
| `MAX_CORRELATED_EXPOSURE` | `300` (fixed) | Exposure per underlying event |
| `MAX_EVENT_EXPOSURE`, `MAX_LEAGUE_EXPOSURE`, `MAX_SPORT_EXPOSURE` | `300`, `600`, `800` | Gross dollars per event, league and sport |
| `MAX_OPEN_ORDER_NOTIONAL`, `MAX_OPEN_ORDER_COUNT` | `500`, `10` | Open entry orders |
| `MAX_CONTRACTS_PER_MINUTE`, `MAX_TURNOVER_DOLLARS` | `250`, `5000` | Rolling trading-rate limits |
| `MAX_FEE_BUDGET_DOLLARS` | `100` | Fees allowed per `TURNOVER_WINDOW_SECONDS` (a day) |
| `CONSECUTIVE_LOSS_LIMIT`, `CONSECUTIVE_LOSS_COOLDOWN_SECONDS` | `3`, `300` | Losing exits in a row that pause entries, and for how long |
| `KILL_SWITCH_ENABLED` | `true` | Operational and loss kill switches ([RELIABILITY.md](RELIABILITY.md#kill-switches-and-circuit-breakers)) |
| `EXECUTION_QUALITY_ENABLED` | `true` | Suspend entries when measured execution breaches the `EXECUTION_QUALITY_*` limits |

## Kalshi account and control plane

| Variable | Default | Purpose |
| --- | ---: | --- |
| `KALSHI_SUBACCOUNT`, `KALSHI_ORDER_GROUP_ID` | `0`, unset | Optional dedicated subaccount (1–63) and order group, used only as a pair |
| `KALSHI_ORDER_GROUP_CONTRACT_LIMIT` | `100` | The group's expected 15-second contract limit |
| `CONTROL_PLANE_ENABLED` | `false` | Local operator HTTP service; required in live mode |
| `CONTROL_PLANE_HOST`, `CONTROL_PLANE_PORT` | `127.0.0.1`, `9090` | Where it listens |
| `CONTROL_PLANE_TOKEN` | unset | Bearer token for `/pause`, `/resume` and `/kill` |
| `LOG_LEVEL`, `LOG_FILE` | `INFO`, `./logs/bot.log` | Diagnostic logging |

Orders are routed to each market's Kalshi exchange shard. Fund the shard (and subaccount) you trade before signals arrive: the bot never transfers funds.
