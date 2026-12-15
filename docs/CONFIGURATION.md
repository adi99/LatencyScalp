# Configuration

Key settings you're most likely to change. For complete list, see `config.py`. Run `python config.py` to validate.

Dashboard **Setup → Settings** overrides `.env` on next engine start.

## Mode and Storage

| Setting | Default | Description |
| --- | --- | --- |
| `OPERATING_MODE` | `shadow` | `live`, `shadow`, or `replay` |
| `KALSHI_ORDERBOOK_CAPTURE_ENABLED` | `false` | Record every Kalshi order-book message in the ledger so `replay` mode can rebuild books. In-play markets send around 1,000 messages a second; recording them slows the engine enough to drop the Kalshi WebSocket and adds about 1 KB per message to the ledger. Turn it on only for a short session you intend to replay. |
| `SECRET_PROVIDER` | `environment` | `environment`, `keyring`, or `file` (live rejects environment) |
| `INSTANCE_ROLE` | `writer` | `standby` for monitor-only |

The SQLite ledgers are under the project's `data` directory. Live trading uses
`ledger.db`, and paper trading uses `ledger-shadow.db`. If you previously used
a custom ledger path, stop the engine and restore a verified copy of the ledger
to the corresponding project path before removing the old URL setting.

## Feeds and Matching

| Setting | Default | Description |
| --- | --- | --- |
| `SPORTS_TO_MONITOR` | 8 major sports | Add `esports` for CS2, Dota 2, LoL, Valorant. Kalshi order books are followed only for these sports. |
| `KALSHI_MARKET_HORIZON_HOURS` | `24` | Follow Kalshi games starting within this many hours; games already in progress stay followed. Each followed market streams every book update, so games listed days ahead add load without trading. The index rebuild (every 10 minutes) adds games as they come into range. `0` follows every open game. Dashboard: **Setup → Settings**. |
| `PINNODDS_PLAN` | `stream` | `stream`, `pro_sse`, or `scale` |
| `PINNODDS_WS_OBSERVER_ENABLED` | `false` | Compare raw WebSocket and SSE receipt times. Requires Pinnodds WebSocket access and event capture. |
| `PINNODDS_ENTRY_MAX_AGE_SECONDS` | `5` | Maximum Pinnacle price age for entries |
| `SPORTSMELD_PLAN` | `bettor` | `bettor`, `scout`, or `custom` |
| `BETFAIR_ODDS_VERIFICATION_MODE` | `observe` with an API key | `off` or `observe`. Legacy `enforce` loads as `observe`. |
| `BETFAIR_ODDS_PLAN_DETECTION` | `true` | Read the key's plan from betfair-odds `/betfair/v1/me` at engine start. The timing observer starts only with WebSocket access (Pro + WS, Scale, the WS add-on, or the 3-day `trial_demo`). Pinnodds' plan is read the same way, and its 3-day `trial_demo` counts as Pro + SSE. |
| `DEVIG_METHOD` | `power` | `power`, `multiplicative`, `additive`, `shin` |

## Entry Thresholds

| Setting | Default | Description |
| --- | --- | --- |
| `MIN_EDGE_THRESHOLD` | `0.05` | Minimum net edge per contract (after fees) |
| `MIN_PROFIT_AFTER_FEES` | `0.01` | Minimum modeled net profit per contract |
| `MAX_BID_ASK_SPREAD` | `0.03` | Maximum spread for entries |
| `MIN_ORDERBOOK_DEPTH` | `50` | Minimum book depth |
| `MIN_DAILY_VOLUME` | `9000` | Minimum contracts traded per market in the last 24 hours |
| `ORDERBOOK_STALENESS_SECONDS` | `2.0` | Maximum book age |

## Entry Sizing

Set **Entry sizing** under **Setup → Settings → Strategy settings** and choose **Save for next restart**. Both modes use available cash, excluding open contracts.

| Setting | Default | Description |
| --- | --- | --- |
| `ENTRY_SIZING_MODE` | `quarter_kelly` | **Quarter-Kelly** (`quarter_kelly`), **Half-Kelly** (`half_kelly`), **Full Kelly** (`full_kelly`) or **Fixed cash percentage** (`fixed_cash_percent`). Every entry records all three Kelly sizes for comparison. |
| `FIXED_ENTRY_CASH_FRACTION` | `0.01` (1%) | **Cash per entry (%)** budgets this share of available cash per buy in fixed mode, including the entry fee. |
| `MAX_ENTRY_BANKROLL_FRACTION` | `1.0` (100%) | **Max bankroll per entry (%)** caps the fee-inclusive buy budget in the Kelly modes. |

Enter a percentage from **0.01% to 100%** in the dashboard. In `.env`, use a fraction from `0.0001` to `1`. For example, enter `3` in the dashboard or set `FIXED_ENTRY_CASH_FRACTION=0.03` in `.env` for 3%. See [how the bot sizes entries and how to read the cash figures](STRATEGY.md#entry-sizing).

## Exits

| Setting | Default | Description |
| --- | --- | --- |
| `MAX_HOLD_TIME_SECONDS` | `60.0` | Timeout exit, unless Pinnacle's live price still shows an edge over the bid; then held up to 5 minutes |
| `MAX_LOSS_CENTS` | `5` | Stop loss distance |
| `BREAK_EVEN_MIN_HOLD_SECONDS` | `5.0` | Minimum hold before break-even exit |
| `MAKER_EXITS_ENABLED` | `false` | Try post-only sells first |
| `URGENT_EXIT_MAX_SLIPPAGE_CENTS` | `2` | Max slippage for urgent exits |

## Risk Limits

| Setting | Default | Description |
| --- | --- | --- |
| `MAX_DAILY_LOSS` | `500` | Daily loss limit |
| `MAX_TOTAL_EXPOSURE` | `1000` | Shadow starting balance. Live position sizing uses available Kalshi cash. |
| `MAX_EVENT_EXPOSURE` | `300` | Per event |
| `MAX_LEAGUE_EXPOSURE` | `600` | Per league |
| `MAX_SPORT_EXPOSURE` | `800` | Per sport |
| `MAX_OPEN_ORDER_NOTIONAL` | `500` | Open entry orders |
| `MAX_OPEN_ORDER_COUNT` | `10` | Max open orders |

## Control Plane

| Setting | Default | Description |
| --- | --- | --- |
| `CONTROL_PLANE_ENABLED` | `false` | Required in live mode |
| `CONTROL_PLANE_HOST` | `127.0.0.1` | Listen address |
| `CONTROL_PLANE_PORT` | `9090` | Listen port |
| `LOG_LEVEL` | `INFO` | Logging level |

For detailed descriptions and additional settings, see [CONFIGURATION.md source](../config.py).
