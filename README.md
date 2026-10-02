# LatencyScalp

[![CI](https://github.com/adi99/LatencyScalp/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/adi99/LatencyScalp/actions/workflows/ci.yml)
[![coverage](coverage.svg)](https://app.codecov.io/gh/adi99/LatencyScalp)
[![Python](https://img.shields.io/badge/python-3.13+-blue.svg)](https://www.python.org/downloads/)

LatencyScalp is an asynchronous Python bot for sports-market latency arbitrage on Kalshi. It consumes Pinnacle-derived moneyline updates from the Pinnodds SSE feed, maps each event to the corresponding Kalshi markets, estimates fair outcome probabilities, and buys contracts when the expected edge remains attractive after fees and execution constraints.

The bot is designed around conservative failure behavior: ambiguous event matches, stale order books, markets near closing, insufficient liquidity, and breached risk limits are rejected rather than guessed through.

> [!CAUTION]
> This software can place real-money orders in `OPERATING_MODE=live`. Trading can lose money, and software safeguards cannot eliminate execution, liquidity, API, or market risk. Start in shadow or demo mode, inspect the logs, and independently verify the strategy and configuration before enabling live trading.

## How it works

```text
Pinnodds SSE update
        |
        v
Normalize event and remove bookmaker vig
        |
        v
Match the event to Kalshi tickers with SportsMeld
        |
        v
Read fresh Kalshi WebSocket order books
        |
        v
Calculate edge after estimated round-trip fees
        |
        v
Apply liquidity, staleness, scoring, and exposure checks
        |
        v
Queue a limit buy and reconcile exchange fills
        |
        v
Exit on convergence, stop loss, lost edge, break-even, or timeout
```

For example, if Pinnacle's vig-adjusted probability is 60% and the corresponding Kalshi YES ask is 52 cents, the edge to settlement is approximately 8%. Positions are sold at the bid within `MAX_HOLD_TIME_SECONDS` rather than held to settlement, so the bot also subtracts the current bid/ask spread: with a 51-cent bid the realizable edge is about 7%, and with a 47-cent bid it is only about 3%. The bot then subtracts estimated round-trip Kalshi fees and only considers the entry if the remaining edge passes `MIN_EDGE_THRESHOLD`.

Kalshi's taker fee for an order is `M × 0.07 × contracts × P × (1 − P)`, where M is the series' fee multiplier (1 for most markets). The bot reads each series' `fee_type` and `fee_multiplier` from Kalshi when it builds the market index, and applies any event-level override. `quadratic` series charge makers nothing, `quadratic_with_maker_fees` charges makers 0.25 of the taker rate, and `quadratic_with_combo_maker_fees` 0.5. Markets with `flat` fees are priced from a table the API does not expose, so they are not entered. If a series' fees cannot be read, its markets use the configured `KALSHI_FEE_COEFFICIENT`. Fees are rounded up per order to the account's balance precision (1¢, or $0.0001 for direct members; see [Kalshi fee rounding](https://docs.kalshi.com/getting_started/fee_rounding)). In the 7% example the exit is modelled at 59 cents, so a round trip costs about 3.4 cents per contract in a large order ($1.75 + $1.70 for 100 contracts) and 4 cents for a single contract (2 cents each way after rounding). About 3.5% of edge remains (3% for a single contract), so with the default 5% threshold this example is rejected. Near 50 cents an entry needs roughly 8.5 cents of realizable edge in a large order, or 9 cents for a single contract. The edge is first screened with the unrounded per-contract fee, then checked again with the rounded fees of the sized order, so small orders that the rounding makes unprofitable are rejected.

The strategy is long-only and all new entries buy YES contracts at the ask, including three-outcome football events. NO buys are rejected during evaluation, queue validation, executor admission, and API submission. Exits sell held YES contracts at the bid. NO sells are also rejected, and NO positions or pending NO exits are not registered for exit monitoring. An alert still evaluates both mapped teams: YES-only entry does not restrict evaluation to the outcome whose odds dropped.

## Features

- Asynchronous Pinnodds SSE and Kalshi WebSocket processing.
- Event and team matching through the SportsMeld entity-resolution API, resolved in the background so it never slows the odds path.
- Vig removal and fresh probability calculation on every odds update.
- Freshness, spread, depth, volume, and market-close guards.
- Fee-aware edge and expected-profit calculations.
- Selective opportunity ranking under a limited write-token budget.
- Atomic position sizing with per-market, total, and correlated exposure limits. Sizes use fractional settlement Kelly, which assumes the whole premium can be lost: the stop loss normally caps a scalp's loss, but a score or injury can gap the price through it.
- Non-blocking order queue with UUID client order IDs and duplicate protection.
- Fill, terminal-order, open-order, and exchange-position reconciliation.
- Explicit exchange lifecycle gating for exchange status, maintenance, feed loss, and authentication failures. A market that Kalshi closes, settles, closes early, or deactivates blocks new entries on that market only; exits there remain allowed.
- Exact cost-basis accounting across partial fills and exits.
- Automatic convergence, stop-loss, break-even, and timeout exits.
- Circuit breakers, operational kill switches, metrics, and structured logging.
- Dedicated-subaccount execution with a Kalshi order-group circuit breaker.
- Authenticated local control plane with readiness, status, Prometheus, pause, and kill endpoints.
- Exit-only safe shutdown that does not abandon known exchange exposure.

## Architecture

The main process is orchestrated by `LatencyBot` in `main.py`.

| Area | Main files | Responsibility |
| --- | --- | --- |
| Application lifecycle | `main.py`, `config.py` | Startup, configuration, background tasks, signal handling, and shutdown |
| Kalshi integration | `src/kalshi/async_client.py`, `src/kalshi/websocket.py`, `src/kalshi/auth.py` | REST requests, authentication, subscriptions, local order books, order updates, and fills |
| Pinnodds feed | `src/pinnacle/sse.py`, `src/pinnacle/sports.py` | SSE connection, payload adaptation, event state, and callback dispatch |
| Market matching | `src/matching/` | Kalshi index, Pinnodds normalization, and SportsMeld event and side matching |
| Trading strategy | `src/strategy/` | Exchange lifecycle, edge calculation, opportunity ranking, execution, positions, and exits |
| Safety and operations | `src/utils/` | Order-book guards, liquidity checks, kill switches, circuit breakers, retries, logging, and metrics |
| Verification | `tests/`, `scripts/` | Automated unit tests and focused connectivity/integration checks |

### Market-mapping pipeline

Pinnodds and Kalshi name the same game differently: Pinnodds says "San Diego Padres" where Kalshi says "San Diego". Matching is delegated to [SportsMeld](https://sportsmeld.arbitragex.pro/docs), a hosted entity-resolution API.

The mapping pipeline performs three stages:

1. Build an in-memory index of open Kalshi head-to-head markets, grouped into one fixture per game.
2. Validate and normalize the Pinnodds event, convert its start time, and remove vig.
3. Ask SportsMeld which Kalshi game the event is, then which Kalshi outcome each team is.

SportsMeld is a remote, rate-limited service, so it is never called while an odds update is being processed. The first update for a new game is queued and skipped. A background task batches queued events, asks SportsMeld, and stores the ticker mapping; later updates for that game use the stored mapping and rebuild probabilities from the fresh odds. Every doubtful answer is rejected rather than guessed: no match, more than one candidate game, a same-day doubleheader that start times cannot separate, or a team that does not resolve to exactly one distinct outcome.

Only game-winner series are matched (Kalshi spread, total, prop, and futures markets cannot be priced from a moneyline). Pinnodds sports SportsMeld does not support (MMA, boxing, golf, esports) are filtered out.

Queued entries are checked again by the executor and immediately before every HTTP submission attempt, after rate-limit waits. An entry must still have its original intent and capital reservation, fit within `OPPORTUNITY_TTL_SECONDS`, and pass current signal, mapping, order-book, and fee-adjusted edge checks at its original limit price. Rejected unsent entries release their reservations; an uncertain earlier HTTP attempt stays available for reconciliation. Exit orders bypass these entry checks.

Pinnodds freshness uses upstream `alerted` timestamps and `age_s` when supplied, preserving the oldest source time for cached outcomes. Old or invalid source alerts are rejected before updating the cache. Receipt time is recorded separately and serves as the fallback only when the feed provides no source age or timestamp.

On the first full-game moneyline alert, the connected feed fetches a complete Pinnodds REST snapshot in the background (`/kit/v1/details`, which must report the live board). The snapshot supplies the two-way or three-way structure; SSE alerts do not need an `outcome_count` field. Subsequent two-way NVP alerts can infer the opponent's probability. Three-way books retain their draw requirement through side updates and price expiry, and unusable books trigger a fresh snapshot. REST data must pass the documented freshness-header and event-identity checks. Failed fetches leave the event uninitialized and retry on later alerts after a cooldown. REST access is required on the Pinnodds plan.

REST requests have no default pacing delay (`PINNODDS_SNAPSHOT_MIN_INTERVAL_SECONDS=0`). Before buying, the bot validates the cached signal; if it is stale, it immediately fetches a snapshot and waits for verification. A failed fetch gets one retry after `PINNODDS_SNAPSHOT_RETRY_DELAY_SECONDS` (default 0.05 seconds / 50 ms). A successful refresh goes straight through current mapping, order-book, edge and reservation checks to submission. If both attempts fail, the bot does not buy. Pre-buy refreshes return to the original entry rather than dispatching duplicate strategy callbacks. HTTP 429 responses respect `Retry-After`; authentication failures retain their longer cooldown. Cached, usable events need no REST call. Network response time still contributes to execution latency. Fetching is bounded and deduplicated per event, and replay stays offline. Matching requests invalidated by an index refresh cannot cache a rejection from the obsolete request.

See `src/matching/README.md` for the matching model and maintenance guidance.

### betfair-odds verification

Pinnacle signals can be cross-checked against [betfair-odds](https://betfair-odds.com/docs), which relays Betfair exchange prices. Betfair is a second sharp price: before a buy, the matching betfair-odds event's no-vig probability for the same outcome must also show an edge over the Kalshi ask after the current spread (`BETFAIR_ODDS_MIN_EDGE`, default -0.02). A betfair-odds price below that means betfair-odds contradicts the signal. The small negative default tolerates a Betfair book that is priced but still catching up with Pinnacle, so `enforce` blocks only clearer disagreements; set 0 for the strict rule.

`BETFAIR_ODDS_VERIFICATION_MODE` controls the effect:

| Mode | Behavior |
| --- | --- |
| `off` | Disabled. Always the case without `BETFAIR_ODDS_API_KEY`: the bot then uses Pinnodds only, whatever mode is set |
| `observe` | Every check is recorded; entries are never blocked (default when the key is set) |
| `enforce` | Entries betfair-odds actively contradicts (`betfair_odds_disagrees`: it prices the outcome and shows no edge) are rejected at decision time and again before every submission attempt. Missing data never blocks: a sport betfair-odds does not cover (rugby, volleyball), a league or event it does not list, a stale feed, a suspended market, or a thin book lets the trade through |

Prices stream over a single WebSocket subscribed to the in-play `live` feed only, as Pinnodds prices stream over its live SSE stream; there is no REST polling. The default `BETFAIR_ODDS_WS_URL` is betfair-odds' live-only stream (`wss://betfair-odds.com/betfair/live/v1/stream`, documented p50 ~52 ms); plans allow one connection. `BETFAIR_ODDS_WS_MODE=full` (default) sends whole events so team names always arrive on the socket; `delta` sends smaller frames, but an event first seen in a delta cannot be matched until it is resent. Verification reads only the local cache, so it adds no network wait to the buy path. A feed is trusted once its snapshot arrives, while the socket is connected and has delivered a frame within `BETFAIR_ODDS_MAX_AGE_SECONDS` (the server pings every 30 s), and while betfair-odds does not flag the feed stale.

Events are matched by sport, start time within `BETFAIR_ODDS_START_TOLERANCE_MINUTES`, and both team names. Shared words alone do not match ("Manchester United" is not "Manchester City"), while abbreviations do ("LA Lakers", "Djokovic N."). Two-way Pinnacle moneylines compare against betfair-odds `MONEY_LINE` (or a two-runner `MATCH_ODDS`); three-way soccer compares against `MATCH_ODDS` with the draw. Every runner's back/lay mid is normalized to remove the exchange overround, and each needs `BETFAIR_ODDS_MIN_LIQUIDITY` stake at both prices and a back/lay gap within `BETFAIR_ODDS_MAX_SPREAD`.

Anything doubtful is unverified with a reason rather than guessed: `unsupported_sport` (rugby, volleyball), `no_betfair_odds_event`, `ambiguous_event`, `stale_feed`, `suspended`, `no_comparable_market`, `runner_not_found`, `incomplete_book`, `thin_book`, `wide_book`, `no_kalshi_quote`, and `betfair_odds_disagrees`. Results are captured as `betfair_odds_verification` events with betfair-odds' probability, its divergence from Pinnacle, and betfair-odds' edge, attached to the order's execution context, and counted under `betfair_odds` in `/status`. Run in `observe` first and review how often betfair-odds agrees. Even in `enforce` mode a suspended or missing betfair-odds book never blocks. A book that is priced but still catching up with Pinnacle is tolerated down to `BETFAIR_ODDS_MIN_EDGE`; one lagging further can still disagree and reject a real signal.

### Latency from Pinnacle price change to Kalshi buy result

[Pinnodds' comparison page](https://pinnodds.com/#compare) advertises **30–150 ms typical push latency** from a Pinnacle price change. This is a provider claim, not a measurement of this deployment or a guaranteed total execution time. The [Kalshi Create Order V2 reference](https://docs.kalshi.com/api-reference/orders/create-order-v2) documents order results but does not give a fixed request/response latency.

For an event whose moneyline and SportsMeld mapping are already cached:

```text
Total = Pinnodds feed latency + additional delivery delay
      + bot checks/persistence + execution queue/ranking wait
      + Kalshi rate-limit wait + Kalshi order request/response
```

There is no default REST pacing delay, and a usable cached signal requires no Pinnodds REST call. The selective execution loop wakes on new opportunities; its default 100 ms interval is a fallback cadence, not a mandatory sleep before every buy. Backlogs can add further delay.

**Illustrative calculation only — the bot and HTTP timings below are assumed, not benchmarked.** Assume the advertised push range applies to the selected feed, no additional delivery or rate-limit delay, 20 ms for bot checks/persistence, a 0–100 ms ranking allowance with no backlog, and 200 ms for a successful Kalshi order round trip:

| Path for an already mapped event | Added Pinnodds verification time assumed | Alert receipt → Kalshi result | Pinnacle change → Kalshi result |
| --- | --- | --- | --- |
| Fresh cached moneyline | 0 ms | 220–320 ms | **250–470 ms** |
| Stale book; first REST refresh succeeds | 200 ms | 420–520 ms | **450–670 ms** |
| First refresh fails; retry succeeds | 200 ms failed attempt + 50 ms retry wait + 200 ms successful attempt | 670–770 ms | **700–920 ms** |

For example, the cached path is `(30–150) + 20 + (0–100) + 200 = 250–470 ms`. A failed snapshot retry is delayed by `PINNODDS_SNAPSHOT_RETRY_DELAY_SECONDS` (default **50 ms**); successful verification proceeds directly through the remaining checks to submission. Actual HTTP durations, queues and throttling must replace the assumed numbers above. If verification fails twice, or the entry expires or loses its edge, there is no buy result to time.

New games also need a complete snapshot, the default **1-second SportsMeld batching delay**, matching API responses, and a subsequent usable update after matching. They are excluded from the cached-path estimate; the wait for that next update has no fixed bound.

The bot trades in-play events only. It connects to Pinnodds' live drop stream `/odds-drop`; the [API documentation](https://pinnodds.com/docs) states that live updates arrive within ~200 ms. Configuration rejects the prematch stream, and any alert or snapshot marked prematch (`event_type: "prematch"`, `is_live: false`, or a prematch `X-Data-Board`) is dropped before it can trigger REST work, counted as `prematch_rejected` in the feed statistics.

The endpoint here is **receipt of the Kalshi IOC order result**. Its `fill_count` reports immediate fills; an IOC can fill fully, partially, or not at all. Measure source timestamp → alert receipt → decision → submission → result/fill, and report P50/P95/P99 for the actual deployment. The existing pipeline and order-ack metrics cover portions of this path, not a complete source-to-fill benchmark. These example totals do not establish that the bot will beat a Kalshi price update.

### Alert and order timing observations

`LatencyTracker` links each eligible side candidate to its original Pinnodds alert ID, odds-version hash, source time, local receipt clocks, ticker/side, fair probability, intended quantity and initial approved price. The context travels through ranking, reservations, order metadata and fills. Later signal verification is recorded separately and never replaces the original alert context. REST snapshot bootstrap preserves the triggering SSE receipt identity.

Two first-observed milestones are tracked against that original signal:

- **Gap closed:** the current ask and spread leave less than `MIN_EDGE_THRESHOLD` after rounded round-trip fees, or expected profit per contract falls below `MIN_PROFIT_AFTER_FEES`, for the original intended quantity.
- **Converged:** the Kalshi midpoint reaches within `CONVERGENCE_THRESHOLD_CENTS` below the original fair value or passes it. This observation is separate from the executable-bid and net-profit checks required for an actual exit.

`Latency observation` logs contain decision, queue admission, each actual SDK attempt, attempt failure, HTTP response, order result, verification and committed-fill boundaries. SDK-attempt timing begins after token waits and submission validation, and retries receive separate attempt numbers. Fill observations retain local WebSocket receipt, processing time, exchange execution time and exchange order/fill IDs separately. Fills discovered by REST reconciliation have no invented WebSocket receipt time.

Local durations must use monotonic clocks from the same process; exchange timestamps and local wall clocks remain separate. The tracker reconstructs the receipt-time local book from recent accepted updates when available. Otherwise `book_timeline_start` identifies a handler-time or decision-time baseline; that partial coverage cannot establish what happened before the baseline. Snapshots/deltas rejected by the book manager do not become price observations. Sequence gaps, unready books, disconnects and missing pre-decision history mark comparisons uncertain, and a reconnect does not resume an old signal's comparison.

The book callback adds no network or database waits. Defaults bound active signals to 512 with a 120-second lifetime, recent book samples and stage events to 4096 each, per-signal book history to 64, and the publication queue to 1024. A worker persists observations in `latency_signals` and `latency_observations`, independently of optional event capture. These tables are created by the existing ledger migration. Overflow and publication failures mark evidence incomplete; the status report also identifies a truncated rolling window.

Order intent and original signal context are saved with reservations. Before each SDK attempt, submission intent is committed to the ledger, followed by fresh validation and the actual HTTP boundary. Failure to persist that intent prevents a new submission; an earlier uncertain attempt remains reserved for reconciliation. This extra database commit contributes to the measured alert-to-submission latency. Fill timing and the observed book coverage are committed in the same transaction as the fill and position changes. Duplicate fill IDs and observation IDs are idempotent. Terminal counts must agree with locally applied fills before an order is considered finalized. Process clock IDs prevent comparing monotonic timestamps across restarts.

`/status` exposes `latency_timing`, including P50/P95/P99 and sample counts for alert-to-decision, decision/queue-to-HTTP, attempt-to-response, alert-to-first/final-fill and alert-to-gap-closed. `/metrics` exports the corresponding `latency_scalp_<stage>_<percentile>_ms` and sample gauges, order outcome counts, observed fill rate, and dropped/publication-failure counts. Empty distributions are `null` in JSON; exported zero gauges must be read together with their sample count. This is a bounded current-process view. Use the ledger report for evidence across restarts:

```powershell
.\.venv\Scripts\python.exe scripts/latency_report.py --database-url "sqlite+aiosqlite:///data/ledger.db" --run-id YOUR_RUN_ID --output latency-report.json
```

Supply the actual configured database URL. The command queries existing tables without initializing the bot or submitting orders. `--limit-signals` defaults to the most recent 512 signals; every observation for each selected signal is read. Omit `--run-id` to inspect multiple runs. Missing tables require running the existing migration first.

Order outcomes are `filled_before_gap`, `filled_after_gap`, `mixed_partial_fills`, `unfilled`, `uncertain`, `pending`, `rejected`, and `shadow`. Individual partial fills retain their own classifications. Unfinalized partial orders, missing local fill receipts, unavailable receipt-time books, disconnects, and incompatible process clocks prevent a confident order classification. An HTTP acknowledgement alone never counts as a fill or proves an order was unfilled. Fill-to-gap ordering describes what this process observed. Exchange fill and book timestamps are compared separately when both exist; neither comparison proves that Pinnacle caused Kalshi's reaction. `fair_minus_fill_cents` is gross price advantage against the original fair value, not realized profit after fees.

### Fixed entry limits and staged latency validation

Ranked entries retain their original approved limit and cannot increase their original quantity. A fresh ask above that limit rejects the candidate. A lower ask can execute at a better price under the same limit. The executor rejects a price above the original signal's cap and rechecks current signals and executable depth after token waits and retry backoff. IOC orders keep the same limit and client order ID across retries, following Kalshi's [V2 order API](https://docs.kalshi.com/api-reference/orders/create-order-v2). Fill observations use the documented [user fill stream](https://docs.kalshi.com/websockets/user-fills).

Validate changes in this sequence:

1. Run offline replay and regression checks: `python -m pytest -q tests/test_latency_evidence.py tests/test_latency_tracker.py tests/test_event_driven_exits.py tests/test_terminal_order_reconciliation.py`. Tests cover YES/NO fills on either side of a book reaction, partial fills, fill-before-ack, retries, duplicate messages, gaps, restart recovery, and atomic fill/evidence rollback at every transaction checkpoint.
2. Collect a shadow run with real feeds and no submissions. Confirm original signal IDs, receipt-time book coverage, gap milestones, shadow order outcomes, and zero evidence drops/failures. Shadow mode cannot measure actual alert-to-fill latency.
3. Collect a demo run using the existing demo configuration and restricted sizing. Require reconciled terminal counts, actual fill samples, and separately reported local/exchange ordering. Inspect the ledger report for that run. Demo latency describes the demo environment.
4. Advance through the existing tiny-production and production stages only after measuring the target deployment. The deployment CLI accepts `--require-latency-evidence`, `--latency-min-signals`, `--latency-min-fills`, `--latency-max-uncertain-fraction`, and `--latency-max-p95-ms`. These optional gates require stage-appropriate samples and complete evidence in addition to existing health/reconciliation checks; failure uses the existing rollback path. Set sample requirements and a latency budget from measured targets. Allow enough observation time before requesting a gated promotion; a fresh process without samples fails the gate.

Implementation and offline tests do not establish a live speed advantage. Shadow/demo collection and deployment are separate operational steps.

### Entry path

Before an entry is queued, the bot requires:

- A SportsMeld-verified match, resolved before the update is evaluated.
- Trusted close-time metadata and enough time before market close.
- A ready, structured, and sufficiently fresh WebSocket order book. A book is fresh while it changes or while later orderbook messages keep arriving on the same connection within `ORDERBOOK_STALENESS_SECONDS`, so a market that has not yet reacted to Pinnacle is still tradable. Books from a lost connection age out and ignore deltas until the new connection resends a snapshot.
- An exit-adjusted edge (fair value minus ask minus the current spread) above `MIN_EDGE_THRESHOLD` after estimated fees.
- Acceptable volume, depth, and bid/ask spread.
- Positive expected profit after fees.
- Available per-position, total, and correlated exposure capacity.
- A passing opportunity score when selective execution is enabled.

Queued orders reserve risk capacity before they fill. This prevents concurrent signals from sizing against the same available exposure.

### Exit path

Open positions are checked immediately after Kalshi WebSocket order-book snapshots and deltas, with `EXIT_MONITOR_INTERVAL` as a periodic fallback for timeouts and recovery. Updates wake a single exit worker rather than submitting orders from the WebSocket callback; bursts are coalesced and pending exits suppress duplicate sells. This follows Kalshi's [snapshot-then-delta stream](https://docs.kalshi.com/websockets/orderbook-updates). Exit triggers are evaluated in this order:

1. Stop loss: the executable bid fell `MAX_LOSS_CENTS` below the bid recorded at entry (or below the entry price, if lower). The spread paid on entry is not counted as a loss. Positions restored from the exchange have no recorded entry bid and are measured from the entry price.
2. Timeout: contracts held for `MAX_HOLD_TIME_SECONDS`. Each add to a position is tracked as its own lot, so only lots that reached the limit are sold; contracts added later keep their full hold window.
3. Convergence: the Kalshi mid price reached (or passed) within `CONVERGENCE_THRESHOLD_CENTS` of the Pinnacle target and selling at the bid meets `MIN_NET_PROFIT_DOLLARS` after round-trip fees. There is no minimum hold for convergence; fresh executable quotes and the existing liquidity checks are still required.
4. Break-even/profit-taking: a small qualifying profit exists after `BREAK_EVEN_MIN_HOLD_SECONDS`.
5. Edge gone: the live Pinnacle fair value, minus the current spread, is no more than `EDGE_GONE_EXIT_CENTS` above the current bid, so holding has no remaining upside. This catches Pinnacle reversals without waiting for the stop loss, sells only the quantity available at the bid, and does not wait for the minimum hold. Convergence and break-even take precedence when they also apply.

The target follows the latest fresh Pinnacle price for the event on every check. When no fresh price is available, the last known target is kept.

Stop-loss and timeout exits may sell only the quantity available at the visible bid. Missing liquidity is reported and retried; it is never counted as a completed exit.

## Requirements

- Python 3.13 or later is required by the supported Kalshi async SDK.
- A Kalshi API key ID and RSA private key.
- A Pinnodds API key with access to the configured SSE endpoint.
- A SportsMeld API key on an active plan.
- Network access to the selected Kalshi and Pinnodds endpoints.

Install dependencies:

```bash
python --version  # must report Python 3.13+
python -m venv .venv
# Windows: .venv\Scripts\activate
# macOS/Linux: source .venv/bin/activate
python -m pip install -r requirements.txt
```

Virtual environments are machine-specific. Recreate `.venv` after moving or
copying the project; do not reuse one created under another Python installation.

## Configuration

Copy the example environment file and edit it:

```bash
# macOS/Linux
cp .env.example .env

# PowerShell
Copy-Item .env.example .env
```

At minimum, configure:

```env
SECRET_PROVIDER=environment
KALSHI_DEMO_API_KEY_ID=your-demo-key-id
KALSHI_DEMO_PRIVATE_KEY=./kalshi-demo-private-key.pem
PINNODDS_API_KEY=your-pinnodds-key
SPORTSMELD_API_KEY=your-sportsmeld-key
OPERATING_MODE=shadow
INSTANCE_ROLE=writer
```

Relative private-key and log paths are resolved from the project directory.

Important settings:

| Variable | Default | Purpose |
| --- | ---: | --- |
| `OPERATING_MODE` | `shadow` | `live`, `demo`, `shadow`, or `replay` |
| `INSTANCE_ROLE` | `writer` | `writer` owns the lease; `standby` is exchange-monitoring-only |
| `SPORTS_TO_MONITOR` | `soccer,tennis,basketball,ice_hockey,american_football,baseball,rugby,volleyball` | All eight SportsMeld sports; comma-separated sports requested from Pinnodds |
| `SPORTSMELD_API_KEY` | unset | SportsMeld token; required except in replay mode |
| `SPORTSMELD_REQUESTS_PER_SECOND` | `3` | Set to your plan's limit (Bettor 3, Scout 15) |
| `SPORTSMELD_MAX_EVENTS_PER_SOURCE` | `50` | Set to your plan's limit (Bettor 50, Scout 500); larger slates are split across requests |
| `SPORTSMELD_NO_MATCH_RETRY_SECONDS` | `3600` | How long an unmatched event waits before SportsMeld is asked again |
| `MIN_EDGE_THRESHOLD` | `0.05` | Minimum edge per contract after round-trip fees for the sized order |
| `KALSHI_FEE_PRECISION_DOLLARS` | `0.01` | Precision Kalshi rounds each order's fee up to; `0.0001` for direct members |
| `BREAK_EVEN_MIN_HOLD_SECONDS` | `5.0` | How long a position is held before a break-even exit is allowed |
| `MAX_POSITION_SIZE` | `100` | Maximum contracts associated with one market |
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
| `MAX_BID_ASK_SPREAD` | `0.05` | Maximum accepted spread in dollars |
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

### Durable transactional ledger

Every fill is committed in one database transaction. The transaction records the unique exchange fill and inbox event, all completed fill-effect checkpoints, order state, exact position cost lots, capital reservations, daily net P&L and fees, the trade record, and pending outbox work. The fill is added to the in-memory duplicate cache only after that commit succeeds. After a crash, the executor restores its caches from the database and replays any fill that was never committed.

The ledger is mandatory: there is no JSON P&L store or in-memory-only fill-processing fallback. Startup discards process-local caches, restores SQL state, and then verifies it against Kalshi. Position reconciliation accepts only the current `ticker`, signed `position_fp`, and `market_exposure_dollars` schema; legacy position fields fail closed.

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

### Continuous reconciliation

Live mode also runs a reconciliation daemon every five seconds. Each cycle waits for Kalshi's user-data validation timestamp, then compares open orders, positions, recent fills, reservations, balance, and portfolio value with the durable ledger. Missing fills with known durable order intent are replayed idempotently. API lag is recorded separately from recoverable drift; any caught-up position/order/fill divergence or invalid account equity blocks new entries immediately while exits remain enabled. Every cycle and discrepancy is stored in the reconciliation tables for operator review.

### Single writer and deterministic replay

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

### Exchange-native risk controls

Live mode fails configuration unless it is assigned a dedicated Kalshi subaccount and an existing order group. Every order carries both identifiers. At startup, the bot verifies that the group is enabled and its rolling 15-second contract limit matches `KALSHI_ORDER_GROUP_CONTRACT_LIMIT`; reconciliation polls the group thereafter. A triggered or mismatched group permanently puts that process in exit-only mode.

The local hard-risk gate additionally limits open-order notional, open-order count, contracts matched per minute, and rolling turnover. Fill activity is reconstructed from the transactional ledger after restart, so restarting does not replenish these rolling allowances. These checks never prevent position-reducing sells.

Create the group in the dedicated subaccount before live startup and configure its returned ID. Use a subaccount-restricted API key when possible. Do not reset a triggered group while the old process is running; investigate the trigger, reconcile, then restart deliberately.

### Control plane and observability

When enabled, the service binds to `CONTROL_PLANE_HOST:CONTROL_PLANE_PORT` and exposes:

| Endpoint | Method | Authentication | Meaning |
| --- | --- | --- | --- |
| `/healthz` | GET | none | Process is alive |
| `/readyz` | GET | none | Credentials/feeds/books/reconciliation permit entries |
| `/metrics` | GET | none | Prometheus text exposition |
| `/status` | GET | none | Positions, orders, risk utilization, feed age, mode, and alerts |
| `/pause` | POST | bearer token | Reversibly stop entries and discard queued entries |
| `/resume` | POST | bearer token | Resume only if no hard halt is active |
| `/kill` | POST | bearer token | Trigger the Kalshi order group, cancel resting orders, and remain exit-only |

Example operator command:

```bash
curl -X POST http://127.0.0.1:9090/kill \
  -H "Authorization: Bearer $CONTROL_PLANE_TOKEN"
```

Prometheus gauges and `/status` alerts cover reconciliation drift, unmanaged positions, fill conflicts, sequence gaps, feed age, repeated API errors, rejection spikes, daily-loss utilization, pipeline/order-ack P95 and P99 latency, unresolved exit-only exposure, persistence failures, and disk space. Newly active alerts are also logged at critical level. Logs include the process `strategy_run_id` and add order/fill/event correlation fields on the corresponding execution paths.

`OPERATING_MODE` is the only execution switch.

## Running

Validate the configuration first:

```bash
python config.py
```

Start the bot:

```bash
python main.py
```

Keep `OPERATING_MODE=shadow` during initial testing. Use Kalshi's demo environment with:

```env
OPERATING_MODE=demo
```

Production submission requires the explicit `OPERATING_MODE=live` setting plus the existing subaccount, order-group, and control-plane validations.

Follow the log on PowerShell:

```powershell
Get-Content logs/bot.log -Wait
```

Or on macOS/Linux:

```bash
tail -f logs/bot.log
```

Startup initializes the Kalshi connection and market index before opening the Pinnodds feed. It also subscribes to order and fill updates, reconciles existing exchange state, restores exit monitoring, and starts the cache, statistics, selective-execution, and kill-switch tasks.

## Testing

### Verifiability

Every push and pull request to `main` runs the complete test suite on Python 3.13 with line coverage. CI enforces 100% coverage for `config.py` and `main.py` and a 66% repository floor. It publishes the exact pass rate and coverage in the GitHub Actions run summary, and retains JUnit XML, Cobertura XML, and browsable HTML coverage reports for 30 days. Codecov reports project and changed-line coverage on GitHub; the repository-native badge above shows the verified `main` result even though this repository is private.

The verification workflow requires no trading credentials and makes no exchange submissions.

### Test Coverage

Current coverage is automatically measured and reported by [Codecov](https://app.codecov.io/gh/adi99/LatencyScalp) on every commit. CI verifies that the badge checked into the repository is within 0.3 percentage points of the measured total, avoiding the unauthenticated `unknown` response returned by Codecov's badge endpoint for a private repository. Measured coverage varies by about 0.1 points between Linux and Windows and between runs, so an exact match is not required. Regenerate the badge with `python scripts/coverage_quality.py coverage.xml --badge coverage.svg`.

**Coverage Details:**
- **Repository threshold**: 66% enforced by CI
- **Enforced component thresholds**: `config.py` 100%, `main.py` 100%
- **Next component target**: raise `src/` from 75.3% to above 90%
- **Patch coverage target**: 70% for new changes
- **Excluded from metrics**: `tests/` and `scripts/` directories

**View detailed coverage:**
- [Codecov Dashboard](https://codecov.io/gh/adi99/LatencyScalp) - Interactive coverage visualization
- [CI Artifacts](https://github.com/adi99/LatencyScalp/actions/workflows/ci.yml) - Download HTML coverage reports from recent runs (30-day retention)

To generate coverage locally:

```bash
python -m pytest --cov=. --cov-report=html
# Open htmlcov/index.html in your browser
```

Run the automated test suite:

```bash
python -m pytest
```

Useful focused checks include:

```bash
python scripts/test_connection.py
python scripts/test_kalshi_websocket.py
python scripts/test_sportsmeld.py
python scripts/test_sse_integration.py
python scripts/verify_implementation.py
```

Some scripts require valid credentials and make external API connections. Review a script before running it against a production account.

## Safe shutdown

Ctrl+C, SIGTERM, and kill-switch shutdown block new entries and discard unsent buys. Already-submitted orders are reconciled while the Kalshi stream and exit monitor remain active. Shutdown does not flush fresh buys.

If positions or uncertain orders remain, the bot stays in exit-only mode until they are resolved. Stops and timeouts can sell partial visible bid liquidity; missing liquidity is reported and retried, not treated as a successful exit. Repeated `Shutdown incomplete` warnings require operator attention.

Do not force-kill the process merely because shutdown is taking longer than expected. Force-killing stops fill tracking and exit management and can leave exchange exposure unmanaged. Confirm positions and open orders directly on Kalshi if manual intervention is necessary.

`TradeExecutor.stop()` and `emergency_stop()` return a risk report. Callers embedding the executor must keep the event loop, exchange stream, and exit monitor alive whenever `safe_to_disconnect` is false; `LatencyBot` implements this lifecycle.

## Kill switches and circuit breakers

The bot can stop admitting new positions when it detects conditions such as:

- Excessive daily loss.
- Repeated API failures.
- Too many unmapped events.
- A high stale-order-book rate.
- Excessive mapping latency.
- Pinnodds disconnection or stale messages.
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

## Docker

The included Compose configuration mounts the log directory and private key into the container:

```bash
docker compose up --build
```

Before starting it, create `.env` and place the private key at the path expected by `docker-compose.yml`. The supplied container uses the endpoint selected by your environment; Docker does not add a separate safety layer, so keep `OPERATING_MODE=shadow` until live execution is intentional.

## Troubleshooting

### Configuration validation fails

Run `python config.py` and address every reported error. Demo and production credentials use separate `KALSHI_DEMO_*` and `KALSHI_PROD_*` names. Production must use a container secret mount or the OS credential store; see [DEPLOYMENT.md](DEPLOYMENT.md) for rotation, immutable builds, staged promotion, and automatic rollback.

Portfolio admissions enforce cross-event concentration, strategy budgets, volatility
and drawdown sizing, loss cooldowns, fee/turnover budgets, and settlement risk. See
[PORTFOLIO_RISK.md](PORTFOLIO_RISK.md) for the sizing order, netting rules, metadata
contract, durable state, and operational metrics.

### No events are matched

Not every Pinnodds event has a corresponding Kalshi market. A new game is not traded on its first update while SportsMeld resolves it, which normally takes a second or two.

If matches are missing, check the log for `No Kalshi market for ... : <reason>`. The reasons are `no_kalshi_fixture` (Kalshi lists no game for that sport and date), `no_match` (SportsMeld found no counterpart), `ambiguous_event`, `ambiguous_doubleheader`, `side_assignment`, `market_type_mismatch` (a two-way feed against a three-way Kalshi market or the reverse), and `unusable_name`. `python scripts/test_sportsmeld.py` verifies your key and plan against the live API; a 401/403 means the token is wrong or has no active plan.

### Order book is not ready or is stale

The bot intentionally has no REST fallback entry path. It waits for a valid WebSocket snapshot and rejects entries when the local book is stale, resynchronizing, malformed, too shallow, or too wide.

### Circuit breaker opens

Inspect preceding errors for invalid feed messages, mapping failures, Kalshi connectivity problems, or an unhealthy market index. The breaker attempts recovery after its configured timeout.

### Shutdown does not finish

The process is retaining connectivity because positions, submitted orders, or unresolved fills remain. Read the `Shutdown incomplete` message, inspect the Kalshi account, and restore liquidity or intervene manually rather than assuming the exposure is gone.

## Additional documentation

- `GETTING_STARTED.md` — abbreviated setup walkthrough; some examples may lag the current implementation.
- `SETUP_GUIDE.md` — detailed environment and credential setup.
- `RUN_BOT_GUIDE.md` — operational examples and troubleshooting.
- `KALSHI_COMPLIANCE.md` — exchange-specific considerations.
- `src/matching/README.md` — detailed mapping-pipeline design.
- [SportsMeld API reference](https://sportsmeld.arbitragex.pro/docs) — the matching service.

Documentation and example performance figures are not guarantees of profitability or future results.
