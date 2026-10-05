# LatencyScalp

[![CI](https://github.com/adi99/LatencyScalp/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/adi99/LatencyScalp/actions/workflows/ci.yml)
[![coverage](coverage.svg)](https://app.codecov.io/gh/adi99/LatencyScalp)
[![Python](https://img.shields.io/badge/python-3.13+-blue.svg)](https://www.python.org/downloads/)

LatencyScalp is an asynchronous Python bot for sports-market latency arbitrage on Kalshi. It consumes Pinnacle-derived moneyline updates from the Pinnodds SSE feed, maps each event to the corresponding Kalshi markets, estimates fair outcome probabilities, and buys contracts when the expected edge remains attractive after fees and execution constraints.

The bot is designed around conservative failure behavior: ambiguous event matches, stale order books, markets near closing, insufficient liquidity, and breached risk limits are rejected rather than guessed through.

> [!CAUTION]
> This software can place real-money orders in `OPERATING_MODE=live`. Trading can lose money, and software safeguards cannot eliminate execution, liquidity, API, or market risk. Start in shadow or demo mode, inspect the logs, and independently verify the strategy and configuration before enabling live trading.

## Local trading dashboard

A local web dashboard provides overview, active positions, orders, executed exit
history and live updates, plus credential setup, sports/settings and pause/resume.
Saved configuration applies on engine restart. The dashboard runs independently. See
[dashboard setup and accounting semantics](dashboard/README.md) for installation,
local access, synthetic preview, and data availability limitations.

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

Positions are sold at the bid within `MAX_HOLD_TIME_SECONDS` rather than held to settlement, so the gap between Pinnacle's fair value and the Kalshi ask is not all profit. The bot buys at the ask and models the exit at the bid after Kalshi reprices, so it subtracts the current bid/ask spread and then estimated round-trip Kalshi fees. The entry is considered only if the remaining edge passes `MIN_EDGE_THRESHOLD`:

```text
realizable edge = fair probability − ask − (ask − bid)
net edge        = realizable edge − entry fee − exit fee     (per contract)
enter only if     net edge ≥ MIN_EDGE_THRESHOLD  and  ask − bid ≤ MAX_BID_ASK_SPREAD
```

Kalshi's taker fee for an order is `M × 0.07 × contracts × P × (1 − P)`, where M is the series' fee multiplier (1 for most markets). The bot reads each series' `fee_type` and `fee_multiplier` from Kalshi when it builds the market index, and applies any event-level override. `quadratic` series charge makers nothing, `quadratic_with_maker_fees` charges makers 0.25 of the taker rate, and `quadratic_with_combo_maker_fees` 0.5. Markets with `flat` fees are priced from a table the API does not expose, so they are not entered. If a series' fees cannot be read, its markets use the configured `KALSHI_FEE_COEFFICIENT`. Entries and exits are both priced as taker orders. Fees are rounded up per order to the account's balance precision (1¢, or $0.0001 for direct members; see [Kalshi fee rounding](https://docs.kalshi.com/getting_started/fee_rounding)). The fee peaks at 50 cents (1.75¢ per contract each way) and falls toward the extremes (0.63¢ at 10 or 90 cents).

#### Worked example

Three alerts, each for 100 contracts, with the defaults (`MIN_EDGE_THRESHOLD=0.05`, `MAX_BID_ASK_SPREAD=0.03`). The exit is modelled at the ask plus the realizable edge, and the exit fee is charged at that price. Figures come from the bot's own `FeeCalculator`.

| | A: rejected, edge too small | B: accepted | C: rejected, spread too wide |
| --- | ---: | ---: | ---: |
| Pinnacle fair probability (vig removed) | 60% | 65% | 66% |
| Kalshi YES bid / ask | 51¢ / 52¢ | 51¢ / 52¢ | 49¢ / 53¢ |
| Gap to settlement (fair − ask) | 8¢ | 13¢ | 13¢ |
| − spread | −1¢ | −1¢ | −4¢ |
| = realizable edge | 7¢ | 12¢ | 9¢ |
| Modelled exit price | 59¢ | 64¢ | 62¢ |
| Entry fee, 100 contracts | $1.75 | $1.75 | $1.75 |
| Exit fee, 100 contracts | $1.70 | $1.62 | $1.65 |
| − fees per contract | −3.45¢ | −3.37¢ | −3.40¢ |
| **Net edge per contract** | **3.55¢** | **8.63¢** | **5.60¢** |
| Decision | Below 5¢ threshold | **Buy 52¢ limit** | Spread 4¢ > 3¢ cap |

- **A** is a real 8-point mispricing, but the spread and fees consume more than half of it.
- **B** clears the threshold by 3.6¢. The bot sends an IOC limit buy at 52¢. If Kalshi then reprices so that its mid reaches the 65% target and selling at the bid is net profitable, the position exits on convergence. At a 64¢ bid that is about +$8.63 on 100 contracts after both fees. Otherwise it exits on stop loss (bid 5¢ below the 51¢ entry bid), edge gone, break-even, or the 60-second timeout.
- **C** passes the fee check but is refused by the spread cap. A 4¢ spread is paid in full, because the bot buys at the ask and must sell into the bid; a book that wide in-play usually means thin, nervous liquidity that will not absorb a fast exit.

Fee rounding matters for small orders. A single contract pays 2¢ each way after rounding (4¢ round trip), so B nets 8¢ and A only 3¢. The edge is first screened with the unrounded per-contract fee, then checked again with the rounded fees of the sized order, so small orders that the rounding makes unprofitable are rejected.

Near 50 cents an entry therefore needs about 8.5 cents of realizable edge (9 for a single contract). With the spread capped at 3 cents, that means Kalshi's ask must lag Pinnacle's fair value by roughly 9.5–11.5 cents. Away from 50 cents the fee hurdle is lower, but prices also move fewer cents per unit of news.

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

Pinnodds freshness uses upstream `alerted` timestamps and `age_s` when supplied, preserving the oldest source time for cached outcomes. Old or invalid source alerts are rejected before updating the cache. Receipt time is recorded separately; missing source timestamps/ages are rejected rather than replaced by receipt time. SSE delivers filtered drop alerts, not every price movement. A recent alert is evidence of a recent signal, not proof that no later unreported change occurred.

When `BETFAIR_ODDS_API_KEY` is configured, Pinnodds REST bootstrap and stale-signal refresh are disabled for the sports betfair-odds carries. Rugby and volleyball, which betfair-odds does not carry, keep both, because their two- or three-way structure can only come from Pinnodds REST. Pinnodds SSE supplies the fresh signal; the Betfair WebSocket cache supplies independent price or suspension confirmation and winner-market structure. Missing or stale streamed signals still reject entry. The separate REST entry verification below stays on in `observe` mode and is off by default only in `enforce` mode, unless `PINNODDS_REST_VERIFICATION_ENABLED` is set explicitly.

Without a Betfair key, on the first full-game moneyline alert, the connected feed fetches a complete Pinnodds REST snapshot in the background (`/kit/v1/details`, which must report the live board). The snapshot supplies the two-way or three-way structure; SSE alerts do not need an `outcome_count` field. Subsequent two-way NVP alerts can infer the opponent's probability. Three-way books retain their draw requirement through side updates and price expiry, and unusable books trigger a fresh snapshot. REST data must pass board-health and event-identity checks. `X-Data-Age-Ms` describes the newest data on the board, not this event. REST snapshots retain `board_age_seconds` and `observation_received_at` for diagnostics, with unknown price-update times. They seed event structure but cannot dispatch a fresh signal or refresh cached price ages. Soccer NVP alerts can instead price one outcome directly without a snapshot. Two-way NVP alerts can supply a recent probability after bootstrap; three-way prices require source-time evidence for every outcome. Quiet books may therefore remain unavailable. Failed fetches leave the event uninitialized and retry on later alerts after a cooldown. Pinnodds REST access is also required when REST entry verification is enabled (the default unless betfair-odds is in `enforce` mode).

REST requests have no default pacing delay (`PINNODDS_SNAPSHOT_MIN_INTERVAL_SECONDS=0`). Before buying, the bot validates the cached signal; if it is stale and no Betfair key is configured, it immediately fetches a snapshot and waits for verification. With a Betfair key, stale streamed signals are rejected immediately. A failed fetch gets one retry after `PINNODDS_SNAPSHOT_RETRY_DELAY_SECONDS` (default 0.05 seconds / 50 ms). A successful REST response alone cannot rescue an expired signal because it has no documented event-level price timestamp. Buying remains blocked until qualifying timestamped source data arrives. Pre-buy refreshes return to the original entry rather than dispatching duplicate strategy callbacks. HTTP 429 responses respect `Retry-After`; authentication failures retain their longer cooldown. Cached, usable events still receive the separate REST entry check when enabled. Network response time still contributes to execution latency. Fetching is bounded and deduplicated per event, and replay stays offline. Matching requests invalidated by an index refresh cannot cache a rejection from the obsolete request.

`PINNODDS_REST_VERIFICATION_ENABLED` defaults to `true`, except with `BETFAIR_ODDS_VERIFICATION_MODE=enforce`, where it defaults to `false`: enforce mode blocks every entry Betfair cannot confirm against a fresh price, from its local cache without a network request on the buy path. `observe` mode never blocks, so REST verification stays on there. An explicit `true` or `false` overrides the default. When enabled, it requires a healthy `/kit/v1/details` observation in entry submission validation, including each retry after rate-limit waits. It does not dispatch a new signal or overwrite SSE caches. The original timestamped SSE signal must remain fresh. The lower of its fair probability and the REST-derived probability must still pass the sized fee-adjusted edge check against the current Kalshi book. Betfair enforcement remains independent.

`PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS=1.0` bounds the request including lock waits, and rejects board-age plus request duration above that budget. Missing markets, wrong identities, incomplete three-way prices, prematch data, unhealthy boards, throttling and timeouts reject entry without a verification retry. No successful REST result is reused for another validation. Observation time, request duration, board age and fair probability are attached to execution context; `source_updated_at` remains unknown. Board-age headers describe the newest board data and have coarse precision: this is snapshot confirmation, not proof of a per-price publication time. Replay never performs this network check. Set the flag to `false` to retain the previous streamed-signal-only submission behavior.

### Pinnacle stake limit

Each `/odds-drop` alert carries `limit`, Pinnacle's maximum stake on the alerted selection at the new price ([Pinnodds](https://pinnodds.com/blog/pinnacle-max-bet-limit-explained)). A drop on a market Pinnacle takes size on is stronger evidence than the same drop on a small-limit market. The bot records the limit as `pinnacle_limit` (with `pinnacle_limit_outcome` and the configured `pinnacle_min_limit`) on every captured strategy evaluation, and as `pinnacle_limit` in each latency signal's context. REST snapshot books have no alert and record `null`.

`PINNACLE_MIN_LIMIT` (default `0`, disabled) rejects entries whose triggering alert's limit is below the minimum, with reason `pinnacle_limit_below_minimum`; while enabled, alerts without a usable limit are rejected as `pinnacle_limit_missing` rather than guessed. `PINNACLE_MIN_LIMIT_BY_SPORT` overrides the minimum per sport and accepts the same sport names as `SPORTS_TO_MONITOR`. The check runs at decision time on the alert that produced the signal. Limits are in the feed's units, and live limits are much lower than prematch ones, so choose thresholds from shadow-mode data rather than published prematch examples.

The limit also orders selective execution. When several opportunities are queued, each is ranked by its `total_score` plus `PINNACLE_LIMIT_RANK_WEIGHT × limit / largest queued limit`, so the move Pinnacle backs with the most money gains the full bonus and an unknown limit gains none. Because limits are compared only with each other, no unit or scale is assumed. Admission is unchanged: an opportunity must still reach `MIN_OPPORTUNITY_SCORE` on `total_score` alone. With the default weight of `0.2`, a 0.75 score on the largest limit ranks ahead of a 0.80 score on a small one, but not ahead of a 0.96. Scored-opportunity captures include `pinnacle_limit`.

### Pinnacle no-vig move

A price can drop because Pinnacle widened its margin rather than changed its opinion; then the no-vig price (`nvp`) barely moves. Alerts give `nvp` only after the drop, so the bot remembers each event outcome's last no-vig probability (`1 / nvp`, for up to 10,000 outcomes) and records the signed change since the previous alert as `pinnacle_nvp_move`, on strategy evaluations and latency signals. Every alert updates this history, including alerts on games still awaiting a SportsMeld match.

`PINNACLE_MIN_NVP_MOVE` (default `0`, disabled) rejects entries whose alerted outcome's no-vig probability rose by less than the minimum, including moves in the opposite direction, with reason `pinnacle_nvp_unmoved`. It skips only drops known to be margin changes: the first alert on an outcome has no earlier value to compare, records `null`, and is not blocked, because that first move is often the largest one. Re-processing the same alert, such as a retried cached alert, reports its original move. The move is measured against the previous alert on that outcome, which may be some time earlier because the stream only reports drops.

See `src/matching/README.md` for the matching model and maintenance guidance.

### betfair-odds verification

Pinnacle signals can be cross-checked against [betfair-odds](https://betfair-odds.com/docs), which relays Betfair exchange prices. Betfair is a second sharp price: before a buy, the matching betfair-odds event's no-vig probability for the same outcome must also show an edge over the Kalshi ask after the current spread and estimated round-trip Kalshi fees (`BETFAIR_ODDS_MIN_EDGE`, default `0`). A betfair-odds price below that means betfair-odds contradicts the signal. The default requires Betfair to imply at least break-even after costs. Pinnacle independently requires `MIN_EDGE_THRESHOLD` (default `0.05`); set `BETFAIR_ODDS_MIN_EDGE=0.05` to require the same positive edge from both sources.

`BETFAIR_ODDS_VERIFICATION_MODE` controls the effect:

| Mode | Behavior |
| --- | --- |
| `off` | Disabled. Without `BETFAIR_ODDS_API_KEY`, non-enforce modes fall back to Pinnodds only. Explicit `enforce` requires a key and fails configuration validation without one |
| `observe` | Every check is recorded; entries are never blocked (default when the key is set) |
| `enforce` | Applies to the sports betfair-odds carries (soccer, tennis, basketball, ice hockey, American football, baseball). Requires affirmative verification at decision time and before every submission attempt. Missing, stale, suspended, unsupported, ambiguous, invalid, or contradictory Betfair data blocks buying. |

Prices stream over a single WebSocket subscribed to the in-play `live` feed only, as Pinnodds prices stream over its live SSE stream; there is no REST polling. The default `BETFAIR_ODDS_WS_URL` is betfair-odds' live-only stream (`wss://betfair-odds.com/betfair/live/v1/stream`, documented p50 ~52 ms); plans allow one connection. `BETFAIR_ODDS_WS_MODE=full` (default) sends whole events so team names always arrive on the socket; `delta` sends smaller frames and supplies event identity through `head`; `new=true` resets any previous rows, metadata and quote timestamps for that ID. Verification reads only the local cache, so it adds no network wait to the buy path. A feed is trusted once its snapshot arrives, while the socket is connected and has delivered a frame within `BETFAIR_ODDS_MAX_AGE_SECONDS` (the server pings every 30 s), and while betfair-odds does not flag the feed stale.

The WebSocket receive limit is `BETFAIR_ODDS_MAX_MESSAGE_BYTES` (default 8 MiB; positive integer up to 64 MiB). This accommodates documented multi-megabyte full-mode resyncs while bounding individual message size. Larger messages close the connection and trigger reconnect; verification remains unavailable until a complete new snapshot arrives.

A fresh Pinnacle odds drop can also be confirmed by a timestamped suspension of the matching in-play Betfair winner market. `BETFAIR_ODDS_SUSPENSION_CONFIRMATION=true` enables this path; `BETFAIR_ODDS_SUSPENSION_WINDOW_SECONDS=3` bounds both signal ages and their source-time separation. The drop must shorten the bought outcome's decimal odds. Snapshots, repeated suspended frames and heartbeats cannot renew an incident. Operational reasons such as scout unavailability cannot confirm an entry. The result is `verified_suspension`, with `verification_kind=incident`, and carries no Betfair fair probability or edge. It bypasses opportunity ranking and waits for neither reopening nor exchange repricing, while retaining Pinnacle's positive fee-adjusted edge, Kalshi liquidity, portfolio limits and the executor's submission revalidation. When Pinnacle arrives first and enforcement rejects it pending confirmation, a subsequent suspension immediately retries its still-fresh cached alert. Expired, ambiguous or unrelated data remains blocked in enforce mode.

Soccer moneyline alerts with documented `nvp` can price the alerted outcome directly as `1 / nvp`; the remaining outcome probabilities are unknown and cannot trigger entries. This avoids REST bootstrap and waiting for a complete three-way book. These signals remain filtered alerts and cannot establish the absence of a later price movement.

Market status is tracked by market ID. Delta rows identify the affected market; full updates use the changed/removed row identities, or an explicit market ID when supplied. Null resync status does not reopen a suspended market. Verification checks the selected winner market, so totals-market suspensions do not affect it. If a non-open status cannot be assigned unambiguously, `market_status_unknown` blocks enforce-mode entry until a fresh snapshot/reset resolves the uncertainty. Closed selected markets return `market_not_open`.

Snapshot chunks are buffered and published atomically only when `final=true`; a snapshot without a `final` field is complete immediately. Verification stays unavailable during assembly, including re-syncs. Reconnects discard incomplete snapshots.

Selected-market quotes must have evidenced source-price updates within `BETFAIR_ODDS_MAX_QUOTE_AGE_SECONDS` (default 5 seconds), independent of socket liveness. Receipt ages are exposed separately as `observation_age_seconds`; `quote_age_seconds` uses the oldest selected runner's source-update time. The documented millisecond `ts` is assigned only to changed prices in an unambiguously identified market and anchored to a monotonic clock using its age at receipt. Full-event retransmissions, liquidity-only changes, heartbeats and null-timestamp resyncs do not renew unchanged prices. Missing, invalid, future or ambiguous timestamps cannot establish freshness; changed prices without evidence lose their prior source time. Snapshots establish observations only. Reconnects, snapshots and identity resets discard source evidence. Unknown or expired source ages return `stale_quote` and block enforce-mode buys unless the separate recent-suspension confirmation path qualifies. This deliberately sacrifices availability for evidence; it does not prove that a quiet price is wrong.

Name matching uses team context for team sports and player context for tennis. Team suffixes `B`/`C` identify separate squads and `W`/`M` identify women/men; these must agree before fuzzy matching. Tennis initials remain initials, and an initial alone cannot disambiguate a bare surname. Betfair edge comparisons allow only an absolute `1e-12` dollar-per-contract numerical tolerance, so floating-point residue does not reject exact break-even.

Every verification rechecks the current candidate set, including after reconnects; an existing event ID does not bypass identity or ambiguity checks. Events are matched by sport, start time within `BETFAIR_ODDS_START_TOLERANCE_MINUTES`, and both team names. Shared words alone do not match ("Manchester United" is not "Manchester City"), while abbreviations do ("LA Lakers", "Djokovic N."). Two-way Pinnacle moneylines compare against betfair-odds `MONEY_LINE` (or a two-runner `MATCH_ODDS`); three-way soccer compares against `MATCH_ODDS` with the draw. Every runner's back/lay probability midpoint is normalized across outcomes, and each needs `BETFAIR_ODDS_MIN_LIQUIDITY` stake at both prices and a back/lay gap within `BETFAIR_ODDS_MAX_SPREAD`.

`BETFAIR_ODDS_COMMISSION_RATE` defaults to `0`, since exchange quotes exclude commission and the effective rate is account/market dependent. Set `0.02` for a 2% assumption. With rate `c`, back odds `B` imply the standalone-bet break-even probability `1 / (1 + (B - 1) * (1 - c))`; lay odds `L` imply `(1 - c) / (L - c)`. The verifier averages these probabilities and normalizes across all runners. This models commission on winnings; it does not recover a uniquely known fair probability or model commission netting across multiple Betfair bets. The bot itself trades on Kalshi, so Betfair commission is used only in this reference-price model.

Betfair's edge threshold now applies after round-trip Kalshi fees, using the same market-aware fee calculator as Pinnacle. Decision and submission checks pass the order quantity so per-order rounding is included. Exit fees use Betfair's own modelled convergence price. Verification records gross edge, net edge, assumed commission rate and Kalshi fee per contract. The default `0` threshold rejects negative net edge; `observe` still records results without blocking entries.

Rugby and volleyball are not carried by betfair-odds, so there is nothing to confirm against: their checks are recorded as `unsupported_sport` but never block, even in `enforce` mode. Those entries rely on the timestamped Pinnodds SSE signal plus Pinnodds REST entry verification, which stays on for them by default in `enforce` mode (an explicit `PINNODDS_REST_VERIFICATION_ENABLED=false` turns it off for every sport). An unknown sport is never treated as uncovered. Anything else doubtful is unverified with a reason rather than guessed: `no_betfair_odds_event`, `ambiguous_event`, `stale_feed`, `stale_quote`, `suspended`, `no_comparable_market`, `runner_not_found`, `incomplete_book`, `invalid_liquidity`, `thin_book`, `wide_book`, `no_kalshi_quote`, and `betfair_odds_disagrees`. Results are captured as `betfair_odds_verification` events with betfair-odds' probability, its divergence from Pinnacle, and betfair-odds' edge, attached to the order's execution context, and counted under `betfair_odds` in `/status`. Run in `observe` first and review how often betfair-odds agrees. In `enforce` mode every unverified result blocks buying in the sports betfair-odds carries; `observe` continues to record results without blocking. A book still catching up with Pinnacle can fail the threshold and block a trade in enforce mode.

### Latency from Pinnacle price change to Kalshi buy result

[Pinnodds' comparison page](https://pinnodds.com/#compare) advertises **30–150 ms typical push latency** from a Pinnacle price change. This is a provider claim, not a measurement of this deployment or a guaranteed total execution time. The [Kalshi Create Order V2 reference](https://docs.kalshi.com/api-reference/orders/create-order-v2) documents order results but does not give a fixed request/response latency.

For an event whose moneyline and SportsMeld mapping are already cached:

```text
Total = Pinnodds feed latency + additional delivery delay
      + REST verification requests + bot checks/persistence + execution queue/ranking wait
      + Kalshi rate-limit wait + Kalshi order request/response
```

There is no default REST pacing delay. With REST verification enabled, every entry validation adds a verification request, even for a usable cached signal. The selective execution loop wakes on new opportunities; its default 100 ms interval is a fallback cadence, not a mandatory sleep before every buy. Backlogs can add further delay.

**Illustrative calculation with REST entry verification disabled — timings are assumed, not benchmarked.** Assume the advertised push range applies to the selected feed, no additional delivery or rate-limit delay, 20 ms for bot checks/persistence, a 0–100 ms ranking allowance with no backlog, and 200 ms for a successful Kalshi order round trip:

| Path for an already mapped event | Added Pinnodds verification time assumed | Alert receipt → Kalshi result | Pinnacle change → Kalshi result |
| --- | --- | --- | --- |
| Fresh cached moneyline | 0 ms | 220–320 ms | **250–470 ms** |
| Stale book; REST refresh succeeds without event timestamps | 200 ms assumed | No buy | No buy |
| First refresh fails; retry succeeds without event timestamps | 450 ms assumed | No buy | No buy |

For example, the cached path is `(30–150) + 20 + (0–100) + 200 = 250–470 ms`. A failed snapshot retry is delayed by `PINNODDS_SNAPSHOT_RETRY_DELAY_SECONDS` (default **50 ms**); REST success alone does not establish price freshness. A qualifying timestamped signal is required before submission. Actual HTTP durations, queues and throttling must replace the assumed numbers above. If verification fails twice, or the entry expires or loses its edge, there is no buy result to time.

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

`/status` exposes `latency_timing` with P50/P95/P99 and sample counts for each stage. Each stage states its clock basis in `clock_basis`:

| Stage | From → to | Clock |
| --- | --- | --- |
| `source_to_decision` | Pinnodds source time of the triggering drop (`alerted`) → trade decision | Cross-clock: Pinnodds server vs local wall clock |
| `receipt_to_decision` | Local receipt of the Pinnodds alert → trade decision | Local monotonic |
| `decision_to_submit` | Trade decision → first order HTTP request sent | Local monotonic |
| `queue_to_http` | Order queued → first HTTP request sent | Local monotonic |
| `attempt_to_response` | Each HTTP attempt → its response | Local monotonic |
| `exchange_fill_to_receipt` | Kalshi's fill timestamp → local receipt of the fill message | Cross-clock: Kalshi vs local wall clock |
| `fill_to_confirmation` | Local receipt of the fill message → fill committed to the ledger | Local monotonic |
| `alert_to_first_fill`, `alert_to_final_fill` | Alert receipt → first/last fill receipt | Local monotonic |
| `alert_to_gap_closed` | Alert receipt → Kalshi book no longer offers the edge | Local monotonic |
| `alert_to_depth_pulled` | Alert receipt → original ask still quoted but offering fewer contracts than the order | Local monotonic |

Local stages subtract monotonic clocks from the same process and are precise. Cross-clock stages subtract another host's wall clock from ours, so they include any clock offset; keep the host clock NTP-synchronized. A negative cross-clock result is counted in `clock_skew_samples` instead of being reported as latency. Pinnodds `alerted` has whole-second resolution, so `source_to_decision` can be off by up to 1 s per sample; read it as a distribution, not per alert. Fills found only by REST reconciliation have no local receipt and contribute no fill timing. `depth_pulled` is a book milestone alongside `gap_closed` and `converged`: the first time the original ask still stands but offers fewer contracts than the order, which is how market makers often withdraw before repricing. Depth at the ask is read as the opposite side's bids, as the entry guard does. Observation stops when the order is first sent, because the bot's own fills would also thin the ask, so live and demo runs show size pulled *before* submission and shadow runs show the whole timeline. Each order in the report records `depth_pulled_before_submit` (`null` when it was never sent or evidence is incomplete), and `depth_pulled_signals` counts affected signals. It is measurement only and never changes a trading decision. `/metrics` exports the corresponding `latency_scalp_<stage>_<percentile>_ms` and sample gauges, order outcome counts, observed fill rate, and dropped/publication-failure counts. Empty distributions are `null` in JSON; exported zero gauges must be read together with their sample count. This is a bounded current-process view. Use the ledger report for evidence across restarts:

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

The Kelly size then shrinks to the book's liquidity rather than being rejected for it: to the contracts offered at the ask, which is the most an IOC buy can fill, and to `MAX_ENTRY_TO_BID_DEPTH_RATIO` times the contracts at the bid, since stop-loss and timeout exits sell only the visible bid. The edge is checked again at the smaller size, where per-order fee rounding is worse, and `MIN_ORDERBOOK_DEPTH` still applies as a market-quality floor. An entry with no bid to exit into is rejected as `no_executable_liquidity`. Evaluations record `kelly_size`, `ask_depth`, `bid_depth` and `size_limited_by`.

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
| `PINNACLE_MIN_LIMIT` | `0` | Minimum Pinnacle max stake (the alert's `limit`) for an entry; `0` records limits without filtering |
| `PINNACLE_MIN_LIMIT_BY_SPORT` | unset | Per-sport overrides such as `soccer:2000,tennis:500` |
| `PINNACLE_LIMIT_RANK_WEIGHT` | `0.2` | Selective-execution ranking bonus for the largest queued Pinnacle limit; reorders only |
| `PINNACLE_MIN_NVP_MOVE` | `0` | Minimum rise in the alerted outcome's no-vig probability since its previous alert; `0` records without filtering |
| `MIN_EDGE_THRESHOLD` | `0.05` | Minimum edge per contract after round-trip fees for the sized order |
| `KALSHI_FEE_PRECISION_DOLLARS` | `0.01` | Precision Kalshi rounds each order's fee up to; `0.0001` for direct members |
| `BREAK_EVEN_MIN_HOLD_SECONDS` | `5.0` | How long a position is held before a break-even exit is allowed |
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

Production submission requires explicit `OPERATING_MODE=live` and the existing control-plane and risk validations. A dedicated subaccount (1–63) and order group are optional as a pair: provide both to use them; if either is missing, trading uses primary account 0 without a group.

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

- [Dashboard operations and analytics](dashboard/OPERATIONS.md) — local release, supervised lifecycle, audit history, CSV exports and backups.
- `GETTING_STARTED.md` — abbreviated setup walkthrough; some examples may lag the current implementation.
- `SETUP_GUIDE.md` — detailed environment and credential setup.
- `RUN_BOT_GUIDE.md` — operational examples and troubleshooting.
- `KALSHI_COMPLIANCE.md` — exchange-specific considerations.
- `src/matching/README.md` — detailed mapping-pipeline design.
- [SportsMeld API reference](https://sportsmeld.arbitragex.pro/docs) — the matching service.

Documentation and example performance figures are not guarantees of profitability or future results.
