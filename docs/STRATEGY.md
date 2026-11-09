# Strategy

How LatencyScalp prices, matches, enters and exits trades. See the [README](../README.md) for an overview.

## Edge and fees
Positions are intended to be scalped rather than held to settlement; `MAX_HOLD_TIME_SECONDS` triggers liquidation attempts, not guaranteed completion. The gap between Pinnacle's fair value and the Kalshi ask is not all profit. The bot buys at the ask and models the exit at the bid after Kalshi reprices, so it subtracts the current bid/ask spread and then estimated round-trip Kalshi fees. The entry is considered only if the remaining edge passes `MIN_EDGE_THRESHOLD`:

```text
realizable edge = fair probability − ask − (ask − bid)
net edge        = realizable edge − entry fee − exit fee     (per contract)
enter only if     net edge ≥ MIN_EDGE_THRESHOLD  and  ask − bid ≤ MAX_BID_ASK_SPREAD
```

The formulas apply to both venues; only the fee model differs. Polymarket charges takers `rate × P × (1 − P)` per share from each market's fee schedule (5% for sports), rounded to 5 decimals, and charges makers nothing. The bot's fee calculator rounds each Polymarket order's fee up to the cent, which is slightly conservative. The rest of this section describes Kalshi.

Kalshi's taker fee for an order is `M × 0.07 × contracts × P × (1 − P)`, where M is the series' fee multiplier (1 for most markets). The bot reads each series' `fee_type` and `fee_multiplier` from Kalshi when it builds the market index, and applies any event-level override. `quadratic` series charge makers nothing, `quadratic_with_maker_fees` charges makers 0.25 of the taker rate, and `quadratic_with_combo_maker_fees` 0.5. Markets with `flat` fees are priced from a table the API does not expose, so they are not entered. If a series' fees cannot be read, its markets use the configured `KALSHI_FEE_COEFFICIENT`. Entries and exits are both priced as taker orders. Fees are rounded up per order to the account's balance precision (1¢, or $0.0001 for direct members; see [Kalshi fee rounding](https://docs.kalshi.com/getting_started/fee_rounding)). The fee peaks at 50 cents (1.75¢ per contract each way) and falls toward the extremes (0.63¢ at 10 or 90 cents).

### Worked example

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
- **B** clears the threshold by 3.6¢. The bot sends an IOC limit buy at 52¢. If Kalshi then reprices so that its mid reaches the 65% target and selling at the bid clears `MIN_NET_PROFIT_DOLLARS` after the exit fee, the position exits on convergence. At a 64¢ bid that is about +$8.63 on 100 contracts after both fees. Otherwise it exits on stop loss (bid 5¢ below the 51¢ entry bid), edge gone, break-even, or the 60-second timeout.
- **C** passes the fee check but is refused by the spread cap. A 4¢ spread is paid in full, because the bot buys at the ask and must sell into the bid; a book that wide in-play usually means thin, nervous liquidity that will not absorb a fast exit.

Fee rounding matters for small orders. A single contract pays 2¢ each way after rounding (4¢ round trip), so B nets 8¢ and A only 3¢. The edge is first screened with the unrounded per-contract fee, then checked again with the rounded fees of the sized order, so small orders that the rounding makes unprofitable are rejected.

Near 50 cents an entry therefore needs about 8.5 cents of realizable edge (9 for a single contract). With the spread capped at 3 cents, that means Kalshi's ask must lag Pinnacle's fair value by roughly 9.5–11.5 cents. Away from 50 cents the fee hurdle is lower, but prices also move fewer cents per unit of news.

The strategy is long-only and all new entries buy YES contracts at the ask, including three-outcome football events. NO buys are rejected during evaluation, queue validation, executor admission, and API submission. Exits sell held YES contracts at the bid. NO sells are also rejected, and NO positions or pending NO exits are not registered for exit monitoring. An alert still evaluates both mapped teams: YES-only entry does not restrict evaluation to the outcome whose odds dropped.

## Market-mapping pipeline

Pinnodds and the venues name the same game differently: Pinnodds says "San Diego Padres" where Kalshi says "San Diego". Matching is delegated to [SportsMeld](https://sportsmeld.arbitragex.pro/docs), a hosted entity-resolution API.

The mapping pipeline performs three stages:

1. Build an in-memory index of open Kalshi head-to-head markets, grouped into one fixture per game.
2. Validate and normalize the Pinnodds event, convert its start time, check that the book is coherent, and remove vig. Event dates use `America/New_York` timezone rules. The normalizer checks timezone availability at startup and fails with an explicit `tzdata` error if unavailable; it never estimates daylight-saving offsets.
3. Ask SportsMeld which Kalshi game the event is, then which Kalshi outcome each team is.

Polymarket games are matched the same way: the Gamma catalog is presented to SportsMeld as fixtures, with each game's sport taken from its league tags. With both venues on, one resolution loop sends a Pinnacle + Kalshi request and a Pinnacle + Polymarket request concurrently ([POLYMARKET.md](POLYMARKET.md#what-is-recorded)).

Pinnodds prices are decimal odds, including longshots above 100 (decimal `101.0` is about a 1% outcome). They are never interpreted as American odds based on their size. Before removing vig, the bot adds up the book's raw implied probabilities and rejects books outside `MIN_PINNACLE_OVERROUND`–`MAX_PINNACLE_OVERROUND` (default 0.98–1.10) with the filtering reason `overround_out_of_range`. This check has to happen first: vig removal rescales every book to sum to 1, which would hide a corrupt book or one that mixes a stale side with a fresh one. Normal Pinnacle books sum to roughly 1.02–1.06. If small in-play markets you want to trade run higher, raise the upper bound after checking the counter in shadow mode.

### Three-way devig robustness

Devig methods agree closely on low-margin two-way books but can disagree by a percentage point or more on lopsided three-way books ([Pinnodds](https://pinnodds.com/blog/why-use-pinnacle-odds-as-fair-value)). At 1.20 / 6.50 / 13.00 (about 6.4% margin), power devig puts the favourite near 79% and multiplicative near 78.3%. An edge that exists under one method and not the other comes from the choice of method, not from the market.

So when the bot devigs a complete home/draw/away book itself, it also devigs it with `DEVIG_CHECK_METHOD_THREE_WAY` (default `multiplicative`). An entry must clear `MIN_EDGE_THRESHOLD`, after the spread and fees, under both methods. Otherwise it is rejected with the reason `devig_sensitive_edge`. Sizing, targets and exits still use the primary `DEVIG_METHOD_THREE_WAY` fair value. Every evaluation records `devig_check_fair_probability_yes` and `devig_check_fee_adjusted_edge`, so you can see in shadow mode how often the check refuses an entry.

Limits:

- **Single-outcome alerts are not checked.** Three-way soccer alerts priced from Pinnodds' own `nvp` carry only the alerted outcome's no-vig price, with no full book to devig a second way. Both fields are `null` for them.
- **The check runs again before submission.** Each queued entry rebuilds the primary and alternate probabilities from the same fresh normalization and tests the alternate edge at the actual order size. When REST verification is enabled, alternate estimates from both the stream and REST snapshot must pass; a passing snapshot cannot erase a failing stream estimate.

SportsMeld is a remote, rate-limited service, so it is never called while an odds update is being processed. The first update for a new game is queued and held. A background task batches queued events, asks SportsMeld, and stores the ticker mapping. As soon as the match lands, the held alert is evaluated against fresh books and the latest fair value, with the usual staleness checks. A game matched on both venues in the same pass has its alert evaluated once across both, and each outcome then trades on the single venue chosen by [venue routing](#venue-routing). Later updates use the stored mapping and rebuild probabilities from the fresh odds. Every doubtful answer is rejected rather than guessed: no match, more than one candidate game, a same-day doubleheader that start times cannot separate, or a team that does not resolve to exactly one distinct outcome.

Only game-winner series are matched (Kalshi spread, total, prop, and futures markets cannot be priced from a moneyline). Pinnodds sports SportsMeld does not support (MMA, boxing, golf, esports) are filtered out.

Queued entries are checked again by the executor and immediately before every HTTP submission attempt, after rate-limit waits. An entry must still have its original intent and capital reservation, fit within `OPPORTUNITY_TTL_SECONDS`, and pass current signal, mapping, order-book, and fee-adjusted edge checks at its original limit price. Rejected unsent entries release their reservations; an uncertain earlier HTTP attempt stays available for reconciliation. Exit orders bypass these entry checks.

Pinnodds freshness uses upstream `alerted` timestamps conservatively at their supplied precision and `age_s` when supplied, preserving the oldest source time for cached outcomes. Dispatch and flush timestamps are telemetry only and never extend signal lifetime. Older source updates and duplicates do not replace cached prices or renew their freshness. Conflicting same-side prices at the same source timestamp invalidate the book until strictly newer evidence arrives. Because `alerted` has one-second precision, this can happen during fast in-play bursts; the feed stats count each invalidation as `same_second_conflicts` and every alert discarded because of it as `same_second_conflict_rejections`. Old or invalid source alerts are rejected before updating the cache. Receipt time is recorded separately; missing source timestamps/ages are rejected rather than replaced by receipt time. SSE delivers filtered drop alerts, not every price movement. A recent alert is evidence of a recent signal, not proof that no later unreported change occurred.

Market structure requires finite decimal prices greater than one. An invalid non-null draw price makes the outcome count unknown. A complete full-match snapshot with both home and away priced can omit a null draw slot for tennis/volleyball match-winner markets, or when explicit or previously validated two-way evidence is available. For other sports a null draw alone does not establish two-way structure. Soccer, an explicit three-outcome declaration, and previously observed three-way structure still require a valid draw price. The snapshot parser and Stream-plan sport boards use the same rules, and boards retain established three-way evidence across malformed or incomplete refreshes until the event's retained identity expires.

## Pinnacle stake limit

Each `/odds-drop` alert carries `limit`, Pinnacle's maximum stake on the alerted selection at the new price ([Pinnodds](https://pinnodds.com/blog/pinnacle-max-bet-limit-explained)). A drop on a market Pinnacle takes size on is stronger evidence than the same drop on a small-limit market. The bot records the limit as `pinnacle_limit` (with `pinnacle_limit_outcome` and the configured `pinnacle_min_limit`) on every captured strategy evaluation, and as `pinnacle_limit` in each latency signal's context. REST snapshot books have no alert and record `null`.

`PINNACLE_MIN_LIMIT` (default `0`, disabled) rejects entries whose triggering alert's limit is below the minimum, with reason `pinnacle_limit_below_minimum`; while enabled, alerts without a usable limit are rejected as `pinnacle_limit_missing` rather than guessed. `PINNACLE_MIN_LIMIT_BY_SPORT` overrides the minimum per sport and accepts the same sport names as `SPORTS_TO_MONITOR`. The check runs at decision time on the alert that produced the signal. Limits are in the feed's units, and live limits are much lower than prematch ones, so choose thresholds from shadow-mode data rather than published prematch examples. The Pinnodds field reference (`llms-full.txt`) does not list `limit` among the `/odds-drop` fields; confirm the feed sends it (`limit_present` in the feed stats) before enabling a minimum. If a minimum is set and 20 alerts arrive without it, the bot logs a critical message and raises the `pinnacle_limit_field_missing` alert.

The limit also orders selective execution. When several opportunities are queued, each is ranked by its `total_score` plus `PINNACLE_LIMIT_RANK_WEIGHT × limit / largest queued limit`, so the move Pinnacle backs with the most money gains the full bonus and an unknown limit gains none. Because limits are compared only with each other, no unit or scale is assumed. Admission is unchanged: an opportunity must still reach `MIN_OPPORTUNITY_SCORE` on `total_score` alone. With the default weight of `0.2`, a 0.75 score on the largest limit ranks ahead of a 0.80 score on a small one, but not ahead of a 0.96. Scored-opportunity captures include `pinnacle_limit`.

## Pinnacle no-vig move

A price can drop because Pinnacle widened its margin rather than changed its opinion; then the no-vig price (`nvp`) barely moves. Alerts give `nvp` only after the drop, so the bot remembers each event outcome's last no-vig probability (`1 / nvp`, for up to 10,000 outcomes) and records the signed change since the previous alert as `pinnacle_nvp_move`, on strategy evaluations and latency signals. Every alert updates this history, including alerts on games still awaiting a SportsMeld match.

`PINNACLE_MIN_NVP_MOVE` (default `0`, disabled) rejects entries whose alerted outcome's no-vig probability rose by less than the minimum, including moves in the opposite direction, with reason `pinnacle_nvp_unmoved`. It skips only drops known to be margin changes: the first alert on an outcome has no earlier value to compare, records `null`, and is not blocked, because that first move is often the largest one. Re-processing the same alert, such as a retried cached alert, reports its original move. The move is measured against the previous alert on that outcome, which may be some time earlier because the stream only reports drops.

## Pinnacle price age

A fair value is only as current as the oldest Pinnacle price behind it. If Pinnacle has repriced and the cached price has not caught up, the "edge" may not exist; and the fake edges that fill are disproportionately the bad ones, because a venue has no reason to pull a price that is wrong in its favour ([Pinnodds](https://pinnodds.com/blog/why-do-positive-ev-bets-disappear-when-i-click-them)). The drop stream reports only drops, so a price can move without an alert.

`PINNODDS_ENTRY_MAX_AGE_SECONDS` (default `5`, also capped by `OPPORTUNITY_TTL_SECONDS`) bounds the age of the oldest price used to price an entry: at evaluation (reason `stale_pinnacle_reference`) and again just before the order is sent (`stale_pinnacle_signal`). Exits and the feed health check keep the looser `PINNODDS_STALENESS_SECONDS` (15 s), since an exit needs a target more than precision.

The age is recorded on every strategy evaluation (`pinnacle_reference_age_seconds`), on each entry order at the moment it is sent, and on the exits of the position it opened. **Analytics → Performance by Pinnacle price age** groups exit P&L by it, and **Skipped entries** counts why entries were not sent. Choose the limit from them: if entries on older prices do worse, lower it to the age where results turn. Many stale-price skips mean the Pinnacle feed is the bottleneck; few, while edges still vanish, mean the race is being lost (see **Competition**).

See `src/matching/README.md` for the matching model and maintenance guidance.

## Venue routing

With `TRADING_VENUES=both`, each alerted outcome trades on at most one venue. The bot compares Kalshi and Polymarket at feasible position sizes after available cash, exposure, edge, fee, minimum-size and liquidity checks, capped by ask depth and exit bid capacity. Candidates must also reach `MIN_PROFIT_AFTER_FEES`. The one with the highest expected net dollars is selected; its admission checks run again before capital is reserved. If no candidate qualifies, the evaluation is recorded as `no_executable_venue`.

The selection is remembered per alert and outcome, so a SportsMeld match that lands later for the other venue cannot submit the same alert there. Selection is not a reservation: if the chosen venue then fails a later check, the other venue is not tried as a fallback. A definite rejection before queue admission permits another evaluation on the same selected venue, including when Betfair verification arrives later. Concurrent evaluations, accepted admissions and uncertain outcomes block retries. Games without a usable Kalshi market (unmapped, closing, or with a bad book) are evaluated on Polymarket alone. Positions on both venues count toward the game's one portfolio-risk event. See [EXECUTION_VALUE.md](EXECUTION_VALUE.md) for the model and [POLYMARKET.md](POLYMARKET.md#routing-between-venues).

## Entry path

After validating the shared game mapping, Kalshi checks each team's market independently. Missing metadata, an imminent close, a stale book, or missing prices on one outcome do not suppress evaluation of the other outcome.

Before an entry is queued, the bot requires:

- A SportsMeld-verified match, resolved before the update is evaluated.
- Trusted close-time metadata and enough time before market close.
- A ready, structured, and sufficiently fresh WebSocket order book. A book is fresh while it changes or while later orderbook messages keep arriving on the same connection within `ORDERBOOK_STALENESS_SECONDS`, so a market that has not yet reacted to Pinnacle is still tradable. Books from a lost connection age out and ignore deltas until the new connection resends a snapshot.
- An exit-adjusted edge (fair value minus ask minus the current spread) above `MIN_EDGE_THRESHOLD` after estimated fees.
- Acceptable volume, depth, and bid/ask spread.
- Positive expected profit after fees.
- Available per-position, total, and correlated exposure capacity.
- A passing opportunity score when selective execution is enabled.

Entries are sized by fractional Kelly: `KELLY_FRACTION` × edge ÷ (1 − price) of the bankroll, where the edge is the fee-adjusted exit edge. With $100, quarter Kelly, a 7¢ edge and a 52¢ ask that is 0.25 × 0.07 ÷ 0.48 = 3.6% of the bankroll, or 7 contracts. A larger edge buys proportionally more. The (1 − price) term sizes as if the whole premium could be lost, which is conservative for a scalp that normally exits at the stop. The bankroll is not configured: it is the trading accounts' equity (cash plus open positions, Kalshi and Polymarket together), read at startup and on every reconciliation, so it follows deposits, withdrawals and P&L. In live an empty account sizes every entry to zero; in shadow or replay an empty account uses `MAX_TOTAL_EXPOSURE` as a paper bankroll. Total exposure is capped at the same equity. Because each order is paid from one venue's cash, no order (with its entry fee) may cost more than the cash on the venue it is sent to; positions and pending buys added there since the last balance read are taken off that cash first, so successive orders cannot spend the same dollars. Quarter Kelly alone sets the size: there is no per-trade dollar limit and no limit on contracts per market. The size can still be cut by the venue's cash, the exposure limits, portfolio risk and book depth.

Kalshi entries are IOC limit buys at the ask. Polymarket entries are share-sized GTD limit buys whose unfilled remainder is cancelled immediately (after the market's sports delay when the order is delayed); see [POLYMARKET.md](POLYMARKET.md#trading).

The Kelly size shrinks to the contracts offered at the ask and the available exit capacity. Combined held quantity, pending buys and the new entry must fit within `MAX_ENTRY_TO_BID_DEPTH_RATIO` times best-bid depth (default 0.5, leaving half the displayed depth as headroom). This capacity is checked again before submission, excluding that order's own reservation from pending buys. The edge is checked again at the smaller size, where per-order fee rounding is worse, and `MIN_ORDERBOOK_DEPTH` still applies as a market-quality floor. An entry with no remaining capacity is rejected as `no_executable_liquidity`. Evaluations record `kelly_size`, `ask_depth`, `bid_depth` and `size_limited_by`. Displayed depth can vanish after any check.

Queued orders reserve risk capacity before they fill. This prevents concurrent signals from sizing against the same available exposure.

## Exit path

Maker-order cancellations run as tracked tasks, with at most one cancellation
request in flight per order. A slow cancellation does not block the monitoring
pass from checking other positions' stops. Existing retry backoff and terminal
reconciliation still apply; cancellation alone does not release an exit reservation.
Shutdown cancels and joins these tasks.

Open positions are checked immediately after Kalshi or Polymarket WebSocket order-book snapshots and deltas, with `EXIT_MONITOR_INTERVAL` as a periodic fallback for timeouts and recovery. Updates wake a single exit-monitoring task rather than submitting orders from the WebSocket callback; bursts are coalesced and pending exits suppress duplicate sells. Each position is checked independently, so an error on one position is logged without skipping the stop-loss and timeout checks of the others. Sell orders go to a dedicated exit queue with its own submission worker, so they are never delayed by entry validation, which can include a REST verification of up to `PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS`. This follows Kalshi's [snapshot-then-delta stream](https://docs.kalshi.com/websockets/orderbook-updates). Exit triggers are evaluated in this order:

1. Stop loss: the executable bid fell `MAX_LOSS_CENTS` below the bid recorded at entry (or below the entry price, if lower). The spread paid on entry is not counted as a loss. The reference is saved with the position, so a restart keeps it; only positions this process never recorded (for example, opened outside the bot) are measured from the entry price. Adding a lot moves the reference to the size-weighted average of the existing reference and the new lot's own (the lower of its fill price and the bid), and never lowers it: averaging up tightens the stop, averaging down keeps it. A stop breached while the book has no executable bid (no bid at all, or a crossed or stale quote below the stop) is logged as a deferred urgent exit and sells once a bid returns.
2. Timeout: contracts held for `MAX_HOLD_TIME_SECONDS`. Each add to a position is tracked as its own lot, so only lots that reached the limit are sold; contracts added later keep their full hold window.
3. Convergence: the Kalshi mid price reached (or passed) within `CONVERGENCE_THRESHOLD_CENTS` of the Pinnacle target and selling at the bid meets `MIN_NET_PROFIT_DOLLARS` after the exit fee. The entry fee is already paid whether or not the position is sold, so it is not counted here; otherwise a converged position with no upside left would be held until the timeout. There is no minimum hold for convergence; a fresh book within `MAX_BID_ASK_SPREAD`, with at least `MIN_ORDERBOOK_DEPTH` at the bid, is still required. Convergence also needs a fresh, verified Pinnacle fair value on that check ([current-price evidence](SIGNAL_VERIFICATION.md)); a last known target alone never triggers it, though the position can still exit on break-even, stop loss or timeout.
4. Break-even/profit-taking: a small qualifying profit, after both entry and exit fees, exists after `BREAK_EVEN_MIN_HOLD_SECONDS`.

Convergence and break-even sales at the bid are sized to the contracts the bid holds; the rest stays monitored and exits on a later check. The profit test applies to the contracts actually sold. A maker exit (below) rests the whole position at the ask and needs no bid depth.
5. Edge gone: the live Pinnacle fair value, minus the current spread, is no more than `EDGE_GONE_EXIT_CENTS` above the current bid, so holding has no remaining upside. This catches Pinnacle reversals without waiting for the stop loss, sells only the quantity available at the bid, and does not wait for the minimum hold. Convergence and break-even take precedence when they also apply.

The target follows the latest fresh Pinnacle price for the event on every check. When no fresh price is available, the last known target is kept. Pinnodds streams only drops of 5% or more by default ([docs](https://pinnodds.com/docs)), so smaller moves do not refresh the target. Appending `?min_drop=N` to `PINNODDS_SSE_URL` (floor 1) streams smaller drops too, at the cost of more alerts and possibly more REST snapshot requests.

### Maker exits

With `MAKER_EXITS_ENABLED=true`, convergence and break-even exits first rest a post-only sell instead of selling into the bid. The price is one cent inside the ask when that stays above the bid, otherwise the ask itself, so the order never crosses. Selling there saves the spread, and series whose `fee_type` is `quadratic` charge makers no fee (`quadratic_with_maker_fees` charges a quarter of the taker rate). The order carries a Kalshi `expiration_time` of `MAKER_EXIT_TIMEOUT_SECONDS` (default 5), so the exchange cancels it even if the bot stops; the bot also cancels it two seconds after that if no terminal update arrived. A maker exit is tried once per position, and that attempt is saved with the position: after it expires or is cancelled, any remaining contracts exit at the bid on the next check.

A resting maker exit is cancelled as soon as the bid falls below the bid it was placed at, without waiting for its timeout: the sale it gave up is already getting worse, so the next check sells at the bid (or holds, if that sale no longer pays). A resting maker exit never suspends risk checks. Every check still evaluates stop loss, timeout, edge gone and operator exits; if one applies, the maker order is cancelled and the position sells at the bid once Kalshi confirms the cancellation. A cancel that cannot be requested is retried after 1 s, doubling to at most 8 s, and logged as an error after five failed attempts. A maker order is submitted once, never retried: a 4xx response (for example, a price the book has since crossed) is a definitive rejection and releases the position at once, while a network error leaves the order uncertain for reconciliation like any other. Resting maker exits are excluded from the queue fill-rate execution-quality check, since they are designed to expire unfilled. Shadow mode fills resting sells only from public trades after the size queued ahead (see [Shadow paper trading](#shadow-paper-trading)); confirm maker fill rates in a small live run before relying on them.

Polymarket maker exits work the same way under their own switch, `POLYMARKET_MAKER_EXITS_ENABLED`, which is on by default; see [POLYMARKET.md](POLYMARKET.md#trading) for how the venue's three-minute GTD minimum is handled.

Urgent exits inspect same-contract bid levels and sell only the visible quantity within `URGENT_EXIT_MAX_SLIPPAGE_CENTS` below the current best bid (default 2 cents). The lowest included bid becomes the limit price. Depth is rechecked before enqueueing, and that check cannot lower the approved limit. The exchange may still fill less as liquidity changes. The bound applies per attempt relative to the current bid; it does not cap total loss from entry or from the original stop price. Missing liquidity is reported and retried; it is never counted as a completed exit.

Stop-loss, timeout and operator requests commit an `urgent_exit` requirement to the position before looking for liquidity. Once committed, a price recovery cannot cancel it. Timeout requirements cover expired lots only; stops and operator requests cover the whole position. Confirmed sell fills reduce the required quantity in the same durable fill transaction as the position update. Restart restores the remaining requirement. Pending orders still prevent duplicate sells, and persistence failure blocks a new sell until the intent can be committed.

The affected market cannot open additional entries while an urgent exit is unresolved. When remaining urgent quantity valued at entry cost reaches `MAX_URGENT_EXIT_EXPOSURE` (default $100, scaled by deployment allocation), all new entries are blocked until exposure falls below the limit. Exits and reconciliation continue. The dashboard shows required quantity, original reason, outstanding duration, blocked duration and blocking reason; an operational alert is raised after `URGENT_EXIT_ALERT_SECONDS` (default 5 seconds). A below-minimum Polymarket remainder remains required, visible and counted toward exposure until settlement; the bot does not buy more merely to make it sellable.

When the order book is stale, stop-loss and timeout exits may still decide on, and sell at, its last two-sided quote, but only while the book is at most `STALE_EXIT_BID_MAX_AGE_SECONDS` old (default 30). An older book, or one with no known age, is not used: the exit waits for a fresh book and is reported as deferred.

A pending exit order blocks further sells on that position until the executor reports it filled, cancelled or rejected. If that report is lost, the block would also stop the position's stop-loss and timeout checks. A pending exit older than `PENDING_EXIT_STALE_SECONDS` (default 15) is therefore released, but only when neither the executor nor the position manager still tracks the order; an order known anywhere is left for reconciliation, since releasing it could sell the position twice.

## Shadow paper trading

Shadow mode trades exactly as live does, except that the exchange is simulated (`src/shadow/paper_exchange.py`). Orders take the executor's live submission path, so the venue client's last checks (entry validator, entry deadline, Polymarket delay budget and order rules) and the latency tracker all run. Fills come back through the live fill and order-update handlers, so positions are held, the exit monitor exits them, settlement books payouts, and fees, P&L, daily accounting, kill switches and execution quality all run on real code. The real Kalshi and Polymarket clients supply market data only; no order is ever sent to either.

How the paper exchange matches orders:

- **Latency.** Each order samples a lognormal round trip with the configured venue latency as its mean and `SHADOW_LATENCY_JITTER` (default 0.35) as log-space spread; zero restores fixed latency. An order reaches the exchange after half that sampled round trip (`SHADOW_KALSHI_LATENCY_MS`, default 20; `SHADOW_POLYMARKET_LATENCY_MS`, default 100, both set for a VPS in Ohio or Chicago) and is matched against the live order book as it stands then. A marketable Polymarket order (an entry or a taker exit) also waits the market's sports delay (`secondsDelay`), as live orders do, but never less than `SHADOW_POLYMARKET_SECONDS_DELAY` (default 1 s). The same minimum feeds shadow admission's delay budget and the execution-value horizon, so routing, entry checks and paper fills all assume it. Some games report 0 until they go live and the catalog refreshes only every 15 minutes, so the floor keeps paper results from assuming an instant match. A price move or pulled depth during that time costs the fill. Fill and order notifications take the remaining half-trip to reach the bot. Cancels use the correct venue and wait for both outbound and acknowledgement legs; orders can fill before cancellation arrives.
- **Taker orders** (entries and stop, timeout and edge-gone exits) walk the book's levels within their limit and fill at each level's price; the rest is cancelled. Depth the paper exchange already took stays deducted across size changes; it resets when a book update removes the level. Only additional displayed size replenishes available depth. No fill without a ready book whose age is within `ORDERBOOK_STALENESS_SECONDS`.
- **Resting maker sells** are refused if they would cross or the book is stale. Otherwise they queue behind displayed size. Public buyer trades at or above their price must consume the estimated queue first; the remaining observed volume may fill the paper order. One print's volume is shared across eligible paper orders, never multiplied. A rising bid or disappearing ask alone does not prove a fill or advancement in the queue. This deliberately conservative model may undercount fills. Orders expire at their `expiration_ts`.
- **Fees** are the bot's own per-market fees at the maker or taker rate.
- **Bankroll.** Paper equity is `MAX_TOTAL_EXPOSURE` plus all net realized P&L in the shadow ledger, split evenly across the enabled venues; venue cash is that share less open cost. It is applied through the same setters as account balances, so Kelly sizing and cash limits follow results.

Shadow fills and positions are written to their own ledger, `SHADOW_LEDGER_DATABASE_URL` (default `data/ledger-shadow.db`), never the live one, so paper holdings can't be restored as real ones or count toward live loss limits. Starting with the same file for both is refused. The dashboard reads the ledger matching the engine's mode. `SHADOW_PAPER_TRADING=false` restores record-only shadow mode, which writes to the live ledger as before.

What the model can't tell you:

- Latency is a configurable distribution, not measured execution. Set its mean and spread from a representative live run's measured acknowledgement times (execution-quality `ack_latency_ms`) on the machine you'll trade from.
- Paper orders don't move the real book or other traders. Only depth the paper exchange took itself is remembered.
- Maker fills rest on public trades and an estimated queue. Hidden or reserved size and venue-specific priority rules are not modelled.
- Polymarket paper fills wait `SHADOW_POLYMARKET_CONFIRMATION_SECONDS` (default 2)
  and fail with `SHADOW_POLYMARKET_FAILURE_PROBABILITY` (default 0.01). Matched
  quantity remains reserved and visible as pending exposure, but is not sellable
  or returned as a fill until confirmation. A failed match creates no position.
  Both settings are assumptions to replace with measured venue behavior, not
  proof of live performance. Hold times use the original match timestamp in both
  live and paper trading; confirmation never restarts the clock.
- After a restart, resting paper orders are gone: each is cancelled with the fills it had. Positions resume from the shadow ledger.

Treat shadow P&L as what the strategy would have earned at modelled execution, then confirm it against small live runs before sizing up.
