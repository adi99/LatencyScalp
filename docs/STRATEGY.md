# Strategy

How LatencyScalp prices, matches, enters and exits trades. See the [README](../README.md) for an overview.

## Edge and fees
Positions are intended to be scalped rather than held to settlement; `MAX_HOLD_TIME_SECONDS` triggers liquidation attempts, not guaranteed completion. The gap between Pinnacle's fair value and the Kalshi ask is not all profit. The bot buys at the ask and models the exit at the bid after Kalshi reprices, so it subtracts the current bid/ask spread and then estimated round-trip Kalshi fees. The entry is considered only if the remaining edge passes `MIN_EDGE_THRESHOLD`:

```text
realizable edge = fair probability − ask − (ask − bid)
net edge        = realizable edge − entry fee − exit fee     (per contract)
enter only if     net edge ≥ MIN_EDGE_THRESHOLD  and  ask − bid ≤ MAX_BID_ASK_SPREAD
```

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

Pinnodds and Kalshi name the same game differently: Pinnodds says "San Diego Padres" where Kalshi says "San Diego". Matching is delegated to [SportsMeld](https://sportsmeld.arbitragex.pro/docs), a hosted entity-resolution API.

The mapping pipeline performs three stages:

1. Build an in-memory index of open Kalshi head-to-head markets, grouped into one fixture per game.
2. Validate and normalize the Pinnodds event, convert its start time, check that the book is coherent, and remove vig. Event dates use `America/New_York` timezone rules. The normalizer checks timezone availability at startup and fails with an explicit `tzdata` error if unavailable; it never estimates daylight-saving offsets. A start time without a UTC offset is rejected (`invalid_timestamp_format`) rather than read in the machine's own time zone, which would make the game date depend on where the bot runs.
3. Ask SportsMeld which Kalshi game the event is, then which Kalshi outcome each team is.

Pinnodds prices are decimal odds, including longshots above 100 (decimal `101.0` is about a 1% outcome). They are never interpreted as American odds based on their size. Before removing vig, the bot adds up the book's raw implied probabilities and rejects books outside `MIN_PINNACLE_OVERROUND`–`MAX_PINNACLE_OVERROUND` (default 0.98–1.10) with the filtering reason `overround_out_of_range`. This check has to happen first: vig removal rescales every book to sum to 1, which would hide a corrupt book or one that mixes a stale side with a fresh one. Normal Pinnacle books sum to roughly 1.02–1.06. If small in-play markets you want to trade run higher, raise the upper bound after checking the counter in shadow mode.

### Three-way devig robustness

Devig methods agree closely on low-margin two-way books but can disagree by a percentage point or more on lopsided three-way books ([Pinnodds](https://pinnodds.com/blog/why-use-pinnacle-odds-as-fair-value)). At 1.20 / 6.50 / 13.00 (about 6.4% margin), power devig puts the favourite near 79% and multiplicative near 78.3%. An edge that exists under one method and not the other comes from the choice of method, not from the market.

So when the bot devigs a complete home/draw/away book itself, it also devigs it with `DEVIG_CHECK_METHOD_THREE_WAY` (default `multiplicative`). An entry must clear `MIN_EDGE_THRESHOLD`, after the spread and fees, under both methods. Otherwise it is rejected with the reason `devig_sensitive_edge`. Sizing, targets and exits still use the primary `DEVIG_METHOD_THREE_WAY` fair value. Every evaluation records `devig_check_fair_probability_yes` and `devig_check_fee_adjusted_edge`, so you can see in shadow mode how often the check refuses an entry.

Limits:

- **Single-outcome alerts are not checked.** Three-way soccer alerts priced from Pinnodds' own `nvp` carry only the alerted outcome's no-vig price, with no full book to devig a second way. Both fields are `null` for them.
- **The check runs again before submission.** Each queued entry rebuilds the primary and alternate probabilities from the same fresh normalization and tests the alternate edge at the actual order size. When REST verification is enabled, alternate estimates from both the stream and REST snapshot must pass; a passing snapshot cannot erase a failing stream estimate.

SportsMeld is a remote, rate-limited service, so it is never called while an odds update is being processed. The first update for a new game is queued and held. A background task batches queued events, asks SportsMeld, and stores the ticker mapping. As soon as the match lands, the held alert is evaluated against fresh books and the latest fair value, with the usual staleness checks. Later updates use the stored mapping and rebuild probabilities from the fresh odds. Every doubtful answer is rejected rather than guessed: no match, more than one candidate game, a same-day doubleheader that start times cannot separate, a game whose exact Kalshi start is more than 90 minutes from Pinnacle's even when it is the only candidate (`start_time_mismatch`; for example the other game of a doubleheader is not listed yet), or a team that does not resolve to exactly one distinct outcome. A Kalshi game belongs to one Pinnacle game: if two different games are matched to it, in one batch or across batches, both lose it (`venue_game_contested`), including one already mapped, until a rebuild changes the candidate games. A rejection also drops the held alert.

A stored mapping lasts 24 hours from when it was last confirmed. A market-index rebuild that finds its markets still listed and no new look-alike game confirms it again, so a game matched a day ahead by warmup stays mapped through play. An answer is discarded if the event's start, names, sport or market type changed while SportsMeld was being asked; the new identity is asked about on the next pass. Rejections are remembered for a day. See [src/matching/README.md](../src/matching/README.md) for every rejection reason.

Only game-winner series are matched (Kalshi spread, total, prop, and futures markets cannot be priced from a moneyline). MMA, boxing and golf are filtered out.

### Esports

SportsMeld does not support esports, so with `esports` in `SPORTS_TO_MONITOR` the bot matches CS2, Dota 2, League of Legends and Valorant itself (`src/matching/esports_matcher.py`), against Kalshi's whole-match series `KXCS2GAME`, `KXDOTA2GAME`, `KXLOLGAME` and `KXVALORANTGAME`. Everything above still applies: batching, the 90-minute start limit, contested games, rejection reasons and index rebuilds. Only the two questions SportsMeld would answer are answered locally:

- **Which game.** Pinnodds files every title under sport 11, so the title is read from the league name ("CS2 - CCT South America Challengers"); an event without a recognised title is filtered. A CS2 event is only compared with Kalshi CS2 games, on its ET date.
- **Which team is which.** Names must be equal after ignoring case, accents, punctuation, spacing and the words esports, gaming, team, club and the ("G2 Esports" is "G2", "Team Liquid" is "Liquid"). Nothing is fuzzy-matched, and squad words are kept, so "MOUZ NXT", "NAVI Junior" and "RED Canids Academy" never match the main team. A title word Kalshi appends as the last word of a name in that title's games is ignored too ("DENDELE CS" is "DENDELE" in CS2; the tags are cs, cs2, csgo, dota, dota2, lol, val and valorant). Both teams must each match exactly one, different, outcome.
- **Abbreviations and renamed teams** match only through `ESPORTS_TEAM_ALIASES_FILE`, which you maintain: add a group when the log shows `No Kalshi market for … : no_match` (logged at INFO for esports) for a game Kalshi does list. Check both names refer to the same squad; an alias joining two teams would trade the wrong one. **Setup → Match review** in the dashboard lists these rejections next to the Kalshi games they were compared with and saves an alias after you pair the names (password required). The file is checked every 5 seconds; when its aliases change, every esports mapping and rejection is discarded and matched again on the event's next alert, so adding an alias fixes a rejected game and removing a wrong one withdraws the mapping it made, without a restart.

The same teams often meet again within days, so a single listed game more than 90 minutes from Pinnacle's start is not matched. It is rejected as `start_time_mismatch`, not `no_match`, and counted as `start_mismatches` under `esports` in the matcher stats: the names matched, so no alias would help. A best-of-two match that Pinnacle prices with a draw is three-way, which no Kalshi esports market is, so it is rejected as `market_type_mismatch`.

betfair-odds does not carry esports, so, like rugby and volleyball, entries rely on the Pinnodds signal and REST verification. The Stream plan has no REST verification, so on it every esports entry is rejected as `current_price_unverified`. Most Kalshi esports markets trade far below `MIN_DAILY_VOLUME`, and each needs a [contract-rule review](CONTRACT_RULES.md) covering forfeits, remakes, stand-ins and series format. Run it in shadow first.

Queued entries are checked again by the executor and immediately before every HTTP submission attempt, after rate-limit waits. An entry must still have its original intent and capital reservation, fit within `OPPORTUNITY_TTL_SECONDS`, and pass current signal, mapping, order-book, and fee-adjusted edge checks at its original limit price. Rejected unsent entries release their reservations; an uncertain earlier HTTP attempt stays available for reconciliation. Exit orders bypass these entry checks.

A price's freshness comes from Pinnodds' `alerted` time and `age_s`, never from when the bot received it; an alert without them is rejected. Older updates and duplicates neither replace cached prices nor renew them. Two different prices for the same side with the same (one-second) `alerted` time invalidate the book until a newer one arrives; the feed stats count these as `same_second_conflicts` and the discarded alerts as `same_second_conflict_rejections`. The stream sends only drops, so a recent alert does not prove nothing has changed since. How two-way and three-way structure is established is described in [SIGNAL_VERIFICATION.md](SIGNAL_VERIFICATION.md).

## Pinnacle stake limit

Each `/odds-drop` alert carries `limit`, Pinnacle's maximum stake on the alerted selection at the new price ([Pinnodds](https://pinnodds.com/blog/pinnacle-max-bet-limit-explained)). A drop on a market Pinnacle takes size on is stronger evidence than the same drop on a small-limit market. The bot records the limit as `pinnacle_limit` (with `pinnacle_limit_outcome` and the configured `pinnacle_min_limit`) on every captured strategy evaluation, and as `pinnacle_limit` in each latency signal's context. REST snapshot books have no alert and record `null`.

`PINNACLE_MIN_LIMIT` (default `0`, off) rejects entries whose alert's limit is below it (`pinnacle_limit_below_minimum`); while it is set, alerts without a limit are rejected (`pinnacle_limit_missing`). `PINNACLE_MIN_LIMIT_BY_SPORT` sets it per sport. Live limits are far lower than prematch ones, so choose a threshold from shadow data. `limit` is not in Pinnodds' field reference: confirm the feed sends it (`limit_present` in the feed stats) before setting a minimum. If a minimum is set and 20 alerts arrive without it, the `pinnacle_limit_field_missing` alert is raised.

The limit also orders selective execution: each queued opportunity ranks by `total_score + PINNACLE_LIMIT_RANK_WEIGHT × limit / largest queued limit`, so the move Pinnacle backs with the most money gets the full bonus and an unknown limit none. It only reorders: an opportunity must still reach `MIN_OPPORTUNITY_SCORE` on `total_score` alone. With the default weight of 0.2, a 0.75 score on the largest limit ranks ahead of 0.80 on a small one, but not ahead of 0.96.

## Pinnacle no-vig move

A price can drop because Pinnacle widened its margin rather than changed its opinion; then the no-vig price (`nvp`) barely moves. Alerts give `nvp` only after the drop, so the bot remembers each event outcome's last no-vig probability (`1 / nvp`, for up to 10,000 outcomes) and records the signed change since the previous alert as `pinnacle_nvp_move`, on strategy evaluations and latency signals. Every alert updates this history, including alerts on games still awaiting a SportsMeld match.

`PINNACLE_MIN_NVP_MOVE` (default `0`, off) rejects entries whose outcome's no-vig probability rose by less than the minimum, or fell (`pinnacle_nvp_unmoved`). The first alert on an outcome has nothing to compare with, records `null` and is not blocked, because the first move is often the largest. The move is measured against the previous alert on that outcome, which may be some time earlier.

## Pinnacle price age

A fair value is only as current as the oldest Pinnacle price behind it. If Pinnacle has repriced and the cached price has not caught up, the "edge" may not exist; and the fake edges that fill are disproportionately the bad ones, because a venue has no reason to pull a price that is wrong in its favour ([Pinnodds](https://pinnodds.com/blog/why-do-positive-ev-bets-disappear-when-i-click-them)). The drop stream reports only drops, so a price can move without an alert.

`PINNODDS_ENTRY_MAX_AGE_SECONDS` (default `5`, also capped by `OPPORTUNITY_TTL_SECONDS`) bounds the age of the oldest price used to price an entry: at evaluation (reason `stale_pinnacle_reference`) and again just before the order is sent (`stale_pinnacle_signal`). Exits and the feed health check keep the looser `PINNODDS_STALENESS_SECONDS` (15 s), since an exit needs a target more than precision.

The age is recorded on every evaluation (`pinnacle_reference_age_seconds`), entry order and resulting exit. Choose the limit from **Analytics → Performance by Pinnacle price age**: if entries on older prices do worse, lower it to the age where results turn. **Markouts after entry fills** gives the same answer sooner: it needs only fills, not closed positions, and shows by price age whether Kalshi kept moving toward the entry (positive) or against it (negative, adverse selection). Many stale-price skips mean the feed is the bottleneck; few, while edges still vanish, mean the race is being lost (see **Competition**).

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

Entries are IOC limit buys at the ask, sized by fractional Kelly: `KELLY_FRACTION` × edge ÷ (1 − price) of the bankroll, where the edge is the fee-adjusted exit edge. With $100, quarter Kelly, a 7¢ edge and a 52¢ ask that is 0.25 × 0.07 ÷ 0.48 = 3.6%, or 7 contracts. The (1 − price) term sizes as if the whole premium could be lost, which is conservative for a scalp.

The bankroll is not configured: it is the Kalshi account's equity (cash plus open positions), read at startup and on every reconciliation. An empty live account sizes every entry to zero; shadow and replay use `MAX_TOTAL_EXPOSURE` as a paper bankroll. Total exposure is capped at the same equity, and no order with its fee may cost more than the cash on the market's exchange shard, after positions and pending buys since the last balance read. There is no per-trade dollar or contract limit beyond that.

The size then shrinks to the contracts at the ask and to exit capacity: held quantity, pending buys and the new entry must fit within `MAX_ENTRY_TO_BID_DEPTH_RATIO` (0.5) times best-bid depth. The edge is checked again at the smaller size, where fee rounding is worse, and `MIN_ORDERBOOK_DEPTH` still applies. No room left is `no_executable_liquidity`. Evaluations record `kelly_size`, `ask_depth`, `bid_depth` and `size_limited_by`. Queued orders reserve capacity before they fill, so concurrent signals cannot size against the same room.

## Exit path

Open positions are checked on every Kalshi order-book update, with `EXIT_MONITOR_INTERVAL` as a fallback for timeouts and recovery. Each position is checked on its own, so an error on one never skips another's stop-loss or timeout, and a pending exit prevents a duplicate sell. Sells use a dedicated queue and worker, so entry validation (including REST verification) never delays them. Exit triggers, in order:

1. **Stop loss:** the executable bid fell `MAX_LOSS_CENTS` below the bid recorded at entry (or the entry price, if lower), so the entry spread does not count as a loss. The reference is saved with the position and survives restarts. Adding a lot moves it to the size-weighted average and never lowers it. A stop breached with no executable bid is a deferred urgent exit that sells once a bid returns. An empty bid side counts as a breach only after it has stayed empty for `EMPTY_BID_STOP_GRACE_SECONDS` (2), so a market maker pulling quotes for a moment around a score does not latch a full-size sale.
2. **Timeout:** contracts held for `MAX_HOLD_TIME_SECONDS`. Each add is its own lot, so only lots that reached the limit are sold.
3. **Convergence:** the Kalshi mid reached within `CONVERGENCE_THRESHOLD_CENTS` of the Pinnacle target and selling at the bid clears `MIN_NET_PROFIT_DOLLARS` after the exit fee (the entry fee is already paid, so it is not counted). No minimum hold, but it needs a fresh book within `MAX_BID_ASK_SPREAD`, `MIN_ORDERBOOK_DEPTH` at the bid, and a fresh verified Pinnacle fair value ([SIGNAL_VERIFICATION.md](SIGNAL_VERIFICATION.md)); a last known target alone never triggers it.
4. **Break-even:** a small profit after both fees, after `BREAK_EVEN_MIN_HOLD_SECONDS`.
5. **Edge gone:** the live fair value minus the spread is no more than `EDGE_GONE_EXIT_CENTS` above the bid, so holding has no upside left. This catches Pinnacle reversals before the stop, without a minimum hold. Convergence and break-even take precedence when they also apply.

Convergence, break-even and edge-gone sales at the bid are sized to the bid's depth; the rest stays monitored. The target follows the latest fresh Pinnacle price and otherwise keeps the last known one. Pinnodds streams drops of 5% or more by default, so smaller moves don't refresh it; `?min_drop=N` on `PINNODDS_SSE_URL` (floor 1) streams smaller drops at the cost of more alerts and REST requests.

### Maker exits

With `MAKER_EXITS_ENABLED=true`, convergence and break-even exits first rest a post-only sell one cent inside the ask (or at the ask, so it never crosses), saving the spread; `quadratic` fee series charge makers nothing and `quadratic_with_maker_fees` a quarter of the taker rate. It expires on Kalshi after `MAKER_EXIT_TIMEOUT_SECONDS` (5), even if the bot stops. Each position tries one maker exit; whatever remains then sells at the bid.

A resting maker exit is cancelled as soon as the bid falls below where it was placed, and it never suspends risk checks: if a stop, timeout, edge-gone or operator exit applies, it is cancelled and the position sells at the bid once Kalshi confirms. A maker order is never resubmitted; a 4xx releases the position at once, a network error leaves it for reconciliation. Maker exits are excluded from the fill-rate quality check, since they are meant to expire unfilled. Shadow mode fills them only from public trades after the queue ahead, so confirm maker fill rates in a small live run.

### Urgent exits

Stop-loss, timeout and operator exits first commit an `urgent_exit` requirement to the position (expired lots for a timeout, the whole position otherwise), so a price recovery cannot cancel it and a restart restores it. Each attempt sells only the visible bid depth within `URGENT_EXIT_MAX_SLIPPAGE_CENTS` (2) of the best bid; the bound is per attempt, not a cap on total loss. Missing liquidity is reported and retried, never counted as an exit.

While an urgent exit is unresolved its market cannot open entries, and once unresolved urgent quantity at entry cost reaches `MAX_URGENT_EXIT_EXPOSURE` ($100, scaled by allocation) all entries are blocked. The dashboard shows each one, and an alert is raised after `URGENT_EXIT_ALERT_SECONDS` (5).

On a stale book, stop-loss and timeout exits may still use its last two-sided quote for up to `STALE_EXIT_BID_MAX_AGE_SECONDS` (30); older, the exit waits for a fresh book. A pending exit whose result was lost is released after `PENDING_EXIT_STALE_SECONDS` (15), but only if no component still tracks the order, so a position is never sold twice.

## Shadow paper trading

Shadow mode trades exactly as live does, except that the exchange is simulated (`src/shadow/paper_exchange.py`). Orders take the live submission path with all its checks, and fills come back through the live handlers, so positions, exits, settlement, fees, P&L, kill switches and execution quality all run the real code. Kalshi supplies market data only; no order is ever sent to it.

How the paper exchange matches orders:

- **Latency.** Each order's round trip is sampled from a lognormal distribution: its mean is the `SHADOW_LATENCY_PERCENTILE` (95th) of the newest live run's recorded acknowledgement times, read once at startup from the live ledger without changing it, or `SHADOW_KALSHI_LATENCY_MS` (20) with fewer than 20 samples; its spread is `SHADOW_LATENCY_JITTER` (0.35, zero for fixed latency). `/status` shows which was used under `paper_trading`. Run live on the VPS first so shadow reflects that machine. An order is matched against the live book half a round trip after sending, so a price move or pulled depth meanwhile costs the fill; notifications take the other half, and orders can fill before a cancel arrives.
- **Taker orders** (entries and stop, timeout and edge-gone exits) walk the book within their limit and fill at each level's price; the rest is cancelled. Depth already taken stays deducted until a book update removes the level. No fill without a ready book within `ORDERBOOK_STALENESS_SECONDS`.
- **Resting maker sells** are refused if they would cross or the book is stale. Otherwise they queue behind displayed size and fill only from public buyer trades at or above their price, after that queue; one print is shared between paper orders, never multiplied. This may undercount fills. Orders expire at their `expiration_ts`.
- **Fees** are the bot's own per-market maker or taker fees.
- **Bankroll.** Paper equity is `MAX_TOTAL_EXPOSURE` plus the shadow ledger's realized P&L; paper cash is that less open cost, so sizing follows results.

Shadow writes to its own ledger, `SHADOW_LEDGER_DATABASE_URL` (`data/ledger-shadow.db`), never the live one, and using the same file for both is refused. The dashboard reads the ledger for the engine's mode. `SHADOW_PAPER_TRADING=false` records orders without filling them, in the live ledger.

What the model can't tell you:

- Latency is a modelled distribution, not measured execution. Its centre comes from measured acknowledgement times once a live run has recorded enough, but its spread is still `SHADOW_LATENCY_JITTER`, and one run's percentile may not represent another day's network.
- Paper orders don't move the real book or other traders. Only depth the paper exchange took itself is remembered.
- Maker fills rest on public trades and an estimated queue. Hidden or reserved size and Kalshi's priority rules are not modelled.
- After a restart, resting paper orders are gone: each is cancelled with the fills it had. Positions resume from the shadow ledger.

Treat shadow P&L as what the strategy would have earned at modelled execution, then confirm it against small live runs before sizing up.