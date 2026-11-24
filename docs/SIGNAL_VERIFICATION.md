# Signal verification

How Pinnacle signals are refreshed and cross-checked against Pinnodds REST snapshots and betfair-odds before a buy.

**A current price is mandatory.** A recent SSE alert or a suspension incident is not a current verified price. New entries need a Pinnodds REST observation or a rule-compatible Betfair price within `VERIFIED_PRICE_MAX_AGE_SECONDS` (1 s), plus a current [contract-rule review](CONTRACT_RULES.md). The Betfair modes below add checks but cannot waive this. Disabling REST without another price source blocks entries. Exit targets use the same rule; stops and timeouts never wait for it.

## Pinnodds REST bootstrap and verification

Without a Betfair key, the first full-game moneyline alert for a game fetches a complete REST snapshot in the background (`/kit/v1/details`, which must report the live board). It establishes whether the game is two-way or three-way; after that, two-way `nvp` alerts can infer the opponent's probability. A snapshot seeds structure only: it never becomes a signal or refreshes a price's age. Three-way prices need source-time evidence for every outcome, so quiet books may stay unavailable. Soccer `nvp` alerts can price the alerted outcome directly as `1 / nvp` without a snapshot; the other outcomes stay unknown and cannot trigger entries.

With `BETFAIR_ODDS_API_KEY` set, REST bootstrap and stale-signal refresh are off for the sports betfair-odds carries, and Betfair supplies the structure. Rugby, volleyball and esports, which it doesn't carry, keep both.

Pinnodds may send an unused draw as `null`. Complete tennis and volleyball snapshots with both participants priced accept that; other sports need explicit or previously validated two-way structure. A soccer or known three-way game without a valid draw is rejected.

Snapshot failures are counted in the feed stats (`snapshot_failure_reasons`, `last_snapshot_failure`) with codes such as `snapshot_board_not_fresh`, `snapshot_required_draw_missing`, `snapshot_null_draw_structure_unknown` and `snapshot_event_identity_mismatch`. These are history, not a current health verdict.

Before buying, the cached signal is checked. If it is stale and there is no Betfair key, a snapshot is fetched at once (no pacing: `PINNODDS_SNAPSHOT_MIN_INTERVAL_SECONDS=0`) and retried once after `PINNODDS_SNAPSHOT_RETRY_DELAY_SECONDS` (50 ms). With a Betfair key, a stale signal is rejected. A REST response alone cannot revive an expired signal, because it has no per-price timestamp. 429s respect `Retry-After`.

**REST entry verification.** `PINNODDS_REST_VERIFICATION_ENABLED` defaults to `true`, or `false` in Betfair `enforce` mode (which confirms every entry from Betfair's local cache instead). It is always off on the `stream` plan, where an explicit `true` is a configuration error, because that plan's 100 daily requests are kept for sport boards. When on, every submission attempt needs a healthy `/kit/v1/details` observation within `PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS` (1.0, board age plus request time), the original SSE signal must still be fresh, and the lower of the stream and REST fair values must still clear the sized edge check. Missing markets, wrong identities, incomplete three-way prices, prematch data, unhealthy boards, throttling and timeouts reject the entry; no result is reused.

## Pinnodds upstream health

Pinnodds documents how to tell stale prices from quiet markets ([staleness](https://pinnodds.com/docs#staleness)): REST responses carry `X-Data-Status`, `X-Data-Age-Ms` and `X-Data-Board`, and every snapshot must be `fresh` on the `live` board. The drop stream has no such signal, and an alert's `alerted` time keeps looking fresh even when Pinnodds' own feed has fallen back to slower polling. The API key is sent only in the `x-api-key` header. An access error on the open stream (`invalid_key`, `plan_lacks_sse`, `key_expired`, …) stops the feed and raises `pinnodds_access_denied`.

On Pro + SSE and Scale, `/health` is checked at startup, on a schedule, and after `PINNODDS_DATA_SILENCE_SECONDS` (180) without an odds frame. New entries are blocked (`pinnodds_upstream_degraded`) while the last answer reports:

- `status` other than `healthy` (`degraded_reason` is logged), or
- `source` other than `ws`, or
- `live_write_age_ms` missing or above `PINNODDS_STALENESS_SECONDS`.

A healthy answer clears it; exits keep running, and an unanswered check keeps the previous state. The control plane shows it under `feeds.pinnodds_health`.

`PINNODDS_PLAN` sets one budget for all Pinnodds REST requests; requests past it are not sent (a snapshot is skipped, verification rejects the entry):

| Plan | REST limits | Spent on | `/health` schedule | Soonest recheck (silence, degraded) |
| --- | --- | --- | --- | --- |
| `stream` | 20/min, 100/hour, 100/day | live sport boards only | off | off |
| `pro_sse` | 10/s, 1/s kept for `/health` | `/health`, gap backfill, snapshots, verification, volleyball board | every 5 s | 2 s |
| `scale` | 30/s, 1/s kept for `/health` | the same | every 2 s | 1 s |

**Stream plan.** No health checks, gap backfill, per-event snapshots or entry verification; boards refresh at startup and for unknown games, at most every `PINNODDS_STREAM_BOARD_MIN_GAP_SECONDS`. Per-alert freshness, stream-silence checks and 429 cooldowns still apply. The local budget resets on restart, but Pinnodds' per-key quota does not.

**Bootstrap recovery.** Once a snapshot establishes a game's structure, its latest pending alert is re-evaluated if its original ages still fit the opportunity lifetime, keeping its alert ID and timestamps.

**Reconnects.** `PINNODDS_CONNECT_TIMEOUT_SECONDS` (5) bounds connecting. Reconnects back off exponentially with jitter, capped at 30 s, or longer when a 429 says so. Authentication and plan failures stop the feed.

**429.** Pinnodds counts requests per key on its servers, across restarts and other tools. After any 429, every REST request waits for `Retry-After` or `retry_after_ms`. The dashboard's connection test reads only the account endpoint (`/panel/api/me`).

## betfair-odds verification

[betfair-odds](https://betfair-odds.com/docs) relays Betfair exchange prices, a second sharp price. Before a buy, the matching Betfair outcome's no-vig probability must also show an edge over the Kalshi ask after the spread and round-trip Kalshi fees of at least `BETFAIR_ODDS_MIN_EDGE` (default `0.02`; `0` accepts break-even). Pinnacle separately needs `MIN_EDGE_THRESHOLD` (0.05); set both to 0.05 to require the same edge from each. Fees use the same per-market calculator at the order's size, with the exit priced at Betfair's own modelled convergence price.

`BETFAIR_ODDS_VERIFICATION_MODE`:

| Mode | Behavior |
| --- | --- |
| `off` | Disabled. Without `BETFAIR_ODDS_API_KEY`, other modes fall back to Pinnodds only; `enforce` without a key fails configuration |
| `observe` | Every check is recorded; entries are never blocked (default when the key is set) |
| `enforce` | For the sports betfair-odds carries (soccer, tennis, basketball, ice hockey, American football, baseball), requires confirmation at decision time and before every submission. Missing, stale, suspended, ambiguous, invalid or contradicting data blocks the buy |

Run `observe` first and review how often Betfair agrees: a book still catching up with Pinnacle can fail the threshold and block a trade in `enforce`.

**Feed.** One WebSocket on the in-play `live` feed (`BETFAIR_ODDS_WS_URL`, documented p50 about 52 ms); plans allow one connection. `BETFAIR_ODDS_WS_MODE=delta` (default) sends only changed rows; `full` resends whole events, hundreds of KB each, and risks eviction (betfair-odds drops a connection whose backlog stays above 1 MB for 60 s). Messages over `BETFAIR_ODDS_MAX_MESSAGE_BYTES` (8 MiB, at most 64 MiB) reconnect the feed. Verification reads only the local cache, adding no network wait. It needs a complete validated snapshot, activity within `BETFAIR_ODDS_MAX_AGE_SECONDS`, and board and snapshot ages under 30 seconds. Clock skew can only make it reject more, not less. A reconnect waits for a new complete snapshot.

**Quotes.** Every runner of the selected market must have been confirmed by the source within `BETFAIR_ODDS_MAX_QUOTE_AGE_SECONDS` (5): `quote_age_seconds` is the oldest confirmation, `price_change_age_seconds` the oldest price change, `observation_age_seconds` the receipt age. Heartbeats, snapshots and rows without timestamps never renew a confirmation. Status is tracked per market, so a totals suspension doesn't affect the winner market; an explicit `inPlay=false` rejects as `market_not_in_play`, a closed market as `market_not_open`, and a status that cannot be assigned as `market_status_unknown`.

**Matching.** Each check re-matches by sport, start within `BETFAIR_ODDS_START_TOLERANCE_MINUTES` and both names, using team context (squad suffixes `B`/`C` and `W`/`M` must agree) or player context for tennis. Shared words alone don't match ("Manchester United" is not "Manchester City"); abbreviations do ("LA Lakers", "Djokovic N."). Two-way moneylines compare with `MONEY_LINE` (or a two-runner `MATCH_ODDS`), matched by runner name; three-way soccer with `MATCH_ODDS`, whose `sortPriority` 1 and 2 must be the participants and 3 the draw, and whose order must agree with the names (`runner_order_mismatch`). Back/lay midpoints are normalized across runners, and each runner needs `BETFAIR_ODDS_MIN_LIQUIDITY` at both prices and a gap within `BETFAIR_ODDS_MAX_SPREAD`.

**Commission.** `BETFAIR_ODDS_COMMISSION_RATE` (default `0`, since quotes exclude it and rates vary; `0.02` for 2%). With rate `c`, back odds `B` imply `1 / (1 + (B - 1) * (1 - c))` and lay odds `L` imply `(1 - c) / (L - c)`; the two are averaged and normalized. It only adjusts the reference price; the bot never bets on Betfair.

**Suspension confirmation.** With `BETFAIR_ODDS_SUSPENSION_CONFIRMATION=true` (default), a fresh Pinnacle drop that shortens the bought outcome's odds can be confirmed by a timestamped suspension of the matching in-play Betfair winner market, both within `BETFAIR_ODDS_SUSPENSION_WINDOW_SECONDS` (3) of each other. The result is `verified_suspension` (`verification_kind=incident`, `price_verified=false`) with no Betfair probability. An incident confirms timing only, not direction or price, so it is not current price evidence. It bypasses ranking but keeps Pinnacle's fee-adjusted edge, liquidity, portfolio limits and submission checks. A suspension arriving after a rejected Pinnacle alert retries that alert while it is fresh. Latency reports split outcomes into `betfair_cohorts.price`, `.incident` and `.unverified_or_unavailable`; these are observations, not proof of profit.

**Results.** Rugby, volleyball and esports aren't carried, so their checks record `unsupported_sport` and never block, even in `enforce`; they rely on the SSE signal plus REST verification, which stays on for them in `enforce` (an explicit `PINNODDS_REST_VERIFICATION_ENABLED=false` turns it off for all sports). An entry still needs a current price, which for these sports only REST verification can supply, so on the Stream plan (no REST verification) or with `PINNODDS_REST_VERIFICATION_ENABLED=false` their entries are always rejected as `current_price_unverified`; an alert alone never prices an entry. An unknown sport is never treated as uncovered. Other unverified reasons are `no_betfair_odds_event`, `ambiguous_event`, `stale_feed`, `stale_quote`, `suspended`, `no_comparable_market`, `runner_not_found`, `runner_order_mismatch`, `incomplete_book`, `invalid_liquidity`, `thin_book`, `wide_book`, `no_kalshi_quote` and `betfair_odds_disagrees`. Each check is captured as a `betfair_odds_verification` event with Betfair's probability, its divergence from Pinnacle and its edge, and counted under `betfair_odds` in `/status`.