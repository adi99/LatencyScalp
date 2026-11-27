# Signal verification

How Pinnacle signals are confirmed before a buy.

**A current price is mandatory.** A Pinnodds SSE alert or a Betfair suspension is not enough. Every entry needs a Pinnodds REST observation or a rule-compatible Betfair price within `VERIFIED_PRICE_MAX_AGE_SECONDS` (1 s), plus a current [contract-rule review](CONTRACT_RULES.md). Disabling REST without another price source blocks entries. Stops and timeouts never wait for verification.

## Pinnodds REST verification

`PINNODDS_REST_VERIFICATION_ENABLED` defaults to `true` (`false` in Betfair `enforce` mode) and is always off on the `stream` plan, whose small REST budget is kept for sport boards. When on, every submission needs a healthy `/kit/v1/details` observation within 1 second, the original alert must still be fresh, and the lower of the stream and REST fair values must still clear the edge check. Missing markets, wrong identities, prematch data, unhealthy boards, throttling and timeouts reject the entry.

Without a Betfair key, the first alert for a game also fetches a REST snapshot to learn whether it is two-way or three-way. A snapshot sets structure only; it never becomes a signal.

## Pinnodds upstream health

On Pro + SSE and Scale, Pinnodds `/health` is checked at startup, on a schedule and after `PINNODDS_DATA_SILENCE_SECONDS` (180) without odds. New entries are blocked (`pinnodds_upstream_degraded`) while it reports a status other than `healthy`, a source other than `ws`, or live data older than `PINNODDS_STALENESS_SECONDS`. Exits keep running. An access error (`invalid_key`, `plan_lacks_sse`, `key_expired`) stops the feed.

| Plan | REST limits | Used for | `/health` checks |
| --- | --- | --- | --- |
| `stream` | 20/min, 100/hour, 100/day | live sport boards only | off |
| `pro_sse` | 10/s | health, snapshots, verification | every 5 s |
| `scale` | 30/s | the same | every 2 s |

The plan is read from the account at startup. Pinnodds counts requests per key across restarts and other tools; after a 429 every request waits for `Retry-After`.

## Betfair verification

With `BETFAIR_ODDS_API_KEY`, [betfair-odds](https://betfair-odds.com/docs) supplies Betfair exchange prices as a second check: the matching Betfair outcome must also show an edge of at least `BETFAIR_ODDS_MIN_EDGE` (0.02, fixed) after the spread and fees.

| `BETFAIR_ODDS_VERIFICATION_MODE` | Behavior |
| --- | --- |
| `off` | Disabled (always, without a key) |
| `observe` | Every check is recorded; never blocks (default with a key) |
| `enforce` | Soccer, tennis, basketball, ice hockey, American football and baseball need Betfair confirmation at decision time and before every submission. Missing, stale, suspended, ambiguous or contradicting data blocks the buy |

Run `observe` first and review how often Betfair agrees before switching to `enforce`. Betfair quotes must be confirmed within `BETFAIR_ODDS_MAX_QUOTE_AGE_SECONDS` (5) and have enough liquidity at a tight spread; matching uses sport, start time and both names. `BETFAIR_ODDS_COMMISSION_RATE` (default `0`) adjusts the reference price only; the bot never bets on Betfair.

Betfair doesn't carry rugby, volleyball or esports. Their checks record `unsupported_sport` and never block, so they need Pinnodds REST verification for a current price: on the Stream plan, or with REST verification off, their entries are always rejected as `current_price_unverified`.

With `BETFAIR_ODDS_SUSPENSION_CONFIRMATION=true` (default), a Betfair suspension within 3 seconds of a Pinnacle drop can confirm its timing (`verified_suspension`). It is not price evidence and keeps every other check.

Each check is recorded and counted under `betfair_odds` in `/status`; Analytics shows the outcomes.
