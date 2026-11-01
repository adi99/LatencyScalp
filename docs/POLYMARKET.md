# Polymarket

The bot trades Kalshi, Polymarket, or both, chosen with `TRADING_VENUES` (`kalshi` by default) or in the dashboard under **Settings → Trading venues**. Measure first with the lag observer, then run in shadow mode, before trading Polymarket live.

| Venue choice | What it trades | Needs | Modes |
| --- | --- | --- | --- |
| Kalshi | Kalshi markets | Pinnodds, SportsMeld, Kalshi keys | shadow, live |
| Polymarket | Polymarket markets only; Kalshi is never contacted | Pinnodds and SportsMeld keys, plus a Polymarket wallet key or session key (live) | shadow, live |
| Kalshi + Polymarket | Each outcome on the one venue with the higher estimated net execution value | All of the above | shadow, live |

In Polymarket-only mode alerts are matched to Polymarket games directly, so a game Kalshi does not list is not counted as an unmapped event.

| Phase | Scope |
| --- | --- |
| 0. Measure | Read-only lag observer and report; no credentials, no orders |
| 1. Venue layer | `src/venues/`: exchange-neutral interface, fee model, Kalshi adapter |
| 2. Trading | `src/polymarket_venue/`: FAK orders signed with the official SDK, user stream, on-chain settlement |
| 3. Routing | Each outcome is compared across both venues and entered on the one with the higher estimated net execution value |
| 4. Dashboard | Polymarket connection and settings, venue filters and labels, analytics by venue |

## Why measure first

Polymarket holds marketable orders on live sports markets for the market's `secondsDelay` before matching them. The docs do not give a typical value ([order lifecycle](https://docs.polymarket.com/concepts/order-lifecycle)); in a sample of 100 open moneyline markets on 2026-10-23, 87 reported 1 second and 13 reported 0, all of them NBA or MLB games that had not started. Shadow mode assumes at least `SHADOW_POLYMARKET_SECONDS_DELAY` (1 s by default). An order cannot be cancelled during the delay. This bot's edge is a lag of a few seconds, so the delay can consume it. The observer measures whether lagging asks are still there once the delay has passed.

Check your jurisdiction before going any further. Polymarket blocks opening positions from several countries, including the United States and the United Kingdom ([geoblock](https://docs.polymarket.com/api-reference/geoblock)).

## Running the observer

1. In `.env`, set `POLYMARKET_OBSERVER_ENABLED=true` and keep `OPERATING_MODE=shadow`.
2. Run the bot as usual, through `python main.py` or the dashboard. The observer uses only Polymarket's public Gamma API and market WebSocket.
3. After a few sessions of live games, run:

```bash
python scripts/polymarket_lag_report.py
```

Add `--json` for machine-readable output. Records are appended to `POLYMARKET_OBSERVER_FILE` (default `data/polymarket_observations.jsonl`), one JSON line per matched alert, plus a `stats` line every 5 minutes and at shutdown.

## What is recorded

Startup now launches budgeted fixture discovery before listening for alerts.
It reads the documented Pinnodds live and prematch sport boards for monitored
sports, queues identities through the existing SportsMeld resolver, and never
publishes those REST prices as signals. Start the bot before the matches begin:
warmup runs concurrently with the feed, so an alert arriving during startup can
still encounter a cold mapping. The first-alert lookup described below remains
the fallback for undiscovered, changed, expired, or unavailable mappings.

Discovery covers starts from four hours ago through the next 24 hours, at most
5,000 identities per pass. Each pass has a 30-second deadline. Pro + SSE and Scale
repeat it every five minutes; Stream runs it once at startup, spending up to two
additional REST requests per monitored sport from the shared allowance. It adds
no Stream health checks or scheduled REST polling. A restart spends that startup
allowance again. Exhausted budgets and withheld boards leave discovery incomplete.

Existing venue startup prepares connections and trading prerequisites. The Kalshi
index loads shard metadata and subscribes to books; Polymarket's catalog loads
asset IDs, ticks, minimum sizes, fees and delays, and its existing prefetch loop
subscribes to games within one hour of starting (and four hours after). Catalog
data and subscription requests do not establish book readiness: validated
snapshots and all normal entry checks remain mandatory. Warmup does not fund
shards, approve tokens, invent missing metadata, or declare markets tradeable.
`market_warmup` in runtime status reports progress and timeouts; its Polymarket
snapshot count is diagnostic, not an admission gate. Identity checks on each
alert still invalidate mappings when participants, start time or structure change.

This removes discovery work from the first opportunity only when warmup succeeds;
it does not save a batching interval on every trade. Endpoint contract:
[Pinnodds REST markets](https://pinnodds.com/llms-full.txt).

The observer receives each Pinnodds alert after it has been normalized and devigged. That happens whether or not Kalshi has a market for the game. It matches the alert to a Polymarket game through SportsMeld, exactly as Kalshi games are matched: the first alert for a game queues it, SportsMeld resolves it in the background (a 500 ms batching delay plus the API round trips), and that alert is then evaluated as soon as the match lands, against fresh books and the latest fair value (on Kalshi and Polymarket alike). SportsMeld also decides which Polymarket outcome is the home team and which the away team. The outcome structure must agree (a draw on both sides or on neither), exactly one game must match, and a same-teams doubleheader must be separable by start time. Anything doubtful is rejected. There is no local fallback: while SportsMeld is unreachable, no Polymarket game is matched.

Requests follow [SportsMeld's best practices](https://sportsmeld.arbitragex.pro/docs#best-practices), for Kalshi and Polymarket alike: every row carries an id and, when the start is exact, a timestamp, so SportsMeld's 12-hour window keeps different games between the same teams apart. Only venue games starting within 12 hours of a pending Pinnacle event are sent, including games on a neighbouring Eastern date. With Kalshi and Polymarket both on, one resolution loop drives both venues, and each venue sends its own two-source request (Pinnacle + Kalshi, Pinnacle + Polymarket), concurrently. A combined three-source request is not used: SportsMeld does not merge three sources into one cluster, so for a game listed on all three it returns two as `partial` and leaves the third unmatched, losing that venue's match. Each venue checks its own pairing and sides, and both send the newest version of each event any venue queued, so a reschedule seen by one venue applies to both. A game matched on both venues in the same pass is announced only once both have finished, and its waiting alert is then evaluated once across both, with each outcome routed to one venue by estimated net execution value ([routing](#routing-between-venues), [execution-value assumptions](EXECUTION_VALUE.md)). All SportsMeld limits come from the plan chosen next to the API key in the dashboard (`SPORTSMELD_PLAN`): requests per second and events per source (every request has two sources, which every plan allows). A lower per-token rate reported by SportsMeld is honoured, but the bot never exceeds the plan. Rows are sorted so repeated requests hit SportsMeld's cache, a 429 waits for `Retry-After`, only the `match` verdict is trusted, and ambiguous names are rejected. To report a wrong match, run `python scripts/sportsmeld_feedback.py` (for example `fp --sport soccer --event "A" "B" --event "C" "D"`).

SportsMeld matches within one sport. Gamma lists leagues rather than sports, so each game's sport comes from its league's tags (Soccer, Basketball, Hockey, baseball, Tennis, Volleyball, Rugby, american football), from a major-league tag (NBA, WNBA, NCAAB, March Madness, EuroLeague, NFL, CFB, MLB, NHL), or from a short override list for untagged leagues. Games in a league that cannot be classified (for example cricket or esports) are never matched.

For each outcome the observer records:

| Field | Meaning |
| --- | --- |
| `samples` | Bid, ask, sizes and net edge at receipt and at 0.5, 1, 2, 3, 5, 10, 20 and 30 s, plus at the market's `secondsDelay` |
| `tradeable_at_receipt` | The bot's entry rule held: net edge after spread and round-trip taker fees ≥ `MIN_EDGE_THRESHOLD`, and spread ≤ `MAX_BID_ASK_SPREAD` |
| `survived_delay` | For tradeable outcomes: whether the receipt ask was still offered after `secondsDelay`. This is an upper bound, since it ignores network time and queue position |
| `first_ask_change_ms`, `gap_closed_ms`, `converged_ms` | When the ask first moved, when the edge fell below the threshold, and when the mid reached fair value |
| `kalshi` | The same rule for the outcome's Kalshi market, at the same checkpoints, once the bot has mapped that event to Kalshi |

Edges use Polymarket's per-market fee schedule (`C × rate × p × (1 − p)`, 5% for sports, taker only), priced at `POLYMARKET_OBSERVER_REFERENCE_SIZE` contracts.

## Reading the report

Polymarket is worth Phase 2 only if all of these hold over a meaningful sample:

- A real share of outcomes are **tradeable at receipt**.
- A clear majority of those **survived the sports delay**.
- The median **gap closed** time is comfortably longer than the delay plus your order round trip.

If outcomes are tradeable at receipt but rarely survive the delay, the delay is consuming the edge.

## Trading

### How Polymarket fits in

Polymarket outcomes are addressed by tickers of the form `PM-<asset_id>`. The executor, ledger, position manager, exit monitor, kill switches and reconciliation handle them exactly as they handle Kalshi tickers, so every existing safeguard applies. The venue of any ledger row is recoverable from its ticker, so the ledger schema is unchanged.

- **Orders.** All orders are share-sized limit orders. Entries are posted as GTD and any unfilled remainder is cancelled immediately, so an entry never buys more shares than were reserved. A FAK buy would not guarantee that: Polymarket sizes FAK/FOK buys by their dollar amount, so at better prices they fill extra shares ([V2 migration guide](https://docs.polymarket.com/migrate/polymarket-v2/api-integrations)). The GTD expiry (five minutes, which Polymarket ends one minute early) bounds a remainder whose cancel fails. Exits sell as FAK, which is sized in shares. Orders below the market's minimum size are not sent, exits included, because Polymarket rejects them. A partial fill can leave a position below that minimum: it cannot be sold on the order book, so it is held until the market resolves (logged once as critical and listed under `held_to_resolution` in the exit monitor's statistics). An exit is never sized to leave such a remainder: it is raised to the minimum, or sells the whole position. When the bid holds fewer shares than that order, it would fill only partly and could still strand a remainder: a convergence or break-even exit then waits for more depth, while a stop-loss, timeout or edge-gone exit sells anyway and logs a warning, since cutting the risk comes first.
- **Maker exits.** On by default (`POLYMARKET_MAKER_EXITS_ENABLED=true`; set `false` to always sell at the bid; separate from Kalshi's `MAKER_EXITS_ENABLED`, which is off by default), convergence and break-even exits first rest a [post-only](https://docs.polymarket.com/trading/place-orders#post-only-orders) sell one cent inside the ask, or at the ask, exactly as on Kalshi ([STRATEGY.md](STRATEGY.md#maker-exits)). Makers pay no fee and share the sports [maker rebate](https://docs.polymarket.com/programs/maker-rebates) (15% of taker fees), but the main gain is not selling into the bid. If the bid falls below where it stood when the order was placed, the order is cancelled at once and the position sells at the bid, so waiting for a maker fill never leaves it exposed to a falling market. The order is a GTD because post-only requires GTC or GTD, and its expiry is the CLOB's minimum of three minutes plus margin, so the bot itself cancels it after `MAKER_EXIT_TIMEOUT_SECONDS`; the exit monitor cancels it two seconds later if that fails, and the GTD expiry is the last backstop. A price the book has moved through is refused (`post_only_would_cross`) and the position sells at the bid on the next check. A cancelled maker exit reads its matched size from the CLOB at once, so a stop loss that cancels it is not held up by the settlement grace. Maker exits are not sports-delayed, since they never match on arrival. Shadow mode's maker fills are a queue model on public trades ([STRATEGY.md](STRATEGY.md#shadow-paper-trading)), so watch real fill rates in the first live sessions and turn the switch off if they rarely fill.
- **Sports delay.** A marketable sports order can return `delayed` and match after the market's `secondsDelay`. It stays pending, with its risk reserved, until the order and its trades resolve. An entry's remainder is cancelled only after the delay, never during it. An entry that finds no match during the delay comes back `unmatched` and is placed on the book ([order lifecycle](https://docs.polymarket.com/concepts/order-lifecycle)), so it is cancelled like any other remainder; an `unmatched` FAK exit was killed and needs no cancel.
- **Settlement.** A fill is booked only when its on-chain trade reaches `POLYMARKET_FILL_CONFIRMATION` (`CONFIRMED` by default). A trade that fails on-chain is never booked. Exits sell only settled shares.
- **Fees.** Polymarket charges takers `rate × p × (1 − p)` per share (5% for sports) in cash: on a buy the fee is paid on top, so the full share count is received; on a sell it is deducted from the proceeds. Entry decisions use the bot's fee calculator, which rounds each order's fee up to the cent: slightly conservative. Each fill records the exact fee.
- **Reconciliation.** Positions, open orders, recent fills and balances from both venues are merged and compared with the ledger. While trades are settling, or within `POLYMARKET_SETTLE_GRACE_SECONDS` of a fill, differences are classified as expected lag rather than divergence.
- **Market resolution.** A position still held when its market resolves (for example a remainder below the minimum order size) is booked at the resolution payout: $1 a share if it won, $0 if it lost, $0.50 for a 50/50 resolution, with no fee. Booking happens once, through the ordinary fill path, so P&L, trade history and the dashboard include it. Until it is booked, reconciliation treats the market as settling rather than as a divergence. Kalshi positions held to settlement are booked the same way once the market is `finalized`. Winning shares are then redeemed for pUSD automatically when the bot signs with the wallet private key and has a relayer API key (`POLYMARKET_RELAYER_API_KEY` and `POLYMARKET_RELAYER_API_KEY_ADDRESS`). A session key cannot redeem; without a relayer key, redeem on polymarket.com.
- **Safety at startup.** The bot checks the account's close-only mode and Polymarket's geoblock. If either applies, Polymarket entries are blocked; exits still run.
- **Geoblock rechecks.** Polymarket says to check the geoblock before placing orders, and this machine's IP can change. The bot rechecks every 10 minutes, and retries a failed check after 5, 15, 30, 60 and then every 120 seconds. Entries wait for the first successful check. After that, a failed check keeps the last answer for up to an hour; beyond that, entries are blocked until a check succeeds. A block lifts when a later check allows trading, but other entry blocks, such as the kill switch or close-only mode, are unaffected.
- **Market lifecycle events.** The market stream subscribes with `custom_feature_enabled`. When Polymarket reports a market resolved, the settlement monitor checks held positions at once instead of waiting for its 60-second sweep, and that market's books are unsubscribed unless still held. When a new moneyline sports game is listed, the catalog refreshes early, at most once every two minutes, instead of waiting up to 15 minutes. The `best_bid_ask` events are not used.
- **Rate-limit warnings.** Polymarket has per-signer order and cancel limits, which have run in warning mode since July 24, 2026. A response that live enforcement would reject logs a warning, at most once a minute. The latest limit state and the warning count appear in the Polymarket client's rate-limit stats.
- **Time limits.** An order post or cancel that gets no answer within 3 seconds is abandoned. A post that timed out may still have reached the exchange, so it is handled like any other uncertain submission: its risk stays reserved until the order is identified from its terms. An entry is also never sent after its signal's deadline (the same one Kalshi entries use), and that deadline shortens the time limit too. The limits matter because Cloudflare queues throttled requests rather than refusing them, and Kalshi and Polymarket exits share one worker.
- **Routine rejections.** Refusals that describe the market rather than the account (a FAK or FOK order with nothing to match, the sports delay, a market not yet open, a post-only order that would cross) are recognised by Polymarket's documented messages and do not count toward the kill switch's API-error limit. Balance, signing, wallet and unknown refusals still count.
- **Book subscriptions.** Each outcome's book streams until its game is over (start plus `POLYMARKET_MAX_GAME_HOURS`) and is then unsubscribed, once a minute, unless the ledger holds a position or pending order on it or the trading client has an open or uncertain order. This keeps the market-channel subscription from filling up over a long run.
- **Out-of-sync books.** The market channel has no sequence numbers, but every `price_change` carries the exchange's best bid and ask after the change. A book whose own best prices disagree has missed an update: it is marked unready (no entries, and exits wait for a fresh bid) and resubscribed for a new snapshot. If none arrives within about 10 seconds, the connection is rebuilt. Keep-alive `PONG` frames do not count as book data, so they never keep a book fresh.
- **Order heartbeats.** In live mode the bot sends Polymarket's order heartbeat every 5 seconds (`POLYMARKET_ORDER_HEARTBEATS_ENABLED`, on by default). If the bot stops, the CLOB cancels all of the wallet's resting orders, such as entry remainders and maker exits, within 10-15 seconds, much as Kalshi's order group does. This also applies to a normal shutdown, and to anything else resting on the same wallet. Two missed heartbeats in a row raise a critical log and count once toward the kill switch's API-error limit.
- **Post-only mode.** For about two minutes after a matching-engine restart, Polymarket accepts only post-only orders. Entries and taker exits pause, but maker exits, which are post-only, still go out.

### Shared executor adapter contract

`PolymarketTradingClient.create_order()` accepts limit orders only. For entries and taker exits, `time_in_force` is omitted or `immediate_or_cancel`: entries use GTD with remainder cancellation, while taker exits use FAK. Post-only sells accept an omitted value or `good_till_canceled` and require `expiration_ts` for local cancellation. Unsupported order types and time-in-force values return `not_submitted` without contacting the exchange.

`get_orders()` supports `status="open"` only and includes locally pending orders. Optional `ticker` and positive integer `limit` filters apply after merging those pending orders. Reconciliation omits the limit to retain the complete open-risk view; historical status queries raise `ValueError`.

### V1 and V2

Polymarket uses "V1" for several things; only one is still in use, and on purpose.

| "V1" | Polymarket's status | In the bot |
| --- | --- | --- |
| CLOB V1: V1 SDKs and V1-signed orders | Retired April 28, 2026 ([changelog](https://docs.polymarket.com/changelog/predictions)) | Not used. Orders go through the unified SDK (`polymarket-client`) with V2 signing, pUSD collateral and Deposit Wallets or session keys |
| CLOB V1 Neg Risk Adapter | Retired July 17, 2026 | Not used; the SDK chooses the contracts |
| Data API v1 | Frozen, still serving | Not used |
| V1 (CTF) markets, Gamma `version: "v1"` | Live. The [Protocol V2 guide](https://docs.polymarket.com/migrate/polymarket-v2/api-integrations) says to keep CTF support, and existing CTF holdings are not converted | Kept: the outcome ID comes from `clobTokenIds` for V1 markets and `positionIds` for V2 markets (`catalog.py`), and resolved positions are redeemed on either (`gateway.py`) |

V1 market support must stay until those markets are gone. On October 8, 2026, all 1,000 active markets sampled from the Gamma API, sports games included, were `version: "v1"`: without V1 support there would be nothing to trade, and V1 positions already held could not be exited or redeemed.

### Routing between venues

For each alerted outcome the bot selects one directional venue. It estimates net execution value at feasible sizes after cash, exposure, edge, fee and liquidity checks, capped by ask depth and exit bid capacity. Polymarket's minimum order size and sports matching delay apply; unknown or invalid `secondsDelay` prevents candidacy. Candidates below `MIN_PROFIT_AFTER_FEES` per share or with an invalid book are dropped, and the highest expected net dollars wins. Admission rechecks the selected venue before reserving capital. A definite rejection before admission can retry on that venue; queued orders and uncertain admissions block retries. A late SportsMeld match cannot switch the same alert/outcome to another venue. Games without a usable Kalshi market are evaluated on Polymarket alone. See [EXECUTION_VALUE.md](EXECUTION_VALUE.md) for the assumptions behind the estimate. Portfolio risk groups a Polymarket entry under the game's Kalshi event when it has one, otherwise under the Pinnacle event, so positions on both venues count together toward event and correlated exposure limits.

### Enabling it

1. Run the lag observer and check the report (above).
2. Use a dedicated wallet holding only the funds you intend to trade. Any other activity on it shows up as reconciliation divergence and blocks entries.
3. Give the bot a signing key: either a session key (see below; recommended) or your wallet's private key under **Connections → Polymarket private key**. Click **Test saved connection**. The test checks region access, authenticates the wallet and reads its pUSD balance; it never places an order.
4. Under **Settings → Trading venues**, choose **Polymarket** or **Kalshi + Polymarket**, then start the engine in **shadow** mode from **Operations**. Polymarket decisions are recorded without orders and without needing the key.
5. Only then start in **live** mode.

### Signing keys

Every Polymarket order must be signed by a private key; API key, secret and passphrase only authenticate requests. The bot accepts either of two keys, and one is enough:

| Setting | Dashboard connection | What it is |
| --- | --- | --- |
| `POLYMARKET_PRIVATE_KEY` | Polymarket private key | Your wallet's own key. Trades for `POLYMARKET_WALLET_ADDRESS` when set, otherwise for the key's own Deposit Wallet. Accounts created before May 4, 2026 hold funds in a Proxy or Safe wallet and must set the address ([wallet types](https://docs.polymarket.com/trading/wallets-auth)) |
| `POLYMARKET_SESSION_KEY` | Polymarket session key | A key your wallet authorized to trade. Requires `POLYMARKET_WALLET_ADDRESS` |

With both set, orders are signed with the session key, and startup logs which key is in use.

### Trading with a session key (recommended)

Instead of giving the bot your wallet's owner key, authorize a **session key**: a separate key that can place and cancel CLOB orders for your Deposit Wallet but can never withdraw funds. Authorizations last 180 days and can be revoked at any time ([session keys](https://docs.polymarket.com/trading/session-keys)).

1. Fund your Deposit Wallet with pUSD.
2. Get Builder API credentials from Polymarket; they are required to authorize session keys.
3. Run the setup script. It asks for the owner key and Builder credentials without echoing them, or reads them from `POLYMARKET_OWNER_PRIVATE_KEY` and `POLYMARKET_BUILDER_API_KEY` / `_SECRET` / `_PASSPHRASE`:

```bash
python scripts/polymarket_session_key.py create
```

The new session key is saved, before it is authorized, into the OS credential store as the dashboard's **Polymarket session key** connection (a saved wallet private key is left in place), and your wallet address is saved as a setting, so the bot uses both on its next start. The key is never printed. Use `--store file` to write it to a protected file under `data/private-keys/` instead (then set `SECRET_PROVIDER=file` and `POLYMARKET_SESSION_KEY_FILE`). `--scope CLOB` (default) limits the key to order-book trading.

4. Remove the owner key from the trading machine. `python scripts/polymarket_session_key.py list` shows active keys and their expiry; `revoke --address 0x…` disables one. Renew before expiry by creating a new key and revoking the old one.

With a session key, `POLYMARKET_WALLET_ADDRESS` must be your Deposit Wallet (the script sets it). Leave the three `POLYMARKET_API_*` values empty; they are derived from the session key.

### Known limits

- **Crash during submission.** Polymarket has no client order ID. If the bot crashes after posting an order but before recording the exchange's order ID, the resulting fill cannot be linked. Reconciliation flags it as unrecoverable and blocks entries until you review it.
- **Latency telemetry.** Polymarket's market channel has no sequence numbers, so a missed update is caught only when the exchange's reported best prices disagree with the local book (see **Out-of-sync books** above). A missed change below the top of the book goes unnoticed until it reaches the top. Fill timing counts from when a trade arrives on the user stream; fills found only by polling get no receipt time. See [LATENCY.md](LATENCY.md#polymarket).
- **Windows App Control.** The SDK depends on `pycryptodome`, whose native files some Windows policies (Smart App Control) block. The dashboard's connection test reports this. Allow the files in Windows Security, or run the bot in Docker or WSL.

## Delay-aware admission and measurement

Missing, nonfinite, negative, Boolean or malformed `secondsDelay` is unknown,
not zero. Unknown delay blocks new buys, including direct trading-client calls;
explicit zero remains valid. Held outcomes with missing catalog data retain
unknown delay and remain exit-only.

Admission and submission require the complete execution budget to fit strictly
inside the signal's remaining lifetime. The budget includes elapsed local work
and queue time, a rolling p99 request allowance, and the configured exchange
delay. The existing fresh-price/fee/depth revalidation still runs. Queue and
request estimates use at most 512 samples from the last ten minutes, measured
with monotonic clocks. Floors are `POLYMARKET_REQUEST_TAIL_FLOOR_SECONDS=1.0`
and `POLYMARKET_QUEUE_TAIL_FLOOR_SECONDS=0.1`. Measure before lowering them.
Request timing includes SDK preparation and any server-side hold included in
the response; adding the configured hold can therefore overestimate the
budget conservatively. A standalone client without an executor deadline uses
a five-second allowance. This deadline gate does not predict future prices.

Enable `POLYMARKET_OBSERVER_ENABLED` to collect full-horizon quote-survival
evidence. When trading and observing together, they share the latency estimates.
Each observation records its horizon and component allowances; the lag report
separates `survived_execution_horizon` from the older exchange-delay-only metric.
Unknown delays and horizons beyond the observation window remain unmeasured,
not successful. Survival requires sufficient reference-size depth and the
fee-adjusted edge at the later checkpoint, with no observed earlier gap closure
or stream interruption. Static source fair values and discrete observations
still limit what this evidence can establish; it is not an execution simulation.

Execution-quality diagnostics expose `actual_filled_entry_markouts_by_venue`
at 100 ms, 1 s, 5 s and 30 s after delivered fills. Unfilled orders are
excluded, and the bot never invents fills. Reports include midpoint markouts, markouts after known
actual entry fees, quantity-weighted results and missing-fee sample counts.
These are unrealized midpoint returns: exit spread, fees and execution risk
remain. Use the existing venue-filtered realized trade history for net P&L;
quote survival alone is not profitability evidence. Pending delayed orders
are status-polled and cannot be canceled until the delay resolves.

## Dashboard

- **Settings → Trading venues:** choose Kalshi, Polymarket, or both. Each option shows the connections it needs and whether they are saved; the running engine's choice is shown as a badge.
- **Operations:** shows the venues the next start will trade and names every real-money account in the live-start confirmation. The page header shows the running engine's venues.
- **Connections → Polymarket private key / Polymarket session key:** either key, stored in the OS credential store, each with a read-only connection test. Venue requirements show "Polymarket key", satisfied by either.
  - The session-key card requires the Deposit Wallet address the key was authorized for.
  - The private-key card takes an optional wallet address (required for a legacy Proxy or Safe wallet; empty means the key's own Deposit Wallet) and optional CLOB API key, secret and passphrase (all three, or none to derive them from the key).
  - The wallet address is saved as a plain setting; the keys and API credentials go to the OS credential store. Saving a card replaces all of its values.
- **Connections:** marks which connections your venue choice uses and lists those first.
- **Settings → Polymarket:** the observer switch, fill confirmation level, maker exits, minimum 24-hour volume, and entry cut-off after game start.
- **Positions, Orders and Trade history:** a venue filter, a venue tag on each row, and readable market names (outcome and game) instead of Polymarket asset IDs. Search matches market names.
- **Analytics:** a venue filter, a "Performance by venue" table, and `venue` and `market` columns in the CSV export.

## Code

| Area | Location |
| --- | --- |
| Venue interface, fee model, Kalshi adapter | `src/venues/` |
| Venue routing client, ticker scheme, per-ticker composites | `src/venues/router.py`, `src/venues/tickers.py`, `src/venues/composite.py` |
| Gamma catalog, market stream and books, matcher, observer | `src/polymarket_venue/` |
| Trading client, SDK gateway, market index, venue wiring | `src/polymarket_venue/trading.py`, `gateway.py`, `market_index.py`, `venue.py` |
| Report | `scripts/polymarket_lag_report.py` |
