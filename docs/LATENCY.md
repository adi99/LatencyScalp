# Latency measurement

For directional venue selection, round-trip execution assumptions and a matched-workload
hosting comparison procedure, see [Execution value](EXECUTION_VALUE.md).

Betfair diagnostics expose rolling p50/p95/p99 distributions over at most 1,000 samples per stage: `source_to_provider` (Betfair `ts` to provider `meta.receivedAt`), `provider_to_local` (provider timestamp to local socket receipt), `source_to_local`, and `frame_application` (validation, cache publication, and index update). The verifier separately exposes `verification_ms`, including rejected checks, plus match-cache hit/size counters. These appear under the existing Betfair status feed/verifier sections alongside rejection outcomes, reconnect reasons, connection state, and provider `buffered_max_bytes` backlog (latest and maximum).

Source/provider/local transport spans cross host clocks and include clock skew; negative samples are counted separately and excluded from percentiles. Snapshot frames have no source-publish span. Frame application and verification durations use a local monotonic performance clock. These bounded runtime windows describe recent work; compare them during busy matches with the durable incident/price cohorts and actual fill outcomes rather than interpreting socket latency alone as trading improvement.

Expected latency, how each stage is measured, and how to validate latency changes before promotion.

The latency tracker follows Kalshi and Polymarket alike; [Polymarket](#polymarket) below lists what differs. Before trading Polymarket, the read-only lag observer described in [POLYMARKET.md](POLYMARKET.md#running-the-observer) measures whether its lag survives the sports matching delay, without placing orders.

## Latency from Pinnacle price change to Kalshi buy result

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

New games also need a complete snapshot, the default **500 ms SportsMeld batching delay**, matching API responses, and a subsequent usable update after matching. They are excluded from the cached-path estimate; the wait for that next update has no fixed bound.

The bot trades in-play events only. It connects to Pinnodds' live drop stream `/odds-drop`; the [API documentation](https://pinnodds.com/docs) states that live updates arrive within ~200 ms. Configuration rejects the prematch stream, and any alert or snapshot marked prematch (`event_type: "prematch"`, `is_live: false`, or a prematch `X-Data-Board`) is dropped before it can trigger REST work, counted as `prematch_rejected` in the feed statistics.

The endpoint here is **receipt of the Kalshi IOC order result**. Its `fill_count` reports immediate fills; an IOC can fill fully, partially, or not at all. Measure source timestamp → alert receipt → decision → submission → result/fill, and report P50/P95/P99 for the actual deployment. The existing pipeline and order-ack metrics cover portions of this path, not a complete source-to-fill benchmark. These example totals do not establish that the bot will beat a Kalshi price update.

## Alert and order timing observations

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
| `flush_to_dispatch` | The drop's `flushed_ms` → its `dispatched_ms` | Pinnodds server clock only; no offset |
| `dispatch_to_receipt` | The drop's `dispatched_ms` → local receipt of the alert | Cross-clock: Pinnodds server vs local wall clock |
| `dispatch_to_decision` | The drop's `dispatched_ms` → trade decision | Cross-clock: Pinnodds server vs local wall clock |
| `receipt_to_decision` | Local receipt of the Pinnodds alert → trade decision | Local monotonic |
| `decision_to_submit` | Trade decision → first order HTTP request sent | Local monotonic |
| `queue_to_http` | Order queued → first HTTP request sent | Local monotonic |
| `attempt_to_response` | Each HTTP attempt → its response | Local monotonic |
| `exchange_fill_to_receipt` | Kalshi's fill timestamp → local receipt of the fill message | Cross-clock: Kalshi vs local wall clock |
| `fill_to_confirmation` | Local receipt of the fill message → fill committed to the ledger | Local monotonic |
| `alert_to_first_fill`, `alert_to_final_fill` | Alert receipt → first/last fill receipt | Local monotonic |
| `alert_to_gap_closed` | Alert receipt → Kalshi book no longer offers the edge | Local monotonic |
| `alert_to_depth_pulled` | Alert receipt → original ask still quoted but offering fewer contracts than the order | Local monotonic |
| `alert_to_competing_trade` | Alert receipt → first public trade buying the same contract at or below the approved entry price | Local monotonic |
| `sports_delay` | Polymarket order response marked `delayed` → the user stream reports it matched, rested or was killed | Local monotonic |

Local stages subtract monotonic clocks from the same process and are precise. Cross-clock stages subtract another host's wall clock from ours, so they include any clock offset; keep the host clock NTP-synchronized. A negative cross-clock result is counted in `clock_skew_samples` instead of being reported as latency. Pinnodds `alerted` has whole-second resolution, so `source_to_decision` can be off by up to 1 s per sample; read it as a distribution, not per alert. Fills found only by REST reconciliation have no local receipt and contribute no fill timing. `depth_pulled` is a book milestone alongside `gap_closed` and `converged`: the first time the original ask still stands but offers fewer contracts than the order, which is how market makers often withdraw before repricing. Depth at the ask is read as the opposite side's bids, as the entry guard does. Observation stops when the order is first sent, because the bot's own fills would also thin the ask, so live runs show size pulled *before* submission and shadow runs show the whole timeline. Each order in the report records `depth_pulled_before_submit` (`null` when it was never sent or evidence is incomplete), and `depth_pulled_signals` counts affected signals. It is measurement only and never changes a trading decision. `competing_trade` is the same kind of milestone from Kalshi's public [`trade` channel](https://docs.kalshi.com/websockets/public-trades), which the bot subscribes to for the markets it follows whenever latency tracking runs: the first non-block trade whose taker bought the signal's contract at or below the approved entry price, meaning someone else took the liquidity first. It is observed from the decision until the order is sent, records the trade's price, size and Kalshi `ts_ms`, and is reported as `competing_trade_signals` and each order's `competing_trade_before_submit`. It is also measurement only. `/metrics` exports the corresponding `latency_scalp_<stage>_<percentile>_ms` and sample gauges, order outcome counts, observed fill rate, and dropped/publication-failure counts. Empty distributions are `null` in JSON; exported zero gauges must be read together with their sample count. This is a bounded current-process view. Use the ledger report for evidence across restarts: Each `/odds-drop` alert also carries the millisecond stamps `flushed_ms` and `dispatched_ms` ([Pinnodds docs](https://pinnodds.com/docs)), so `dispatch_to_receipt` and `dispatch_to_decision` measure the feed path without that rounding; they have no samples for alerts without the stamps and for REST snapshot books. The stamps feed timing telemetry only: alert freshness checks still use `alerted` and `age_s`.

```powershell
.\.venv\Scripts\python.exe scripts/latency_report.py --database-url "sqlite+aiosqlite:///data/ledger.db" --run-id YOUR_RUN_ID --output latency-report.json
```

Supply the actual configured database URL. The command queries existing tables without initializing the bot or submitting orders. `--limit-signals` defaults to the most recent 512 signals; every observation for each selected signal is read. Omit `--run-id` to inspect multiple runs. Missing tables require running the existing migration first.

Order outcomes are `filled_before_gap`, `filled_after_gap`, `mixed_partial_fills`, `unfilled`, `uncertain`, `pending`, `rejected`, and `shadow`. Individual partial fills retain their own classifications. Unfinalized partial orders, missing local fill receipts, unavailable receipt-time books, disconnects, and incompatible process clocks prevent a confident order classification. An HTTP acknowledgement alone never counts as a fill or proves an order was unfilled. Fill-to-gap ordering describes what this process observed. Exchange fill and book timestamps are compared separately when both exist; neither comparison proves that Pinnacle caused Kalshi's reaction. `fair_minus_fill_cents` is gross price advantage against the original fair value, not realized profit after fees.

## Entry submission and ranked draining

Entry submission uses two slots by default (`ENTRY_SUBMISSION_CONCURRENCY=2`;
set `1` for comparison runs). The dispatcher serializes entries for each market,
preserves their queue order, and skips busy markets to serve unrelated ones.
Exits retain their dedicated queue and worker, including exits for a market with
an entry in flight. Shared rate limits and reservation limits still apply.
Batch mode retains serial admission to its separate batch scheduler.

The ranking loop takes at most `SELECTIVE_EXECUTION_MAX_PER_FLUSH` candidates per
pass, limited by available entry capacity. It immediately continues while ranked
candidates and capacity remain, yielding between passes and after eight passes
per turn. Full capacity leaves candidates ranked rather than discarding them.
Submission completion wakes the loop; the configured timer remains a fallback.
Each candidate still undergoes fresh-book revalidation and the executor's
deadline/risk checks before submission. Shutdown does not cancel in-flight HTTP
work and continues to account for all active submission tasks.

Compare concurrency 1 and 2 on busy periods using `queue_to_http` and
`decision_to_submit` P95/P99, alongside rate-limit errors, uncertain submissions,
and fills before the gap closes. This change targets burst queueing latency;
it does not promise a faster individual exchange acknowledgement. Concurrency
above two is rejected until measurements justify a separate change.

## Order admission persistence

Before an order enters the execution queue, its order row, capital reservation,
accepted decision, and optional decision capture are committed in one fenced
SQLite transaction. Admission snapshots only that reservation; it does not
rewrite positions, unrelated reservations, or daily accounting. Fill processing
and full-state recovery/cleanup writes retain their existing transaction paths.
The executor's fill-state lock serializes admission snapshots and commits with
those paths. Durable intent still precedes submission.

`/status` exposes `admission_timing`, a rolling window of the last 1,000 admission
attempts with P50/P95/P99 and sample counts. Its monotonic durations separate
`pool_wait_ms` (connection checkout), `lock_acquire_ms` (`BEGIN IMMEDIATE`, including
SQLite writer-lock waiting and statement overhead), and `transaction_ms` (after
lock acquisition through commit or rollback). These are not pure SQLite internal
wait counters; transaction time includes SQL work, fencing, and durable commit.
Failed attempts are included and counted separately; a stage never reached has
no sample. Time awaiting the executor's fill-state lock is outside these ledger
timings. `/metrics` exports `latency_scalp_admission_<stage>_<statistic>` and
`latency_scalp_admission_failed_samples`; read zero-valued percentiles together
with sample counts. No additional database write is used for these measurements.

## Pinnodds callback scheduling

`callback_wait` in latency reports measures validated dispatch to actual callback
start, including per-event scheduling and global semaphore waits. It uses the
latest pending update's original enqueue time, not the replaced update's time.
`/status.runtime_timing.callback_wait_ms` covers all executed async callbacks;
the signal report covers only callbacks that produced tracked signals.

`/status.runtime_timing.event_loop_lag_ms` samples overshoot of a 100 ms monotonic
timer. It measures event-loop scheduling delay, not network latency. Both runtime
windows retain the latest 1,000 samples and expose P50/P95/P99 and counts under
`latency_scalp_<stage>_<statistic>` metrics. Shutdown cancels the lag sampler.

Admission telemetry also exposes `commit_ms`, measured around the durable SQLite
commit call, separately from pool wait and writer-lock acquisition. Commit is a
subset of `transaction_ms`, so do not add them. All these local durations use
monotonic clocks. Runtime/admission windows are process-local: save snapshots or
scrape metrics during busy matches to compare runs across restarts. Callback wait
on tracked signals is retained with the existing durable signal context.

Compare saved `/status` snapshots or existing `scripts/latency_report.py` outputs:

```powershell
.\.venv\Scripts\python.exe scripts/compare_latency.py baseline.json candidate.json --output comparison.json
```

The command reads only those JSON files. It reports P50/P95/P99 differences,
sample counts, fill outcomes, clock skew and incomplete evidence; missing samples
remain unknown. Use comparable busy periods, sports, entry settings and operating
modes. Inspect receipt-to-decision, decision-to-submit and HTTP-attempt-to-response
alongside depth pulled/gap closure and fills, not acknowledgements alone. Do not
sum stage percentiles or infer benefit from unlike traffic windows.

If dispatch-to-receipt or exchange response time dominates after local waits are
small, collect comparable measurements from candidate hosting regions using the
full feed-to-exchange path before migrating. Synchronize host clocks for
cross-clock stages. Shadow runs can assess feed/decision delay but cannot measure
actual order acknowledgements or live fills; keep those comparisons separate.

Pinnodds callback dispatch keeps one runner per event and one replaceable pending
update containing its latest validated state. Source validation and book
reconstruction run before this coalescing, so intermediate source changes still
update the cached book. Event runners share the configured callback concurrency
limit; waiting on an event lock does not occupy that global capacity. New event
runners are bounded by the existing active-task limit, while updates for an
already scheduled event can replace its pending state even at capacity. Stream
statistics expose `coalesced_events`, `callback_events`, and
`pending_callback_events`. Synchronous callbacks retain their inline behavior
and should remain nonblocking. This scheduling applies only to Pinnodds callback
work, not sequence-dependent Kalshi book deltas.

## Kalshi feed processing

Each Kalshi WebSocket message is stamped with monotonic time when it is read and measured again when its handler starts. The difference is the time it waited behind earlier messages. The metrics endpoint reports `latency_scalp_kalshi_ws_dispatch_delay_p95_ms`, `latency_scalp_kalshi_ws_dispatch_delay_p99_ms`, `latency_scalp_kalshi_ws_dispatch_backlog` and `latency_scalp_kalshi_ws_dispatch_backlog_max`, over the last 1,000 messages. A p95 at or above `MAX_PIPELINE_LATENCY_MS` raises the `kalshi_ws_dispatch_delay` alert. At most 1,000 messages wait for dispatch; beyond that the bot stops reading, and the socket pushes back.

Book ages and staleness use monotonic time, so a wall-clock adjustment cannot make a book look fresh or stale. Best bid and ask lookups are O(1), because each book side caches its highest price. To measure lookups and delta application on books of different depths:

```bash
python scripts/benchmark_orderbook.py
```

## Polymarket

Polymarket signals use the same stages, milestones and outcomes. The differences:

- **Books.** Milestones (`gap_closed`, `converged`, `depth_pulled`) are evaluated on every applied `book` or `price_change` message from the [market channel](https://docs.polymarket.com/market-data/realtime-data). Each update increments the asset's version, and its millisecond `timestamp` is kept as `exchange_ts_ms`. The channel has no sequence numbers, so a book is trusted from its snapshot until the connection drops; a disconnect marks every Polymarket book unready and its signals uncertain (`book_unready_or_stream_disconnected`). A Kalshi disconnect affects only Kalshi signals, and the reverse.
- **Competing trades.** `competing_trade` also comes from the market channel's public `last_trade_price` events: a taker `BUY` of the outcome at or below the approved entry price. A taker `SELL` buys the complement and does not count. The trade is identified by its transaction hash.
- **Sports delay.** A marketable order Polymarket holds for the market's `secondsDelay` is recorded as `order_delayed` (with the delay) and `delay_resolved` once it matched, rested or was killed. `sports_delay` uses only ends seen on the user stream; an end found by the settlement poll is recorded with `observed_by: "poll"` and left out, since it can trail the real end by the poll interval.
- **Fills.** A fill's receipt time is when its trade first arrived on the user stream, not when it was booked after on-chain confirmation, so `alert_to_first_fill` and the gap ordering compare the match itself. `fill_to_confirmation` therefore includes the wait for `POLYMARKET_FILL_CONFIRMATION`. `exchange_fill_to_receipt` uses Polymarket's match time. A trade found only by polling gets no receipt time.
- **Order attempts.** A Polymarket order is sent once (no retries), so `attempt_to_response` has one sample per order.

`/status` (`latency_timing.venues`) and `scripts/latency_report.py` report every venue separately as well as together; the dashboard's Analytics venue filter does the same.

## Fixed entry limits and staged latency validation

Ranked entries retain their original approved limit and cannot increase their original quantity. A fresh ask above that limit rejects the candidate. A lower ask can execute at a better price under the same limit. The executor rejects a price above the original signal's cap and rechecks current signals and executable depth after token waits and retry backoff. IOC orders keep the same limit and client order ID across retries, following Kalshi's [V2 order API](https://docs.kalshi.com/api-reference/orders/create-order-v2). Fill observations use the documented [user fill stream](https://docs.kalshi.com/websockets/user-fills).

Validate changes in this sequence:

1. Run offline replay and regression checks: `python -m pytest -q tests/deployment/test_rollout.py::TestLatencyEvidence tests/strategy/test_latency_tracker.py::TestLatencyTracker tests/strategy/exit_monitor/test_exit_rules.py::TestEventDrivenExits tests/strategy/executor/test_reconciliation.py::TestTerminalOrderReconciliation`. Tests cover YES/NO fills on either side of a book reaction, partial fills, fill-before-ack, retries, duplicate messages, gaps, restart recovery, and atomic fill/evidence rollback at every transaction checkpoint.
2. Collect a shadow run with real feeds and no submissions. Confirm original signal IDs, receipt-time book coverage, gap milestones, shadow order outcomes, and zero evidence drops/failures. Shadow mode cannot measure actual alert-to-fill latency.
3. Collect a `tiny_production` live run with restricted sizing. Require reconciled terminal counts, actual fill samples, and separately reported local/exchange ordering. Inspect the ledger report for that run.
4. Advance through the existing tiny-production and production stages only after measuring the target deployment. The deployment CLI accepts `--require-latency-evidence`, `--latency-min-signals`, `--latency-min-fills`, `--latency-max-uncertain-fraction`, and `--latency-max-p95-ms`. The evidence policy requires stage-appropriate samples and complete evidence in addition to existing health/reconciliation checks; failure uses the existing rollback path. Production additionally requires the calibrated budgets described below. Set sample requirements and latency budgets from measured targets. Allow enough observation time before requesting a gated promotion; a fresh process without samples fails the gate.

Implementation and offline tests do not establish a live speed advantage. Shadow and tiny-production collection and deployment are separate operational steps.

### Calibrated deployment budgets

`tiny_production` and `production` promotions through `scripts/deploy.py` now
require `--latency-budgets FILE --clock-evidence FILE`. The library rollout API
also rejects production promotion without both its evidence policy and calibrated
budgets, before migration/deployment. Shadow may opt into the same gates.
These are deployment checks; they do not replace runtime signal TTLs or
execution-quality entry suspension. Dashboard live Resume requires a qualifying
saved baseline, as described below. Production startup does not require a baseline
and starts with new entries paused.

Save a representative `/status` response from one baseline run, including
`latency_timing` and `execution_quality`. Obtain separate, current host time-sync
evidence from your NTP/chrony/Windows Time monitor. The clock file must contain
`source` (monitor identity), `synchronized` (boolean), `observed_at` (Unix seconds),
and `offset_ms` (signed measured offset). The monitor must refresh the file
atomically; missing, future-dated, older-than-60-second or over-50-ms-offset
evidence fails the default gate. These are explicit clock policy bounds, not
inferred from trading samples. Local synchronization does not prove the
provider's clock is synchronized; negative cross-clock signal samples fail too.

```powershell
.\.venv\Scripts\python.exe scripts/calibrate_latency.py --snapshot baseline-status.json --clock-evidence clock-sync.json --minimum-samples 20 --output latency-budgets.json
```

Calibration requires at least 20 samples for each measured stage and a positive
mean 1-second markout. In addition, each enabled venue needs at least 20 fully
closed positions with known entry and exit fees, positive net P&L per share and
a positive conservative lower bound on per-position net returns. Partial exits
are grouped; missing fees and incomplete histories block qualification. These
checks use actual exits, separately from gross markouts and speed measurements.
Old baselines without net-exit evidence need to be recaptured.
It sets each P95 budget to 1.25 times its baseline value:
dispatch-to-decision signal age, queue-to-HTTP delay, order acknowledgement and
cancellation acknowledgement. The sum of the entry budgets, and independently
the cancellation budget, must fit within half the median observed
alert-to-gap-closed lifetime. Otherwise calibration refuses the baseline.
This headroom rule is a starting policy, not a statistical profitability claim;
review the resulting JSON against the sport, venue, load and sample coverage.
Do not pool unlike deployments to hide a slow venue.

Promotions reject missing/insufficient/nonfinite samples, exceeded P95 limits,
nonpositive markouts and missing/stale clock evidence. Shadow gates check signal
age and clock evidence only because shadow has no actual acknowledgements or
fills. Failure after deployment uses the existing rollback path. A fresh process
without measured samples fails; allow an observation period before promotion.
No budgets are fabricated or automatically relaxed when the candidate fails.

### Dashboard baseline workflow

Operations displays **Production Resume latency gate** and its blocking reasons. With a
qualifying live engine running, use **Capture measured baseline**. Without a valid baseline, a dashboard live start runs at the `tiny_production` stage (`PRODUCTION_ALLOCATION_FRACTION`, 1% by default), whose Resume needs no baseline, so it can collect one.
The authenticated supervisor fetches `/status` itself, validates at least 20
signals and fill samples with reconciled orders, calibrates the budgets, and
saves `data/latency-baseline.json` atomically. Submitted browser evidence is
never accepted as a replacement for engine measurements.

The engine must have loaded the current saved settings. The baseline is bound
to the saved revision and effective dashboard settings, must cover the selected
venues, and expires after 24 hours. Keep `data/clock-sync.json` updated by the
host's time monitor using the clock schema above. Both capture and every live
Resume validate current clock evidence. Missing, expired, mismatched or
failing evidence blocks the command on the server, including requests sent
directly to the supervisor or via Settings' Resume control.

**Capture from last recorded run** does the same from the ledger after the engine
has stopped. Live runs persist their acknowledgement, cancellation and
markout samples (`execution_samples`) alongside their latency observations, and the
supervisor rebuilds the newest run's evidence with the engine's own windows (512
signals, `EXECUTION_QUALITY_WINDOW_SIZE` samples). The run must have loaded the
current saved settings, and a run that lost any sample (a `gap` record) or any
latency observation never qualifies. Such a baseline expires 24 hours after the run's
last sample, not after the capture, so a stopped live run can be restarted the same
day without a second engine.

Shadow starts, tiny-production live Resume, pause, shutdown and emergency exit
do not need a baseline. No orders are placed by capture. Real measurements
remain mandatory for full production: shadow cannot supply fill/cancellation
evidence, so a first deployment collects its baseline from a tiny-production
live run; after that, its own recorded runs can qualify restarts. There is no
fabricated baseline, and full-production Resume has no bypass.
# Lower-threshold Pinnodds shadow experiment

`scripts/pinnodds_shadow.py` is an isolated SSE measurement tool with no order
submission path. The default comparison is 1% versus 5% candidates from the
same stream. It reports additional candidate count, bytes, frame rate and
collector processing P95 over the last 10,000 frames. These are collector costs,
not full strategy costs. Inputs below Pinnodds' 1% floor are rejected.

Replay a recording without credentials:

```
python scripts/pinnodds_shadow.py --replay sample.frames.jsonl --output comparison.json
```

For bounded live capture, use a dedicated account with no other SSE consumers,
set `PINNODDS_SHADOW_API_KEY` locally, and run:

```
python scripts/pinnodds_shadow.py --dedicated-account --seconds 300 --min-drop 1 --output comparison.json
```

The collector records raw payloads beside the report. It refuses the configured
trading API key; a workspace lock prevents local duplicate collectors. The
dedicated-account flag asserts account isolation across machines too: different
keys for the same account do not establish isolation. Disconnects fail the run;
there is no automatic reconnect that could evict another consumer. Offline
replay throughput measures replay speed, not live arrival rate.

`--execution-status engine-status.json` attaches an actual engine
`execution_quality` export as comparison context. It cannot attribute realized
fills to additional shadow signals. Promotion always remains false; collect
matched venue books, opportunity lifetimes, counterfactual markouts and full
pipeline load, then compare against real fill/ack/cancel quality before a
separately reviewed trading change. No live performance claim is made by tests.

This experiment selects SSE. Raw WebSocket support remains disabled and is not
implemented here. A future experiment must assemble snapshots through the final
chunk, isolate channels, preserve per-market version tombstones and lifecycle
closures, and discard incomplete state on disconnect before evaluating it.
Protocol reference: https://pinnodds.com/llms-full.txt
