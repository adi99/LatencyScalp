# Latency measurement

Expected latency, how each stage is measured, and how to validate latency before promotion. For round-trip execution assumptions and comparing hosts, see [Execution value](EXECUTION_VALUE.md).

## From Pinnacle price change to Kalshi order result

[Pinnodds](https://pinnodds.com/#compare) advertises 30–150 ms typical push latency from a Pinnacle price change, and its [API documentation](https://pinnodds.com/docs) says live updates arrive within about 200 ms. These are provider claims, not measurements of your deployment. Kalshi documents no fixed order latency.

For a game whose moneyline and SportsMeld mapping are already cached:

```text
Total = Pinnodds feed latency + REST verification + bot checks and persistence
      + ranking wait + Kalshi rate-limit wait + Kalshi order round trip
```

With assumed (not measured) figures of 30–150 ms feed, 20 ms bot work, 0–100 ms ranking and 200 ms Kalshi round trip, and REST verification off, that is 250–470 ms from the Pinnacle change to the order result. The ranking loop wakes on new opportunities; its 100 ms interval is only a fallback. With REST verification on, every entry adds a verification request. A failed snapshot is retried after `PINNODDS_SNAPSHOT_RETRY_DELAY_SECONDS` (50 ms), and a REST response alone never makes a price fresh.

A new game also waits for a snapshot, the 500 ms SportsMeld batch and the matching requests. That first-signal wait has no fixed bound.

The bot trades in-play only. It uses the live `/odds-drop` stream; anything marked prematch is dropped before any REST work and counted as `prematch_rejected`.

The measured endpoint is the Kalshi IOC order result, whose `fill_count` may be full, partial or zero. These estimates do not show that the bot beats Kalshi's own repricing; measure your deployment.

## Signal and order timing

Each tracked signal keeps its original Pinnodds alert (ID, source time, receipt time, fair value, intended size and approved price) through ranking, reservation, order and fills. Later verification is recorded separately and never replaces it. Timings are written to the ledger tables `latency_signals` and `latency_observations`, independently of event capture. Overflow or a failed write marks the evidence incomplete.

Book milestones observed against the original signal:

- **Gap closed:** the ask and spread no longer leave `MIN_EDGE_THRESHOLD` after fees, or profit per contract falls below `MIN_PROFIT_AFTER_FEES`.
- **Converged:** the Kalshi midpoint reaches `CONVERGENCE_THRESHOLD_CENTS` below the fair value, or passes it. This is not the same as an exit, which also needs an executable bid and net profit.
- **Depth pulled:** the original ask still stands but offers fewer contracts than the order, which is how market makers often withdraw before repricing. Observed until the order is sent (`depth_pulled_before_submit`, `depth_pulled_signals`).
- **Competing trade:** someone else bought the same contract at or below the approved price on Kalshi's public [`trade` channel](https://docs.kalshi.com/websockets/public-trades) before our order was sent (`competing_trade_before_submit`, `competing_trade_signals`).

All four are measurements only and never change a trading decision.

`/status` exposes `latency_timing` with P50/P95/P99 and sample counts. Each stage states its clock in `clock_basis`:

| Stage | From → to | Clock |
| --- | --- | --- |
| `source_to_decision` | Pinnodds `alerted` → trade decision | Pinnodds vs local |
| `flush_to_dispatch` | Alert `flushed_ms` → `dispatched_ms` | Pinnodds only |
| `dispatch_to_receipt` | `dispatched_ms` → local receipt | Pinnodds vs local |
| `dispatch_to_decision` | `dispatched_ms` → trade decision | Pinnodds vs local |
| `receipt_to_decision` | Alert receipt → trade decision | Local |
| `decision_to_submit` | Trade decision → first order request | Local |
| `queue_to_http` | Order queued → first order request | Local |
| `attempt_to_response` | Each order request → its response | Local |
| `exchange_fill_to_receipt` | Kalshi fill time → local receipt | Kalshi vs local |
| `fill_to_confirmation` | Fill receipt → fill committed to the ledger | Local |
| `alert_to_first_fill`, `alert_to_final_fill` | Alert receipt → first/last fill | Local |
| `alert_to_gap_closed`, `alert_to_depth_pulled`, `alert_to_competing_trade` | Alert receipt → that milestone | Local |

Local stages use one process's monotonic clock and are precise. Cross-clock stages include any offset between hosts, so keep the clock NTP-synchronized; negative results are counted in `clock_skew_samples` instead. Pinnodds `alerted` has one-second resolution, so read `source_to_decision` as a distribution; `dispatched_ms` stages avoid that rounding but have no samples for alerts without the stamps or for REST snapshots. Fills found only by reconciliation have no receipt time and add no fill timing. `/metrics` exports the same as `latency_scalp_<stage>_<percentile>_ms`; read zero gauges with their sample counts.

`/status` is the current process only. For evidence across restarts, read the ledger (no bot start, no orders):

```powershell
.\.venv\Scripts\python.exe scripts/latency_report.py --database-url "sqlite+aiosqlite:///data/ledger.db" --run-id YOUR_RUN_ID --output latency-report.json
```

It reads the latest 512 signals by default (`--limit-signals`); omit `--run-id` for several runs. Order outcomes are `filled_before_gap`, `filled_after_gap`, `mixed_partial_fills`, `unfilled`, `uncertain`, `pending`, `rejected` and `shadow`. Incomplete evidence (unfinalized partial fills, missing receipts or books, disconnects, a restart) prevents a confident classification, and an acknowledgement alone never counts as a fill. `fair_minus_fill_cents` is gross price advantage, not profit after fees.

## Runtime timing

Other `/status` windows (last 1,000 samples, P50/P95/P99, also in `/metrics`):

- `admission_timing`: committing an order's intent and reservation before it is queued, split into `pool_wait_ms`, `lock_acquire_ms`, `transaction_ms` and `commit_ms` (part of `transaction_ms`; do not add them). Failed attempts are counted separately.
- `runtime_timing.callback_wait_ms`: from a validated Pinnodds alert to its callback starting. Each game runs one callback at a time and keeps only its latest pending update; feed stats show `coalesced_events`, `callback_events` and `pending_callback_events`.
- `runtime_timing.event_loop_lag_ms`: how late a 100 ms timer fires. This is scheduling delay, not network latency.
- Kalshi WebSocket dispatch delay and backlog (`latency_scalp_kalshi_ws_dispatch_*`). A P95 at or above `MAX_PIPELINE_LATENCY_MS` raises `kalshi_ws_dispatch_delay`. Beyond 1,000 waiting messages the bot stops reading and the socket pushes back.

Book ages use monotonic time, so a wall-clock change cannot make a book look fresh. `python scripts/benchmark_orderbook.py` measures book lookups and updates at different depths.

## Entry concurrency and ranking

Entries use two submission slots by default (`ENTRY_SUBMISSION_CONCURRENCY`; `1` for comparison runs). Entries for one market are serialized in queue order; busy markets are skipped to serve others. Exits have their own queue and worker. Each pass takes up to `SELECTIVE_EXECUTION_MAX_PER_FLUSH` candidates within free capacity and continues while candidates and capacity remain. Candidates that don't fit stay ranked. A ranked entry keeps its approved limit and size: a higher fresh ask rejects it, a lower one fills better under the same limit. Retries keep the same limit and client order ID.

Compare concurrency 1 and 2 over busy periods using `queue_to_http` and `decision_to_submit` P95/P99, rate-limit errors, uncertain submissions and fills before the gap closes. More than two slots is rejected.

To compare two saved `/status` snapshots or latency reports (reads only those files):

```powershell
.\.venv\Scripts\python.exe scripts/compare_latency.py baseline.json candidate.json --output comparison.json
```

Compare like with like: busy periods, sports, settings and mode. Do not add stage percentiles together. If feed or exchange time dominates once local waits are small, measure candidate hosting regions end to end before moving. Shadow runs measure feed and decision delay but not acknowledgements or fills.

## Validating before promotion

1. Run the tests ([TESTING.md](TESTING.md)).
2. Run shadow with real feeds. Check that signals keep their original IDs, books cover the receipt time, milestones are recorded and no evidence is dropped.
3. Run `tiny_production` live with restricted sizing. Require reconciled orders, real fill samples and the ledger report for that run.
4. Promote only after measuring the target deployment. `scripts/deploy.py` accepts `--require-latency-evidence`, `--latency-min-signals`, `--latency-min-fills`, `--latency-max-uncertain-fraction` and `--latency-max-p95-ms`; a failure rolls back. A fresh process has no samples and fails, so allow an observation period.

### Calibrated budgets

`tiny_production` and `production` promotions require `--latency-budgets FILE --clock-evidence FILE`, and production cannot be promoted without them. These are deployment checks; they don't replace runtime signal lifetimes or execution-quality suspension.

The clock file comes from your NTP, chrony or Windows Time monitor, refreshed atomically, with `source`, `synchronized` (boolean), `observed_at` (Unix seconds) and `offset_ms`. Missing, future-dated, more than 60 seconds old, or more than 50 ms offset fails.

Calibrate from a saved `/status` of one baseline run, including `latency_timing` and `execution_quality`:

```powershell
.\.venv\Scripts\python.exe scripts/calibrate_latency.py --snapshot baseline-status.json --clock-evidence clock-sync.json --minimum-samples 20 --output latency-budgets.json
```

Calibration requires:

- at least 20 samples per measured stage and a positive mean 1-second markout,
- at least 20 fully closed positions with known entry and exit fees, positive net P&L per share and a positive conservative lower bound on net returns.

Each P95 budget is 1.25 times its baseline: dispatch-to-decision, queue-to-HTTP, order acknowledgement and cancel acknowledgement. The entry budgets together, and the cancel budget alone, must fit within half the median alert-to-gap-closed time, or the baseline is refused. Promotions reject missing or insufficient samples, exceeded budgets, non-positive markouts and stale clock evidence. Shadow gates check only signal age and clock evidence. Budgets are never relaxed automatically, and unlike deployments should not be pooled.

### Dashboard baseline workflow

Home shows the **Live latency gate**, what blocks it, and the two capture buttons.

- **Capture measured baseline**, with a qualifying live engine running: the supervisor reads `/status` itself, requires at least 20 signals and fill samples with reconciled orders, calibrates and saves `data/latency-baseline.json`. Evidence submitted from the browser is never accepted.
- **Capture from last recorded run**, after the engine stopped: the same, from the ledger's recorded `execution_samples` and latency observations for the newest run (512 signals, `EXECUTION_QUALITY_WINDOW_SIZE` samples). A run that lost any sample never qualifies.

The baseline is tied to the saved settings revision and expires 24 hours after capture (after the run's last sample for a recorded run). `data/clock-sync.json` must be kept current, and every live Resume rechecks it on the server.

Without a valid baseline, a dashboard live start runs at `tiny_production` (`PRODUCTION_ALLOCATION_FRACTION`, 1% by default), whose Resume needs no baseline, so a first deployment collects one there. Shadow, tiny-production Resume, pause, shutdown and emergency exit never need a baseline. Full-production Resume has no bypass.

## Betfair feed timing

The Betfair status sections report rolling P50/P95/P99 over up to 1,000 samples: `source_to_provider`, `provider_to_local`, `source_to_local` and `frame_application`, plus the verifier's `verification_ms` and match-cache counters. Cross-host spans include clock skew; negative samples are excluded. Compare them with fill outcomes during busy matches rather than reading socket latency as a trading improvement.

## Lower-threshold Pinnodds experiment

`scripts/pinnodds_shadow.py` measures, without placing orders, how many extra candidates a lower drop threshold would produce (1% versus 5% by default), with bytes, frame rate and collector P95 over the last 10,000 frames. These are collector costs, not strategy costs. It never promotes a change.

```bash
python scripts/pinnodds_shadow.py --replay sample.frames.jsonl --output comparison.json
python scripts/pinnodds_shadow.py --dedicated-account --seconds 300 --min-drop 1 --output comparison.json
```

Live capture needs `PINNODDS_SHADOW_API_KEY` on a dedicated account with no other stream consumers. It refuses the trading key, does not reconnect (a disconnect fails the run) and records raw payloads beside the report. `--execution-status engine-status.json` attaches an engine `execution_quality` export for context.