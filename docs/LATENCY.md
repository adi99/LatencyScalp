# Latency

How latency is measured and how a live deployment is validated. For comparing hosts, see [EXECUTION_VALUE.md](EXECUTION_VALUE.md#comparing-hosts).

## Expected latency

```text
Total = Pinnodds feed latency + REST verification + bot checks and persistence
      + ranking wait + Kalshi rate-limit wait + Kalshi order round trip
```

With assumed figures (30–150 ms feed, 20 ms bot work, 0–100 ms ranking, 200 ms Kalshi) and no REST verification, that is about 250–470 ms from a Pinnacle change to the order result. A new game also waits for its SportsMeld match. These are estimates: measure your deployment. The bot trades in-play only.

## What is measured

Each signal keeps its original alert through ranking, order and fills, and its timings are written to the ledger. `/status` (`latency_timing`) and `/metrics` report P50/P95/P99 with sample counts for each stage, from alert receipt to decision, order request, response and fills. Stages that compare Pinnodds or Kalshi timestamps with the local clock include clock offset, so keep the host NTP-synchronized.

Book milestones are also recorded per signal: the gap closing, Kalshi converging, depth pulled before the order, and someone else trading the same price first. They are measurements only.

For evidence across restarts, read the ledger (no bot start, no orders):

```powershell
.\.venv\Scripts\python.exe scripts/latency_report.py --database-url "sqlite+aiosqlite:///data/ledger.db" --run-id YOUR_RUN_ID --output latency-report.json
```

## Entry concurrency and ranking

`ENTRY_SUBMISSION_CONCURRENCY` (2) runs entries for different markets at once; one market's entries are serialized and exits have their own worker. A ranked entry keeps its approved limit and size. Use `1` for a baseline and compare queue delay, rate-limit errors and uncertain submissions before keeping `2` live.

## Validating before promotion

1. Run the tests ([TESTING.md](TESTING.md)).
2. Run shadow with real feeds and check that signals, books and milestones are recorded.
3. Run `tiny_production` live with restricted sizing and collect reconciled orders and fills.
4. Promote only after measuring the target deployment. `scripts/deploy.py` checks the evidence with `--require-latency-evidence`, and `tiny_production` and `production` promotions need `--latency-budgets FILE --clock-evidence FILE`; a failure rolls back.

### Calibrated budgets

`scripts/calibrate_latency.py` turns a saved `/status` of one baseline run into P95 budgets (1.25× the baseline) and needs clock evidence:

```powershell
.\.venv\Scripts\python.exe scripts/calibrate_latency.py --snapshot baseline-status.json --clock-evidence clock-sync.json --minimum-samples 20 --output latency-budgets.json
```

Calibration needs at least 20 samples per stage, a positive mean 1-second markout, and 20 fully closed positions with positive net results after fees. The clock file (`source`, `synchronized`, `observed_at`, `offset_ms`) must be under 60 seconds old with under 50 ms offset. Budgets are never relaxed automatically.

### Dashboard baseline workflow

Home shows the **Live latency gate** and two buttons:

- **Capture measured baseline**: with a qualifying live engine running, the supervisor reads `/status`, requires 20 signals and fill samples with reconciled orders, and saves `data/latency-baseline.json`.
- **Capture from last recorded run**: the same, from the ledger, after the engine stopped.

A baseline is tied to the saved settings and expires after 24 hours. Keep `data/clock-sync.json` current; every live Resume rechecks it.

Without a valid baseline, a live start runs at `tiny_production` (`PRODUCTION_ALLOCATION_FRACTION`, 1%), whose Resume needs no baseline, so a first deployment collects one there. Shadow, pause, shutdown and emergency exit never need a baseline. Full-production Resume has no bypass.
