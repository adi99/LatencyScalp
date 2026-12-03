# Latency Measurement

## Expected Latency

```text
Total = Pinnodds feed (30-150ms) + REST verification + bot processing (20ms)
      + queue wait + Kalshi rate limit + Kalshi round trip (200ms)
      ≈ 250-470ms total
```

Actual latency varies by deployment. Measure your setup.

## What's Measured

The bot tracks timing from alert receipt through decision, order request, response, and fills. Data available in:
- `/status` endpoint (`latency_timing`) - P50/P95/P99 percentiles
- `/metrics` - Prometheus metrics
- Ledger database

**Generate report:**
```powershell
.\.venv\Scripts\python.exe scripts/latency_report.py --database-url "sqlite+aiosqlite:///data/ledger.db" --run-id YOUR_RUN_ID --output latency-report.json
```

## Entry Concurrency

`ENTRY_SUBMISSION_CONCURRENCY` (default: 2) allows parallel entries for different markets. Use `1` for baseline measurements.

## Measuring Live Execution

1. Run the tests (`python -m pytest`)
2. Collect execution evidence during a live run using the configured entry sizing mode
3. Measure latency and validate it against the opportunity window

### Baseline Collection (Dashboard)

**Home** shows the **Live latency baseline** with two capture buttons:
- **Capture measured baseline**: From running live engine (needs 20+ signal samples)
- **Capture from last recorded run**: From ledger after engine stopped

Baseline saved to `data/latency-baseline.json`, valid for 24 hours.

Dashboard-managed live runs can collect evidence before a baseline exists. Deployment CLI promotion to production requires calibrated budgets and fresh clock evidence.

### Calibrated Budgets

Generate P95 budgets from baseline run:
```powershell
.\.venv\Scripts\python.exe scripts/calibrate_latency.py --snapshot baseline-status.json --clock-evidence clock-sync.json --minimum-samples 20 --output latency-budgets.json
```

**Requirements:**
- 20+ samples per stage
- Positive 1-second markouts
- 20+ fully closed positions with net profit
- Clock sync <60s old with <50ms offset
