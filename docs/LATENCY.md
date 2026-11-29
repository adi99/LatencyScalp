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

## Validation Before Live Trading

1. Run tests ([TESTING.md](TESTING.md))
2. Run shadow mode with real feeds
3. Run `tiny_production` live (1% allocation) to collect evidence
4. Measure latency and validate before promoting to full production

### Baseline Collection (Dashboard)

**Home** shows the **Live latency gate** with two capture buttons:
- **Capture measured baseline**: From running live engine (needs 20+ signal samples)
- **Capture from last recorded run**: From ledger after engine stopped

Baseline saved to `data/latency-baseline.json`, valid for 24 hours.

**Without baseline:** Live starts at `tiny_production` (1% allocation) automatically to collect baseline data.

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
