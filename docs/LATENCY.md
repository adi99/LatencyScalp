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

## Pinnodds WebSocket vs. SSE

Turn on **Enable Pinnodds WebSocket observer** under **Setup → Settings**, save,
and restart the engine. **Operations → Feed latency** shows the connection
state, median lead, share of matched drops that arrived first on WebSocket,
and ten recent comparisons. The summary uses up to 500 matched drops from the
active ledger over the last 24 hours.

For an environment default, set `PINNODDS_WS_OBSERVER_ENABLED=true` in the
project's `.env`. With Docker Compose, set it in the Compose project's
environment and recreate the container. Keep
`EVENT_CAPTURE_ENABLED=true` (the default). The observer uses the same Pinnodds
key and monitored sports in shadow and live modes. It requires the
[Pinnodds WebSocket add-on](https://pinnodds.com/docs). The raw stream
has its own account slot. If another WebSocket consumer takes that slot, the
observer stops until the engine restarts.

The observer looks for the same full-game moneyline price drop on both feeds
within two seconds. Each sample matches the Pinnacle matchup ID, outcome, and
both decimal odds at three decimal places. Drops measured over multiple ticks
can go unmatched. Snapshot prices initialize the raw feed's book. The SSE
stream continues to drive the trading strategy.

Read the comparisons from the active engine's SQLite ledger:

```sql
SELECT wall_time,
       json_extract(payload, '$.event_id') AS event_id,
       json_extract(payload, '$.outcome') AS outcome,
       json_extract(payload, '$.websocket_lead_ms') AS websocket_lead_ms,
       payload
FROM captured_events
WHERE event_type = 'pinnodds_ws_pair'
ORDER BY sequence DESC
LIMIT 100;
```

A positive lead means the WebSocket arrived first. A negative lead means SSE
arrived first. The payload includes local receipt times, the raw market
version and channel, and the Kalshi bid, ask, and depth at each arrival when
book history is available. An empty quote map means there was no mapped
Kalshi ticker at comparison time. A null quote means the book history could
not provide a reliable quote for that ticker and side at that receipt time.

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
