# How to Run the Latency Arbitrage Bot

## Prerequisites

### 1. API Credentials

Add to `.env` file:

```bash
# Kalshi API (shadow/live use production; demo uses KALSHI_DEMO_* and the
# demo exchange). Endpoints follow OPERATING_MODE: leave KALSHI_BASE_URL unset.
KALSHI_PROD_API_KEY_ID=your_key_id
KALSHI_PROD_PRIVATE_KEY=./kalshi-private-key.pem

# Pinnodds SSE feed
PINNODDS_API_KEY=your_api_key
PINNODDS_SSE_URL=https://pinnodds.com/odds-drop

# SportsMeld matching API
SPORTSMELD_API_KEY=your_sportsmeld_key

# Bot Configuration
OPERATING_MODE=shadow  # Records decisions without submitting orders
MIN_EDGE_THRESHOLD=0.03  # 3% minimum edge
```

`KALSHI_PRIVATE_KEY_PATH` is resolved relative to the project root when it is not absolute. With the default above, place the downloaded Kalshi PEM at:

```bash
C:\Users\super\Documents\LatencyScalp\kalshi-private-key.pem
```

### 2. Install Dependencies

```bash
pip install -r requirements.txt
```

### 3. Verify Configuration

```bash
python config.py
```

If the Kalshi key is missing, validation now prints the fully resolved path it tried. Fix the file location or change `KALSHI_PRIVATE_KEY_PATH` before starting the bot.

## Running the Bot

### Dry Run Mode (Recommended First)

```bash
python main.py
```

This will:
1. Connect to Kalshi API
2. Connect to the Pinnodds SSE stream
3. Initialize 5-stage market mapping pipeline
4. Start listening for odds updates
5. Calculate edges and log trade signals
6. **NOT execute real trades** (`OPERATING_MODE=shadow`)

### Live Trading Mode

⚠️ **WARNING:** Only use after thorough testing in dry-run mode!

1. Set `OPERATING_MODE=live` in `.env`
2. Confirm `PINNODDS_SSE_URL` is set for your Pinnodds plan
3. Start with small position sizes
4. Monitor closely

```bash
python main.py
```

## What to Expect

### Startup Sequence

```
[INFO] Initializing Kalshi Latency Bot...
[INFO] Configuration validated successfully
[INFO] Connecting to Kalshi API...
[INFO] ✓ Connected to Kalshi API
[INFO] Initializing market mapping pipeline...
[INFO] Pipeline initialized successfully!
[INFO]   Market index: 1234 markets
[INFO]   Supported sports: 5 series
[INFO] Started cache cleanup background task
[INFO] Started exit monitor for position management
[INFO] Monitoring sports via Pinnodds SSE: ['basketball', 'football', 'baseball']
[INFO] Connected to Pinnodds SSE stream: /odds-drop
[INFO] Monitoring Pinnodds sport_ids: [3, 5, 6] (configured: ['basketball', 'football', 'baseball'])
```

### During Operation

```
[INFO] Received odds update: Lakers vs Warriors
[INFO] ✅ Matched: Lakers vs Warriors → NBAWIN-LAL-2026 (52.3%) / NBAWIN-GSW-2026 (47.7%)
[INFO] Edge found on NBAWIN-LAL-2026 YES (Lakers): 3.45% (after fees)
[INFO] [DRY RUN] Queueing trade: BUY 10 NBAWIN-LAL-2026 YES @ 49 (edge: 3.45%, client_order_id: 12345678-1234-1234-1234-123456789abc)
[INFO] [DRY RUN] Processing order: BUY 10 NBAWIN-LAL-2026 YES @ 49 (client_order_id: 12345678-1234-1234-1234-123456789abc)
```

### Unmapped Events

```
[WARNING] ⚠️  UNMAPPED EVENT: No Kalshi market found for Team A vs Team B (event_id: 12345)
```

This is normal - not all Pinnacle events have corresponding Kalshi markets.

### Staleness Rejections

```
[WARNING] Market NBAWIN-LAL-2026 is closing soon (within 300s), skipping trade
```

This prevents trading on markets that are about to close.

## Monitoring

### Real-Time Logs

```bash
tail -f logs/bot.log
```

### Statistics

The bot prints statistics on shutdown (Ctrl+C):

```
============================================================
FINAL STATISTICS
============================================================
Total Trades: 42
Total P&L: $123.45
Win Rate: 67.5%
Total Exits: 38
  - Convergence: 25
  - Stop Loss: 8
  - Timeout: 3
  - Break Even: 2
============================================================
MARKET MAPPING PIPELINE STATISTICS
============================================================
Mapped Events: 412
Resolved by SportsMeld: 412
Unmatched by SportsMeld: 43
Rejections: {'no_match': 40, 'no_kalshi_fixture': 3}
Still Pending: 0
Lookup Hit Rate: 92.3%
SportsMeld Event Calls: 58
SportsMeld Name Calls: 824
SportsMeld API Stats: {'requests': 882, 'rate_limited': 0, 'retries': 0, 'failures': 0}
Total Markets Indexed: 1234
Pipeline Latency:
  - Average: 5.23ms
  - Median: 4.87ms
  - Min: 2.15ms
  - Max: 15.67ms
  - P95: 8.92ms
  - Samples: 1000
Unmapped Events: 43
Staleness Rejections: 12
============================================================
```

## Testing Integration

### Test Kalshi WebSocket

```bash
python scripts/test_kalshi_websocket.py
```

This connects to Kalshi and verifies the order book subscription flow. It needs valid credentials.

### Test SportsMeld

```bash
python scripts/test_sportsmeld.py
```

This sends a few name comparisons to the live SportsMeld API to verify your token and plan.

## Troubleshooting

### Issue: "Configuration errors"

**Solution:** Check `.env` file has all required variables.

```bash
python -c "from config import Config; errors = Config.validate(); print(errors)"
```

### Issue: "Pinnodds SSE returned HTTP 401/403"

**Solution:** 
1. Check `PINNODDS_API_KEY` is valid
2. Check your Pinnodds plan includes access to the configured SSE feed
3. Check internet connection

### Issue: "No orderbook data for ticker"

**Solution:** This is normal on first run. The bot subscribes to orderbooks dynamically as markets are matched. Wait for next odds update.

### Issue: High unmapped event rate (>10%)

**Solution:**
1. Look for `No Kalshi market for ...: <reason>` lines in the log; the reason says why an event was rejected
2. Confirm the sport is one SportsMeld supports and that Kalshi lists that game
3. Run `python scripts/test_sportsmeld.py` to check the token and plan
4. Report wrong matches through the SportsMeld feedback form

### Issue: "Circuit breaker opened"

**Solution:** The market mapping pipeline has failed repeatedly. Check:
1. Kalshi API connectivity
2. Market index is initialized
3. Logs for specific errors

Wait 60 seconds for circuit breaker to reset.

### Issue: "Order queue full"

**Solution:** The bot is receiving more trade signals than it can process. This indicates:
1. Very high edge opportunities (good problem!)
2. Need to increase `max_queue_size` in executor
3. Need to optimize order processing

## Performance Tuning

### Reduce Latency

1. **Use WebSocket orderbooks** (already implemented)
2. **Match your plan's limits** (`SPORTSMELD_REQUESTS_PER_SECOND`, `SPORTSMELD_MAX_EVENTS_PER_SOURCE`)

### Increase Match Rate

1. **Upgrade the SportsMeld plan** if batches are being split (Bettor allows 50 events per source)
2. **Lower `SPORTSMELD_NO_MATCH_RETRY_SECONDS`** to retry unmatched events sooner
3. **Review unmatched events** in the logs and report mistakes to SportsMeld

### Reduce False Positives

1. **Increase MIN_EDGE_THRESHOLD** (e.g., 0.05 = 5%)
2. **Increase MARKET_STALENESS_BUFFER_SECONDS** (e.g., 600 = 10 minutes)
3. **Enable liquidity filters** (already implemented)

## Safety Features

### 1. Dry Run Mode
- Logs all trades without executing
- Safe for testing

### 2. Circuit Breaker
- Protects against repeated failures
- Auto-recovers after timeout

### 3. Staleness Guard
- Prevents trading on closing markets
- Configurable buffer (default: 5 minutes)

### 4. Duplicate Prevention
- UUID4 client_order_id for each order
- Prevents duplicate fills

### 5. Order Queue
- Non-blocking architecture
- Prevents WebSocket blocking
- Max queue size prevents memory overflow

### 6. Position Limits
- Max position size per market
- Max total exposure
- Max correlated exposure

## Next Steps

1. **Test in Dry Run Mode**
   - Run for at least 24 hours
   - Monitor logs for errors
   - Review statistics

2. **Verify Edge Calculations**
   - Check vig removal is working
   - Verify fee calculations
   - Confirm edge thresholds

3. **Test Order Execution**
   - Verify orders are queued correctly
   - Check background worker processes orders
   - Monitor for duplicate fills

4. **Go Live (Carefully!)**
   - Set `OPERATING_MODE=live`
   - Start with small position sizes
   - Monitor closely for first few hours
   - Scale up gradually

## Support

For issues or questions:
1. Check logs in `logs/bot.log`
2. Review documentation in `DOCUMENTATION_INDEX.md`
3. Check troubleshooting guides

## Quick Commands

```bash
# Start bot (dry run)
python main.py

# View logs
tail -f logs/bot.log

# Test Kalshi WebSocket
python scripts/test_kalshi_websocket.py

# Validate config
python config.py

# View metrics
python scripts/view_metrics.py

# Stop bot
Ctrl+C
```

---

**Remember:** Always test in dry-run mode first! 🚀
