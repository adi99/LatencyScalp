# How to Run the Latency Arbitrage Bot

## Prerequisites

### 1. API Credentials

Add to `.env` file:

```bash
# Kalshi API
KALSHI_API_KEY_ID=your_key_id
KALSHI_PRIVATE_KEY_PATH=path/to/private_key.pem
KALSHI_BASE_URL=https://external-api.kalshi.com/trade-api/v2

# Pinnodds REST drop feed
PINNODDS_API_KEY=your_api_key
PINNODDS_TRANSPORT=rest
PINNODDS_REST_BASE_URL=https://pinnodds.com
PINNODDS_REST_MODE=drops
PINNODDS_REST_DROPS_MODE=live
PINNODDS_REST_POLL_SECONDS=900
PINNODDS_REST_DAILY_REQUEST_BUDGET=100
PINNODDS_REST_MARKETS=moneyline
PINNODDS_REST_PERIODS=0

# Bot Configuration
DRY_RUN=true  # Set to false for live trading
MIN_EDGE_THRESHOLD=0.03  # 3% minimum edge
```

For lower-latency paid-plan SSE testing, switch `PINNODDS_TRANSPORT=sse` and set `PINNODDS_SSE_URL`.

REST mode is polling-based; tune `PINNODDS_REST_POLL_SECONDS` and request budget for the plan you are running.

### 2. Install Dependencies

```bash
pip install -r requirements.txt
```

### 3. Verify Configuration

```bash
python -c "from config import Config; Config.validate()"
```

## Running the Bot

### Dry Run Mode (Recommended First)

```bash
python main.py
```

This will:
1. Connect to Kalshi API
2. Poll Pinnodds REST drops
3. Initialize 5-stage market mapping pipeline
4. Start listening for odds updates
5. Calculate edges and log trade signals
6. **NOT execute real trades** (DRY_RUN=true)

### Live Trading Mode

⚠️ **WARNING:** Only use after thorough testing in dry-run mode!

1. Set `DRY_RUN=false` in `.env`
2. Use a paid low-latency feed configuration such as `PINNODDS_TRANSPORT=sse`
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
[INFO] Monitoring sports: ['basketball', 'football', 'baseball']
[INFO] Polling Pinnodds REST sport_ids: [3, 4, 5] (configured: ['basketball', 'football', 'baseball'], mode=drops)
[INFO] Subscribed to sports: ['basketball', 'football', 'baseball']
```

### During Operation

```
[INFO] Received odds update: Lakers vs Warriors
[INFO] ✅ Matched (Tier 1, high): Lakers vs Warriors → NBAWIN-LAL-2026 (52.3%) / NBAWIN-GSW-2026 (47.7%)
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
Cache Hit Rate: 92.3%
Match Rate: 95.7%
  - Tier 1 (Direct): 850 (85.0%)
  - Tier 2 (Fuzzy): 107 (10.7%)
  - Tier 3 (MVE API): 0 (0.0%)
  - No Match: 43 (4.3%)
Side Assignment Success: 100.0%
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

### Test WebSocket Integration

```bash
python scripts/test_websocket_integration.py
```

This runs a mock test with simulated odds updates.

### Test Market Index

```bash
python scripts/test_market_index.py
```

### Test Matcher

```bash
python scripts/test_matcher.py
```

### Test Full Integration

```bash
python scripts/test_integration.py
```

## Troubleshooting

### Issue: "Configuration errors"

**Solution:** Check `.env` file has all required variables.

```bash
python -c "from config import Config; errors = Config.validate(); print(errors)"
```

### Issue: "Pinnodds REST returned HTTP 401/403"

**Solution:** 
1. Check `PINNODDS_API_KEY` is valid
2. Check the Free-plan REST quota has not been exhausted
3. Check internet connection

### Issue: "No orderbook data for ticker"

**Solution:** This is normal on first run. The bot subscribes to orderbooks dynamically as markets are matched. Wait for next odds update.

### Issue: High unmapped event rate (>10%)

**Solution:**
1. Check `TEAM_ALIASES` coverage in `src/matching/team_aliases.py`
2. Review unmapped events in logs
3. Add missing team aliases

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
2. **Increase cache TTL** (reduce API calls)
3. **Optimize team aliases** (improve Tier 1 hit rate)

### Increase Match Rate

1. **Expand TEAM_ALIASES** in `src/matching/team_aliases.py`
2. **Lower fuzzy match threshold** (may reduce confidence)
3. **Review unmapped events** and add aliases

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
   - Set `DRY_RUN=false`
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

# Test integration
python scripts/test_websocket_integration.py

# Validate config
python -c "from config import Config; Config.validate()"

# View metrics
python scripts/view_metrics.py

# Stop bot
Ctrl+C
```

---

**Remember:** Always test in dry-run mode first! 🚀
