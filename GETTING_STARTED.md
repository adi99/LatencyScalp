# Getting Started with Kalshi Latency Bot

Welcome! This guide will get you up and running in **under 10 minutes**.

## What This Bot Does

Monitors Pinnacle odds in real-time and places trades on Kalshi when profitable opportunities arise. It's a **latency arbitrage** strategy that exploits the speed difference between the two platforms.

## Quick Start (5 Steps)

### 1️⃣ Get API Keys

**Kalshi** (2 minutes):
- Go to https://kalshi.com/account/profile
- Create API Key → Save Key ID and download `.pem` file
- Rename file to `kalshi-private-key.pem`

**Pinnodds** (1 minute):
- Go to https://pinnodds.com
- Get free trial key (or subscribe)
- Save your API key

### 2️⃣ Install (2 minutes)

```bash
# Install Python dependencies
pip install -r requirements.txt

# Create logs directory
mkdir logs
```

### 3️⃣ Configure (2 minutes)

```bash
# Copy example config
cp .env.example .env

# Edit .env with your API keys
# Required fields:
# - KALSHI_API_KEY_ID
# - PINNODDS_API_KEY
# - SPORTSMELD_API_KEY
```

### 4️⃣ Test (1 minute)

```bash
# Verify connections
python scripts/test_connection.py
```

Should see: ✓ All connections successful!

### 5️⃣ Run (1 minute)

```bash
# Start in monitor mode (no trading)
python main.py
```

**That's it!** The bot is now monitoring for opportunities.

## What You'll See

```
2026-05-09 14:30:15 - INFO - Starting Kalshi Latency Bot...
2026-05-09 14:30:15 - INFO - Connected to Pinnodds SSE stream
2026-05-09 14:30:16 - INFO - Loaded 127 sports markets from Kalshi
2026-05-09 14:30:20 - INFO - Edge found on NBA-LAKERS-WIN YES: 3.2%
2026-05-09 14:30:20 - INFO - [DRY RUN] Executing trade: BUY 25 contracts @ 48¢
```

## Understanding the Output

- **Edge found**: Bot detected a profitable opportunity
- **[DRY RUN]**: No real trade placed (safe mode)
- **3.2% edge**: Expected profit margin
- **25 contracts @ 48¢**: Would buy 25 contracts at 48 cents each

## Next Steps

### To Enable Live Trading

⚠️ **Only after testing for 24+ hours!**

Edit `.env`:
```env
OPERATING_MODE=live
MAX_POSITION_SIZE=10      # Start small!
MAX_TOTAL_EXPOSURE=100    # Limit risk
```

### To Monitor Performance

```bash
# View metrics
python scripts/view_metrics.py

# Watch logs in real-time
tail -f logs/bot.log  # Mac/Linux
Get-Content logs/bot.log -Wait  # Windows
```

### To Optimize

Common adjustments in `.env`:

```env
# More selective (fewer, better trades)
MIN_EDGE_THRESHOLD=0.03  # 3% minimum edge

# More aggressive (more trades, lower quality)
MIN_EDGE_THRESHOLD=0.01  # 1% minimum edge

# Focus on specific sports
SPORTS_TO_MONITOR=NFL,NBA  # Only NFL and NBA
```

## Key Files

| File | Purpose |
|------|---------|
| `main.py` | Run the bot |
| `.env` | Your configuration |
| `config.py` | Validate config |
| `README.md` | Full documentation |
| `SETUP_GUIDE.md` | Detailed setup |
| `PROJECT_SUMMARY.md` | Technical overview |

## Common Issues

**"Private key not found"**
→ Make sure `kalshi-private-key.pem` is in project root

**"Connection refused"**
→ Check API keys in `.env`

**"No markets found"**
→ Kalshi may not have active markets for your sports

**Orders not filling**
→ Check Kalshi balance and market liquidity

## Safety Features

✅ **Dry run mode** - Test without risk  
✅ **Position limits** - Cap per-trade exposure  
✅ **Stop loss** - Auto-stop on losses  
✅ **Exposure limits** - Cap total capital at risk  

## Documentation

- **Quick Start**: This file
- **Setup Guide**: [SETUP_GUIDE.md](SETUP_GUIDE.md) - Detailed walkthrough
- **README**: [README.md](README.md) - Full documentation
- **Project Summary**: [PROJECT_SUMMARY.md](PROJECT_SUMMARY.md) - Technical details

## Support

- **Kalshi API**: https://docs.kalshi.com
- **Pinnodds**: https://t.me/ArbitrageXpro
- **Issues**: GitHub Issues

## Important Notes

⚠️ **Start in dry run mode** - Test thoroughly before live trading  
⚠️ **Start small** - Use minimal position sizes initially  
⚠️ **Monitor actively** - Watch the bot during first sessions  
⚠️ **Understand risks** - Trading involves potential losses  

## Example Session

```bash
# 1. Activate virtual environment
source .venv/bin/activate  # or .venv\Scripts\activate on Windows

# 2. Test connections
python scripts/test_connection.py

# 3. Run in monitor mode
python main.py

# 4. In another terminal, watch logs
tail -f logs/bot.log

# 5. View metrics after running
python scripts/view_metrics.py
```

## What's Happening Under the Hood

1. **Connect** to Pinnodds SSE stream for real-time odds drops
2. **Match** Pinnacle events to Kalshi markets
3. **Calculate** edge (Pinnacle probability vs Kalshi price)
4. **Execute** trades when edge exceeds threshold
5. **Monitor** positions and track P&L

## Performance Expectations

- **Opportunities**: 10-50 per day (varies by sport/season)
- **Latency**: 200-500ms from odds update to order
- **Win Rate**: 55-65% with proper edge threshold
- **ROI**: Depends on edge quality and execution

## Ready to Go?

```bash
python main.py
```

**Happy trading! 🚀**

---

*For detailed setup instructions, see [SETUP_GUIDE.md](SETUP_GUIDE.md)*  
*For technical details, see [PROJECT_SUMMARY.md](PROJECT_SUMMARY.md)*
