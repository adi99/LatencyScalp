# Complete Setup Guide - Kalshi Latency Sports Bot

This guide walks you through setting up and running your Kalshi latency arbitrage bot from scratch.

## Table of Contents
1. [Prerequisites](#prerequisites)
2. [API Setup](#api-setup)
3. [Installation](#installation)
4. [Configuration](#configuration)
5. [Testing](#testing)
6. [Running the Bot](#running-the-bot)
7. [Monitoring](#monitoring)
8. [Troubleshooting](#troubleshooting)

---

## Prerequisites

### System Requirements
- **Operating System**: Windows, macOS, or Linux
- **Python**: Version 3.9 or higher
- **RAM**: Minimum 2GB
- **Network**: Stable internet connection with low latency

### Required Accounts
1. **Kalshi Account** - [Sign up here](https://kalshi.com)
2. **Pinnodds Account** - [Sign up here](https://pinnodds.com)

### Recommended Tools
- Git (for version control)
- Docker (optional, for containerized deployment)
- Code editor (VS Code, PyCharm, etc.)

---

## API Setup

### Step 1: Get Kalshi API Credentials

1. **Log in to Kalshi**
   - Go to https://kalshi.com
   - Log in to your account

2. **Navigate to API Settings**
   - Click your profile icon (top right)
   - Select "Account Settings"
   - Go to "Profile Settings" page: https://kalshi.com/account/profile

3. **Generate API Key**
   - Scroll to "API Keys" section
   - Click "Create New API Key"
   - Enter a name (e.g., "Latency Bot")
   - Click "Generate"

4. **Save Credentials**
   - **Key ID**: Copy and save this (e.g., `a952bcbe-ec3b-4b5b-b8f9-11dae589608c`)
   - **Private Key**: Download the `.pem` file
   - ⚠️ **Important**: The private key is shown only once!

5. **Store Private Key**
   - Rename the downloaded file to `kalshi-private-key.pem`
   - Place it in your project root directory
   - Never commit this file to version control

### Step 2: Get Pinnodds API Key

1. **Sign Up for Pinnodds**
   - Go to https://pinnodds.com
   - Click "Get free trial key"
   - Enter your email

2. **Choose a Plan**
   - **Free Trial**: 20 req/min, 100 req/day (good for testing)
   - **Pro + SSE**: $149/month (recommended for production)
   - **Scale**: $229/month (for high-frequency trading)

3. **Access Dashboard**
   - Check your email for login link
   - Your API key is your login credential
   - Save this key securely

4. **Verify Access**
   - Go to https://pinnodds.com/panel
   - Check your plan status and usage

---

## Installation

### Option 1: Standard Installation (Recommended)

```bash
# 1. Clone or download the project
cd /path/to/your/projects
# If using git:
git clone <your-repo-url> kalshi-latency-bot
cd kalshi-latency-bot

# 2. Create virtual environment
python --version  # must report Python 3.13+
python -m venv .venv

# 3. Activate virtual environment
# On Windows:
.venv\Scripts\activate
# On macOS/Linux:
source .venv/bin/activate

# 4. Install dependencies
pip install --upgrade pip
pip install -r requirements.txt

# 5. Create necessary directories
mkdir logs
mkdir data
```

### Option 2: Docker Installation

```bash
# 1. Clone the project
git clone <your-repo-url> kalshi-latency-bot
cd kalshi-latency-bot

# 2. Build Docker image
docker-compose build

# Note: You still need to configure .env before running
```

---

## Configuration

### Step 1: Create Environment File

```bash
# Copy example file
# Windows:
copy .env.example .env
# macOS/Linux:
cp .env.example .env
```

### Step 2: Edit Configuration

Open `.env` in your text editor and configure:

```env
# ============================================
# KALSHI API CONFIGURATION
# ============================================
KALSHI_API_KEY_ID=your-key-id-here
KALSHI_PRIVATE_KEY_PATH=./kalshi-private-key.pem

# For testing, use demo environment:
# KALSHI_BASE_URL=https://external-api.demo.kalshi.co/trade-api/v2
# For production:
KALSHI_BASE_URL=https://external-api.kalshi.com/trade-api/v2

# ============================================
# PINNODDS CONFIGURATION
# ============================================
PINNODDS_API_KEY=your-pinnodds-key-here
PINNODDS_SSE_URL=https://pinnodds.com/odds-drop-prematch
DRY_RUN=true

# ============================================
# TRADING PARAMETERS
# ============================================
# Minimum edge required to place trade (2% = 0.02)
MIN_EDGE_THRESHOLD=0.02

# Maximum contracts per position
MAX_POSITION_SIZE=100

# Maximum total capital at risk ($)
MAX_TOTAL_EXPOSURE=1000

# Sports to monitor (comma-separated)
SPORTS_TO_MONITOR=NFL,NBA,MLB,NHL,NCAAF,NCAAB

# ============================================
# RISK MANAGEMENT
# ============================================
# Enable trading (false = monitor only)
ENABLE_TRADING=false

# Dry run mode (true = log trades without executing)
DRY_RUN=true

# Maximum daily loss before stopping ($)
MAX_DAILY_LOSS=500

# Maximum exposure to correlated events ($)
MAX_CORRELATED_EXPOSURE=300

# Stop loss threshold ($)
STOP_LOSS_THRESHOLD=-100

# ============================================
# EXECUTION SETTINGS
# ============================================
# Order timeout in seconds
ORDER_TIMEOUT_SECONDS=5

# Maximum acceptable slippage (1% = 0.01)
MAX_SLIPPAGE_PERCENT=0.01

# Recheck interval in milliseconds
RECHECK_INTERVAL_MS=100

# ============================================
# LOGGING
# ============================================
LOG_LEVEL=INFO
LOG_FILE=./logs/bot.log
CONTROL_PLANE_ENABLED=true
CONTROL_PLANE_HOST=127.0.0.1
CONTROL_PLANE_PORT=9090
CONTROL_PLANE_TOKEN=replace-with-a-random-token

# ============================================
# ADVANCED SETTINGS
# ============================================
# Enable live (in-play) betting
ENABLE_LIVE_BETTING=false

# Minimum time to event start (minutes)
MIN_TIME_TO_EVENT_MINUTES=30

# Maximum concurrent orders
MAX_CONCURRENT_ORDERS=10

# WebSocket reconnect delay (seconds)
WEBSOCKET_RECONNECT_DELAY=5
```

Relative paths such as `./kalshi-private-key.pem` are resolved from the project root, not from the shell's current directory.

### Step 3: Place Private Key

Ensure `kalshi-private-key.pem` is in the project root:

```
kalshi-latency-bot/
├── kalshi-private-key.pem  ← Your private key here
├── .env
├── main.py
└── ...
```

### Step 4: Validate Configuration

```bash
python config.py
```

Expected output:
```
============================================================
KALSHI LATENCY BOT CONFIGURATION
============================================================
Kalshi API Key ID: a952bcbe...
Kalshi Base URL: https://external-api.kalshi.com/trade-api/v2
Pinnodds API Key: pk_live_...
Min Edge Threshold: 2.0%
Max Position Size: 100 contracts
Max Total Exposure: $1000
Sports Monitored: NFL, NBA, MLB, NHL
Trading Enabled: False
Dry Run Mode: True
============================================================
```

---

## Testing

### Test 1: Configuration Validation

```bash
python config.py
```

Should show no errors.

### Test 2: API Connections

```bash
python scripts/test_connection.py
```

Expected output:
```
============================================================
KALSHI LATENCY BOT - CONNECTION TEST
============================================================
✓ Configuration valid

============================================================
Testing Kalshi API Connection
============================================================
✓ Connected to Kalshi API
  Balance: $1000.00
  Markets available: 5

============================================================
Pinnodds websocket feed
============================================================
WebSocket-only; starts with the bot runtime

============================================================
CONNECTION TEST SUMMARY
============================================================
Kalshi API: ✓ Connected
Pinnodds API: ✓ Connected

✓ All connections successful! Ready to run the bot.
============================================================
```

### Test 3: Unit Tests

```bash
# Run all tests
pytest

# Run with coverage
pytest --cov=src tests/

# Run specific test
pytest tests/test_edge_calculator.py -v
```

---

## Running the Bot

### Phase 1: Monitor Mode (No Trading)

Start with monitoring to understand the bot's behavior:

```bash
# Ensure these are set in .env:
# ENABLE_TRADING=false
# DRY_RUN=true

python main.py
```

**What to expect:**
- Bot connects to the Pinnodds SSE stream
- Receives real-time odds updates
- Matches events to Kalshi markets
- Calculates edges
- Logs opportunities (but doesn't trade)

**Sample output:**
```
2026-05-09 14:30:15 - INFO - Initializing Kalshi Latency Bot...
2026-05-09 14:30:15 - INFO - Connected to Pinnodds SSE stream: /odds-drop-prematch
2026-05-09 14:30:15 - INFO - Monitoring Pinnodds sport_ids: [3] (configured: ['basketball'])
2026-05-09 14:30:16 - INFO - Loaded 127 sports markets from Kalshi
2026-05-09 14:30:20 - INFO - Matched Pinnacle event 'Lakers vs Warriors' to Kalshi market 'NBA-LAKERS-WIN'
2026-05-09 14:30:20 - INFO - Edge found on NBA-LAKERS-WIN YES: 3.2%
2026-05-09 14:30:20 - INFO - [DRY RUN] Executing trade: BUY 25 NBA-LAKERS-WIN YES @ 48 (edge: 3.20%)
```

**Monitor for:**
- Edge opportunities found
- Match quality
- Frequency of opportunities
- Any errors or warnings

### Phase 2: Paper Trading (Dry Run)

Enable trading but keep dry run mode:

```bash
# In .env:
# ENABLE_TRADING=true
# DRY_RUN=true

python main.py
```

**What changes:**
- Bot simulates full trade execution
- Updates position tracking
- Calculates P&L
- No real orders placed

**Run for 24-48 hours** to validate strategy.

### Phase 3: Live Trading (Small Size)

Start with minimal position sizes:

```bash
# In .env:
ENABLE_TRADING=true
DRY_RUN=false
PINNODDS_SSE_URL=https://pinnodds.com/odds-drop-prematch
MAX_POSITION_SIZE=10
MAX_TOTAL_EXPOSURE=100
```

```bash
python main.py
```

⚠️ **Important:**
- Monitor actively for first few hours
- Check Kalshi dashboard for actual orders
- Verify fills and prices
- Watch for any errors

### Phase 4: Scale Up

After successful testing:

```bash
# Gradually increase:
MAX_POSITION_SIZE=50
MAX_TOTAL_EXPOSURE=500
```

---

## Monitoring

### Real-Time Logs

```bash
# Windows PowerShell:
Get-Content logs/bot.log -Wait -Tail 50

# macOS/Linux:
tail -f logs/bot.log
```

### Performance Metrics

```bash
python scripts/view_metrics.py
```

### Kalshi Dashboard

Check your actual positions and orders:
- https://kalshi.com/portfolio

### Key Metrics to Track

1. **Edge Opportunities**: How many per hour?
2. **Fill Rate**: What % of orders fill?
3. **Win Rate**: What % of trades are profitable?
4. **Average Edge**: What's the average edge captured?
5. **P&L**: Daily and cumulative profit/loss

---

## Troubleshooting

### Issue: "Private key not found"

**Solution:**
```bash
# Check file exists
ls kalshi-private-key.pem  # macOS/Linux
dir kalshi-private-key.pem  # Windows

# Check path in .env
KALSHI_PRIVATE_KEY_PATH=./kalshi-private-key.pem
```

### Issue: "Connection refused" to Pinnodds

**Possible causes:**
1. Invalid API key
2. Subscription expired
3. Rate limit exceeded
4. Network issues

**Solution:**
```bash
# Test API key
curl -H "x-portal-apikey: YOUR_KEY" "https://pinnodds.com/kit/v1/markets?sport_id=3&event_type=live"

# Check subscription at:
https://pinnodds.com/panel
```

### Issue: "No markets found"

**Possible causes:**
1. No active Kalshi markets for configured sports
2. Wrong sport names in configuration
3. Markets closed (off-season)

**Solution:**
```bash
# Check available markets
python -c "
from src.kalshi.client import KalshiClient
from config import Config
client = KalshiClient(Config.KALSHI_BASE_URL, Config.KALSHI_API_KEY_ID, Config.KALSHI_PRIVATE_KEY_PATH)
markets = client.get_markets(limit=10)
for m in markets['markets']:
    print(m['ticker'], m['title'])
"
```

### Issue: Orders not filling

**Possible causes:**
1. Insufficient balance
2. Prices not competitive
3. Low liquidity
4. Position limits reached

**Solution:**
1. Check Kalshi balance
2. Review orderbook depth
3. Adjust `MAX_SLIPPAGE_PERCENT`
4. Lower `MAX_POSITION_SIZE`

### Issue: High CPU/Memory usage

**Solution:**
```bash
# Reduce monitored sports
SPORTS_TO_MONITOR=NFL,NBA

# Increase recheck interval
RECHECK_INTERVAL_MS=500

# Limit concurrent orders
MAX_CONCURRENT_ORDERS=5
```

---

## Next Steps

1. **Optimize Parameters**
   - Tune `MIN_EDGE_THRESHOLD`
   - Adjust position sizing
   - Focus on specific sports

2. **Backtest**
   - Collect historical data
   - Test different thresholds
   - Validate strategy

3. **Scale**
   - Increase position sizes gradually
   - Add more sports
   - Consider multiple instances

4. **Monitor & Improve**
   - Track performance daily
   - Adjust based on results
   - Stay updated on market changes

---

## Support

- **Documentation**: See README.md and PROJECT_SUMMARY.md
- **Issues**: [GitHub Issues](https://github.com/yourusername/kalshi-latency-bot/issues)
- **Kalshi Support**: https://kalshi.com/support
- **Pinnodds Support**: https://t.me/ArbitrageXpro

---

## Safety Checklist

Before going live:

- [ ] Tested in dry run mode for 24+ hours
- [ ] Verified API connections work
- [ ] Set conservative position limits
- [ ] Configured stop-loss thresholds
- [ ] Reviewed all configuration parameters
- [ ] Understand the risks involved
- [ ] Have monitoring in place
- [ ] Know how to stop the bot quickly

---

**Good luck with your latency arbitrage bot! Trade responsibly.**
