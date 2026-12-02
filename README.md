# LatencyScalp

[![CI](https://github.com/adi99/LatencyScalp/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/adi99/LatencyScalp/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-3.13+-blue.svg)](https://www.python.org/downloads/)
[![Sponsor](https://img.shields.io/badge/Sponsor-%E2%9D%A4-db61a2?logo=githubsponsors&logoColor=white)](https://github.com/sponsors/adi99)
[![Buy Me a Coffee](https://img.shields.io/badge/Buy%20me%20a%20coffee-FFDD00?logo=buymeacoffee&logoColor=black)](https://buymeacoffee.com/adityagautam)

Automated sports arbitrage bot that exploits latency differences between Pinnacle odds movements and Kalshi market updates. When Pinnacle's odds shift, the bot buys on Kalshi before it reprices, then exits for profit.

> [!CAUTION]
> Real-money trading involves risk. Start in shadow (paper trading) mode and validate the strategy before going live.

## How It Works

```text
Pinnacle odds drop → Match to Kalshi market → Calculate edge → Buy at ask → Sell at bid
```

**Strategy:**
- Buys YES when net edge ≥ 5¢ per contract (after spread and fees)
- Exits on: stop loss (5¢), timeout (60s), convergence, or break-even
- Quarter-Kelly position sizing with multiple safety limits

**Safety Features:**
- Validates odds and cross-checks prices before entry
- Transactional ledger with reconciliation
- Circuit breakers, kill switches, and daily loss limits
- Shadow mode for risk-free testing

## Requirements

| Service | Purpose | Cost |
| --- | --- | --- |
| **[Pinnodds](https://pinnodds.com/)** | Live Pinnacle odds stream | **3-day free trial** with the live stream (ask Pinnodds to switch it on), then Pro + SSE $149/mo (required for live trading) |
| **[SportsMeld](https://sportsmeld.arbitragex.pro/)** | Match Pinnacle games to Kalshi markets | 30-day free trial, then paid |
| **[Kalshi](https://kalshi.com/)** | Trading exchange API access | Free (funded account for live trading) |
| **[betfair-odds.com](https://betfair-odds.com/)** | Optional price verification | **3-day free trial** of Pro (on request), a free tier (100 requests/day), or Pro from $99/mo |

> **Note:** Pinnodds Pro + SSE or Scale plan required for full functionality. Stream plan ($99/mo) has limited REST requests.

> **Affiliate disclosure:** the Pinnodds and betfair-odds.com links may be affiliate links; the maintainer may earn a commission at no extra cost to you.

## Quick Start (Windows)

### Local Installation

```powershell
.\scripts\install-local.ps1    # Install Python 3.13 environment and dependencies
.\scripts\start-local.ps1      # Start dashboard and create admin account
```

Access the dashboard at **http://127.0.0.1:8080**

**First-time setup:**
1. Create admin username and password (12+ characters)
2. Go to **Setup → Connections** and add your API keys
3. Start in **shadow mode** (paper trading) to test without risk
4. Click **Resume** when all feeds are ready
5. Optional: add **Telegram alerts** in **Setup → Connections** (click **Find my chat** to fill in the chat ID) so problems reach your phone ([how it works](dashboard/OPERATIONS.md#telegram))

### Docker on your computer

With Docker Desktop installed, run the same image the cloud installs use, without installing Python:

```powershell
docker compose -p latencyscalp -f deploy/docker-compose.yml -f deploy/docker-compose.local.yml up -d
docker logs latencyscalp-app-1    # shows the one-time setup code
```

Open **http://127.0.0.1:8080** and create the admin login with that code. Data stays in Docker volumes across restarts and updates. Update with the same command after `docker compose -p latencyscalp -f deploy/docker-compose.yml -f deploy/docker-compose.local.yml pull`.

### Dashboard Overview

| Section | What It Does |
| --- | --- |
| **Home** | Start/stop, P&L, equity, open positions, emergency exit |
| **Trades** | Live positions, orders, fill history, market opportunities |
| **Analytics** | Performance metrics, markouts, P&L breakdown |
| **Setup** | API keys, bot settings, alerts configuration |

**Controls:**
- **Pause:** Stops new entries, exits continue
- **Safe Shutdown:** Closes all positions before stopping
- **Emergency Exit:** Immediate market sells (may have slippage)

## Cloud Deployment

Deploy to a server near Kalshi for lower latency. Access your dashboard over HTTPS from anywhere.

**Location matters for arbitrage:** Kalshi does not publish where its servers are; they are believed to be in Chicago or AWS us-east-2 (Ohio). Pick the location below that is closest to those for each provider, then compare the measured latency under **Analytics → Advanced** after a few hours of paper trading.

### Hosting Options

| Provider | VPS location to choose | What you get | Deploy |
| --- | --- | --- | --- |
| **Vultr** | **Chicago, IL** | **$300 free credit** to try it for 30 days (new accounts; add a card or PayPal) | [![Deploy on Vultr](https://img.shields.io/badge/Deploy%20on-Vultr-007BFC?style=for-the-badge)](https://www.vultr.com/) |
| **Hostinger** | **Boston, MA** (its nearest US location) | **Up to 20% off** for new customers; one click installs LatencyScalp for you; free weekly backups | [![Deploy on Hostinger](https://assets.hostinger.com/vps/deploy.svg)](https://www.hostinger.com/docker-hosting?compose_url=https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/docker-compose.yml) |
| **Liquid Web** | **Lansing, MI** | Monthly billing with no long-term contract; full root access | [![Deploy on Liquid Web](https://img.shields.io/badge/Deploy%20on-Liquid%20Web-0B5FFF?style=for-the-badge)](https://www.liquidweb.com/vps-hosting/) |
| **hosting.com** | **Ashburn, VA** or **Buffalo, NY** | Monthly or longer terms; full root access | [![Deploy on hosting.com](https://img.shields.io/badge/Deploy%20on-hosting.com-E4002B?style=for-the-badge)](https://hosting.com/) |

Use at least 2 vCPU and 4 GB RAM on any provider. Vultr and Liquid Web are the closest to Kalshi, for live trading.

> **Affiliate disclosure:** the hosting links above may be affiliate links. If you sign up through them, the maintainer may earn a commission at no extra cost to you. The choice of providers is based on location, one-click installation and price.

### Deployment Steps

**Vultr Chicago (recommended for live trading):**
1. Click "Deploy on Vultr" button above
2. Create Cloud Compute instance in **Chicago, IL** with Ubuntu 24.04
3. Add [startup script](https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/vultr/startup.sh) during setup
4. After ~5 minutes, click **View Console** to see your URL and setup code

**Hostinger Boston (easiest setup - good for testing):**
1. Click "Deploy on Hostinger" button above
2. After checkout, in the VPS **Setup** step, choose the **Boston** location yourself: the button cannot preselect it, and changing the location later means reinstalling the VPS, which erases it
3. If Setup asks for an operating system, choose plain **Docker** (Ubuntu 24.04), not Docker with Traefik: LatencyScalp brings its own HTTPS proxy on ports 80 and 443, and a second proxy there makes the deploy fail with "port already in use"
4. Find your URL and setup code in Docker Manager → latencyscalp → **⋮ → View logs**

If you turn on Hostinger's VPS firewall, add accept rules for TCP ports **80** and **443**: once active, it drops all traffic that no rule allows.

**Liquid Web Michigan / hosting.com:**
1. Create a self-managed Ubuntu 24.04 VPS with no control panel, in **Lansing, MI** on Liquid Web (AlmaLinux 9 also works) or **Ashburn, VA** / **Buffalo, NY** on hosting.com
2. Run as root:
```sh
curl -fsSL https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/install.sh | sudo bash
```
3. Copy the printed URL and setup code

**Initial setup:**
1. Open the secure URL (format: `https://<ip-with-dashes>.sslip.io`)
2. Enter setup code and create admin password
3. Add API keys in **Setup → Connections**
4. Start in shadow mode

### Management

**Update:** 
```sh
cd /opt/latencyscalp && docker compose pull && docker compose up -d
```

**Backup:**
```sh
docker run --rm -v latencyscalp_app-data:/data -v "$PWD":/backup alpine tar czf /backup/backup.tgz -C /data .
```

**Reset password:**
```sh
docker compose exec app python -m src.dashboard.admin reset
```

## Advanced: Command Line

For developers who prefer terminal access:

```bash
python -m venv .venv
.venv\Scripts\activate              # Windows
# source .venv/bin/activate         # macOS/Linux
python -m pip install -r requirements.txt
cp .env.example .env
```

**Minimum .env configuration:**
```env
KALSHI_PROD_API_KEY_ID=your-key-id
KALSHI_PROD_PRIVATE_KEY=./kalshi-private-key.pem
PINNODDS_API_KEY=your-pinnodds-key
SPORTSMELD_API_KEY=your-sportsmeld-key
OPERATING_MODE=shadow
```

**Run:**
```bash
python config.py   # Validate configuration
python main.py     # Start bot (logs: logs/bot.log)
```

### Key Settings

| Setting | Default | Description |
| --- | --- | --- |
| `MIN_EDGE_THRESHOLD` | 0.05 | Minimum profit per contract (after fees) |
| `MAX_BID_ASK_SPREAD` | 0.03 | Maximum spread to enter |
| `MAX_TOTAL_EXPOSURE` | 1000 | Paper trading starting balance |
| `MAX_DAILY_LOSS` | 500 | Daily loss limit |
| `MAX_HOLD_TIME_SECONDS` | 60 | Position timeout |
| `MAX_LOSS_CENTS` | 5 | Stop loss per contract |

See [CONFIGURATION.md](docs/CONFIGURATION.md) for all settings.

### Operating Modes

| Mode | Description |
| --- | --- |
| `shadow` | Paper trading with live feeds (no real orders) |
| `live` | Real money trading on Kalshi |
| `replay` | Replay captured sessions |

---

**Documentation:** [STRATEGY.md](docs/STRATEGY.md) · [RELIABILITY.md](docs/RELIABILITY.md) · [CONFIGURATION.md](docs/CONFIGURATION.md)

**Support:** Questions? Open an issue or check the docs folder.

## Sponsor

LatencyScalp is free and open source. If it is useful to you, you can support its development through [GitHub Sponsors](https://github.com/sponsors/adi99), with a one-time or monthly contribution, or [buy me a coffee](https://buymeacoffee.com/adityagautam). Support funds maintenance, testing against the live APIs and new features; it does not buy trading advice or any guarantee of results.

[![Sponsor on GitHub](https://img.shields.io/badge/Sponsor%20on-GitHub-db61a2?style=for-the-badge&logo=githubsponsors&logoColor=white)](https://github.com/sponsors/adi99)
[![Buy Me a Coffee](https://img.shields.io/badge/Buy%20me%20a-coffee-FFDD00?style=for-the-badge&logo=buymeacoffee&logoColor=black)](https://buymeacoffee.com/adityagautam)