# LatencyScalp

[![CI](https://github.com/adi99/LatencyScalp/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/adi99/LatencyScalp/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-3.13+-blue.svg)](https://www.python.org/downloads/)
[![Sponsor](https://img.shields.io/badge/Sponsor-%E2%9D%A4-db61a2?logo=githubsponsors&logoColor=white)](https://github.com/sponsors/adi99)
[![Buy Me a Coffee](https://img.shields.io/badge/Buy%20me%20a%20coffee-FFDD00?logo=buymeacoffee&logoColor=black)](https://buymeacoffee.com/adityagautam)

Automated sports arbitrage bot that exploits latency differences between Pinnacle odds movements and Kalshi market updates. When Pinnacle's odds shift, the bot buys on Kalshi before it reprices, then exits for profit.

> [!CAUTION]
> Live mode trades real money. Shadow mode is available for optional paper trading.

## How It Works

```text
Pinnacle odds drop → Match to Kalshi market → Calculate edge → Buy at ask → Sell at bid
```

**Strategy:**
- Buys YES when net edge ≥ 5¢ per contract (after spread and fees)
- Exits on: stop loss (5¢), timeout (60s), convergence, or break-even
- Full, half or quarter Kelly position sizing (all three recorded per entry) with multiple safety limits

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
| **[betfair-odds.com](https://betfair-odds.com/)** | Optional quote timing comparison | **3-day free trial** of Pro (on request), a free tier (100 requests/day), or Pro from $99/mo |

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
3. Choose **Production (real money)** or **Paper trading**, then start the engine paused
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
| **Vultr** | **Chicago, IL** | Local CLI launcher for an Ubuntu 24.04 VPS with 2 vCPU and 4 GB RAM | [![Sign up for Vultr](https://img.shields.io/badge/Sign%20Up-Vultr-007BFC?style=for-the-badge)](https://www.vultr.com/register/) [![Vultr Chicago CLI install](https://img.shields.io/badge/Deploy%20with%20CLI-Vultr%20Chicago-007BFC?style=for-the-badge)](#vultr-chicago) |
| **Hostinger** | **Boston, MA** | Docker VPS checkout with the LatencyScalp Compose file preloaded | [![Deploy on Hostinger](https://assets.hostinger.com/vps/deploy.svg)](https://www.hostinger.com/docker-hosting?compose_url=https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/docker-compose.yml) |
| **hosting.com** | **Ashburn, VA** or **Buffalo, NY** | Windows, macOS, and Linux SSH installers for an existing self-managed VPS | [![Register and buy a VPS on hosting.com](https://img.shields.io/badge/Register%20%26%20Buy%20VPS-hosting.com-E4002B?style=for-the-badge)](https://hosting.com/hosting/vps-hosting/unmanaged/linux/)<br>[![Download Windows installer](https://img.shields.io/badge/Download-Windows-E4002B?style=for-the-badge)][hosting-windows] [![Download macOS installer](https://img.shields.io/badge/Download-macOS-E4002B?style=for-the-badge)][hosting-macos] [![Download Linux installer](https://img.shields.io/badge/Download-Linux-E4002B?style=for-the-badge)][hosting-linux]<br>[Launcher instructions](#hostingcom) |

[hosting-windows]: https://github.com/adi99/LatencyScalp/releases/download/hosting-launchers/LatencyScalp-hosting-windows.zip
[hosting-macos]: https://github.com/adi99/LatencyScalp/releases/download/hosting-launchers/LatencyScalp-hosting-macos.zip
[hosting-linux]: https://github.com/adi99/LatencyScalp/releases/download/hosting-launchers/LatencyScalp-hosting-linux.tar.gz

Use at least 2 vCPU and 4 GB RAM on any provider.

> **Affiliate disclosure:** the hosting links above may be affiliate links. If you sign up through them, the maintainer may earn a commission at no extra cost to you. The choice of providers is based on location, one-click installation and price.

### Deployment Steps

#### Vultr Chicago

Use **Sign Up** to create a Vultr account. Install Node.js 22 or later and Vultr CLI, then configure the CLI with your own Vultr API key. If the key has an IP allowlist, add your computer’s public outbound IP. [Vultr CLI setup](deploy/vultr/README.md#set-up-once)

| Platform | Vultr launcher |
| --- | --- |
| Windows | Open [Deploy-LatencyScalp.cmd](deploy/vultr/Deploy-LatencyScalp.cmd). |
| macOS | Open [Deploy-LatencyScalp.command](deploy/vultr/Deploy-LatencyScalp.command). |
| Linux | Open [Deploy-LatencyScalp.desktop](deploy/vultr/Deploy-LatencyScalp.desktop). |

Run the launcher from your checkout, review Vultr’s current price, then type `DEPLOY` to create the billable Chicago VPS. LatencyScalp installs on first boot. Open **View Console** for the new instance to find the dashboard URL and setup code. [Full deployment guide](docs/VPS.md#vultr-chicago)

#### Hostinger Boston

1. Click **Deploy on Hostinger**, choose a VPS plan, and complete checkout. Select **Boston** when Hostinger asks for the VPS location. If prompted for a template, choose **Docker** on Ubuntu 24.04. LatencyScalp’s HTTPS proxy needs TCP ports `80` and `443`. [Hostinger deploy button](https://www.hostinger.com/support/deploy-on-hostinger-button/)
2. Open **Docker Manager**. Review the preloaded LatencyScalp Compose file and click **Deploy**. [Docker Manager deployment guide](https://www.hostinger.com/support/12040815-how-to-deploy-your-first-container-with-hostinger-docker-manager/)
3. Open the `app` container logs in Docker Manager for the dashboard URL and one-time setup code. Use the code to create an admin account. The trading engine stays stopped until you start it.

Hostinger handles checkout and Docker setup without a Hostinger API key or a separate deploy service. The dashboard uses an `sslip.io` hostname by default. For firewall setup or adding a referral code to the button, see the [Hostinger VPS guide](docs/VPS.md#hostinger-boston).

#### hosting.com

Click **Register & Buy VPS** above and complete checkout for a self-managed Ubuntu 24.04 VPS without a control panel. Once hosting.com provisions it, confirm your SSH access. Download the installer for your computer, extract the entire archive, and open the launcher from the extracted folder.

| Platform | Launcher |
| --- | --- |
| [Windows][hosting-windows] | Double-click `Install-LatencyScalp.cmd` in File Explorer. |
| [macOS][hosting-macos] | Double-click `Install-LatencyScalp.command` in Finder. |
| [Linux][hosting-linux] | Open `Install-LatencyScalp.desktop` in your file manager. |

Enter your usual SSH alias or `user@host` and complete any SSH and sudo prompts. When installation finishes, the terminal shows the dashboard URL and one-time setup code. [Launcher requirements and manual install](docs/VPS.md#hostingcom)

**Initial setup:**
1. Open the secure URL (format: `https://<ip-with-dashes>.sslip.io`)
2. Enter setup code and create admin password
3. Add API keys in **Setup → Connections**
4. Choose **Production (real money)** or **Paper trading**, then start the engine paused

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
| `MAX_HOLD_TIME_SECONDS` | 60 | Position timeout while no edge remains (hard limit 5 minutes) |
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
