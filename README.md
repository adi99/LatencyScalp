# LatencyScalp

[![CI](https://github.com/adi99/LatencyScalp/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/adi99/LatencyScalp/actions/workflows/ci.yml)
[![coverage](coverage.svg)](https://app.codecov.io/gh/adi99/LatencyScalp)
[![Python](https://img.shields.io/badge/python-3.13+-blue.svg)](https://www.python.org/downloads/)

LatencyScalp is an asynchronous Python bot for in-play sports latency arbitrage on Kalshi. When Pinnacle's odds move, Kalshi's order books often take a few seconds to catch up. The bot reads Pinnacle moneyline alerts from the Pinnodds SSE feed, maps each game to its Kalshi markets, buys YES when the edge survives the spread and fees, and sells into the bid once Kalshi reprices.

It fails conservatively: ambiguous matches, stale or thin books, incoherent odds, markets near close and breached risk limits are rejected, not guessed through. A local web dashboard runs and monitors it.

> [!CAUTION]
> This software can place real-money orders in `OPERATING_MODE=live`. Trading can lose money, and software safeguards cannot eliminate execution, liquidity, API, or market risk. Start in shadow mode, inspect the logs, and independently verify the strategy and configuration before enabling live trading.

## How it works

```text
Pinnodds alert ─► normalize, check book, remove vig ─► match to Kalshi (SportsMeld)
   ─► validated Kalshi books ─► net execution value ─► risk checks ─► limit buy at the ask
   ─► exit at the bid: stop loss, timeout, convergence, break-even, or edge gone
```

An entry needs a net edge of at least `MIN_EDGE_THRESHOLD` after the spread and both Kalshi fees, a spread within `MAX_BID_ASK_SPREAD`, and a positive modeled execution value. Positions are scalped, not held to settlement. The model's probabilities are assumptions, not calibrated forecasts: validate them against real fills. See [STRATEGY.md](docs/STRATEGY.md) and [EXECUTION_VALUE.md](docs/EXECUTION_VALUE.md).

**Safety highlights**

- Odds are validated, and books whose implied probabilities don't sum to a plausible range are rejected.
- Entries need a current Pinnodds REST or Betfair price ([SIGNAL_VERIFICATION.md](docs/SIGNAL_VERIFICATION.md)) and a reviewed payout-rule record ([CONTRACT_RULES.md](docs/CONTRACT_RULES.md)).
- Quarter-Kelly sizing against the Kalshi account's equity, capped by cash, book depth and per-market, event, total and daily-loss limits.
- Exits have their own queue; every fill is committed to a transactional SQLite ledger and reconciled with Kalshi.
- Kill switches, circuit breakers, an optional dedicated subaccount and order group, and an exit-only safe shutdown ([RELIABILITY.md](docs/RELIABILITY.md)).

## What you need

<!-- Affiliate tracking: add your referral code to the Pinnodds and betfair-odds links below as
     ?ref=<8-char-code> (shown in each provider's dashboard). Keep them on the home page: the code
     only counts when the visitor lands with ?ref= and signs up in the same browser session. -->
| Service | Required | What the bot uses it for | Plans |
| --- | --- | --- | --- |
| [Pinnodds](https://pinnodds.com/) | Yes | The live Pinnacle odds-drop stream (SSE) the bot trades from, plus REST price checks | Stream ($99/mo), Pro + SSE ($149/mo) or Scale ($229/mo). Trial and Pro have no stream |
| [SportsMeld](https://sportsmeld.arbitragex.pro/) | Yes | Matches each Pinnacle game to its Kalshi market | Free 30-day trial, then paid |
| [Kalshi](https://kalshi.com/) | Yes | The exchange: an API key ID and its RSA or Ed25519 private key | Funds are needed only for live trading |
| [betfair-odds.com](https://betfair-odds.com/) | Optional | Cross-checks Pinnacle's price against Betfair before an entry (`BETFAIR_ODDS_VERIFICATION_MODE`) | Free trial (100 requests/day), Pro from $99/30 days |

Pro + SSE or Scale is recommended for live trading: Stream allows only 100 REST requests a day, so the bot skips its per-entry REST price checks on it. Save each key under **Setup → Connections**, or in `.env` for the command line.

> **Affiliate disclosure:** the Pinnodds and betfair-odds.com links may be affiliate links; the maintainer may earn a commission at no extra cost to you.

## Web dashboard

A local React dashboard runs and supervises the bot. Opening or closing it never starts or stops trading.

| Process | Port | Role |
| --- | --- | --- |
| Dashboard (`python -m src.dashboard`) | 8080 | UI and API; reads the ledger read-only; stores settings and credentials |
| Supervisor (`python -m src.dashboard.supervisor`) | 9091 | Starts the engine; keeps command and audit history |
| Engine control plane (`main.py`) | 9090 | Health, status, pause/resume and kill |

Everything binds to `127.0.0.1` for a single local operator.

### Quick start (Windows)

```powershell
.\scripts\install-local.ps1        # once: Python 3.13 virtual environment and pinned dependencies
npm run build --prefix dashboard    #   the release ZIP already contains the built UI
.\scripts\start-local.ps1          # first run: create the admin login; then starts the supervisor and dashboard
```

Open http://127.0.0.1:8080 and sign in. Run Python from `.venv` (`.\.venv\Scripts\python.exe`); the system Python lacks the dependencies.

### Signing in

- One admin account. The first `start-local.ps1` asks for a username and a password (12+ characters); only a scrypt hash is stored, in the OS credential store.
- You stay signed in until you sign out. A live start, an emergency exit and saving or removing a credential ask for the password again.
- **Change password** is in the sidebar. Forgot it? Run `.\.venv\Scripts\python.exe -m src.dashboard.admin reset`.
- On a VPS, set the account from your machine with `python scripts/vps.py set-admin …` ([VPS.md](docs/VPS.md)).

### What you can do

| Section | Purpose |
| --- | --- |
| **Home** | P&L, equity and bankroll; start in paper trading (`shadow`) or live, pause, resume, safe shutdown, emergency exit; the live latency gate; pipeline health; equity curve; open positions with **Exit**. |
| **Trades** | Positions, **Live edge** (every market evaluated in the last hour, priced against the current Kalshi book), orders, fill history and signal timelines. |
| **Analytics** | Realized P&L, P&L by price age and sport, markouts, opportunity funnel, skipped entries, CSV export; incidents. |
| **Setup** | Settings, connections (stored in the OS keychain; tests never place orders), alerts and their rules, esports match review, activity log, and VPS deployment (after ticking **I use a VPS**). |

**Things to know**

- Saved settings and credentials apply on the next engine start, which begins with entries paused; **Resume** once feeds, books and reconciliation are ready.
- **Pause** stops new entries; exits and reconciliation keep running.
- **Safe shutdown** resolves orders and positions before stopping. **Emergency exit** sells at available bids; it cannot guarantee fills.
- Engine crash output is in `data/engine-stderr.log`; the supervisor's in `data/supervisor.log`.

More in [dashboard/README.md](dashboard/README.md) and [dashboard/OPERATIONS.md](dashboard/OPERATIONS.md).

## One-click hosting

Run the bot on a server near Kalshi and use the dashboard over HTTPS. Every install runs [deploy/docker-compose.yml](deploy/docker-compose.yml): the app (`ghcr.io/adi99/latencyscalp/vps:stable`) behind a [Caddy](https://caddyserver.com/) proxy on ports 80 and 443 with a free certificate. Without your own domain the address is `https://<server-ip-with-dashes>.sslip.io`. The trading engine starts only when you start it from **Home**, paused, in paper trading.

<!-- Affiliate tracking: replace the four links below with your affiliate links once approved
     (keep Hostinger's compose_url parameter). Keep the affiliate disclosure. -->
[![Deploy on Hostinger](https://img.shields.io/badge/Deploy%20on-Hostinger-673DE6?style=for-the-badge)](https://www.hostinger.com/docker-hosting?compose_url=https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/docker-compose.yml)
[![Deploy on Vultr (Chicago)](https://img.shields.io/badge/Deploy%20on-Vultr%20Chicago-007BFC?style=for-the-badge)](https://www.vultr.com/)
[![Deploy on Liquid Web (Michigan)](https://img.shields.io/badge/Deploy%20on-Liquid%20Web%20Michigan-0B5FFF?style=for-the-badge)](https://www.liquidweb.com/vps-hosting/)
[![Deploy on hosting.com](https://img.shields.io/badge/Deploy%20on-hosting.com-E4002B?style=for-the-badge)](https://hosting.com/)

| | Hostinger | Vultr | Liquid Web | hosting.com |
| --- | --- | --- | --- | --- |
| Best for | Easiest start, paper trading | Low latency, live trading | Low latency, live trading | Paper trading |
| Location | Boston | **Chicago** | **Lansing, Michigan** | Ashburn, VA or Buffalo, NY |
| Install | The button preloads the compose file | Startup script [deploy/vultr/startup.sh](deploy/vultr/startup.sh) | [Install command](#the-install-command) | [Install command](#the-install-command) |
| Address and setup code | Docker Manager → latencyscalp → Logs | Server → **View Console** | Printed by the install | Printed by the install |

Kalshi's server location is unpublished (likely AWS us-east-2 or Chicago). Use at least 2 vCPU and 4 GB RAM, and compare measured latency under **Analytics → Advanced**.

- **Hostinger:** click the button, choose **Boston**, then read the address and setup code in the `app` container's logs.
- **Vultr:** add [deploy/vultr/startup.sh](deploy/vultr/startup.sh) as a *Boot* startup script, deploy Ubuntu 24.04 in **Chicago** with it, and open **View Console** after about five minutes.
- **Liquid Web:** buy a self-managed Cloud VPS in **Lansing** with Ubuntu 24.04 (or AlmaLinux 9) and no control panel, then run the install command as root.
- **hosting.com:** buy a Self Managed Linux VPS in **Ashburn** or **Buffalo** with Ubuntu 24.04 and no cPanel, then run the install command as root.

### The install command

For any plain x86_64 VPS with Ubuntu 22.04/24.04, Debian 12 or AlmaLinux/Rocky 9:

```sh
curl -fsSL https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/install.sh | sudo bash
```

It installs Docker, opens ports 80 and 443, writes `/opt/latencyscalp`, starts the app and prints the address and setup code (log: `/var/log/latencyscalp-install.log`). Re-running is safe. For your own domain, point its DNS `A` record at the server and add `PUBLIC_HOSTNAME=bot.example.com` after `sudo`. If the address does not open, check that the provider's network firewall (some have one outside the server) allows TCP 80 and 443.

### First visit

1. Open the address, enter the setup code (it works once), and create the admin login.
2. **Setup → Connections**: save and test your Pinnodds (with SSE), SportsMeld and Kalshi keys.
3. **Home**: start paper trading; it starts paused. Resume once feeds, books and reconciliation are ready.

### Security, updates and backups

- The dashboard is public, protected by your password: use a long, unique one. Only ports 80 and 443 are published.
- Keys are stored unencrypted on the server's disk (mode 0600). Protect the hosting account with two-factor authentication.
- **Update** after a *Safe shutdown*: Hostinger → **Redeploy**; elsewhere `cd /opt/latencyscalp && docker compose pull && docker compose up -d`.
- **Back up** the `app-data` volume: `docker run --rm -v latencyscalp_app-data:/data -v "$PWD":/backup alpine tar czf /backup/latencyscalp-data.tgz -C /data .`
- **Reset the password**: `cd /opt/latencyscalp && docker compose exec app python -m src.dashboard.admin reset`. On Hostinger, run `python -m src.dashboard.admin reset` in Docker Manager's terminal for the `app` container.

**Maintainers:** run the **VPS approved release** workflow on `main` to publish the image and move `:stable`, keep the GHCR package public, and replace the four links with affiliate links when approved. Add your Pinnodds and betfair-odds.com referral codes to the links under [What you need](#what-you-need).

> **Affiliate disclosure:** the hosting links above may be affiliate links. If you sign up through them, the maintainer may earn a commission at no extra cost to you. The choice of providers is based on location, one-click installation and price.

## Self-managed VPS (advanced)

The dashboard's **Setup → Deployment** page (or `scripts/vps.py`) installs an approved release on your own Ubuntu 24.04 VPS over SSH, with verified host keys, credential transfer, backups, updates and rollback. The engine stays stopped after install. Steps in [docs/VPS.md](docs/VPS.md).

## Running from the command line

Requirements: Python 3.13+, a Pinnodds key with SSE, a SportsMeld key, and a Kalshi API key ID with its RSA or Ed25519 private key.

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate    macOS/Linux: source .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env                # PowerShell: Copy-Item .env.example .env
```

`.env.example` holds only what the bot cannot run without:

```env
KALSHI_PROD_API_KEY_ID=your-key-id
KALSHI_PROD_PRIVATE_KEY=./kalshi-private-key.pem
PINNODDS_API_KEY=your-pinnodds-key
SPORTSMELD_API_KEY=your-sportsmeld-key
OPERATING_MODE=shadow
```

Everything else has a built-in default in `config.py`. To change a setting, add its line from [CONFIGURATION.md](docs/CONFIGURATION.md) to `.env`, or save it in **Setup → Settings**. For live trading, store credentials in the dashboard or with `SECRET_PROVIDER=keyring` or `file`: live mode rejects keys read from `.env`.

```bash
python config.py   # validate configuration
python main.py     # run; logs go to logs/bot.log
```

| `OPERATING_MODE` | Behavior |
| --- | --- |
| `shadow` | Live feeds and full strategy against a paper exchange, with its own ledger. Nothing is sent to an exchange ([details](docs/STRATEGY.md#shadow-paper-trading)) |
| `live` | Real money on Kalshi |
| `replay` | Replays a captured session |

Practise in `shadow`, then go `live`. A live start without a measured latency baseline runs at 1% allocation (`tiny_production`) to collect one ([LATENCY.md](docs/LATENCY.md#dashboard-baseline-workflow)). Stop with Ctrl+C and let shutdown finish: it stays exit-only until positions and uncertain orders are resolved. Docker: `docker compose up --build`.

### Key settings

| Variable | Default | Purpose |
| --- | ---: | --- |
| `MIN_EDGE_THRESHOLD` | `0.05` | Minimum net edge per contract after spread and fees |
| `MAX_BID_ASK_SPREAD` | `0.03` | Widest spread accepted for entries |
| `KELLY_FRACTION` | `0.25` | Fraction of full Kelly staked (fixed in `config.py`) |
| `MAX_TOTAL_EXPOSURE` | `1000` | Shadow mode's paper starting balance; live uses the account's equity |
| `MAX_DAILY_LOSS` | `500` | Stop new entries after this UTC-day loss |
| `MAX_HOLD_TIME_SECONDS` | `60` | Sell after this long |
| `MAX_LOSS_CENTS` | `5` | Stop-loss distance per contract |
| `BETFAIR_ODDS_VERIFICATION_MODE` | `observe` with a key | `off`, `observe` or `enforce` Betfair cross-checks |
| `SPORTS_TO_MONITOR` | all eight | Soccer, tennis, basketball, ice hockey, American football, baseball, rugby, volleyball; add `esports` for CS2, Dota 2, LoL and Valorant |

## Project layout

| Area | Location |
| --- | --- |
| Orchestration and configuration | `main.py`, `config.py` |
| Kalshi REST, WebSocket and auth | `src/kalshi/` |
| Pinnodds feed and Betfair verification | `src/pinnacle/`, `src/betfair_odds/` |
| Market matching and odds normalization | `src/matching/` |
| Strategy, execution, positions and exits | `src/strategy/` |
| Guards, fees, kill switches and logging | `src/utils/` |
| Ledger and replay | `src/storage/`, `src/replay/` |
| Operator scripts | `scripts/` |
| Dashboard backend and frontend | `src/dashboard/`, `dashboard/src/` |

## Testing

```bash
python -m pytest
```

CI runs the suite on every push and pull request to `main` and requires 80% coverage of `config.py` and `main.py` and 66% overall ([TESTING.md](docs/TESTING.md)).

## Documentation

| Document | Contents |
| --- | --- |
| [STRATEGY.md](docs/STRATEGY.md) | Edge and fees, matching, entry and exit rules, paper trading |
| [SIGNAL_VERIFICATION.md](docs/SIGNAL_VERIFICATION.md) | Pinnodds REST and Betfair cross-checks |
| [CONTRACT_RULES.md](docs/CONTRACT_RULES.md) | Payout-rule reviews required for entries |
| [EXECUTION_VALUE.md](docs/EXECUTION_VALUE.md) | Execution model and evidence |
| [LATENCY.md](docs/LATENCY.md) | Latency measurement and the live latency gate |
| [RELIABILITY.md](docs/RELIABILITY.md) | Ledger, reconciliation, control plane, shutdown, kill switches |
| [CONFIGURATION.md](docs/CONFIGURATION.md) | Settings reference |
| [VPS.md](docs/VPS.md) | Self-managed VPS install, updates and backups |
| [TESTING.md](docs/TESTING.md) | CI, coverage and checks |
| [TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md) | Common problems |
| [dashboard/README.md](dashboard/README.md), [dashboard/OPERATIONS.md](dashboard/OPERATIONS.md) | Dashboard setup, APIs and operations |
| [DEPLOYMENT.md](DEPLOYMENT.md) | Production deployment |

Documentation and example figures are not guarantees of profitability or future results.
