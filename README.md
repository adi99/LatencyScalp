# LatencyScalp

[![CI](https://github.com/adi99/LatencyScalp/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/adi99/LatencyScalp/actions/workflows/ci.yml)
[![coverage](coverage.svg)](https://app.codecov.io/gh/adi99/LatencyScalp)
[![Python](https://img.shields.io/badge/python-3.13+-blue.svg)](https://www.python.org/downloads/)

LatencyScalp is an asynchronous Python bot for in-play sports latency arbitrage on the Kalshi prediction market. When Pinnacle's odds move, Kalshi's order books often take a few seconds to catch up. The bot reads Pinnacle-derived moneyline alerts from the Pinnodds SSE feed and maps each game to its Kalshi markets. It buys YES contracts when the remaining edge survives the spread and fees, then sells into the bid once the market reprices.

It is built to fail conservatively: ambiguous matches, stale or thin order books, incoherent odds, markets near close and breached risk limits are rejected rather than guessed through. A local web dashboard runs and monitors it.

> [!CAUTION]
> This software can place real-money orders in `OPERATING_MODE=live`. Trading can lose money, and software safeguards cannot eliminate execution, liquidity, API, or market risk. Start in shadow mode, inspect the logs, and independently verify the strategy and configuration before enabling live trading.

## How it works

```text
Pinnodds alert ─► normalize, check book, remove vig ─► match to Kalshi (SportsMeld)
   ─► validated Kalshi books ─► net execution value ─► risk checks ─► limit buy at the ask
   ─► exit at the bid: stop loss, timeout, convergence, break-even, or edge gone
```

Positions are scalped, not intentionally held to settlement. The existing full-convergence edge and spread checks remain, with an additional execution-value gate that discounts expected price convergence for delay and charges both entry and exit fees:

```text
survival          = convergence_probability × exp(−decay_per_second × execution_horizon)
conditional_net   = probability-weighted net returns for convergence,
                    unchanged bid, reversal, and failed liquidation
                    − quantity × risk_buffer
expected_net      = fill_probability × conditional_net
```

Prices in this formula are dollars. Spread is already incorporated through the entry ask and modeled exit bid; it is not subtracted again. Admission requires the existing `MIN_EDGE_THRESHOLD` and spread checks, plus conditional net profit per share of at least `MIN_PROFIT_AFTER_FEES`. The execution-value estimate is checked at actual size and again before submission.

Queued opportunities rank by estimated net dollars at their actual sized quantity, after cash, exposure, edge, fee and liquidity checks, capped by executable ask depth and exit bid capacity. Capital, duplicate-prevention and portfolio limits still apply.

**The probability inputs are configurable assumptions, not calibrated forecasts.** Defaults assume 50% fill probability, 50% convergence probability, decay of 0.1 per second and a 0.5¢ per-share risk buffer. Validate these against actual fills and net exits before relying on the estimates. The strategy remains long-only: entries buy YES and exits sell YES. Maker entries are not enabled; the model charges taker fees even when an existing maker-exit policy is used.

The model also assumes a 25% reversal probability with a 5¢ bid drop and a 2%
failed-liquidation probability with loss of the premium, all conditional on a
fill. Each scenario charges its own fees. Observed completed-position net
returns can only lower the estimate. Production qualification requires complete,
profitable evidence after both fees; gross markouts alone
do not qualify. See [execution evidence](docs/EXECUTION_VALUE.md).

Fees use each market's parameters. For example, at Kalshi's standard taker rate of 0.07, buying 100 contracts at 50¢ and selling at 54¢ costs $3.49 in combined fees (each order rounded up to the cent), leaving $0.51 before execution shortfall, the risk buffer and operating costs. See [docs/EXECUTION_VALUE.md](docs/EXECUTION_VALUE.md) for the model and its limits, and [docs/STRATEGY.md](docs/STRATEGY.md) for entry and exit rules.

### Warmup and latency controls

Start the bot before monitored matches begin. A bounded background worker discovers live and prematch Pinnodds fixtures and queues SportsMeld mappings without publishing those REST prices as trading signals. Startup loads Kalshi market metadata, prepares connections and subscribes to indexed books. Only validated snapshots establish book readiness. Alerts arriving during startup can still encounter a cold mapping, and changed identities invalidate cached mappings on the alert path.

Discovery covers starts from four hours ago through the next 24 hours, with up to 5,000 identities and a 30-second deadline per pass. Pro + SSE and Scale repeat discovery every five minutes. Stream runs discovery once at startup, using up to two additional REST requests per monitored sport from the shared budget; it adds no scheduled polling or health checks. This targets first-opportunity latency, not a 500 ms saving on every trade.

- Pinnodds callbacks use bounded per-event scheduling: one active callback and one replaceable pending state after validation. Sequence-dependent Kalshi book deltas are not coalesced.
- Admission persists changed reservation/order records and the accepted decision atomically before submission, preserving durable intent and fencing.
- Up to two independent-market entry submissions can run concurrently, with per-market serialization and separate exit capacity. Ranking drains eligible candidates while capacity remains.
- Ordinary diagnostics use a bounded background logging queue with sampling and overflow counts; trading records remain in the durable ledger.

**Safety highlights**

- Odds are validated before use: prices are parsed as decimal, and books whose implied probabilities don't sum to a plausible range are rejected.
- Entries require a current Pinnodds REST or rule-compatible Betfair price; an alert or incident alone is insufficient ([docs/SIGNAL_VERIFICATION.md](docs/SIGNAL_VERIFICATION.md)).
- Source and Kalshi payout rules need a reviewed, expiring compatibility record. Unknown or changed rules block entry ([docs/CONTRACT_RULES.md](docs/CONTRACT_RULES.md)).
- Quarter-Kelly sizing (`KELLY_FRACTION`) against the Kalshi account's equity, read automatically; no order costs more than the account's cash (on the market's exchange shard), and sizes are then capped by book depth and by per-market, event, total and daily-loss limits.
- Exits have a separate order queue and reserved submission capacity; each position is checked independently. Exchange delays and rate limits can still delay execution.
- Kalshi orders use authoritative market `exchange_index` metadata, with shard-aware reservations, balances, order groups and write budgets. Fund the required shard before signals arrive; warmup does not transfer funds.
- Bounded REST deadlines and classified retries avoid prolonged blocking. Submission timeouts are treated as unknown execution status and reconciled using the original client order ID.
- Every fill is committed to a transactional SQLite ledger and continuously reconciled with Kalshi.
- Kill switches, circuit breakers, an optional dedicated Kalshi subaccount and order group, and an exit-only safe shutdown ([docs/RELIABILITY.md](docs/RELIABILITY.md)).

## Web dashboard

A local React dashboard runs and supervises the bot. It is a separate process: opening or closing it never starts or stops trading.

| Process | Port | Role |
| --- | --- | --- |
| Dashboard (`python -m src.dashboard`) | 8080 | UI and API; reads the ledger read-only; stores settings and credentials |
| Supervisor (`python -m src.dashboard.supervisor`) | 9091 | Starts the engine and keeps a durable command and audit history |
| Engine control plane (`main.py`) | 9090 | Health, status, pause/resume, position marks and kill |

Everything binds to `127.0.0.1` and is for a single local operator.

### Quick start (Windows)

```powershell
.\scripts\install-local.ps1        # once: Python 3.13 virtual environment and pinned dependencies
npm run build --prefix dashboard    #   the release ZIP already contains the built UI
.\scripts\start-local.ps1          # first run: create the admin login; then starts the supervisor and dashboard
```

Open http://127.0.0.1:8080 and sign in with the admin username and password.

### Signing in

Only one admin account can sign in. The first `.\scripts\start-local.ps1` asks, in that terminal, for a username and a password (at least 12 characters, typed twice, never shown). Only a scrypt hash of the password is stored, in the Windows Credential Manager (macOS Keychain or Secret Service elsewhere); the password itself is never saved, printed or logged. Creating the account at the terminal means whoever opens the page first cannot claim it.

- **Sign in** with that username and password. A wrong attempt is answered slowly and after 10 failures a minute the page asks you to wait, but the correct password always works, so nobody can lock you out by guessing.
- **Stays signed in** until you sign out, including across dashboard and computer restarts. The sign-in password, and re-entering it for risky actions, is what stops someone else who reaches this computer or VPS.
- **Password again for risky actions.** A live (real-money) start, an emergency exit, and saving or removing a credential each ask for the password again. One confirmation covers one action within 60 seconds.
- **Change password** in the sidebar. It needs the current password and signs every session out.
- **Forgot it?** At this computer run `.\.venv\Scripts\python.exe -m src.dashboard.admin reset` (or `status` to see the account name). Anyone at the terminal can already read the credential store, so local access is the recovery path; open sessions end within seconds.
- **On a VPS** create or reset the account from your own machine with `python scripts/vps.py set-admin …`; only the password hash travels over SSH ([docs/VPS.md](docs/VPS.md)).

To run the dashboard by itself, use the virtual environment's Python: `.\.venv\Scripts\python.exe -m src.dashboard`. Plain `python` works only after activating the environment (`.\.venv\Scripts\Activate.ps1`). Running it with the system Python fails with `ModuleNotFoundError: No module named 'aiohttp'` because the dependencies are installed only in `.venv`.

### What you can do

| Section | Purpose |
| --- | --- |
| **Home** | Today's P&L, account equity and bankroll; the engine controls: start in paper trading (the engine's `shadow` mode) or live (live asks for confirmation and names every real-money account; without a valid latency baseline it starts at the tiny stage to collect one), pause, resume, safe shutdown and emergency exit; the **Live latency gate**, with **Capture measured baseline** and **Capture from last recorded run**; recent exits, a **Pipeline health** row (rate, errors and latency for the Pinnodds stream, matching, Kalshi books and orders), an equity curve (live: Kalshi equity with deposits and withdrawals marked; paper: starting balance plus realized and unrealized P&L), and open positions with a confirmed **Exit** button. **Provider problems** and readiness checks appear only when something needs attention. Crash details from the last run are shown here. Updates live every 2 seconds. |
| **Trades** | **Positions**: contracts held, entry price, bid, target and lot age. **Live edge**: every market evaluated in the last hour, its latest Pinnacle fair value priced against the current Kalshi book with the bot's spread and fee model: gap, net edge, distance to the entry threshold, price and book age, and a status (entry, near, far, spread too wide, stale price, no quote); read-only. **Orders**: every recorded order with limit, size, fees, status and mode. **History**: one row per executed sell fill, including partial exits and positions booked at resolution, with realized P&L. **Signals**: a recorded signal from alert to fills and exits, with a timeline of Pinnacle's move, the bot's stages and Kalshi's bid/ask on one axis. Orders and history are searchable; **Remove selected** / **Remove all** hide records from the list only (they stay in the ledger, P&L, Analytics and loss limits), and **Show hidden** restores them. |
| **Analytics** | **Performance**: charts of cumulative and daily realized P&L, P&L by Pinnacle price age and by sport, markouts after entry fills (the Kalshi mid's move at 100 ms, 1 s, 5 s and 30 s, by price age and sport), an opportunity funnel (how many evaluations survive each check, with reasons and near misses), and skipped entries by reason, each with its table, plus CSV export, with execution timing, competition and verification under **Advanced**. **Incidents**: problems, their effect and recovery. |
| **Setup** | **Settings**: sports, minimum edge, limits, daily loss, hold time, stop loss and verification modes; only changed values are saved and each can be reset to `.env`. **Connections**: save and test Pinnodds, SportsMeld, Betfair and Kalshi credentials, and Telegram or ntfy for alerts (stored in the OS keychain, never sent back to the browser; tests never place orders, alert tests send a test message). **Alerts**: every alert with its severity and what to do, and per-alert rules (send or mute, at once or only after it lasts a few minutes). **Match review**: esports games that could not be matched, next to the Kalshi games they were compared with; pair the team names to save an alias, which the engine applies within seconds. **Activity log**: command and audit history, which can be cleared after re-entering the password (queued or running commands are kept). **Deployment** (shown after ticking **I use a VPS**): install, update, back up or roll back a VPS over SSH. |

**Things to know**

- Saved settings and credentials apply on the next engine start. The engine then starts with entries paused and needs an explicit **Resume** once feeds, books and reconciliation are ready.
- **Pause** stops new entries; exits and reconciliation keep running.
- **Safe shutdown** resolves open orders and positions before stopping. **Emergency exit** sells at available bids first; it cannot guarantee fills.
- If the engine crashes on startup, Home shows the end of `data/engine-stderr.log`. The supervisor's own output is in `data/supervisor.log`.

See [dashboard/README.md](dashboard/README.md) for setup, accounting rules and APIs, and [dashboard/OPERATIONS.md](dashboard/OPERATIONS.md) for the release package, command guarantees and backups.

## One-click hosting

Run the bot on a rented server near Kalshi and use the dashboard from any browser over HTTPS. Every install runs the same [deploy/docker-compose.yml](deploy/docker-compose.yml):

- **app**: the dashboard and supervisor from the published image `ghcr.io/adi99/latencyscalp/vps:stable`. The trading engine starts only when you start it from **Home**, paused, in paper trading (`shadow`).
- **proxy**: [Caddy](https://caddyserver.com/), the only thing listening publicly (ports 80 and 443). It gets a free HTTPS certificate and redirects HTTP to HTTPS.

Without your own domain the address is `https://<server-ip-with-dashes>.sslip.io`, e.g. `https://203-0-113-7.sslip.io`. [sslip.io](https://sslip.io) is a free DNS service that answers with the IP written in the name, which lets the proxy get a certificate for a bare server.

<!-- Affiliate tracking: replace the four links below with your affiliate links once approved
     (keep Hostinger's compose_url parameter). Liquid Web's program runs on Impact; hosting.com's links
     are created in its Hosting Panel under Profile → Affiliate Program. Keep the affiliate disclosure. -->
[![Deploy on Hostinger](https://img.shields.io/badge/Deploy%20on-Hostinger-673DE6?style=for-the-badge)](https://www.hostinger.com/docker-hosting?compose_url=https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/docker-compose.yml)
[![Deploy on Vultr (Chicago)](https://img.shields.io/badge/Deploy%20on-Vultr%20Chicago-007BFC?style=for-the-badge)](https://www.vultr.com/)
[![Deploy on Liquid Web (Michigan)](https://img.shields.io/badge/Deploy%20on-Liquid%20Web%20Michigan-0B5FFF?style=for-the-badge)](https://www.liquidweb.com/vps-hosting/)
[![Deploy on hosting.com](https://img.shields.io/badge/Deploy%20on-hosting.com-E4002B?style=for-the-badge)](https://hosting.com/)

| | Hostinger | Vultr | Liquid Web | hosting.com |
| --- | --- | --- | --- | --- |
| Best for | Easiest start, paper trading | Low latency, live trading | Low latency, live trading | Paper trading |
| Location | Boston (farther from Kalshi) | **Chicago** | **Lansing, Michigan** | Ashburn, VA or Buffalo, NY |
| Install | The button opens Hostinger's Docker VPS with this bot preloaded | A startup script runs on first boot | Paste one command after buying the server | Paste one command after buying the server |
| Find your address and setup code | Docker Manager → latencyscalp → Logs | Your server → **View Console** | Printed by the install | Printed by the install |
| Guide | [Hostinger](#hostinger) | [Vultr](#vultr-chicago) | [Liquid Web](#liquid-web-lansing-michigan) | [hosting.com](#hostingcom) |

Kalshi does not publish where its servers are; independent measurements suggest AWS us-east-2 (Ohio) or Chicago, so the locations above are estimates. After a few hours of paper trading, **Analytics → Advanced** shows the measured latency to Kalshi from your server; compare locations with those numbers. Use a plan with at least 2 vCPU and 4 GB RAM, and size up if you monitor many sports.

### Hostinger

1. Click **Deploy on Hostinger** above. It opens Hostinger's Docker VPS page with this project's compose file preloaded.
2. Choose a plan and the **Boston** location, and complete the purchase.
3. When the deployment finishes, open **hPanel → VPS → Docker Manager → latencyscalp → Logs** (the `app` container). You will see:

   ```
   LatencyScalp dashboard: https://203-0-113-7.sslip.io
   Setup code (create your admin login with it): ABCD-EFGH-JKLM-NPQR
   ```

4. Open that address (the certificate can take a minute on first start) and continue with [First visit](#first-visit).

To use your own domain, point its DNS `A` record at the server, set `PUBLIC_HOSTNAME` to it in the project's environment variables in Docker Manager, and redeploy.

### Vultr (Chicago)

1. Click **Deploy on Vultr** above and sign in or create an account.
2. **Orchestration → Scripts → Add Startup Script**, type *Boot*, and paste the contents of [deploy/vultr/startup.sh](deploy/vultr/startup.sh). Save it as `latencyscalp`.
3. **Deploy → Cloud Compute**: location **Chicago**, image **Ubuntu 24.04 x64**, a plan with at least 2 vCPU / 4 GB, and under *Server Settings* choose the `latencyscalp` startup script. Deploy.
4. After about five minutes, open the server and click **View Console**. The sign-in screen shows the dashboard address and setup code. The install log is in `/var/log/latencyscalp-install.log` if anything goes wrong.
5. Open that address and continue with [First visit](#first-visit).

The startup script hands over to the same [installer](#the-install-command) the other providers use.

### Liquid Web (Lansing, Michigan)

1. Click **Deploy on Liquid Web** above and choose **Cloud VPS**.
2. Choose **Self-managed**, location **Lansing**, at least 2 vCPU / 4 GB, Linux (Ubuntu 24.04 if offered, otherwise AlmaLinux 9) and **no control panel** (cPanel, Plesk and InterWorx use ports 80 and 443). Add your SSH key or set a root password, and complete the purchase.
3. When the server is ready, connect as root (`ssh root@SERVER-IP`) and run [the install command](#the-install-command).

### hosting.com

1. Click **Deploy on hosting.com** above and choose **VPS → Self Managed Linux** (a 4 GB plan or larger).
2. Choose location **Ashburn, VA** or **Buffalo, NY**, operating system **Ubuntu 24.04 LTS**, and **No cPanel**. Complete the purchase.
3. When the server is ready, open its browser console in the Hosting Panel (or connect with SSH as root) and run [the install command](#the-install-command).

### The install command

Liquid Web and hosting.com cannot run an install script when the server is created, so you paste one command. It works on any plain x86_64 VPS with Ubuntu 22.04/24.04, Debian 12 or AlmaLinux/Rocky 9:

```sh
curl -fsSL https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/install.sh | sudo bash
```

Read [the installer](deploy/install.sh) first if you prefer. It takes a few minutes: it installs Docker from Docker's own repository, opens ports 80 and 443 in `ufw` or `firewalld`, puts the compose file and a private `.env` (setup code and hostname) in `/opt/latencyscalp`, starts the app, and ends by printing the dashboard address and setup code. The same lines appear on the server console and after every SSH login; the full log is in `/var/log/latencyscalp-install.log`. Running it again is safe: it keeps the existing code, hostname and data.

To use your own domain from the start, point its DNS `A` record at the server and run `curl -fsSL https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/install.sh | sudo PUBLIC_HOSTNAME=bot.example.com bash` instead. If the address does not open, check that the provider's network firewall (some providers have one outside the server) allows TCP 80 and 443.

### First visit

1. Open the dashboard address. A fresh install shows **Create your admin login**.
2. Enter the setup code, a username and a password of at least 12 characters. The code works once: after the account exists it is deleted and the form is gone.
3. **Setup → Connections**: save and test your Pinnodds (plan with SSE), SportsMeld and Kalshi keys. They are stored on the server's disk, readable only by the app.
4. **Home**: start the engine in paper trading. It starts paused; resume once feeds, books and reconciliation are ready. The trading engine never starts by itself.
5. Optional: **Setup → Connections** → Telegram or ntfy, and **Setup → Alerts**, so problems reach your phone.

Only switch to live trading after reading the warnings above and checking paper results.

### Security

- The dashboard is public on the internet, protected by your admin password. Use a long, unique password. Wrong passwords are answered slowly and rate-limited; risky actions (live start, emergency exit, saving keys, changing alerts or aliases) ask for it again.
- Until the admin account exists, only someone with the setup code can create it. The code is shown only where the server's owner can see it (container logs, server console, install output). Create the account right after installing.
- Exchange keys are files on the server's disk (mode 0600 inside the app's data volume), not encrypted. Anyone with root on the server, or your hosting account, can read them. Use a strong hosting-account password with two-factor authentication, and consider a dedicated Kalshi subaccount.
- Only ports 80 and 443 are published. The supervisor (9091) and the engine's control plane (9090) are reachable only inside the app container.

### Updating, backups and password reset

The installs follow the `stable` image tag, which moves only when a release passes the **VPS approved release** workflow. Stop trading safely first: on **Home**, use *Safe shutdown* and wait until positions and orders are resolved.

- Hostinger: Docker Manager → latencyscalp → **Redeploy** (pulls the newest image).
- Vultr, Liquid Web, hosting.com and other installs: as root, `cd /opt/latencyscalp && docker compose pull && docker compose up -d`.

Data, settings and keys live in the `app-data` Docker volume and survive updates. Back it up before major updates: `docker run --rm -v latencyscalp_app-data:/data -v "$PWD":/backup alpine tar czf /backup/latencyscalp-data.tgz -C /data .`

Forgot the password? Open a shell on the server as root (Hostinger's browser terminal for the app container, the Vultr console, or SSH) and run `cd /opt/latencyscalp && docker compose exec app python -m src.dashboard.admin reset`.

### For maintainers: publishing the installs

1. Make the repository public and scan its full git history for secrets first (for example with [gitleaks](https://github.com/gitleaks/gitleaks)).
2. Run the **VPS approved release** workflow on `main`. It publishes `ghcr.io/adi99/latencyscalp/vps:<commit>` and moves `:stable`. Make the GHCR package **public** (package settings → visibility) so servers can pull it without a login.
3. Replace the four links above with your affiliate links once each program approves you (keep Hostinger's `compose_url` parameter), and keep the disclosure below.
4. Optional: apply as a [Vultr Marketplace vendor](https://docs.vultr.com/vultr-marketplace) and package `deploy/vultr/startup.sh` as an imageless app, so the Vultr button opens a ready-made app instead of asking users to add the startup script.

> **Affiliate disclosure:** the hosting links above may be affiliate links. If you sign up through them, the maintainer may earn a commission at no extra cost to you. The choice of providers is based on location, one-click installation and price.

## Self-managed VPS installation (advanced)

The dashboard's **Deployment** page installs LatencyScalp on an existing VPS over SSH. After the initial server, SSH and release setup, review and confirm the installation in the dashboard. Creating the VPS, setting its dashboard password and opening the SSH tunnel are separate steps.

### Prepare once

- **VPS:** Ubuntu 24.04 on x86_64, with systemd, Python 3, SSH and at least 5 GiB free disk. Use root or a user with passwordless sudo. The installer installs Docker if absent; an existing Docker installation must provide `docker compose`.
- **Local dashboard:** Complete the [Windows quick start](#quick-start-windows) above and install the OpenSSH client, including `ssh-keygen`. SSH authentication must work without a password prompt.
- **SSH trust:** Verify the server's host-key fingerprint through the provider console or another trusted channel, then add the verified key to `known_hosts`. Have absolute paths to your private key and `known_hosts` on the machine running the local dashboard.
- **Approved release:** Run the **VPS approved release** workflow on committed `main`, download its verified `releases.json`, inspect the source commit and image digest, and place it at `data/releases.json` on the local dashboard host. Alternatively, set `VPS_RELEASE_CATALOG` to its absolute path. The release selector stays empty until a manifest is installed. The image must be publicly pullable, or Docker on the VPS must already have a registry pull credential. See the [release setup instructions](docs/VPS.md#8-approved-release-pipeline).
- **Connections:** Optionally save provider and Kalshi credentials in the local **Setup → Connections** page for transfer during installation. Credentials present only in `.env` are not automatically exported. You can also enter them directly in the VPS dashboard afterwards.

### Install from the dashboard

1. Open **Setup → Deployment** (tick **I use a VPS** first) and enter the server hostname or IPv4 address, SSH user, private-key path and `known_hosts` path.
2. Select **Check server prerequisites**, click **Review check**, review the fingerprint, tick confirmation and run the check. Installation requires a successful check for the same target and trust file within the last 30 minutes.
3. Select **Install**, choose an approved release, and select any saved connections to transfer. Saved strategy overrides are copied too.
4. Click **Review install**, verify the destination and credential selection, tick confirmation, then click **Confirm and run install**. Re-enter your local dashboard password when prompted.
5. Follow **Deployment history** until completion. The installer pulls the approved image, prepares the databases and configuration, starts the dashboard and supervisor, and checks their availability. **The trading engine remains stopped; the initial mode is Shadow.**

### Sign in to the VPS dashboard

From the repository directory on your own computer, create the VPS admin account and open the tunnel. In PowerShell, replace the example server and paths:

```powershell
$sshArgs = @(
    '--host', 'YOUR_VPS_HOST',
    '--user', 'ubuntu',
    '--identity', 'C:\Users\YOUR_USER\.ssh\vps_key',
    '--known-hosts', 'C:\Users\YOUR_USER\.ssh\known_hosts'
)
.\.venv\Scripts\python.exe scripts/vps.py set-admin @sshArgs
.\.venv\Scripts\python.exe scripts/vps.py tunnel @sshArgs
```

`set-admin` prompts locally for a username and a password of at least 12 characters; only the password hash is transferred. Your local dashboard account is not copied. Keep the tunnel terminal open and visit [http://127.0.0.1:18080](http://127.0.0.1:18080), then sign in with the VPS account. The application ports remain bound to loopback on the VPS.

Test the saved connections, then use **Home** to start Shadow with entries paused. Inspect feeds, books and reconciliation before explicitly resuming. Stop any desktop engine using the same exchange accounts before starting the VPS engine: separate local ledgers do not coordinate across machines. Live trading requires its own confirmation and readiness checks.

The Deployment page also supports updates, backups and compatible rollback. Maintenance never automatically resumes trading. Closing the page does not cancel a remote job; after an interruption or an **unconfirmed** result, use **Check remote status / recover uncertain result** before retrying. Status can reconcile interrupted updates and clear abandoned maintenance markers when safe. See [docs/VPS.md](docs/VPS.md) for recovery, credential handling, backups and the CLI equivalents.

## Running from the command line

Requirements: Python 3.13+, a Pinnodds API key with SSE access, a SportsMeld key on an active plan, and a Kalshi API key ID with its RSA or Ed25519 private key.

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate    macOS/Linux: source .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env                # PowerShell: Copy-Item .env.example .env
```

`.env.example` is a short template with only the settings you are expected to choose, in four commented sections:

| Section | Settings |
| --- | --- |
| Credentials | `SECRET_PROVIDER`, `KALSHI_PROD_API_KEY_ID`, `KALSHI_PROD_PRIVATE_KEY`, `PINNODDS_API_KEY`, `SPORTSMELD_API_KEY`, `BETFAIR_ODDS_API_KEY` |
| What the bot does | `OPERATING_MODE`, `SPORTS_TO_MONITOR`, `PINNODDS_PLAN`, `SPORTSMELD_PLAN` |
| Money and risk | `MIN_EDGE_THRESHOLD`, `KELLY_FRACTION`, `MAX_DAILY_LOSS`, `MAX_CORRELATED_EXPOSURE` |
| Betfair cross-check | `BETFAIR_ODDS_VERIFICATION_MODE`, `BETFAIR_ODDS_MIN_EDGE` |

Fill in the credentials and leave anything else unset: every setting the file omits uses its built-in default, and a line that only repeats a default does nothing. Add a setting from [docs/CONFIGURATION.md](docs/CONFIGURATION.md) or `config.py` only when you mean to change it. The smallest working `.env` for shadow mode is:

```env
KALSHI_PROD_API_KEY_ID=your-key-id
KALSHI_PROD_PRIVATE_KEY=./kalshi-private-key.pem
PINNODDS_API_KEY=your-pinnodds-key
SPORTSMELD_API_KEY=your-sportsmeld-key
OPERATING_MODE=shadow
```

For live trading, store credentials in the dashboard's Connections tab or with `SECRET_PROVIDER=keyring` or `file`, not in `.env`: live mode rejects `SECRET_PROVIDER=environment`.

```bash
python config.py   # validate configuration
python main.py     # run; logs go to logs/bot.log
```

`OPERATING_MODE` is the only execution switch:

| Mode | Behavior |
| --- | --- |
| `shadow` | Live feeds and full strategy against a paper exchange: orders fill against live books after a simulated round trip, positions are held and exited, and P&L goes to a separate shadow ledger. Nothing is sent to an exchange ([details](docs/STRATEGY.md#shadow-paper-trading)) |
| `live` | Real money on Kalshi; requires the control plane and risk validations |
| `replay` | Replays a captured session deterministically |

Practise in `shadow`, then go `live`. A live start from the dashboard without a valid measured latency baseline runs at the `tiny_production` stage (`PRODUCTION_ALLOCATION_FRACTION`, 1% by default) so it can collect one; full production needs the baseline ([docs/LATENCY.md](docs/LATENCY.md#dashboard-baseline-workflow)).

Stop with Ctrl+C. Shutdown stays in exit-only mode until positions and uncertain orders are resolved, so don't force-kill it. Docker: `docker compose up --build`.

### Key settings

| Variable | Default | Purpose |
| --- | ---: | --- |
| `MIN_EDGE_THRESHOLD` | `0.05` | Existing full-convergence net-edge floor; the execution-value gate must also pass |
| `MIN_PROFIT_AFTER_FEES` | `0.01` | Minimum modeled conditional net profit per share after both fees and the execution-risk buffer |
| `KALSHI_EXECUTION_FILL_PROBABILITY` | `0.5` | Fill assumption; falls back to `EXECUTION_FILL_PROBABILITY` when unset |
| `EXECUTION_CONVERGENCE_PROBABILITY` | `0.5` | Assumed convergence probability before delay decay |
| `EXECUTION_DECAY_PER_SECOND` | `0.1` | Exponential decay of convergence over the execution horizon |
| `EXECUTION_RISK_BUFFER_CENTS` | `0.5` | Additional per-share execution-risk allowance in cents |
| `EXECUTION_REQUEST_TAIL_SECONDS` | `1.0` | Kalshi request-tail allowance in seconds |
| `ENTRY_SUBMISSION_CONCURRENCY` | `2` | Concurrent independent-market entry workers; supports 1 or 2 |
| `MAX_BID_ASK_SPREAD` | `0.03` | Widest spread accepted for entries |
| `KELLY_FRACTION` | `0.25` | Fraction of full Kelly staked. The bankroll is the Kalshi account's equity, read automatically |
| `MAX_TOTAL_EXPOSURE` | `1000` | Shadow mode's paper starting balance (paper equity adds realized shadow P&L); live uses the measured equity |
| `MAX_DAILY_LOSS` | `500` | Stop new entries after this UTC-day loss |
| `MAX_HOLD_TIME_SECONDS` | `60` | Sell after this long |
| `MAX_LOSS_CENTS` | `5` | Stop-loss distance per contract |
| `MAKER_EXITS_ENABLED` | `false` | Rest a post-only sell at the ask for convergence and break-even exits before falling back to the bid |
| `MAX_PINNACLE_OVERROUND` | `1.10` | Reject Pinnacle books whose implied probabilities sum higher |
| `BETFAIR_ODDS_VERIFICATION_MODE` | `observe` with a key | `off`, `observe` or `enforce` Betfair cross-checks |
| `SPORTS_TO_MONITOR` | all eight | Soccer, tennis, basketball, ice hockey, American football, baseball, rugby, volleyball; add `esports` for CS2, Dota 2, League of Legends and Valorant ([docs/STRATEGY.md](docs/STRATEGY.md#esports)) |

[docs/CONFIGURATION.md](docs/CONFIGURATION.md) lists the important settings and `config.py` has the complete list and validation rules. `.env.example` is a short template: anything it leaves out uses the built-in default.

## Execution measurements and hosting comparisons

Runtime reports expose p50/p95/p99 and sample counts for feed receipt → decision, decision → request sent, request → response, submission → first fill, and submission → reconciled terminal outcome. Terminal outcomes include cancellations and unfilled orders; a timeout alone is not definitive. Callback wait, ledger commit, database-lock wait and event-loop lag help distinguish local contention from transport time.

```bash
python scripts/compare_latency.py baseline.json candidate.json --output comparison.json
```

Use saved status snapshots or latency reports from comparable matches and workloads. Add `benchmark_context` labels for region, machine, source events, UTC window, configuration revision and mode. The comparison preserves verification cohorts, execution-quality markouts and daily realized net P&L. Local durations use same-session monotonic clocks; cross-host timestamps include clock skew.

Measure actual fills and exits separately from shadow results. Durable fill records distinguish price-verified, incident-supported, mixed and unverified cohorts; mixed positions are not credited solely to their last entry's verification type. Midpoint markouts are not realized returns, and cumulative daily P&L is not a matched-cohort return. Profile signing, connection reuse and SDK metadata requests before choosing a host or changing protocols. The tooling supports regional comparisons but does not perform hosting trials automatically. See [docs/EXECUTION_VALUE.md](docs/EXECUTION_VALUE.md) and [docs/LATENCY.md](docs/LATENCY.md).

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
| Operator scripts (migration, backups, latency reports) | `scripts/` |
| Dashboard backend and frontend | `src/dashboard/`, `dashboard/src/` |

## Testing

```bash
python -m pytest
```

CI runs the full suite on every push and pull request to `main`. It requires at least 80% line coverage of `config.py` and `main.py` and at least 66% overall. [docs/TESTING.md](docs/TESTING.md) shows how to reproduce the coverage gate locally.

## Documentation

| Document | Contents |
| --- | --- |
| [docs/STRATEGY.md](docs/STRATEGY.md) | Edge and fee model, worked example, matching, entry and exit rules |
| [docs/SIGNAL_VERIFICATION.md](docs/SIGNAL_VERIFICATION.md) | Pinnodds REST and betfair-odds cross-checks |
| [docs/LATENCY.md](docs/LATENCY.md) | Stage timing, clock basis, runtime spans and staged validation |
| [docs/EXECUTION_VALUE.md](docs/EXECUTION_VALUE.md) | Round-trip costs, model assumptions, verification cohorts and hosting comparisons |
| [docs/RELIABILITY.md](docs/RELIABILITY.md) | Ledger, reconciliation, writer lease, replay, control plane, kill switches |
| [docs/CONFIGURATION.md](docs/CONFIGURATION.md) | Settings reference |
| [docs/TESTING.md](docs/TESTING.md) | CI, coverage and focused checks |
| [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md) | Common problems |
| [dashboard/README.md](dashboard/README.md), [dashboard/OPERATIONS.md](dashboard/OPERATIONS.md) | Dashboard setup, APIs and operations |
| [DEPLOYMENT.md](DEPLOYMENT.md) | Production deployment |
| [docs/VPS.md](docs/VPS.md) | VPS install, SSH tunnel, admin account setup, updates and backups |
| [src/matching/README.md](src/matching/README.md) | Matching pipeline design |

Documentation and example figures are not guarantees of profitability or future results.
