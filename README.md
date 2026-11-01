# LatencyScalp

[![CI](https://github.com/adi99/LatencyScalp/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/adi99/LatencyScalp/actions/workflows/ci.yml)
[![coverage](coverage.svg)](https://app.codecov.io/gh/adi99/LatencyScalp)
[![Python](https://img.shields.io/badge/python-3.13+-blue.svg)](https://www.python.org/downloads/)

LatencyScalp is an asynchronous Python bot for in-play sports latency arbitrage on the prediction markets Kalshi and Polymarket. When Pinnacle's odds move, the prediction-market order books often take a few seconds to catch up. The bot reads Pinnacle-derived moneyline alerts from the Pinnodds SSE feed and maps each game to its Kalshi or Polymarket markets. It buys YES contracts when the remaining edge survives the spread and fees, then sells into the bid once the market reprices. It supports Kalshi, Polymarket, or both. With both enabled, it selects one directional venue per source alert and outcome using estimated net execution value, then applies the normal admission checks.

It is built to fail conservatively: ambiguous matches, stale or thin order books, incoherent odds, markets near close and breached risk limits are rejected rather than guessed through. A local web dashboard runs and monitors it.

> [!CAUTION]
> This software can place real-money orders in `OPERATING_MODE=live`. Trading can lose money, and software safeguards cannot eliminate execution, liquidity, API, or market risk. Start in shadow mode, inspect the logs, and independently verify the strategy and configuration before enabling live trading.

## How it works

```text
Pinnodds alert ─► normalize, check book, remove vig ─► match to Kalshi / Polymarket (SportsMeld)
   ─► validated venue books ─► compare net execution value ─► select one venue per outcome
   ─► risk checks ─► limit buy at the ask ─► exit at the bid: stop loss, timeout,
                                              convergence, break-even, or edge gone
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

Venue comparison uses feasible position sizes after cash, exposure, edge, fee and liquidity checks, capped by executable ask depth and exit bid capacity. Queued opportunities rank by estimated net dollars at their actual sized quantity. A definite rejection before admission can retry on the selected venue; an accepted or uncertain admission cannot. A late mapping response cannot submit the same alert/outcome to another venue, and failure of the selected venue does not automatically trigger a fallback submission. Capital, duplicate-prevention and portfolio limits still apply.

**The probability inputs are configurable assumptions, not calibrated forecasts.** Defaults assume 50% fill probability, 50% convergence probability, decay of 0.1 per second and a 0.5¢ per-share risk buffer. Validate these against actual fills and net exits before relying on the estimates. The strategy remains long-only: entries buy YES and exits sell YES. Complementary cross-venue arbitrage and maker entries are not enabled; the model charges taker fees even when an existing maker-exit policy is used.

The model also assumes a 25% reversal probability with a 5¢ bid drop and a 2%
failed-liquidation probability with loss of the premium, all conditional on a
fill. Each scenario charges its own fees. Observed completed-position net
returns can only lower the estimate. Production qualification requires complete,
profitable evidence after both fees on each enabled venue; gross markouts alone
do not qualify. See [execution evidence](docs/EXECUTION_VALUE.md).

Fees use each market's parameters. For example, at a Polymarket taker rate of 0.05, buying 100 shares at 50¢ and selling at 54¢ costs $2.492 in combined fees, leaving $1.508 before execution shortfall, the risk buffer and operating costs. See [docs/EXECUTION_VALUE.md](docs/EXECUTION_VALUE.md) for the model and its limits, and [docs/STRATEGY.md](docs/STRATEGY.md) for entry and exit rules.

### Warmup and latency controls

Start the bot before monitored matches begin. A bounded background worker discovers live and prematch Pinnodds fixtures and queues SportsMeld mappings without publishing those REST prices as trading signals. Venue startup loads market metadata and prepares connections; Kalshi subscribes to indexed books, and Polymarket prefetches nearby games. Only validated snapshots establish book readiness. Alerts arriving during startup can still encounter a cold mapping, and changed identities invalidate cached mappings on the alert path.

Discovery covers starts from four hours ago through the next 24 hours, with up to 5,000 identities and a 30-second deadline per pass. Pro + SSE and Scale repeat discovery every five minutes. Stream runs discovery once at startup, using up to two additional REST requests per monitored sport from the shared budget; it adds no scheduled polling or health checks. This targets first-opportunity latency, not a 500 ms saving on every trade.

- Pinnodds callbacks use bounded per-event scheduling: one active callback and one replaceable pending state after validation. Sequence-dependent Kalshi book deltas are not coalesced.
- Admission persists changed reservation/order records and the accepted decision atomically before submission, preserving durable intent and fencing.
- Up to two independent-market entry submissions can run concurrently, with per-market serialization and separate exit capacity. Ranking drains eligible candidates while capacity remains.
- Ordinary diagnostics use a bounded background logging queue with sampling and overflow counts; trading records remain in the durable ledger.

**Safety highlights**

- Odds are validated before use: prices are parsed as decimal, and books whose implied probabilities don't sum to a plausible range are rejected.
- Entries require a current Pinnodds REST or rule-compatible Betfair price; an alert or incident alone is insufficient ([docs/SIGNAL_VERIFICATION.md](docs/SIGNAL_VERIFICATION.md)).
- Source and venue payout rules need a reviewed, expiring compatibility record. Unknown or changed rules block entry. Polymarket residual holdings and pending buys share a hard dust-risk budget ([docs/CONTRACT_RULES.md](docs/CONTRACT_RULES.md)).
- Quarter-Kelly sizing (`KELLY_FRACTION`) against the accounts' equity, read from Kalshi and Polymarket automatically; no order costs more than the cash on its venue, and sizes are then capped by book depth and by per-market, event, total and daily-loss limits.
- Exits have a separate order queue and reserved submission capacity; each position is checked independently. Exchange delays and rate limits can still delay execution.
- Kalshi orders use authoritative market `exchange_index` metadata, with shard-aware reservations, balances, order groups and write budgets. Fund the required shard before signals arrive; warmup does not transfer funds.
- Bounded REST deadlines and classified retries avoid prolonged blocking. Submission timeouts are treated as unknown execution status and reconciled using the original client order ID.
- Every fill is committed to a transactional SQLite ledger and continuously reconciled with both venues. Polymarket fills are booked only once their on-chain trade is confirmed.
- Shared game risk: existing positions on both venues count together toward event and correlated exposure limits, even though each new alert/outcome selects one venue.
- Kill switches, circuit breakers, an optional dedicated Kalshi subaccount and order group, Polymarket geoblock and close-only checks at startup, and an exit-only safe shutdown ([docs/RELIABILITY.md](docs/RELIABILITY.md)).

## Trading venues

Choose the venues with `TRADING_VENUES` (`kalshi` by default) or in the dashboard under **Settings → Trading venues**.

| Choice | What it trades | Needs | Modes |
| --- | --- | --- | --- |
| `kalshi` | Kalshi markets | Pinnodds, SportsMeld, Kalshi keys | shadow, live |
| `polymarket` | Polymarket markets only; Kalshi is never contacted | Pinnodds and SportsMeld keys, plus a Polymarket wallet private key or session key for live | shadow, live |
| `both` | Selects one directional venue per alert/outcome by estimated net execution value | All of the above | shadow, live |

Polymarket outcomes use tickers of the form `PM-<asset_id>`, and they go through the same executor, ledger, position manager, exit monitor, kill switches and reconciliation as Kalshi tickers. Differences to know before trading Polymarket:

- **Paper trading first.** Shadow mode paper-trades Polymarket without a key; then go live.
- **Sports matching delay.** Unknown or invalid `secondsDelay` blocks latency-sensitive entries. Admission includes elapsed processing/queue time, request/queue tail estimates and the configured exchange delay; orders cannot be canceled while pending inside that delay. The read-only lag observer measures survival over the complete estimated interval (`POLYMARKET_OBSERVER_ENABLED=true`, then `python scripts/polymarket_lag_report.py`). Quote survival alone does not establish profitable fills.
- **Orders.** Entries are share-sized GTD limit orders whose unfilled remainder is canceled when the exchange permits it after any pending delay; exits sell as fill-and-kill. Orders below a market's minimum size are not sent. With `POLYMARKET_MAKER_EXITS_ENABLED` (on by default), convergence and break-even exits first rest a post-only sell at the ask.
- **Settlement.** Fills are booked at `POLYMARKET_FILL_CONFIRMATION` (`CONFIRMED` by default). Positions held to resolution are booked at the payout and, with the wallet private key and a relayer key, redeemed automatically.
- **Signing keys.** A session key (`python scripts/polymarket_session_key.py create`) is recommended: it can trade but never withdraw. The wallet's own private key also works. Use a dedicated wallet, since other activity on it shows up as reconciliation divergence.
- **Jurisdiction.** Polymarket blocks opening positions from several countries, including the United States and the United Kingdom. The bot checks the geoblock at startup and blocks Polymarket entries if it applies.

[docs/POLYMARKET.md](docs/POLYMARKET.md) covers the observer report, routing, order handling, signing keys and known limits.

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

| Tab | Purpose |
| --- | --- |
| **Overview** | Today's net P&L, open cost, estimated unrealized P&L, recent exits, and engine and feed health. Updates live every 2 seconds. A **Provider problems** panel lists current Pinnodds, SportsMeld, Kalshi and Polymarket errors with the HTTP status or error code, the cause from each provider's error reference, and what to do. Routine order outcomes (an unmatched fill-and-kill order, a post-only order that would cross) are not shown. |
| **Active positions** | Contracts held, entry price, current bid, target and lot age, with a venue filter and a confirmed per-position **Exit** button. Polymarket rows show the outcome and game instead of the asset ID. |
| **Orders** | Every recorded order with limit, requested and filled size, fees, status, mode and venue (Kalshi or Polymarket); searchable and paginated. **Remove selected** / **Remove all** hide orders from this list only; **Show hidden** restores them. |
| **Trade history** | One row per executed sell fill, including partial exits, positions booked at market resolution, and their realized P&L, with a venue filter. Trades can be hidden and restored the same way. Hidden records stay in the trading ledger and still count in P&L, Analytics and loss limits. |
| **Connections** | Save and test Pinnodds, SportsMeld, Betfair, Kalshi and Polymarket (wallet private key or session key) credentials. Connections the chosen venues need are marked and listed first. Keys go to the OS keychain and are never sent back to the browser; Kalshi PEM keys can be uploaded or pasted. Tests never place orders. A failed Pinnodds, SportsMeld, Kalshi or Polymarket test shows the provider's error code, its cause and the fix. |
| **Settings** | Trading venues (Kalshi, Polymarket, or both), Polymarket options (lag observer, fill confirmation, maker exits, minimum volume, entry cut-off), sports to monitor, minimum edge, position and exposure limits, daily loss, hold time, stop loss, and verification modes. Only values you change are saved; everything else follows `.env`, and each saved value can be reset to `.env`. |
| **Operations** | Start the engine in paper trading (the engine's `shadow` mode) or live mode (live asks for confirmation and names every real-money account; without a valid latency baseline it starts at the tiny stage to collect one), then pause, resume, safe shutdown or emergency exit. Shows command and audit history and crash details from the last run. Either history can be cleared with **Remove selected** or **Remove all** after re-entering the password; queued or running commands are kept, and the removal itself is recorded in audit history. |
| **Analytics** | Performance by date, sport, mode, venue and Pinnacle price age, skipped-entry reasons, CSV export, execution-timing percentiles, competition (how often someone else bought the target ask before our order, and how that affects fills) and verification outcomes. |
| **Deployment** | Install an approved release on an existing VPS over SSH, check remote status and connections, update, back up, or roll back. Installation starts the dashboard and supervisor with the trading engine stopped. |

**Things to know**

- Saved settings and credentials apply on the next engine start. The engine then starts with entries paused and needs an explicit **Resume** once feeds, books and reconciliation are ready.
- **Pause** stops new entries; exits and reconciliation keep running.
- **Safe shutdown** resolves open orders and positions before stopping. **Emergency exit** sells at available bids first; it cannot guarantee fills.
- If the engine crashes on startup, Operations shows the end of `data/engine-stderr.log`. The supervisor's own output is in `data/supervisor.log`.

See [dashboard/README.md](dashboard/README.md) for setup, accounting rules and APIs, and [dashboard/OPERATIONS.md](dashboard/OPERATIONS.md) for the release package, command guarantees and backups.

## One-click VPS installation

The dashboard's **Deployment** page installs LatencyScalp on an existing VPS over SSH. After the initial server, SSH and release setup, review and confirm the installation in the dashboard. Creating the VPS, setting its dashboard password and opening the SSH tunnel are separate steps.

### Prepare once

- **VPS:** Ubuntu 24.04 on x86_64, with systemd, Python 3, SSH and at least 5 GiB free disk. Use root or a user with passwordless sudo. The installer installs Docker if absent; an existing Docker installation must provide `docker compose`.
- **Local dashboard:** Complete the [Windows quick start](#quick-start-windows) above and install the OpenSSH client, including `ssh-keygen`. SSH authentication must work without a password prompt.
- **SSH trust:** Verify the server's host-key fingerprint through the provider console or another trusted channel, then add the verified key to `known_hosts`. Have absolute paths to your private key and `known_hosts` on the machine running the local dashboard.
- **Approved release:** Run the **VPS approved release** workflow on committed `main`, download its verified `releases.json`, inspect the source commit and image digest, and place it at `data/releases.json` on the local dashboard host. Alternatively, set `VPS_RELEASE_CATALOG` to its absolute path. The release selector stays empty until a manifest is installed. The image must be publicly pullable, or Docker on the VPS must already have a registry pull credential. See the [release setup instructions](docs/VPS.md#8-approved-release-pipeline-milestone-e).
- **Connections:** Optionally save provider and venue credentials in the local **Connections** tab for transfer during installation. Credentials present only in `.env` are not automatically exported. You can also enter them directly in the VPS dashboard afterwards.

### Install from the dashboard

1. Open **Deployment** and enter the server hostname or IPv4 address, SSH user, private-key path and `known_hosts` path.
2. Select **Check server prerequisites**, click **Review check**, review the fingerprint, tick confirmation and run the check. Installation requires a successful check for the same target and trust file within the last 30 minutes.
3. Select **Install**, choose an approved release and the trading venues, and select any saved connections to transfer. Saved strategy overrides are copied too.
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

Test the saved connections, then use **Operations** to start Shadow with entries paused. Inspect feeds, books and reconciliation before explicitly resuming. Stop any desktop engine using the same exchange accounts before starting the VPS engine: separate local ledgers do not coordinate across machines. Live trading requires its own confirmation and readiness checks.

The Deployment page also supports updates, backups and compatible rollback. Maintenance never automatically resumes trading. Closing the page does not cancel a remote job; after an interruption or an **unconfirmed** result, use **Check remote status / recover uncertain result** before retrying. Status can reconcile interrupted updates and clear abandoned maintenance markers when safe. See [docs/VPS.md](docs/VPS.md) for recovery, credential handling, backups and the CLI equivalents.

## Running from the command line

Requirements: Python 3.13+, a Pinnodds API key with SSE access, and a SportsMeld key on an active plan, plus credentials for each venue you trade: a Kalshi API key ID and its RSA or Ed25519 private key, and for live Polymarket trading a wallet private key or session key.

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate    macOS/Linux: source .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env                # PowerShell: Copy-Item .env.example .env
```

`.env.example` is a short template with only the settings you are expected to choose, in four commented sections:

| Section | Settings |
| --- | --- |
| Credentials | `SECRET_PROVIDER`, `KALSHI_PROD_API_KEY_ID`, `KALSHI_PROD_PRIVATE_KEY`, `PINNODDS_API_KEY`, `SPORTSMELD_API_KEY`, `BETFAIR_ODDS_API_KEY`, `POLYMARKET_SESSION_KEY` / `POLYMARKET_PRIVATE_KEY`, `POLYMARKET_WALLET_ADDRESS` |
| What the bot does | `OPERATING_MODE`, `TRADING_VENUES`, `SPORTS_TO_MONITOR`, `PINNODDS_PLAN`, `SPORTSMELD_PLAN` |
| Money and risk | `MIN_EDGE_THRESHOLD`, `KELLY_FRACTION`, `MAX_DAILY_LOSS`, `MAX_CORRELATED_EXPOSURE` |
| Betfair cross-check | `BETFAIR_ODDS_VERIFICATION_MODE`, `BETFAIR_ODDS_MIN_EDGE` |

Fill in the credentials for the venues you trade and leave anything else unset: every setting the file omits uses its built-in default, and a line that only repeats a default does nothing. Add a setting from [docs/CONFIGURATION.md](docs/CONFIGURATION.md) or `config.py` only when you mean to change it. The smallest working `.env` for Kalshi in shadow mode is:

```env
KALSHI_PROD_API_KEY_ID=your-key-id
KALSHI_PROD_PRIVATE_KEY=./kalshi-private-key.pem
PINNODDS_API_KEY=your-pinnodds-key
SPORTSMELD_API_KEY=your-sportsmeld-key
OPERATING_MODE=shadow
```

To add Polymarket in shadow mode, set `TRADING_VENUES=both` (or `polymarket` to skip Kalshi). Shadow mode needs no Polymarket key. For live trading, store credentials in the dashboard's Connections tab or with `SECRET_PROVIDER=keyring` or `file`, not in `.env`: live mode rejects `SECRET_PROVIDER=environment`.

```bash
python config.py   # validate configuration
python main.py     # run; logs go to logs/bot.log
```

`OPERATING_MODE` is the only execution switch:

| Mode | Behavior |
| --- | --- |
| `shadow` | Live feeds and full strategy against a paper exchange: orders fill against live books after a simulated round trip, positions are held and exited, and P&L goes to a separate shadow ledger. Nothing is sent to an exchange ([details](docs/STRATEGY.md#shadow-paper-trading)) |
| `live` | Real money on the configured venues; requires the control plane and risk validations |
| `replay` | Replays a captured session deterministically |

Kalshi's demo exchange is not supported: practise in `shadow`, then go `live`. Kalshi endpoints are always production, and validation rejects a `KALSHI_BASE_URL` or `KALSHI_WS_URL` that points at the demo exchange. A live start from the dashboard without a valid measured latency baseline runs at the `tiny_production` stage (`PRODUCTION_ALLOCATION_FRACTION`, 1% by default) so it can collect one; full production needs the baseline ([docs/LATENCY.md](docs/LATENCY.md#dashboard-baseline-workflow)). Older ledger records from the removed demo mode are shown as **Unknown**, never as live.

Stop with Ctrl+C. Shutdown stays in exit-only mode until positions and uncertain orders are resolved, so don't force-kill it. Docker: `docker compose up --build`.

### Key settings

| Variable | Default | Purpose |
| --- | ---: | --- |
| `TRADING_VENUES` | `kalshi` | `kalshi`, `polymarket` or `both` |
| `MIN_EDGE_THRESHOLD` | `0.05` | Existing full-convergence net-edge floor; the execution-value gate must also pass |
| `MIN_PROFIT_AFTER_FEES` | `0.01` | Minimum modeled conditional net profit per share after both fees and the execution-risk buffer |
| `KALSHI_EXECUTION_FILL_PROBABILITY` / `POLYMARKET_EXECUTION_FILL_PROBABILITY` | `0.5` | Per-venue fill assumptions; fall back to `EXECUTION_FILL_PROBABILITY` when unset |
| `EXECUTION_CONVERGENCE_PROBABILITY` | `0.5` | Assumed convergence probability before delay decay |
| `EXECUTION_DECAY_PER_SECOND` | `0.1` | Exponential decay of convergence over the execution horizon |
| `EXECUTION_RISK_BUFFER_CENTS` | `0.5` | Additional per-share execution-risk allowance in cents |
| `EXECUTION_REQUEST_TAIL_SECONDS` | `1.0` | Kalshi request-tail allowance in seconds |
| `POLYMARKET_REQUEST_TAIL_FLOOR_SECONDS` / `POLYMARKET_QUEUE_TAIL_FLOOR_SECONDS` | `1.0` / `0.1` | Minimum request/queue tail allowances for Polymarket |
| `ENTRY_SUBMISSION_CONCURRENCY` | `2` | Concurrent independent-market entry workers; supports 1 or 2 |
| `MAX_BID_ASK_SPREAD` | `0.03` | Widest spread accepted for entries |
| `KELLY_FRACTION` | `0.25` | Fraction of full Kelly staked. The bankroll is the accounts' equity, read from Kalshi and Polymarket automatically |
| `MAX_TOTAL_EXPOSURE` | `1000` | Shadow mode's paper starting balance (paper equity adds realized shadow P&L); live uses the measured equity |
| `MAX_DAILY_LOSS` | `500` | Stop new entries after this UTC-day loss |
| `MAX_HOLD_TIME_SECONDS` | `60` | Sell after this long |
| `MAX_LOSS_CENTS` | `5` | Stop-loss distance per contract |
| `MAKER_EXITS_ENABLED` | `false` | Kalshi: rest a post-only sell at the ask for convergence and break-even exits before falling back to the bid |
| `POLYMARKET_MAKER_EXITS_ENABLED` | `true` | The same for Polymarket |
| `POLYMARKET_FILL_CONFIRMATION` | `CONFIRMED` | Book Polymarket fills once trades are `CONFIRMED` (final) or `MINED` (faster) on-chain |
| `POLYMARKET_MIN_DAILY_VOLUME_USD` | `1000` | Skip Polymarket markets with less 24-hour volume |
| `POLYMARKET_MAX_GAME_HOURS` | `5` | Stop Polymarket entries this many hours after the scheduled start |
| `POLYMARKET_OBSERVER_ENABLED` | `false` | Record the read-only Polymarket lag observer |
| `MAX_PINNACLE_OVERROUND` | `1.10` | Reject Pinnacle books whose implied probabilities sum higher |
| `BETFAIR_ODDS_VERIFICATION_MODE` | `observe` with a key | `off`, `observe` or `enforce` Betfair cross-checks |
| `SPORTS_TO_MONITOR` | all eight | Soccer, tennis, basketball, ice hockey, American football, baseball, rugby, volleyball |

[docs/CONFIGURATION.md](docs/CONFIGURATION.md) lists the important settings and `config.py` has the complete list and validation rules. `.env.example` is a short template: anything it leaves out uses the built-in default.

## Execution measurements and hosting comparisons

Runtime reports expose p50/p95/p99 and sample counts for feed receipt → decision, decision → request sent, request → response, submission → first fill, and submission → reconciled terminal outcome. Terminal outcomes include cancellations and unfilled orders; a timeout alone is not definitive. Callback wait, ledger commit, database-lock wait and event-loop lag help distinguish local contention from transport time.

```bash
python scripts/compare_latency.py baseline.json candidate.json --output comparison.json
```

Use saved status snapshots or latency reports from comparable matches and workloads. Add `benchmark_context` labels for region, machine, source events, UTC window, configuration revision and mode. The comparison preserves venue breakdowns, verification cohorts, execution-quality markouts and daily realized net P&L. Local durations use same-session monotonic clocks; cross-host timestamps include clock skew.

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
| Venue interface, fee models and Kalshi/Polymarket routing | `src/venues/` |
| Polymarket catalog, market stream, matching, trading client, SDK gateway and lag observer | `src/polymarket_venue/` |
| Operator scripts (migration, backups, latency and Polymarket lag reports, Polymarket session keys) | `scripts/` |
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
| [docs/EXECUTION_VALUE.md](docs/EXECUTION_VALUE.md) | Directional venue selection, round-trip costs, model assumptions, verification cohorts and hosting comparisons |
| [docs/RELIABILITY.md](docs/RELIABILITY.md) | Ledger, reconciliation, writer lease, replay, control plane, kill switches |
| [docs/CONFIGURATION.md](docs/CONFIGURATION.md) | Settings reference |
| [docs/TESTING.md](docs/TESTING.md) | CI, coverage and focused checks |
| [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md) | Common problems |
| [docs/POLYMARKET.md](docs/POLYMARKET.md) | Polymarket trading, venue routing, signing keys, lag observer and dashboard support |
| [dashboard/README.md](dashboard/README.md), [dashboard/OPERATIONS.md](dashboard/OPERATIONS.md) | Dashboard setup, APIs and operations |
| [DEPLOYMENT.md](DEPLOYMENT.md) | Production deployment |
| [docs/VPS.md](docs/VPS.md) | VPS install, SSH tunnel, admin account setup, updates and backups |
| [src/matching/README.md](src/matching/README.md) | Matching pipeline design |

Documentation and example figures are not guarantees of profitability or future results.
