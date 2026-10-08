# LatencyScalp

[![CI](https://github.com/adi99/LatencyScalp/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/adi99/LatencyScalp/actions/workflows/ci.yml)
[![coverage](coverage.svg)](https://app.codecov.io/gh/adi99/LatencyScalp)
[![Python](https://img.shields.io/badge/python-3.13+-blue.svg)](https://www.python.org/downloads/)

LatencyScalp is an asynchronous Python bot for in-play sports latency arbitrage on Kalshi. When Pinnacle's odds move, Kalshi's order book often takes a few seconds to catch up. The bot reads Pinnacle-derived moneyline alerts from the Pinnodds SSE feed, maps each game to its Kalshi markets, and buys YES contracts when the remaining edge survives the spread and fees. It then sells into the bid once Kalshi reprices.

It is built to fail conservatively: ambiguous matches, stale or thin order books, incoherent odds, markets near close and breached risk limits are rejected rather than guessed through. A local web dashboard runs and monitors it.

> [!CAUTION]
> This software can place real-money orders in `OPERATING_MODE=live`. Trading can lose money, and software safeguards cannot eliminate execution, liquidity, API, or market risk. Start in shadow or demo mode, inspect the logs, and independently verify the strategy and configuration before enabling live trading.

## How it works

```text
Pinnodds alert ─► normalize, check book, remove vig ─► match to Kalshi (SportsMeld)
   ─► fresh Kalshi WebSocket book ─► edge after spread and fees ─► risk checks
   ─► IOC limit buy at the ask ─► exit at the bid: stop loss, timeout,
                                   convergence, break-even, or edge gone
```

Positions are scalped, not held to settlement, so the bot buys at the ask and models selling at the bid after Kalshi reprices:

```text
realizable edge = fair probability − ask − (ask − bid)
net edge        = realizable edge − entry fee − exit fee     (per contract)
enter only if     net edge ≥ MIN_EDGE_THRESHOLD  and  ask − bid ≤ MAX_BID_ASK_SPREAD
```

Near 50¢ that means Kalshi's ask must lag Pinnacle's fair value by roughly 9.5–11.5¢. The strategy is long-only: every entry buys YES and every exit sells YES. [docs/STRATEGY.md](docs/STRATEGY.md) covers fees, a worked example, matching, and the full entry and exit rules.

**Safety highlights**

- Odds are validated before use: prices are parsed as decimal, and books whose implied probabilities don't sum to a plausible range are rejected.
- Optional cross-checks against Pinnodds REST snapshots and Betfair exchange prices ([docs/SIGNAL_VERIFICATION.md](docs/SIGNAL_VERIFICATION.md)).
- Fractional-Kelly sizing capped by book depth and by per-market, event, total and daily-loss limits.
- Exits have their own order queue, so a stop loss never waits behind entries; each position is checked independently.
- Every fill is committed to a transactional SQLite ledger and continuously reconciled with Kalshi.
- Kill switches, circuit breakers, a dedicated subaccount and order group, and an exit-only safe shutdown ([docs/RELIABILITY.md](docs/RELIABILITY.md)).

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
npm ci --prefix dashboard           # once per UI change in a git checkout (Node.js 22+);
npm run build --prefix dashboard    #   the release ZIP already contains the built UI
.\scripts\start-local.ps1          # starts the supervisor and dashboard, prints the login token
```

Open http://127.0.0.1:8080 and enter the printed token.

To run the dashboard by itself, use the virtual environment's Python: `.\.venv\Scripts\python.exe -m src.dashboard`. Plain `python` works only after activating the environment (`.\.venv\Scripts\Activate.ps1`). Running it with the system Python fails with `ModuleNotFoundError: No module named 'aiohttp'` because the dependencies are installed only in `.venv`.

### What you can do

| Tab | Purpose |
| --- | --- |
| **Overview** | Today's net P&L, open cost, estimated unrealized P&L, recent exits, and engine and feed health. Updates live every 2 seconds. A **Provider problems** panel lists current Pinnodds, SportsMeld, Kalshi and Polymarket errors with the HTTP status or error code, the cause from each provider's error reference, and what to do. Routine order outcomes (an unmatched fill-and-kill order, a post-only order that would cross) are not shown. |
| **Active positions** | Contracts held, entry price, current bid, target and lot age, with a confirmed per-position **Exit** button. |
| **Orders** | Every recorded order with limit, requested and filled size, fees, status, mode and venue (Kalshi or Polymarket); searchable and paginated. |
| **Trade history** | One row per executed sell fill, including partial exits and their realized P&L. |
| **Connections** | Save and test Pinnodds, SportsMeld, Betfair, Kalshi (demo and production) and Polymarket credentials. Keys go to the OS keychain and are never sent back to the browser; Kalshi PEM keys can be uploaded or pasted. Tests never place orders. A failed Pinnodds, SportsMeld, Kalshi or Polymarket test shows the provider's error code, its cause and the fix. |
| **Settings** | Trading venues (Kalshi, Polymarket, or both), sports to monitor, minimum edge, position and exposure limits, daily loss, hold time, stop loss, and verification modes. Only values you change are saved; everything else follows `.env`, and each saved value can be reset to `.env`. |
| **Operations** | Start the engine in shadow, demo or live mode (live asks for confirmation in a dialog), then pause, resume, safe shutdown or emergency exit. Shows command and audit history and crash details from the last run. |
| **Analytics** | Performance by date, sport, mode and venue, CSV export, execution-timing percentiles, competition (how often someone else bought the target ask before our order, and how that affects fills) and verification outcomes. |

**Things to know**

- Saved settings and credentials apply on the next engine start. The engine then starts with entries paused and needs an explicit **Resume** once feeds, books and reconciliation are ready.
- **Pause** stops new entries; exits and reconciliation keep running.
- **Safe shutdown** resolves open orders and positions before stopping. **Emergency exit** sells at available bids first; it cannot guarantee fills.
- A `DASHBOARD_TOKEN` you set yourself must be at least 16 characters and hard to guess (roughly 80 bits; a long random value). The correct token always works, so a flood of guesses cannot lock you out; the token's strength is what stops guessing. Without one, the launcher generates and keeps a random token.
- If the engine crashes on startup, Operations shows the end of `data/engine-stderr.log`. The supervisor's own output is in `data/supervisor.log`.

See [dashboard/README.md](dashboard/README.md) for setup, accounting rules and APIs, and [dashboard/OPERATIONS.md](dashboard/OPERATIONS.md) for the release package, command guarantees and backups.

## Running from the command line

Requirements: Python 3.13+, a Kalshi API key ID and its RSA or Ed25519 private key, a Pinnodds API key with SSE access, and a SportsMeld key on an active plan.

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate    macOS/Linux: source .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env                # PowerShell: Copy-Item .env.example .env
```

Minimum `.env`:

```env
KALSHI_DEMO_API_KEY_ID=your-demo-key-id
KALSHI_DEMO_PRIVATE_KEY=./kalshi-demo-private-key.pem
PINNODDS_API_KEY=your-pinnodds-key
SPORTSMELD_API_KEY=your-sportsmeld-key
OPERATING_MODE=shadow
```

```bash
python config.py   # validate configuration
python main.py     # run; logs go to logs/bot.log
```

`OPERATING_MODE` is the only execution switch:

| Mode | Behavior |
| --- | --- |
| `shadow` | Live feeds and full strategy; orders are recorded, never sent |
| `demo` | Submits to Kalshi's demo exchange |
| `live` | Real money; requires the control plane and risk validations |
| `replay` | Replays a captured session deterministically |

Stop with Ctrl+C. Shutdown stays in exit-only mode until positions and uncertain orders are resolved, so don't force-kill it. Docker: `docker compose up --build`.

### Key settings

| Variable | Default | Purpose |
| --- | ---: | --- |
| `MIN_EDGE_THRESHOLD` | `0.05` | Minimum net edge per contract after spread and fees |
| `MAX_BID_ASK_SPREAD` | `0.03` | Widest spread accepted for entries |
| `KELLY_FRACTION` | `0.25` | Fraction of the Kelly size used |
| `MAX_POSITION_SIZE` | `100` | Contracts per market |
| `MAX_TOTAL_EXPOSURE` | `1000` | Filled plus reserved buy exposure, in dollars |
| `MAX_DAILY_LOSS` | `500` | Stop new entries after this UTC-day loss |
| `MAX_HOLD_TIME_SECONDS` | `60` | Sell after this long |
| `MAX_LOSS_CENTS` | `5` | Stop-loss distance per contract |
| `MAKER_EXITS_ENABLED` | `false` | Rest a post-only sell at the ask for convergence and break-even exits before falling back to the bid |
| `MAX_PINNACLE_OVERROUND` | `1.10` | Reject Pinnacle books whose implied probabilities sum higher |
| `BETFAIR_ODDS_VERIFICATION_MODE` | `observe` with a key | `off`, `observe` or `enforce` Betfair cross-checks |
| `SPORTS_TO_MONITOR` | all eight | Soccer, tennis, basketball, ice hockey, American football, baseball, rugby, volleyball |

[docs/CONFIGURATION.md](docs/CONFIGURATION.md) lists the important settings; `.env.example` and `config.py` have the complete list and validation rules.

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
| Venue interface; Polymarket market data and lag observer | `src/venues/`, `src/polymarket_venue/` |
| Dashboard backend and frontend | `src/dashboard/`, `dashboard/src/` |

## Testing

```bash
python -m pytest
```

CI runs the full suite on every push and pull request to `main`. It requires 100% line coverage of `config.py` and `main.py` and at least 66% overall. [docs/TESTING.md](docs/TESTING.md) shows how to reproduce the coverage gate locally.

## Documentation

| Document | Contents |
| --- | --- |
| [docs/STRATEGY.md](docs/STRATEGY.md) | Edge and fee model, worked example, matching, entry and exit rules |
| [docs/SIGNAL_VERIFICATION.md](docs/SIGNAL_VERIFICATION.md) | Pinnodds REST and betfair-odds cross-checks |
| [docs/LATENCY.md](docs/LATENCY.md) | Expected latency, stage timing and staged validation |
| [docs/RELIABILITY.md](docs/RELIABILITY.md) | Ledger, reconciliation, writer lease, replay, control plane, kill switches |
| [docs/CONFIGURATION.md](docs/CONFIGURATION.md) | Settings reference |
| [docs/TESTING.md](docs/TESTING.md) | CI, coverage and focused checks |
| [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md) | Common problems |
| [docs/POLYMARKET.md](docs/POLYMARKET.md) | Polymarket trading, venue routing, lag observer and dashboard support |
| [dashboard/README.md](dashboard/README.md), [dashboard/OPERATIONS.md](dashboard/OPERATIONS.md) | Dashboard setup, APIs and operations |
| [DEPLOYMENT.md](DEPLOYMENT.md), [PORTFOLIO_RISK.md](PORTFOLIO_RISK.md) | Production deployment and portfolio risk rules |
| [src/matching/README.md](src/matching/README.md) | Matching pipeline design |
| [SETUP_GUIDE.md](SETUP_GUIDE.md), [RUN_BOT_GUIDE.md](RUN_BOT_GUIDE.md), [GETTING_STARTED.md](GETTING_STARTED.md), [KALSHI_COMPLIANCE.md](KALSHI_COMPLIANCE.md) | Older setup and operating guides (may lag the code) and exchange considerations |

Documentation and example figures are not guarantees of profitability or future results.
