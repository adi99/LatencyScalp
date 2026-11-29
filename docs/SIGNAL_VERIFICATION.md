# Signal Verification

**Every entry requires a current price** (within 1 second) from Pinnodds REST or Betfair, plus a [contract rule review](CONTRACT_RULES.md).

## Pinnodds REST Verification

Enabled by default except on `stream` plan and in Betfair `enforce` mode.

Each entry needs a fresh `/kit/v1/details` check within 1s. The lower of stream and REST fair values must clear the edge threshold.

**Rejections:** Missing markets, wrong IDs, prematch data, unhealthy boards, timeouts.

### Plan Limits

| Plan | REST Limits | Used For | Health Checks |
| --- | --- | --- | --- |
| `stream` | 100/day | Sport boards only | Off |
| `pro_sse` | 10/s | Health, snapshots, verification | Every 5s |
| `scale` | 30/s | Same as pro_sse | Every 2s |

New entries blocked if Pinnodds `/health` reports degraded status.

## Betfair Verification

With `BETFAIR_ODDS_API_KEY`, the bot cross-checks against Betfair exchange prices.

| Mode | Behavior |
| --- | --- |
| `off` | Disabled (always without key) |
| `observe` | Records checks, never blocks (default with key) |
| `enforce` | Requires Betfair confirmation for major sports |

**Enforce mode** blocks entries if Betfair data is missing, stale, suspended, or contradicts Pinnacle.

**Not supported:** Rugby, volleyball, esports—these need Pinnodds REST verification.

**Suspension confirmation:** With `BETFAIR_ODDS_SUSPENSION_CONFIRMATION=true`, Betfair suspension within 3s confirms timing (not price).

Check outcomes in **Analytics** after running `observe` before switching to `enforce`.
