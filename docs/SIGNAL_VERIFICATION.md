# Signal Verification

Every entry uses a current Pinnodds price (within 1 second) and a [contract rule review](CONTRACT_RULES.md).

## Pinnodds REST Verification

Enabled by default on `pro_sse` and `scale`.

Each entry needs a fresh `/kit/v1/details` check within 1s. The lower of stream and REST fair values must clear the edge threshold.

The Stream plan and configurations with REST verification disabled use fresh Pinnodds SSE price evidence. A stale or incomplete price is rejected.

**Rejections:** Missing markets, wrong IDs, prematch data, unhealthy boards, timeouts.

### Plan Limits

| Plan | REST Limits | Used For | Health Checks |
| --- | --- | --- | --- |
| `stream` | 100/day | Sport boards only | Off |
| `pro_sse` | 10/s | Health, snapshots, verification | Every 5s |
| `scale` | 30/s | Same as pro_sse | Every 2s |

New entries blocked if Pinnodds `/health` reports degraded status.

## Betfair timing observation

With `BETFAIR_ODDS_API_KEY` and event capture enabled (the default), the observer compares Betfair quotes for the same entries the Pinnodds strategy took. Betfair timing has no effect on entry, sizing, ranking, or exits. Set `BETFAIR_ODDS_VERIFICATION_MODE=off` to disable it. Existing `enforce` settings load as `observe`.

**Operations → Feed latency** reports filled entries, including partial fills, separately for the selected live or paper ledger. It shows how often a usable Betfair quote was present at SSE receipt, first became usable within 2 seconds, or stayed unusable during that window. A quote must match compatible settlement rules, be fresh and liquid enough, and clear the configured edge using the original order limit and the Kalshi bid at alert receipt. Later quotes are sampled about every 50 ms.

For late quotes, the report uses the Kalshi book observed at that sample time. The original price is gone when the best ask is above the order limit or a valid book has no ask. Missing or stale books are counted separately. The bot's own fill can affect that book, and the comparison concerns the observed ask price.
