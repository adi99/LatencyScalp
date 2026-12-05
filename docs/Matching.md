# Market Matching

Maps Pinnacle/Pinnodds events to Kalshi markets via [SportsMeld API](https://sportsmeld.arbitragex.pro/docs) (except esports, matched locally).

## Architecture

```text
Pinnodds alert → Normalizer → Matcher.lookup() → assignment (from memory)
                                   ↓ (if unknown)
                             Background queue → SportsMeld API → validated mapping
```

**Hot path never waits on SportsMeld.** Results:
- `MATCHED`: Assignment built with fresh probabilities
- `NO_MATCH`: SportsMeld can't match (retried after index rebuild or 24hr)
- `PENDING`: Queued for background resolution

## Pipeline

1. **Market Index** (`market_index.py`): Builds in-memory index of Kalshi markets at startup, refreshes every 600s. Only game-winner series with 2-3 participant markets, only for the sports in `SPORTS_TO_MONITOR`, and only games starting within `KALSHI_MARKET_HORIZON_HOURS` (default 24). Championship futures and college basketball (hundreds of thinly traded games a day) are not followed. Each rebuild subscribes the order books of games that came into range.

2. **Normalizer** (`normalizer.py`): Validates Pinnodds message, keeps full-game moneylines only, converts times, removes vig.

3. **Matcher** (`sportsmeld_matcher.py`): Resolves events via SportsMeld in background batches (500ms grouping window).

4. **Pipeline** (`pipeline.py`): Wires stages, builds assignments with fresh probabilities.

## Resolution Process

1. **Event Match:** Send Pinnacle events + Kalshi fixtures to `/api/match-events`
2. **One Candidate:** Reject if 0 or 2+ matches
3. **Doubleheaders:** Separated by start time (must be within 90min, 30min closer than other game)
4. **Market Type:** 3-way feed needs tie market, 2-way needs no tie market
5. **Side Assignment:** Each Pinnacle team must match exactly one distinct Kalshi outcome
6. **Exclusivity:** One Pinnacle event per Kalshi game

## Rejection Reasons

| Reason | Cause |
| --- | --- |
| `no_kalshi_fixture` | No Kalshi game for sport/date |
| `no_match` | SportsMeld found no counterpart |
| `ambiguous_event` | Multiple Kalshi matches |
| `market_type_mismatch` | 2-way vs 3-way conflict |
| `side_assignment` | Team didn't match one outcome |
| `start_time_mismatch` | >90min from Kalshi start |
| `venue_game_contested` | Two Pinnacle games claim one Kalshi game |
| `duplicate_listing` | Same game listed twice on Pinnacle |

## Esports

Enable with `esports` in `SPORTS_TO_MONITOR`. Supported titles: CS2, Dota 2, LoL, Valorant (Kalshi series: `KXCS2GAME`, `KXDOTA2GAME`, `KXLOLGAME`, `KXVALORANTGAME`).

**Matching:** Local resolution (no SportsMeld call):
- Candidate game matches when both team names match its outcomes
- 90min start time window (same as above)
- **Name normalization:** Ignores case, accents, punctuation, spacing, generic words (esports, gaming, team, club)
- Not fuzzy: "MOUZ NXT" ≠ "MOUZ", "NAVI Junior" ≠ "NAVI"

**Aliases:** `data/esports-team-aliases.json` for abbreviations/renames:
```json
{"version": 1, "teams": [["Natus Vincere", "NAVI"]]}
```
Reloaded every 5s. Add aliases in **Setup → Match review** dashboard.

## Usage

```python
from src.matching import MarketMappingPipeline, PipelineConfig

config = PipelineConfig(
    devig_method="power",
    devig_method_three_way="shin",
    sportsmeld_api_key="sportsmeld_...",
    sportsmeld_requests_per_second=3,
    sportsmeld_max_events_per_source=50,
)

pipeline = MarketMappingPipeline(kalshi_client, config)
await pipeline.initialize()
await pipeline.start()

assignment = await pipeline.process(pinnacle_message)
# Returns assignment dict or None
# Check pipeline.is_match_pending() for PENDING status

await pipeline.stop()
```

**Assignment format:**
```python
{
    "team_assignments": {
        "SD": {"ticker": "KXMLBGAME-...", "fair_prob": 0.53, "pinnacle_role": "home"},
        "CHC": {"ticker": "KXMLBGAME-...", "fair_prob": 0.47, "pinnacle_role": "away"}
    },
    "event_ticker": "KXMLBGAME-26SEP302200CHCSD",
    "team_codes": ["SD", "CHC"]
}
```

## Configuration

| Setting | Default | Description |
| --- | --- | --- |
| `SPORTSMELD_API_KEY` | — | Required (except replay mode) |
| `SPORTSMELD_PLAN` | `bettor` | `bettor` (3 req/s, 50 events), `scout` (15 req/s, 500 events), or `custom` |
| `SPORTSMELD_BATCH_INTERVAL_SECONDS` | `0.5` | Event grouping window |
| `SPORTSMELD_TIMEOUT_SECONDS` | `10` | Per-request timeout |

**Supported sports:** Soccer, tennis, basketball, ice hockey, American football, baseball, rugby, volleyball. Only game-winner markets (no spreads, totals, props, futures). MMA, boxing, golf filtered out.

**Check connection:** `python scripts/check_sportsmeld.py`
