# Market Matching Module

This module maps Pinnacle/Pinnodds odds events to Kalshi sports markets.

Pinnacle and Kalshi describe the same game very differently:

```python
# Pinnacle/Pinnodds
{
    "sport_id": 4,
    "home": "Golden State Warriors",
    "away": "Memphis Grizzlies",
    "starts": "2026-05-12T02:00:00Z",
    "period": 0,
    "moneyline": {"home": -145, "away": 125}
}
```

```text
# Kalshi
KXNBA-26MAY11GSWMEM-GSW
KXNBA-26MAY11GSWMEM-MEM
```

The matching pipeline turns the raw Pinnacle event into a Kalshi ticker assignment with fresh fair probabilities for each side.

## Architecture

The production path is implemented as a five-stage pipeline:

1. **Stage 1: Market Index**
   - Builds an in-memory index of open Kalshi sports markets at startup.
   - Provides composite-key, title-list, and event-ticker lookups.
   - Supports periodic refresh and close-time metadata.

2. **Stage 2: Normalization**
   - Validates incoming Pinnacle/Pinnodds messages.
   - Filters unsupported sports, non-full-game periods, malformed messages, and optionally live events.
   - Converts UTC start times to Eastern game dates.
   - Cleans team names.
   - Converts American odds to fair probabilities with vig removed.
   - Supports 2-way and 3-way moneyline markets.

3. **Stage 3: Matching Cascade**
   - Tier 1: direct lookup via `TEAM_ALIASES` and Kalshi composite keys.
   - Tier 2: fuzzy title matching with RapidFuzz when available.
   - Tier 3: async API fallback is reserved for future implementation.
   - Validates matched tickers against expected team codes before returning a match.

4. **Stage 4: Side Assignment**
   - Extracts team codes from Kalshi event tickers and market ticker suffixes.
   - Assigns probabilities by team identity, not by fragile home/away position.
   - Rejects ambiguous or mismatched team-code mappings to avoid wrong-direction trades.
   - Supports 3-way markets with a `TIE` outcome.

5. **Stage 5: Caching and Maintenance**
   - Caches static game-to-ticker mappings.
   - Does not cache probabilities; each event uses fresh Pinnacle odds.
   - Uses order-independent cache keys so home/away flips do not cause unnecessary misses.
   - Evicts stale, settled, and closed-market entries.
   - Runs background refresh and eviction tasks when started.

## Files

```text
src/matching/
|-- __init__.py              # Public exports
|-- pipeline.py              # Five-stage orchestrator
|-- market_index.py          # Stage 1: Kalshi market index
|-- normalizer.py            # Stage 2: Pinnacle event normalization
|-- matcher.py               # Stage 3: direct and fuzzy matching cascade
|-- side_assigner.py         # Stage 4: ticker/probability assignment
|-- cache_manager.py         # Stage 5: mapping cache and maintenance
|-- team_aliases.py          # Team-name aliases and team-code helpers
|-- team_code_database.py    # Team-code lengths and verified matchup helpers
|-- ticker_utils.py          # Kalshi ticker parsing and confidence scoring
`-- README.md                # This file
```

## Main Entry Point

Use `MarketMappingPipeline` for normal bot operation:

```python
from src.matching import MarketMappingPipeline, PipelineConfig

config = PipelineConfig(
    cache_ttl_hours=24,
    devig_method="multiplicative",
)

pipeline = MarketMappingPipeline(kalshi_client, config=config)
await pipeline.initialize()
await pipeline.start()

assignment = await pipeline.process(pinnacle_message)
if assignment:
    await calculate_edge_and_trade(assignment)

await pipeline.stop()
```

`pipeline.process()` returns `None` when the event cannot be safely mapped. A successful assignment contains team-code keyed ticker mappings:

```python
{
    "team_assignments": {
        "GSW": {
            "ticker": "KXNBA-26MAY11GSWMEM-GSW",
            "fair_prob": 0.571,
            "pinnacle_role": "home"
        },
        "MEM": {
            "ticker": "KXNBA-26MAY11GSWMEM-MEM",
            "fair_prob": 0.429,
            "pinnacle_role": "away"
        }
    },
    "event_ticker": "KXNBA-26MAY11GSWMEM",
    "team_codes": ["GSW", "MEM"],
    "confidence": "high",
    "tier": 1,
    "match_score": None
}
```

## Component Usage

### Market Index

```python
from src.matching import KalshiMarketIndex

market_index = KalshiMarketIndex(kalshi_client)
await market_index.build_index()

tickers = market_index.lookup_by_composite_key(
    series="KXNBA",
    away_code="MEM",
    home_code="GSW",
    game_date_et="2026-05-11",
)

metadata = market_index.get_market_metadata("KXNBA-26MAY11GSWMEM-GSW")
is_closing = market_index.is_market_closing_soon(
    ticker="KXNBA-26MAY11GSWMEM-GSW",
    buffer_seconds=60,
)
```

### Normalizer

```python
from src.matching import PinnacleNormalizer

normalizer = PinnacleNormalizer(devig_method="multiplicative")
normalized = await normalizer.normalize(pinnacle_message)
```

### Matcher And Side Assigner

```python
from src.matching import MarketMatcher, SideAssigner

matcher = MarketMatcher(market_index)
assigner = SideAssigner()

match_result = await matcher.match(normalized)
if match_result:
    assignment = assigner.assign(match_result, normalized)
```

### Cache Manager

```python
from src.matching import CacheManager

cache_manager = CacheManager(
    market_index=market_index,
    normalizer=normalizer,
    matcher=matcher,
    assigner=assigner,
    cache_ttl_hours=24,
)

assignment = await cache_manager.get_or_create(pinnacle_message)
```

## Matching Details

Kalshi event tickers encode team codes in away-home order. For example:

```text
KXNBA-26FEB07GSWLAL
```

means `GSW at LAL`.

The matcher and side assigner both use `ticker_utils.py` so ticker parsing is consistent across indexing and assignment. Low-confidence parses are filtered before they can pollute the index.

The direct-match path is identity based:

1. Clean Pinnacle team names.
2. Convert names to team codes through `TEAM_ALIASES`.
3. Try both possible home/away orderings in the Kalshi index.
4. Validate returned ticker suffixes against the expected team-code set.
5. Assign probabilities by team code.

This is deliberate. Pinnacle and Kalshi can disagree on home/away designation for neutral-site or special events, but they should still agree on the two teams.

## Caching Model

The cache stores only static mapping data:

```python
{
    "team_map": {
        "GSW": "KXNBA-26MAY11GSWMEM-GSW",
        "MEM": "KXNBA-26MAY11GSWMEM-MEM"
    },
    "pinnacle_home_code": "GSW",
    "pinnacle_away_code": "MEM"
}
```

Probabilities are rebuilt from the latest normalized Pinnacle event on every cache hit. This prevents stale odds from being reused while preserving the speed benefit of avoiding repeated matching work.

Cache keys are order independent:

```text
KXNBA:GSW:MEM:2026-05-11
```

## Performance

| Operation | Complexity | Expected Time |
|-----------|------------|---------------|
| Index build | O(n) | Startup/background task |
| Composite lookup | O(1) | Microseconds |
| Title-list retrieval | O(1) | Microseconds |
| Event lookup | O(1) | Microseconds |
| Normalization | O(1) | Sub-millisecond typical |
| Tier 1 match | O(1) | <1 ms typical |
| Tier 2 fuzzy match | O(n) | Low-ms typical |
| Side assignment | O(1) | Sub-millisecond typical |
| Cache hit | O(1) | Microseconds plus normalization |

## Configuration

`PipelineConfig` in `pipeline.py` controls the top-level pipeline:

```python
PipelineConfig(
    cache_ttl_hours=24,
    refresh_time=time(6, 0),
    unmapped_log_path="logs/unmapped_events.log",
    fuzzy_high_threshold=85,
    fuzzy_medium_threshold=70,
    devig_method="multiplicative",
    max_unmapped_events=1000,
    process_timeout_seconds=10.0,
    circuit_breaker_enabled=True,
    circuit_breaker_failure_threshold=10,
    circuit_breaker_recovery_timeout=60.0,
    circuit_breaker_success_threshold=3,
)
```

Sport mappings live in `normalizer.py`. Team aliases and helper functions live in `team_aliases.py`.

## Error Handling

- Index build failure for one series: log and continue with other series.
- Bad Pinnacle message: reject during normalization.
- Unsupported sport or period: filter out before matching.
- Missing team alias: reject and log for manual review.
- Low-confidence ticker parse: skip the composite index entry.
- Tier 1 miss: fall back to Tier 2 fuzzy matching.
- Tier 2 timeout or repeated failure: open the Tier 2 circuit breaker.
- Market closing soon: reject the match as stale.
- Team-code mismatch: reject assignment to prevent wrong-direction trades.

## Monitoring

Useful metrics:

- Match rate.
- Tier distribution.
- Cache hit rate.
- Unmapped event count.
- Tier 2 circuit-breaker state.
- Market index age.
- Market index refresh duration.
- Normalization filtering reasons.
- Assignment rejection reasons.

The pipeline exposes health and stats helpers:

```python
health = await pipeline.health_check()
stats = await pipeline.get_stats()
unmapped = await pipeline.get_unmapped_events(limit=100)
```

## Dependencies

Required by the broader bot:

```text
kalshi-python-async
asyncio
zoneinfo or tzdata
```

Optional but recommended for Tier 2 fuzzy matching:

```bash
pip install rapidfuzz
```

If RapidFuzz is not installed, Tier 2 fuzzy matching is degraded or disabled depending on import availability.

## Maintenance Notes

When changing matching behavior:

1. Keep ticker parsing centralized in `ticker_utils.py`.
2. Add team-name variants to `team_aliases.py`.
3. Keep cache entries free of dynamic odds/probability data.
4. Reject ambiguous mappings rather than guessing.
5. Add tests for neutral-site, home/away-flipped, and malformed ticker cases.

## Documentation

- [MARKET_MAPPING_IMPLEMENTATION.md](../../MARKET_MAPPING_IMPLEMENTATION.md)
- [MARKET_MAPPING_STAGE1.md](../../MARKET_MAPPING_STAGE1.md)
- [MARKET_MAPPING_DIAGRAM.md](../../MARKET_MAPPING_DIAGRAM.md)
- [STAGE1_SUMMARY.md](../../STAGE1_SUMMARY.md)
