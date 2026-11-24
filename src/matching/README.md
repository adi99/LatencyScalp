# Market Matching Module

This module maps Pinnacle/Pinnodds odds events to Kalshi sports markets. Deciding which Kalshi game an event is, and which Kalshi outcome each team is, is delegated to [SportsMeld](https://sportsmeld.arbitragex.pro/docs), a hosted entity-resolution API, except for esports, which SportsMeld does not support and is answered locally ([below](#esports)).

Pinnacle and Kalshi describe the same game differently:

```python
# Pinnacle event as the normalizer receives it. Pinnodds prices are decimal;
# the SSE client converts them to American odds for this message (a decimal
# longshot of 101.0 becomes +10000, never +101).
{
    "id": 12345,
    "sport_id": 6,
    "home": "San Diego Padres",
    "away": "Chicago Cubs",
    "starts": "2026-10-01T02:00:00Z",
    "period": 0,
    "moneyline": {"home": -120, "away": 105}
}
```

```text
# Kalshi (KXMLBGAME): one event, two markets named by outcome
KXMLBGAME-26SEP302200CHCSD-CHC   yes_sub_title "Chicago C"
KXMLBGAME-26SEP302200CHCSD-SD    yes_sub_title "San Diego"
```

## Architecture

```text
Pinnodds update ──► Normalizer ──► SportsMeldMatcher.lookup() ──► assignment
                                        │  (memory only)
                          not yet known │
                                        ▼
                                  pending queue ──► background task ──► SportsMeld API
                                                          │
                                                          ▼
                                                 validated mapping stored
```

1. **Market index** (`market_index.py`). Builds an in-memory index of open Kalshi markets at startup and rebuilds it every `KALSHI_MARKET_INDEX_REFRESH_SECONDS` (default 600). A series whose fetch fails during a rebuild keeps its markets from the previous build. Game-winner series are reduced to `KalshiFixture`s: exactly two participant markets plus at most one tie market, keyed by SportsMeld sport and ET game date. Events that do not fit that shape are left out rather than guessed at.
2. **Normalizer** (`normalizer.py`). Validates the Pinnodds message, keeps full-game moneylines only, maps the Pinnodds `sport_id` to a SportsMeld sport, converts the start time, and removes vig. Sports SportsMeld does not support are filtered here.
3. **Matcher** (`sportsmeld_matcher.py`). Resolves events through SportsMeld in the background.
4. **Pipeline** (`pipeline.py`). Wires the stages together and builds the assignment with fresh probabilities.

## The hot path never waits on SportsMeld

`SportsMeldMatcher.lookup()` answers from memory:

| Result | Meaning |
| --- | --- |
| `MATCHED` | A validated mapping exists; the assignment is built from it with the update's fresh probabilities |
| `NO_MATCH` | SportsMeld could not match the event; it is not asked again until a rebuild changes the venue games it could be, the event's identity (start time, names, sport, market type) changes, or the verdict is a day old. A refused request is retried after 60 seconds |
| `PENDING` | The event is new; it was queued. The engine holds this alert and evaluates it as soon as the match lands, against fresh books and the latest fair value |

A background task wakes when events are queued, waits `SPORTSMELD_BATCH_INTERVAL_SECONDS` so a burst becomes one batch, and resolves everything queued, grouped by sport and game date. Groups are resolved concurrently, and an event's home and away side requests are sent together (`/api/match` takes one reference per request). The client paces every request at the plan's rate, so concurrency never exceeds it, but one slow or timed-out request no longer holds up the others.

## How an event is resolved

1. **Event match** (`POST /api/match-events`). Pinnacle's events and the day's Kalshi fixtures are sent as two sources. Ids are echoed back, and start times are sent so SportsMeld's 12-hour window separates different games between the same teams.
2. **Exactly one candidate.** An event matching no fixture, or more than one, is rejected.
3. **Doubleheaders.** Two same-day games between identically named sides are offered as one candidate and separated by start time. The chosen game must start within 90 minutes of Pinnacle's start and at least 30 minutes closer than the other, and both start times must be exact (read from the Kalshi ticker). Otherwise the event is rejected.
   A single candidate with an exact start is held to the same 90 minutes: SportsMeld's 12-hour window alone would pair a doubleheader's second game with the first while Kalshi has listed only the first. A candidate whose start is only estimated is not time-checked.
4. **Market type.** A three-way feed (with a draw price) only matches a Kalshi game that has a tie market, and a two-way feed only one without.
5. **Side assignment** (`POST /api/match`). Pinnacle's home name and away name are each compared against the two Kalshi outcome names. Each must match exactly one outcome, not be flagged ambiguous, and the two must be different outcomes. The away side is never inferred by elimination.
6. **One event per venue game.** An event claims its game before its side requests are sent. A second, different game claiming it while those requests run, or after the first was mapped, withdraws both; another listing of the same game is a duplicate instead.

## Market volume

The index also records each market's 24h volume in contracts (Kalshi's `volume_24h_fp`), which the liquidity filter compares with `MIN_DAILY_VOLUME`. Volume is a rolling figure, so a background task re-reads it every `MARKET_VOLUME_REFRESH_SECONDS` (default 300) without rebuilding the index. A missing or malformed volume counts as zero, so an unknown market is never treated as liquid.

The Kalshi SDK returns timestamps as `datetime` objects rather than ISO strings; `parse_timestamp` in `src/utils/timestamps.py` accepts both, and every reader of exchange data uses it.

The stored mapping is dropped when the event's sport, start time or roles change, when it has gone 24 hours without being confirmed, or when any of its markets leave the index. A rebuild keeps it unless the games SportsMeld could confuse with the matched one changed (for example, the other game of a doubleheader was listed); then the event is matched afresh. A mapping a rebuild keeps counts as confirmed, so its 24 hours restart: a game matched a day ahead by warmup is not unmapped in the middle of play. A rebuild also prevents in-flight requests against the old index from publishing mappings; pending events are resolved against the new candidates.

An answer is dropped, neither stored nor announced, when the event's identity changed while SportsMeld was being asked; the new identity is answered on the next pass. Rejections are remembered for at most a day, so events whose candidate games never change (a league Kalshi does not list) do not accumulate. A rejection also releases the alert the engine was holding for that game. Warmup's discovery lookups are not counted in `lookups`, `hits` or `hit_rate`.

Start times must carry a UTC offset (`Z` or `+hh:mm`). One without is rejected by the normalizer and by warmup rather than read in the machine's local time.

## Rejection reasons

Logged as `No Kalshi market for <home> vs <away> (event <id>): <reason>` and counted in the matcher's stats:

| Reason | Cause |
| --- | --- |
| `no_kalshi_fixture` | Kalshi lists no head-to-head game for that sport and date |
| `no_match` | SportsMeld found no counterpart |
| `ambiguous_event` | SportsMeld matched more than one Kalshi game |
| `ambiguous_doubleheader` | Same-day games could not be told apart by start time |
| `market_type_mismatch` | Two-way feed against a three-way Kalshi game, or the reverse |
| `side_assignment` | A team did not resolve to exactly one distinct Kalshi outcome |
| `unusable_name` | A team name had no characters SportsMeld accepts |
| `request_rejected` | SportsMeld refused the event request (400/422). A refused batch is split in halves until the refused events are alone, so other events in it still match. Retried after 60 seconds |
| `side_request_rejected` | SportsMeld refused a side request (400/422). Retried after 60 seconds |
| `duplicate_listing` | Pinnodds lists the game under another event id too (same sport, start, home and away), and that listing holds the venue game. Only one listing is sent to SportsMeld; the copy is asked about again only if the holder loses its mapping. The engine records it as `duplicate_listing`, not as an unmapped event |
| `start_time_mismatch` | The matched game has an exact Kalshi start more than 90 minutes from Pinnacle's, even though it is the only candidate (for example, the other game of a doubleheader is not listed yet) |
| `venue_game_contested` | Two different Pinnacle games were matched to one venue game, in one batch or across batches. One of the answers must be wrong and nothing says which, so both events lose the game, including one already mapped. Both are asked about again once a rebuild changes the venue games they could be, or either event's identity changes |

If SportsMeld itself is unavailable, events are not rejected: they stay queued and are retried with exponential backoff, and no event trades until it is matched. A 401/403 is logged at critical level.

Following [SportsMeld's error reference](https://sportsmeld.arbitragex.pro/docs), only a 400 can report a plan limit (too many events per source); only then is the batch size halved. A 422 is a schema error, such as a name over 500 characters, and is handled like any other refused request.

## Files

```text
src/matching/
|-- __init__.py              # Public exports
|-- pipeline.py              # Orchestrator and assignment builder
|-- market_index.py          # Kalshi market index and head-to-head fixtures
|-- normalizer.py            # Pinnodds event normalization and vig removal
|-- sportsmeld_matcher.py    # Background resolution and validation
|-- esports_matcher.py       # Local answers for esports, which SportsMeld lacks; team aliases
|-- sportsmeld_client.py     # SportsMeld HTTP client (rate limit, retries)
|-- sportsmeld_plans.py      # SportsMeld plans and their API limits
|-- sports.py                # Pinnodds/Kalshi sport vocabulary, esports titles
|-- ticker_utils.py          # Kalshi event ticker date/time parsing
`-- README.md                # This file
```

## Main entry point

```python
from src.matching import MarketMappingPipeline, PipelineConfig

config = PipelineConfig(
    devig_method="power",               # two-way books
    devig_method_three_way="shin",      # home/draw/away books
    sportsmeld_api_key="sportsmeld_...",
    sportsmeld_requests_per_second=3,      # from your plan (Config.SPORTSMELD_REQUESTS_PER_SECOND)
    sportsmeld_max_events_per_source=50,   # from your plan (Config.SPORTSMELD_MAX_EVENTS_PER_SOURCE)
)

pipeline = MarketMappingPipeline(kalshi_client, config)
await pipeline.initialize()   # builds the market index
await pipeline.start()        # starts the SportsMeld task and periodic rebuild

assignment = await pipeline.process(pinnacle_message)
if assignment:
    ...  # trade
elif pipeline.is_match_pending(pinnacle_message):
    ...  # SportsMeld has not answered yet; a later update will map

await pipeline.stop()
```

`pipeline.process()` makes no network call. A mapped event returns:

```python
{
    "team_assignments": {
        "SD": {"ticker": "KXMLBGAME-26SEP302200CHCSD-SD",
               "fair_prob": 0.53, "pinnacle_role": "home"},
        "CHC": {"ticker": "KXMLBGAME-26SEP302200CHCSD-CHC",
                "fair_prob": 0.47, "pinnacle_role": "away"}
    },
    "event_ticker": "KXMLBGAME-26SEP302200CHCSD",
    "team_codes": ["SD", "CHC"]
}
```

Three-way events add a `"TIE"` entry with `pinnacle_role` `"draw"`.

## Supported markets

Only game-winner series are matched; see `HEAD_TO_HEAD_SERIES` in `sports.py`. Spread, total, prop, and futures series are indexed for metadata but never become fixtures, because a Pinnacle moneyline cannot price them. MMA, boxing and golf are filtered by the normalizer. To add a Kalshi series, add it to `_HEAD_TO_HEAD_SERIES_BY_SPORT` in `sports.py`; the market index fetches every series listed there.

All eight SportsMeld sports are enabled by default: soccer, tennis, basketball, ice hockey, American football, baseball, rugby, and volleyball. Volleyball uses Pinnodds ID 14 and Kalshi `KXVOLLEYBALLMATCH` / `KXNCAAWVMATCH`. SSE drops using combined ID 10 are accepted as volleyball only when their `sport` or `sport_name` explicitly says Volleyball; handball and unlabelled Other events remain filtered. IDs 14 and 15 cannot be used to subscribe to Pinnodds' separate raw WebSocket service; this bot consumes SSE.

On the Pinnodds `stream` plan volleyball is not monitored; see `PINNODDS_VOLLEYBALL_BOARD_REFRESH_SECONDS` in [CONFIGURATION.md](../../docs/CONFIGURATION.md).

## Esports

Opt in with `esports` in `SPORTS_TO_MONITOR`. Pinnodds files every esports title under sport 11, so `sports.matching_sport()` reads the title from the league name ("CS2 - …", "Dota 2 - …", "League of Legends - …", "Valorant - …") and each title is its own sport (`esports_cs2`, `esports_dota2`, `esports_lol`, `esports_valorant`), with Kalshi series `KXCS2GAME`, `KXDOTA2GAME`, `KXLOLGAME` and `KXVALORANTGAME`. An event without a recognised title is filtered. The SSE client carries the league name on every pipeline message, without making it part of the game's identity.

`SportsMeldMatcher` sends these sports to `EsportsResolver` instead of SportsMeld, at the only two calls SportsMeld answers (`_match_events` and `_assign_sides`), so batching, caching, the start-time limit, contested games, duplicate listings, rejection reasons and rebuilds behave exactly as above. No network call is made.

- **Event match.** A candidate game matches when both teams' names match its two outcomes. A single candidate with an exact start more than 90 minutes from Pinnacle's is skipped, since the same teams often play again days later. More than one match is `ambiguous_event`, none is `no_match`.
- **Names.** `team_key()` ignores case, accents, punctuation, spacing and the words in `GENERIC_WORDS` (esports, gaming, team, club, the). Nothing else is ignored and nothing is fuzzy: "MOUZ NXT", "NAVI Junior", "RED Canids Academy" and "ex-INOX Division" are different teams from "MOUZ", "NAVI", "RED Canids" and "INOX Division". In each title's games, a trailing title word from `sports.ESPORTS_TITLE_TAGS` is also ignored, because Kalshi appends one to some names ("DENDELE CS"); a one-word name keeps it.
- **Aliases.** `ESPORTS_TEAM_ALIASES_FILE` (default `data/esports-team-aliases.json`) lists groups of names for the same team, for abbreviations and renames: `{"version": 1, "teams": [["Natus Vincere", "NAVI"]]}`. It is re-read when it changes. A name in two groups, a group with one name, or a malformed file makes the whole file ignored and logged as an error. The matcher's background task checks it every `ALIAS_CHECK_SECONDS` (5); when the loaded aliases change (`TeamAliases.generation`), `check_alias_changes()` drops every esports mapping and rejection and discards answers in flight, so each event is matched again with the new names on its next alert.
- **Stats and logs.** `get_stats()["esports"]` counts `event_checks`, `name_mismatches` and `start_mismatches`. Teams found only in a game too far from Pinnacle's start are rejected as `start_time_mismatch`; any other esports `no_match` is logged at INFO and, for a game Kalshi lists, usually needs an alias.

## Configuration

| Variable | Default | Purpose |
| --- | ---: | --- |
| `SPORTSMELD_API_KEY` | unset | Token; required except in replay mode |
| `SPORTSMELD_BASE_URL` | `https://sportsmeld.arbitragex.pro` | API origin |
| `SPORTSMELD_PLAN` | `bettor` | Your plan: `bettor` (3 requests/s, 2 sources, 50 events per source), `scout` (15, 5, 500) or `custom`. Request pacing and batch size come from the plan (`sportsmeld_plans.py`), never from separate settings |
| `SPORTSMELD_CUSTOM_REQUESTS_PER_SECOND`, `SPORTSMELD_CUSTOM_MAX_SOURCES`, `SPORTSMELD_CUSTOM_MAX_EVENTS_PER_SOURCE` | empty | Required with `custom`: the limits SportsMeld assigned to your token |
| `SPORTSMELD_TIMEOUT_SECONDS` | `10` | Per-request timeout |
| `SPORTSMELD_BATCH_INTERVAL_SECONDS` | `0.5` | How long new events accumulate into one batch |

## Monitoring

```python
stats = await pipeline.get_stats()
stats["matcher"]     # resolved, unmatched, rejections by reason, pending, hit_rate, API call counts
stats["sportsmeld"]  # requests, rate_limited, retries, failures
```

`python scripts/check_sportsmeld.py` checks the token and plan against the live API.

## Maintenance notes

1. Never turn a doubtful SportsMeld answer into a trade. A wrong mapping is a wrong-direction trade; rejecting costs one missed opportunity.
2. Keep Kalshi ticker parsing in `ticker_utils.py`.
3. Report wrong matches to SportsMeld with `python scripts/sportsmeld_feedback.py` (for example `fp --sport soccer --event "A" "B" --event "C" "D"`); reports feed its retraining.
4. Wrong or missing matches for a specific sport usually mean the Kalshi series is not in `HEAD_TO_HEAD_SERIES`, or Kalshi's outcome names for it are unusual.
