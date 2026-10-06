"""Match a normalized Pinnacle event to one Polymarket game.

Polymarket names teams its own way ("Mavericks" for Pinnacle's "Dallas
Mavericks"), so names are compared by tokens after the same cleaning the
Kalshi matcher uses. Like the rest of the bot this fails closed: a game must
start within the tolerance, both teams must match distinct outcomes, the
outcome structure must agree (draw or no draw), and exactly one game may
qualify. Anything else is reported with a reason and not observed.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Dict, Mapping, Optional, Tuple

from .catalog import PolymarketCatalog, PolymarketGame, PolymarketOutcome, clean_name, parse_start

MIN_NAME_SCORE = 0.6
# Generic words that do not identify a team on their own.
STOPWORDS = frozenset({"fc", "cf", "sc", "ac", "afc", "club", "de", "the", "united", "city", "w", "women"})
# Markers of a different squad of the same club. Both names must carry the
# same ones: "Arsenal" is not "Arsenal W", "Arsenal U21" or "Real Madrid II".
WOMEN_MARKERS = frozenset({"w", "women", "womens", "ladies", "fem", "femenino", "feminino", "feminine"})
RESERVE_MARKERS = frozenset({"ii", "b", "reserve", "reserves", "res", "jong"})
YOUTH_MARKER = re.compile(r"u\d{2}")
# Club words that tell two clubs of one city apart ("Manchester United" vs
# "Manchester City"). Either may be omitted, but they may not conflict.
CLUB_WORDS = frozenset({"united", "city"})


def _squad(tokens: set) -> frozenset:
    return frozenset(
        "women" if token in WOMEN_MARKERS else token
        for token in tokens
        if token in WOMEN_MARKERS or token in RESERVE_MARKERS or YOUTH_MARKER.fullmatch(token)
    )


@dataclass(frozen=True)
class PolymarketMatch:
    game: PolymarketGame
    outcomes: Dict[str, PolymarketOutcome]  # pinnacle role -> outcome


def name_score(pinnacle: str, polymarket: str) -> float:
    """1.0 for equal names, 0.9 when one name's tokens contain the other's,
    otherwise the token overlap (Jaccard). Generic tokens are ignored.
    Names of different squads, or with conflicting club words, score 0."""
    if not pinnacle or not polymarket:
        return 0.0
    if pinnacle == polymarket:
        return 1.0
    left_all, right_all = set(pinnacle.split()), set(polymarket.split())
    if _squad(left_all) != _squad(right_all):
        return 0.0
    left_club, right_club = left_all & CLUB_WORDS, right_all & CLUB_WORDS
    if left_club and right_club and left_club != right_club:
        return 0.0
    left ={token for token in pinnacle.split() if token not in STOPWORDS} or set(pinnacle.split())
    right = {token for token in polymarket.split() if token not in STOPWORDS} or set(polymarket.split())
    if left <= right or right <= left:
        return 0.9
    return len(left & right) / len(left | right)


def _assign(home: str, away: str, game: PolymarketGame) -> Optional[Tuple[PolymarketOutcome, PolymarketOutcome]]:
    first, second = game.teams
    straight = min(name_score(home, first.cleaned), name_score(away, second.cleaned))
    crossed = min(name_score(home, second.cleaned), name_score(away, first.cleaned))
    if max(straight, crossed) < MIN_NAME_SCORE or straight == crossed:
        return None
    return (first, second) if straight > crossed else (second, first)


class PolymarketMatcher:
    """Resolve Pinnacle events against the catalog, caching per event."""

    def __init__(self, catalog: PolymarketCatalog, *, start_tolerance_minutes: float = 30):
        self.catalog = catalog
        self.tolerance = timedelta(minutes=start_tolerance_minutes)
        self._cache: Dict[str, Tuple[datetime, Optional[PolymarketMatch], str]] = {}

    def match(self, normalized: Mapping) -> Tuple[Optional[PolymarketMatch], str]:
        """Return ``(match, "matched")`` or ``(None, reason)``."""
        if not self.catalog.ready.is_set():
            return None, "catalog_not_ready"
        event_id = str(normalized.get("event_id") or "")
        cached = self._cache.get(event_id)
        if cached and cached[0] == self.catalog.refreshed_at:
            return cached[1], cached[2]
        result = self._resolve(normalized)
        if event_id:
            self._cache[event_id] = (self.catalog.refreshed_at, *result)
            if len(self._cache) > 20000:
                self._cache.pop(next(iter(self._cache)))
        return result

    def _resolve(self, normalized: Mapping) -> Tuple[Optional[PolymarketMatch], str]:
        start = normalized.get("starts_utc")
        if isinstance(start, str):
            start = parse_start(start)
        if not isinstance(start, datetime):
            return None, "missing_start_time"
        if start.tzinfo is None:
            start = start.replace(tzinfo=timezone.utc)
        home = clean_name(normalized.get("home_name_original") or normalized.get("home_name_cleaned") or "")
        away = clean_name(normalized.get("away_name_original") or normalized.get("away_name_cleaned") or "")
        three_way = bool(normalized.get("is_three_way_market"))
        candidates = []
        for game in self.catalog.games_near(start, self.tolerance):
            assigned = _assign(home, away, game)
            if assigned is None:
                continue
            if game.has_draw != three_way:
                return None, "outcome_structure_mismatch"
            candidates.append((game, assigned))
        if not candidates:
            return None, "no_match"
        if len(candidates) > 1:
            return None, "ambiguous_match"
        game, (home_outcome, away_outcome) = candidates[0]
        outcomes = {"home": home_outcome, "away": away_outcome}
        if three_way:
            outcomes["draw"] = next(outcome for outcome in game.outcomes if outcome.is_draw)
        return PolymarketMatch(game=game, outcomes=outcomes), "matched"
