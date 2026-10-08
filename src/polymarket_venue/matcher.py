"""Match a normalized Pinnacle event to one Polymarket game through SportsMeld.

Polymarket games are matched exactly like Kalshi games: by the SportsMeld API
(``SportsMeldMatcher``), never by local name heuristics, and with no fallback.
``PolymarketFixtureIndex`` presents the Gamma catalog as SportsMeld fixtures
(per sport and Eastern-time game date), so the same safeguards apply: events
are resolved in background batches and never on the odds path, and every
doubtful answer (no match, several matches, a same-teams doubleheader that
start times cannot separate, a draw/no-draw mismatch, either team's outcome
unclear) is rejected. A wrong mapping here is a wrong-direction trade.

While SportsMeld is unreachable, events stay pending and nothing is traded on
Polymarket.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Optional, Tuple

from src.matching.market_index import KalshiFixture
from src.matching.sportsmeld_client import SportsMeldClient
from src.matching.sportsmeld_matcher import DUPLICATE_LISTING, MATCHED, SportsMeldMatcher
from src.venues.tickers import polymarket_ticker

from .catalog import PolymarketCatalog, PolymarketGame, PolymarketOutcome

POLYMARKET_SOURCE = "polymarket"
EVENT_PREFIX = "PMEV-"


@dataclass(frozen=True)
class PolymarketMatch:
    game: PolymarketGame
    outcomes: Dict[str, PolymarketOutcome]  # pinnacle role -> outcome


class PolymarketFixtureIndex:
    """The catalog as SportsMeld fixtures: one per game with a known sport.

    Fixtures use the shared ``KalshiFixture`` shape: ``event_ticker`` is the
    Polymarket event ID (prefixed), the outcomes map each team name to its
    ``PM-`` ticker, and a draw outcome is the tie. Rebuilt on every catalog
    refresh.
    """

    def __init__(self, catalog: PolymarketCatalog):
        self.catalog = catalog
        self.fixtures: Dict[Tuple[str, str], List[KalshiFixture]] = {}
        # Tickers of every listed outcome: a mapping is used only while listed.
        self.market_metadata: Dict[str, PolymarketOutcome] = {}
        self._games: Dict[str, PolymarketGame] = {}

    def rebuild(self) -> None:
        fixtures: Dict[Tuple[str, str], List[KalshiFixture]] = {}
        listed: Dict[str, PolymarketOutcome] = {}
        games: Dict[str, PolymarketGame] = {}
        for game in self.catalog.games:
            teams = game.teams
            draws = [outcome for outcome in game.outcomes if outcome.is_draw]
            if not game.sport or len(teams) != 2 or len(draws) > 1:
                continue
            event_ticker = EVENT_PREFIX + game.event_id
            fixture = KalshiFixture(
                event_ticker=event_ticker, sport=game.sport, series_ticker=game.series or "polymarket",
                game_date_et=game.game_date_et,
                outcomes=tuple((outcome.name, polymarket_ticker(outcome.asset_id)) for outcome in teams),
                tie_ticker=polymarket_ticker(draws[0].asset_id) if draws else None,
                start_time_utc=game.start, start_time_exact=True,
            )
            fixtures.setdefault((game.sport, fixture.game_date_et), []).append(fixture)
            games[event_ticker] = game
            for outcome in game.outcomes:
                listed[polymarket_ticker(outcome.asset_id)] = outcome
        self.fixtures, self.market_metadata, self._games = fixtures, listed, games

    def get_fixtures(self, sport: str, game_date_et: str) -> List[KalshiFixture]:
        return list(self.fixtures.get((sport, game_date_et), ()))

    def game(self, event_ticker: str) -> Optional[PolymarketGame]:
        return self._games.get(event_ticker)


class PolymarketMatcher:
    """Resolve Pinnacle events to Polymarket outcomes via SportsMeld; cached per event."""

    def __init__(
        self, catalog: PolymarketCatalog, client: SportsMeldClient, *,
        max_events_per_source: int = 50, batch_interval_seconds: float = 0.5,
        mapping_ttl_seconds: float = 86400.0,
        **matcher_options: Any,
    ):
        self.catalog = catalog
        self.client = client
        self.fixtures = PolymarketFixtureIndex(catalog)
        self.sportsmeld = SportsMeldMatcher(
            self.fixtures, client,
            max_events_per_source=max_events_per_source, batch_interval_seconds=batch_interval_seconds,
            mapping_ttl_seconds=mapping_ttl_seconds,
            venue_source=POLYMARKET_SOURCE, venue_label="Polymarket", **matcher_options,
        )
        catalog.on_refresh(self._on_catalog_refresh)
        if catalog.ready.is_set():
            self.fixtures.rebuild()

    def _on_catalog_refresh(self) -> None:
        self.fixtures.rebuild()
        self.sportsmeld.on_index_refreshed()

    def match(self, normalized: Mapping[str, Any]) -> Tuple[Optional[PolymarketMatch], str]:
        """Return ``(match, "matched")`` or ``(None, reason)``; never does I/O.

        An event seen for the first time is queued for SportsMeld and reported
        as ``pending``; later alerts for it get the answer.
        """
        if not self.catalog.ready.is_set():
            return None, "catalog_not_ready"
        required = ("event_id", "sport", "game_date_et", "home_name_original", "away_name_original")
        if any(not normalized.get(key) for key in required):
            return None, "incomplete_event"
        status, resolution = self.sportsmeld.lookup(dict(normalized))
        if status != MATCHED or resolution is None:
            if self.sportsmeld.duplicate_of(normalized["event_id"]) is not None:
                return None, DUPLICATE_LISTING
            return None, status
        game = self.fixtures.game(resolution.event_ticker)
        listed = self.fixtures.market_metadata
        roles = {"home": resolution.home_ticker, "away": resolution.away_ticker}
        if resolution.tie_ticker:
            roles["draw"] = resolution.tie_ticker
        if game is None or any(ticker not in listed for ticker in roles.values()):
            return None, "no_match"
        return PolymarketMatch(game=game, outcomes={role: listed[ticker] for role, ticker in roles.items()}), MATCHED

    def on_resolved(self, callback) -> None:
        """Register ``callback(event_id)``, called the moment SportsMeld matches an event."""
        self.sportsmeld.on_resolved(callback)

    async def start(self) -> None:
        await self.sportsmeld.start()

    async def stop(self) -> None:
        await self.sportsmeld.stop()

    def get_stats(self) -> Dict[str, Any]:
        return self.sportsmeld.get_stats()
