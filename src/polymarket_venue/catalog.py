"""Polymarket sports moneyline catalog from the Gamma API.

https://docs.polymarket.com/market-data/discover-markets

Two market shapes carry a game winner:

- Two-way games (NBA, NHL, tennis, ...): one market whose ``outcomes`` are the
  two teams; ``clobTokenIds[i]`` is the token that pays if ``outcomes[i]`` wins.
- Three-way games (soccer): a neg-risk event with one Yes/No market per team
  plus a draw market; ``groupItemTitle`` names the team and the Yes token pays.

Each parsed outcome keeps the market's sports matching delay
(``secondsDelay``), tick size and fee schedule, since all three decide whether
a lagging price can actually be taken.

Each game also gets the SportsMeld sport its league plays, so SportsMeld can
match it against Pinnacle events of that sport (``PolymarketMatcher``). Gamma
names leagues, not sports: ``/sports`` lists each league with its series ID
and tags, and a game's event names its series. A league's sport comes from its
sport tag (Soccer, Basketball, ...), from a major-league tag (NBA, NFL, ...)
or, for a few untagged leagues, from ``LEAGUE_SPORTS``. A game whose league
cannot be classified has no sport and is never matched.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional
from zoneinfo import ZoneInfo

from src.utils.logger import get_logger
from src.venues.fees import QuadraticFeeModel, polymarket_fee_model
from .delay import seconds_delay

logger = get_logger(__name__)

DEFAULT_GAMMA_URL = "https://gamma-api.polymarket.com"
# Gamma rejects some default library user agents.
HTTP_HEADERS = {"User-Agent": "LatencyScalp/1.0 (+market-data)", "Accept": "application/json"}
PAGE_LIMIT = 100
# A new sports game on the market stream refreshes the catalog early, but no
# more often than this (a refresh reads many Gamma pages).
EARLY_REFRESH_MIN_SECONDS = 120
# Pinnacle game dates are Eastern Time dates (PinnacleNormalizer); games are
# grouped the same way for SportsMeld.
EASTERN = ZoneInfo("America/New_York")
# Gamma tag slug -> SportsMeld sport. Sport tags, then major leagues that carry
# only their own league tag.
SPORT_TAG_SLUGS: Dict[str, str] = {
    "soccer": "soccer", "basketball": "basketball", "hockey": "ice_hockey", "baseball": "baseball",
    "tennis": "tennis", "volleyball": "volleyball", "rugby": "rugby", "american-football": "american_football",
    "nba": "basketball", "wnba": "basketball", "march-madness": "basketball", "ncaab": "basketball",
    "euroleague": "basketball", "nfl": "american_football", "cfb": "american_football",
    "mlb": "baseball", "nhl": "ice_hockey",
}
# Leagues (Gamma ``/sports`` code) whose tags name no sport.
LEAGUE_SPORTS: Dict[str, str] = {
    "euroleague": "basketball", "nbasl": "basketball", "cbb": "basketball",
    "acn": "soccer", "wbc": "baseball",
}


@dataclass(frozen=True)
class PolymarketOutcome:
    name: str
    asset_id: str
    condition_id: str
    slug: str
    seconds_delay: Optional[float]
    tick_size: Optional[float]
    min_size: Optional[float]
    fee: Optional[QuadraticFeeModel]
    is_draw: bool = False
    volume_24h_usd: float = 0.0
    # Position of this outcome in its market's outcome pair: the index of its
    # payout in a resolution (https://docs.polymarket.com/concepts/resolution).
    outcome_index: int = 0
    settlement_rules: Optional[Dict[str, Any]] = None


@dataclass(frozen=True)
class PolymarketGame:
    event_id: str
    title: str
    game_id: Optional[int]
    start: datetime
    neg_risk: bool
    outcomes: tuple[PolymarketOutcome, ...]
    series: str = ""
    series_id: str = ""
    # SportsMeld sport of the game's league (None: unclassified, never matched).
    sport: Optional[str] = None

    @property
    def game_date_et(self) -> str:
        return self.start.astimezone(EASTERN).date().isoformat()

    @property
    def teams(self) -> tuple[PolymarketOutcome, ...]:
        return tuple(outcome for outcome in self.outcomes if not outcome.is_draw)


def parse_start(value: Any) -> Optional[datetime]:
    """Parse Gamma's ``2026-10-07 23:00:00+00`` and ISO ``...Z`` timestamps."""
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip().replace(" ", "T", 1).replace("Z", "+00:00")
    if re.search(r"[+-]\d\d$", text):
        text += ":00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _json_list(value: Any) -> List[Any]:
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except ValueError:
            return []
        return parsed if isinstance(parsed, list) else []
    return []


def _float(value: Any) -> Optional[float]:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _asset_ids(market: Mapping[str, Any]) -> List[str]:
    # Protocol v2 markets trade position IDs; CTF (v1) markets trade CLOB tokens.
    if str(market.get("version", "")).lower() == "v2" and market.get("positionIds"):
        return [str(token) for token in _json_list(market.get("positionIds"))]
    return [str(token) for token in _json_list(market.get("clobTokenIds"))]


def _tradeable(market: Mapping[str, Any]) -> bool:
    return (
        market.get("enableOrderBook") is not False
        and market.get("acceptingOrders") is not False
        and not market.get("closed")
        and not market.get("archived")
    )


def _outcome(market: Mapping[str, Any], name: str, asset_id: str, *, is_draw: bool,
             outcome_index: int = 0) -> PolymarketOutcome:
    return PolymarketOutcome(
        name=name, asset_id=asset_id,
        condition_id=str(market.get("conditionId") or ""), slug=str(market.get("slug") or ""),
        seconds_delay=seconds_delay(market.get("secondsDelay")),
        tick_size=_float(market.get("orderPriceMinTickSize")),
        min_size=_float(market.get("orderMinSize")),
        fee=polymarket_fee_model(market), is_draw=is_draw,
        volume_24h_usd=_float(market.get("volume24hr")) or 0.0, outcome_index=outcome_index,
        settlement_rules={key: str(market.get(key) or '') for key in
                          ('description', 'resolutionSource', 'question', 'groupItemTitle', 'outcomes', 'conditionId', 'slug')},
    )


def _series_id(event: Mapping[str, Any]) -> str:
    series = event.get("series")
    if isinstance(series, list) and series and isinstance(series[0], Mapping):
        return str(series[0].get("id") or "")
    return ""


def league_sports(leagues: Iterable[Mapping[str, Any]], tag_sports: Mapping[str, str]) -> Dict[str, str]:
    """Series ID -> SportsMeld sport for each Gamma ``/sports`` league that can be classified.

    ``tag_sports`` maps tag IDs to sports. A league tagged with two different
    sports is left out rather than guessed.
    """
    result: Dict[str, str] = {}
    for league in leagues:
        series = str(league.get("series") or "")
        if not series:
            continue
        tags = [tag.strip() for tag in str(league.get("tags") or "").split(",") if tag.strip()]
        sports = {tag_sports[tag] for tag in tags if tag in tag_sports}
        if not sports and league.get("sport") in LEAGUE_SPORTS:
            sports = {LEAGUE_SPORTS[league["sport"]]}
        if len(sports) == 1:
            result[series] = sports.pop()
    return result


def parse_games(markets: Iterable[Mapping[str, Any]]) -> List[PolymarketGame]:
    """Group Gamma moneyline markets into games; skip anything malformed."""
    grouped: Dict[str, Dict[str, Any]] = {}
    for market in markets:
        if not isinstance(market, Mapping) or not _tradeable(market):
            continue
        start = parse_start(market.get("gameStartTime"))
        events = market.get("events") or []
        event = events[0] if events and isinstance(events[0], Mapping) else {}
        event_id = str(event.get("id") or market.get("conditionId") or "")
        names = [str(name) for name in _json_list(market.get("outcomes"))]
        assets = _asset_ids(market)
        if start is None or not event_id or len(names) != 2 or len(assets) != 2:
            continue
        game = grouped.setdefault(event_id, {
            "title": str(event.get("title") or market.get("question") or ""),
            "game_id": event.get("gameId"), "start": start,
            "neg_risk": bool(market.get("negRisk")), "outcomes": [],
            "series": str(event.get("seriesSlug") or ""),
            "series_id": _series_id(event),
        })
        if [name.casefold() for name in names] == ["yes", "no"]:
            title = str(market.get("groupItemTitle") or "").strip()
            if not title:
                continue
            is_draw = title.casefold().startswith("draw") or "draw" in str(market.get("question", "")).casefold()
            game["outcomes"].append(_outcome(market, "Draw" if is_draw else title, assets[0], is_draw=is_draw))
        else:
            game["outcomes"].extend(
                _outcome(market, name, asset, is_draw=False, outcome_index=index)
                for index, (name, asset) in enumerate(zip(names, assets))
            )
    games = []
    for event_id, game in grouped.items():
        outcomes = tuple(game["outcomes"])
        team_count = sum(1 for outcome in outcomes if not outcome.is_draw)
        # A game is usable only as exactly two teams, optionally plus one draw.
        if team_count != 2 or sum(1 for outcome in outcomes if outcome.is_draw) > 1:
            continue
        game_id = game["game_id"]
        games.append(PolymarketGame(
            event_id=event_id, title=game["title"],
            game_id=game_id if isinstance(game_id, int) else None,
            start=game["start"], neg_risk=game["neg_risk"], outcomes=outcomes,
            series=game["series"], series_id=game["series_id"],
        ))
    return games


class PolymarketCatalog:
    """Periodically refreshed set of open moneyline games, each with its league's sport."""

    def __init__(
        self,
        *,
        base_url: str = DEFAULT_GAMMA_URL,
        refresh_seconds: float = 900,
        lookahead_days: float = 8,
        session=None,
        max_pages: int = 200,
    ):
        self.base_url = base_url.rstrip("/")
        self.refresh_seconds = refresh_seconds
        self.lookahead_days = lookahead_days
        self.max_pages = max_pages
        self._session = session
        self._owns_session = session is None
        self._task: Optional[asyncio.Task] = None
        self.games: List[PolymarketGame] = []
        self.refreshed_at: Optional[datetime] = None
        self.refresh_failures = 0
        self.ready = asyncio.Event()
        # Series ID -> SportsMeld sport; kept from the last good /sports read.
        self.league_sport: Dict[str, str] = {}
        # Gamma tag slug -> tag ID, resolved once (tags do not change).
        self._tag_ids: Dict[str, str] = {}
        self._listeners: List[Callable[[], Any]] = []
        self._refresh_requested = asyncio.Event()
        self.early_refreshes = 0

    def on_refresh(self, callback: Callable[[], Any]) -> None:
        """Call ``callback`` after every catalog load (fixtures changed)."""
        self._listeners.append(callback)

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._refresh_loop(), name="polymarket-catalog")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        if self._owns_session and self._session is not None:
            await self._session.close()
            self._session = None

    def request_refresh(self) -> None:
        """Refresh soon (a new game was listed), within EARLY_REFRESH_MIN_SECONDS."""
        self._refresh_requested.set()

    async def _refresh_loop(self) -> None:
        loop = asyncio.get_running_loop()
        while True:
            started = loop.time()
            self._refresh_requested.clear()
            try:
                await self.refresh()
            except asyncio.CancelledError:
                raise
            except Exception:
                self.refresh_failures += 1
                logger.exception("Polymarket catalog refresh failed; keeping the previous catalog")
            # Wait for the regular refresh, or an early request after the minimum gap.
            await asyncio.sleep(min(EARLY_REFRESH_MIN_SECONDS, self.refresh_seconds))
            remaining = self.refresh_seconds - (loop.time() - started)
            if remaining > 0:
                try:
                    await asyncio.wait_for(self._refresh_requested.wait(), timeout=remaining)
                    self.early_refreshes += 1
                except asyncio.TimeoutError:
                    pass

    def _http(self):
        if self._session is None:
            import aiohttp

            self._session = aiohttp.ClientSession(
                headers=HTTP_HEADERS, timeout=aiohttp.ClientTimeout(total=30),
            )
        return self._session

    async def fetch_markets(self, now: Optional[datetime] = None) -> List[Dict[str, Any]]:
        """Open moneyline markets whose end date falls in the lookahead window.

        Gamma has no game-start filter; a market's end date is at or after its
        game, so ``end_date_min=now - 1 day`` keeps games already in play.
        """
        now = now or datetime.now(timezone.utc)
        params = {
            "sports_market_types": "moneyline", "closed": "false", "limit": str(PAGE_LIMIT),
            "end_date_min": (now - timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "end_date_max": (now + timedelta(days=self.lookahead_days)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        markets: List[Dict[str, Any]] = []
        cursor = None
        for _ in range(self.max_pages):
            query = dict(params, **({"after_cursor": cursor} if cursor else {}))
            async with self._http().get(f"{self.base_url}/markets/keyset", params=query) as response:
                response.raise_for_status()
                page = await response.json()
            markets.extend(page.get("markets") or [])
            cursor = page.get("next_cursor")
            if not cursor:
                break
        else:
            logger.warning("Polymarket catalog stopped at %d pages; some games are missing", self.max_pages)
        return markets

    async def _get_json(self, path: str, params: Optional[Dict[str, str]] = None) -> Any:
        async with self._http().get(f"{self.base_url}{path}", params=params) as response:
            response.raise_for_status()
            return await response.json()

    async def fetch_league_sports(self) -> Dict[str, str]:
        """Series ID -> SportsMeld sport for every league Gamma lists."""
        for slug in SPORT_TAG_SLUGS:
            if slug in self._tag_ids:
                continue
            try:
                tag = await self._get_json(f"/tags/slug/{slug}")
            except Exception as error:
                logger.warning("Polymarket tag %s unavailable (retried next refresh): %s", slug, error)
                continue
            if isinstance(tag, Mapping) and tag.get("id") is not None:
                self._tag_ids[slug] = str(tag["id"])
        tag_sports = {tag_id: SPORT_TAG_SLUGS[slug] for slug, tag_id in self._tag_ids.items()}
        leagues = await self._get_json("/sports")
        return league_sports(leagues if isinstance(leagues, list) else [], tag_sports)

    async def refresh(self) -> None:
        markets = await self.fetch_markets()
        try:
            self.league_sport = await self.fetch_league_sports()
        except Exception as error:
            # Keep the last classification; a game without one is never matched.
            logger.warning("Polymarket league sports unavailable; keeping %d known: %s",
                           len(self.league_sport), error)
        games = [dataclasses.replace(game, sport=self.league_sport.get(game.series_id))
                 for game in parse_games(markets)]
        self.load(games)
        logger.info("Polymarket catalog: %d moneyline games (%d with a known sport)",
                    len(games), sum(1 for game in games if game.sport))

    def load(self, games: Iterable[PolymarketGame]) -> None:
        self.games = list(games)
        self.refreshed_at = datetime.now(timezone.utc)
        self.ready.set()
        for callback in list(self._listeners):
            try:
                callback()
            except Exception:
                logger.exception("Polymarket catalog listener failed")
