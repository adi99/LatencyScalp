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
"""

from __future__ import annotations

import asyncio
import json
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional

from src.matching.normalizer import PinnacleNormalizer
from src.utils.logger import get_logger
from src.venues.fees import QuadraticFeeModel, polymarket_fee_model

logger = get_logger(__name__)

DEFAULT_GAMMA_URL = "https://gamma-api.polymarket.com"
# Gamma rejects some default library user agents.
HTTP_HEADERS = {"User-Agent": "LatencyScalp/1.0 (+market-data)", "Accept": "application/json"}
PAGE_LIMIT = 100


@dataclass(frozen=True)
class PolymarketOutcome:
    name: str
    cleaned: str
    asset_id: str
    condition_id: str
    slug: str
    seconds_delay: float
    tick_size: Optional[float]
    min_size: Optional[float]
    fee: Optional[QuadraticFeeModel]
    is_draw: bool = False
    volume_24h_usd: float = 0.0
    # Position of this outcome in its market's outcome pair: the index of its
    # payout in a resolution (https://docs.polymarket.com/concepts/resolution).
    outcome_index: int = 0


@dataclass(frozen=True)
class PolymarketGame:
    event_id: str
    title: str
    game_id: Optional[int]
    start: datetime
    neg_risk: bool
    outcomes: tuple[PolymarketOutcome, ...]
    series: str = ""

    @property
    def has_draw(self) -> bool:
        return any(outcome.is_draw for outcome in self.outcomes)

    @property
    def teams(self) -> tuple[PolymarketOutcome, ...]:
        return tuple(outcome for outcome in self.outcomes if not outcome.is_draw)


def clean_name(name: str) -> str:
    """Same cleaning the Kalshi matcher applies to Pinnacle names."""
    return PinnacleNormalizer._clean_team_name(name or "")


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
        name=name, cleaned=clean_name(name), asset_id=asset_id,
        condition_id=str(market.get("conditionId") or ""), slug=str(market.get("slug") or ""),
        seconds_delay=_float(market.get("secondsDelay")) or 0.0,
        tick_size=_float(market.get("orderPriceMinTickSize")),
        min_size=_float(market.get("orderMinSize")),
        fee=polymarket_fee_model(market), is_draw=is_draw,
        volume_24h_usd=_float(market.get("volume24hr")) or 0.0, outcome_index=outcome_index,
    )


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
            series=game["series"],
        ))
    return games


class PolymarketCatalog:
    """Periodically refreshed set of open moneyline games, indexed by start hour."""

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
        self._by_hour: Dict[datetime, List[PolymarketGame]] = {}
        self.games: List[PolymarketGame] = []
        self.refreshed_at: Optional[datetime] = None
        self.refresh_failures = 0
        self.ready = asyncio.Event()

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

    async def _refresh_loop(self) -> None:
        while True:
            try:
                await self.refresh()
            except asyncio.CancelledError:
                raise
            except Exception:
                self.refresh_failures += 1
                logger.exception("Polymarket catalog refresh failed; keeping the previous catalog")
            await asyncio.sleep(self.refresh_seconds)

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

    async def refresh(self) -> None:
        games = parse_games(await self.fetch_markets())
        self.load(games)
        logger.info("Polymarket catalog: %d moneyline games", len(games))

    def load(self, games: Iterable[PolymarketGame]) -> None:
        by_hour: Dict[datetime, List[PolymarketGame]] = {}
        games = list(games)
        for game in games:
            by_hour.setdefault(self._hour(game.start), []).append(game)
        self.games, self._by_hour = games, by_hour
        self.refreshed_at = datetime.now(timezone.utc)
        self.ready.set()

    @staticmethod
    def _hour(moment: datetime) -> datetime:
        return moment.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)

    def games_near(self, start: datetime, tolerance: timedelta) -> List[PolymarketGame]:
        """Games whose scheduled start is within ``tolerance`` of ``start``."""
        if start.tzinfo is None:
            start = start.replace(tzinfo=timezone.utc)
        hour = self._hour(start - tolerance)
        found = []
        while hour <= start + tolerance:
            found.extend(
                game for game in self._by_hour.get(hour, ())
                if abs(game.start - start) <= tolerance
            )
            hour += timedelta(hours=1)
        return found
