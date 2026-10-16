"""Budgeted fixture discovery. Never publishes odds or authorizes an entry."""
import asyncio
from datetime import datetime, timedelta, timezone

from src.matching.normalizer import PinnacleNormalizer
from src.matching.sports import PINNODDS_SPORTSMELD_SPORTS
from src.pinnacle.sport_board import PinnoddsSportBoard
from src.utils.logger import get_logger

logger = get_logger(__name__)


def fixture_identity(row, sport_id, now):
    """Use the hot path's date/identity contract, without manufacturing fair odds."""
    if not isinstance(row, dict) or row.get("special") or row.get("special_category"):
        return None
    event_id = row.get("event_id", row.get("id"))
    home, away = row.get("home"), row.get("away")
    if (isinstance(event_id, bool) or not isinstance(event_id, (str, int))
            or not str(event_id).strip() or not isinstance(home, str) or not home.strip()
            or not isinstance(away, str) or not away.strip() or home == away):
        return None
    count = PinnoddsSportBoard._event_outcome_count(row)
    sport = PINNODDS_SPORTSMELD_SPORTS.get(sport_id)
    try:
        raw = row.get("starts", row.get("start_ts"))
        start = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if start.tzinfo is None:
            return None
        start, date = PinnacleNormalizer._parse_timestamp_sync(raw)
    except (ValueError, TypeError, AttributeError):
        return None
    if count is None or sport is None or not now - timedelta(hours=4) <= start <= now + timedelta(hours=24):
        return None
    return dict(event_id=str(event_id), sport=sport, starts_utc=start,
                game_date_et=date, home_name_original=home, away_name_original=away,
                is_three_way_market=count == 3 or sport_id == 1)


class MarketWarmup:
    """One bounded worker; all REST calls share the source's existing allowance."""
    def __init__(self, *, base_url, api_key, budget, sports, matchers,
                 polymarket=None, recurring=False):
        self.boards = [PinnoddsSportBoard(base_url, api_key, budget, sport_id=sport,
                                        event_type=kind)
                       for kind in ("prematch", "live") for sport in sorted(set(sports))]
        self.matchers = matchers
        self.polymarket = polymarket
        self.recurring = recurring
        self.task = None
        self.stats = dict(passes=0, queued=0, pending=0, timeouts=0)

    async def pass_once(self):
        if self.polymarket:
            # Do not resolve against an empty startup catalog and cache a miss.
            await self.polymarket.catalog.ready.wait()
        identities = {}
        for board in self.boards:
            if await board.refresh():
                for row in board.events:
                    identity = fixture_identity(row, board.sport_id, datetime.now(timezone.utc))
                    if identity and len(identities) < 5000:
                        identities[identity["event_id"]] = identity
                        # Publish progress as each board arrives; a later slow
                        # sport must not throw away already discovered fixtures.
                        for matcher in self.matchers:
                            matcher.warm(identity)
                        self.stats["queued"] = len(identities)
        if self.polymarket:
            now = datetime.now(timezone.utc)
            for game in self.polymarket.catalog.games:
                if now - timedelta(hours=4) <= game.start <= now + timedelta(hours=1):
                    await self.polymarket.stream.subscribe(
                        [outcome.asset_id for outcome in game.outcomes], game_start=game.start)
        self.stats["queued"] = len(identities)
        # Existing resolver owns the requests, including retries and identity fences.
        for _ in range(100):
            pending = sum(m.is_pending(key) for m in self.matchers for key in identities)
            self.stats["pending"] = pending
            if not pending:
                break
            await asyncio.sleep(.1)
        self.stats["passes"] += 1
        if self.polymarket:
            self.stats["polymarket_snapshot_assets"] = len(self.polymarket.stream.books.ready)
        logger.info("Market discovery warmup: %s", self.stats)

    async def _bounded_pass(self):
        try:
            await asyncio.wait_for(self.pass_once(), 30)
        except asyncio.TimeoutError:
            self.stats["timeouts"] += 1
            logger.warning("Market warmup deadline reached; normal readiness checks remain required")
        except Exception:
            logger.exception("Market warmup failed; discovery remains available on demand")

    async def start(self):
        if self.task is not None:
            return
        self.task = asyncio.create_task(self._run(), name="market-warmup")

    async def _run(self):
        await self._bounded_pass()
        while self.recurring:
            await asyncio.sleep(300)
            await self._bounded_pass()

    async def stop(self):
        if self.task is not None:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
            self.task = None
        for board in self.boards:
            await board.stop()
