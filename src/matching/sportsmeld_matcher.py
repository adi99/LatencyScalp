"""
Stage 3: Match Pinnacle events to Kalshi games with the SportsMeld API.

SportsMeld decides which Kalshi game a Pinnacle event is, and which Kalshi
outcome each Pinnacle team is. It is a remote, rate-limited service, so it is
never called on the odds hot path:

- ``lookup()`` answers from memory. An event seen for the first time is queued
  and reported as pending.
- A background task batches queued events per sport and game date, asks
  SportsMeld, validates the answer, and stores the ticker mapping.

Every doubtful answer (no match, more than one match, a doubleheader that
cannot be told apart, an unclear side) is rejected. A wrong mapping here is a
wrong-direction trade.
"""

import asyncio
import math
import re
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple

from src.utils.logger import get_logger
from .market_index import KalshiFixture
from .sportsmeld_client import (
    SportsMeldAuthError,
    SportsMeldClient,
    SportsMeldError,
    SportsMeldRequestError,
)

logger = get_logger(__name__)

MATCHED = "matched"
PENDING = "pending"
NO_MATCH = "no_match"

PINNACLE_SOURCE = "pinnacle"
KALSHI_SOURCE = "kalshi"

# SportsMeld accepts letters, digits, spaces and - . ' & ( ) , / : in names.
_DISALLOWED_NAME_CHARS = re.compile(r"[^\w\s\-.'&(),/:]|_")
MAX_NAME_LENGTH = 500

# Same-day games between the same teams are told apart by start time: the
# chosen game must start within the max delta of Pinnacle's start and be
# closer than the runner-up by at least the margin.
DOUBLEHEADER_MAX_START_DELTA_SECONDS = 5400.0
DOUBLEHEADER_MIN_MARGIN_SECONDS = 1800.0


@dataclass(frozen=True)
class EventIdentity:
    """What makes two Pinnacle updates the same game with the same roles."""

    event_id: str
    sport: str
    starts_utc: Optional[datetime]
    home_name: str
    away_name: str
    is_three_way: bool


@dataclass(frozen=True)
class PendingEvent:
    identity: EventIdentity
    sport: str
    game_date_et: str


@dataclass(frozen=True)
class Resolution:
    """The Kalshi tickers for one Pinnacle event."""

    identity: EventIdentity
    event_ticker: str
    home_ticker: str
    away_ticker: str
    tie_ticker: Optional[str]
    resolved_at: float


def sanitize_name(name: Any) -> str:
    """Reduce a team or player name to the characters SportsMeld accepts."""
    cleaned = _DISALLOWED_NAME_CHARS.sub(" ", str(name or ""))
    return " ".join(cleaned.split())[:MAX_NAME_LENGTH].strip()


def _chunks(rows: List[Any], size: int) -> Iterable[List[Any]]:
    for start in range(0, len(rows), size):
        yield rows[start:start + size]


class SportsMeldMatcher:
    """Resolve Pinnacle events to Kalshi tickers through SportsMeld."""

    def __init__(
        self,
        market_index,
        client: SportsMeldClient,
        *,
        max_events_per_source: int = 50,
        batch_interval_seconds: float = 1.0,
        no_match_retry_seconds: float = 3600.0,
        mapping_ttl_seconds: float = 86400.0,
        max_failure_backoff_seconds: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        """
        Args:
            market_index: KalshiMarketIndex providing fixtures and metadata
            client: SportsMeld API client
            max_events_per_source: Plan limit on events per source per request
            batch_interval_seconds: How long new events accumulate into a batch
            no_match_retry_seconds: How long an unmatched event waits before retry
            mapping_ttl_seconds: How long a resolved mapping is trusted
            max_failure_backoff_seconds: Longest wait between retries after API failures
            clock: Monotonic clock (injectable for tests)
        """
        self._index = market_index
        self._client = client
        self._max_events_per_source = max_events_per_source
        self._batch_interval = batch_interval_seconds
        self._no_match_retry = no_match_retry_seconds
        self._mapping_ttl = mapping_ttl_seconds
        self._max_failure_backoff = max_failure_backoff_seconds
        self._clock = clock

        # Pinnacle event id -> state. An event id is in at most one of these.
        self._resolved: Dict[str, Resolution] = {}
        self._no_match: Dict[str, Tuple[EventIdentity, float]] = {}
        self._pending: Dict[str, PendingEvent] = {}

        self._task: Optional[asyncio.Task] = None
        self._wake: Optional[asyncio.Event] = None
        self._consecutive_failures = 0
        self._index_generation = 0

        self.stats: Dict[str, Any] = {
            "lookups": 0,
            "hits": 0,
            "pending_returned": 0,
            "no_match_returned": 0,
            "resolved": 0,
            "unmatched": 0,
            "event_calls": 0,
            "name_calls": 0,
            "api_failures": 0,
            "rejections": defaultdict(int),
        }

    # ------------------------------------------------------------------
    # Hot path
    # ------------------------------------------------------------------

    def lookup(self, normalized: Dict[str, Any]) -> Tuple[str, Optional[Resolution]]:
        """
        Return the mapping for a normalized Pinnacle event without any I/O.

        Returns:
            (MATCHED, resolution), (NO_MATCH, None) for an event SportsMeld
            could not match, or (PENDING, None) for an event queued for
            resolution.
        """
        identity = self._identity(normalized)
        now = self._clock()
        self.stats["lookups"] += 1

        resolution = self._resolved.get(identity.event_id)
        if resolution is not None:
            if (
                resolution.identity == identity
                and now - resolution.resolved_at < self._mapping_ttl
                and self._still_listed(resolution)
            ):
                self.stats["hits"] += 1
                return MATCHED, resolution
            # Rescheduled, roles changed, expired, or the market closed.
            del self._resolved[identity.event_id]

        rejected = self._no_match.get(identity.event_id)
        if rejected is not None:
            rejected_identity, retry_at = rejected
            if rejected_identity == identity and now < retry_at:
                self.stats["no_match_returned"] += 1
                return NO_MATCH, None
            del self._no_match[identity.event_id]

        self._pending[identity.event_id] = PendingEvent(
            identity=identity,
            sport=normalized["sport"],
            game_date_et=normalized["game_date_et"],
        )
        self.stats["pending_returned"] += 1
        if self._wake is not None:
            self._wake.set()
        return PENDING, None

    def is_pending(self, event_id: Any) -> bool:
        """Return True while an event is queued for SportsMeld resolution."""
        return str(event_id) in self._pending

    @staticmethod
    def _identity(normalized: Dict[str, Any]) -> EventIdentity:
        starts = normalized.get("starts_utc")
        if isinstance(starts, datetime):
            if starts.tzinfo is None:
                starts = starts.replace(tzinfo=timezone.utc)
            starts = starts.astimezone(timezone.utc)
        else:
            starts = None
        return EventIdentity(
            event_id=str(normalized["event_id"]),
            sport=str(normalized["sport"]),
            starts_utc=starts,
            home_name=str(normalized["home_name_original"]),
            away_name=str(normalized["away_name_original"]),
            is_three_way=bool(normalized.get("is_three_way_market", False)),
        )

    def _still_listed(self, resolution: Resolution) -> bool:
        """A mapping is only usable while all of its markets are in the index."""
        listed = self._index.market_metadata
        tickers = [resolution.home_ticker, resolution.away_ticker]
        if resolution.tie_ticker:
            tickers.append(resolution.tie_ticker)
        return all(ticker in listed for ticker in tickers)

    # ------------------------------------------------------------------
    # Background resolution
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Start the background resolution task."""
        if self._task is not None:
            return
        self._wake = asyncio.Event()
        if self._pending:
            self._wake.set()
        self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        """Stop the background resolution task."""
        task, self._task = self._task, None
        if task is None:
            return
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    async def _run(self) -> None:
        while True:
            await self._wake.wait()
            # Let a burst of new events accumulate into one batch.
            await asyncio.sleep(self._batch_interval)
            self._wake.clear()
            try:
                await self.resolve_pending_once()
            except asyncio.CancelledError:
                raise
            except Exception as error:
                self._consecutive_failures += 1
                logger.error(f"SportsMeld resolution pass failed: {error}", exc_info=True)

            if self._pending:
                if self._consecutive_failures:
                    await asyncio.sleep(self._failure_backoff())
                self._wake.set()

    def _failure_backoff(self) -> float:
        # Apply the cap before exponentiation, even after a prolonged outage.
        if (
            self._max_failure_backoff <= 1.0
            or self._consecutive_failures >= math.log2(self._max_failure_backoff)
        ):
            return self._max_failure_backoff
        return 2.0 ** self._consecutive_failures

    async def resolve_pending_once(self) -> None:
        """Resolve every queued event once, grouped by sport and game date."""
        self._prune()

        groups: Dict[Tuple[str, str], List[PendingEvent]] = defaultdict(list)
        for event in list(self._pending.values()):
            groups[(event.sport, event.game_date_et)].append(event)

        failed = False
        for (sport, game_date_et), events in groups.items():
            index_generation = self._index_generation
            try:
                await self._resolve_group(sport, game_date_et, events)
            except SportsMeldRequestError as error:
                if index_generation != self._index_generation:
                    continue  # Retry against the refreshed index; this failure is obsolete.
                # The same payload would be refused again, so do not keep it queued.
                logger.error(
                    f"SportsMeld rejected the {sport} {game_date_et} request: {error}"
                )
                for event in events:
                    if self.is_pending(event.identity.event_id):
                        self._reject(event, "request_rejected")
            except SportsMeldError as error:
                failed = True
                self.stats["api_failures"] += 1
                if isinstance(error, SportsMeldAuthError):
                    logger.critical(
                        f"SportsMeld refused the API token; no events can be matched: {error}"
                    )
                else:
                    logger.warning(
                        f"SportsMeld unavailable; {len(self._pending)} events stay queued: {error}"
                    )
                # The remaining groups would hit the same outage.
                break

        self._consecutive_failures = self._consecutive_failures + 1 if failed else 0

    async def _resolve_group(
        self,
        sport: str,
        game_date_et: str,
        events: List[PendingEvent],
    ) -> None:
        index_generation = self._index_generation
        sendable: List[PendingEvent] = []
        for event in events:
            if sanitize_name(event.identity.home_name) and sanitize_name(event.identity.away_name):
                sendable.append(event)
            else:
                self._reject(event, "unusable_name")

        candidates = self._candidate_groups(self._index.get_fixtures(sport, game_date_et))
        if not candidates:
            for event in sendable:
                self._reject(event, "no_kalshi_fixture")
            return
        if not sendable:
            return

        matches = await self._match_events(sport, sendable, candidates)
        if index_generation != self._index_generation:
            return  # Leave events pending for resolution against the new index.

        for event in sendable:
            matched = matches.get(event.identity.event_id, set())
            if not matched:
                self._reject(event, "no_match")
                continue
            if len(matched) > 1:
                self._reject(event, "ambiguous_event")
                continue

            fixture = self._select_fixture(event, candidates[next(iter(matched))])
            if fixture is None:
                self._reject(event, "ambiguous_doubleheader")
                continue
            if event.identity.is_three_way != (fixture.tie_ticker is not None):
                self._reject(event, "market_type_mismatch")
                continue

            try:
                sides = await self._assign_sides(event, fixture, sport)
            except SportsMeldRequestError as error:
                logger.error(
                    f"SportsMeld rejected the side request for {fixture.event_ticker}: {error}"
                )
                sides = None
            if index_generation != self._index_generation:
                return  # Do not publish a mapping from an obsolete fixture set.
            if sides is None:
                self._reject(event, "side_assignment")
                continue

            self._accept(event, fixture, home_ticker=sides[0], away_ticker=sides[1])

    @staticmethod
    def _candidate_groups(
        fixtures: List[KalshiFixture],
    ) -> Dict[str, List[KalshiFixture]]:
        """
        Group fixtures that SportsMeld could not tell apart by name.

        Two games between identically named sides on one date (a doubleheader,
        or men's and women's teams of one school) are sent as one candidate
        and separated afterwards by start time.

        Returns:
            Representative event ticker -> fixtures sharing its names
        """
        by_names: Dict[Tuple[frozenset, bool], List[KalshiFixture]] = defaultdict(list)
        for fixture in fixtures:
            names = [sanitize_name(name) for name in fixture.outcome_names]
            if not all(names) or names[0].casefold() == names[1].casefold():
                continue
            key = (frozenset(name.casefold() for name in names), fixture.tie_ticker is not None)
            by_names[key].append(fixture)
        return {group[0].event_ticker: group for group in by_names.values()}

    async def _match_events(
        self,
        sport: str,
        events: List[PendingEvent],
        candidates: Dict[str, List[KalshiFixture]],
    ) -> Dict[str, Set[str]]:
        """
        Ask SportsMeld which candidate each event is.

        Returns:
            Pinnacle event id -> representative event tickers it was matched to
        """
        pinnacle_rows = []
        for event in events:
            row = {
                "id": event.identity.event_id,
                "left": sanitize_name(event.identity.home_name),
                "right": sanitize_name(event.identity.away_name),
            }
            if event.identity.starts_utc is not None:
                row["timestamp"] = int(event.identity.starts_utc.timestamp())
            pinnacle_rows.append(row)

        kalshi_rows = []
        for representative, group in candidates.items():
            fixture = group[0]
            left, right = (sanitize_name(name) for name in fixture.outcome_names)
            row = {"id": representative, "left": left, "right": right}
            # A shared candidate stands for games at different times, so it
            # must not be excluded by SportsMeld's time window.
            if len(group) == 1 and fixture.start_time_utc is not None:
                row["timestamp"] = int(fixture.start_time_utc.timestamp())
            kalshi_rows.append(row)

        matches: Dict[str, Set[str]] = defaultdict(set)
        for pinnacle_chunk in _chunks(pinnacle_rows, self._max_events_per_source):
            pinnacle_ids = {row["id"] for row in pinnacle_chunk}
            for kalshi_chunk in _chunks(kalshi_rows, self._max_events_per_source):
                kalshi_ids = {row["id"] for row in kalshi_chunk}
                self.stats["event_calls"] += 1
                response = await self._client.match_events(
                    sport,
                    [
                        {"name": PINNACLE_SOURCE, "events": pinnacle_chunk},
                        {"name": KALSHI_SOURCE, "events": kalshi_chunk},
                    ],
                )
                for pinnacle_id, kalshi_id in self._clusters(response):
                    if pinnacle_id in pinnacle_ids and kalshi_id in kalshi_ids:
                        matches[pinnacle_id].add(kalshi_id)
        return matches

    @staticmethod
    def _clusters(response: Dict[str, Any]) -> Iterable[Tuple[str, str]]:
        """Yield (pinnacle id, kalshi id) for each well-formed matched cluster."""
        for cluster in response.get("matched") or []:
            ids: Dict[str, List[str]] = defaultdict(list)
            for row in (cluster or {}).get("events") or []:
                ids[str(row.get("source"))].append(str(row.get("id")))
            if len(ids[PINNACLE_SOURCE]) == 1 and len(ids[KALSHI_SOURCE]) == 1:
                yield ids[PINNACLE_SOURCE][0], ids[KALSHI_SOURCE][0]

    @staticmethod
    def _select_fixture(
        event: PendingEvent,
        group: List[KalshiFixture],
    ) -> Optional[KalshiFixture]:
        """Pick the game from a same-names group, or None when it is unclear."""
        if len(group) == 1:
            return group[0]

        starts = event.identity.starts_utc
        if starts is None or not all(
            fixture.start_time_exact and fixture.start_time_utc is not None
            for fixture in group
        ):
            return None

        ranked = sorted(
            group,
            key=lambda fixture: abs((fixture.start_time_utc - starts).total_seconds()),
        )
        best_delta = abs((ranked[0].start_time_utc - starts).total_seconds())
        second_delta = abs((ranked[1].start_time_utc - starts).total_seconds())
        if best_delta > DOUBLEHEADER_MAX_START_DELTA_SECONDS:
            return None
        if second_delta - best_delta < DOUBLEHEADER_MIN_MARGIN_SECONDS:
            return None
        return ranked[0]

    async def _assign_sides(
        self,
        event: PendingEvent,
        fixture: KalshiFixture,
        sport: str,
    ) -> Optional[Tuple[str, str]]:
        """
        Decide which Kalshi outcome is Pinnacle's home team and which is away.

        Both teams are checked independently and must land on different
        outcomes; the away side is never inferred by elimination.

        Returns:
            (home ticker, away ticker), or None when either side is unclear
        """
        names = [sanitize_name(name) for name in fixture.outcome_names]
        home = await self._client.match_names(
            sanitize_name(event.identity.home_name), names, sport
        )
        self.stats["name_calls"] += 1
        away = await self._client.match_names(
            sanitize_name(event.identity.away_name), names, sport
        )
        self.stats["name_calls"] += 1

        home_index = self._single_match(home, names)
        away_index = self._single_match(away, names)
        if home_index is None or away_index is None or home_index == away_index:
            return None
        return fixture.outcomes[home_index][1], fixture.outcomes[away_index][1]

    @staticmethod
    def _single_match(response: Dict[str, Any], names: List[str]) -> Optional[int]:
        """Return the index of the one name SportsMeld matched, else None."""
        matched: Set[int] = set()
        for detail in response.get("details") or []:
            if detail.get("match") is not True:
                continue
            if detail.get("ambiguous") or detail.get("name") not in names:
                return None
            matched.add(names.index(detail["name"]))
        return next(iter(matched)) if len(matched) == 1 else None

    # ------------------------------------------------------------------
    # State
    # ------------------------------------------------------------------

    def _accept(
        self,
        event: PendingEvent,
        fixture: KalshiFixture,
        *,
        home_ticker: str,
        away_ticker: str,
    ) -> None:
        event_id = event.identity.event_id
        self._resolved[event_id] = Resolution(
            identity=event.identity,
            event_ticker=fixture.event_ticker,
            home_ticker=home_ticker,
            away_ticker=away_ticker,
            tie_ticker=fixture.tie_ticker,
            resolved_at=self._clock(),
        )
        self._no_match.pop(event_id, None)
        self._discard_pending(event)
        self.stats["resolved"] += 1
        logger.info(
            f"SportsMeld matched {event.identity.home_name} vs {event.identity.away_name} "
            f"(event {event_id}) → {fixture.event_ticker} "
            f"(home={home_ticker}, away={away_ticker})"
        )

    def _reject(self, event: PendingEvent, reason: str) -> None:
        event_id = event.identity.event_id
        self._no_match[event_id] = (event.identity, self._clock() + self._no_match_retry)
        self._discard_pending(event)
        self.stats["unmatched"] += 1
        self.stats["rejections"][reason] += 1

        message = (
            f"No Kalshi market for {event.identity.home_name} vs "
            f"{event.identity.away_name} (event {event_id}): {reason}"
        )
        if reason in ("no_match", "no_kalshi_fixture"):
            logger.debug(message)
        else:
            logger.warning(message)

    def _discard_pending(self, event: PendingEvent) -> None:
        """Drop the queue entry unless a newer update replaced it meanwhile."""
        if self._pending.get(event.identity.event_id) == event:
            del self._pending[event.identity.event_id]

    def _prune(self) -> None:
        """Forget mappings and rejections that can no longer be served."""
        now = self._clock()
        for event_id, resolution in list(self._resolved.items()):
            if now - resolution.resolved_at >= self._mapping_ttl:
                del self._resolved[event_id]
        for event_id, (_identity, retry_at) in list(self._no_match.items()):
            if now >= retry_at:
                del self._no_match[event_id]

    def on_index_refreshed(self) -> None:
        """Revalidate all mappings against the rebuilt fixture candidates."""
        self._index_generation += 1
        self._resolved.clear()
        self._no_match.clear()

    def get_stats(self) -> Dict[str, Any]:
        """Return counters and queue sizes for monitoring."""
        stats = dict(self.stats)
        stats["rejections"] = dict(self.stats["rejections"])
        stats["pending"] = len(self._pending)
        stats["mapped_events"] = len(self._resolved)
        stats["unmatched_events"] = len(self._no_match)
        stats["consecutive_failures"] = self._consecutive_failures
        answered = self.stats["hits"] + self.stats["no_match_returned"]
        stats["hit_rate"] = (
            f"{answered / self.stats['lookups'] * 100:.2f}%"
            if self.stats["lookups"] else "0.00%"
        )
        return stats
