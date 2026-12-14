"""
Stage 3: Match Pinnacle events to Kalshi games with the SportsMeld API.

SportsMeld decides which Kalshi game a Pinnacle event is, and which Kalshi
outcome each Pinnacle team is. The fixtures come from an index with
``get_fixtures(sport, game_date_et)`` and ``market_metadata``
(``KalshiMarketIndex``). It is a remote, rate-limited service, so it is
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
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple

from src.utils.logger import get_logger
from .esports_matcher import EsportsResolver, TeamAliases
from .market_index import KalshiFixture
from .sports import LOCALLY_MATCHED_SPORTS, competition_conflict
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
# A game with an exact Kalshi start is accepted only within this distance of
# Pinnacle's start, even when it is the only candidate: SportsMeld's own window
# is 12 hours, wide enough to pair a doubleheader's second game with the first
# while the second is not listed yet.
MAX_START_DELTA_SECONDS = DOUBLEHEADER_MAX_START_DELTA_SECONDS
# Without a ticker start time, Kalshi's start is estimated from its expected
# expiration (kick-off plus about three hours in team sports, measured on
# KXUCLGAME and KXEPLGAME). Team sports keep their schedules, so a Pinnacle
# start more than this far from the estimate is another game: a youth side's
# afternoon fixture is not the senior evening match of the same clubs.
# Tennis, volleyball and esports start "not before" a time and are left out.
INEXACT_MAX_START_DELTA_SECONDS = 4 * 3600.0
SCHEDULED_SPORTS = frozenset({
    "soccer", "basketball", "ice_hockey", "american_football", "baseball", "rugby",
})
# How often the esports alias file is checked for edits while nothing is queued.
ALIAS_CHECK_SECONDS = 5.0

# SportsMeld only pairs two timestamped events starting within 12 hours of each
# other (https://sportsmeld.arbitragex.pro/docs#best-practices). Venue games
# outside that window of every pending event cannot match, so they are left
# out of the request: the slate stays lean, and games on neighbouring Eastern
# dates (late kick-offs, near-midnight starts) are still compared.
SPORTSMELD_TIME_WINDOW = timedelta(hours=12)


@dataclass(frozen=True)
class EventIdentity:
    """What makes two Pinnacle updates the same game with the same roles."""

    event_id: str
    sport: str
    starts_utc: Optional[datetime]
    home_name: str
    away_name: str
    is_three_way: bool
    # Pinnacle's league, to tell a youth, reserve or women's game from the
    # senior men's game of the same clubs. Not part of the game's identity.
    league: str = field(default="", compare=False)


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
    game_date_et: str = ""
    # Venue games sharing the matched game's team names when it was matched.
    # A rebuild that changes this set (a doubleheader game appears) forces a
    # fresh match; otherwise the mapping survives the rebuild.
    same_name_tickers: frozenset = frozenset()


@dataclass(frozen=True)
class Rejection:
    """Why an event has no venue market, and when it may be asked about again."""

    identity: EventIdentity
    game_date_et: str
    # Venue games SportsMeld could have chosen from. The event is asked about
    # again once a rebuild changes this slate (a game was listed or removed).
    slate: frozenset
    # Only for refused requests, which are errors rather than verdicts.
    retry_at: Optional[float] = None
    reason: str = ""
    # For a duplicate listing: the Pinnacle event that holds the venue game.
    # The rejection lasts only while that event is matched or queued.
    held_by: Optional[str] = None
    # Monotonic time of the verdict. Verdicts are forgotten after a day, so
    # events whose slate never changes (a league Kalshi does not list, a past
    # date) do not accumulate for the life of the process.
    rejected_at: float = 0.0


DUPLICATE_LISTING = "duplicate_listing"
NO_KALSHI_FIXTURE = f"no_{KALSHI_SOURCE}_fixture"
# Verdicts that a game is simply not listed on Kalshi: SportsMeld answered
# that it has no Kalshi game, or Kalshi lists no followed game in the sport
# that day. Pinnacle prices many leagues Kalshi never lists, so these are
# normal and say nothing about whether matching works.
# A youth, reserve or women's game matched by name to a senior men's Kalshi
# game is one of them: Kalshi does not list that competition.
COMPETITION_MISMATCH = "competition_mismatch"
NOT_LISTED_REASONS = frozenset({"no_match", NO_KALSHI_FIXTURE, COMPETITION_MISMATCH})
# Two different Pinnacle games were matched to one venue game. One answer must
# be wrong and nothing says which, so neither keeps it.
VENUE_GAME_CONTESTED = "venue_game_contested"
START_TIME_MISMATCH = "start_time_mismatch"


def game_key(identity: "EventIdentity") -> Tuple[Any, ...]:
    """What makes two Pinnacle listings the same game, whatever their event ids.

    Pinnodds lists some games twice under different ids, with identical
    prices; both describe one game, so only one of them may hold its venue
    game. Home and away stay in order: a listing with the sides swapped is
    not treated as the same.
    """
    return (
        identity.sport, identity.starts_utc,
        sanitize_name(identity.home_name).casefold(), sanitize_name(identity.away_name).casefold(),
        identity.is_three_way,
    )


def sanitize_name(name: Any) -> str:
    """Reduce a team or player name to the characters SportsMeld accepts."""
    cleaned = _DISALLOWED_NAME_CHARS.sub(" ", str(name or ""))
    return " ".join(cleaned.split())[:MAX_NAME_LENGTH].strip()


@dataclass(frozen=True)
class PreparedGroup:
    """One venue's queued events for a sport and ET date, with their candidate games."""

    sport: str
    game_date_et: str
    events: List[PendingEvent]
    candidates: Dict[str, List[KalshiFixture]]
    index_generation: int


def plan_limit_exceeded(error: Exception) -> Optional[str]:
    """``"events"`` or ``"sources"`` when a 400 says a plan limit was exceeded, else None.

    SportsMeld reports plan limits (too many names, sources or events) as 400
    business-rule violations. A 422 is schema validation (a name too long, an
    empty string): its ``detail`` is FastAPI's error list, whose locations and
    messages ("events", "at most 500 characters") must not read as a plan
    limit. https://sportsmeld.arbitragex.pro/docs#errors

    Reads the API's own ``detail``, never the request path (which itself
    contains "events").
    """
    if getattr(error, "status", None) != 400:
        return None
    text = str(getattr(error, "detail", "") or "").casefold()
    if not any(word in text for word in ("too many", "exceed", "limit", "max", "at most")):
        return None
    if "event" in text:
        return "events"
    if "source" in text:
        return "sources"
    return None


def pinnacle_rows_for(events: Iterable[PendingEvent]) -> List[Dict[str, Any]]:
    """Pinnacle events as SportsMeld rows (id, teams, start), one per event, sorted by id."""
    rows: Dict[str, Dict[str, Any]] = {}
    for event in events:
        row = {
            "id": event.identity.event_id,
            "left": sanitize_name(event.identity.home_name),
            "right": sanitize_name(event.identity.away_name),
        }
        if event.identity.starts_utc is not None:
            row["timestamp"] = int(event.identity.starts_utc.timestamp())
        rows[row["id"]] = row
    return [rows[event_id] for event_id in sorted(rows)]


async def with_event_limit(matchers: List["SportsMeldMatcher"], send: Callable[[int], Any]) -> Any:
    """Run ``send(chunk size)``, halving the size while SportsMeld says it exceeds the plan.

    The accepted size is stored on every matcher, so later requests use it.
    """
    reduced = False
    while True:
        size = min(matcher._max_events_per_source for matcher in matchers)
        try:
            result = await send(size)
        except SportsMeldRequestError as error:
            if size <= 1 or plan_limit_exceeded(error) != "events":
                raise
            smaller = max(1, size // 2)
            for matcher in matchers:
                matcher._max_events_per_source = smaller
                matcher.stats["event_limit_reductions"] += 1
            reduced = True
            logger.warning(f"SportsMeld refused {size} events per source ({error}); retrying with {smaller}")
            continue
        if reduced:
            logger.warning(
                f"SportsMeld accepts {size} events per source; "
                f"check the SportsMeld plan chosen with the API key"
            )
        return result


async def gather_all(coroutines: Iterable[Any]) -> List[Any]:
    """Run coroutines concurrently and wait for all of them, even when some fail.

    Requests are concurrent so one slow or timed-out request no longer holds
    up the others; the client still paces them at the plan's rate. After all
    finish, the first failure is raised, a programming error or cancellation
    before a SportsMeld outage so neither is masked.
    """
    results = await asyncio.gather(*coroutines, return_exceptions=True)
    errors = [result for result in results if isinstance(result, BaseException)]
    for error in errors:
        if not isinstance(error, SportsMeldError):
            raise error
    if errors:
        raise errors[0]
    return results


def _chunks(rows: List[Any], size: int) -> Iterable[List[Any]]:
    for start in range(0, len(rows), size):
        yield rows[start:start + size]


class SportsMeldMatcher:
    """Resolve Pinnacle events to venue tickers through SportsMeld."""

    def __init__(
        self,
        market_index,
        client: SportsMeldClient,
        *,
        max_events_per_source: int = 50,
        batch_interval_seconds: float = 0.5,
        mapping_ttl_seconds: float = 86400.0,
        max_failure_backoff_seconds: float = 60.0,
        request_error_retry_seconds: float = 60.0,
        rejection_ttl_seconds: float = 86400.0,
        esports_aliases: Optional[TeamAliases] = None,
        clock: Callable[[], float] = time.monotonic,
    ):
        """
        Args:
            market_index: KalshiMarketIndex providing fixtures and metadata
            client: SportsMeld API client
            max_events_per_source: Plan limit on events per source per request
            batch_interval_seconds: How long new events accumulate into a batch
            mapping_ttl_seconds: How long a resolved mapping is trusted after it
                was last confirmed (matched, or kept by an index rebuild)
            max_failure_backoff_seconds: Longest wait between retries after API failures
            request_error_retry_seconds: How long an event whose request SportsMeld
                refused waits before it is asked about again
            rejection_ttl_seconds: How long any verdict is remembered; an event
                still alerting after that is asked about once more
            esports_aliases: Operator team-name aliases for the sports matched
                locally instead of through SportsMeld (esports)
            clock: Monotonic clock (injectable for tests)
        """
        self._index = market_index
        self._client = client
        self._max_events_per_source = max_events_per_source
        self._batch_interval = batch_interval_seconds
        self._mapping_ttl = mapping_ttl_seconds
        self._max_failure_backoff = max_failure_backoff_seconds
        self._request_error_retry = request_error_retry_seconds
        self._rejection_ttl = rejection_ttl_seconds
        self._clock = clock
        # SportsMeld does not support these sports; they are answered locally
        # with the same questions, so every other rule here applies to them.
        self._local = EsportsResolver(esports_aliases, max_start_delta_seconds=MAX_START_DELTA_SECONDS)
        # Alias generation the cached esports verdicts were made with.
        self._alias_generation = self._local.aliases.refresh()

        # Pinnacle event id -> state. An event id is in at most one of these.
        self._resolved: Dict[str, Resolution] = {}
        # A verdict is final for an identity until a rebuild changes its slate.
        self._no_match: Dict[str, Rejection] = {}
        self._pending: Dict[str, PendingEvent] = {}

        self._task: Optional[asyncio.Task] = None
        self._wake: Optional[asyncio.Event] = None
        # Called with a Pinnacle event id the moment it is resolved, so the
        # alert that found it pending can be evaluated without waiting for the
        # next one.
        self._resolution_listeners: List[Callable[[str], Any]] = []
        # Called with a Pinnacle event id when it is rejected, so an alert held
        # for it is released rather than replayed hours later.
        self._rejection_listeners: List[Callable[[str], Any]] = []
        self._consecutive_failures = 0
        self._index_generation = 0
        # Venue event ticker -> the event being finished against it. Side
        # requests are concurrent, so a second claimant must be caught before
        # either mapping is published, not after the first one already trades.
        self._claims: Dict[str, PendingEvent] = {}
        self._contested: Set[str] = set()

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
            "event_limit_reductions": 0,
            "request_splits": 0,
            "mappings_kept_on_refresh": 0,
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
        return self._lookup(normalized, count=True)

    def _lookup(self, normalized: Dict[str, Any], *, count: bool) -> Tuple[str, Optional[Resolution]]:
        identity = self._identity(normalized)
        now = self._clock()

        def counted(stat: str) -> None:
            if count:
                self.stats[stat] += 1

        counted("lookups")

        resolution = self._resolved.get(identity.event_id)
        if resolution is not None:
            if resolution.identity == identity and self._mapping_usable(resolution, now):
                counted("hits")
                return MATCHED, resolution
            # Rescheduled, roles changed, expired, or the market closed.
            del self._resolved[identity.event_id]

        rejection = self._no_match.get(identity.event_id)
        if rejection is not None:
            if rejection.identity == identity and (
                rejection.retry_at is None or now < rejection.retry_at
            ) and now - rejection.rejected_at < self._rejection_ttl and self._holder_still_holds(rejection):
                counted("no_match_returned")
                return NO_MATCH, None
            # Rescheduled, renamed, a refused request's wait is over, or the
            # verdict is a day old.
            del self._no_match[identity.event_id]

        self._pending[identity.event_id] = PendingEvent(
            identity=identity,
            sport=normalized["sport"],
            game_date_et=normalized["game_date_et"],
        )
        counted("pending_returned")
        if self._wake is not None:
            self._wake.set()
        return PENDING, None

    def warm(self, normalized: Dict[str, Any]) -> None:
        """Queue discovery without overwriting an identity learned from an alert.

        Alerts still call lookup(), which invalidates changed identities. A
        slower REST discovery response must not roll that identity backward.
        Discovery is not an alert, so it is left out of the lookup and hit-rate
        statistics.
        """
        key = str(normalized["event_id"])
        current = self._pending.get(key) or self._resolved.get(key) or self._no_match.get(key)
        if current is not None and current.identity != self._identity(normalized):
            return
        self._lookup(normalized, count=False)

    def on_resolved(self, callback: Callable[[str], Any]) -> None:
        """Register ``callback(event_id)``, called after each event is matched."""
        self._resolution_listeners.append(callback)

    def on_rejected(self, callback: Callable[[str], Any]) -> None:
        """Register ``callback(event_id)``, called after each event is rejected."""
        self._rejection_listeners.append(callback)

    def is_pending(self, event_id: Any) -> bool:
        """Return True while an event is queued for SportsMeld resolution."""
        return str(event_id) in self._pending

    def rejection_reason(self, event_id: Any) -> Optional[str]:
        """Why an event has no venue market, or None when it was not rejected."""
        rejection = self._no_match.get(str(event_id))
        return rejection.reason if rejection is not None else None

    def duplicate_of(self, event_id: Any) -> Optional[str]:
        """The Pinnacle event holding this listing's venue game, if it is a duplicate listing."""
        rejection = self._no_match.get(str(event_id))
        if rejection is None or rejection.reason != DUPLICATE_LISTING:
            return None
        return rejection.held_by if self._holder_still_holds(rejection) else None

    def _holder_still_holds(self, rejection: Rejection) -> bool:
        """A duplicate stays rejected only while the listing it defers to is matched or queued."""
        holder = rejection.held_by
        if holder is None or holder in self._pending:
            return True
        resolution = self._resolved.get(holder)
        return resolution is not None and self._mapping_usable(resolution, self._clock())

    def _notify_resolved(self, event_id: str) -> None:
        self._notify(self._resolution_listeners, event_id, "resolution")

    def _notify_rejected(self, event_id: str) -> None:
        self._notify(self._rejection_listeners, event_id, "rejection")

    @staticmethod
    def _notify(listeners: List[Callable[[str], Any]], event_id: str, kind: str) -> None:
        for callback in list(listeners):
            try:
                callback(event_id)
            except Exception:
                logger.exception(f"SportsMeld {kind} listener failed for event {event_id}")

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
            league=str(normalized.get("league") or ""),
        )

    def _mapping_usable(self, resolution: Resolution, now: float) -> bool:
        return now - resolution.resolved_at < self._mapping_ttl and self._still_listed(resolution)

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

    def check_alias_changes(self) -> bool:
        """Forget esports verdicts made with aliases that have since changed.

        A mapping found through a wrong alias would otherwise be confirmed by
        every index rebuild, and a rejection would outlive the alias that
        fixes it, so an edit only took effect after a restart. Answers still
        in flight were computed with the old names and are discarded too.

        Returns:
            True when the aliases changed
        """
        generation = self._local.aliases.refresh()
        if generation == self._alias_generation:
            return False
        self._alias_generation = generation
        dropped = 0
        for store in (self._resolved, self._no_match):
            for event_id, verdict in list(store.items()):
                if verdict.identity.sport in LOCALLY_MATCHED_SPORTS:
                    del store[event_id]
                    dropped += 1
        self._index_generation += 1
        logger.warning(
            f"Esports team aliases changed; {dropped} esports mappings and rejections "
            f"will be matched again on their next alert"
        )
        return True

    async def _run(self) -> None:
        while True:
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=ALIAS_CHECK_SECONDS)
            except asyncio.TimeoutError:
                self._check_aliases_safely()
                continue
            self._check_aliases_safely()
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

    def _check_aliases_safely(self) -> None:
        try:
            self.check_alias_changes()
        except Exception:
            logger.exception("Could not check esports team aliases for changes")

    def _failure_backoff(self) -> float:
        # Apply the cap before exponentiation, even after a prolonged outage.
        if (
            self._max_failure_backoff <= 1.0
            or self._consecutive_failures >= math.log2(self._max_failure_backoff)
        ):
            return self._max_failure_backoff
        return 2.0 ** self._consecutive_failures

    def pending_groups(self) -> Dict[Tuple[str, str], List[PendingEvent]]:
        """Queued events grouped by (sport, game date in ET)."""
        groups: Dict[Tuple[str, str], List[PendingEvent]] = defaultdict(list)
        for event in list(self._pending.values()):
            groups[(event.sport, event.game_date_et)].append(event)
        return groups

    async def resolve_pending_once(self) -> None:
        """Resolve every queued event once, each sport and game date concurrently."""
        self._prune()
        failed = False
        try:
            await gather_all(
                self.resolve_events(sport, game_date_et, events)
                for (sport, game_date_et), events in self.pending_groups().items()
            )
        except SportsMeldError as error:
            # Groups that were answered keep their results; the rest stay queued.
            failed = True
            self.note_api_failure(error)

        self._consecutive_failures = self._consecutive_failures + 1 if failed else 0

    async def resolve_events(self, sport: str, game_date_et: str, events: List[PendingEvent]) -> None:
        """Match one sport and date's queued events.

        Raises:
            SportsMeldError: SportsMeld is unavailable; the events stay queued
        """
        group = self.prepare_group(sport, game_date_et, events)
        if group is None:
            return
        try:
            matches = await self._match_events(sport, group.events, group.candidates)
        except SportsMeldRequestError as error:
            await self.isolate_rejection(group, error)
            return
        await self.finish_group(group, matches)

    async def isolate_rejection(self, group: "PreparedGroup", error: SportsMeldRequestError) -> None:
        """SportsMeld refused a request: split it so only the events it refuses are rejected.

        One unacceptable row would otherwise reject every event sent with it.
        Halves are asked about separately until the refused events are alone.

        Raises:
            SportsMeldError: SportsMeld became unavailable while retrying
        """
        if group.index_generation != self._index_generation:
            return  # Retry against the refreshed index; this failure is obsolete.
        events = [event for event in group.events if self.is_pending(event.identity.event_id)]
        if len(events) <= 1:
            self.reject_group(group, error)
            return
        self.stats["request_splits"] += 1
        middle = len(events) // 2
        await gather_all(
            self.resolve_events(group.sport, group.game_date_et, half)
            for half in (events[:middle], events[middle:])
        )

    def note_api_failure(self, error: SportsMeldError) -> None:
        """Count an outage; queued events stay queued for the next pass."""
        self.stats["api_failures"] += 1
        if isinstance(error, SportsMeldAuthError):
            logger.critical(
                f"SportsMeld refused the API token; no events can be matched: {error}"
            )
        else:
            logger.warning(
                f"SportsMeld unavailable; {len(self._pending)} events stay queued: {error}"
            )

    def reject_group(self, group: "PreparedGroup", error: SportsMeldRequestError) -> None:
        """SportsMeld refused the group's request: the same payload would be refused again."""
        if group.index_generation != self._index_generation:
            return  # Retry against the refreshed index; this failure is obsolete.
        logger.error(
            f"SportsMeld rejected the {group.sport} {group.game_date_et} request: {error}"
        )
        for event in group.events:
            if self.is_pending(event.identity.event_id):
                self._reject(event, "request_rejected", retry=True)

    def prepare_group(
        self,
        sport: str,
        game_date_et: str,
        events: List[PendingEvent],
    ) -> Optional["PreparedGroup"]:
        """The events SportsMeld can be asked about and the venue games they could be.

        Returns None when there is nothing to ask (events rejected locally).
        """
        index_generation = self._index_generation
        # One listing per game: a game already matched under another Pinnacle
        # id, or queued twice in this batch, is sent once. SportsMeld would pair
        # only one of the copies anyway, and across batches both would map to
        # the same venue game.
        holders = {game_key(resolution.identity): event_id for event_id, resolution in self._resolved.items()}
        sendable: List[PendingEvent] = []
        for event in events:
            if not (sanitize_name(event.identity.home_name) and sanitize_name(event.identity.away_name)):
                self._reject(event, "unusable_name")
                continue
            key = game_key(event.identity)
            holder = holders.get(key)
            if holder is not None and holder != event.identity.event_id:
                self._reject(event, DUPLICATE_LISTING, held_by=holder)
                continue
            holders[key] = event.identity.event_id
            sendable.append(event)

        candidates = self._candidate_groups(self._fixtures_for(sport, game_date_et, sendable))
        if not candidates:
            for event in sendable:
                self._reject(event, NO_KALSHI_FIXTURE)
            return None
        if not sendable:
            return None
        return PreparedGroup(sport, game_date_et, sendable, candidates, index_generation)

    async def finish_group(self, group: "PreparedGroup", matches: Dict[str, Set[str]]) -> None:
        """Validate SportsMeld's pairings, assign sides and publish mappings.

        Events are finished concurrently: each needs its own side requests.

        Raises:
            SportsMeldError: SportsMeld became unavailable; unfinished events stay queued
        """
        if group.index_generation != self._index_generation:
            return  # Leave events pending for resolution against the new index.
        await gather_all(self._finish_event(group, event, matches) for event in group.events)

    async def _finish_event(
        self, group: "PreparedGroup", event: PendingEvent, matches: Dict[str, Set[str]],
    ) -> None:
        matched = matches.get(event.identity.event_id, set())
        if not matched:
            # The local matcher knows when the names matched but only a game
            # at another time did; that is not a name problem.
            if event.sport in LOCALLY_MATCHED_SPORTS and self._local.start_mismatched(event.identity.event_id):
                self._reject(event, START_TIME_MISMATCH)
            else:
                self._reject(event, "no_match")
            return
        if len(matched) > 1:
            self._reject(event, "ambiguous_event")
            return

        fixture = self._select_fixture(event, group.candidates[next(iter(matched))])
        if fixture is None:
            self._reject(event, "ambiguous_doubleheader")
            return
        conflict = competition_conflict(
            event.sport, event.identity.league,
            (event.identity.home_name, event.identity.away_name),
            fixture.series_ticker, fixture.outcome_names,
        )
        if conflict is not None:
            logger.info(
                f"Not matching {event.identity.home_name} vs {event.identity.away_name} "
                f"({event.identity.league or 'no league'}) to {fixture.event_ticker}: {conflict}"
            )
            self._reject(event, COMPETITION_MISMATCH)
            return
        if self._start_too_far(event, fixture):
            self._reject(event, START_TIME_MISMATCH)
            return
        if event.identity.is_three_way != (fixture.tie_ticker is not None):
            self._reject(event, "market_type_mismatch")
            return

        ticker = fixture.event_ticker
        claimant = self._claims.get(ticker)
        if claimant is not None and claimant.identity.event_id != event.identity.event_id:
            if game_key(claimant.identity) == game_key(event.identity):
                self._reject(event, DUPLICATE_LISTING, held_by=claimant.identity.event_id)
            else:
                # The claimant is still waiting on its side requests; it sees
                # the contest when they return and rejects itself.
                self._contested.add(ticker)
                self._reject(event, VENUE_GAME_CONTESTED)
            return
        self._claims[ticker] = event
        try:
            await self._finish_claimed_event(group, event, fixture)
        finally:
            if self._claims.get(ticker) is event:
                del self._claims[ticker]
                if ticker in self._contested:
                    self._contested.discard(ticker)
                    # Still queued (an outage or a rebuild interrupted it): it
                    # must not win the game alone on a later pass while the
                    # event that contested it stays rejected.
                    if self._pending.get(event.identity.event_id) == event:
                        self._reject(event, VENUE_GAME_CONTESTED)

    async def _finish_claimed_event(
        self, group: "PreparedGroup", event: PendingEvent, fixture: KalshiFixture,
    ) -> None:
        try:
            sides = await self._assign_sides(event, fixture, group.sport)
        except SportsMeldRequestError as error:
            logger.error(
                f"SportsMeld rejected the side request for {fixture.event_ticker}: {error}"
            )
            if group.index_generation == self._index_generation:
                self._reject(event, "side_request_rejected", retry=True)
            return
        if group.index_generation != self._index_generation:
            return  # Do not publish a mapping from an obsolete fixture set.
        if fixture.event_ticker in self._contested:
            self._reject(event, VENUE_GAME_CONTESTED)
            return
        if sides is None:
            self._reject(event, "side_assignment")
            return

        # A venue game belongs to one Pinnacle event. Another listing of the
        # same game (matched in an earlier batch) makes this one a duplicate.
        # A different game claiming it means one of the two answers is wrong,
        # and the earlier one is no more trustworthy than this one, so both
        # lose the game until a rebuild changes the slate or either event's
        # identity changes.
        holder = next(
            (resolution for event_id, resolution in self._resolved.items()
             if resolution.event_ticker == fixture.event_ticker and event_id != event.identity.event_id),
            None,
        )
        if holder is not None:
            if game_key(holder.identity) == game_key(event.identity):
                self._reject(event, DUPLICATE_LISTING, held_by=holder.identity.event_id)
                return
            self._revoke(holder, VENUE_GAME_CONTESTED)
            self._reject(event, VENUE_GAME_CONTESTED)
            return

        self._accept(event, fixture, home_ticker=sides[0], away_ticker=sides[1])

    @staticmethod
    def _start_too_far(event: PendingEvent, fixture: KalshiFixture) -> bool:
        """True when the starts are further apart than one game's can be.

        An exact Kalshi start is held to MAX_START_DELTA_SECONDS. An estimated
        one is held, in scheduled team sports, to the looser
        INEXACT_MAX_START_DELTA_SECONDS.
        """
        starts = event.identity.starts_utc
        if starts is None or fixture.start_time_utc is None:
            return False
        delta = abs((fixture.start_time_utc - starts).total_seconds())
        if SportsMeldMatcher._exact_start(fixture):
            return delta > MAX_START_DELTA_SECONDS
        return event.sport in SCHEDULED_SPORTS and delta > INEXACT_MAX_START_DELTA_SECONDS

    def _revoke(self, resolution: Resolution, reason: str) -> None:
        """Withdraw a published mapping, recording why it may not be served."""
        event_id = resolution.identity.event_id
        if self._resolved.get(event_id) is resolution:
            del self._resolved[event_id]
        logger.warning(
            f"Withdrawing the mapping of event {event_id} to {resolution.event_ticker}: {reason}"
        )
        self._reject(
            PendingEvent(identity=resolution.identity, sport=resolution.identity.sport,
                         game_date_et=resolution.game_date_et),
            reason,
        )

    def _fixtures_for(
        self, sport: str, game_date_et: str, events: List[PendingEvent],
    ) -> List[KalshiFixture]:
        """Venue fixtures SportsMeld could pair with these events: a lean slate.

        A fixture with an exact start is sent when it starts within the
        SportsMeld time window of some pending event, from the events' Eastern
        date or a neighbouring one. A fixture whose start is estimated or
        unknown cannot be time-filtered (its timestamp is never sent), so it
        is only sent for the events' own date.
        """
        same_day = self._index.get_fixtures(sport, game_date_et)
        starts = [event.identity.starts_utc for event in events if event.identity.starts_utc is not None]
        try:
            day = date.fromisoformat(game_date_et)
        except ValueError:
            day = None
        neighbours: List[KalshiFixture] = []
        if day is not None and starts:
            for other in (day - timedelta(days=1), day + timedelta(days=1)):
                neighbours.extend(self._index.get_fixtures(sport, other.isoformat()))

        def near_an_event(fixture: KalshiFixture) -> bool:
            return any(abs(fixture.start_time_utc - start) <= SPORTSMELD_TIME_WINDOW for start in starts)

        kept: List[KalshiFixture] = []
        for fixture, own_date in [(f, True) for f in same_day] + [(f, False) for f in neighbours]:
            if self._exact_start(fixture) and starts:
                if near_an_event(fixture):
                    kept.append(fixture)
            elif own_date:
                kept.append(fixture)
        return kept

    @staticmethod
    def _exact_start(fixture: KalshiFixture) -> bool:
        return bool(fixture.start_time_exact) and fixture.start_time_utc is not None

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
            key = SportsMeldMatcher._names_key(fixture)
            if key is not None:
                by_names[key].append(fixture)
        return {group[0].event_ticker: group for group in by_names.values()}

    @staticmethod
    def _names_key(fixture: KalshiFixture) -> Optional[Tuple[frozenset, bool]]:
        """What SportsMeld can see of a game: its two names and whether it has a draw."""
        names = [sanitize_name(name) for name in fixture.outcome_names]
        if not all(names) or names[0].casefold() == names[1].casefold():
            return None
        return frozenset(name.casefold() for name in names), fixture.tie_ticker is not None

    def _slate(self, identity: EventIdentity, game_date_et: str) -> List[KalshiFixture]:
        """The venue games an event would be compared with now."""
        probe = PendingEvent(identity=identity, sport=identity.sport, game_date_et=game_date_et)
        return self._fixtures_for(identity.sport, game_date_et, [probe])

    def _same_name_tickers(self, identity: EventIdentity, game_date_et: str, event_ticker: str) -> frozenset:
        """The matched game and every game on the event's slate SportsMeld could confuse with it."""
        slate = self._slate(identity, game_date_et)
        matched = next((fixture for fixture in slate if fixture.event_ticker == event_ticker), None)
        if matched is None:
            return frozenset()
        key = self._names_key(matched)
        return frozenset(fixture.event_ticker for fixture in slate if self._names_key(fixture) == key)

    async def _match_events(
        self,
        sport: str,
        events: List[PendingEvent],
        candidates: Dict[str, List[KalshiFixture]],
    ) -> Dict[str, Set[str]]:
        """
        Ask SportsMeld (Pinnacle vs this venue) which candidate each event is.

        If SportsMeld refuses a request for carrying more events per source
        than the plan allows (a configured limit above the plan), the chunk
        size is halved and the slate retried, rather than marking every event
        in it unmatched. The size that works is kept for later requests.

        Returns:
            Pinnacle event id -> representative event tickers it was matched to
        """
        if sport in LOCALLY_MATCHED_SPORTS:
            return self._local.match_events(events, candidates)
        pinnacle_rows = pinnacle_rows_for(events)
        venue_rows = self.venue_rows(candidates)

        async def send(size: int) -> Dict[str, Set[str]]:
            matches: Dict[str, Set[str]] = defaultdict(set)
            for pinnacle_chunk in _chunks(pinnacle_rows, size):
                for venue_chunk in _chunks(venue_rows, size):
                    self.stats["event_calls"] += 1
                    response = await self._client.match_events(sport, [
                        {"name": PINNACLE_SOURCE, "events": pinnacle_chunk},
                        {"name": KALSHI_SOURCE, "events": venue_chunk},
                    ])
                    self.collect_pairs(response, pinnacle_chunk, venue_chunk, matches)
            return matches

        return await with_event_limit([self], send)

    def venue_rows(self, candidates: Dict[str, List[KalshiFixture]]) -> List[Dict[str, Any]]:
        """This venue's candidate games as SportsMeld rows, sorted by id.

        Rows are sorted so the same slate is byte-identical across requests
        and retries, which SportsMeld serves from its cache.
        """
        rows = []
        for representative, group in sorted(candidates.items()):
            fixture = group[0]
            left, right = (sanitize_name(name) for name in fixture.outcome_names)
            row = {"id": representative, "left": left, "right": right}
            # A shared candidate stands for games at different times, and an
            # estimated start could wrongly push a true match outside the time
            # window, so only a single game's exact start is sent.
            if len(group) == 1 and self._exact_start(fixture):
                row["timestamp"] = int(fixture.start_time_utc.timestamp())
            rows.append(row)
        return rows

    def collect_pairs(
        self,
        response: Dict[str, Any],
        pinnacle_chunk: List[Dict[str, Any]],
        venue_chunk: List[Dict[str, Any]],
        matches: Dict[str, Set[str]],
    ) -> None:
        """Add this venue's (Pinnacle id, venue id) pairs from a response to ``matches``."""
        pinnacle_ids = {row["id"] for row in pinnacle_chunk}
        venue_ids = {row["id"] for row in venue_chunk}
        for pinnacle_id, venue_id in self._clusters(response):
            if pinnacle_id in pinnacle_ids and venue_id in venue_ids:
                matches[pinnacle_id].add(venue_id)

    @staticmethod
    def _clusters(response: Dict[str, Any]) -> Iterable[Tuple[str, str]]:
        """Yield (pinnacle id, Kalshi id) for each well-formed ``matched`` cluster.

        Requests send two sources, so a game found in both comes back in
        ``matched``; ``partial`` clusters cannot hold both.
        """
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
        if sport in LOCALLY_MATCHED_SPORTS:
            sides = self._local.sides(event, fixture)
            return None if sides is None else (fixture.outcomes[sides[0]][1], fixture.outcomes[sides[1]][1])
        names = [sanitize_name(name) for name in fixture.outcome_names]
        # /api/match takes one reference per request, so the two teams are
        # two requests; they are independent and sent together.
        self.stats["name_calls"] += 2
        home, away = await gather_all(
            self._client.match_names(sanitize_name(reference), names, sport)
            for reference in (event.identity.home_name, event.identity.away_name)
        )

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
        if self._superseded(event):
            return
        self._resolved[event_id] = Resolution(
            identity=event.identity,
            event_ticker=fixture.event_ticker,
            home_ticker=home_ticker,
            away_ticker=away_ticker,
            tie_ticker=fixture.tie_ticker,
            resolved_at=self._clock(),
            game_date_et=event.game_date_et,
            same_name_tickers=self._same_name_tickers(
                event.identity, event.game_date_et, fixture.event_ticker,
            ),
        )
        self._no_match.pop(event_id, None)
        self._discard_pending(event)
        self.stats["resolved"] += 1
        logger.info(
            f"SportsMeld matched {event.identity.home_name} vs {event.identity.away_name} "
            f"(event {event_id}) → {fixture.event_ticker} "
            f"(home={home_ticker}, away={away_ticker})"
        )
        self._notify_resolved(event_id)

    def _reject(
        self, event: PendingEvent, reason: str, *, retry: bool = False, held_by: Optional[str] = None,
    ) -> None:
        """Record that an event has no venue market.

        Args:
            retry: SportsMeld refused the request rather than answering it, so
                the event is asked about again after ``request_error_retry_seconds``
            held_by: The Pinnacle event that holds the venue game instead
        """
        event_id = event.identity.event_id
        if self._superseded(event):
            return
        now = self._clock()
        self._no_match[event_id] = Rejection(
            identity=event.identity,
            game_date_et=event.game_date_et,
            slate=frozenset(
                fixture.event_ticker for fixture in self._slate(event.identity, event.game_date_et)
            ),
            retry_at=now + self._request_error_retry if retry else None,
            reason=reason,
            held_by=held_by,
            rejected_at=now,
        )
        self._discard_pending(event)
        self.stats["unmatched"] += 1
        self.stats["rejections"][reason] += 1
        self._notify_rejected(event_id)

        message = (
            f"No Kalshi market for {event.identity.home_name} vs "
            f"{event.identity.away_name} (event {event_id}): {reason}"
            + (f" (held by event {held_by})" if held_by else "")
        )
        if reason == "no_match" and event.sport in LOCALLY_MATCHED_SPORTS:
            # Locally matched names may need an alias: tell the operator.
            logger.info(message + "; if Kalshi lists this game, add the two names to ESPORTS_TEAM_ALIASES_FILE")
        elif reason in ("no_match", f"no_{KALSHI_SOURCE}_fixture", DUPLICATE_LISTING):
            logger.debug(message)
        else:
            logger.warning(message)

    def _discard_pending(self, event: PendingEvent) -> None:
        """Drop the queue entry unless a newer update replaced it meanwhile."""
        if self._pending.get(event.identity.event_id) == event:
            del self._pending[event.identity.event_id]

    def _superseded(self, event: PendingEvent) -> bool:
        """True when a newer identity of this event was queued while it was being answered.

        The answer is for the old identity (start, names, sport or market
        type), so it is dropped: the queued identity gets its own answer on the
        next pass, and the event is never both matched and queued.
        """
        current = self._pending.get(event.identity.event_id)
        if current is None or current == event:
            return False
        logger.debug(
            f"Discarding the answer for event {event.identity.event_id}: "
            f"it changed while SportsMeld was asked"
        )
        return True

    def _prune(self) -> None:
        """Forget mappings that can no longer be served and day-old verdicts."""
        now = self._clock()
        for event_id, resolution in list(self._resolved.items()):
            if not self._mapping_usable(resolution, now):
                del self._resolved[event_id]
        for event_id, rejection in list(self._no_match.items()):
            if now - rejection.rejected_at >= self._rejection_ttl:
                del self._no_match[event_id]

    def on_index_refreshed(self) -> None:
        """Revalidate mappings and rejections against the rebuilt venue games.

        A mapping is kept while all of its markets are listed and no game
        SportsMeld could confuse with it appeared or disappeared; any other
        mapping is matched afresh. A rejection is kept while the venue games
        the event was compared with are unchanged, so an event is asked about
        again only once a game it could be was listed or removed. Requests in
        flight answer for the old games and are discarded.
        """
        self._index_generation += 1
        now = self._clock()
        self._prune()
        for event_id, resolution in list(self._resolved.items()):
            unchanged = self._still_listed(resolution) and resolution.same_name_tickers == self._same_name_tickers(
                resolution.identity, resolution.game_date_et, resolution.event_ticker,
            )
            if unchanged:
                # Confirmed against Kalshi's current listings, so its TTL
                # restarts: a game matched a day ahead by warmup is not
                # unmapped in the middle of play.
                self._resolved[event_id] = replace(resolution, resolved_at=now)
                self.stats["mappings_kept_on_refresh"] += 1
            else:
                del self._resolved[event_id]
        for event_id, rejection in list(self._no_match.items()):
            slate = frozenset(
                fixture.event_ticker for fixture in self._slate(rejection.identity, rejection.game_date_et)
            )
            if slate != rejection.slate:
                del self._no_match[event_id]

    # Rejections an operator can fix with an esports team alias.
    REVIEWABLE_REASONS = ("no_match", "side_assignment", START_TIME_MISMATCH)

    def review_rejections(self, limit: int = 100) -> List[Dict[str, Any]]:
        """Recent esports rejections with the Kalshi games each was compared with.

        For the dashboard's match review, where the operator can pair names
        with an alias. Only locally matched sports qualify: SportsMeld's own
        answers cannot be changed here. Newest first; no I/O.
        """
        rows = []
        for rejection in sorted(self._no_match.values(), key=lambda r: r.rejected_at, reverse=True):
            identity = rejection.identity
            if identity.sport not in LOCALLY_MATCHED_SPORTS or rejection.reason not in self.REVIEWABLE_REASONS:
                continue
            candidates = []
            for fixture in self._slate(identity, rejection.game_date_et)[:10]:
                candidates.append({
                    "event_ticker": fixture.event_ticker,
                    "outcomes": list(fixture.outcome_names),
                    "start_time_utc": fixture.start_time_utc.isoformat() if fixture.start_time_utc else None,
                    "start_time_exact": bool(fixture.start_time_exact),
                })
            rows.append({
                "event_id": identity.event_id, "sport": identity.sport,
                "home": identity.home_name, "away": identity.away_name,
                "starts_utc": identity.starts_utc.isoformat() if identity.starts_utc else None,
                "game_date_et": rejection.game_date_et, "reason": rejection.reason,
                "candidates": candidates,
            })
            if len(rows) >= limit:
                break
        return rows

    def get_stats(self) -> Dict[str, Any]:
        """Return counters and queue sizes for monitoring."""
        stats = dict(self.stats)
        stats["rejections"] = dict(self.stats["rejections"])
        stats["pending"] = len(self._pending)
        stats["mapped_events"] = len(self._resolved)
        stats["unmatched_events"] = len(self._no_match)
        stats["consecutive_failures"] = self._consecutive_failures
        stats["esports"] = self._local.get_stats()
        answered = self.stats["hits"] + self.stats["no_match_returned"]
        stats["hit_rate"] = (
            f"{answered / self.stats['lookups'] * 100:.2f}%"
            if self.stats["lookups"] else "0.00%"
        )
        return stats
