"""
One SportsMeld resolution loop for every venue.

With Kalshi and Polymarket both active, each venue's ``SportsMeldMatcher``
would otherwise run its own background loop. This resolver drives them
together, so the venues stay consistent with each other:

- Each venue still sends its own two-source request (Pinnacle + that venue)
  and validates and publishes its own pairings (doubleheaders, draw
  structure, home/away sides). The requests for every venue, sport and date
  run concurrently.
- Every venue first adopts the newest version of each queued event, so a
  reschedule seen by one venue applies to both.
- A game matched on both venues is announced only once both have finished,
  so its waiting alert is evaluated once across both venues.

Pinnacle, Kalshi and Polymarket are not sent in one three-source request:
SportsMeld does not merge three sources into one cluster. Given the same game
on all three, it returns two of them as ``partial`` and the third as
``unmatched``, even when every pair matches on its own (verified against the
live API on 2026-10-07), so the third venue's match would be lost.

https://sportsmeld.arbitragex.pro/docs#best-practices
"""

import asyncio
import math
from collections import defaultdict
from typing import Any, Dict, Sequence, Tuple

from src.utils.logger import get_logger
from .sportsmeld_client import SportsMeldError, SportsMeldRequestError
from .sportsmeld_matcher import PendingEvent, PreparedGroup, SportsMeldMatcher, gather_all

logger = get_logger(__name__)


class JointEventResolver:
    """Run resolution for several venue matchers in one loop, one request per venue."""

    def __init__(
        self,
        matchers: Sequence[SportsMeldMatcher],
        *,
        batch_interval_seconds: float = 0.5,
        max_failure_backoff_seconds: float = 60.0,
    ):
        if len(matchers) < 2:
            raise ValueError("A joint resolver needs at least two venue matchers")
        self._matchers = list(matchers)
        self._batch_interval = batch_interval_seconds
        self._max_failure_backoff = max_failure_backoff_seconds
        self._wake = asyncio.Event()
        for matcher in self._matchers:
            matcher.drive_externally(self._wake)
        self._task = None
        self._consecutive_failures = 0

    # ------------------------------------------------------------------
    # Background task
    # ------------------------------------------------------------------

    async def start(self) -> None:
        if self._task is not None:
            return
        if self._has_pending():
            self._wake.set()
        self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is None:
            return
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    def _has_pending(self) -> bool:
        return any(matcher.pending_groups() for matcher in self._matchers)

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
                logger.error(f"SportsMeld joint resolution pass failed: {error}", exc_info=True)

            if self._has_pending():
                if self._consecutive_failures:
                    await asyncio.sleep(self._failure_backoff())
                self._wake.set()

    def _failure_backoff(self) -> float:
        if (
            self._max_failure_backoff <= 1.0
            or self._consecutive_failures >= math.log2(self._max_failure_backoff)
        ):
            return self._max_failure_backoff
        return 2.0 ** self._consecutive_failures

    # ------------------------------------------------------------------
    # Resolution
    # ------------------------------------------------------------------

    async def resolve_pending_once(self) -> None:
        """Resolve every venue's queued events once, each sport and game date concurrently."""
        # Each venue queued its events itself, so one may hold an older version
        # of an event (before a reschedule); every venue adopts the newest.
        newest: Dict[str, PendingEvent] = {}
        for matcher in self._matchers:
            matcher._prune()
            for event in matcher.pending_events():
                current = newest.get(event.identity.event_id)
                if current is None or event.queued_seq > current.queued_seq:
                    newest[event.identity.event_id] = event
        groups: Dict[Tuple[str, str], Dict[int, list]] = defaultdict(dict)
        for position, matcher in enumerate(self._matchers):
            matcher.adopt_newer(newest)
            for key, events in matcher.pending_groups().items():
                groups[key][position] = events

        outages = await asyncio.gather(*(
            self._resolve_group(sport, game_date_et, by_matcher)
            for (sport, game_date_et), by_matcher in groups.items()
        ), return_exceptions=True)
        for outage in outages:
            if isinstance(outage, BaseException):
                raise outage
        self._consecutive_failures = self._consecutive_failures + 1 if any(outages) else 0

    async def _resolve_group(self, sport: str, game_date_et: str, by_matcher: Dict[int, list]) -> bool:
        """Resolve one sport and date on every venue that queued it.

        Each venue sends its own two-source request, and each is answered on
        its own: an outage on one venue's request keeps the other venue's
        answer. Resolution notices are released only once every venue has
        finished these games, so an alert whose game was pending on both
        venues is evaluated once, with both venues' matches, rather than first
        on whichever venue happened to finish first.

        Returns:
            True when SportsMeld was unavailable (the events stay queued)
        """
        prepared: Dict[int, PreparedGroup] = {}
        for position, events in by_matcher.items():
            group = self._matchers[position].prepare_group(sport, game_date_et, events)
            if group is not None:
                prepared[position] = group
        if not prepared:
            return False
        try:
            await gather_all(
                self._resolve_venue(position, group) for position, group in prepared.items()
            )
            return False
        except SportsMeldError as error:
            for position in prepared:
                self._matchers[position].note_api_failure(error)
            return True
        finally:
            for position in prepared:
                self._matchers[position].flush_resolutions()

    async def _resolve_venue(self, position: int, group: PreparedGroup) -> None:
        """Match one venue's prepared group with its own two-source request."""
        matcher = self._matchers[position]
        try:
            matches = await matcher._match_events(group.sport, group.events, group.candidates)
        except SportsMeldRequestError as error:
            # Split so that one refused row rejects only its own events.
            await matcher.isolate_rejection(group, error)
            return
        await matcher.finish_group(group, matches)

    def get_stats(self) -> Dict[str, Any]:
        return {"consecutive_failures": self._consecutive_failures}
