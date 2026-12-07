"""Local cache of Betfair exchange prices streamed from betfair-odds.com.

Docs: https://betfair-odds.com/docs

The strategy trades in-play only, so one WebSocket subscribes to the
``live`` feed alone, as the Pinnodds SSE stream carries live drops; there is
no REST polling. The timing observer reads the cache and runs independently
of order decisions. Books require a complete, revision-consistent snapshot,
fresh board-change and snapshot-heartbeat metadata, and a connected socket.
Individual runner source-update ages are checked separately by the verifier;
socket activity does not refresh any of these data ages.
"""

from __future__ import annotations

import asyncio
import json
import math
import time
import random
from collections import Counter, OrderedDict
from typing import Any, Callable, Dict, Optional, Tuple

import websockets

from src.utils.logger import get_logger
from .protocol import InvalidFrame, require, removed_key, validate_frame
from .protocol import timestamp as parse_timestamp
from .index import CandidateIndex
from .session import SessionError, run_session
from src.utils.runtime_timing import TimingWindow

logger = get_logger(__name__)

RowKey = Tuple[str, int, float]
# Errors a reconnect cannot fix: wrong key, no plan, or the plan lacks streaming.
LIVE_FEED = "live"
LIVE_STALE_SECONDS = 30.0
_FATAL_ERRORS = {
    "missing_key", "invalid_key", "no_betfair_plan", "tier_lacks_capability",
    "ws_addon_inactive", "unknown_mode", "unknown_feed",
}


def _row_key(row: Dict[str, Any]) -> RowKey:
    """Betfair runner identity: marketId + runnerId + handicap."""
    return (str(row.get("marketId")), int(row.get("runnerId") or 0),
            float(row.get("handicap") or 0))


def _parse_removed_row(text: str) -> Optional[RowKey]:
    try:
        return removed_key(text)
    except InvalidFrame:
        return None


class BetfairOddsFeed:
    def __init__(
        self, *, api_key: str, ws_url: str, mode: str = "delta",
        max_message_bytes: int = 8 * 1024 * 1024,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
        connect: Optional[Callable[..., Any]] = None,
        sports: Optional[list[str]] = None,
        auth_timeout: float = 8, subscription_timeout: float = 8,
        snapshot_timeout: float = 15, receive_timeout: float = 45,
        stable_session_seconds: float = 60,
        jitter: Callable[[float, float], float] = random.uniform,
    ):
        if type(max_message_bytes) is not int or not 0 < max_message_bytes <= 64 * 1024 * 1024:
            raise ValueError("max_message_bytes must be an integer between 1 and 67108864")
        self.max_message_bytes = max_message_bytes
        for name, value in (("auth_timeout", auth_timeout), ("subscription_timeout", subscription_timeout),
                            ("snapshot_timeout", snapshot_timeout), ("receive_timeout", receive_timeout),
                            ("stable_session_seconds", stable_session_seconds)):
            if isinstance(value, bool) or not math.isfinite(value) or value <= 0:
                raise ValueError(name + " must be finite and positive")
            setattr(self, name, value)
        if sports is not None and (not isinstance(sports, list) or any(
                not isinstance(sport, str) or not sport.strip() for sport in sports)):
            raise ValueError("sports must be a list of sport names")
        self.sports = sorted(set(sport.strip().lower() for sport in sports)) if sports is not None else None
        self._jitter = jitter
        self._lifecycle_lock = asyncio.Lock()
        self.connection_state = "disconnected"
        self._session_ready_at = None
        self._last_session_stable = False
        self.reconnect_reasons = Counter()
        self.last_reconnect_reason = None
        self.provider_backlog_bytes = None
        self.provider_backlog_max_bytes = 0
        self._index = CandidateIndex()
        self._timings = {name: TimingWindow() for name in (
            "source_to_provider", "provider_to_local", "source_to_local", "frame_application")}
        self._clock_skew = Counter()
        self.api_key = api_key
        self.ws_url = ws_url
        self.feeds = [LIVE_FEED]
        # "full" updates carry whole events, team names included; "delta"
        # frames carry changed runner rows and head/new identity updates.
        self.mode = mode
        self.clock = clock
        self.wall_clock = wall_clock
        self._connect = connect or websockets.connect
        self._events: Dict[str, Dict[str, Dict[str, Any]]] = {}
        self._quote_times: Dict[str, Dict[str, Dict[RowKey, float]]] = {}
        self._pending_snapshots: Dict[str, tuple[dict, dict]] = {}
        self._snapshotted: set = set()
        self._stale: Dict[str, bool] = {}
        self._revisions: dict[str, tuple[int, int]] = {}
        self._snapshot_chunks: dict[str, tuple[tuple[int, int], int]] = {}
        self._snapshot_evidence: dict[str, tuple[float, tuple[float, float, float], bool, int]] = {}
        self._freshness: dict[str, tuple[float, float, float]] = {}
        self._deferred_notifications: list[tuple[str, str, str]] = []
        self._connected = False
        self._alive_at: Optional[float] = None
        self._task: Optional[asyncio.Task] = None
        self.disabled: Optional[str] = "no_monitored_sports" if self.sports == [] else None
        self._suspension_callback = None
        self._notification_tasks: set = set()
        self._pending_notifications = OrderedDict()
        self.stats = {"frames": 0, "errors": 0, "reconnects": 0,
                      "ignored_revisions": 0, "resyncs": 0, "filtered_revision_skips": 0,
                      "notification_overflow": 0, "notification_timeouts": 0}

    # Cache reads --------------------------------------------------------

    def events(self, feed: str) -> Dict[str, Dict[str, Any]]:
        return self._events.get(feed, {})

    def candidate_window(self, sport, starts, tolerance):
        return self._index.window(sport, starts, tolerance)

    def record_transport_timing(self, frame, received_wall):
        if frame.get("type") not in {"snapshot", "delta", "update"}:
            return
        try:
            ingest = parse_timestamp(frame["meta"]["receivedAt"])
        except (KeyError, InvalidFrame, TypeError):
            return
        def add(name, milliseconds):
            if milliseconds < 0:
                self._clock_skew[name] += 1
            else:
                self._timings[name].add(milliseconds)
        add("provider_to_local", (received_wall - ingest) * 1000)
        changes = frame.get("events", frame.get("changed", {}))
        stamps = {event.get("ts") for event in changes.values() if isinstance(event, dict)
                  and type(event.get("ts")) in (int, float) and math.isfinite(event["ts"]) and event["ts"] > 0}
        for stamp in stamps:
            add("source_to_provider", ingest * 1000 - stamp)
            add("source_to_local", received_wall * 1000 - stamp)

    def feed_age_seconds(self, feed: str) -> Optional[float]:
        """Seconds since the socket carrying ``feed`` last proved alive.

        None until the feed's snapshot has arrived on the current connection
        and whenever the socket is down, so books are never trusted then.
        """
        if not self._connected or self._alive_at is None or feed not in self._snapshotted:
            return None
        return max(0.0, self.clock() - self._alive_at)

    def observation_age_seconds(self, feed: str, event_id: str, rows) -> Optional[float]:
        """Age of the oldest runner observation in the selected market.

        Receipt time is measured locally: this does not assert an upstream
        source timestamp. Heartbeats and unrelated rows never refresh it.
        """
        if self.feed_age_seconds(feed) is None or not rows:
            return None
        times = self._quote_times.get(feed, {}).get(event_id, {})
        stamps = [times.get(_row_key(row)) for row in rows]
        if any(stamp is None for stamp in stamps):
            return None
        return max(0.0, self.clock() - min(stamps))

    def quote_age_seconds(self, feed: str, event_id: str, rows) -> Optional[float]:
        """Age of the oldest source confirmation of these specific rows."""
        return self._source_age(feed, event_id, rows, "_confirmation_times")

    def price_change_age_seconds(self, feed: str, event_id: str, rows) -> Optional[float]:
        """Age of the oldest evidenced price change, independent of confirmation."""
        return self._source_age(feed, event_id, rows, "_source_times")

    def _source_age(self, feed, event_id, rows, field):
        if self.feed_age_seconds(feed) is None or not rows:
            return None
        times = self.events(feed).get(event_id, {}).get(field, {})
        stamps = [times.get(_row_key(row)) for row in rows]
        if any(stamp is None for stamp in stamps):
            return None
        return max(0.0, self.clock() - min(stamps))

    def _record_source_times(self, event: dict, previous: dict, change: dict,
                             touched: Optional[set] = None) -> None:
        """Record source and confirmation times for the rows ``change`` affects.

        ``touched`` lists the row keys a delta added, replaced or removed. Every
        other row is then the same object as in ``previous``, so only touched
        rows are compared. A live board carries hundreds of rows per event and
        many deltas a second: scanning every row per delta saturated the event
        loop. Without ``touched`` (snapshots, full updates) every row is compared.
        """
        # ts describes a changed market, not every row retransmitted in full mode.
        identity = ("team1", "team2", "sport", "openTimestamp")
        if any(previous.get(field) != event.get(field) for field in identity):
            previous = {}
        old_rows = previous.get("rows", {})
        rows = event["rows"]
        fields = ("backOdds", "layOdds")
        if touched is not None and previous:
            changed = {key for key in touched if key in rows and (
                key not in old_rows or any(rows[key].get(f) != old_rows[key].get(f) for f in fields))}
            # Stored timing maps only hold keys of the rows they were recorded
            # with, so untouched keys stay valid and touched keys are rechecked.
            times = dict(previous.get("_source_times", {}))
            confirmations = dict(previous.get("_confirmation_times", {}))
            affected = set()
            for key in touched:
                current = rows.get(key)
                if key not in rows:
                    if key in old_rows:
                        affected.add(key[0])
                    times.pop(key, None)
                    confirmations.pop(key, None)
                    continue
                if old_rows.get(key) != current:
                    affected.add(key[0])
                    confirmations.pop(key, None)
                if key in changed:
                    times.pop(key, None)
        else:
            changed = {key for key, row in rows.items()
                       if key not in old_rows or any(row.get(f) != old_rows[key].get(f) for f in fields)}
            times = {key: stamp for key, stamp in previous.get("_source_times", {}).items()
                     if key in rows and key not in changed}
            affected = {key[0] for key, row in rows.items() if old_rows.get(key) != row}
            affected.update(key[0] for key in old_rows if key not in rows)
            confirmations = {key: stamp for key, stamp in previous.get("_confirmation_times", {}).items()
                             if key in rows and old_rows.get(key) == rows[key]}
        explicit = change.get("marketId")
        supplied = {_row_key(row) for row in change.get("rows", change.get("markets", []))}
        # A delta explicitly contains confirmed rows. Full-mode retransmissions
        # also contain unrelated markets: only an identified changed market counts.
        supplied_markets = {key[0] for key in supplied}
        targets = supplied_markets | affected if "rows" in change else affected
        if not targets and len(supplied_markets) == 1:
            targets = supplied_markets
        if explicit is not None:
            targets = {str(explicit)}
        present_markets = {key[0] for key in rows}
        market_times = {market: dict(stamp) for market, stamp in previous.get("_market_source_times", {}).items()
                        if market in present_markets}
        try:
            raw = change.get("ts")
            timestamp = float(raw) / 1000
            age = self.wall_clock() - timestamp
            valid = not isinstance(raw, bool) and math.isfinite(age) and timestamp > 0 and age >= 0
        except (TypeError, ValueError, OverflowError):
            valid = False
        if valid and len(targets) == 1:
            stamp = self.clock() - age
            for key in changed:
                if key in supplied and key[0] in targets:
                    times[key] = stamp
            for key in supplied:
                if key in rows and key[0] in targets:
                    confirmations[key] = stamp
            market_times[next(iter(targets))] = {"published_at": timestamp, "observed_at": self.clock()}
        if times:
            event["_source_times"] = times
        else:
            event.pop("_source_times", None)
        for field, values in (("_confirmation_times", confirmations), ("_market_source_times", market_times)):
            if values:
                event[field] = values
            else:
                event.pop(field, None)

    def _record_suspensions(self, event: dict, previous: dict, change: dict, feed: str, event_id: str) -> None:
        """Capture the first timestamped SUSPENDED transition per market."""
        identity = ("team1", "team2", "sport", "openTimestamp")
        if any(previous.get(field) != event.get(field) for field in identity):
            previous = {}
        status = event.get("_market_status", {})
        incidents = {market: dict(incident) for market, incident in
                     previous.get("_market_suspensions", {}).items()
                     if status.get(market) == "SUSPENDED"}
        try:
            raw = change.get("ts")
            published = float(raw) / 1000
            valid = (not isinstance(raw, bool) and math.isfinite(published)
                     and 0 < published <= self.wall_clock())
        except (TypeError, ValueError, OverflowError):
            valid = False
        for market, state in status.items():
            if (state == "SUSPENDED" and market not in incidents
                    and previous.get("_market_status", {}).get(market) != "SUSPENDED"
                    and change.get("status") == "SUSPENDED" and valid):
                incidents[market] = {"published_at": published,
                                     "observed_at": self.clock(),
                                     "reason": change.get("suspendReason")}
                if self._suspension_callback is not None:
                    self._deferred_notifications.append((feed, event_id, market))
        if incidents:
            event["_market_suspensions"] = incidents
        else:
            event.pop("_market_suspensions", None)

    def on_suspension(self, callback) -> None:
        self._suspension_callback = callback

    async def _notify_suspension(self, feed: str, event_id: str, market_id: str) -> None:
        try:
            await self._suspension_callback(feed, event_id, market_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Betfair suspension callback failed")

    def _schedule_notifications(self):
        self._notification_tasks.difference_update(task for task in list(self._notification_tasks) if task.done())
        for key in self._deferred_notifications:
            if key not in self._pending_notifications and len(self._pending_notifications) >= 128:
                self._pending_notifications.popitem(last=False)
                self.stats["notification_overflow"] += 1
            self._pending_notifications[key] = None
        self._deferred_notifications.clear()
        for _ in range(min(len(self._pending_notifications), 4 - len(self._notification_tasks))):
            task = asyncio.create_task(self._drain_notifications())
            self._notification_tasks.add(task)
            task.add_done_callback(self._notification_tasks.discard)

    async def _drain_notifications(self):
        while self._pending_notifications:
            key, _ = self._pending_notifications.popitem(last=False)
            try:
                async with asyncio.timeout(3):
                    await self._notify_suspension(*key)
            except TimeoutError:
                self.stats["notification_timeouts"] += 1

    def is_stale(self, feed: str) -> bool:
        board_age = self.board_age_seconds(feed)
        snapshot_age = self.snapshot_age_seconds(feed)
        return (feed not in self._snapshotted or self._stale.get(feed, True)
                or board_age is None or snapshot_age is None
                or board_age >= LIVE_STALE_SECONDS or snapshot_age >= LIVE_STALE_SECONDS)

    def board_age_seconds(self, feed: str) -> Optional[float]:
        evidence = self._freshness.get(feed)
        return None if evidence is None else evidence[1] + max(0, self.clock() - evidence[0])

    def snapshot_age_seconds(self, feed: str) -> Optional[float]:
        evidence = self._freshness.get(feed)
        return None if evidence is None else evidence[2] + max(0, self.clock() - evidence[0])

    def _invalidate(self, feed: str) -> None:
        self._snapshotted.discard(feed)
        self._stale[feed] = True
        self._pending_snapshots.pop(feed, None)
        self._snapshot_chunks.pop(feed, None)
        self._snapshot_evidence.pop(feed, None)
        self._deferred_notifications.clear()
        self.stats["resyncs"] += 1

    # Cache writes -------------------------------------------------------

    @staticmethod
    def _event_from_api(event: Dict[str, Any], previous: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        stored = {key: value for key, value in event.items() if key != "markets"}
        stored.pop("_source_times", None)
        stored.pop("_market_suspensions", None)
        stored["rows"] = {_row_key(row): dict(row) for row in event.get("markets") or []}
        previous = previous or {}
        if previous and any(previous.get(field) != stored.get(field)
                            for field in ("team1", "team2", "sport", "openTimestamp")):
            previous = {}
        present = {key[0] for key in stored["rows"]}
        stored["_market_status"] = {key: value for key, value in previous.get("_market_status", {}).items() if key in present}
        in_play = {key: value for key, value in previous.get("_market_in_play", {}).items() if key in present}
        if in_play:
            stored["_market_in_play"] = in_play
        if previous.get("_unscoped_market_in_play") is False:
            stored["_unscoped_market_in_play"] = False
        if previous.get("_unscoped_market_status"):
            stored["_unscoped_market_status"] = previous["_unscoped_market_status"]
        changed = {key[0] for key, row in stored["rows"].items()
                   if previous.get("rows", {}).get(key) != row}
        changed.update(key[0] for key in previous.get("rows", {}) if key not in stored["rows"])
        BetfairOddsFeed._update_market_status(stored, event, changed)
        return stored

    @staticmethod
    def _update_market_status(event: dict, change: dict, affected: set) -> None:
        status = change.get("status")
        explicit = change.get("marketId")
        targets = {str(explicit)} if explicit is not None else affected
        if not targets:
            present = {key[0] for key in event["rows"]}
            if len(present) == 1:
                targets = present
        if status is not None and len(targets) == 1:
            status = str(status).upper()
            event.setdefault("_market_status", {})[next(iter(targets))] = status
        elif status is not None and str(status).upper() != "OPEN":
            # Whole-event frames don't always identify which market changed.
            # Preserve uncertainty rather than applying its status to all markets.
            event["_unscoped_market_status"] = str(status).upper()
        in_play = change.get("inPlay")
        if in_play is not None and len(targets) == 1:
            event.setdefault("_market_in_play", {})[next(iter(targets))] = in_play
        elif in_play is False:
            event["_unscoped_market_in_play"] = False

    def apply_frame(self, frame: Dict[str, Any]) -> None:
        """Validate completely, then publish one atomic board transition.

        Invalid data raises ConnectionError, causing the stream loop to reconnect
        for an authoritative snapshot. Retained rows are never usable meanwhile.
        """
        self._alive_at = self.clock()
        started = time.perf_counter()
        try:
            require(isinstance(frame, dict), "frame must be an object")
            self._apply_validated_frame(frame)
        except InvalidFrame:
            self._invalidate(LIVE_FEED)
            raise
        finally:
            self._timings["frame_application"].add((time.perf_counter() - started) * 1000)

    def _apply_validated_frame(self, frame: dict) -> None:
        kind = frame.get("type")
        feed = frame.get("feed")
        require(isinstance(kind, str), "missing or invalid frame type")
        require(feed is None or isinstance(feed, str), "invalid feed")
        if feed is not None and feed != LIVE_FEED:
            return
        if kind == "stale":
            self._stale[LIVE_FEED] = True
            return
        if kind not in {"snapshot", "update", "delta"}:
            return
        feed = LIVE_FEED
        revision, received_at = validate_frame(frame, feed)
        previous_revision = self._revisions.get(feed)
        if kind != "snapshot":
            require(feed not in self._pending_snapshots, "Betfair update arrived before snapshot completion")
            require(feed in self._snapshotted, "update requires a complete snapshot")
        if previous_revision is not None and revision <= previous_revision:
            # A complete snapshot may repair an invalidated cache at the same revision.
            if not (kind == "snapshot" and feed not in self._snapshotted and revision == previous_revision):
                self.stats["ignored_revisions"] += 1
                return
        if kind != "snapshot" and previous_revision is not None:
            # This connection deliberately has no sports filter. Filtered gaps
            # are not documented as packet loss; do not reuse this policy there.
            if self.sports is not None:
                if revision[0] != previous_revision[0] or revision[1] != previous_revision[1] + 1:
                    self.stats["filtered_revision_skips"] += 1
            elif revision[0] == previous_revision[0]:
                require(revision[1] == previous_revision[1] + 1, "uncertain delta continuity")
            else:
                # No-change snapshot diffs may be omitted; seq need not advance by one.
                require(revision[1] == 0, "missing snapshot revision boundary")
        if kind == "delta":
            for event_id, change in frame["events"].items():
                require(event_id in self._events.get(feed, {}) or change.get("new") is True,
                        "delta references an unknown event")
        meta = frame["meta"]
        # Wall-clock skew can only increase age relative to provider evidence.
        transit = max(0.0, self.wall_clock() - received_at - meta["age_ms"] / 1000)
        evidence = (self.clock(), meta["age_ms"] / 1000 + transit,
                    meta["snapshot_age_ms"] / 1000 + transit)
        stale = meta["stale"]
        board = dict(self._events.get(feed, {}))
        quote_times = dict(self._quote_times.get(feed, {}))
        self._deferred_notifications.clear()
        if kind == "snapshot":
            # Never expose a partial candidate set, including during re-sync.
            self._snapshotted.discard(feed)
            if "final" in frame:
                pending = self._snapshot_chunks.get(feed)
                if pending is None:
                    require(frame["seq"] == 0, "snapshot starts with a missing chunk")
                else:
                    require(pending == (revision, frame["seq"]), "snapshot chunk revision/order mismatch")
                    first_received, first, first_stale, first_count = self._snapshot_evidence[feed]
                    require(received_at == first_received, "snapshot chunks disagree on board timestamp")
                    require(meta["event_count"] == first_count, "snapshot chunks disagree on event count")
                    elapsed = max(0, self.clock() - first[0])
                    evidence = (self.clock(), max(evidence[1], first[1] + elapsed),
                                max(evidence[2], first[2] + elapsed))
                    stale = stale or first_stale
                self._snapshot_evidence[feed] = (received_at, evidence, stale, meta["event_count"])
                self._snapshot_chunks[feed] = (revision, frame["seq"] + 1)
            if "final" not in frame or feed not in self._pending_snapshots:
                self._pending_snapshots[feed] = ({}, {})
            board, quote_times = self._pending_snapshots[feed]
            require(not set(board).intersection(frame["liveMap"]), "duplicate event across snapshot chunks")
            for event_id, event in (frame.get("liveMap") or {}).items():
                if isinstance(event, dict):
                    board[str(event_id)] = self._event_from_api(event)
                    quote_times[str(event_id)] = {key: self.clock() for key in board[str(event_id)]["rows"]}
            if frame.get("final", True) is True:
                # Filtered metadata may describe the global board. Chunk order
                # and revision remain strict; global event_count isn't subset size.
                require(len(board) == meta["event_count"] if self.sports is None
                        else len(board) <= meta["event_count"], "incomplete snapshot event count")
                # One synchronous swap publishes rows and their original receipt
                # times together; old events absent from this snapshot disappear.
                self._pending_snapshots.pop(feed, None)
                self._snapshot_chunks.pop(feed, None)
                self._snapshot_evidence.pop(feed, None)
                self._snapshotted.add(feed)
        elif kind == "update":
            for event_id, event in (frame.get("changed") or {}).items():
                if isinstance(event, dict):
                    previous = board.get(str(event_id), {})
                    board[str(event_id)] = self._event_from_api(event, previous)
                    self._record_source_times(board[str(event_id)], previous, event)
                    self._record_suspensions(board[str(event_id)], previous, event, feed, str(event_id))
                    quote_times[str(event_id)] = {key: self.clock() for key in board[str(event_id)]["rows"]}
        elif kind == "delta":
            for event_id, change in (frame.get("events") or {}).items():
                new_event = change.get("new") is True
                previous = board.get(event_id, {})
                if previous and not new_event:
                    # Deltas replace individual rows and metadata. Only these
                    # containers are mutated before the new board is published.
                    candidate = {**previous, "rows": dict(previous["rows"])}
                    for field in ("_market_status", "_market_in_play"):
                        if field in previous:
                            candidate[field] = dict(previous[field])
                    board[event_id] = candidate
                incident_previous = previous if not new_event else {}
                if new_event or "head" in change:
                    previous = {}
                self._apply_delta(board, event_id, change)
                updated = board[event_id]
                removed = [key for text in change.get("removedRows") or []
                           if (key := _parse_removed_row(text)) is not None]
                touched = {_row_key(row) for row in change.get("rows") or []}
                touched.update(removed)
                self._record_source_times(updated, previous, change, touched)
                self._record_suspensions(updated, incident_previous, change, feed, event_id)
                times = {} if new_event else dict(quote_times.get(event_id, {}))
                quote_times[event_id] = times
                for row in change.get("rows") or []:
                    times[_row_key(row)] = self.clock()
                # Only removed rows can leave a receipt time without its row.
                for key in removed:
                    if key not in updated["rows"]:
                        times.pop(key, None)
        else:
            return
        for event_id in frame.get("removed") or []:
            board.pop(str(event_id), None)
            quote_times.pop(str(event_id), None)
        self.stats["frames"] += 1
        if kind == "snapshot" and feed in self._pending_snapshots:
            return
        self._events[feed], self._quote_times[feed] = board, quote_times
        changed_ids = None if kind == "snapshot" else set(frame.get("events", frame.get("changed", {}))) | set(frame["removed"])
        self._index.sync(board, changed_ids)
        if previous_revision is not None and revision[0] == previous_revision[0]:
            # Deltas cannot reset the full-snapshot heartbeat, even if a later
            # frame reports a smaller age. Only a new snapshot revision can.
            old_age = self.snapshot_age_seconds(feed)
            if old_age is not None:
                evidence = (evidence[0], evidence[1], max(evidence[2], old_age))
        self._revisions[feed] = revision
        self._freshness[feed] = evidence
        self._stale[feed] = stale
        self._schedule_notifications()

    @staticmethod
    def _apply_delta(board: Dict[str, Dict[str, Any]], event_id: str, change: Dict[str, Any]) -> None:
        if change.get("new") is True:
            board[event_id] = {"rows": {}}
        event = board.setdefault(event_id, {"rows": {}})
        if "head" in change:
            # Replace identity metadata, retaining only rows and stream state.
            # Omitted head fields must not survive from the previous identity.
            head = change["head"] or {}
            identity_changed = any(event.get(field) != head.get(field)
                                   for field in ("team1", "team2", "sport", "openTimestamp"))
            event = {**{key: event[key] for key in
                        ("status", "suspendReason", "inPlay", "ts", "batch", "_market_status", "_unscoped_market_status",
                         "_market_in_play", "_unscoped_market_in_play") if key in event},
                     **{key: value for key, value in head.items() if key not in {"rows", "markets"}},
                     "rows": event["rows"]}
            board[event_id] = event
            if identity_changed:
                for field in ("_market_status", "_unscoped_market_status", "_market_in_play", "_unscoped_market_in_play"):
                    event.pop(field, None)
        for row in change.get("rows") or []:
            event["rows"][_row_key(row)] = dict(row)
        for text in change.get("removedRows") or []:
            key = _parse_removed_row(text)
            if key is not None:
                event["rows"].pop(key, None)
        affected = {str(row["marketId"]) for row in change.get("rows") or [] if row.get("marketId") is not None}
        affected.update(key[0] for text in change.get("removedRows") or []
                        if (key := _parse_removed_row(text)) is not None)
        BetfairOddsFeed._update_market_status(event, change, affected)
        present = {key[0] for key in event["rows"]}
        if "_market_status" in event:
            event["_market_status"] = {key: value for key, value in event["_market_status"].items() if key in present}
        if "_market_in_play" in event:
            event["_market_in_play"] = {key: value for key, value in event["_market_in_play"].items() if key in present}
        for field in ("status", "suspendReason", "inPlay", "ts", "batch"):
            if field in change:
                event[field] = change[field]

    # Stream -------------------------------------------------------------

    def _fatal(self, code: Any) -> bool:
        if code in _FATAL_ERRORS:
            self.disabled = str(code)
            logger.critical(
                "betfair-odds stream disabled: %s (check BETFAIR_ODDS_API_KEY and plan)", code)
            return True
        return False

    async def stream_once(self) -> None:
        """Run one acknowledged session; every disconnect invalidates readiness."""
        self._session_ready_at = None
        self._last_session_stable = False
        self.connection_state = "connecting"
        self._connected = False
        self._snapshotted.clear()
        self._index.clear()
        self.provider_backlog_bytes = None
        for feed in self.feeds:
            self._events[feed] = {}
            self._quote_times[feed] = {}
        self._pending_snapshots.clear()
        self._snapshot_chunks.clear()
        self._snapshot_evidence.clear()
        self._revisions.clear()
        self._freshness.clear()
        self._stale.clear()
        try:
            async with self._connect(self.ws_url, ping_interval=None, max_size=self.max_message_bytes,
                                     open_timeout=self.auth_timeout, close_timeout=2) as socket:
                self._connected = True
                try:
                    await run_session(self, socket)
                finally:
                    # Invalidate before waiting for the socket close handshake.
                    self._connected = False
                    self._snapshotted.clear()
                    self._stale[LIVE_FEED] = True
        finally:
            self._last_session_stable = (self._session_ready_at is not None
                and self.clock() - self._session_ready_at >= self.stable_session_seconds)
            self._connected = False
            self.connection_state = "disabled" if self.disabled else "disconnected"
            self._invalidate(LIVE_FEED)
            self._pending_notifications.clear()
            for task in list(self._notification_tasks):
                task.cancel()
            await asyncio.gather(*list(self._notification_tasks), return_exceptions=True)

    async def _stream_loop(self) -> None:
        backoff = 1.0
        while self.disabled is None:
            reason = "connection_closed"
            try:
                await self.stream_once()
            except asyncio.CancelledError:
                raise
            except Exception as error:
                self.stats["errors"] += 1
                reason = (error.reason if isinstance(error, SessionError) else
                          "invalid_frame" if isinstance(error, (InvalidFrame, ValueError)) else "transport_error")
                logger.warning("betfair-odds stream disconnected: %s", reason)
            self.last_reconnect_reason = reason
            self.reconnect_reasons[reason] += 1
            if self.disabled is not None:
                return
            if self._last_session_stable:
                backoff = 1.0
            self.stats["reconnects"] += 1
            self.connection_state = "backoff"
            delay = self._jitter(30, 60) if reason == "connection_cap" else self._jitter(backoff / 2, backoff)
            await asyncio.sleep(delay)
            backoff = min(backoff * 2, 30.0)

    async def start(self) -> None:
        async with self._lifecycle_lock:
            if self.disabled or (self._task is not None and not self._task.done()):
                return
            self._task = asyncio.create_task(self._stream_loop())
            logger.info("betfair-odds stream started: %s feeds=%s mode=%s sports=%s",
                        self.ws_url, self.feeds, self.mode, self.sports)

    async def close(self) -> None:
        async with self._lifecycle_lock:
            task, self._task = self._task, None
            if task is not None:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            self._connected = False
            self.connection_state = "closed"
            self._invalidate(LIVE_FEED)
            self._pending_notifications.clear()
            for task in list(self._notification_tasks):
                task.cancel()
            await asyncio.gather(*list(self._notification_tasks), return_exceptions=True)
            self._notification_tasks.clear()

    def get_stats(self) -> Dict[str, Any]:
        return {
            **self.stats,
            "connected": self._connected,
            "disabled": self.disabled,
            "connection_state": self.connection_state,
            "sports": self.sports,
            "reconnect_reasons": dict(self.reconnect_reasons),
            "last_reconnect_reason": self.last_reconnect_reason,
            "provider_backlog_bytes": self.provider_backlog_bytes,
            "provider_backlog_max_bytes": self.provider_backlog_max_bytes,
            "notification_pending": len(self._pending_notifications),
            "notification_active": len(self._notification_tasks),
            "latency_ms": {name: window.report() for name, window in self._timings.items()},
            "clock_skew_samples": dict(self._clock_skew),
            "feeds": {feed: {"events": len(self.events(feed)),
                             "age_seconds": self.feed_age_seconds(feed),
                             "board_age_seconds": self.board_age_seconds(feed),
                             "snapshot_age_seconds": self.snapshot_age_seconds(feed),
                             "revision": self._revisions.get(feed),
                             "stale": self.is_stale(feed)} for feed in self.feeds},
        }
