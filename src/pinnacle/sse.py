"""SSE client for real-time Pinnodds dropping-odds updates.

Drops sent while the stream is reconnecting are not replayed by the stream.
After a reconnect the client asks ``/api/drops`` once for the full-game
moneyline drops of the gap (at most ``source_max_age_seconds`` back, since
older alerts are rejected anyway) when the plan's REST budget allows, and
feeds them through the normal path. The buffer omits ``sport_id`` and
``starts``, so only events this client already knows are backfilled, and a
drop never overwrites a newer price for its side or repeats a drop already
received. https://pinnodds.com/docs (GET /api/drops). The Stream plan keeps
its REST allowance for live sport boards, so it runs without backfill
(``backfill_enabled=False``).
"""

from __future__ import annotations

import asyncio
import json
import math
import random
import time
import uuid
from copy import deepcopy
from collections import Counter
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterable, Optional
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import aiohttp

from ..utils.logger import get_logger
from ..utils.runtime_timing import TimingWindow
from ..utils.provider_errors import ProviderErrorLog
from .health import retry_after_seconds
from .sport_board import resolve_other_sport
from .sports import canonical_sport_id, resolve_pinnodds_sports
from .moneyline import SnapshotValidationError, full_match_moneyline

logger = get_logger(__name__)


# Error codes that mean the key or plan cannot stream: reconnecting cannot help,
# whether Pinnodds says so on connect or mid-stream (https://pinnodds.com/docs#sse-errors).
FATAL_STREAM_ERRORS = frozenset({
    "missing_key", "invalid_key", "expired", "invalid_token", "unauthorized", "plan_lacks_sse",
    "key_expired", "plan_expired", "plan_forbidden",
})
# The stream's last frame when Pinnodds closes it: {"type": "evicted", "cap": ...}.
# cap "user" means a newer connection with this key took the stream over; reconnecting
# would only evict that one in turn, so the feed stops (https://pinnodds.com/docs#sse-live).
EVICTED_BY_NEWER_CONNECTION = "evicted_by_newer_connection"


class PinnoddsAccessDenied(ConnectionError):
    """Pinnodds refused the key or plan (HTTP 401/403); reconnecting cannot help."""

    def __init__(self, status: int, code: str, body: str):
        super().__init__(f"Pinnodds SSE returned HTTP {status}: {body[:500]}")
        self.status = status
        self.code = code

    @staticmethod
    def code_from_body(body: str) -> str:
        """Read the error code from a refused stream's body.

        Pinnodds frames SSE failures as ``data: {"type":"error","error":...}``
        (https://pinnodds.com/docs#errors); plain JSON bodies are accepted too.
        """
        lines = [line.strip() for line in body.splitlines()]
        payloads = [line[5:].strip() for line in lines if line.startswith("data:")] or [body]
        for payload in payloads:
            try:
                code = json.loads(payload).get("error")
            except (ValueError, AttributeError):
                continue
            if code:
                return str(code)
        return "access_denied"


class PinnoddsSSEClient:
    """Pinnodds SSE client."""

    SOCCER_SPORT_ID = 1
    MONEYLINE_MARKETS = {"moneyline", "money_line", "ml"}
    GAME_IDENTITY_FIELDS = (
        "game_number", "gameNumber", "game", "matchup_number",
        "description", "event_description", "name", "title",
    )

    def __init__(
        self,
        sse_url: Optional[str] = None,
        api_key: str = "",
        max_concurrent_tasks: int = 1000,
        max_concurrent_callbacks: int = 100,
        drop_book_max_age_seconds: float = 300.0,
        drop_book_coherence_seconds: float = 10.0,
        event_state_ttl_seconds: Optional[float] = None,
        max_event_state_entries: int = 10000,
        source_max_age_seconds: float = 30.0,
        snapshot_min_interval_seconds: float = 0,
        snapshot_retry_delay_seconds: float = 0.05,
        rest_snapshots_enabled: bool = True,
        outcome_count_provider: Optional[Callable[[Dict[str, Any]], Optional[int]]] = None,
        rest_snapshot_sport_ids: Optional[Iterable[int]] = None,
        rest_budget: Optional[Any] = None,
        stream_idle_seconds: Optional[float] = 60.0,
        sport_board: Optional[Any] = None,
        errors: Optional[ProviderErrorLog] = None,
        backfill_enabled: bool = True,
        connect_timeout_seconds: float = 5.0,
        bootstrap_max_age_seconds: float = 5.0,
    ):
        """
        Initialize the Pinnodds streaming client.

        Args:
            sse_url: Live SSE URL, https://pinnodds.com/odds-drop (in-play only)
            api_key: Pinnodds API key
            max_concurrent_tasks: Maximum queued callback tasks before dropping events
            max_concurrent_callbacks: Semaphore limit for callback execution
            drop_book_max_age_seconds: Max age for cached drop-side prices per event
            drop_book_coherence_seconds: Max timestamp gap between cached sides
                before a reconstructed moneyline is treated as unsafe
            event_state_ttl_seconds: Max age for per-event bookkeeping maps
            max_event_state_entries: Hard cap for per-event bookkeeping maps
            rest_snapshots_enabled: Use Pinnodds REST snapshots for every sport
            rest_snapshot_sport_ids: Sports that keep REST snapshots when
                rest_snapshots_enabled is False, because outcome_count_provider
                has no data for them (betfair-odds does not carry them)
            stream_idle_seconds: Reconnect after this long without any bytes
                on the stream (data, handshake or keep-alive); None waits forever
            sport_board: Live volleyball board (PinnoddsSportBoard); sport-10
                "Other" events on it are treated as volleyball (14)
        """
        self.sse_url = sse_url or "https://pinnodds.com/odds-drop"
        self.api_key = api_key
        self.stream_idle_seconds = stream_idle_seconds
        for value in (connect_timeout_seconds, bootstrap_max_age_seconds):
            if not math.isfinite(value) or value <= 0:
                raise ValueError("Connection and bootstrap deadlines must be finite and positive")
        self.connect_timeout_seconds = connect_timeout_seconds
        self.bootstrap_max_age_seconds = min(bootstrap_max_age_seconds, source_max_age_seconds)
        self._stream_retry_at = 0.0
        self._stop_event = asyncio.Event()
        # The latest Pinnodds failure per operation ("stream", "snapshot",
        # "health", ...), explained for the dashboard.
        self.errors = errors if errors is not None else ProviderErrorLog("pinnodds")
        self.sport_board = sport_board
        self.idle_timeout_count = 0
        # SSE comment lines (": ...") seen: Pinnodds does not document stream
        # keep-alives, so whether it sends any decides how long silence may last.
        self.keepalive_comments = 0
        self._idle_warning_logged = False
        # Stream alerts with and without the undocumented ``limit`` field
        # (Pinnacle's max stake; see limits.py and PINNACLE_MIN_LIMIT).
        self.limit_present_count = 0
        self.limit_missing_count = 0
        self.raw_drop_observer = None
        # Called with (event_id, sport_id) for every live drop received, also
        # those that later fail their REST snapshot and are never dispatched.
        self.drop_activity: Optional[Callable[[str, Any], None]] = None
        # Monotonic time the current stream connection was opened.
        self.connected_monotonic: Optional[float] = None
        self.alert_receipt_observer = None
        self._source_max_age_seconds = source_max_age_seconds
        self.stale_source_count = 0
        self._source_updates = {}
        self.prematch_rejected_count = 0
        self.disabled_reason: Optional[str] = None
        self.rest_snapshots_enabled = rest_snapshots_enabled
        self.rest_snapshot_sport_ids = frozenset(rest_snapshot_sport_ids or ())
        self._outcome_count_provider = outcome_count_provider
        # The plan's shared REST budget (PinnoddsRestBudget); None = unlimited.
        self.rest_budget = rest_budget
        self.rest_budget_denials = 0
        self._snapshot_min_interval_seconds = snapshot_min_interval_seconds
        if not math.isfinite(snapshot_min_interval_seconds) or snapshot_min_interval_seconds < 0:
            raise ValueError("snapshot_min_interval_seconds must be finite and nonnegative")
        if not math.isfinite(snapshot_retry_delay_seconds) or snapshot_retry_delay_seconds < 0:
            raise ValueError("snapshot_retry_delay_seconds must be finite and nonnegative")
        self._snapshot_retry_delay_seconds = snapshot_retry_delay_seconds
        self._snapshot_lock = asyncio.Lock()
        self._snapshot_next_request_at = 0.0
        self._snapshot_retry_at: Dict[str, float] = {}
        self._snapshot_tasks: Dict[str, asyncio.Task] = {}
        self._snapshot_drops: Dict[str, Dict[str, Any]] = {}
        self.snapshot_requests = 0
        self.snapshot_failures = 0
        self.snapshot_failure_reasons = Counter()
        self.last_snapshot_failure = None
        # Entry price checks that ended without a REST copy, by reason, and
        # the latest reason per event (bounded) for the engine's evidence.
        self.verification_failures = Counter()
        self._verification_failure_by_event: Dict[str, Dict[str, Any]] = {}
        # Reconnect backfill from /api/drops (off on the Stream plan).
        self.backfill_enabled = backfill_enabled
        self._disconnected_at: Optional[float] = None
        # (event, side, from, to) of recent drops, to skip ones already seen.
        self._recent_drop_keys: Dict[tuple, float] = {}
        self._backfill_task: Optional[asyncio.Task] = None
        self.backfill_requests = 0
        self.backfill_drops = 0
        self.backfill_skipped = 0
        self.backfill_denied = 0

        self.session: Optional[aiohttp.ClientSession] = None
        self.response: Optional[aiohttp.ClientResponse] = None
        self.running = False
        # Exponential reconnect backoff, as Pinnodds recommends: 1 s, 2 s, 4 s ...
        # capped at 30 s; a connection that stays up that long resets it.
        self.reconnect_delay = 1.0
        self.max_reconnect_delay = 30.0
        self.callbacks: list[Callable[[Dict[str, Any]], None]] = []

        self.connected = False
        self.connection_lock = asyncio.Lock()
        self.last_message_at: Optional[float] = None
        # Last odds data frame. Keep-alive comments and control frames update
        # last_message_at only: they prove the connection, not fresh data.
        self.last_data_at: Optional[float] = None
        self.last_odds_message_at: Optional[float] = None
        self.last_raw_odds_at: Optional[float] = None

        self.active_tasks: set[asyncio.Task] = set()
        self.max_concurrent_tasks = max_concurrent_tasks
        self.circuit_open = False
        self.dropped_events_count = 0
        self.total_events_count = 0
        self.stale_events_skipped_count = 0
        self.sse_frames_count = 0
        self.control_messages_count = 0
        self.raw_odds_count = 0
        self.malformed_payload_count = 0
        self.filtered_sport_count = 0
        self.incomplete_drop_count = 0
        self.unsupported_market_count = 0
        self.unsupported_period_count = 0
        # `alerted` has one-second precision. Conflicting prices for one side
        # in the same second blank the event's book until newer evidence;
        # these count how often that happens and how many alerts it discards.
        self.same_second_conflict_count = 0
        self.same_second_conflict_rejected_count = 0
        self._message_sequence = 0
        self._latest_event_sequence: Dict[str, int] = {}
        self._event_locks: Dict[str, asyncio.Lock] = {}
        # One runner and one replaceable, validated pending state per event.
        self._callback_tasks: Dict[object, asyncio.Task] = {}
        self._pending_callbacks: Dict[object, tuple] = {}
        self.coalesced_events_count = 0

        self.max_concurrent_callbacks = max_concurrent_callbacks
        self.callback_semaphore = asyncio.Semaphore(max_concurrent_callbacks)
        self.semaphore_wait_count = 0
        self.callback_wait = TimingWindow()

        self._subscribed_sport_ids: set[int] = set()
        self._event_books: dict[str, dict[str, Any]] = {}
        self._drop_book_max_age_seconds = drop_book_max_age_seconds
        self._drop_book_coherence_seconds = drop_book_coherence_seconds
        self._event_state_ttl_seconds = (
            event_state_ttl_seconds
            if event_state_ttl_seconds is not None
            else max(drop_book_max_age_seconds * 2, 600.0)
        )
        self._max_event_state_entries = max_event_state_entries
        self._event_state_seen_at: Dict[str, float] = {}
        self._last_event_state_cleanup = 0.0
        self._event_state_cleanup_interval = 60.0

        logger.info(
            "Initialized Pinnodds SSE client "
            "(max tasks: %s, callback limit: %s)",
            max_concurrent_tasks,
            max_concurrent_callbacks,
        )

    def on_odds_update(self, callback: Callable[[Dict[str, Any]], None]):
        """Register callback for odds updates."""
        self.callbacks.append(callback)

    def _build_sse_url(self) -> str:
        """The Pinnodds SSE URL, without the API key.

        The key goes in the ``x-api-key`` header (``_headers``), so it never
        appears in a URL, a proxy log or an error message. Other query
        parameters in ``PINNODDS_SSE_URL``, such as ``min_drop``, are kept.
        """
        parsed = urlparse(self.sse_url)
        scheme = "https" if parsed.scheme in {"ws", "wss"} else parsed.scheme
        netloc = parsed.netloc
        path = parsed.path or "/odds-drop"
        query = dict(parse_qsl(parsed.query, keep_blank_values=True))
        return urlunparse((scheme, netloc, path, "", urlencode(query), ""))

    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "text/event-stream"}
        if self.api_key:
            headers["x-api-key"] = self.api_key
        return headers

    async def connect(self):
        """Open the documented Pinnodds SSE stream."""
        async with self.connection_lock:
            if self.connected and self.response is not None:
                logger.debug("Already connected to Pinnodds SSE stream")
                return
            if time.monotonic() < self._stream_retry_at:
                raise ConnectionError("Pinnodds SSE server cooldown still active")

            await self._close_response()

            # sock_read bounds the wait for the next bytes, so a connection
            # that dropped without closing raises instead of hanging forever.
            self.session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=None, connect=self.connect_timeout_seconds,
                                             sock_connect=self.connect_timeout_seconds,
                                             sock_read=self.stream_idle_seconds)
            )
            url = self._build_sse_url()
            connection_deadline = asyncio.get_running_loop().time() + self.connect_timeout_seconds
            try:
                async with asyncio.timeout_at(connection_deadline):
                    self.response = await self.session.get(url, headers=self._headers())
                if self.response.status != 200:
                    try:
                        async with asyncio.timeout_at(connection_deadline):
                            body = await self.response.text()
                    except TimeoutError:
                        # A stalled error body must not erase a known rejection
                        # or make the next attempt ignore its Retry-After header.
                        if self.response.status in (401, 403):
                            raise PinnoddsAccessDenied(self.response.status, "access_denied", "Error body timed out")
                        if self.response.status == 429:
                            wait = retry_after_seconds(self.response.headers)
                            self._stream_retry_at = time.monotonic() + wait
                            if self.rest_budget is not None:
                                self.rest_budget.note_rate_limited(wait)
                        raise
                    code = PinnoddsAccessDenied.code_from_body(body)
                    self.errors.record("stream", self.response.status,
                                       None if code == "access_denied" else code, body[:300])
                    if self.response.status in (401, 403):
                        raise PinnoddsAccessDenied(
                            self.response.status, PinnoddsAccessDenied.code_from_body(body), body)
                    if self.response.status == 429:
                        try:
                            payload = json.loads(body)
                        except ValueError:
                            payload = None
                        for line in ([] if isinstance(payload, dict) else body.splitlines()):
                            try:
                                payload = json.loads(line[5:].strip() if line.startswith("data:") else line)
                                if isinstance(payload, dict):
                                    break
                            except ValueError:
                                continue
                        wait = retry_after_seconds(self.response.headers, payload)
                        self._stream_retry_at = time.monotonic() + wait
                        if self.rest_budget is not None:
                            self.rest_budget.note_rate_limited(wait)
                    raise ConnectionError(
                        f"Pinnodds SSE returned HTTP {self.response.status}: {body[:500]}"
                    )

                self.connected = True
                self.connected_monotonic = time.monotonic()
                self.running = True
                self.last_message_at = time.time()
                self.errors.clear("stream")
                logger.info("Connected to Pinnodds SSE stream: %s", urlparse(url).path)
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                self.errors.record("stream", None, detail=f"{type(exc).__name__}: {exc}")
                await self._close_response()
                raise
            except BaseException:
                await self._close_response()
                raise

    async def subscribe(self, sports: list) -> list[int]:
        """
        Store local sport filters for the SSE stream.

        Pinnodds SSE subscriptions are URL-based, not JSON websocket messages, so
        this method resolves sport aliases and filters incoming frames locally.
        """
        resolved_sports = resolve_pinnodds_sports(sports)
        self._subscribed_sport_ids = set(resolved_sports)
        logger.info(
            "Monitoring Pinnodds sport_ids: %s (configured: %s)",
            resolved_sports,
            sports,
        )
        return resolved_sports

    async def listen(self):
        """Listen for SSE frames, adapt them, and dispatch odds callbacks."""
        if not self.response:
            raise RuntimeError("Pinnodds SSE stream not connected")

        data_lines: list[str] = []

        try:
            async for raw_line in self.response.content:
                if not self.running:
                    break

                line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
                if line == "":
                    if data_lines:
                        await self._process_sse_data("\n".join(data_lines))
                        data_lines.clear()
                    continue

                if line.startswith(":"):
                    self.keepalive_comments += 1
                    self.last_message_at = time.time()
                    continue

                if line.startswith("data:"):
                    data_lines.append(line[5:].lstrip())

            if data_lines:
                await self._process_sse_data("\n".join(data_lines))

            if self.running:
                raise ConnectionError("Pinnodds SSE stream ended")
        except asyncio.TimeoutError as exc:
            self.idle_timeout_count += 1
            if not self.keepalive_comments and not self._idle_warning_logged:
                # Logged once: the measurement the idle timeout should be tuned on.
                self._idle_warning_logged = True
                logger.warning(
                    "Pinnodds drop stream sent nothing for %ss and no keep-alive has been seen; "
                    "if quiet periods keep causing reconnects (idle_timeout_count in the feed "
                    "stats), raise PINNODDS_STREAM_IDLE_SECONDS", self.stream_idle_seconds)
            self.errors.record("stream", None, "stream_silent",
                               f"no bytes for {self.stream_idle_seconds}s; reconnecting")
            self.connected = False
            await self._close_response(close_session=False)
            raise ConnectionError(
                f"Pinnodds SSE stream sent no bytes for {self.stream_idle_seconds}s; reconnecting"
            ) from exc
        except Exception:
            self.connected = False
            await self._close_response(close_session=False)
            raise

    async def _process_sse_data(self, payload_text: str) -> None:
        """Parse one SSE data payload."""
        received_at = time.time()
        received_monotonic_ns = time.monotonic_ns()
        self.last_message_at = received_at
        self.sse_frames_count += 1

        try:
            payload = json.loads(payload_text)
        except json.JSONDecodeError as exc:
            self.malformed_payload_count += 1
            logger.error("Failed to parse Pinnodds SSE payload: %s", exc)
            return

        if isinstance(payload, dict) and self._is_control_message(payload):
            self._handle_control_message(payload)
            return
        self.last_data_at = received_at

        if self.alert_receipt_observer is not None:
            try:
                self.alert_receipt_observer(received_at, received_monotonic_ns)
            except Exception:
                logger.exception("Could not observe Pinnodds alert receipt for Betfair timing")
        items = payload if isinstance(payload, list) else [payload]
        if self.raw_drop_observer is not None:
            for item in items:
                if isinstance(item, dict):
                    self._observe_raw_drop(item, received_at, received_monotonic_ns)
        for item in items:
            if not self._validate_message(item):
                self.malformed_payload_count += 1
                logger.warning("Invalid Pinnodds message structure, skipping: %r", item)
                continue
            if not self._is_control_message(item):
                self.raw_odds_count += 1
                self.last_raw_odds_at = received_at
            await self._process_item(item, received_at, received_monotonic_ns)

    def _observe_raw_drop(self, item, received_at, received_monotonic_ns):
        if (item.get("pinnodds_backfill") or item.get("event_type") == "prematch"
                or item.get("is_live") is False or not self._is_full_game_drop(item)):
            return
        market = self._normalize_market(self._first_present(item, "market", "sect", "section"))
        if market in self.MONEYLINE_MARKETS:
            try:
                self.raw_drop_observer(self._drop_key(item), received_at, received_monotonic_ns,
                                       item.get("alerted"),
                                       {side: item[side] for side in ("home", "away")
                                        if isinstance(item.get(side), str)})
            except Exception:
                logger.exception("Pinnodds WebSocket observer could not process an SSE drop")

    async def _process_item(self, item: Dict[str, Any], received_at: float, received_monotonic_ns: int) -> None:
        """Adapt and dispatch one drop alert (from the stream or a backfill)."""
        # Before any REST work: a prematch item must not trigger a snapshot.
        if self._reject_prematch(item):
            return
        if not item.get("pinnodds_backfill"):
            # /api/drops rows never carry it; count only stream alerts.
            if item.get("limit") is not None and not isinstance(item.get("limit"), bool):
                self.limit_present_count += 1
            else:
                self.limit_missing_count += 1
        self._remember_drop(item, received_at)
        if self.drop_activity is not None and not item.get("pinnodds_backfill"):
            event_id = self._first_present(item, "event_id", "id")
            if event_id is not None:
                try:
                    self.drop_activity(str(event_id), self._sport_id(item))
                except Exception:
                    logger.exception("Could not record Pinnodds activity for event %s", event_id)

        # Stamp before bootstrap queues REST work; all alerts in one SSE
        # frame share its receipt clocks but have distinct identities.
        item = {**item, 'alert_id': str(uuid.uuid4()),
                'received_at': received_at,
                'alert_received_monotonic_ns': received_monotonic_ns}

        # Soccer NVP describes this outcome directly; no opponent/draw
        # reconstruction or REST wait is needed for the selected outcome.
        if (self._sport_id(item) == self.SOCCER_SPORT_ID
                and self._coerce_decimal_odds(item.get("nvp")) is not None):
            messages = self._adapt_to_pipeline_messages(item)
            for message in messages:
                await self._dispatch_message(message)
            if messages:
                return

        # REST is available only on a connected feed, keeping replay offline.
        if self.session is not None and self.connected and self.running and "periods" not in item:
            if self._bootstrap_snapshot(item):
                return
        elif "periods" in item:
            self._snapshot_drops.pop(str(self._first_present(item, "event_id", "id")), None)
        messages = self._adapt_to_pipeline_messages(item)
        for message in messages:
            await self._dispatch_message(message)
        if not messages and self.session is not None and self.connected and self.running:
            self._bootstrap_snapshot(item, refresh=True)

    @classmethod
    def _drop_key(cls, drop: Dict[str, Any]) -> Optional[tuple]:
        event_id = cls._first_present(drop, "event_id", "id")
        side = cls._normalize_side(cls._first_present(drop, "side", "designation", "outcome"))
        before = cls._coerce_decimal_odds(cls._first_present(drop, "from_price", "from"))
        after = cls._coerce_decimal_odds(cls._first_present(drop, "to_price", "to"))
        if event_id is None or side is None or after is None:
            return None
        return (str(event_id), side, before, after)

    def _remember_drop(self, drop: Dict[str, Any], now: float) -> None:
        key = self._drop_key(drop)
        if key is None:
            return
        self._recent_drop_keys[key] = now
        if len(self._recent_drop_keys) > 4 * self._max_event_state_entries:
            cutoff = now - self._source_max_age_seconds * 2
            self._recent_drop_keys = {k: t for k, t in self._recent_drop_keys.items() if t >= cutoff}

    def _drops_url(self) -> str:
        parsed = urlparse(self._build_sse_url())
        return urlunparse((parsed.scheme, parsed.netloc, "/api/drops", "", "", ""))

    def _stream_min_drop(self) -> float:
        """The stream's drop threshold: its ``min_drop``, else 1%.

        Without ``min_drop`` the stream sends every drop (the smallest are about
        1%), so gap recovery asks /api/drops, whose own default is 5%, for the same
        drops (https://pinnodds.com/docs#sse-live, #api-drops).
        """
        query = dict(parse_qsl(urlparse(self.sse_url).query))
        try:
            value = float(query.get("min_drop", 1))
        except ValueError:
            return 1.0
        return max(1.0, value) if math.isfinite(value) else 1.0

    def _schedule_backfill(self, gap_started_at: float) -> None:
        if not self.backfill_enabled or self.session is None or (
                self._backfill_task is not None and not self._backfill_task.done()):
            return
        task = asyncio.create_task(self.backfill_gap(gap_started_at))
        self._backfill_task = task
        self.active_tasks.add(task)
        task.add_done_callback(self.active_tasks.discard)

    async def backfill_gap(self, gap_started_at: float) -> int:
        """Fetch and process drops missed since ``gap_started_at``; returns how many were used."""
        now = time.time()
        # Alerts older than source_max_age_seconds are rejected anyway.
        max_age = math.ceil(min(max(now - gap_started_at, 0) + 2, self._source_max_age_seconds))
        if max_age <= 0 or self.session is None:
            return 0
        if self.rest_budget is not None and not self.rest_budget.try_acquire():
            self.backfill_denied += 1
            logger.info("Pinnodds drop backfill skipped: the plan's REST budget is used up")
            return 0
        headers = {"Accept": "application/json"}
        if self.api_key:
            headers["x-api-key"] = self.api_key
        params = {"mode": "live", "min_drop_pct": self._stream_min_drop(), "max_age_sec": max_age,
                  "markets": "moneyline", "periods": "0", "live": 1}
        self.backfill_requests += 1
        try:
            async with self.session.get(self._drops_url(), params=params, headers=headers,
                                        timeout=aiohttp.ClientTimeout(total=10)) as response:
                if response.status != 200:
                    if response.status == 429:
                        await self._note_rate_limited(response)
                    self.errors.record("backfill", response.status)
                    logger.warning("Pinnodds drop backfill refused: HTTP %s", response.status)
                    return 0
                payload = await response.json(content_type=None)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            self.errors.record("backfill", None, detail=f"{type(error).__name__}: {error}")
            logger.warning("Pinnodds drop backfill failed: %s", error)
            return 0
        self.errors.clear("backfill")
        received_at = time.time()
        drops = payload.get("drops") if isinstance(payload, dict) else None
        used = 0
        # Oldest first, so the last price applied for a side is the newest.
        for row in sorted((r for r in drops or () if isinstance(r, dict)), key=self._oldest_first):
            item = self._backfill_item(row, received_at)
            if item is None:
                self.backfill_skipped += 1
                continue
            await self._process_item(item, received_at, time.monotonic_ns())
            used += 1
        self.backfill_drops += used
        if used:
            logger.info("Backfilled %d Pinnodds drop(s) missed during a %ss reconnect gap", used, max_age)
        return used

    async def _note_rate_limited(self, response: Any, body: Any = None) -> float:
        """Stop the shared REST budget for the server's 429 wait; returns the wait."""
        if body is None:
            try:
                body = await response.json(content_type=None)
            except Exception:
                body = None
        wait = retry_after_seconds(response.headers, body)
        if self.rest_budget is not None and hasattr(self.rest_budget, "note_rate_limited"):
            self.rest_budget.note_rate_limited(wait)
        return wait

    @staticmethod
    def _oldest_first(row: Dict[str, Any]) -> float:
        try:
            age = float(row.get("age_s"))
        except (TypeError, ValueError):
            return 0.0  # unusable; _backfill_item skips it
        return -age if math.isfinite(age) else 0.0

    def _backfill_item(self, row: Dict[str, Any], received_at: float) -> Optional[Dict[str, Any]]:
        """An /api/drops row in the stream's alert shape, or None to skip it.

        Skipped: rows not live or not a full-game moneyline, events this client
        has not seen (the buffer has no sport or start time), drops already
        received, and drops older than the price already held for that side.
        """
        if row.get("is_live") is False or not self._is_full_game_drop(row):
            return None
        if self._normalize_market(row.get("market")) not in self.MONEYLINE_MARKETS:
            return None
        key = self._drop_key(row)
        if key is None or key in self._recent_drop_keys:
            return None
        event_id, side = key[0], key[1]
        book = self._event_books.get(event_id)
        if not book or book.get("sport_id") is None or not book.get("starts"):
            return None
        try:
            age = float(row.get("age_s"))
        except (TypeError, ValueError):
            return None
        if not math.isfinite(age) or age < 0:
            return None
        newest = (book.get("outcome_updated_at") or {}).get(side)
        if newest is not None and newest >= received_at - age:
            return None
        item = {
            "id": event_id, "sport_id": book["sport_id"], "starts": book["starts"],
            "home": row.get("home") or book.get("home"), "away": row.get("away") or book.get("away"),
            "league": row.get("league"), "sect": "Moneyline", "outcome": side.capitalize(),
            "period": 0, "from_price": row.get("from"), "to_price": row.get("to"),
            "nvp": row.get("nvp"), "age_s": age, "pinnodds_backfill": True,
        }
        item.update(self._game_identity(book))
        return item

    def _reject_prematch(self, data: Dict[str, Any]) -> bool:
        """The strategy trades in-play only; count and drop anything prematch."""
        if data.get("event_type") == "prematch" or data.get("is_live") is False:
            self.prematch_rejected_count += 1
            return True
        return False

    def data_silence_seconds(self) -> Optional[float]:
        """Seconds since the last odds data frame, or None before the first one."""
        if self.last_data_at is None:
            return None
        return max(0.0, time.time() - self.last_data_at)

    def _rest_snapshots_for(self, sport_id: Any) -> bool:
        """Whether Pinnodds REST snapshots supply event structure for this sport."""
        return self.rest_snapshots_enabled or sport_id in self.rest_snapshot_sport_ids

    def _event_sport_id(self, key: str) -> Any:
        record = self._snapshot_drops.get(key) or self._event_books.get(key) or {}
        return self._sport_id(record)

    def _bootstrap_snapshot(self, drop: Dict[str, Any], *, refresh: bool = False) -> bool:
        """Schedule bounded, deduplicated REST work without blocking the stream."""
        if "periods" in drop or not self._is_full_game_drop(drop):
            return False
        sport_id = self._sport_id(drop)
        if not self._rest_snapshots_for(sport_id):
            return False
        event_id = self._first_present(drop, "event_id", "id")
        if event_id is None or sport_id is None or (self._subscribed_sport_ids and sport_id not in self._subscribed_sport_ids):
            return False
        if self._normalize_market(self._first_present(drop, "market", "sect", "section")) not in self.MONEYLINE_MARKETS:
            return False
        if self._normalize_side(self._first_present(drop, "side", "designation", "outcome")) is None:
            return False
        now = time.time()
        source_time = self._source_timestamp(drop, now)
        if source_time is None or not -5 <= now - source_time <= self._source_max_age_seconds:
            return False  # The normal adapter records the stale-source rejection.
        key = str(event_id)
        book = self._event_books.get(key)
        changed = book is not None and self._raw_identity_changed(book, drop, sport_id)
        if changed:
            self._event_books.pop(key)
            self._snapshot_retry_at.pop(key, None)
        needs_snapshot = refresh or changed or not book or book.get("outcome_count") not in (2, 3)
        if not needs_snapshot and key not in self._snapshot_tasks:
            return False
        if key not in self._snapshot_tasks and now < self._snapshot_retry_at.get(key, 0):
            return True
        if key not in self._snapshot_tasks and len(self.active_tasks) >= self.max_concurrent_tasks:
            self.dropped_events_count += 1
            return True
        pending = self._snapshot_drops.get(key)
        if pending is not None and not self._raw_identity_changed(pending, drop, sport_id):
            pending_time = self._source_timestamp(pending, now)
            if pending_time is not None and source_time < pending_time:
                return True
            if pending_time == source_time:
                fields = ("outcome", "side", "designation", "to_price", "to", "nvp")
                if any(pending.get(field) != drop.get(field) for field in fields):
                    pending["_bootstrap_conflict"] = True
                return True
        self._snapshot_drops[key] = deepcopy(drop)
        self._event_state_seen_at[key] = now
        if key not in self._snapshot_tasks:
            task = asyncio.create_task(self._load_snapshot(key))
            self._snapshot_tasks[key] = task
            self.active_tasks.add(task)
            task.add_done_callback(self.active_tasks.discard)
        self._cleanup_event_state(now)
        return True

    async def get_fresh_pipeline_event(self, event_id: str, *, max_age_seconds: float) -> Optional[Dict[str, Any]]:
        """Complete any necessary refresh before pre-buy validation returns."""
        key = str(event_id)
        fresh = self.get_latest_pipeline_event(key, max_age_seconds=max_age_seconds)
        if fresh is not None:
            return fresh
        if (not self._rest_snapshots_for(self._event_sport_id(key))
                or self.session is None or not self.running or not self.connected):
            return None
        task = self._snapshot_tasks.get(key)
        if task is None:
            book = self._event_books.get(key)
            if (not book or time.time() < self._snapshot_retry_at.get(key, 0)
                    or self._snapshot_next_request_at > time.monotonic()
                    or len(self.active_tasks) >= self.max_concurrent_tasks):
                return None
            self._snapshot_drops[key] = deepcopy(book)
            task = asyncio.create_task(self._load_snapshot(key, dispatch=False))
            self._snapshot_tasks[key] = task
            self.active_tasks.add(task)
            task.add_done_callback(self.active_tasks.discard)
        try:
            # A slow refresh cannot keep an entry past its freshness budget.
            await asyncio.wait_for(asyncio.shield(task), timeout=max_age_seconds)
        except asyncio.TimeoutError:
            return None
        return self.get_latest_pipeline_event(key, max_age_seconds=max_age_seconds)

    async def _load_snapshot(self, key: str, *, dispatch: bool = True) -> None:
        """Attempt immediately; retry a failed verification once after 50 ms."""
        try:
            for attempt in range(2):
                if await self._load_snapshot_attempt(key, dispatch=dispatch):
                    break
                if (attempt or not self.running or not self.connected
                        or key not in self._snapshot_drops
                        or self._snapshot_next_request_at > time.monotonic() + self._snapshot_retry_delay_seconds):
                    break  # Respect server throttling and authentication cooldowns.
                await asyncio.sleep(self._snapshot_retry_delay_seconds)
        finally:
            self._snapshot_tasks.pop(key, None)
            self._snapshot_drops.pop(key, None)

    async def _load_snapshot_attempt(self, key: str, *, dispatch: bool = True) -> bool:
        if not self._rest_snapshots_for(self._event_sport_id(key)):
            return False
        try:
            async with self._snapshot_lock:
                await asyncio.sleep(max(0, self._snapshot_next_request_at - time.monotonic()))
                if not self.running or not self.connected:
                    return False
                trigger = self._snapshot_drops.get(key)
                if trigger is None:
                    return False
                source_time = self._source_timestamp(trigger, time.time())
                if dispatch and (source_time is None or time.time() - source_time > self.bootstrap_max_age_seconds):
                    return True  # Nothing should be sent for an expired opportunity.
                self._snapshot_next_request_at = time.monotonic() + self._snapshot_min_interval_seconds
                snapshot = await self._fetch_moneyline_snapshot(key)
            latest = self._snapshot_drops.get(key)
            if snapshot is None or latest is None or not self.running or not self.connected:
                return False
            sport_id = self._sport_id(latest)
            # REST does not always echo doubleheader aliases; validate any it
            # does provide, then retain the triggering alert's explicit aliases.
            identity = self._game_identity(snapshot)
            if identity and identity != self._game_identity(latest):
                raise SnapshotValidationError('snapshot_game_metadata_changed')
            snapshot = {**snapshot, **self._game_identity(latest)}
            adapted = self._event_object_to_pipeline_message(snapshot, strict=True)
            if adapted is None or self._raw_identity_changed(adapted, latest, sport_id):
                raise SnapshotValidationError('snapshot_event_identity_mismatch')
            if adapted['outcome_count'] == 3 and 'draw' not in adapted['moneyline']:
                raise SnapshotValidationError('snapshot_required_draw_missing')
            # REST has board health, but no documented per-price publication time.
            # Retain structural information for subsequent timestamped drop alerts;
            # never dispatch a REST observation as a newly published moneyline.
            adapted["source_updated_at"] = None
            adapted["board_age_seconds"] = snapshot["board_age_seconds"]
            adapted["observation_received_at"] = snapshot["received_at"]
            self._replace_event_book(adapted)
            self._event_books[key]["outcome_updated_at"] = {}
            self._event_books[key]["_rest_snapshot"] = True
            self._snapshot_retry_at.pop(key, None)
            # Replay the original alert, never the REST observation. Its source
            # and local receipt clocks still bound the original opportunity.
            now = time.time()
            source_time = self._source_timestamp(latest, now)
            receipt_ns = latest.get("alert_received_monotonic_ns")
            receipt_age = ((time.monotonic_ns() - receipt_ns) / 1e9
                           if isinstance(receipt_ns, (int, float)) else
                           now - latest.get("received_at", now))
            if (not latest.get("_bootstrap_conflict") and source_time is not None
                    and -5 <= now - source_time <= self.bootstrap_max_age_seconds
                    and 0 <= receipt_age <= self.bootstrap_max_age_seconds):
                for message in self._adapt_to_pipeline_messages(latest):
                    if dispatch:
                        await self._dispatch_message(message)
            return True
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._record_snapshot_failure(key, exc, 'bootstrap')
            self._snapshot_retry_at[key] = time.time() + self._snapshot_retry_delay_seconds
            return False

    def _record_snapshot_failure(self, key, error, operation):
        self.snapshot_failures += 1
        reason = error.reason if isinstance(error, SnapshotValidationError) else (
            'snapshot_timeout' if isinstance(error, TimeoutError) else
            'snapshot_transport_error' if isinstance(error, aiohttp.ClientError) else 'snapshot_unexpected_error')
        evidence = error.evidence if isinstance(error, SnapshotValidationError) else {}
        self.snapshot_failure_reasons[reason] += 1
        self.last_snapshot_failure = dict(event_id=str(key), operation=operation, reason=reason,
            evidence=evidence, error_type=type(error).__name__, observed_at=time.time())
        # Only locally defined codes and safe structure metadata are logged;
        # arbitrary exception messages/response bodies can contain credentials.
        logger.warning('Pinnodds snapshot rejected for event %s (%s): %s evidence=%s',
                       key, operation, reason, json.dumps(evidence, sort_keys=True))
        if operation == 'entry_verification':
            self._remember_verification_failure(key, reason, evidence)

    def _remember_verification_failure(self, key, reason, evidence) -> None:
        self.verification_failures[reason] += 1
        failures = self._verification_failure_by_event
        failures.pop(str(key), None)
        failures[str(key)] = dict(reason=reason, evidence=dict(evidence), observed_at=time.time())
        while len(failures) > 1000:
            failures.pop(next(iter(failures)))

    def _verification_skipped(self, key, reason, **evidence) -> None:
        """An entry price check that ended before a REST copy was validated; returns None."""
        self._remember_verification_failure(key, reason, evidence)
        logger.warning('Pinnodds entry check skipped for event %s: %s evidence=%s',
                       key, reason, json.dumps(evidence, sort_keys=True, default=str))
        return None

    def verification_failure(self, key) -> Optional[Dict[str, Any]]:
        """Why the latest entry price check for this event ended without a REST copy."""
        return self._verification_failure_by_event.get(str(key))

    async def verify_rest_event(self, signal: Dict[str, Any], *, timeout_seconds: float,
                                max_age_seconds: Optional[float] = None) -> Optional[Dict[str, Any]]:
        """Observe current REST prices without refreshing SSE source-time evidence.

        ``max_age_seconds`` is the oldest board accepted, request time included;
        it defaults to ``timeout_seconds``, which bounds the request itself.

        This explicit entry check remains available when Betfair disables bootstrap.
        No result is cached or dispatched as a new odds alert.
        """
        key = str(self._first_present(signal, "event_id", "id"))
        if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
            return self._verification_skipped(key, 'invalid_timeout', timeout_seconds=timeout_seconds)
        if self.session is None or not self.running or not self.connected:
            return self._verification_skipped(key, 'stream_not_connected', session=self.session is not None,
                                              running=bool(self.running), connected=bool(self.connected))
        started = time.monotonic()
        max_age = timeout_seconds if max_age_seconds is None else max_age_seconds
        try:
            async with asyncio.timeout(timeout_seconds):
                async with self._snapshot_lock:
                    wait = self._snapshot_next_request_at - time.monotonic()
                    if wait > 0:
                        return self._verification_skipped(key, 'request_cooldown', wait_seconds=round(wait, 3))
                    self._snapshot_next_request_at = time.monotonic() + self._snapshot_min_interval_seconds
                    denied_before = self.rest_budget_denials
                    snapshot = await self._fetch_moneyline_snapshot(key, verification=True)
            if snapshot is None:
                if self.rest_budget_denials > denied_before:
                    budget = self.rest_budget
                    return self._verification_skipped(
                        key, 'rest_allowance_used', used=getattr(budget, 'used', lambda: None)(),
                        blocked_for_seconds=round(getattr(budget, 'blocked_for', 0.0), 1))
                return self._verification_skipped(key, 'no_snapshot')
            if not self.running or not self.connected:
                return self._verification_skipped(key, 'stream_disconnected_during_check')
            elapsed = time.monotonic() - started
            if elapsed > timeout_seconds or snapshot["board_age_seconds"] + elapsed > max_age:
                raise SnapshotValidationError('snapshot_observation_expired',
                    board_age_seconds=snapshot["board_age_seconds"], request_seconds=round(elapsed, 3),
                    limit_seconds=max_age)
            if self._reject_prematch(snapshot):
                raise SnapshotValidationError('snapshot_not_live')
            identity = self._game_identity(snapshot)
            if identity != self._game_identity(signal):
                raise SnapshotValidationError('snapshot_game_metadata_changed')
            adapted = self._event_object_to_pipeline_message(snapshot, strict=True)
            if adapted is None or self._raw_identity_changed(signal, snapshot, adapted["sport_id"]):
                raise SnapshotValidationError('snapshot_event_identity_mismatch')
            if (signal.get("outcome_count") == 3 or adapted["outcome_count"] == 3) and "draw" not in adapted["moneyline"]:
                raise SnapshotValidationError('snapshot_required_draw_missing')
            return {**adapted, "source": "pinnodds_rest_verification",
                    "source_updated_at": None,
                    "observation_received_at": snapshot["received_at"],
                    "observation_monotonic": time.monotonic(),
                    "board_age_seconds": snapshot["board_age_seconds"],
                    "request_duration_seconds": elapsed}
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._record_snapshot_failure(key, exc, 'entry_verification')
            return None

    async def _fetch_moneyline_snapshot(self, key: str, *, verification: bool = False) -> Optional[Dict[str, Any]]:
        if not verification and not self._rest_snapshots_for(self._event_sport_id(key)):
            return None
        parsed = urlparse(self._build_sse_url())
        # The strategy trades in-play only: the live board's single-event view.
        url = urlunparse((parsed.scheme, parsed.netloc, "/kit/v1/details", "", "", ""))
        query = dict(parse_qsl(parsed.query))
        headers = {"Accept": "application/json"}
        api_key = self.api_key or query.get("key")
        if api_key:
            headers["x-api-key"] = api_key
        if self.rest_budget is not None and not self.rest_budget.try_acquire():
            # Out of the plan's REST allowance (part of it is kept for /health).
            self.rest_budget_denials += 1
            return None
        self.snapshot_requests += 1
        response = await self.session.get(
            url, params={"event_id": key}, headers=headers,
            timeout=aiohttp.ClientTimeout(total=10),
        )
        try:
            if response.status != 200:
                try:
                    body = await response.json(content_type=None)
                    code = body.get("error") if isinstance(body, dict) else None
                except Exception:
                    body, code = None, None
                self.errors.record("snapshot", response.status, code)
                delay = 300 if response.status in (401, 403) else self._snapshot_retry_delay_seconds
                if response.status == 429:
                    delay = await self._note_rate_limited(response, body)
                self._snapshot_next_request_at = max(self._snapshot_next_request_at, time.monotonic() + delay)
                raise SnapshotValidationError('snapshot_http_rejected', http_status=response.status)
            self.errors.clear("snapshot")
            expected_board = "live"
            try:
                age_ms = float(response.headers.get("X-Data-Age-Ms", "nan"))
            except (TypeError, ValueError, OverflowError):
                age_ms = float('nan')
            if (response.headers.get("X-Data-Status") != "fresh"
                    or response.headers.get("X-Data-Board") != expected_board
                    or not math.isfinite(age_ms) or not 0 <= age_ms <= self._source_max_age_seconds * 1000):
                raise SnapshotValidationError('snapshot_board_not_fresh',
                    fresh=response.headers.get('X-Data-Status') == 'fresh',
                    live_board=response.headers.get('X-Data-Board') == expected_board,
                    board_age_ms=age_ms if math.isfinite(age_ms) and age_ms >= 0 else None)
            observed_at = time.time()
            payload = await response.json()
            events = payload.get("events") if isinstance(payload, dict) else None
            if not isinstance(events, list):
                events = [payload] if isinstance(payload, dict) else []
            matches = [event for event in events if isinstance(event, dict)
                       and str(self._first_present(event, "event_id", "id")) == key]
            if len(matches) != 1 or matches[0].get("special") or matches[0].get("special_category"):
                raise SnapshotValidationError('snapshot_event_missing_ambiguous_or_special',
                    matching_events=len(matches), special=bool(matches and (
                        matches[0].get('special') or matches[0].get('special_category'))))
            return {**matches[0], "source_updated_at": None, "board_age_seconds": age_ms / 1000, "received_at": observed_at}
        finally:
            response.release()

    def _adapt_to_pipeline_messages(self, data: Dict[str, Any]) -> list[Dict[str, Any]]:
        """Convert documented Pinnodds payloads into the normalizer's input shape."""
        received_at = data.get('received_at', time.time())
        source_updated_at = self._source_timestamp(data, received_at)
        if source_updated_at is None or not -5.0 <= received_at - source_updated_at <= self._source_max_age_seconds:
            self.stale_source_count += 1
            return []
        if self._reject_prematch(data):
            return []
        data = {**data, "source_updated_at": source_updated_at, "received_at": received_at,
                "alert_id": data.get('alert_id') or str(uuid.uuid4()),
                "alert_received_monotonic_ns": data.get('alert_received_monotonic_ns') or time.monotonic_ns()}
        full_event = self._event_object_to_pipeline_message(data)
        if full_event is not None:
            if not self._accept_source_update(data, "snapshot", full_event["moneyline"]):
                return []
            self._replace_event_book(full_event)
            return [full_event]

        # An invalid/unsupported full event must not fall through into the
        # side-specific drop adapter, even if it also contains drop fields.
        if "periods" in data:
            key = str(self._first_present(data, "event_id", "id"))
            previous = self._event_books.get(key)
            order = self._source_updates.get(key)
            if previous and (order is None or source_updated_at >= order["stamp"]):
                previous["moneyline"] = {}
                previous["outcome_updated_at"] = {}
            return []

        sport_id = self._sport_id(data)
        if self._outcome_count_provider is not None and not self._rest_snapshots_for(sport_id):
            event_id = str(self._first_present(data, "event_id", "id"))
            identity = {**data, "sport_id": sport_id,
                        "starts": self._format_starts(self._first_present(data, "starts", "start_ts", "start_time"))}
            count = self._outcome_count_provider(identity)
            if count in (2, 3):
                previous = self._event_books.get(event_id)
                if previous is None or self._raw_identity_changed(previous, data, sport_id):
                    self._event_books[event_id] = {"moneyline": {}, "outcome_updated_at": {},
                        "sport_id": sport_id, "home": data.get("home"), "away": data.get("away"),
                        "starts": identity["starts"], "outcome_count": count, **self._league(data)}
                else:
                    previous["outcome_count"] = max(count, previous.get("outcome_count") or count)

        drop_event = self._drop_to_pipeline_message(data)
        if drop_event is not None:
            return [drop_event]

        return []

    @staticmethod
    def _epoch_seconds(value: Any) -> Optional[float]:
        """A positive epoch timestamp in seconds (milliseconds accepted), or None."""
        if isinstance(value, bool):
            return None
        timestamp = float(value)
        if timestamp > 10_000_000_000:
            timestamp /= 1000.0
        return timestamp if math.isfinite(timestamp) and timestamp > 0 else None

    @classmethod
    def _alerted_time(cls, data: Dict[str, Any]) -> Optional[float]:
        """Conservative source time; transport stamps never extend its lifetime."""
        return cls._epoch_seconds(data["alerted"])

    @classmethod
    def _source_timestamp(cls, data: Dict[str, Any], received_at: float) -> Optional[float]:
        """Use upstream observation time when present; never use event start/serve time."""
        candidates = []
        try:
            if "source_updated_at" in data:
                timestamp = cls._epoch_seconds(data["source_updated_at"])
                if timestamp is None:
                    return None
                candidates.append(timestamp)
            if "alerted" in data:
                timestamp = cls._alerted_time(data)
                if timestamp is None:
                    return None
                candidates.append(timestamp)
            if "age_s" in data:
                age = float(data["age_s"])
                if isinstance(data["age_s"], bool) or not math.isfinite(age) or age < 0:
                    return None
                candidates.append(received_at - age)
        except (TypeError, ValueError, OverflowError):
            return None
        return min(candidates) if candidates else None

    def _event_object_to_pipeline_message(self, data: Dict[str, Any], *, strict: bool = False) -> Optional[Dict[str, Any]]:
        """Adapt a Pinnodds event object with periods.num_0.money_line."""
        event_id = self._first_present(data, "event_id", "id")
        sport_id = self._sport_id(data)
        previous = self._event_books.get(str(event_id))
        previous_count = (previous.get('outcome_count') if previous
                          and not self._raw_identity_changed(previous, data, sport_id) else None)
        # The existing provider reads complete, fresh Pinnodds sport boards.
        # Use that structural evidence for nullable draws on ambiguous sports,
        # while preserving any three-way evidence already held for this game.
        periods = data.get('periods')
        period = periods.get('num_0') if isinstance(periods, dict) else None
        raw_prices = period.get('money_line') if isinstance(period, dict) else None
        if (isinstance(raw_prices, dict) and 'draw' in raw_prices and raw_prices['draw'] is None
                and previous_count != 3 and self._outcome_count_provider is not None):
            identity = {**data, 'sport_id': sport_id,
                        'starts': self._format_starts(self._first_present(data, 'starts', 'start_ts', 'start_time'))}
            count = self._outcome_count_provider(identity)
            if not isinstance(count, bool) and count in (2, 3):
                previous_count = count
        try:
            outcome_count, money_line = full_match_moneyline(data, sport_id=sport_id, previous_count=previous_count)
        except SnapshotValidationError:
            if strict:
                raise
            return None
        home = data.get("home")
        away = data.get("away")
        starts = self._format_starts(self._first_present(data, "starts", "start_ts", "start_time"))

        if event_id is None or sport_id is None or not home or not away or not starts:
            if strict:
                raise SnapshotValidationError('snapshot_identity_fields_missing', event_id_present=event_id is not None,
                    sport_id_present=sport_id is not None, home_present=bool(home), away_present=bool(away),
                    start_present=bool(starts))
            return None

        if self._subscribed_sport_ids and sport_id not in self._subscribed_sport_ids:
            self.filtered_sport_count += 1
            if strict:
                raise SnapshotValidationError('snapshot_sport_not_subscribed', sport_id=sport_id)
            return None

        moneyline: dict[str, int] = {}
        for side in ("home", "away", "draw"):
            american = self._coerce_to_american(money_line.get(side))
            if american is not None:
                moneyline[side] = american

        if "home" not in moneyline or "away" not in moneyline:
            return None

        return {
            **self._game_identity(data),
            **self._league(data),
            "id": str(event_id),
            "event_id": str(event_id),
            "sport_id": sport_id,
            "home": str(home),
            "away": str(away),
            "starts": starts,
            "period": 0,
            "liveStatus": 1,
            "moneyline": moneyline,
            "outcome_count": outcome_count,
            "source": "pinnodds_sse_event",
            "source_updated_at": data.get("source_updated_at", time.time()),
            "received_at": data.get("received_at", time.time()),
            **{field: data[field] for field in ('alert_id', 'alert_received_monotonic_ns')
               if field in data},
            "pinnodds_event_type": data.get("event_type"),
        }

    def _drop_to_pipeline_message(self, drop: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Accumulate documented drop alerts until a coherent moneyline book exists."""
        # Drop payloads may omit period; explicit nonzero or malformed values
        # are never treated as full-game prices.
        if not self._is_full_game_drop(drop):
            self.unsupported_period_count += 1
            return None

        event_id = self._first_present(drop, "event_id", "id")
        sport_id = self._sport_id(drop)
        if event_id is None or sport_id is None:
            return None

        if self._subscribed_sport_ids and sport_id not in self._subscribed_sport_ids:
            self.filtered_sport_count += 1
            return None

        market = self._normalize_market(self._first_present(drop, "market", "sect", "section"))
        if market not in self.MONEYLINE_MARKETS:
            self.unsupported_market_count += 1
            return None

        side = self._normalize_side(self._first_present(drop, "side", "designation", "outcome"))
        if side is None:
            return None

        price = self._coerce_to_american(
            self._first_present(drop, "to_price", "to", "price", "odds")
        )
        if price is None:
            return None
        nvp = self._coerce_decimal_odds(drop.get("nvp"))
        if not self._accept_source_update(drop, side,
                (side, self._first_present(drop, "to_price", "to", "price", "odds"), nvp)):
            return None

        key = str(event_id)
        previous = self._event_books.get(key)
        if previous is not None and self._raw_identity_changed(previous, drop, sport_id):
            self._event_books.pop(key)
            previous = None
        outcome_count = self._drop_outcome_count(previous, sport_id, side)
        nvp_message = self._nvp_drop_to_pipeline_message(
            drop=drop,
            event_id=str(event_id),
            sport_id=sport_id,
            side=side,
        )
        if nvp_message is not None:
            self._replace_event_book(nvp_message)
            return nvp_message

        now = time.time()
        source_updated_at = drop.get("source_updated_at", now)
        self._event_state_seen_at[key] = now
        if previous is not None and (
            (previous.get("source") == "pinnodds_sse_event" and outcome_count != 3 and not previous.get("_rest_snapshot"))
            or "pinnodds_nvp_side" in previous
            or (outcome_count == 3 and previous.get("outcome_count") == 2)
        ):
            # Rebuild synthetic or incompatible books rather than mixing raw
            # and no-vig prices. Keep real three-way snapshot sides, subject
            # to their original freshness and coherence deadlines.
            self._event_books.pop(key)
        book = self._event_books.setdefault(
            key,
            {
                "moneyline": {},
                "outcome_updated_at": {},
            },
        )

        book.update(
            {
                **self._game_identity(drop),
                "id": key,
                "event_id": key,
                "sport_id": sport_id,
                "home": drop.get("home") or book.get("home"),
                "away": drop.get("away") or book.get("away"),
                **self._league(drop, book),
                "starts": self._format_starts(
                    self._first_present(drop, "starts", "start_ts", "start_time")
                )
                or book.get("starts"),
                "period": 0,
                "liveStatus": 1,
                "source": "pinnodds_sse_drop",
                "pinnodds_drop": deepcopy(drop),
                "updated_at": now,
                "received_at": drop.get("received_at", now),
                "alert_id": drop.get("alert_id"),
                "alert_received_monotonic_ns": drop.get("alert_received_monotonic_ns"),
            }
        )
        if outcome_count is not None:
            book["outcome_count"] = outcome_count

        book["moneyline"][side] = price
        book["outcome_updated_at"][side] = source_updated_at
        self._purge_old_book_prices(book, now)
        self._cleanup_event_state(now)

        if not self._book_ready(book):
            self.incomplete_drop_count += 1
            return None

        return self._book_to_pipeline_message(book)

    def _accept_source_update(self, data, side, value):
        """Reject regressions and duplicates; equal-time conflicts require newer evidence.

        SSE has no documented price sequence. Different raw sides may share a
        timestamp, but arrival order cannot resolve conflicting prices for a side.
        """
        key = str(self._first_present(data, "event_id", "id"))
        stamp = data["source_updated_at"]
        state = self._source_updates.get(key)
        synthetic = (self._coerce_decimal_odds(data.get("nvp")) is not None
                     and self._drop_outcome_count(self._event_books.get(key), self._sport_id(data), side) == 2)
        if state and self._raw_identity_changed(state["identity"], data, self._sport_id(data)):
            state = None
        if state and stamp < state["stamp"]:
            return False
        if state and stamp == state["stamp"]:
            if state["ambiguous"]:
                self.same_second_conflict_rejected_count += 1
                return False
            competing_nvp = synthetic and state.get("nvp_side") not in (None, side)
            if side in state["values"] or competing_nvp:
                if competing_nvp or state["values"][side] != value:
                    state["ambiguous"] = True
                    self.same_second_conflict_count += 1
                    self.same_second_conflict_rejected_count += 1
                    book = self._event_books.get(key)
                    if book:
                        book["moneyline"] = {}
                        book["outcome_updated_at"] = {}
                return False
        else:
            state = {"stamp": stamp, "values": {}, "ambiguous": False,
                     "identity": {**self._game_identity(data), "sport_id": self._sport_id(data),
                                  "home": data.get("home"), "away": data.get("away"),
                                  "starts": self._format_starts(self._first_present(data, "starts", "start_ts", "start_time"))}}
            self._source_updates[key] = state
        state["values"][side] = value
        if synthetic:
            state["nvp_side"] = side
        self._event_state_seen_at[key] = time.time()
        self._cleanup_event_state()
        return True

    def _replace_event_book(self, message: Dict[str, Any]) -> None:
        """Store an atomic snapshot in the same bounded cache as raw drops."""
        now = time.time()
        key = str(message["event_id"])
        book = deepcopy(message)
        book["outcome_updated_at"] = {
            side: message["source_updated_at"] for side in book["moneyline"]
            if message.get("source_updated_at") is not None
        }
        book["updated_at"] = now
        self._event_books[key] = book
        self._event_state_seen_at[key] = now
        self._cleanup_event_state(now)

    @classmethod
    def _book_to_pipeline_message(cls, book: dict[str, Any]) -> Dict[str, Any]:
        """Return a detached pipeline payload, retaining format-specific metadata."""
        message = {
            **cls._game_identity(book),
            "id": book["id"],
            "event_id": book["event_id"],
            "sport_id": book["sport_id"],
            "home": book["home"],
            "away": book["away"],
            "starts": book["starts"],
            "period": book.get("period", 0),
            "liveStatus": 1,
            "moneyline": dict(book["moneyline"]),
            "source": book["source"],
            "source_updated_at": min((book.get("outcome_updated_at") or {}).values(), default=book.get("source_updated_at", time.time())),
            "received_at": book.get("received_at", book.get("updated_at")),
        }
        for field in ("pinnodds_drop", "pinnodds_nvp_side", "pinnodds_nvp_probability", "pinnodds_event_type",
                      "alert_id", "alert_received_monotonic_ns", "league"):
            if field in book:
                message[field] = deepcopy(book[field])
        if book.get("outcome_count") is not None:
            message["outcome_count"] = book["outcome_count"]
        return message

    def get_latest_pipeline_event(
        self,
        event_id: str,
        *,
        max_age_seconds: float,
    ) -> Optional[Dict[str, Any]]:
        """
        Return a coherent moneyline supported by recent source alerts.

        Filtered SSE alerts cannot prove this is the latest exchange price.

        Used by selective execution revalidation to refresh fair probabilities
        without replaying the full odds callback hot path.
        """
        book = self._event_books.get(str(event_id))
        if not book:
            return None

        now = time.time()
        self._purge_old_book_prices(book, now)
        if not self._book_ready(book):
            return None

        updated_at = book.get("outcome_updated_at") or {}
        required_sides = ["home", "away"]
        if book.get("pinnodds_nvp_probability") is not None:
            required_sides = [book.get("pinnodds_nvp_side")]
        elif book.get("sport_id") == self.SOCCER_SPORT_ID or book.get("outcome_count") == 3:
            required_sides.append("draw")

        side_timestamps = [updated_at.get(side) for side in required_sides]
        if any(ts is None for ts in side_timestamps):
            return None

        # Every price entering de-vigging must satisfy the caller's freshness
        # budget. Checking only the latest side lets an older cached opponent
        # manufacture an apparent edge.
        oldest = min(side_timestamps)
        if now - oldest > max_age_seconds:
            return None

        return self._book_to_pipeline_message(book)

    def _nvp_drop_to_pipeline_message(
        self,
        *,
        drop: Dict[str, Any],
        event_id: str,
        sport_id: int,
        side: str,
    ) -> Optional[Dict[str, Any]]:
        """
        Convert a documented single-outcome drop with ``nvp`` into a two-way book.

        The complete snapshot supplies the outcome count; no confirmation field
        is required in the drop. Sport alone cannot establish that count.
        """
        if not self._is_full_game_drop(drop):
            return None
        if sport_id == self.SOCCER_SPORT_ID:
            nvp = self._coerce_decimal_odds(drop.get("nvp"))
            if nvp is None or side not in {"home", "away", "draw"}:
                return None
            return {
                **self._game_identity(drop), **self._league(drop), "id": event_id, "event_id": event_id,
                "sport_id": sport_id, "home": str(drop.get("home") or ""),
                "away": str(drop.get("away") or ""),
                "starts": self._format_starts(self._first_present(drop, "starts", "start_ts", "start_time")),
                "period": 0, "liveStatus": 1, "source": "pinnodds_sse_drop",
                "outcome_count": 3, "moneyline": {side: self._decimal_to_american(nvp)},
                "pinnodds_nvp_side": side, "pinnodds_nvp_probability": 1 / nvp,
                "pinnodds_drop": deepcopy(drop),
                "source_updated_at": drop["source_updated_at"],
                "received_at": drop.get("received_at", time.time()),
                **{field: drop[field] for field in ("alert_id", "alert_received_monotonic_ns") if field in drop},
            }
        if side == "draw":
            return None
        previous = self._event_books.get(event_id)
        if previous is not None and self._raw_identity_changed(previous, drop, sport_id):
            previous = None
        if self._drop_outcome_count(previous, sport_id, side) != 2:
            return None

        nvp_decimal = self._coerce_decimal_odds(drop.get("nvp"))
        if nvp_decimal is None:
            return None

        side_probability = 1.0 / nvp_decimal
        if not 0.0 < side_probability < 1.0:
            return None

        other_probability = 1.0 - side_probability
        if not 0.0 < other_probability < 1.0:
            return None

        if side == "home":
            home_decimal = nvp_decimal
            away_decimal = 1.0 / other_probability
        elif side == "away":
            away_decimal = nvp_decimal
            home_decimal = 1.0 / other_probability
        else:
            return None

        home = drop.get("home")
        away = drop.get("away")
        starts = self._format_starts(self._first_present(drop, "starts", "start_ts", "start_time"))
        if not home or not away or not starts:
            return None

        return {
            **self._game_identity(drop),
            **self._league(drop, previous),
            "id": event_id,
            "event_id": event_id,
            "sport_id": sport_id,
            "home": str(home),
            "away": str(away),
            "starts": starts,
            "period": 0,
            "liveStatus": 1,
            "moneyline": {
                "home": self._decimal_to_american(home_decimal),
                "away": self._decimal_to_american(away_decimal),
            },
            "source": "pinnodds_sse_drop",
            "outcome_count": 2,
            "source_updated_at": drop.get("source_updated_at", time.time()),
            "received_at": drop.get("received_at", time.time()),
            **{field: drop[field] for field in ('alert_id', 'alert_received_monotonic_ns')
               if field in drop},
            "pinnodds_drop": deepcopy(drop),
            "pinnodds_nvp_side": side,
        }

    @staticmethod
    def _drop_outcome_count(previous, sport_id, side) -> Optional[int]:
        """Keep three-way evidence even after a cached draw price expires."""
        previous = previous or {}
        if (sport_id == PinnoddsSSEClient.SOCCER_SPORT_ID or side == "draw"
                or previous.get("outcome_count") == 3
                or "draw" in (previous.get("moneyline") or {})):
            return 3
        return 2 if previous.get("outcome_count") == 2 else None

    def _purge_old_book_prices(self, book: dict[str, Any], now: float) -> None:
        updated_at = book.get("outcome_updated_at", {})
        for side, ts in list(updated_at.items()):
            if now - ts > self._drop_book_max_age_seconds:
                updated_at.pop(side, None)
                book.get("moneyline", {}).pop(side, None)

    def _cleanup_event_state(self, now: Optional[float] = None, force: bool = False) -> None:
        """Bound per-event SSE state used for drop reconstruction and ordering."""
        now = now if now is not None else time.time()
        if not force and now - self._last_event_state_cleanup < self._event_state_cleanup_interval:
            return

        self._last_event_state_cleanup = now
        cutoff = now - self._event_state_ttl_seconds

        stale_keys = [
            key for key, seen_at in self._event_state_seen_at.items()
            if seen_at < cutoff
        ]

        for key in stale_keys:
            if key in self._callback_tasks:
                continue
            lock = self._event_locks.get(key)
            if lock is not None and lock.locked():
                continue
            self._event_books.pop(key, None)
            self._source_updates.pop(key, None)
            self._latest_event_sequence.pop(key, None)
            self._event_locks.pop(key, None)
            self._event_state_seen_at.pop(key, None)
            self._snapshot_retry_at.pop(key, None)
            self._snapshot_drops.pop(key, None)

        overflow = max(0, len(self._event_state_seen_at) - self._max_event_state_entries)
        if overflow <= 0:
            return

        candidates = sorted(self._event_state_seen_at.items(), key=lambda item: item[1])
        removed = 0
        for key, _seen_at in candidates:
            if removed >= overflow:
                break
            if key in self._callback_tasks:
                continue
            lock = self._event_locks.get(key)
            if lock is not None and lock.locked():
                continue
            self._event_books.pop(key, None)
            self._source_updates.pop(key, None)
            self._latest_event_sequence.pop(key, None)
            self._event_locks.pop(key, None)
            self._event_state_seen_at.pop(key, None)
            self._snapshot_retry_at.pop(key, None)
            self._snapshot_drops.pop(key, None)
            removed += 1

    def _book_ready(self, book: dict[str, Any]) -> bool:
        if not book.get("home") or not book.get("away") or not book.get("starts"):
            return False

        moneyline = book.get("moneyline") or {}
        required_sides = ["home", "away"]
        if book.get("pinnodds_nvp_probability") is not None:
            required_sides = [book.get("pinnodds_nvp_side")]
        elif book.get("sport_id") == self.SOCCER_SPORT_ID or book.get("outcome_count") == 3:
            required_sides.append("draw")

        if any(side not in moneyline for side in required_sides):
            return False

        updated_at = book.get("outcome_updated_at") or {}
        side_timestamps = [
            updated_at.get(side)
            for side in required_sides
        ]
        if any(ts is None for ts in side_timestamps):
            return False

        # A drop alert is side-specific. Reconstructing a full moneyline from
        # one fresh side and one stale cached side can manufacture false edge
        # after vig removal, so require the sides to be temporally coherent.
        oldest = min(side_timestamps)
        newest = max(side_timestamps)
        if newest - oldest > self._drop_book_coherence_seconds:
            logger.debug(
                "Drop book for event %s is not coherent enough: %.3fs gap > %.3fs",
                book.get("event_id") or book.get("id"),
                newest - oldest,
                self._drop_book_coherence_seconds,
            )
            return False

        return True

    async def _dispatch_message(self, data: Dict[str, Any]) -> None:
        """Dispatch a normalized feed message through the existing callback path."""
        self.total_events_count += 1
        event_key, sequence = self._record_event_update(data)
        # Adaptation/source validation has already applied every source update.
        # Only downstream callback work is coalesced, never raw feed deltas.
        key = event_key if event_key is not None else object()
        active_count = len(self.active_tasks)

        if key not in self._callback_tasks and active_count >= self.max_concurrent_tasks:
            if not self.circuit_open:
                self.circuit_open = True
                logger.error(
                    "Pinnodds circuit breaker opened: %s active callback tasks",
                    active_count,
                )
            self.dropped_events_count += 1
            return

        if self.circuit_open and active_count < self.max_concurrent_tasks * 0.5:
            self.circuit_open = False
            logger.info("Pinnodds circuit breaker closed")

        asynchronous = []
        for callback in self.callbacks:
            try:
                if asyncio.iscoroutinefunction(callback):
                    asynchronous.append(callback)
                elif self._is_latest_event_update(event_key, sequence):
                    callback(data)
                else:
                    self.stale_events_skipped_count += 1
            except Exception:
                logger.error("Error dispatching Pinnodds callback", exc_info=True)

        if asynchronous:
            data = {**data, '_callback_queued_ns': time.monotonic_ns()}
            if key in self._pending_callbacks:
                self.coalesced_events_count += 1
            self._pending_callbacks[key] = (data, event_key, sequence, asynchronous)
            if key not in self._callback_tasks:
                task = asyncio.create_task(self._run_event_callbacks(key))
                self._callback_tasks[key] = task
                self.active_tasks.add(task)
                task.add_done_callback(lambda done, key=key: self._callback_done(key, done))

    def _callback_done(self, key: object, task: asyncio.Task) -> None:
        self.active_tasks.discard(task)
        # Also covers cancellation before the coroutine first starts.
        if self._callback_tasks.get(key) is task:
            self._callback_tasks.pop(key, None)
            self._pending_callbacks.pop(key, None)

    async def _run_event_callbacks(self, key: object) -> None:
        try:
            while key in self._pending_callbacks:
                data, event_key, sequence, callbacks = self._pending_callbacks.pop(key)
                for callback in callbacks:
                    await self._safe_callback(callback, data, event_key, sequence)
                # Yield between updates even if callbacks complete synchronously.
                await asyncio.sleep(0)
        finally:
            self._callback_done(key, asyncio.current_task())

    async def _safe_callback(
        self,
        callback,
        data,
        event_key: Optional[str] = None,
        sequence: Optional[int] = None,
    ):
        """Execute callback with error handling and per-event latest-only gating."""
        async def invoke():
            if self.callback_semaphore.locked():
                self.semaphore_wait_count += 1
            async with self.callback_semaphore:
                if not self._is_latest_event_update(event_key, sequence):
                    self.stale_events_skipped_count += 1
                    logger.debug(
                        "Skipping stale Pinnodds update for event %s (seq=%s)",
                        event_key,
                        sequence,
                    )
                    return
                queued_ns = data.get('_callback_queued_ns')
                callback_data = data
                if queued_ns is not None:
                    wait_ms = (time.monotonic_ns() - queued_ns) / 1_000_000
                    self.callback_wait.add(wait_ms)
                    callback_data = {**data, 'callback_wait_ms': wait_ms}
                await callback(callback_data)

        try:
            if event_key is None:
                await invoke()
            else:
                # Waiting for this event must never consume global capacity.
                async with self._event_locks.setdefault(event_key, asyncio.Lock()):
                    await invoke()
        except Exception:
            logger.error("Error in Pinnodds callback", exc_info=True)

    def _sport_id(self, record: Dict[str, Any]) -> Any:
        """Pinnodds sport id of a record; sport-10 events on the volleyball board are 14.

        Stream alerts file volleyball under 10 "Other" with no sub-sport label,
        so the board's event ids are what tell volleyball from handball.
        """
        sport_id = canonical_sport_id(self._coerce_int(record.get("sport_id")), record)
        return resolve_other_sport(sport_id, self._first_present(record, "event_id", "id"), self.sport_board)

    @staticmethod
    def _is_control_message(data: Dict[str, Any]) -> bool:
        message_type = data.get("type")
        return isinstance(message_type, str) and message_type in {
            "connected",
            "welcome",
            "ping",
            "pong",
            "subscribed",
            "unsubscribed",
            "auth",
            "error",
            "evicted",
        }

    def _handle_control_message(self, data: Dict[str, Any]) -> None:
        self.control_messages_count += 1
        msg_type = data.get("type")
        if msg_type == "evicted":
            reason = str(data.get("reason") or "evicted")
            self.errors.record("stream", None, "evicted", f"{reason} (cap {data.get('cap')})"[:300])
            if data.get("cap") == "user":
                raise PinnoddsAccessDenied(409, EVICTED_BY_NEWER_CONNECTION, json.dumps(data))
            # An IP or server connection cap: reconnect with the usual backoff.
            raise ConnectionError(f"Pinnodds closed the stream: {reason}")
        if msg_type == "connected" and data.get("replaced") is True:
            logger.warning("This Pinnodds stream replaced an older connection with the same API key; "
                           "only one stream per key is allowed, so the other one was closed")
        if msg_type == "error":
            code = str(data.get("error") or "")
            self.errors.record("stream", None, code or None, str(data.get("message") or data)[:300])
            if code in FATAL_STREAM_ERRORS:
                # The key or plan stopped working mid-stream: stop like a refused
                # connect instead of waiting for the idle timeout and retrying.
                raise PinnoddsAccessDenied(403 if code.startswith("plan") else 401, code, json.dumps(data))
            if code == "rate_limited":
                wait = retry_after_seconds({}, data)
                self._stream_retry_at = max(self._stream_retry_at, time.monotonic() + wait)
                if self.rest_budget is not None:
                    self.rest_budget.note_rate_limited(wait)
                raise ConnectionError("Pinnodds SSE rate limited")
            logger.error("Received Pinnodds control error: %s", data)
        else:
            logger.debug("Received Pinnodds control message: %s", msg_type)

    @staticmethod
    def _event_key(data: Dict[str, Any]) -> Optional[str]:
        event_id = data.get("id") or data.get("event_id")
        if event_id is None:
            return None
        return str(event_id)

    def _record_event_update(self, data: Dict[str, Any]) -> tuple[Optional[str], int]:
        self._message_sequence += 1
        sequence = self._message_sequence
        event_key = self._event_key(data)
        self.last_odds_message_at = self.last_message_at or time.time()

        if event_key is not None:
            self._latest_event_sequence[event_key] = sequence
            self._event_state_seen_at[event_key] = self.last_odds_message_at
            self._cleanup_event_state(self.last_odds_message_at)

        return event_key, sequence

    def _is_latest_event_update(
        self,
        event_key: Optional[str],
        sequence: Optional[int],
    ) -> bool:
        if event_key is None or sequence is None:
            return True
        return self._latest_event_sequence.get(event_key) == sequence

    def _validate_message(self, data: Any) -> bool:
        """Reject only values that cannot be safely handled as JSON objects."""
        if not isinstance(data, dict):
            logger.warning("Pinnodds message is not a dict: %s", type(data).__name__)
            return False
        return True

    async def run(self, sports: list):
        """Maintain the Pinnodds SSE connection with auto-reconnect."""
        self._stop_event.clear()
        await self.subscribe(sports)
        if self._stop_event.is_set():
            return
        self.running = True
        delay = self.reconnect_delay

        while self.running and not self._stop_event.is_set():
            connected_at = None
            try:
                await self.connect()
                if self._stop_event.is_set():
                    break
                connected_at = time.monotonic()
                if self._disconnected_at is not None:
                    # Recover what the stream sent while this client was away.
                    self._schedule_backfill(self._disconnected_at)
                    self._disconnected_at = None
                await self.listen()
            except PinnoddsAccessDenied as exc:
                # A plan or key problem: retrying only hammers the API.
                self.connected = False
                self.disabled_reason = exc.code
                if exc.code == EVICTED_BY_NEWER_CONNECTION:
                    hint = ("Another connection using this Pinnodds API key took over the stream "
                            "(one stream per key). Stop the other bot or client, then restart.")
                elif exc.code == "plan_lacks_sse":
                    hint = "The Pinnodds plan does not include SSE streaming; use an SSE-enabled plan."
                else:
                    hint = "Check PINNODDS_API_KEY and the Pinnodds plan."
                logger.critical(
                    "Pinnodds refused the live SSE stream (HTTP %s %s). %s No odds will "
                    "arrive; the feed is stopped.", exc.status, exc.code, hint,
                )
                self.running = False
                # Propagate a safe explanation so the supervised engine records
                # a failure instead of reporting a normal, successful shutdown.
                if exc.code == EVICTED_BY_NEWER_CONNECTION:
                    raise RuntimeError(f"Pinnodds live feed closed. {hint}") from None
                raise RuntimeError(f"Pinnodds live feed refused (HTTP {exc.status}). {hint}") from None
            except Exception as exc:
                logger.error("Pinnodds SSE connection lost: %s", exc)
                self.connected = False
                if connected_at is not None and self._disconnected_at is None:
                    # The gap starts after the last bytes the stream delivered.
                    self._disconnected_at = self.last_message_at or time.time()

                if not self.running:
                    break
                if connected_at is not None and time.monotonic() - connected_at >= self.max_reconnect_delay:
                    delay = self.reconnect_delay
                wait = max(random.uniform(delay / 2, delay), self._stream_retry_at - time.monotonic())
                logger.info("Reconnecting to Pinnodds SSE in %s seconds...", wait)
                await self._wait_for_reconnect(wait)
                delay = min(max(delay * 2, self.reconnect_delay), self.max_reconnect_delay)

    async def _wait_for_reconnect(self, delay: float) -> None:
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
        except TimeoutError:
            pass

    async def close(self):
        """Close Pinnodds SSE connection gracefully and stop callbacks."""
        logger.info("Closing Pinnodds SSE connection...")

        self._stop_event.set()
        self.running = False
        async with self.connection_lock:
            self.running = False
            self.connected = False

            if self.active_tasks:
                logger.info("Waiting for %s active Pinnodds callback tasks...", len(self.active_tasks))
                try:
                    await asyncio.wait_for(
                        asyncio.gather(*self.active_tasks, return_exceptions=True),
                        timeout=10.0,
                    )
                except asyncio.TimeoutError:
                    logger.warning("Cancelling remaining Pinnodds callback tasks")
                    for task in list(self.active_tasks):
                        task.cancel()
                    await asyncio.gather(*self.active_tasks, return_exceptions=True)

            await self._close_response()
            logger.info("Pinnodds SSE connection closed")

    async def _close_response(self, close_session: bool = True) -> None:
        if self.response is not None:
            self.response.close()
            self.response = None

        if close_session and self.session is not None:
            await self.session.close()
            self.session = None

    @staticmethod
    def _is_full_game_drop(drop: Dict[str, Any]) -> bool:
        period = drop.get("period", 0)
        return (type(period) is int and period == 0) or (
            isinstance(period, str) and period.strip() == "0"
        )

    @staticmethod
    def _league(*sources: Optional[Dict[str, Any]]) -> Dict[str, str]:
        """The first non-empty league name among the sources, as a field; empty when unknown.

        It is carried for its own sake, not as game identity: an esports
        game's title is read from it, and a message without one must not
        look like a changed game. Drop alerts name it ``league``; REST events
        (/kit/v1/details, /kit/v1/markets) name it ``league_name``. Reading only
        ``league`` left every REST entry check on esports without a title, so
        the normalizer dropped it and the entry was refused without a log line.
        """
        for source in sources:
            for field in ("league", "league_name"):
                league = (source or {}).get(field)
                if isinstance(league, str) and league.strip():
                    return {"league": league}
        return {}

    @classmethod
    def _game_identity(cls, data: Dict[str, Any]) -> Dict[str, Any]:
        """Keep the normalizer's explicit and descriptive doubleheader aliases."""
        return {
            field: deepcopy(data[field])
            for field in cls.GAME_IDENTITY_FIELDS if field in data
        }

    @classmethod
    def _raw_identity_changed(
        cls, book: Dict[str, Any], drop: Dict[str, Any], sport_id: int,
    ) -> bool:
        # Fail closed on added, removed or changed game metadata, including
        # alias switches. Never inherit an old higher-priority game alias.
        if cls._game_identity(book) != cls._game_identity(drop):
            return True
        starts = cls._format_starts(cls._first_present(drop, "starts", "start_ts", "start_time"))
        return (
            sport_id != book.get("sport_id")
            or (starts is not None and starts != book.get("starts"))
            or any(drop.get(side) and drop[side] != book.get(side) for side in ("home", "away"))
        )

    @staticmethod
    def _first_present(data: Dict[str, Any], *keys: str) -> Any:
        for key in keys:
            value = data.get(key)
            if value is not None:
                return value
        return None

    @staticmethod
    def _coerce_int(value: Any, default: Optional[int] = None) -> Optional[int]:
        if value is None:
            return default
        try:
            return int(value)
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _normalize_market(value: Any) -> str:
        return str(value or "").strip().lower().replace(" ", "_")

    @staticmethod
    def _normalize_side(value: Any) -> Optional[str]:
        token = str(value or "").strip().lower()
        if token in {"home", "h"}:
            return "home"
        if token in {"away", "a"}:
            return "away"
        if token in {"draw", "tie", "x"}:
            return "draw"
        return None

    @classmethod
    def _coerce_to_american(cls, value: Any) -> Optional[int]:
        """Convert a Pinnodds price, which is always decimal, to American odds.

        The format is never guessed from magnitude: a longshot at decimal
        101.0 is a ~1% outcome, not American +101 (decimal 2.01).
        """
        odds = cls._coerce_decimal_odds(value)
        if odds is None or isinstance(value, bool) or not math.isfinite(odds):
            return None
        return cls._decimal_to_american(odds)

    @staticmethod
    def _coerce_decimal_odds(value: Any) -> Optional[float]:
        if value is None or isinstance(value, bool):
            return None
        try:
            odds = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(odds) or odds <= 1.0:
            return None
        return odds

    @staticmethod
    def _decimal_to_american(decimal_odds: float) -> int:
        if decimal_odds <= 1.0:
            raise ValueError("Decimal odds must be greater than 1.0")
        if decimal_odds >= 2.0:
            return int(round((decimal_odds - 1.0) * 100))
        return int(round(-100.0 / (decimal_odds - 1.0)))

    @staticmethod
    def _format_starts(value: Any) -> Optional[str]:
        if value is None:
            return None

        if isinstance(value, (int, float)):
            timestamp = float(value)
            if timestamp > 10_000_000_000:
                timestamp = timestamp / 1000.0
            return datetime.fromtimestamp(timestamp, tz=timezone.utc).isoformat().replace("+00:00", "Z")

        text = str(value).strip()
        if not text:
            return None

        if text.isdigit():
            return PinnoddsSSEClient._format_starts(int(text))

        return text

    def get_stats(self) -> Dict[str, Any]:
        """Get Pinnodds stream statistics."""
        active_count = len(self.active_tasks)
        drop_rate = (
            (self.dropped_events_count / self.total_events_count * 100)
            if self.total_events_count > 0
            else 0.0
        )
        semaphore_available = self.callback_semaphore._value
        semaphore_in_use = self.max_concurrent_callbacks - semaphore_available

        return {
            "active_tasks": active_count,
            "circuit_open": self.circuit_open,
            "dropped_events": self.dropped_events_count,
            "total_events": self.total_events_count,
            "stale_events_skipped": self.stale_events_skipped_count,
            "coalesced_events": self.coalesced_events_count,
            "callback_events": len(self._callback_tasks),
            "pending_callback_events": len(self._pending_callbacks),
            "stale_source_updates": self.stale_source_count,
            "prematch_rejected": self.prematch_rejected_count,
            "disabled_reason": self.disabled_reason,
            "idle_timeout_count": self.idle_timeout_count,
            "keepalive_comments": self.keepalive_comments,
            "limit_present": self.limit_present_count,
            "limit_missing": self.limit_missing_count,
            "rest_snapshots_enabled": self.rest_snapshots_enabled,
            "rest_snapshot_sport_ids": sorted(self.rest_snapshot_sport_ids),
            "snapshot_requests": self.snapshot_requests,
            "snapshot_failures": self.snapshot_failures,
            "snapshot_failure_reasons": dict(self.snapshot_failure_reasons),
            "last_snapshot_failure": deepcopy(self.last_snapshot_failure),
            "pending_snapshots": len(self._snapshot_tasks),
            "sse_frames": self.sse_frames_count,
            "control_messages": self.control_messages_count,
            "raw_odds_items": self.raw_odds_count,
            "last_raw_odds_at": self.last_raw_odds_at,
            "malformed_payloads": self.malformed_payload_count,
            "filtered_sports": self.filtered_sport_count,
            "incomplete_drops": self.incomplete_drop_count,
            "unsupported_markets": self.unsupported_market_count,
            "unsupported_periods": self.unsupported_period_count,
            "same_second_conflicts": self.same_second_conflict_count,
            "same_second_conflict_rejections": self.same_second_conflict_rejected_count,
            "last_message_at": self.last_message_at,
            "last_data_at": self.last_data_at,
            "rest_budget_denials": self.rest_budget_denials,
            "backfill_requests": self.backfill_requests,
            "backfill_drops": self.backfill_drops,
            "backfill_skipped": self.backfill_skipped,
            "backfill_denied": self.backfill_denied,
            "backfill_enabled": self.backfill_enabled,
            "last_odds_message_at": self.last_odds_message_at,
            "drop_rate": round(drop_rate, 2),
            "max_concurrent_tasks": self.max_concurrent_tasks,
            "utilization": round(active_count / self.max_concurrent_tasks * 100, 1),
            "semaphore_limit": self.max_concurrent_callbacks,
            "semaphore_available": semaphore_available,
            "semaphore_in_use": semaphore_in_use,
            "semaphore_utilization": round(
                semaphore_in_use / self.max_concurrent_callbacks * 100,
                1,
            ),
            "semaphore_wait_count": self.semaphore_wait_count,
            "callback_wait_ms": self.callback_wait.report(),
            "subscribed_sport_ids": sorted(self._subscribed_sport_ids),
        }
