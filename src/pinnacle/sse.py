"""SSE client for real-time Pinnodds dropping-odds updates."""

from __future__ import annotations

import asyncio
import json
import math
import time
import uuid
from copy import deepcopy
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterable, Optional
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import aiohttp

from ..utils.logger import get_logger
from ..utils.provider_errors import ProviderErrorLog
from .sport_board import resolve_other_sport
from .sports import canonical_sport_id, resolve_pinnodds_sports

logger = get_logger(__name__)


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
        # The latest Pinnodds failure per operation ("stream", "snapshot",
        # "health", ...), explained for the dashboard.
        self.errors = errors if errors is not None else ProviderErrorLog("pinnodds")
        self.sport_board = sport_board
        self.idle_timeout_count = 0
        self._source_max_age_seconds = source_max_age_seconds
        self.stale_source_count = 0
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
        self.last_ping = time.time()
        self.last_message_at: Optional[float] = None
        # Last odds data frame. Keep-alive comments and control frames update
        # last_message_at only: they prove the connection, not fresh data.
        self.last_data_at: Optional[float] = None
        self.last_odds_message_at: Optional[float] = None

        self.active_tasks: set[asyncio.Task] = set()
        self.max_concurrent_tasks = max_concurrent_tasks
        self.circuit_open = False
        self.dropped_events_count = 0
        self.total_events_count = 0
        self.stale_events_skipped_count = 0
        self.sse_frames_count = 0
        self.control_messages_count = 0
        self.filtered_sport_count = 0
        self.incomplete_drop_count = 0
        self.unsupported_market_count = 0
        self.unsupported_period_count = 0
        self._message_sequence = 0
        self._latest_event_sequence: Dict[str, int] = {}
        self._event_locks: Dict[str, asyncio.Lock] = {}

        self.max_concurrent_callbacks = max_concurrent_callbacks
        self.callback_semaphore = asyncio.Semaphore(max_concurrent_callbacks)
        self.semaphore_wait_count = 0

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
        """Build an authenticated Pinnodds SSE URL."""
        parsed = urlparse(self.sse_url)
        scheme = "https" if parsed.scheme in {"ws", "wss"} else parsed.scheme
        netloc = parsed.netloc
        path = parsed.path or "/odds-drop"

        query = dict(parse_qsl(parsed.query, keep_blank_values=True))
        if self.api_key and not any(key in query for key in ("key", "token")):
            query["key"] = self.api_key

        return urlunparse((scheme, netloc, path, "", urlencode(query), ""))

    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "text/event-stream"}
        if self.api_key:
            headers["x-portal-apikey"] = self.api_key
            headers["x-api-key"] = self.api_key
        return headers

    async def connect(self):
        """Open the documented Pinnodds SSE stream."""
        async with self.connection_lock:
            if self.connected and self.response is not None:
                logger.debug("Already connected to Pinnodds SSE stream")
                return

            await self._close_response()

            # sock_read bounds the wait for the next bytes, so a connection
            # that dropped without closing raises instead of hanging forever.
            self.session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=None, sock_read=self.stream_idle_seconds)
            )
            url = self._build_sse_url()
            try:
                self.response = await self.session.get(url, headers=self._headers())
                if self.response.status != 200:
                    body = await self.response.text()
                    code = PinnoddsAccessDenied.code_from_body(body)
                    self.errors.record("stream", self.response.status,
                                       None if code == "access_denied" else code, body[:300])
                    if self.response.status in (401, 403):
                        raise PinnoddsAccessDenied(
                            self.response.status, PinnoddsAccessDenied.code_from_body(body), body)
                    raise ConnectionError(
                        f"Pinnodds SSE returned HTTP {self.response.status}: {body[:500]}"
                    )

                self.connected = True
                self.running = True
                self.last_ping = time.time()
                self.last_message_at = time.time()
                self.errors.clear("stream")
                logger.info("Connected to Pinnodds SSE stream: %s", urlparse(url).path)
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                self.errors.record("stream", None, detail=f"{type(exc).__name__}: {exc}")
                await self._close_response()
                raise
            except Exception:
                await self._close_response()
                raise

    async def subscribe(self, sports: list, market_types: Optional[list] = None) -> list[int]:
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
            logger.error("Failed to parse Pinnodds SSE payload: %s", exc)
            return

        if isinstance(payload, dict) and self._is_control_message(payload):
            self._handle_control_message(payload)
            return
        self.last_data_at = received_at

        items = payload if isinstance(payload, list) else [payload]
        for item in items:
            if not self._validate_message(item):
                logger.warning("Invalid Pinnodds message structure, skipping: %r", item)
                continue
            # Before any REST work: a prematch item must not trigger a snapshot.
            if self._reject_prematch(item):
                continue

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
                    continue

            # REST is available only on a connected feed, keeping replay offline.
            if self.session is not None and self.connected and self.running and "periods" not in item:
                if self._bootstrap_snapshot(item):
                    continue
            elif "periods" in item:
                self._snapshot_drops.pop(str(self._first_present(item, "event_id", "id")), None)
            messages = self._adapt_to_pipeline_messages(item)
            for message in messages:
                await self._dispatch_message(message)
            if not messages and self.session is not None and self.connected and self.running:
                self._bootstrap_snapshot(item, refresh=True)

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
        if self._normalize_side(self._first_present(drop, "side", "outcome")) is None:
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
                raise ValueError("Snapshot game metadata changed")
            snapshot = {**snapshot, **self._game_identity(latest)}
            adapted = self._event_object_to_pipeline_message(snapshot)
            if adapted is None or self._raw_identity_changed(adapted, latest, sport_id):
                raise ValueError("Snapshot does not match the latest alert's event identity")
            periods = snapshot.get("periods") or {}
            period = periods.get("num_0", periods.get("0", {}))
            moneyline = period.get("money_line", period.get("moneyline", {}))
            if (adapted["outcome_count"] == 3 or "draw" in moneyline) and "draw" not in adapted["moneyline"]:
                raise ValueError("Snapshot draw price is missing or invalid")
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
            return True
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.snapshot_failures += 1
            self._snapshot_retry_at[key] = time.time() + self._snapshot_retry_delay_seconds
            logger.warning("Pinnodds moneyline snapshot failed for event %s: %s", key, type(exc).__name__)
            return False

    async def verify_rest_event(self, signal: Dict[str, Any], *, timeout_seconds: float) -> Optional[Dict[str, Any]]:
        """Observe current REST prices without refreshing SSE source-time evidence.

        This explicit entry check remains available when Betfair disables bootstrap.
        No result is cached or dispatched as a new odds alert.
        """
        if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
            return None
        if self.session is None or not self.running or not self.connected:
            return None
        key = str(self._first_present(signal, "event_id", "id"))
        started = time.monotonic()
        try:
            async with asyncio.timeout(timeout_seconds):
                async with self._snapshot_lock:
                    if time.monotonic() < self._snapshot_next_request_at:
                        return None
                    self._snapshot_next_request_at = time.monotonic() + self._snapshot_min_interval_seconds
                    snapshot = await self._fetch_moneyline_snapshot(key, verification=True)
            if snapshot is None or not self.running or not self.connected:
                return None
            elapsed = time.monotonic() - started
            if elapsed > timeout_seconds or snapshot["board_age_seconds"] + elapsed > timeout_seconds:
                return None
            if self._reject_prematch(snapshot):
                return None
            identity = self._game_identity(snapshot)
            if identity != self._game_identity(signal):
                return None
            adapted = self._event_object_to_pipeline_message(snapshot)
            if adapted is None or self._raw_identity_changed(signal, snapshot, adapted["sport_id"]):
                return None
            if (signal.get("outcome_count") == 3 or adapted["outcome_count"] == 3) and "draw" not in adapted["moneyline"]:
                return None
            return {**adapted, "source": "pinnodds_rest_verification",
                    "source_updated_at": None,
                    "observation_received_at": snapshot["received_at"],
                    "observation_monotonic": time.monotonic(),
                    "board_age_seconds": snapshot["board_age_seconds"],
                    "request_duration_seconds": elapsed}
        except asyncio.CancelledError:
            raise
        except Exception:
            self.snapshot_failures += 1
            logger.warning("Pinnodds REST verification unavailable for event %s", key)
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
            headers["x-portal-apikey"] = api_key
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
                    code = None
                self.errors.record("snapshot", response.status, code)
                delay = 300 if response.status in (401, 403) else self._snapshot_retry_delay_seconds
                if response.status == 429:
                    try:
                        delay = float(response.headers.get("Retry-After", 60))
                        if not math.isfinite(delay) or delay < 0:
                            delay = 60
                    except (ValueError, TypeError):
                        delay = 60
                self._snapshot_next_request_at = max(self._snapshot_next_request_at, time.monotonic() + delay)
                raise ValueError("Snapshot HTTP request rejected")
            self.errors.clear("snapshot")
            expected_board = "live"
            age_ms = float(response.headers.get("X-Data-Age-Ms", "nan"))
            if (response.headers.get("X-Data-Status") != "fresh"
                    or response.headers.get("X-Data-Board") != expected_board
                    or not math.isfinite(age_ms) or not 0 <= age_ms <= self._source_max_age_seconds * 1000):
                raise ValueError("Snapshot board is not fresh")
            observed_at = time.time()
            payload = await response.json()
            events = payload.get("events") if isinstance(payload, dict) else None
            if not isinstance(events, list):
                events = [payload] if isinstance(payload, dict) else []
            matches = [event for event in events if isinstance(event, dict)
                       and str(self._first_present(event, "event_id", "id")) == key]
            if len(matches) != 1 or matches[0].get("special") or matches[0].get("special_category"):
                raise ValueError("Snapshot event missing, ambiguous or a special market")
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
            self._replace_event_book(full_event)
            return [full_event]

        # An invalid/unsupported full event must not fall through into the
        # side-specific drop adapter, even if it also contains drop fields.
        if "periods" in data:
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
                        "starts": identity["starts"], "outcome_count": count}
                else:
                    previous["outcome_count"] = count

        drop_event = self._drop_to_pipeline_message(data)
        if drop_event is not None:
            return [drop_event]

        return []

    @staticmethod
    def _source_timestamp(data: Dict[str, Any], received_at: float) -> Optional[float]:
        """Use upstream observation time when present; never use event start/serve time."""
        candidates = []
        try:
            for field in ("source_updated_at", "alerted"):
                if field in data:
                    value = data[field]
                    if isinstance(value, bool):
                        return None
                    timestamp = float(value)
                    if timestamp > 10_000_000_000:
                        timestamp /= 1000.0
                    if not math.isfinite(timestamp) or timestamp <= 0:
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

    def _event_object_to_pipeline_message(self, data: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Adapt a Pinnodds event object with periods.num_0.money_line."""
        periods = data.get("periods")
        if not isinstance(periods, dict):
            return None

        # Both spellings identify full game. An explicitly malformed num_0
        # must not be rescued by a conflicting alias or side-specific drop.
        period = periods.get("num_0") if "num_0" in periods else periods.get("0")
        if not isinstance(period, dict):
            return None

        money_line = period.get("money_line") or period.get("moneyline")
        if not isinstance(money_line, dict):
            return None

        event_id = self._first_present(data, "event_id", "id")
        sport_id = self._sport_id(data)
        home = data.get("home")
        away = data.get("away")
        starts = self._format_starts(self._first_present(data, "starts", "start_ts", "start_time"))

        if event_id is None or sport_id is None or not home or not away or not starts:
            return None

        if self._subscribed_sport_ids and sport_id not in self._subscribed_sport_ids:
            self.filtered_sport_count += 1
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
            "id": str(event_id),
            "event_id": str(event_id),
            "sport_id": sport_id,
            "home": str(home),
            "away": str(away),
            "starts": starts,
            "period": 0,
            "liveStatus": 1,
            "moneyline": moneyline,
            "outcome_count": 3 if sport_id == self.SOCCER_SPORT_ID or "draw" in moneyline else 2,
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

        side = self._normalize_side(self._first_present(drop, "side", "outcome"))
        if side is None:
            return None

        price = self._coerce_to_american(
            self._first_present(drop, "to_price", "to", "price", "odds")
        )
        if price is None:
            return None

        key = str(event_id)
        previous = self._event_books.get(key)
        if previous is not None and self._raw_identity_changed(previous, drop, sport_id):
            self._event_books.pop(key)
            previous = None
        outcome_count = self._drop_outcome_count(drop, previous, sport_id, side)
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
                      "alert_id", "alert_received_monotonic_ns"):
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
                **self._game_identity(drop), "id": event_id, "event_id": event_id,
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
        if self._drop_outcome_count(drop, previous, sport_id, side) != 2:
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
    def _drop_outcome_count(drop, previous, sport_id, side) -> Optional[int]:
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
            lock = self._event_locks.get(key)
            if lock is not None and lock.locked():
                continue
            self._event_books.pop(key, None)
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
            lock = self._event_locks.get(key)
            if lock is not None and lock.locked():
                continue
            self._event_books.pop(key, None)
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
        active_count = len(self.active_tasks)

        if active_count >= self.max_concurrent_tasks:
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

        for callback in self.callbacks:
            try:
                if asyncio.iscoroutinefunction(callback):
                    task = asyncio.create_task(
                        self._safe_callback(callback, data, event_key, sequence)
                    )
                    self.active_tasks.add(task)
                    task.add_done_callback(self.active_tasks.discard)
                elif self._is_latest_event_update(event_key, sequence):
                    callback(data)
                else:
                    self.stale_events_skipped_count += 1
            except Exception:
                logger.error("Error dispatching Pinnodds callback", exc_info=True)

    async def _safe_callback(
        self,
        callback,
        data,
        event_key: Optional[str] = None,
        sequence: Optional[int] = None,
    ):
        """Execute callback with error handling and per-event latest-only gating."""
        async with self.callback_semaphore:
            if self.callback_semaphore.locked():
                self.semaphore_wait_count += 1

            try:
                if event_key is None:
                    await callback(data)
                    return

                lock = self._event_locks.setdefault(event_key, asyncio.Lock())
                async with lock:
                    if not self._is_latest_event_update(event_key, sequence):
                        self.stale_events_skipped_count += 1
                        logger.debug(
                            "Skipping stale Pinnodds update for event %s (seq=%s)",
                            event_key,
                            sequence,
                        )
                        return
                    await callback(data)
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
        return data.get("type") in {
            "connected",
            "welcome",
            "ping",
            "pong",
            "subscribed",
            "unsubscribed",
            "auth",
            "error",
        }

    def _handle_control_message(self, data: Dict[str, Any]) -> None:
        self.control_messages_count += 1
        msg_type = data.get("type")
        if msg_type == "error":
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

    async def run(self, sports: list, market_types: Optional[list] = None):
        """Maintain the Pinnodds SSE connection with auto-reconnect."""
        await self.subscribe(sports, market_types)
        self.running = True
        delay = self.reconnect_delay

        while self.running:
            connected_at = None
            try:
                await self.connect()
                connected_at = time.monotonic()
                await self.listen()
            except PinnoddsAccessDenied as exc:
                # A plan or key problem: retrying only hammers the API.
                self.connected = False
                self.disabled_reason = exc.code
                logger.critical(
                    "Pinnodds refused the live SSE stream (HTTP %s %s). %s No odds will "
                    "arrive; the feed is stopped.", exc.status, exc.code,
                    "The Pinnodds plan does not include SSE streaming; upgrade the plan."
                    if exc.code == "plan_lacks_sse"
                    else "Check PINNODDS_API_KEY and the Pinnodds plan.",
                )
                break
            except Exception as exc:
                logger.error("Pinnodds SSE connection lost: %s", exc)
                self.connected = False

                if not self.running:
                    break
                if connected_at is not None and time.monotonic() - connected_at >= self.max_reconnect_delay:
                    delay = self.reconnect_delay
                logger.info("Reconnecting to Pinnodds SSE in %s seconds...", delay)
                await asyncio.sleep(delay)
                delay = min(max(delay * 2, self.reconnect_delay), self.max_reconnect_delay)

    async def close(self):
        """Close Pinnodds SSE connection gracefully and stop callbacks."""
        logger.info("Closing Pinnodds SSE connection...")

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
        if value is None:
            return None
        try:
            odds = float(value)
        except (TypeError, ValueError):
            return None
        if odds <= 1.0:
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
            "stale_source_updates": self.stale_source_count,
            "prematch_rejected": self.prematch_rejected_count,
            "disabled_reason": self.disabled_reason,
            "idle_timeout_count": self.idle_timeout_count,
            "rest_snapshots_enabled": self.rest_snapshots_enabled,
            "rest_snapshot_sport_ids": sorted(self.rest_snapshot_sport_ids),
            "snapshot_requests": self.snapshot_requests,
            "snapshot_failures": self.snapshot_failures,
            "pending_snapshots": len(self._snapshot_tasks),
            "sse_frames": self.sse_frames_count,
            "control_messages": self.control_messages_count,
            "filtered_sports": self.filtered_sport_count,
            "incomplete_drops": self.incomplete_drop_count,
            "unsupported_markets": self.unsupported_market_count,
            "unsupported_periods": self.unsupported_period_count,
            "last_message_at": self.last_message_at,
            "last_data_at": self.last_data_at,
            "rest_budget_denials": self.rest_budget_denials,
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
            "subscribed_sport_ids": sorted(self._subscribed_sport_ids),
        }
