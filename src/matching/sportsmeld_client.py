"""Async client for the SportsMeld sports entity-resolution API.

API reference: https://sportsmeld.arbitragex.pro/docs
"""

import asyncio
import math
import time
from typing import Any, Dict, List, Optional, Tuple

import aiohttp

from src.utils.logger import get_logger
from src.utils.provider_errors import ProviderErrorLog

logger = get_logger(__name__)

DEFAULT_BASE_URL = "https://sportsmeld.arbitragex.pro"

# Cap locally calculated backoff; explicit server retry delays take precedence.
MAX_RETRY_DELAY_SECONDS = 30.0


class SportsMeldError(Exception):
    """The API could not answer; the request may succeed if retried later."""


class SportsMeldAuthError(SportsMeldError):
    """The token is missing, invalid, or has no active plan (401/403)."""


class SportsMeldRequestError(SportsMeldError):
    """The API rejected the request itself (400/422); retrying the same request cannot help.

    ``detail`` is the API's own explanation (e.g. a plan limit was exceeded),
    without the request path, so callers can tell a too-large request apart
    from an invalid one.
    """

    def __init__(self, message: str, *, detail: str = "", status: Optional[int] = None):
        super().__init__(message)
        self.detail = detail
        self.status = status


class SportsMeldClient:
    """
    Minimal SportsMeld client: event matching and name matching.

    Requests are spaced to stay inside the plan's per-second limit, and a 429
    or transient server error is retried after the delay the API asks for.
    ``requests_per_second`` is the limit of the plan held, and the client never
    exceeds it. A lower limit reported in a response's ``X-RateLimit-Limit``
    header (a per-token override) is honoured; a higher one is not used.
    """

    def __init__(
        self,
        api_key: str,
        base_url: str = DEFAULT_BASE_URL,
        requests_per_second: float = 3.0,
        timeout_seconds: float = 10.0,
        max_retries: int = 2,
        session: Optional[aiohttp.ClientSession] = None,
    ):
        """
        Args:
            api_key: SportsMeld token (``sportsmeld_...``)
            base_url: API origin
            requests_per_second: The plan's rate limit (Bettor 3, Scout 15); never exceeded
            timeout_seconds: Total time allowed for one HTTP request
            max_retries: Retries after a 429, 5xx, timeout, or network error
            session: Existing session to use; the caller keeps ownership of it
        """
        if not api_key:
            raise ValueError("SportsMeld API key is required")
        if requests_per_second <= 0:
            raise ValueError("requests_per_second must be positive")

        self._api_key = api_key
        self._base_url = base_url.rstrip("/")
        self._plan_rate = float(requests_per_second)
        self.requests_per_second = self._plan_rate
        self._min_interval = 1.0 / requests_per_second
        self._timeout = aiohttp.ClientTimeout(total=timeout_seconds)
        self._max_retries = max_retries
        self._session = session
        self._owns_session = session is None
        self._throttle_lock = asyncio.Lock()
        self._next_request_at = 0.0

        self.stats = {
            "requests": 0,
            "rate_limited": 0,
            "retries": 0,
            "failures": 0,
            "requests_per_second": self.requests_per_second,
        }
        # The latest failure per endpoint, explained for the dashboard; a
        # success on that endpoint clears it.
        self.errors = ProviderErrorLog("sportsmeld")

    async def match_events(
        self,
        sport: str,
        sources: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """
        Match fixture lists across sources (``POST /api/match-events``).

        Args:
            sport: SportsMeld sport name (e.g., "basketball")
            sources: ``[{"name": ..., "events": [{"id", "left", "right", "timestamp"}]}]``

        Returns:
            Response body with ``matched``, ``partial``, ``unmatched`` and ``stats``
        """
        return await self._post("/api/match-events", {"sport": sport, "sources": sources})

    async def match_names(
        self,
        reference: str,
        names: List[str],
        sport: str,
    ) -> Dict[str, Any]:
        """
        Decide which names are the same entity as the reference (``POST /api/match``).

        Returns:
            Response body whose ``details`` holds one verdict per name
        """
        return await self._post(
            "/api/match",
            {"reference": reference, "names": names, "sport": sport},
        )

    async def submit_feedback(
        self,
        *,
        kind: str,
        sport: str,
        name1: Optional[str] = None,
        name2: Optional[str] = None,
        event1: Optional[Tuple[str, str]] = None,
        event2: Optional[Tuple[str, str]] = None,
        notes: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Report a wrong SportsMeld answer (``POST /api/feedback``).

        Reports feed SportsMeld's review queue and retraining, so a mismatch
        found in our logs is fixed at the source. Give either two names
        (a wrong ``/api/match`` verdict) or two events as (left, right)
        (a wrong ``/api/match-events`` pairing).

        Args:
            kind: "fp" (it matched different entities) or "fn" (it missed a match)
        """
        if kind not in ("fp", "fn"):
            raise ValueError("kind must be 'fp' (false positive) or 'fn' (false negative)")
        if event1 is not None and event2 is not None:
            payload: Dict[str, Any] = {
                "match_mode": "event", "name1": f"{event1[0]} vs {event1[1]}",
                "name2": f"{event2[0]} vs {event2[1]}",
                "event1_left": event1[0], "event1_right": event1[1],
                "event2_left": event2[0], "event2_right": event2[1],
            }
        elif name1 and name2:
            payload = {"match_mode": "single", "name1": name1, "name2": name2}
        else:
            raise ValueError("give two names or two events")
        payload.update({"type": kind, "sport": sport})
        if notes:
            payload["notes"] = notes
        return await self._post("/api/feedback", payload)

    async def close(self) -> None:
        """Close the HTTP session if this client created it."""
        if self._session is not None and self._owns_session:
            await self._session.close()
        self._session = None

    async def _throttle(self) -> None:
        """Space request starts so the per-second limit is not exceeded."""
        async with self._throttle_lock:
            now = time.monotonic()
            wait = max(0.0, self._next_request_at - now)
            self._next_request_at = max(now, self._next_request_at) + self._min_interval
        if wait > 0:
            await asyncio.sleep(wait)

    def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None:
            self._session = aiohttp.ClientSession()
            self._owns_session = True
        return self._session

    async def _post(self, path: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        url = f"{self._base_url}{path}"
        headers = {"Authorization": f"Bearer {self._api_key}"}
        last_error = "no attempt made"

        for attempt in range(self._max_retries + 1):
            if attempt:
                self.stats["retries"] += 1
            await self._throttle()
            self.stats["requests"] += 1

            try:
                async with self._get_session().post(
                    url, json=payload, headers=headers, timeout=self._timeout
                ) as response:
                    status = response.status
                    body = await self._read_body(response)
                    retry_after = response.headers.get("Retry-After")
                    self._adopt_rate_limit(response.headers.get("X-RateLimit-Limit"))
            except (aiohttp.ClientError, asyncio.TimeoutError) as error:
                last_error = f"{type(error).__name__}: {error}"
                self.errors.record(path, None, detail=last_error)
                await self._wait_before_retry(attempt, None)
                continue

            if status == 200:
                if not isinstance(body, dict):
                    self.stats["failures"] += 1
                    self.errors.record(path, status, detail="non-object response")
                    raise SportsMeldError(f"{path} returned a non-object response")
                self.errors.clear(path)
                return body

            detail = self._detail(body)
            self.errors.record(path, status, detail=detail,
                               code=body.get("error") if isinstance(body, dict) else None)
            if status in (401, 403):
                self.stats["failures"] += 1
                raise SportsMeldAuthError(f"{path} refused the token ({status}): {detail}")
            if status in (400, 422):
                self.stats["failures"] += 1
                raise SportsMeldRequestError(
                    f"{path} rejected the request ({status}): {detail}", detail=detail, status=status,
                )

            if status == 429:
                self.stats["rate_limited"] += 1
                if isinstance(body, dict) and body.get("retry_after") is not None:
                    retry_after = body.get("retry_after")
            last_error = f"HTTP {status}: {detail}"
            await self._wait_before_retry(attempt, retry_after)

        self.stats["failures"] += 1
        raise SportsMeldError(
            f"{path} failed after {self._max_retries + 1} attempts ({last_error})"
        )

    def _adopt_rate_limit(self, header: Any) -> None:
        """Pace at the token's reported limit when it is below the plan's, never above it."""
        try:
            reported = float(header)
        except (TypeError, ValueError):
            return
        if not math.isfinite(reported) or reported <= 0:
            return
        limit = min(reported, self._plan_rate)
        if limit == self.requests_per_second:
            return
        logger.info(
            f"SportsMeld pacing at {limit:g} requests/second "
            f"(token reports {reported:g}, plan allows {self._plan_rate:g})"
        )
        self.requests_per_second = limit
        self.stats["requests_per_second"] = limit
        self._min_interval = 1.0 / limit

    async def _wait_before_retry(self, attempt: int, retry_after: Any) -> None:
        if attempt < self._max_retries:
            await asyncio.sleep(self._retry_delay(attempt, retry_after))

    @staticmethod
    async def _read_body(response: Any) -> Any:
        try:
            return await response.json(content_type=None)
        except ValueError:
            return None

    @staticmethod
    def _detail(body: Any) -> str:
        if isinstance(body, dict) and body.get("detail") is not None:
            return str(body["detail"])
        return "no detail"

    @staticmethod
    def _retry_delay(attempt: int, retry_after: Any) -> float:
        """Honour the server's Retry-After when given, else back off exponentially."""
        try:
            delay = float(retry_after)
        except (TypeError, ValueError):
            delay = float("nan")
        if math.isfinite(delay) and delay >= 0:
            return delay
        if attempt >= math.log2(MAX_RETRY_DELAY_SECONDS):
            return MAX_RETRY_DELAY_SECONDS
        return 2.0 ** attempt
