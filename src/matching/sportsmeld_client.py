"""Async client for the SportsMeld sports entity-resolution API.

API reference: https://sportsmeld.arbitragex.pro/docs
"""

import asyncio
import math
import time
from typing import Any, Dict, List, Optional

import aiohttp

from src.utils.logger import get_logger

logger = get_logger(__name__)

DEFAULT_BASE_URL = "https://sportsmeld.arbitragex.pro"

# Cap locally calculated backoff; explicit server retry delays take precedence.
MAX_RETRY_DELAY_SECONDS = 30.0


class SportsMeldError(Exception):
    """The API could not answer; the request may succeed if retried later."""


class SportsMeldAuthError(SportsMeldError):
    """The token is missing, invalid, or has no active plan (401/403)."""


class SportsMeldRequestError(SportsMeldError):
    """The API rejected the request itself (400/422); retrying cannot help."""


class SportsMeldClient:
    """
    Minimal SportsMeld client: event matching and name matching.

    Requests are spaced to stay inside the plan's per-second limit, and a 429
    or transient server error is retried after the delay the API asks for.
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
            requests_per_second: Plan rate limit (Bettor 3, Scout 15)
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
        }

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
            except (aiohttp.ClientError, asyncio.TimeoutError) as error:
                last_error = f"{type(error).__name__}: {error}"
                await self._wait_before_retry(attempt, None)
                continue

            if status == 200:
                if not isinstance(body, dict):
                    self.stats["failures"] += 1
                    raise SportsMeldError(f"{path} returned a non-object response")
                return body

            detail = self._detail(body)
            if status in (401, 403):
                self.stats["failures"] += 1
                raise SportsMeldAuthError(f"{path} refused the token ({status}): {detail}")
            if status in (400, 422):
                self.stats["failures"] += 1
                raise SportsMeldRequestError(f"{path} rejected the request ({status}): {detail}")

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
