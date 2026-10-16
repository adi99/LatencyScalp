"""Bound the SDK transport and classify failures without guessing order state."""

import asyncio
import aiohttp
from kalshi_python_async.rest import RESTClientObject


class SubmissionUncertain(RuntimeError):
    """An order may have reached Kalshi; reconcile its original client ID."""


def http_status(error):
    status = getattr(error, "status", None)
    return status if isinstance(status, int) else None


def retryable_rest_error(error):
    status = http_status(error)
    if status is not None and status != 0:
        return status in (408, 429, 500, 502, 503, 504)
    return isinstance(error, (asyncio.TimeoutError, ConnectionError, aiohttp.ClientConnectionError))


class BoundedRESTClient(RESTClientObject):
    """Apply connect and total deadlines to every generated SDK REST endpoint."""

    def __init__(self, configuration, connect_seconds, request_seconds):
        super().__init__(configuration)
        self.timeout = aiohttp.ClientTimeout(
            total=request_seconds, connect=connect_seconds, sock_connect=connect_seconds,
        )

    async def request(self, method, url, headers=None, body=None, post_params=None,
                      _request_timeout=None):
        # The pinned SDK passes this directly to aiohttp. The outer operation
        # deadline also covers body decoding, validation, token waits and retries.
        return await super().request(method, url, headers, body, post_params, self.timeout)
