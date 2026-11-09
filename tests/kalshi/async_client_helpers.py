"""Shared builders for test_async_client.py (kalshi async client: auth, discovery, rate limits, shutdown); other test modules use them too."""
import asyncio
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.kalshi import async_client as client_module
from src.utils.retry import RateLimiter, exponential_backoff
from tests.factories import make_kalshi_client


class _Request:
    def __init__(self, **kwargs):
        self.kwargs = kwargs

    def to_dict(self):
        return self.kwargs


def _response(order_id="accepted"):
    return SimpleNamespace(to_dict=lambda: {"order_id": order_id})


def _order(client_order_id="entry", action="buy", side="yes"):
    return dict(
        ticker="TEST", side=side, action=action, count=2,
        yes_price=50, client_order_id=client_order_id,
    )


@pytest.fixture
def client(monkeypatch):
    # Other offline test modules may install a minimal SDK stub first.
    monkeypatch.setattr(
        sys.modules["kalshi_python_async.models"], "CreateOrderV2Request", _Request,
        raising=False,
    )

    async def fast_backoff(operation, **kwargs):
        kwargs.update(initial_delay=0, max_delay=0)
        return await exponential_backoff(operation, **kwargs)

    monkeypatch.setattr(client_module, "exponential_backoff", fast_backoff)
    instance = make_kalshi_client()
    instance.remember_market_shard({'ticker': 'TEST', 'exchange_index': 0})
    instance._entries_blocked = False
    instance._closing = False
    instance.connected = True
    instance.client = SimpleNamespace(
        create_order_v2=AsyncMock(return_value=_response()),
        close=AsyncMock(),
    )
    instance.rate_limiter = RateLimiter(read_limit=200, write_limit=100)
    instance.api_error_callbacks = []
    instance.order_queue = []
    instance.order_queue_lock = asyncio.Lock()
    instance.connection_lock = asyncio.Lock()
    instance.heartbeat_task = None
    instance.stream_ws_task = None
    instance.stream_ws = SimpleNamespace(close=AsyncMock())
    instance.market_cache = SimpleNamespace(get_stats=lambda: {})
    return instance
