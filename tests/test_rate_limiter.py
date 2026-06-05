import pytest
import importlib.util
import importlib.machinery
import sys
import types
from types import SimpleNamespace

if importlib.util.find_spec("kalshi_python_async") is None:
    kalshi_sdk = types.ModuleType("kalshi_python_async")
    kalshi_sdk.__spec__ = importlib.machinery.ModuleSpec("kalshi_python_async", None)

    class _Configuration:
        pass

    class _KalshiClient:
        pass

    kalshi_sdk.Configuration = _Configuration
    kalshi_sdk.KalshiClient = _KalshiClient

    kalshi_models = types.ModuleType("kalshi_python_async.models")
    kalshi_models.__spec__ = importlib.machinery.ModuleSpec("kalshi_python_async.models", None)

    class _CreateOrderRequest:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

        def to_dict(self):
            return self.kwargs

    kalshi_models.CreateOrderRequest = _CreateOrderRequest
    kalshi_models.CreateOrderV2Request = _CreateOrderRequest
    sys.modules["kalshi_python_async"] = kalshi_sdk
    sys.modules["kalshi_python_async.models"] = kalshi_models

import src.kalshi.async_client as async_client_module
from src.kalshi.async_client import KalshiAsyncClient
from src.utils.retry import RateLimiter, exponential_backoff


def test_endpoint_token_costs_are_per_endpoint_and_per_item():
    limiter = RateLimiter(read_limit=200, write_limit=100)

    assert limiter.get_endpoint_cost("create_order_v2") == 10
    assert limiter.get_endpoint_cost("cancel_order_v2") == 2
    assert limiter.get_endpoint_cost("get_order", method="GET", path="/portfolio/orders/{order_id}") == 2
    assert limiter.get_endpoint_cost(
        method="POST",
        path="/portfolio/events/orders/batched",
        item_count=25,
    ) == 250
    assert limiter.get_endpoint_cost("unknown_endpoint") == 10


def test_account_limits_and_endpoint_costs_can_be_refreshed():
    limiter = RateLimiter(read_limit=200, write_limit=100)

    limiter.configure_limits(
        read_limit=300,
        read_capacity=300,
        write_limit=300,
        write_capacity=600,
    )
    limiter.update_endpoint_costs(
        default_cost=10,
        endpoint_costs={"DELETE /trade-api/v2/portfolio/events/orders/{order_id}": 2},
    )

    stats = limiter.get_stats()
    assert stats["read_limit"] == 300
    assert stats["write_limit"] == 300
    assert stats["write_token_capacity"] == 600
    assert limiter.get_endpoint_cost(method="DELETE", path="/portfolio/events/orders/{order_id}") == 2


@pytest.mark.asyncio
async def test_acquire_spends_tokens_not_request_counts():
    limiter = RateLimiter(read_limit=200, write_limit=100, read_capacity=200, write_capacity=100)

    await limiter.acquire_write("create_order_v2", priority=True)
    await limiter.acquire_write("cancel_order_v2", priority=True)
    await limiter.acquire_read("get_order", method="GET", path="/portfolio/orders/{order_id}")

    stats = limiter.get_stats()
    assert stats["write_total_tokens_spent"] == 12
    assert stats["read_total_tokens_spent"] == 2


class _Response:
    def __init__(self, payload):
        self.payload = payload

    def to_dict(self):
        return self.payload


class _MarketCacheMiss:
    async def get_market(self, ticker):
        return None

    async def set_market(self, market):
        self.market = market


class _FailOnce:
    def __init__(self, response):
        self.response = response
        self.calls = 0

    async def __call__(self, *args, **kwargs):
        self.calls += 1
        if self.calls == 1:
            raise RuntimeError("429 too many requests")
        return self.response


@pytest.fixture
def fast_retry(monkeypatch):
    async def _fast_backoff(func, *args, **kwargs):
        kwargs["initial_delay"] = 0
        kwargs["max_delay"] = 0
        return await exponential_backoff(func, *args, **kwargs)

    monkeypatch.setattr(async_client_module, "exponential_backoff", _fast_backoff)


@pytest.mark.asyncio
async def test_retried_read_reacquires_tokens(fast_retry):
    client = object.__new__(KalshiAsyncClient)
    client.rate_limiter = RateLimiter(read_limit=200, write_limit=100, read_capacity=200, write_capacity=100)
    client.api_error_callbacks = []
    client.market_cache = _MarketCacheMiss()
    get_market = _FailOnce(_Response({"ticker": "TEST"}))
    client.client = SimpleNamespace(get_market=get_market)

    result = await client.get_market("TEST", use_cache=True)

    assert result == {"ticker": "TEST"}
    assert get_market.calls == 2
    assert client.rate_limiter.get_stats()["read_total_tokens_spent"] == 20


@pytest.mark.asyncio
async def test_retried_write_reacquires_tokens(fast_retry):
    client = object.__new__(KalshiAsyncClient)
    client.rate_limiter = RateLimiter(read_limit=200, write_limit=100, read_capacity=200, write_capacity=100)
    client.api_error_callbacks = []
    cancel_order = _FailOnce(_Response({"order_id": "order-1"}))
    client.client = SimpleNamespace(cancel_order_v2=cancel_order)

    result = await client.cancel_order("order-1")

    assert result == {"order_id": "order-1"}
    assert cancel_order.calls == 2
    assert client.rate_limiter.get_stats()["write_total_tokens_spent"] == 4


@pytest.mark.asyncio
async def test_create_order_v2_converts_no_price_to_yes_book_price(fast_retry):
    client = object.__new__(KalshiAsyncClient)
    client.rate_limiter = RateLimiter(read_limit=200, write_limit=100, read_capacity=200, write_capacity=100)
    client.api_error_callbacks = []
    client._closing = False
    captured = {}

    async def create_order_v2(**kwargs):
        captured.update(kwargs)
        return _Response({"order_id": "order-1", "client_order_id": kwargs["client_order_id"]})

    client.client = SimpleNamespace(create_order_v2=create_order_v2)

    result = await client.create_order(
        ticker="TEST",
        side="no",
        action="buy",
        count=3,
        no_price=40,
        client_order_id="client-1",
    )

    assert result == {"order_id": "order-1", "client_order_id": "client-1"}
    assert captured["side"] == "ask"
    assert captured["price"] == "0.600000"
    assert captured["count"] == "3.00"


@pytest.mark.asyncio
async def test_create_order_v2_allows_ioc_limit_orders(fast_retry):
    client = object.__new__(KalshiAsyncClient)
    client.rate_limiter = RateLimiter(read_limit=200, write_limit=100, read_capacity=200, write_capacity=100)
    client.api_error_callbacks = []
    client._closing = False
    captured = {}

    async def create_order_v2(**kwargs):
        captured.update(kwargs)
        return _Response({"order_id": "order-1", "client_order_id": kwargs["client_order_id"]})

    client.client = SimpleNamespace(create_order_v2=create_order_v2)

    await client.create_order(
        ticker="TEST",
        side="yes",
        action="buy",
        count=2,
        order_type="limit",
        yes_price=51,
        client_order_id="client-1",
        time_in_force="immediate_or_cancel",
    )

    assert captured["price"] == "0.510000"
    assert captured["time_in_force"] == "immediate_or_cancel"
