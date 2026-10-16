"""Offline client shutdown races; no credentials, connections, or live orders."""

import asyncio
import importlib.machinery
import importlib.util
import sys
import types
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

if importlib.util.find_spec("kalshi_python_async") is None:
    sdk = types.ModuleType("kalshi_python_async")
    sdk.__spec__ = importlib.machinery.ModuleSpec("kalshi_python_async", None)
    sdk.Configuration = type("Configuration", (), {})
    sdk.KalshiClient = type("KalshiClient", (), {})
    models = types.ModuleType("kalshi_python_async.models")
    models.__spec__ = importlib.machinery.ModuleSpec("kalshi_python_async.models", None)
    sys.modules["kalshi_python_async"] = sdk
    sys.modules["kalshi_python_async.models"] = models

import src.kalshi.async_client as client_module
from src.kalshi.async_client import KalshiAsyncClient
from src.kalshi.rest_policy import SubmissionUncertain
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


@pytest.mark.asyncio
@pytest.mark.parametrize("recovers", [True, False])
async def test_sdk_buy_waits_for_snapshot_retry_but_rest_cannot_rescue_stale_signal(client, recovers):
    # The pre-buy refresh retries a failed snapshot once. REST prices carry no
    # per-price publication time, so even a successful snapshot cannot make a
    # stale signal fresh: the stale entry is never submitted.
    import time
    from src.pinnacle.sse import PinnoddsSSEClient
    from tests.test_pinnacle_snapshot_bootstrap import event, response

    feed = PinnoddsSSEClient(snapshot_min_interval_seconds=0, snapshot_retry_delay_seconds=.05)
    feed.running = feed.connected = True
    feed.session = SimpleNamespace(get=AsyncMock(side_effect=[
        TimeoutError("first verification failed"),
        response() if recovers else TimeoutError("retry failed"),
    ]))
    feed._adapt_to_pipeline_messages(event(source_updated_at=time.time() - 10))

    async def verify(request):
        fresh = await feed.get_fresh_pipeline_event("123", max_age_seconds=5)
        return None if fresh is not None else "stale_pinnacle_signal"

    client.order_submission_validator = verify
    result = await client.create_order(**_order())
    assert feed.session.get.await_count == 2
    assert feed.get_latest_pipeline_event("123", max_age_seconds=5) is None
    client.client.create_order_v2.assert_not_awaited()
    assert result == {"error": "stale_pinnacle_signal", "not_submitted": True}


@pytest.mark.asyncio
async def test_entry_validator_runs_after_token_wait(client):
    waiting, resume = asyncio.Event(), asyncio.Event()

    async def token_wait(*args, **kwargs):
        waiting.set()
        await resume.wait()

    client.rate_limiter.acquire_write = token_wait
    client.order_submission_validator = AsyncMock(return_value=None)
    task = asyncio.create_task(client.create_order(**_order()))
    await waiting.wait()
    client.order_submission_validator.return_value = "entry_expired"
    resume.set()
    response = await task
    assert response == {"error": "entry_expired", "not_submitted": True}
    client.client.create_order_v2.assert_not_awaited()


@pytest.mark.asyncio
async def test_retry_revalidation_preserves_uncertain_first_attempt(client):
    client.order_submission_validator = AsyncMock(side_effect=[None, "entry_expired"])
    client.client.create_order_v2.side_effect = TimeoutError("response lost")
    with pytest.raises(SubmissionUncertain, match="entry"):
        await client.create_order(**_order())
    assert client.client.create_order_v2.await_count == 1
    assert client.order_submission_validator.await_count == 1


@pytest.mark.asyncio
async def test_close_releases_generated_sdk_session(client):
    await client.close()

    client.stream_ws.close.assert_awaited_once()
    client.client.close.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("side", ["yes", "no"])
async def test_block_new_entries_rejects_buy_before_tokens_or_sdk(client, side):
    client.block_new_entries()
    client.block_new_entries()  # Idempotent and synchronous.

    result = await client.create_order(**_order(side=side))

    assert client._entries_blocked is True
    assert result["not_submitted"] is True
    assert result["error"]
    assert client.rate_limiter.write_total_tokens_spent == 0
    client.client.create_order_v2.assert_not_awaited()


@pytest.mark.asyncio
async def test_entry_block_still_allows_explicit_sell(client):
    client.block_new_entries()

    result = await client.create_order(**_order(action="sell"))

    assert result == {"order_id": "accepted"}
    client.client.create_order_v2.assert_awaited_once()


@pytest.mark.asyncio
async def test_buy_blocked_while_waiting_for_rate_limit_is_definitively_unsent(client):
    waiting, release = asyncio.Event(), asyncio.Event()

    async def wait_for_tokens(**kwargs):
        waiting.set()
        await release.wait()

    client.rate_limiter.acquire_write = AsyncMock(side_effect=wait_for_tokens)
    task = asyncio.create_task(client.create_order(**_order()))
    await asyncio.wait_for(waiting.wait(), 1)
    client.block_new_entries()
    release.set()
    result = await asyncio.wait_for(task, 1)

    assert result["not_submitted"] is True
    client.client.create_order_v2.assert_not_awaited()
    client.rate_limiter.acquire_write.assert_awaited_once()


@pytest.mark.asyncio
async def test_blocked_retry_after_token_failure_is_still_definitively_unsent(client):
    attempts = 0

    async def acquire(**kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            client.block_new_entries()
            raise RuntimeError("token acquisition failed before HTTP")

    client.rate_limiter.acquire_write = acquire
    result = await client.create_order(**_order())

    assert result["not_submitted"] is True
    assert attempts == 1
    client.client.create_order_v2.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("shutdown", ["entries", "close"])
async def test_blocked_retry_after_http_attempt_raises_outside_backoff(client, shutdown):
    async def uncertain_send(**kwargs):
        if shutdown == "close":
            await client.close()
        else:
            client.block_new_entries()
        raise TimeoutError("response lost after request started")

    client.client.create_order_v2.side_effect = uncertain_send
    with pytest.raises(SubmissionUncertain, match="entry"):
        await client.create_order(**_order())

    client.client.create_order_v2.assert_awaited_once()
    assert client.rate_limiter.write_total_tokens_spent == 10


@pytest.mark.asyncio
async def test_block_does_not_cancel_already_started_http(client):
    started, release = asyncio.Event(), asyncio.Event()

    async def in_flight(**kwargs):
        started.set()
        await release.wait()
        return _response()

    client.client.create_order_v2.side_effect = in_flight
    task = asyncio.create_task(client.create_order(**_order()))
    await asyncio.wait_for(started.wait(), 1)
    client.block_new_entries()
    assert not task.done()
    release.set()

    assert await asyncio.wait_for(task, 1) == {"order_id": "accepted"}
    client.client.create_order_v2.assert_awaited_once()


@pytest.mark.asyncio
async def test_queue_rejects_buy_after_block_but_retains_sell(client):
    client.block_new_entries()
    sell = _order("exit", action="sell")

    result = await client.queue_order(_order())
    assert result["not_submitted"] is True
    assert await client.queue_order(sell) is None
    assert client.order_queue == [sell]


@pytest.mark.asyncio
async def test_queue_rechecks_gate_after_waiting_for_queue_lock(client):
    await client.order_queue_lock.acquire()
    task = asyncio.create_task(client.queue_order(_order()))
    await asyncio.sleep(0)
    client.block_new_entries()
    client.order_queue_lock.release()

    result = await asyncio.wait_for(task, 1)
    assert result["not_submitted"] is True
    assert client.order_queue == []


@pytest.mark.asyncio
async def test_discard_queued_entries_returns_original_requests_and_preserves_exits(client):
    buy1, sell, buy2 = _order("buy1"), _order("sell", action="sell"), _order("buy2")
    for order in (buy1, sell, buy2):
        await client.queue_order(order)
    client.block_new_entries()

    removed = await client.discard_queued_entries()

    assert removed == [buy1, buy2]
    assert removed[0] is buy1 and removed[1] is buy2
    assert client.order_queue == [sell]
    assert await client.discard_queued_entries() == []
    client.client.create_order_v2.assert_not_awaited()


@pytest.mark.asyncio
async def test_flush_rechecks_buy_gate_for_batch_already_copied_out_of_queue(client):
    started, release = asyncio.Event(), asyncio.Event()

    async def submit(**kwargs):
        if kwargs["client_order_id"] == "first":
            started.set()
            await release.wait()
        return _response(kwargs["client_order_id"])

    client.client.create_order_v2.side_effect = submit
    for order in (_order("first"), _order("second"), _order("exit", action="sell")):
        await client.queue_order(order)
    task = asyncio.create_task(client.flush_order_queue())
    await asyncio.wait_for(started.wait(), 1)
    assert client.order_queue == []
    client.block_new_entries()
    assert await client.discard_queued_entries() == []
    release.set()
    results = await asyncio.wait_for(task, 1)

    assert results[0]["order_id"] == "first"
    assert results[1]["not_submitted"] is True
    assert results[1]["_request_client_order_id"] == "second"
    assert results[2]["order_id"] == "exit"
    assert [call.kwargs["client_order_id"] for call in client.client.create_order_v2.await_args_list] == ["first", "exit"]


@pytest.mark.asyncio
async def test_close_discards_all_queued_orders_without_flushing(client, caplog):
    await client.queue_order(_order())
    await client.queue_order(_order("exit", action="sell"))
    client.flush_order_queue = AsyncMock()

    await client.close()

    assert client._entries_blocked and client._closing
    assert not client.connected
    assert client.order_queue == []
    assert "Discarding 2 queued orders" in caplog.text
    client.flush_order_queue.assert_not_awaited()
    client.client.create_order_v2.assert_not_awaited()
    client.stream_ws.close.assert_awaited_once()
    for action in ("buy", "sell"):
        assert (await client.queue_order(_order(action=action)))["not_submitted"] is True
        assert (await client.create_order(**_order(action=action)))["not_submitted"] is True
    client.client.create_order_v2.assert_not_awaited()


@pytest.mark.asyncio
async def test_close_does_not_cancel_in_flight_http_or_send_next_copied_order(client):
    started, release = asyncio.Event(), asyncio.Event()

    async def in_flight(**kwargs):
        started.set()
        await release.wait()
        return _response()

    client.client.create_order_v2.side_effect = in_flight
    await client.queue_order(_order("first"))
    await client.queue_order(_order("exit", action="sell"))
    task = asyncio.create_task(client.flush_order_queue())
    await asyncio.wait_for(started.wait(), 1)
    await client.close()
    assert not task.done()
    release.set()
    results = await asyncio.wait_for(task, 1)

    assert results[0]["order_id"] == "accepted"
    assert results[1]["not_submitted"] is True
    client.client.create_order_v2.assert_awaited_once()
