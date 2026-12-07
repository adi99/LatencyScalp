"""Kalshi async client: auth, discovery, rate limits, shutdown."""
import asyncio
import base64
import json
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, call, Mock

import pytest
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ed25519, padding, rsa

import src.kalshi.async_client as async_client_module
from src.kalshi import async_client as client_module
from src.kalshi.async_client import (
    STREAM_RECONNECT_BASE_SECONDS,
    STREAM_RECONNECT_MAX_SECONDS,
    KalshiAsyncClient,
)
from src.kalshi.auth import KalshiAuth, is_supported_private_key
from src.kalshi.rest_policy import SubmissionUncertain
from src.strategy.executor import TradeExecutor
from src.utils.cache import MarketMetadataCache
from src.utils.retry import RateLimiter, exponential_backoff
from src.utils.timestamps import parse_timestamp
from tests.factories import make_kalshi_client, make_kalshi_websocket
from tests.kalshi.async_client_helpers import _order, _response, client


def _key_file(tmp_path, key, name):
    path = tmp_path / name
    path.write_bytes(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                       serialization.NoEncryption()))
    return str(path)


def _verify(key, headers, method, path):
    message = (headers["KALSHI-ACCESS-TIMESTAMP"] + method + path).encode()
    signature = base64.b64decode(headers["KALSHI-ACCESS-SIGNATURE"])
    if isinstance(key, ed25519.Ed25519PrivateKey):
        key.public_key().verify(signature, message)
    else:
        key.public_key().verify(signature, message, padding.PSS(
            mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH), hashes.SHA256())


class FlakyStream:
    """A stream whose listener drops at once and whose first connects fail."""

    def __init__(self, failures):
        self.failures = failures
        self.subscribed_tickers = {"A"}
        self.connects = 0
        self.listens = 0
        self.resubscribed = []
        self.websocket = None

    async def listen(self):
        self.listens += 1
        raise ConnectionError("dropped")

    async def connect(self):
        self.connects += 1
        if self.connects <= self.failures:
            raise ConnectionError("refused")

    async def subscribe_orderbook(self, tickers):
        self.resubscribed.append(sorted(tickers))

    async def close(self):
        self.websocket = None


def _client(stream):
    client = make_kalshi_client()
    client.stream_ws = stream
    client.connected = True
    client._closing = False
    client._orders_subscribed = client._fills_subscribed = False
    client._market_lifecycle_subscribed = False
    client.connection_lock = asyncio.Lock()
    client.stream_ws_task = None
    return client


class TestKalshiAuthAndReconnect:
    """Kalshi signing (RSA and Ed25519) and streaming WebSocket reconnects.

https://docs.kalshi.com/getting_started/quick_start_websockets"""

    @pytest.mark.asyncio
    async def test_dispatch_yields_during_a_backlog_without_reordering_messages(self, monkeypatch):
        websocket = make_kalshi_websocket()
        seen = []

        async def handle(message):
            seen.append(message["seq"])

        monkeypatch.setattr(websocket, "_handle_message", handle)
        queue = asyncio.Queue()
        from src.kalshi.websocket import _DispatchFrame

        for seq in range(100):
            queue.put_nowait(_DispatchFrame(0, {"seq": seq}))
        queue.put_nowait(None)

        dispatcher = asyncio.create_task(websocket._dispatch_loop(queue, {}, websocket.websocket))
        await asyncio.sleep(0)
        after_first_turn = len(seen)
        await dispatcher

        assert 0 < after_first_turn < 100
        assert seen == list(range(100))

    @pytest.mark.parametrize("capture_orderbooks", [True, False])
    def test_orderbook_recording_is_independent_of_stream_callbacks(self, capture_orderbooks):
        recorder = Mock()
        client = make_kalshi_client(event_recorder=recorder, capture_orderbooks=capture_orderbooks)
        callback = Mock()
        client.on_orderbook_update(callback)
        update = {"type": "orderbook_delta", "seq": 2, "msg": {"market_ticker": "TEST"}}
        client._handle_orderbook_update(update)
        callback.assert_called_once_with(update)
        if capture_orderbooks:
            assert recorder.capture_nowait.call_args.kwargs["event_type"] == "kalshi_orderbook_delta"
        else:
            recorder.capture_nowait.assert_not_called()

        client._handle_order_update({"msg": {"order_id": "test-order"}})
        assert recorder.capture_nowait.call_args.kwargs["event_type"] == "kalshi_order_update"

    @pytest.fixture(scope="module")
    def rsa_key(self):
        return rsa.generate_private_key(public_exponent=65537, key_size=2048)

    @pytest.fixture(scope="module")
    def ed_key(self):
        return ed25519.Ed25519PrivateKey.generate()

    @pytest.mark.parametrize("which", ["rsa", "ed25519"])
    def test_both_key_types_sign_timestamp_method_and_path_without_query(self, tmp_path, rsa_key, ed_key, which):
        key = rsa_key if which == "rsa" else ed_key
        auth = KalshiAuth("key-id", _key_file(tmp_path, key, f"{which}.pem"))
        assert auth.is_ed25519 is (which == "ed25519")

        headers = auth.get_headers("GET", "/trade-api/ws/v2?x=1")
        assert headers["KALSHI-ACCESS-KEY"] == "key-id" and len(headers["KALSHI-ACCESS-TIMESTAMP"]) == 13
        _verify(key, headers, "GET", "/trade-api/ws/v2")

        # The SDK hook: a full URL is signed by its path, like the SDK's own signer.
        sdk = auth.create_auth_headers("post", "https://external-api.kalshi.com/trade-api/v2/portfolio/orders")
        assert "Content-Type" not in sdk
        _verify(key, sdk, "POST", "/trade-api/v2/portfolio/orders")

    def test_other_and_small_keys_are_refused(self, tmp_path):
        from cryptography.hazmat.primitives.asymmetric import ec
        with pytest.raises(ValueError, match="RSA or Ed25519"):
            KalshiAuth("key-id", _key_file(tmp_path, ec.generate_private_key(ec.SECP256R1()), "ec.pem"))
        assert not is_supported_private_key(rsa.generate_private_key(public_exponent=65537, key_size=1024))

    @pytest.mark.parametrize("which", ["rsa", "ed25519"])
    def test_the_rest_sdk_signs_with_either_key(self, tmp_path, rsa_key, ed_key, which):
        key = rsa_key if which == "rsa" else ed_key
        client = KalshiAsyncClient("https://external-api.demo.kalshi.co/trade-api/v2", "key-id",
                                   _key_file(tmp_path, key, f"{which}.pem"), auto_refresh_rate_limits=False)
        # The SDK refuses Ed25519 keys, so the bot's signer is installed in its place.
        assert isinstance(client.client.kalshi_auth, KalshiAuth) is (which == "ed25519")
        headers = client.client.kalshi_auth.create_auth_headers("GET", "/trade-api/v2/portfolio/balance")
        _verify(key, headers, "GET", "/trade-api/v2/portfolio/balance")

    @pytest.mark.asyncio
    async def test_stream_reconnects_back_off_exponentially_and_reset_after_success(self, monkeypatch):
        stream = FlakyStream(failures=6)
        client = _client(stream)
        delays = []

        async def sleep(seconds):
            delays.append(seconds)
            if stream.connects > stream.failures:  # reconnected once: stop after its next drop
                client.connected = False

        monkeypatch.setattr(client_module.asyncio, "sleep", sleep)
        await client._stream_ws_loop()

        assert delays[:7] == [2, 4, 8, 16, 30, 30, 30]  # doubling, capped
        assert delays[7] == STREAM_RECONNECT_BASE_SECONDS  # reset by the successful reconnect
        assert max(delays) == STREAM_RECONNECT_MAX_SECONDS
        assert stream.resubscribed == [["A"]]  # subscriptions replayed on reconnect
        assert stream.listens == 2  # Never listen on a failed connection attempt.

    @pytest.mark.asyncio
    async def test_heartbeat_does_not_restart_an_active_reconnect_worker(self, monkeypatch):
        client = _client(FlakyStream(failures=1))
        client.stream_ws_task = Mock()
        client.stream_ws_task.done.return_value = False
        client.last_activity = float("-inf")
        client._reconnect = AsyncMock()

        async def sleep(_seconds):
            client.connected = False

        monkeypatch.setattr(client_module.asyncio, "sleep", sleep)
        await client._heartbeat_loop()

        client._reconnect.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_reconnect_never_gives_up_after_its_quick_attempts(self, monkeypatch):
        stream = FlakyStream(failures=10)
        client = _client(stream)
        started = []

        async def sleep(_seconds):
            pass

        monkeypatch.setattr(client_module.asyncio, "sleep", sleep)
        monkeypatch.setattr(client_module.asyncio, "create_task", lambda coroutine: started.append(coroutine) or coroutine)
        client._stream_ws_loop = lambda: "stream-loop"
        await client._reconnect()

        assert stream.connects == 3
        # Handed to the stream loop, which keeps retrying with backoff.
        assert client.connected is True and started == ["stream-loop"]
        assert stream.subscribed_tickers == {"A"}

    @pytest.mark.asyncio
    async def test_reconnect_stays_down_while_closing(self, monkeypatch):
        stream = FlakyStream(failures=10)
        client = _client(stream)

        async def sleep(_seconds):
            client._closing = True  # shutdown began during the attempts

        monkeypatch.setattr(client_module.asyncio, "sleep", sleep)
        await client._reconnect()
        assert client.connected is False and client.stream_ws_task is None


class SDKModel:
    """SDK-like model whose public serialization API is to_dict()."""

    def __init__(self, payload):
        self.payload = payload

    def to_dict(self):
        return self.payload


class BrokenSDKModel:
    def to_dict(self):
        raise ValueError("Cannot serialize response")


class TestKalshiDiscoveryPositions:
    """Offline regression tests for SDK market discovery and portfolio reads."""

    @pytest.fixture
    def client(self):
        # Bypass construction: no credentials, HTTP session, or WebSocket exists.
        wrapper = make_kalshi_client()
        wrapper.client = SimpleNamespace(get_markets=AsyncMock(), get_positions=AsyncMock())
        wrapper.market_cache = MarketMetadataCache()
        wrapper.rate_limiter = SimpleNamespace(acquire_read=AsyncMock())
        wrapper.api_error_callbacks = []
        return wrapper

    @pytest.mark.asyncio
    @pytest.mark.parametrize("series_field", [{}, {"series_ticker": None}, {"series_ticker": ""}])
    async def test_markets_without_series_survive_and_populate_series_cache(self, client, series_field):
        raw = {"ticker": "SERIES-EVENT-YES", "event_ticker": "SERIES-EVENT", **series_field}
        client.client.get_markets.return_value = SDKModel({"markets": [SDKModel(raw)], "cursor": ""})

        result = await client.get_markets(series_ticker="SERIES", limit=25)

        expected = {**raw, "series_ticker": "SERIES"}
        assert result == {"markets": [expected]}
        assert raw == {"ticker": "SERIES-EVENT-YES", "event_ticker": "SERIES-EVENT", **series_field}
        assert await client.market_cache.get_markets_by_series("SERIES") == [expected]
        assert await client.market_cache.get_market(raw["ticker"]) == expected
        assert await client.get_markets(series_ticker="SERIES", limit=25) == result
        client.client.get_markets.assert_awaited_once_with(
            limit=25, status="open", series_ticker="SERIES", cursor=None,
        )

    @pytest.mark.asyncio
    async def test_market_discovery_relies_on_server_filter_and_preserves_cursor(self, client):
        rows = [
            {"ticker": "A", "event_ticker": "SERIES-EVENT"},
            {"ticker": "B", "series_ticker": "SERVER-METADATA"},
        ]
        client.client.get_markets.return_value = SDKModel({"markets": rows, "cursor": "next-page"})

        result = await client.get_markets(series_ticker="SERIES", cursor="previous-page", use_cache=False)

        assert result == {
            "markets": [{**rows[0], "series_ticker": "SERIES"}, rows[1]],
            "cursor": "next-page",
        }
        client.client.get_markets.assert_awaited_once_with(
            limit=1000, status="open", series_ticker="SERIES", cursor="previous-page",
        )

    @pytest.mark.asyncio
    async def test_unfiltered_markets_do_not_invent_series_metadata(self, client):
        market = {"ticker": "A", "event_ticker": "EVENT"}
        client.client.get_markets.return_value = SDKModel({"markets": [market]})

        assert await client.get_markets() == {"markets": [market]}
        assert await client.market_cache.get_market("A") == market
        assert client.market_cache.series_index == {}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("ticker", [None, "TARGET", "ABSENT"])
    async def test_positions_fetch_all_sdk_pages_before_filtering(self, client, ticker):
        rows = [
            {"ticker": "OTHER", "position_fp": "3.00"},
            {"ticker": "TARGET", "position_fp": "-2.50", "market_exposure_dollars": "1.234567"},
            {"ticker": "TARGET", "position_fp": "0.00", "resting_orders_count": 1},
        ]
        client.client.get_positions.side_effect = [
            SDKModel({"market_positions": [SDKModel(rows[0])], "event_positions": [], "cursor": "page-2"}),
            SDKModel({"market_positions": [], "event_positions": [], "cursor": "page-3"}),
            SDKModel({"market_positions": [SDKModel(rows[1])], "cursor": "page-4"}),
            SDKModel({"market_positions": [SDKModel(rows[2])], "cursor": ""}),
        ]

        result = await client.get_positions(ticker=ticker)

        assert result == {"positions": [row for row in rows if ticker is None or row["ticker"] == ticker]}
        assert client.client.get_positions.await_args_list == [
            call(cursor=None, subaccount=0), call(cursor="page-2", subaccount=0),
            call(cursor="page-3", subaccount=0), call(cursor="page-4", subaccount=0),
        ]
        assert client.rate_limiter.acquire_read.await_args_list == [
            call(endpoint="get_positions", method="GET", path="/portfolio/positions"),
        ] * 4

    @pytest.mark.asyncio
    @pytest.mark.parametrize("cursor", [None, ""])
    async def test_explicit_empty_current_positions_are_authoritative(self, client, cursor):
        client.client.get_positions.return_value = SDKModel({
            "market_positions": [], "positions": [{"ticker": "OLD", "position": 1}], "cursor": cursor,
        })

        assert await client.get_positions() == {"positions": []}
        client.client.get_positions.assert_awaited_once_with(cursor=None, subaccount=0)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("page", [
        None, [], "invalid", {}, {"event_positions": []},
        {"market_positions": None}, {"market_positions": {}}, {"market_positions": "invalid"},
        {"positions": None}, {"positions": {}},
        {"market_positions": None, "positions": []},
        {"market_positions": [], "cursor": 0}, {"market_positions": [], "cursor": False},
        {"market_positions": [], "cursor": []}, {"market_positions": [], "cursor": {}},
        SDKModel(None), SDKModel([]), BrokenSDKModel(),
    ])
    async def test_malformed_page_never_returns_empty_or_partial_positions(self, client, page):
        client.client.get_positions.side_effect = [
            {"market_positions": [{"ticker": "TARGET", "position_fp": "1.00"}], "cursor": "next"},
            page,
        ]

        with pytest.raises(RuntimeError, match="Malformed positions response"):
            await client.get_positions(ticker="TARGET")
        assert client.client.get_positions.await_count == 2

    @pytest.mark.asyncio
    @pytest.mark.parametrize("row", [
        None, [], "invalid", {}, SDKModel({}), SDKModel([]), BrokenSDKModel(),
        {"position_fp": "1.00"}, {"ticker": 123, "position": 1},
        {"ticker": " ", "position": 1}, {"ticker": "OTHER"},
        {"ticker": "OTHER", "position_fp": None}, {"ticker": "OTHER", "position_fp": "garbage"},
        {"ticker": "OTHER", "position_fp": "NaN"}, {"ticker": "OTHER", "position_fp": "Infinity"},
        {"ticker": "OTHER", "position": float("nan")}, {"ticker": "OTHER", "position": False},
        {"ticker": "OTHER", "position": []}, {"ticker": "OTHER", "position": {}},
    ])
    async def test_malformed_row_is_not_silently_discarded_even_when_filtered_out(self, client, row):
        client.client.get_positions.return_value = SDKModel({
            "market_positions": [{"ticker": "TARGET", "position_fp": "1.00"}, row],
        })

        with pytest.raises(RuntimeError, match="Malformed positions response: row 1"):
            await client.get_positions(ticker="TARGET")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("cursors", [["same", "same"], ["a", "b", "a"]])
    async def test_repeated_cursor_fails_closed_instead_of_looping(self, client, cursors):
        client.client.get_positions.side_effect = [
            SDKModel({"market_positions": [], "cursor": cursor}) for cursor in cursors
        ]

        with pytest.raises(RuntimeError, match="repeated cursor"):
            await client.get_positions()
        assert client.client.get_positions.await_count == len(cursors)

    @pytest.mark.asyncio
    async def test_later_page_transport_failure_propagates_without_partial_result(self, client, monkeypatch):
        async def no_retry(operation, **kwargs):
            return await operation()

        monkeypatch.setattr(client, "_execute_with_rate_limit", no_retry)
        client.client.get_positions.side_effect = [
            {"market_positions": [{"ticker": "TARGET", "position_fp": "1.00"}], "cursor": "next"},
            OSError("offline transport failure"),
        ]

        with pytest.raises(OSError, match="offline transport failure"):
            await client.get_positions()
        assert client.client.get_positions.await_args_list == [
            call(cursor=None, subaccount=0), call(cursor="next", subaccount=0),
        ]


class TestPortfolioPagination:
    @pytest.mark.asyncio
    async def test_cancel_all_requests_resting_orders_and_cancels_every_page(self, client):
        client.client.get_orders = AsyncMock(side_effect=[
            SDKModel({"orders": [SDKModel({"order_id": "one"})], "cursor": "more"}),
            SDKModel({"orders": [{"order_id": "two"}], "cursor": ""}),
        ])
        client.cancel_order = AsyncMock(side_effect=[RuntimeError("already closed"), None])

        assert await client.cancel_all_resting_orders() == {
            "cancelled": ["two"], "failed": [{"order_id": "one", "error": "already closed"}],
        }
        filters = dict(ticker=None, status="resting", limit=1000, subaccount=0)
        assert client.client.get_orders.await_args_list == [
            call(cursor=None, **filters), call(cursor="more", **filters),
        ]
        assert client.cancel_order.await_args_list == [call("one"), call("two")]
        assert set(client.orders_by_id) == {"one", "two"}

    @pytest.mark.asyncio
    async def test_fills_use_limit_per_page_and_keep_order_filter(self, client):
        client.client.get_fills = AsyncMock(side_effect=[
            SDKModel({"fills": [{"fill_id": "one"}], "cursor": "second"}),
            SDKModel({"fills": [], "cursor": "third"}),
            SDKModel({"fills": [SDKModel({"fill_id": "two"})], "cursor": ""}),
        ])

        assert await client.get_fills("TEST", order_id="order", limit=1) == {
            "fills": [{"fill_id": "one"}, {"fill_id": "two"}],
        }
        filters = dict(ticker="TEST", order_id="order", limit=1, subaccount=0)
        assert client.client.get_fills.await_args_list == [
            call(cursor=None, **filters), call(cursor="second", **filters),
            call(cursor="third", **filters),
        ]

    @pytest.mark.asyncio
    async def test_orders_reject_a_repeated_cursor_without_caching_partial_state(self, client):
        client.client.get_orders = AsyncMock(side_effect=[
            {"orders": [{"order_id": "one"}], "cursor": "repeat"},
            {"orders": [{"order_id": "two"}], "cursor": "repeat"},
        ])

        with pytest.raises(RuntimeError, match="repeated cursor"):
            await client.get_orders(status="resting")

        assert client.orders_by_id == {}


class TestExchangeApiControls:
    @pytest.mark.asyncio
    async def test_websocket_subscribes_to_market_lifecycle_channel(self):
        websocket = make_kalshi_websocket()
        websocket.websocket = SimpleNamespace(send=AsyncMock())
        websocket.request_id = 1000

        await websocket.subscribe_market_lifecycle()

        message = json.loads(websocket.websocket.send.await_args.args[0])
        assert message["cmd"] == "subscribe"
        assert message["params"] == {"channels": ["market_lifecycle_v2"]}

    @pytest.mark.asyncio
    async def test_exchange_control_rest_methods_use_rate_limited_paths(self):
        client = make_kalshi_client()
        client.exchange_api = SimpleNamespace(
            get_exchange_status=AsyncMock(return_value=SimpleNamespace(
                to_dict=lambda: {"exchange_active": True, "trading_active": True}
            )),
            get_exchange_schedule=AsyncMock(return_value=SimpleNamespace(
                to_dict=lambda: {"maintenance_windows": []}
            )),
        )

        async def execute(operation, **_kwargs):
            return await operation()

        client._execute_with_rate_limit = AsyncMock(side_effect=execute)
        assert (await client.get_exchange_status())["trading_active"] is True
        assert await client.get_exchange_schedule() == {"maintenance_windows": []}
        assert client._execute_with_rate_limit.await_args_list[0].kwargs["path"] == "/exchange/status"
        assert client._execute_with_rate_limit.await_args_list[1].kwargs["path"] == "/exchange/schedule"

    def test_market_lifecycle_callbacks_are_separate_from_tickers(self):
        client = make_kalshi_client()
        callback = Mock()
        client.market_callbacks = [callback]
        client._handle_market_update({"type": "ticker", "msg": {}})
        callback.assert_not_called()
        event = {"type": "market_lifecycle_v2", "msg": {"event_type": "settled"}}
        client._handle_market_update(event)
        callback.assert_called_once_with(event)

    def test_lifecycle_events_for_unrelated_markets_are_dropped_first(self):
        """The lifecycle channel covers every Kalshi market; hourly settlements flood it."""
        client = make_kalshi_client()
        callback = Mock()
        client.market_callbacks = [callback]
        client.remember_market_shard = Mock()
        client.market_update_filter = lambda ticker: ticker == "KXEPLGAME-26DEC07ARSCHE-ARS"
        unrelated = {"type": "market_lifecycle_v2",
                     "msg": {"event_type": "settled", "market_ticker": "KXBTCD-26DEC0710-T35099.99"}}
        followed = {"type": "market_lifecycle_v2",
                    "msg": {"event_type": "deactivated", "market_ticker": "KXEPLGAME-26DEC07ARSCHE-ARS"}}
        client._handle_market_update(unrelated)
        callback.assert_not_called()
        client.remember_market_shard.assert_not_called()
        assert client.market_updates_ignored == 1
        client._handle_market_update(followed)
        callback.assert_called_once_with(followed)

    @pytest.mark.asyncio
    async def test_client_market_lifecycle_subscription_requires_connection(self):
        client = make_kalshi_client()
        client.stream_ws = SimpleNamespace(websocket=None, subscribe_market_lifecycle=AsyncMock())
        with pytest.raises(RuntimeError, match="not connected"):
            await client.subscribe_market_lifecycle()
        client.stream_ws.websocket = object()
        await client.subscribe_market_lifecycle()
        assert client._market_lifecycle_subscribed is True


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
            from kalshi_python_async.exceptions import ApiException
            raise ApiException(status=429, reason="too many requests")
        return self.response


class TestRateLimiter:
    def test_endpoint_token_costs_are_per_endpoint_and_per_item(self):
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

    def test_account_limits_and_endpoint_costs_can_be_refreshed(self):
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
    async def test_acquire_spends_tokens_not_request_counts(self):
        limiter = RateLimiter(read_limit=200, write_limit=100, read_capacity=200, write_capacity=100)

        await limiter.acquire_write("create_order_v2", priority=True)
        await limiter.acquire_write("cancel_order_v2", priority=True)
        await limiter.acquire_read("get_order", method="GET", path="/portfolio/orders/{order_id}")

        stats = limiter.get_stats()
        assert stats["write_total_tokens_spent"] == 12
        assert stats["read_total_tokens_spent"] == 2

    @pytest.fixture
    def fast_retry(self, monkeypatch):
        async def _fast_backoff(func, *args, **kwargs):
            kwargs["initial_delay"] = 0
            kwargs["max_delay"] = 0
            return await exponential_backoff(func, *args, **kwargs)

        monkeypatch.setattr(async_client_module, "exponential_backoff", _fast_backoff)

    @pytest.mark.asyncio
    async def test_retried_read_reacquires_tokens(self, fast_retry):
        client = make_kalshi_client()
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
    async def test_retried_write_reacquires_tokens(self, fast_retry):
        client = make_kalshi_client()
        client.restore_order_route({'order_id': 'order-1', 'ticker': 'TEST', 'exchange_index': 0})
        client.rate_limiter = RateLimiter(read_limit=200, write_limit=100, read_capacity=200, write_capacity=100)
        client.api_error_callbacks = []
        cancel_order = _FailOnce(_Response({"order_id": "order-1"}))
        client.client = SimpleNamespace(cancel_order_v2=cancel_order)

        result = await client.cancel_order("order-1")

        assert result == {"order_id": "order-1"}
        assert cancel_order.calls == 2
        assert client.rate_limiter.get_stats()["write_total_tokens_spent"] == 4

    @pytest.mark.asyncio
    async def test_create_order_v2_allows_ioc_limit_orders(self, fast_retry):
        client = make_kalshi_client()
        client.remember_market_shard({'ticker': 'TEST', 'exchange_index': 0})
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

        assert captured["price"] == "0.5100"
        assert captured["time_in_force"] == "immediate_or_cancel"


models = pytest.importorskip("kalshi_python_async.models")


MOMENT = datetime(2026, 9, 30, 22, 0, tzinfo=timezone.utc)


def _client_returning(response):
    """A client whose SDK call returns ``response``, with everything else inert."""
    client = make_kalshi_client()
    client._update_activity = lambda: None

    async def execute(_call, **_kwargs):
        return response

    client._execute_with_rate_limit = execute
    client.client = type("Sdk", (), {"get_user_data_timestamp": staticmethod(lambda: None)})()
    return client


class TestSdkTimestamps:
    """Kalshi's SDK returns datetimes where its JSON carries ISO strings.

Each test here feeds a real SDK model object through code that used to assume
strings. See src/utils/timestamps.py."""

    class TestParseTimestamp:
        def test_strings_and_datetimes_are_read_alike(self):
            assert parse_timestamp("2026-09-30T22:00:00Z") == MOMENT
            assert parse_timestamp("2026-09-30T22:00:00+00:00") == MOMENT
            assert parse_timestamp(MOMENT) == MOMENT

        def test_offsets_are_normalised_to_utc(self):
            assert parse_timestamp("2026-09-30T18:00:00-04:00") == MOMENT
            assert parse_timestamp("2026-09-30T18:00:00-04:00").utcoffset().total_seconds() == 0

        def test_naive_values_are_read_as_utc(self):
            assert parse_timestamp("2026-09-30T22:00:00") == MOMENT
            assert parse_timestamp(datetime(2026, 9, 30, 22, 0)) == MOMENT

        def test_naive_local_times_keep_their_python_meaning_when_asked(self):
            naive = datetime(2026, 9, 30, 22, 0)
            assert parse_timestamp(naive, naive_is_local=True).timestamp() == naive.timestamp()
            assert parse_timestamp("2026-09-30T22:00:00", naive_is_local=True).timestamp() == naive.timestamp()
            # An aware value is unaffected by the flag.
            assert parse_timestamp("2026-09-30T22:00:00Z", naive_is_local=True) == MOMENT

        @pytest.mark.parametrize("value", ["", "not-a-time", None, 12345, 1.5, {}, []])
        def test_anything_else_raises_value_error(self, value):
            with pytest.raises(ValueError):
                parse_timestamp(value)

    class TestUserDataTimestamp:
        """This watermark gates live reconciliation; failing here blocks all entries."""

        @pytest.mark.asyncio
        async def test_sdk_datetime_is_returned_as_an_iso_string(self):
            response = models.GetUserDataTimestampResponse.from_dict({"as_of_time": "2026-09-30T22:00:00Z"})
            assert isinstance(response.as_of_time, datetime)  # the trap this guards against

            result = await _client_returning(response).get_user_data_timestamp()

            assert result == {"as_of_time": "2026-09-30T22:00:00+00:00"}
            # ...and the executor can turn what the client returns into an epoch time.
            assert TradeExecutor._parse_user_data_timestamp(result) == MOMENT.timestamp()

        @pytest.mark.asyncio
        async def test_a_string_payload_passes_through_unchanged(self):
            result = await _client_returning({"as_of_time": "2026-09-30T22:00:00Z"}).get_user_data_timestamp()
            assert result == {"as_of_time": "2026-09-30T22:00:00Z"}

        @pytest.mark.asyncio
        @pytest.mark.parametrize("payload", [{}, {"as_of_time": ""}, {"as_of_time": "  "}, {"as_of_time": None}, {"as_of_time": 5}])
        async def test_a_missing_or_blank_watermark_is_still_an_error(self, payload):
            with pytest.raises(RuntimeError, match="missing as_of_time"):
                await _client_returning(payload).get_user_data_timestamp()

    class TestUserEventTime:
        def test_a_datetime_event_time_is_read_when_there_is_no_epoch_field(self):
            assert TradeExecutor._event_timestamp_seconds({"created_time": MOMENT}) == MOMENT.timestamp()
            assert TradeExecutor._event_timestamp_seconds({"created_time": "2026-09-30T22:00:00Z"}) == MOMENT.timestamp()

        def test_an_epoch_field_still_takes_precedence(self):
            update = {"ts": 1_700_000_000, "created_time": MOMENT}
            assert TradeExecutor._event_timestamp_seconds(update) == 1_700_000_000

        def test_unusable_event_times_read_as_zero(self):
            assert TradeExecutor._event_timestamp_seconds({"created_time": "garbage"}) == 0.0
            assert TradeExecutor._event_timestamp_seconds({}) == 0.0

    class TestOwnLedgerTimes:
        """Times the bot wrote itself may be naive local; they must not shift by the UTC offset."""

        def test_a_naive_local_order_time_is_not_shifted(self):
            naive = datetime(2026, 9, 30, 22, 0)
            expected = naive.timestamp()
            assert TradeExecutor._order_timestamp_seconds({"created_at": naive}, fallback=-1.0) == expected
            assert TradeExecutor._order_timestamp_seconds({"created_time": naive.isoformat()}, fallback=-1.0) == expected
            assert TradeExecutor._event_timestamp_seconds({"created_time": naive}) == expected

    class TestOrderAndPositionTimes:
        def test_an_order_time_datetime_is_read_not_replaced_by_now(self):
            order = {"created_time": MOMENT}
            assert TradeExecutor._order_timestamp_seconds(order, fallback=-1.0) == MOMENT.timestamp()

        def test_an_order_time_from_a_real_sdk_order_is_read(self):
            order = models.Order.model_construct(created_time=MOMENT).to_dict()
            assert isinstance(order["created_time"], datetime)
            assert TradeExecutor._order_timestamp_seconds(order, fallback=-1.0) == MOMENT.timestamp()

        def test_strings_epochs_and_unusable_values_behave_as_before(self):
            read = TradeExecutor._order_timestamp_seconds
            assert read({"created_time": "2026-09-30T22:00:00Z"}, fallback=-1.0) == MOMENT.timestamp()
            assert read({"created_time": MOMENT.timestamp()}, fallback=-1.0) == MOMENT.timestamp()
            assert read({"created_time": MOMENT.timestamp() * 1000}, fallback=-1.0) == pytest.approx(MOMENT.timestamp())
            assert read({"created_time": "garbage"}, fallback=-1.0) == -1.0
            assert read({}, fallback=-1.0) == -1.0

        def test_a_restored_position_keeps_its_real_last_update_as_its_entry_time(self):
            position = models.MarketPosition.from_dict({
                "ticker": "KXMLBGAME-26SEP302200CHCSD-SD",
                "exchange_index": 0,
                "total_traded_dollars": "5.0000",
                "position_fp": "10.00",
                "market_exposure_dollars": "5.0000",
                "realized_pnl_dollars": "0.0000",
                "fees_paid_dollars": "0.0000",
                "last_updated_ts": "2026-09-30T22:00:00Z",
            }).to_dict()
            assert isinstance(position["last_updated_ts"], datetime)

            restored = TradeExecutor._extract_exchange_position(position)

            # Not the epoch, which would read as infinitely old and force an immediate exit.
            assert restored["entry_time"] == MOMENT


class TestClientShutdownSafety:
    """Offline client shutdown races; no credentials, connections, or live orders."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("recovers", [True, False])
    async def test_sdk_buy_waits_for_snapshot_retry_but_rest_cannot_rescue_stale_signal(self, client, recovers):
        # The pre-buy refresh retries a failed snapshot once. REST prices carry no
        # per-price publication time, so even a successful snapshot cannot make a
        # stale signal fresh: the stale entry is never submitted.
        import time
        from src.pinnacle.sse import PinnoddsSSEClient
        from tests.pinnacle.sse_helpers import event, response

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
    async def test_entry_validator_runs_after_token_wait(self, client):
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
    async def test_retry_revalidation_preserves_uncertain_first_attempt(self, client):
        client.order_submission_validator = AsyncMock(side_effect=[None, "entry_expired"])
        client.client.create_order_v2.side_effect = TimeoutError("response lost")
        with pytest.raises(SubmissionUncertain, match="entry"):
            await client.create_order(**_order())
        assert client.client.create_order_v2.await_count == 1
        assert client.order_submission_validator.await_count == 1

    @pytest.mark.asyncio
    async def test_close_releases_generated_sdk_session(self, client):
        await client.close()

        client.stream_ws.close.assert_awaited_once()
        client.client.close.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes", "no"])
    async def test_block_new_entries_rejects_buy_before_tokens_or_sdk(self, client, side):
        client.block_new_entries()
        client.block_new_entries()  # Idempotent and synchronous.

        result = await client.create_order(**_order(side=side))

        assert client._entries_blocked is True
        assert result["not_submitted"] is True
        assert result["error"]
        assert client.rate_limiter.write_total_tokens_spent == 0
        client.client.create_order_v2.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_entry_block_still_allows_explicit_sell(self, client):
        client.block_new_entries()

        result = await client.create_order(**_order(action="sell"))

        assert result == {"order_id": "accepted"}
        client.client.create_order_v2.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_buy_blocked_while_waiting_for_rate_limit_is_definitively_unsent(self, client):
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
    async def test_blocked_retry_after_token_failure_is_still_definitively_unsent(self, client):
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
    async def test_blocked_retry_after_http_attempt_raises_outside_backoff(self, client, shutdown):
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
    async def test_block_does_not_cancel_already_started_http(self, client):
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
    async def test_queue_rejects_buy_after_block_but_retains_sell(self, client):
        client.block_new_entries()
        sell = _order("exit", action="sell")

        result = await client.queue_order(_order())
        assert result["not_submitted"] is True
        assert await client.queue_order(sell) is None
        assert client.order_queue == [sell]

    @pytest.mark.asyncio
    async def test_queue_rechecks_gate_after_waiting_for_queue_lock(self, client):
        await client.order_queue_lock.acquire()
        task = asyncio.create_task(client.queue_order(_order()))
        await asyncio.sleep(0)
        client.block_new_entries()
        client.order_queue_lock.release()

        result = await asyncio.wait_for(task, 1)
        assert result["not_submitted"] is True
        assert client.order_queue == []

    @pytest.mark.asyncio
    async def test_discard_queued_entries_returns_original_requests_and_preserves_exits(self, client):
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
    async def test_flush_rechecks_buy_gate_for_batch_already_copied_out_of_queue(self, client):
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
    async def test_close_discards_all_queued_orders_without_flushing(self, client, caplog):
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
    async def test_close_does_not_cancel_in_flight_http_or_send_next_copied_order(self, client):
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
