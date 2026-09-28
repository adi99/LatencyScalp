import importlib.util
import importlib.machinery
import asyncio
import json
import sys
import types

import pytest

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
    sys.modules["kalshi_python_async"] = kalshi_sdk
    sys.modules["kalshi_python_async.models"] = kalshi_models

from src.kalshi.websocket import KalshiOrderbookManager, KalshiWebSocket
from src.matching.individual_sports import series_matches_sport


def _snapshot(seq=10, ticker="TEST-MARKET", sid=None):
    return {
        "type": "orderbook_snapshot",
        "seq": seq,
        "msg": {
            "market_ticker": ticker,
            "yes_dollars_fp": [["0.5000", "10.00"]],
            "no_dollars_fp": [["0.6000", "8.00"]],
        },
    } | ({"sid": sid} if sid is not None else {})


def _delta(seq, price="0.5000", delta="5.00", side="yes", ticker="TEST-MARKET", sid=None):
    return {
        "type": "orderbook_delta",
        "seq": seq,
        "msg": {
            "market_ticker": ticker,
            "price_dollars": price,
            "delta_fp": delta,
            "side": side,
        },
    } | ({"sid": sid} if sid is not None else {})


def test_orderbook_sequence_is_scoped_to_subscription_not_market():
    manager = KalshiOrderbookManager()

    manager.update_orderbook(_snapshot(seq=10, ticker="MARKET-A", sid=2))
    manager.update_orderbook(_snapshot(seq=11, ticker="MARKET-B", sid=2))
    manager.update_orderbook(_delta(seq=12, ticker="MARKET-A", sid=2))
    manager.update_orderbook(_delta(seq=13, ticker="MARKET-B", sid=2))

    assert manager.sequence_gap_count == 0
    assert manager.is_ready("MARKET-A")
    assert manager.is_ready("MARKET-B")
    assert manager.get_stats("MARKET-A")["last_seq"] == 13
    assert manager.get_stats("MARKET-B")["last_seq"] == 13


def test_plain_league_filter_does_not_expand_to_college_family():
    assert series_matches_sport("NFL", "KXNFLSPREAD")
    assert not series_matches_sport("NFL", "KXNCAAFGAME")
    assert series_matches_sport("KXNFL", "KXNCAAFGAME")


def test_orderbook_delta_requires_next_sequence():
    manager = KalshiOrderbookManager()
    resync_requests = []
    manager.set_resync_callback(resync_requests.append)

    manager.update_orderbook(_snapshot(seq=10))
    manager.update_orderbook(_delta(seq=11, price="0.5000", delta="5.00"))

    assert manager.is_ready("TEST-MARKET")
    assert manager.get_depth("TEST-MARKET", "yes", 50) == 15
    assert manager.get_stats("TEST-MARKET")["last_seq"] == 11

    manager.update_orderbook(_delta(seq=13, price="0.5100", delta="7.00"))

    assert resync_requests == ["TEST-MARKET"]
    assert not manager.is_ready("TEST-MARKET")
    assert manager.is_stale("TEST-MARKET")
    assert manager.get_orderbook_snapshot("TEST-MARKET") is None
    assert manager.get_depth("TEST-MARKET", "yes", 51) == 0
    assert manager.get_stats("TEST-MARKET")["sequence_gap_count"] == 1


def test_orderbook_snapshot_after_gap_restores_readiness_and_sequence():
    manager = KalshiOrderbookManager()
    manager.set_resync_callback(lambda ticker: None)

    manager.update_orderbook(_snapshot(seq=20))
    manager.update_orderbook(_delta(seq=22))
    assert not manager.is_ready("TEST-MARKET")

    manager.update_orderbook(_snapshot(seq=30))

    assert manager.is_ready("TEST-MARKET")
    assert not manager.is_stale("TEST-MARKET")
    assert manager.get_stats("TEST-MARKET")["last_seq"] == 30
    assert manager.get_depth("TEST-MARKET", "yes", 50) == 10


def test_no_side_orderbook_prices_are_normalized_from_yes_price_scale():
    manager = KalshiOrderbookManager()

    manager.update_orderbook(_snapshot(seq=10))
    manager.update_orderbook(_delta(seq=11, price="0.5500", delta="3.00", side="no"))

    assert manager.get_depth("TEST-MARKET", "no", 40) == 8
    assert manager.get_depth("TEST-MARKET", "no", 45) == 3
    assert manager.get_best_bid("TEST-MARKET", "no") == 45
    assert manager.get_best_ask("TEST-MARKET", "yes") == 55


def test_delta_without_snapshot_does_not_initialize_book():
    manager = KalshiOrderbookManager()

    manager.update_orderbook(_delta(seq=1))

    assert not manager.is_ready("TEST-MARKET")
    assert manager.get_orderbook_snapshot("TEST-MARKET") is None


class _FakeWebSocket:
    def __init__(self):
        self.sent = []
        self.closed = False

    async def send(self, message):
        self.sent.append(json.loads(message))

    async def close(self):
        self.closed = True


class _FailingWebSocket:
    def __aiter__(self):
        return self

    async def __anext__(self):
        from websockets.exceptions import WebSocketException

        raise WebSocketException("socket dropped")


@pytest.mark.asyncio
async def test_websocket_snapshot_resync_uses_get_snapshot_action():
    websocket = object.__new__(KalshiWebSocket)
    websocket.websocket = _FakeWebSocket()
    websocket.channel_sids = {"orderbook_delta": 42}
    websocket.request_id = 1000

    await websocket.request_orderbook_snapshot(["TEST-MARKET"])

    assert websocket.websocket.sent == [
        {
            "id": 1001,
            "cmd": "update_subscription",
            "params": {
                "sids": [42],
                "market_tickers": ["TEST-MARKET"],
                "action": "get_snapshot",
            },
        }
    ]


@pytest.mark.asyncio
async def test_subscribe_orderbook_opts_into_documented_yes_price_scale():
    websocket = object.__new__(KalshiWebSocket)
    websocket.websocket = _FakeWebSocket()
    websocket.channel_sids = {}
    websocket.request_id = 1000
    websocket.subscribed_tickers = set()

    await websocket.subscribe_orderbook(["TEST-MARKET"])

    assert websocket.websocket.sent == [
        {
            "id": 1001,
            "cmd": "subscribe",
            "params": {
                "channels": ["orderbook_delta"],
                "market_tickers": ["TEST-MARKET"],
                "use_yes_price": True,
            },
        }
    ]


@pytest.mark.asyncio
async def test_subscribe_orders_uses_documented_user_orders_channel():
    websocket = object.__new__(KalshiWebSocket)
    websocket.websocket = _FakeWebSocket()
    websocket.request_id = 1000

    await websocket.subscribe_orders()

    assert websocket.websocket.sent == [
        {
            "id": 1001,
            "cmd": "subscribe",
            "params": {"channels": ["user_orders"]},
        }
    ]


@pytest.mark.asyncio
async def test_ok_response_records_subscription_sid_list():
    websocket = object.__new__(KalshiWebSocket)
    websocket.channel_sids = {}

    await websocket._handle_message(
        {
            "id": 3,
            "type": "ok",
            "msg": [
                {"channel": "orderbook_delta", "sid": 1},
                {"channel": "ticker", "sid": 2},
                {"channel": "fill", "sid": 3},
            ],
        }
    )

    assert websocket.channel_sids == {
        "orderbook_delta": 1,
        "ticker": 2,
        "fill": 3,
    }


@pytest.mark.asyncio
async def test_close_closes_websocket():
    websocket = object.__new__(KalshiWebSocket)
    websocket.websocket = _FakeWebSocket()
    websocket.running = True

    await websocket.close()

    assert websocket.websocket is None


@pytest.mark.asyncio
async def test_listen_error_is_raised():
    websocket = object.__new__(KalshiWebSocket)
    websocket.websocket = _FailingWebSocket()
    websocket.last_heartbeat = 0
    websocket.heartbeat_interval = 30

    from websockets.exceptions import WebSocketException

    with pytest.raises(WebSocketException):
        await websocket.listen()
