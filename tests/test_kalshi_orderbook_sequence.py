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

from src.kalshi.websocket import DISPATCH_QUEUE_SIZE, KalshiOrderbookManager, KalshiWebSocket
from tests.factories import make_kalshi_client, make_kalshi_websocket


def _snapshot(seq=10, ticker="TEST-MARKET"):
    return {
        "type": "orderbook_snapshot",
        "seq": seq,
        "msg": {
            "market_ticker": ticker,
            "yes_dollars_fp": [["0.5000", "10.00"]],
            "no_dollars_fp": [["0.6000", "8.00"]],
        },
    }


def _delta(seq, price="0.5000", delta="5.00", side="yes", ticker="TEST-MARKET"):
    return {
        "type": "orderbook_delta",
        "seq": seq,
        "msg": {
            "market_ticker": ticker,
            "price_dollars": price,
            "delta_fp": delta,
            "side": side,
        },
    }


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

    async def close(self):
        pass


@pytest.mark.asyncio
async def test_websocket_snapshot_resync_uses_get_snapshot_action():
    websocket = make_kalshi_websocket()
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
    websocket = make_kalshi_websocket()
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
async def test_subscription_batches_wait_for_dispatch_headroom_after_ack():
    stream = make_kalshi_websocket()
    socket = stream.websocket = _FakeWebSocket()
    tickers = [f"MARKET-{i:03}" for i in range(101)]
    stream.dispatch_stats.note_received(DISPATCH_QUEUE_SIZE - 1)
    await stream.subscribe_orderbook(tickers)
    assert socket.sent == []

    stream.dispatch_stats.note_received(0)
    await stream.subscriptions.check_deadlines()
    assert socket.sent[0]["params"]["market_tickers"] == tickers[:100]

    stream.dispatch_stats.note_received(DISPATCH_QUEUE_SIZE - 1)
    await stream.subscriptions.acknowledge({
        "id": socket.sent[0]["id"],
        "type": "subscribed",
        "msg": {"channel": "orderbook_delta", "sid": 42},
    })
    assert len(socket.sent) == 1

    await stream.subscribe_orders()
    assert socket.sent[1]["params"]["channels"] == ["user_orders"]
    await stream.subscriptions.check_deadlines()
    assert len(socket.sent) == 2
    stream.dispatch_stats.note_received(0)
    await stream.subscriptions.check_deadlines()
    assert socket.sent[2]["params"] == {
        "sids": [42], "market_tickers": tickers[100:], "action": "add_markets",
    }


@pytest.mark.asyncio
async def test_subscribe_orders_uses_documented_user_orders_channel():
    websocket = make_kalshi_websocket()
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
async def test_unsolicited_inventory_cannot_confirm_subscriptions():
    websocket = make_kalshi_websocket()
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

    assert websocket.channel_sids == {}


@pytest.mark.asyncio
async def test_close_closes_websocket():
    websocket = make_kalshi_websocket()
    websocket.websocket = _FakeWebSocket()
    websocket.running = True

    await websocket.close()

    assert websocket.websocket is None


@pytest.mark.asyncio
async def test_listen_error_is_raised():
    websocket = make_kalshi_websocket()
    websocket.websocket = _FailingWebSocket()
    websocket.last_heartbeat = 0
    websocket.heartbeat_interval = 30

    from websockets.exceptions import WebSocketException

    with pytest.raises(WebSocketException):
        await websocket.listen()


class _Clock:
    def __init__(self):
        self.now = 1000.0
        self.wall = 1.7e9

    def monotonic(self):
        return self.now

    def time(self):
        return self.wall


def _manager_with_clock():
    manager = KalshiOrderbookManager()
    manager.set_resync_callback(lambda ticker: None)
    clock = _Clock()
    manager.clock = clock
    return manager, clock


def test_quiet_book_stays_fresh_while_the_feed_flows():
    manager, clock = _manager_with_clock()
    manager.update_orderbook(_snapshot(seq=1, ticker="QUIET"))
    manager.update_orderbook(_snapshot(seq=1, ticker="BUSY"))

    clock.now += 10
    manager.update_orderbook(_delta(seq=2, ticker="BUSY"))
    clock.now += 0.5

    assert manager.get_age_seconds("QUIET") == pytest.approx(0.5)
    assert manager.get_quiet_seconds("QUIET") == pytest.approx(10.5)
    assert not manager.is_stale("QUIET", max_age_seconds=2.0)


def test_quiet_book_goes_stale_when_the_whole_feed_is_silent():
    manager, clock = _manager_with_clock()
    manager.update_orderbook(_snapshot(seq=1, ticker="QUIET"))

    clock.now += 3

    assert manager.get_age_seconds("QUIET") == pytest.approx(3)
    assert manager.is_stale("QUIET", max_age_seconds=2.0)


def test_books_from_a_lost_connection_age_out_and_ignore_deltas():
    manager, clock = _manager_with_clock()
    manager.update_orderbook(_snapshot(seq=1, ticker="A"))
    clock.now += 1
    manager.update_orderbook(_snapshot(seq=1, ticker="B"))

    manager.mark_stream_down()
    clock.now += 5
    # The new connection's deltas flow but must not confirm or change "A".
    manager.update_orderbook(_delta(seq=1, ticker="A", price="0.5000", delta="7.00"))

    assert manager.is_ready("A")  # last-known levels remain for forced exits
    assert not manager.has_current_snapshot("A")
    assert manager.get_depth("A", "yes", 50) == 10
    assert manager.get_age_seconds("A") == pytest.approx(5)
    assert manager.is_stale("A", max_age_seconds=2.0)

    manager.update_orderbook(_snapshot(seq=4, ticker="A"))
    assert manager.has_current_snapshot("A")
    assert manager.get_age_seconds("A") == pytest.approx(0)
    manager.update_orderbook(_delta(seq=5, ticker="A", price="0.5000", delta="7.00"))
    assert manager.get_depth("A", "yes", 50) == 17


@pytest.mark.asyncio
async def test_listen_exit_notifies_disconnect_listeners():
    websocket = make_kalshi_websocket()
    websocket.websocket = _FailingWebSocket()
    notified = []
    websocket.disconnect_callbacks = [lambda: notified.append(True)]

    from websockets.exceptions import WebSocketException

    with pytest.raises(WebSocketException):
        await websocket.listen()

    assert notified == [True]
    assert websocket.websocket is None and not websocket.running


@pytest.mark.asyncio
async def test_disconnect_discards_buffered_books_but_delivers_private_events_in_order():
    class ClosedAfterBurst:
        close_code = 1011

        async def __aiter__(self):
            for message_type in ("orderbook_snapshot", "trade", "user_order", "fill"):
                yield json.dumps({"type": message_type, "msg": {"market_ticker": "A"}})

        async def close(self):
            pass

    websocket = make_kalshi_websocket()
    websocket.websocket = ClosedAfterBurst()
    websocket.running = True
    handled = []
    websocket.on_disconnect(lambda: handled.append("disconnect"))
    for callbacks in (websocket.orderbook_callbacks, websocket.trade_callbacks,
                      websocket.order_callbacks, websocket.fill_callbacks):
        callbacks.append(lambda event: handled.append(event["type"]))

    await websocket.listen()

    assert handled == ["disconnect", "user_order", "fill"]
    assert websocket.websocket is None and not websocket.running
    assert websocket.errors.active()[0]["where"] == "websocket_stream"


@pytest.mark.asyncio
async def test_cancelled_listener_closes_its_retired_socket():
    entered = asyncio.Event()

    class WaitingSocket(_FakeWebSocket):
        def __aiter__(self):
            return self

        async def __anext__(self):
            entered.set()
            await asyncio.Future()

    websocket = make_kalshi_websocket()
    socket = WaitingSocket()
    websocket.websocket = socket
    listener = asyncio.create_task(websocket.listen())
    await entered.wait()
    listener.cancel()

    with pytest.raises(asyncio.CancelledError):
        await listener

    assert socket.closed and websocket.websocket is None


def _on(sid, message):
    return {**message, "sid": sid}


@pytest.mark.asyncio
@pytest.mark.parametrize("wire_gap", [False, True])
async def test_book_overload_keeps_reading_and_resyncs_without_losing_private_events(monkeypatch, wire_gap):
    monkeypatch.setattr("src.kalshi.websocket.DISPATCH_QUEUE_SIZE", 3)
    dispatcher_entered = asyncio.Event()
    release_dispatcher = asyncio.Event()
    reader_reached_pong = asyncio.Event()
    snapshot_requested = asyncio.Event()
    private_dispatched = asyncio.Event()
    recovered_delta = asyncio.Event()

    class BurstSocket(_FakeWebSocket):
        def __init__(self):
            super().__init__()
            self.messages = asyncio.Queue()

        def __aiter__(self):
            return self

        async def __anext__(self):
            message = await self.messages.get()
            if message["type"] == "pong":
                reader_reached_pong.set()
            return json.dumps(message)

        async def send(self, message):
            await super().send(message)
            params = self.sent[-1].get("params", {})
            if params.get("action") == "get_snapshot" and "A" in params["market_tickers"]:
                snapshot_requested.set()

    client = make_kalshi_client()
    stream, books = client.stream_ws, client.orderbook_manager
    socket = stream.websocket = BurstSocket()
    stream.channel_sids["orderbook_delta"] = 42
    stream.desired_tickers.update({"A", "B"})
    books.update_orderbook(_on(42, _snapshot(1, "A")))
    books.update_orderbook(_on(42, _snapshot(2, "B")))

    async def block_dispatch(_):
        dispatcher_entered.set()
        await release_dispatcher.wait()

    seen = []
    stream.on_trade(block_dispatch)
    stream.on_order_update(lambda msg: seen.append(msg["type"]))

    def fill(msg):
        seen.append(msg["type"])
        private_dispatched.set()

    stream.on_fill(fill)
    stream.on_orderbook_update(lambda msg: recovered_delta.set() if msg["seq"] == 53 else None)
    client.stream_ws_task = asyncio.create_task(stream.listen())
    try:
        async with asyncio.timeout(5):
            socket.messages.put_nowait({"type": "trade"})
            await dispatcher_entered.wait()
            socket.messages.put_nowait(_on(42, _delta(3, ticker="A")))
            socket.messages.put_nowait(_on(42, _delta(4, ticker="B")))
            socket.messages.put_nowait({"type": "trade"})
            for seq in range(5, 51):
                if not wire_gap or seq != 25:
                    socket.messages.put_nowait(_on(42, _delta(seq, ticker="A")))
            socket.messages.put_nowait(_on(42, {"type": "ok", "seq": 51}))
            for kind in ("user_order", "fill", "pong"):
                socket.messages.put_nowait({"type": kind, "msg": {}})

            await reader_reached_pong.wait()
            assert seen == []
            assert not socket.closed
            assert not books.has_current_snapshot("A")
            assert not snapshot_requested.is_set()
            assert stream.dispatch_stats.dropped_market_messages > 40

            release_dispatcher.set()
            await private_dispatched.wait()
            assert seen == ["user_order", "fill"]
            assert books.book_version("A") == 1
            assert books.book_version("B") == 2
            assert books.has_current_snapshot("B") is not wire_gap
            assert books.sequence_gap_count == int(wire_gap)
            assert books.last_seq["sid:42"] == 51
            await snapshot_requested.wait()

            socket.messages.put_nowait(_on(42, _snapshot(52, "A")))
            socket.messages.put_nowait(_on(42, _delta(53, ticker="A")))
            await recovered_delta.wait()
            assert books.has_current_snapshot("A")
            assert books.book_version("A") == 3
    finally:
        release_dispatcher.set()
        await client.close()


def test_interleaved_markets_on_one_subscription_are_not_gaps():
    """Kalshi's seq is shared by every market on a subscription (sid)."""
    manager = KalshiOrderbookManager()
    resyncs = []
    manager.set_resync_callback(resyncs.append)

    manager.update_orderbook(_on(7, _snapshot(seq=1, ticker="A")))
    manager.update_orderbook(_on(7, _snapshot(seq=2, ticker="B")))
    manager.update_orderbook(_on(7, _delta(seq=3, ticker="A", delta="1.00")))
    manager.update_orderbook(_on(7, _delta(seq=4, ticker="B", delta="2.00")))
    manager.update_orderbook(_on(7, _delta(seq=5, ticker="A", delta="3.00")))

    assert resyncs == []
    assert manager.sequence_gap_count == 0
    assert manager.get_depth("A", "yes", 50) == 14
    assert manager.get_depth("B", "yes", 50) == 12
    assert manager.get_stats("A")["last_seq"] == 5
    assert manager.sid_for("B") == 7


def test_deltas_for_unready_books_still_advance_the_subscription_sequence():
    manager = KalshiOrderbookManager()
    resyncs = []
    manager.set_resync_callback(resyncs.append)

    manager.update_orderbook(_on(7, _snapshot(seq=1, ticker="A")))
    manager.update_orderbook(_on(7, _delta(seq=2, ticker="NOT-YET")))
    manager.update_orderbook(_on(7, _delta(seq=3, ticker="A")))

    assert resyncs == []
    assert manager.is_ready("A")


def test_gap_on_subscription_resyncs_every_ready_book_on_it_only():
    manager = KalshiOrderbookManager()
    resyncs = []
    manager.set_resync_callback(resyncs.append)

    manager.update_orderbook(_on(7, _snapshot(seq=1, ticker="A")))
    manager.update_orderbook(_on(7, _snapshot(seq=2, ticker="B")))
    manager.update_orderbook(_on(8, _snapshot(seq=1, ticker="OTHER-SUB")))
    manager.update_orderbook(_on(7, _delta(seq=4, ticker="A", delta="9.00")))

    assert sorted(resyncs) == ["A", "B"]
    assert manager.sequence_gap_count == 1
    assert not manager.is_ready("A") and not manager.is_ready("B")
    assert manager.is_ready("OTHER-SUB")

    # The stream continues from the gap; resent snapshots restore the books.
    manager.update_orderbook(_on(7, _snapshot(seq=5, ticker="A")))
    manager.update_orderbook(_on(7, _snapshot(seq=6, ticker="B")))
    manager.update_orderbook(_on(7, _delta(seq=7, ticker="B")))
    assert manager.is_ready("A") and manager.is_ready("B")
    assert manager.sequence_gap_count == 1


def test_snapshot_after_gap_is_kept_but_other_books_resync():
    manager = KalshiOrderbookManager()
    resyncs = []
    manager.set_resync_callback(resyncs.append)

    manager.update_orderbook(_on(7, _snapshot(seq=1, ticker="A")))
    manager.update_orderbook(_on(7, _snapshot(seq=3, ticker="B")))

    assert resyncs == ["A"]
    assert manager.is_ready("B")
    assert not manager.is_ready("A")


def test_reconnect_forgets_subscription_sequences():
    manager = KalshiOrderbookManager()
    resyncs = []
    manager.set_resync_callback(resyncs.append)

    manager.update_orderbook(_on(7, _snapshot(seq=50, ticker="A")))
    manager.mark_stream_down()
    manager.update_orderbook(_on(7, _snapshot(seq=1, ticker="A")))
    manager.update_orderbook(_on(7, _delta(seq=2, ticker="A")))

    assert resyncs == []
    assert manager.is_ready("A")


@pytest.mark.asyncio
async def test_resync_requests_are_batched_per_subscription():
    from src.kalshi.async_client import KalshiAsyncClient

    sent = []

    class _Stream:
        async def request_orderbook_snapshot(self, tickers, sid=None):
            sent.append((sid, tickers))

    client = make_kalshi_client()
    client.stream_ws = _Stream()
    client.orderbook_manager = KalshiOrderbookManager()
    client.orderbook_manager.set_resync_callback(client._request_orderbook_resync)
    for seq, ticker in enumerate(["A", "B", "C"], start=1):
        client.orderbook_manager.update_orderbook(_on(7, _snapshot(seq=seq, ticker=ticker)))
    client.orderbook_manager.update_orderbook(_on(9, _snapshot(seq=1, ticker="Z")))

    client.orderbook_manager.update_orderbook(_on(7, _delta(seq=10, ticker="A")))
    client.orderbook_manager.update_orderbook(_on(9, _delta(seq=5, ticker="Z")))
    for _ in range(3):
        await asyncio.sleep(0)

    assert sorted(sent) == [(7, ["A", "B", "C"]), (9, ["Z"])]


@pytest.mark.asyncio
async def test_snapshot_resync_targets_the_markets_subscription():
    websocket = make_kalshi_websocket()
    websocket.websocket = _FakeWebSocket()
    websocket.channel_sids = {"orderbook_delta": 42}
    websocket.request_id = 0

    await websocket.request_orderbook_snapshot(["A", "B"], sid=7)

    assert websocket.websocket.sent[0]["params"]["sids"] == [7]


def test_subscription_acknowledgements_advance_the_sequence():
    """update_subscription replies take a seq on the orderbook sid."""
    manager = KalshiOrderbookManager()
    resyncs = []
    manager.set_resync_callback(resyncs.append)

    manager.update_orderbook(_on(2, _snapshot(seq=109, ticker="A")))
    manager.note_sequence_ack({"type": "ok", "sid": 2, "seq": 110, "msg": {}})
    manager.update_orderbook(_on(2, _delta(seq=111, ticker="A")))

    assert resyncs == []
    assert manager.is_ready("A")

    # A missing acknowledgement is still a gap.
    manager.note_sequence_ack({"type": "ok", "sid": 2, "seq": 113, "msg": {}})
    assert resyncs == ["A"]
    manager.note_sequence_ack({"type": "ok", "sid": "bad", "seq": 1})


@pytest.mark.asyncio
async def test_websocket_forwards_sequenced_acknowledgements_only():
    websocket = make_kalshi_websocket()
    websocket.channel_sids = {}
    acks = []
    websocket.sequence_ack_callbacks = [acks.append, lambda data: 1 / 0]

    await websocket._handle_message({"id": 5, "type": "ok", "sid": 2, "seq": 110, "msg": {}})
    await websocket._handle_message({"id": 6, "type": "ok", "msg": {}})
    # A refused update_subscription can carry a seq on its subscription too.
    await websocket._handle_message({"id": 7, "type": "error", "sid": 2, "seq": 111,
                                     "msg": {"code": 27, "msg": "Too many requests"}})
    await websocket._handle_message({"id": 8, "type": "error", "msg": {"code": 5, "msg": "Unknown command"}})

    assert [ack["seq"] for ack in acks] == [110, 111]


@pytest.mark.asyncio
async def test_a_refused_command_does_not_look_like_a_sequence_gap():
    manager = KalshiOrderbookManager()
    resyncs = []
    manager.set_resync_callback(resyncs.append)
    websocket = make_kalshi_websocket()
    websocket.channel_sids = {}
    websocket.sequence_ack_callbacks = [manager.note_sequence_ack]

    manager.update_orderbook(_on(2, _snapshot(seq=109, ticker="A")))
    await websocket._handle_message({"id": 9, "type": "error", "sid": 2, "seq": 110,
                                     "msg": {"code": 26, "msg": "Subscription market limit exceeded"}})
    manager.update_orderbook(_on(2, _delta(seq=111, ticker="A")))

    assert resyncs == [] and manager.is_ready("A")
