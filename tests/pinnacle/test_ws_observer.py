import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from websockets.exceptions import ConnectionClosedOK
from websockets.frames import Close

from main import Config, LatencyBot
from src.pinnacle.sse import PinnoddsSSEClient
from src.pinnacle.ws_observer import PAIR_WINDOW_NS, PinnoddsWSObserver


def record(price, version):
    return {
        "id": 42, "liveMode": "live_delay", "version": 1,
        "markets": [{
            "key": "s;0;m", "version": version, "status": "open",
            "prices": [{"designation": "home", "price": price}],
        }],
    }


def frame(price, version, channel="ld"):
    return {
        "type": "live", "op": "upd", "sport_id": 1,
        "topic": f"matchups/reg/sp/29/live/{channel}", "rec": record(price, version),
        "ts": 10, "recv_ts": 9,
    }


@pytest.mark.parametrize(("sse_first", "lead"), [(False, 20), (True, -20)])
def test_pairs_exact_transition_in_either_order(sse_first, lead):
    pair = Mock()
    observer = PinnoddsWSObserver("key", [1], pair)
    observer._connected = True
    observer._handle_frame({
        "type": "snapshot", "stream": "live", "events": [record(-130, 20)],
    }, 1.0, 1_000_000_000)
    first, second = 1_100_000_000, 1_120_000_000
    if sse_first:
        observer.observe_sse(("42", "home", 1.769, 1.667), 1.1, first, 5)
    observer._handle_frame(frame(-150, 25), 1.12 if sse_first else 1.1, second if sse_first else first)
    if not sse_first:
        observer.observe_sse(("42", "home", 1.769, 1.667), 1.12, second, 5)
    result = pair.call_args.args[0]
    assert result["websocket_lead_ms"] == lead
    assert result["websocket"]["market_version"] == 25
    assert result["websocket"]["provider_received_ms"] == 9
    observer._handle_frame(frame(-150, 25), 1.13, 1_130_000_000)
    observer.observe_sse(("42", "home", 1.769, 1.667), 1.14, 1_140_000_000, 5)
    pair.assert_called_once()


def test_ignores_other_channels_stale_versions_and_expired_moves():
    pair = Mock()
    observer = PinnoddsWSObserver("key", [1], pair)
    observer._connected = True
    observer._handle_frame(frame(120, 15), 1, 100)
    observer._handle_frame(frame(100, 25, channel="pre"), 1, 200)
    observer._handle_frame(frame(100, 25, channel="dz"), 1, 300)
    observer._handle_frame(frame(100, 13), 1, 400)
    observer.observe_sse(("42", "home", 2.2, 2.0), 1, 500, 10)
    pair.assert_not_called()
    observer._handle_frame(frame(100, 26), 4, PAIR_WINDOW_NS + 501)
    pair.assert_not_called()
    observer.observe_sse(("42", "home", 2.2, 2.0), 4, PAIR_WINDOW_NS + 502, 11)
    pair.assert_called_once()


@pytest.mark.asyncio
async def test_sse_tap_runs_before_processing_batch_and_ignores_backfill():
    feed = PinnoddsSSEClient()
    observe = Mock()
    feed.raw_drop_observer = observe

    async def process(*args):
        assert observe.call_count == 2

    feed._process_item = AsyncMock(side_effect=process)
    drop = {"id": 42, "sect": "Moneyline", "outcome": "Home", "from_price": 2.2, "to_price": 2.0}
    await feed._process_sse_data(json.dumps([
        drop, {**drop, "id": 43}, {**drop, "period": 1}, {**drop, "pinnodds_backfill": True},
        {**drop, "is_live": False},
    ]))
    assert observe.call_args_list[0].args[0] == ("42", "home", 2.2, 2.0)
    assert observe.call_args_list[0].args[1:3] == observe.call_args_list[1].args[1:3]
    assert feed._process_item.await_count == 5


@pytest.mark.asyncio
async def test_subscribes_answers_heartbeat_and_stops_on_eviction(monkeypatch):
    close = Close(1001, "evicted by newer connection")
    socket = AsyncMock()
    socket.recv.side_effect = ['{"type":"ping"}', ConnectionClosedOK(close, close, True)]
    connection = AsyncMock()
    connection.__aenter__.return_value = socket
    connect = Mock(return_value=connection)
    monkeypatch.setattr("src.pinnacle.ws_observer.connect", connect)
    observer = PinnoddsWSObserver("key", [1, 2], Mock())
    await observer.run()

    assert [json.loads(call.args[0]) for call in socket.send.await_args_list] == [
        {"type": "subscribe", "streams": ["live"], "sport_ids": [1, 2], "live_only": True},
        {"type": "pong"},
    ]
    connect.assert_called_once()
    assert not observer._connected
    assert observer.state == "stopped"
    assert observer.reason == "Another consumer took the WebSocket slot."


def test_bot_observer_defaults_to_no_socket_and_uses_existing_history(monkeypatch):
    monkeypatch.setattr(Config, "PINNODDS_WS_OBSERVER_ENABLED", False)
    bot = LatencyBot.__new__(LatencyBot)
    bot._start_pinnodds_ws_observer(["soccer"])
    bot._ticker_pinnacle_event = {"MATCHED": "42", "OTHER": "99"}
    bot.latency_tracker = SimpleNamespace(book_at=Mock(
        side_effect=lambda ticker, side, receipt: (
            {"bid": 40, "ask": 41} if receipt["monotonic_ns"] == 10 else None
        ),
    ))
    bot.event_recorder = SimpleNamespace(capture_nowait=Mock())
    pair = {"event_id": "42", "websocket": {"monotonic_ns": 10}, "sse": {"monotonic_ns": 20}}
    bot._capture_pinnodds_ws_pair(pair)
    assert pair["websocket"]["kalshi_quotes"] == {
        "MATCHED:yes": {"bid": 40, "ask": 41}, "MATCHED:no": {"bid": 40, "ask": 41},
    }
    assert pair["sse"]["kalshi_quotes"] == {"MATCHED:yes": None, "MATCHED:no": None}
    bot.event_recorder.capture_nowait.assert_called_once_with(
        "pinnodds_ws_pair", source="pinnodds_ws_observer", payload=pair,
    )
