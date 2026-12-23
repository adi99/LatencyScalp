"""Pinnodds SSE validation, ordering and market structure."""

from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
import asyncio
import json
import time

import pytest

from src.pinnacle.moneyline import SnapshotValidationError, full_match_moneyline
from src.pinnacle.sport_board import PinnoddsSportBoard
from src.pinnacle.sports import resolve_pinnodds_sports
from src.pinnacle.sse import PinnoddsSSEClient
from src.strategy.latency_tracker import alert_context
from tests.pinnacle.sse_helpers import response, drain, drop


@pytest.fixture
def ws_client():
    """Create an SSE client for testing."""
    return PinnoddsSSEClient(
        sse_url="https://test.example.com/odds-drop",
        api_key="test_key"
    )


class FakeSSEContent:
    def __init__(self, messages):
        self.messages = list(messages)

    def __aiter__(self):
        return self

    async def __anext__(self):
        if self.messages:
            return self.messages.pop(0)
        raise StopAsyncIteration


@pytest.mark.parametrize("source", [9400, float("nan"), float("inf"), 10010])
def test_old_or_invalid_source_alert_cannot_update_cache(ws_client, monkeypatch, source):
    monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: 10000)
    event = {"alerted": 10000, "id": 12345, "sport_id": 4, "home": "A", "away": "B",
             "starts": "2026-05-12T02:00:00Z", "periods": {"num_0": {"money_line": {"home": 2, "away": 2}}}}
    assert ws_client._adapt_to_pipeline_messages(event)
    assert ws_client._adapt_to_pipeline_messages({**event, "alerted": source,
                                                "periods": {"num_0": {"money_line": {"home": 1.5, "away": 3}}}}) == []
    cached = ws_client.get_latest_pipeline_event(12345, max_age_seconds=5)
    assert cached["moneyline"] == {"home": 100, "away": 100}
    assert ws_client.get_stats()["stale_source_updates"] == 1


def test_source_age_is_preserved_in_cached_event(ws_client, monkeypatch):
    monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: 10000)
    event = {"id": 12345, "sport_id": 4, "home": "A", "away": "B",
             "starts": "2026-05-12T02:00:00Z", "alerted": 9995,
             "age_s": 10, "periods": {"num_0": {"money_line": {"home": 2, "away": 2}}}}
    messages = ws_client._adapt_to_pipeline_messages(event)
    assert messages[0]["source_updated_at"] == 9990
    assert messages[0]["received_at"] == 10000
    assert ws_client.get_latest_pipeline_event(12345, max_age_seconds=5) is None
    assert ws_client.get_latest_pipeline_event(12345, max_age_seconds=15) is not None


class FakeSSEResponse:
    def __init__(self, lines):
        self.content = FakeSSEContent(lines)
        self.closed = False

    def close(self):
        self.closed = True


@pytest.mark.asyncio
async def test_stream_counts_distinguish_heartbeats_and_filtered_odds(ws_client):
    ws_client.running = True
    ws_client.response = FakeSSEResponse([
        b': keep-alive\n', b'data: {"type":"ping"}\n', b'\n',
    ])
    callback = Mock()
    ws_client.on_odds_update(callback)
    with pytest.raises(ConnectionError, match="stream ended"):
        await ws_client.listen()
    stats = ws_client.get_stats()
    assert stats['keepalive_comments'] == 1 and stats['control_messages'] == 1
    assert stats['raw_odds_items'] == 0 and stats['last_raw_odds_at'] is None

    await ws_client._process_sse_data('broken JSON')
    await ws_client._process_sse_data(json.dumps([drop(sect="Spread", nvp=None), drop(period=1, nvp=None), None]))
    callback.assert_not_called()
    stats = ws_client.get_stats()
    assert stats['raw_odds_items'] == 2 and stats['last_raw_odds_at'] is not None
    assert stats['malformed_payloads'] == 2
    assert stats['unsupported_markets'] == 1 and stats['unsupported_periods'] == 1
    assert stats['total_events'] == 0


class TestMessageValidation:
    """Test message validation logic."""
    
    def test_valid_event_message(self, ws_client):
        """Test validation of a valid event message."""
        message = {
            "id": 12345,
            "sport_id": 4,
            "home": "Lakers",
            "away": "Warriors",
            "starts": "2026-05-12T02:00:00Z",
            "period": 0,
            "moneyline": {
                "home": -145,
                "away": 125
            }
        }
        
        assert ws_client._validate_message(message) is True
    
    def test_valid_control_message(self, ws_client):
        """Test validation of control messages."""
        messages = [
            {"type": "welcome", "message": "Connected"},
            {"type": "ping"},
            {"type": "pong"},
            {"type": "subscribed", "channels": ["nba"]},
            {"type": "auth", "status": "ok"}
        ]
        
        for message in messages:
            assert ws_client._validate_message(message) is True
    
    def test_invalid_not_dict(self, ws_client):
        """Test rejection of non-dict messages."""
        invalid_messages = [
            "string message",
            123,
            ["list", "message"],
            None,
            True
        ]
        
        for message in invalid_messages:
            assert ws_client._validate_message(message) is False
    
    def test_missing_required_fields_are_left_to_normalizer(self, ws_client):
        """Provider schema validation belongs to the downstream normalizer."""
        # Missing 'id'
        message1 = {
            "sport_id": 4,
            "home": "Lakers",
            "away": "Warriors"
        }
        assert ws_client._validate_message(message1) is True
        
        # Missing 'sport_id'
        message2 = {
            "id": 12345,
            "home": "Lakers",
            "away": "Warriors"
        }
        assert ws_client._validate_message(message2) is True
    
    def test_invalid_field_types_are_left_to_normalizer(self, ws_client):
        """Transport accepts object messages even when event fields vary."""
        # Invalid id type
        message1 = {
            "id": None,
            "sport_id": 4,
            "home": "Lakers",
            "away": "Warriors"
        }
        assert ws_client._validate_message(message1) is True
        
        # Invalid sport_id type
        message2 = {
            "id": 12345,
            "sport_id": "four",
            "home": "Lakers",
            "away": "Warriors"
        }
        assert ws_client._validate_message(message2) is True
        
        # Invalid team name types
        message3 = {
            "id": 12345,
            "sport_id": 4,
            "home": 123,
            "away": "Warriors",
            "starts": "2026-05-12T02:00:00Z"
        }
        assert ws_client._validate_message(message3) is True
    
    def test_incomplete_event_message_is_left_to_normalizer(self, ws_client):
        """Transport should not drop provider variants before normalization."""
        # Has 'home' but not 'away'
        message1 = {
            "id": 12345,
            "sport_id": 4,
            "home": "Lakers",
            "starts": "2026-05-12T02:00:00Z"
        }
        assert ws_client._validate_message(message1) is True
        
        # Has teams but no 'starts'
        message2 = {
            "id": 12345,
            "sport_id": 4,
            "home": "Lakers",
            "away": "Warriors"
        }
        assert ws_client._validate_message(message2) is True
    
    def test_invalid_moneyline_structure_is_left_to_normalizer(self, ws_client):
        """Normalizer records odds-shape filtering metrics."""
        # Moneyline not a dict
        message1 = {
            "id": 12345,
            "sport_id": 4,
            "home": "Lakers",
            "away": "Warriors",
            "starts": "2026-05-12T02:00:00Z",
            "moneyline": "invalid"
        }
        assert ws_client._validate_message(message1) is True
        
        # Moneyline missing both home and away
        message2 = {
            "id": 12345,
            "sport_id": 4,
            "home": "Lakers",
            "away": "Warriors",
            "starts": "2026-05-12T02:00:00Z",
            "moneyline": {}
        }
        assert ws_client._validate_message(message2) is True
        
        # Invalid odds type
        message3 = {
            "id": 12345,
            "sport_id": 4,
            "home": "Lakers",
            "away": "Warriors",
            "starts": "2026-05-12T02:00:00Z",
            "moneyline": {
                "home": "minus145",
                "away": 125
            }
        }
        assert ws_client._validate_message(message3) is True
    
    def test_invalid_spreads_structure_is_left_to_normalizer(self, ws_client):
        """Non-moneyline provider fields should not be transport-fatal."""
        # Spreads not a list
        message1 = {
            "id": 12345,
            "sport_id": 4,
            "spreads": {"hdp": -3.5}
        }
        assert ws_client._validate_message(message1) is True
        
        # Spread item not a dict
        message2 = {
            "id": 12345,
            "sport_id": 4,
            "spreads": ["invalid"]
        }
        assert ws_client._validate_message(message2) is True
    
    def test_invalid_totals_structure_is_left_to_normalizer(self, ws_client):
        """Non-moneyline provider fields should not be transport-fatal."""
        # Totals not a list
        message1 = {
            "id": 12345,
            "sport_id": 4,
            "totals": {"points": 225.5}
        }
        assert ws_client._validate_message(message1) is True
        
        # Total item not a dict
        message2 = {
            "id": 12345,
            "sport_id": 4,
            "totals": ["invalid"]
        }
        assert ws_client._validate_message(message2) is True
    
    def test_valid_complex_message(self, ws_client):
        """Test validation of complex message with all fields."""
        message = {
            "id": 12345,
            "sport_id": 4,
            "home": "Los Angeles Lakers",
            "away": "Golden State Warriors",
            "starts": "2026-05-12T02:00:00Z",
            "period": 0,
            "liveStatus": 0,
            "moneyline": {
                "home": -145,
                "away": 125,
                "draw": 5000
            },
            "spreads": [
                {
                    "hdp": -3.5,
                    "home": -110,
                    "away": -110
                }
            ],
            "totals": [
                {
                    "points": 225.5,
                    "over": -110,
                    "under": -110
                }
            ]
        }
        
        assert ws_client._validate_message(message) is True
    
    def test_edge_cases(self, ws_client):
        """Test edge cases in validation."""
        # Empty dict reaches normalizer and is counted as missing fields.
        assert ws_client._validate_message({}) is True
        
        # String id (should be valid)
        message1 = {
            "id": "12345",
            "sport_id": 4
        }
        assert ws_client._validate_message(message1) is True
        
        # Float odds (should be valid)
        message2 = {
            "id": 12345,
            "sport_id": 4,
            "home": "Lakers",
            "away": "Warriors",
            "starts": "2026-05-12T02:00:00Z",
            "moneyline": {
                "home": -145.5,
                "away": 125.0
            }
        }
        assert ws_client._validate_message(message2) is True


@pytest.mark.asyncio
async def test_control_messages_are_not_dispatched_to_odds_callbacks(ws_client):
    calls = []

    async def callback(data):
        calls.append(data)

    ws_client.connected = True
    ws_client.running = True
    ws_client.on_odds_update(callback)

    await ws_client._process_sse_data('{"type": "connected", "id": "abc"}')

    assert calls == []
    assert ws_client.total_events_count == 0
    assert ws_client.last_message_at is not None
    assert ws_client.control_messages_count == 1


@pytest.mark.asyncio
async def test_sse_stream_end_preserves_running_for_reconnect(ws_client):
    ws_client.response = FakeSSEResponse([])
    ws_client.connected = True
    ws_client.running = True

    with pytest.raises(ConnectionError):
        await ws_client.listen()

    assert ws_client.running is True
    assert ws_client.connected is False
    assert ws_client.response is None


@pytest.mark.asyncio
async def test_stale_event_update_is_skipped_before_callback(ws_client):
    calls = []

    async def callback(data):
        calls.append(data)

    first = {"id": 12345, "moneyline": {"home": -110, "away": -110}}
    second = {"id": 12345, "moneyline": {"home": -120, "away": 100}}

    ws_client.last_message_at = 100.0
    event_key, old_sequence = ws_client._record_event_update(first)
    _, latest_sequence = ws_client._record_event_update(second)

    await ws_client._safe_callback(callback, first, event_key, old_sequence)
    await ws_client._safe_callback(callback, second, event_key, latest_sequence)

    assert calls == [second]
    assert ws_client.stale_events_skipped_count == 1
    assert ws_client.last_odds_message_at == 100.0


@pytest.mark.asyncio
async def test_close_cancels_callback_tasks_after_timeout(ws_client, monkeypatch):
    async def sleeping_task():
        await asyncio.sleep(60)

    task = asyncio.create_task(sleeping_task())
    ws_client.active_tasks.add(task)

    async def fake_wait_for(awaitable, timeout):
        awaitable.cancel()
        raise asyncio.TimeoutError

    monkeypatch.setattr(asyncio, "wait_for", fake_wait_for)

    await ws_client.close()

    assert task.cancelled()


def test_subscription_sports_resolve_default_names_to_pinnacle_ids():
    assert resolve_pinnodds_sports(["NFL", "NBA", "MLB", "NHL"]) == [5, 3, 6, 4]


def test_subscription_sports_resolve_series_codes_and_dedupe():
    assert resolve_pinnodds_sports(["KXNFL", "nfl", "5", 5]) == [5]


def test_subscription_sports_reject_unknown_alias():
    with pytest.raises(ValueError, match="Unknown Pinnodds sport"):
        resolve_pinnodds_sports(["BADSPORT"])


@pytest.mark.asyncio
async def test_subscribe_stores_numeric_pinnodds_sport_ids(ws_client):
    resolved = await ws_client.subscribe(["NFL", "NBA"])

    assert resolved == [5, 3]
    assert ws_client._subscribed_sport_ids == {5, 3}


def test_build_sse_url_uses_documented_endpoint_without_the_key(ws_client):
    # The key travels in the x-api-key header only, never in a URL.
    assert ws_client._build_sse_url() == "https://test.example.com/odds-drop"


def test_configured_url_parameters_are_kept():
    client = PinnoddsSSEClient(sse_url="https://test.example.com/odds-drop?min_drop=2&token=legacy",
                               api_key="test_key")
    assert client._build_sse_url() == "https://test.example.com/odds-drop?min_drop=2&token=legacy"


def test_headers_use_the_documented_api_key_header(ws_client):
    assert ws_client._headers() == {"Accept": "text/event-stream", "x-api-key": "test_key"}


@pytest.mark.asyncio
async def test_sse_drop_accumulates_moneyline_sides_before_dispatch(ws_client):
    calls = []

    async def callback(data):
        calls.append(data)

    await ws_client.subscribe(["NBA"])
    ws_client.on_odds_update(callback)

    await ws_client._process_sse_data(
        '[{"id": 1001, "sport_id": 3, "home": "Lakers", "away": "Warriors", '
        '"age_s": 0, "starts": 1777624200, "sect": "Moneyline", "outcome": "Home", "to_price": 1.91}]'
    )
    assert calls == []
    assert ws_client.incomplete_drop_count == 1

    await ws_client._process_sse_data(
        '[{"id": 1001, "sport_id": 3, "home": "Lakers", "away": "Warriors", '
        '"age_s": 0, "starts": 1777624200, "sect": "Moneyline", "outcome": "Away", "to_price": 2.05}]'
    )
    await asyncio.gather(*ws_client.active_tasks)

    assert len(calls) == 1
    assert calls[0]["id"] == "1001"
    assert calls[0]["sport_id"] == 3
    assert calls[0]["moneyline"] == {"home": -110, "away": 105}
    assert calls[0]["starts"].endswith("Z")


@pytest.mark.asyncio
async def test_documented_sse_drop_with_nvp_dispatches_single_two_way_alert(ws_client, monkeypatch):
    monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: 1777625196.0)
    calls = []

    async def callback(data):
        calls.append(data)

    await ws_client.subscribe(["NBA"])
    ws_client.on_odds_update(callback)

    ws_client._adapt_to_pipeline_messages({
        "event_id": 1629729400, "sport_id": 3,
        "home": "Sunshine Coast Phoenix", "away": "Cairns Dolphins", "age_s": 0, "starts": 1777624200,
        "periods": {"num_0": {"money_line": {"home": 2.86, "away": 1.54}}},
    })

    await ws_client._process_sse_data(
        '[{"home": "Sunshine Coast Phoenix", "away": "Cairns Dolphins", '
        '"league": "Australia - NBL1 Women", "from_price": 2.86, '
        '"to_price": 2.7, "outcome": "Home", "period": 0, '
        '"sect": "Moneyline", "id": 1629729400, "sport": "Basketball", '
        '"interval": 25, "alerted": 1777625196, "sport_id": 3, '
        '"nvp": 3.04, "age_s": 0, "starts": 1777624200, '
        '"dispatched_ms": 1777625196234, "flushed_ms": 1777625196201}]'
    )
    await asyncio.gather(*ws_client.active_tasks)

    assert len(calls) == 1
    assert calls[0]["id"] == "1629729400"
    assert calls[0]["sport_id"] == 3
    assert calls[0]["moneyline"] == {"home": 204, "away": -204}
    assert calls[0]["pinnodds_nvp_side"] == "home"
    # The millisecond stamps survive to the latency context.
    context = alert_context(calls[0])
    assert context["alert_flushed_at"] == pytest.approx(1777625196.201)
    assert context["alert_dispatched_at"] == pytest.approx(1777625196.234)


@pytest.mark.asyncio
async def test_sse_drop_rejects_incoherent_cached_moneyline_sides():
    client = PinnoddsSSEClient(
        sse_url="https://test.example.com/odds-drop",
        api_key="test_key",
        drop_book_coherence_seconds=1.0,
    )
    calls = []

    async def callback(data):
        calls.append(data)

    await client.subscribe(["NBA"])
    client.on_odds_update(callback)

    await client._process_sse_data(
        '[{"id": 3003, "sport_id": 3, "home": "Lakers", "away": "Warriors", '
        '"age_s": 0, "starts": "2026-05-20T01:00:00Z", "sect": "Moneyline", '
        '"outcome": "Home", "to_price": 1.91}]'
    )
    book = client._event_books["3003"]
    book["outcome_updated_at"]["home"] = time.time() - 5.0

    await client._process_sse_data(
        '[{"id": 3003, "sport_id": 3, "home": "Lakers", "away": "Warriors", '
        '"age_s": 0, "starts": "2026-05-20T01:00:00Z", "sect": "Moneyline", '
        '"outcome": "Away", "to_price": 2.05}]'
    )
    await asyncio.gather(*client.active_tasks)

    assert calls == []
    assert client.incomplete_drop_count == 2


def test_event_state_cleanup_removes_expired_per_event_maps():
    client = PinnoddsSSEClient(
        sse_url="https://test.example.com/odds-drop",
        api_key="test_key",
        event_state_ttl_seconds=10.0,
    )
    client._event_books["old"] = {"moneyline": {}, "outcome_updated_at": {}}
    client._latest_event_sequence["old"] = 1
    client._event_locks["old"] = asyncio.Lock()
    client._event_state_seen_at["old"] = 100.0
    client._event_books["fresh"] = {"moneyline": {}, "outcome_updated_at": {}}
    client._latest_event_sequence["fresh"] = 2
    client._event_locks["fresh"] = asyncio.Lock()
    client._event_state_seen_at["fresh"] = 120.0

    client._cleanup_event_state(now=111.0, force=True)

    assert "old" not in client._event_books
    assert "old" not in client._latest_event_sequence
    assert "old" not in client._event_locks
    assert "old" not in client._event_state_seen_at
    assert "fresh" in client._event_books


@pytest.mark.asyncio
async def test_soccer_drop_requires_draw_side(ws_client):
    calls = []

    async def callback(data):
        calls.append(data)

    await ws_client.subscribe(["SOCCER"])
    ws_client.on_odds_update(callback)

    for outcome, price in [("Home", 2.25), ("Away", 2.90)]:
        await ws_client._process_sse_data(
            f'[{{"id": 2002, "sport_id": 1, "home": "Arsenal", "away": "Chelsea", '
            f'"age_s": 0, "starts": "2026-05-20T12:00:00Z", "sect": "Moneyline", '
            f'"outcome": "{outcome}", "to_price": {price}}}]'
        )
    assert calls == []

    await ws_client._process_sse_data(
        '[{"id": 2002, "sport_id": 1, "home": "Arsenal", "away": "Chelsea", '
        '"age_s": 0, "starts": "2026-05-20T12:00:00Z", "sect": "Moneyline", '
        '"outcome": "Draw", "to_price": 3.30}]'
    )
    await asyncio.gather(*ws_client.active_tasks)

    assert calls[0]["moneyline"] == {"home": 125, "away": 190, "draw": 230}


def test_get_latest_pipeline_event_returns_fresh_book(ws_client):
    now = time.time()
    ws_client._event_books["1001"] = {
        "id": "1001",
        "event_id": "1001",
        "sport_id": 3,
        "home": "Lakers",
        "away": "Warriors",
        "starts": "2026-05-12T02:00:00Z",
        "period": 0,
        "liveStatus": 0,
        "source": "pinnodds_sse_drop",
        "moneyline": {"home": -110, "away": 105},
        "outcome_updated_at": {"home": now, "away": now},
    }

    event = ws_client.get_latest_pipeline_event("1001", max_age_seconds=5.0)

    assert event is not None
    assert event["id"] == "1001"
    assert event["moneyline"] == {"home": -110, "away": 105}


def test_get_latest_pipeline_event_rejects_stale_book(ws_client):
    now = time.time()
    ws_client._event_books["1001"] = {
        "id": "1001",
        "event_id": "1001",
        "sport_id": 3,
        "home": "Lakers",
        "away": "Warriors",
        "starts": "2026-05-12T02:00:00Z",
        "period": 0,
        "liveStatus": 0,
        "source": "pinnodds_sse_drop",
        "moneyline": {"home": -110, "away": 105},
        "outcome_updated_at": {"home": now - 10.0, "away": now - 10.0},
    }

    assert ws_client.get_latest_pipeline_event("1001", max_age_seconds=5.0) is None


def test_get_latest_pipeline_event_rejects_one_stale_required_side(ws_client):
    now = time.time()
    ws_client._event_books["1001"] = {
        "id": "1001",
        "event_id": "1001",
        "sport_id": 3,
        "home": "Lakers",
        "away": "Warriors",
        "starts": "2026-05-12T02:00:00Z",
        "period": 0,
        "liveStatus": 0,
        "source": "pinnodds_sse_drop",
        "moneyline": {"home": -110, "away": 105},
        "outcome_updated_at": {"home": now, "away": now - 9.0},
    }

    assert ws_client.get_latest_pipeline_event("1001", max_age_seconds=5.0) is None


def test_get_latest_pipeline_event_rejects_incoherent_book():
    client = PinnoddsSSEClient(
        sse_url="https://test.example.com/odds-drop",
        api_key="test_key",
        drop_book_coherence_seconds=1.0,
    )
    now = time.time()
    client._event_books["1001"] = {
        "id": "1001",
        "event_id": "1001",
        "sport_id": 3,
        "home": "Lakers",
        "away": "Warriors",
        "starts": "2026-05-12T02:00:00Z",
        "period": 0,
        "liveStatus": 0,
        "source": "pinnodds_sse_drop",
        "moneyline": {"home": -110, "away": 105},
        "outcome_updated_at": {"home": now - 5.0, "away": now},
    }

    assert client.get_latest_pipeline_event("1001", max_age_seconds=30.0) is None


def test_documented_event_object_is_adapted_to_pipeline_shape(ws_client, monkeypatch):
    monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: 1777625196.0)
    message = ws_client._event_object_to_pipeline_message(
        {
            "event_id": 1629513753,
            "sport_id": 1,
            "home": "Cremonese",
            "away": "Lazio",
            "starts": "2026-05-04T16:30:00Z",
            "event_type": "live",
            "periods": {
                "num_0": {
                    "money_line": {"home": 2.45, "draw": 3.30, "away": 2.90}
                }
            },
        }
    )

    assert message == {
        "id": "1629513753",
        "event_id": "1629513753",
        "sport_id": 1,
        "home": "Cremonese",
        "away": "Lazio",
        "starts": "2026-05-04T16:30:00Z",
        "period": 0,
        "liveStatus": 1,
        "moneyline": {"home": 145, "away": 190, "draw": 230},
        "source": "pinnodds_sse_event",
        "outcome_count": 3,
        "pinnodds_event_type": "live",
        "source_updated_at": 1777625196.0,
        "received_at": 1777625196.0,
    }


def test_source_timestamp_never_falls_back_to_receipt(ws_client):
    assert ws_client._source_timestamp({"last": 1000}, 1000) is None
    assert ws_client._source_timestamp({"age_s": 3, "alerted": 999}, 1000) == 997
    assert ws_client._adapt_to_pipeline_messages({
        "id": 123, "sport_id": 3, "home": "A", "away": "B",
        "starts": "2026-10-02T12:00:00Z", "period": 0,
        "sect": "Moneyline", "outcome": "home", "to_price": 2.0,
        "nvp": 2.0, "received_at": 1000}) == []
    assert ws_client._event_books == {}


def test_same_second_conflicting_drops_are_counted(ws_client, monkeypatch):
    monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: 10000)
    drop = {"id": 12345, "sport_id": 4, "home": "A", "away": "B", "starts": 1778550000,
            "sect": "Moneyline", "outcome": "Home", "period": 0, "alerted": 10000,
            "from_price": 2.1, "to_price": 2.0}
    ws_client._adapt_to_pipeline_messages(drop)
    # An exact duplicate is not a conflict.
    ws_client._adapt_to_pipeline_messages(dict(drop))
    assert ws_client.get_stats()["same_second_conflicts"] == 0
    assert ws_client.get_stats()["same_second_conflict_rejections"] == 0

    # A different price for the same side in the same second blanks the book.
    ws_client._adapt_to_pipeline_messages({**drop, "to_price": 1.9})
    # Further alerts at that second are discarded while it stays ambiguous.
    ws_client._adapt_to_pipeline_messages({**drop, "outcome": "Away", "to_price": 1.8})
    stats = ws_client.get_stats()
    assert stats["same_second_conflicts"] == 1
    assert stats["same_second_conflict_rejections"] == 2

    # Strictly newer evidence is accepted and does not count.
    monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: 10001)
    ws_client._adapt_to_pipeline_messages({**drop, "alerted": 10001, "to_price": 1.9})
    stats = ws_client.get_stats()
    assert stats["same_second_conflicts"] == 1
    assert stats["same_second_conflict_rejections"] == 2


# Pinnacle nullable draw

def saved_tennis_snapshot():
    # The shape/prices from the captured MCP response, copied here so tests
    # need no account, network, local run artifacts, or renewed quota.
    return {
        'event_id': 1639374222, 'sport_id': 2, 'starts': '2026-10-28T07:00:00Z',
        'league': 'ITF Women Istanbul - R1', 'home': 'Lia Karatancheva', 'away': 'Nastasja Schunk',
        'event_type': 'live', 'periods': {'num_0': {'description': 'Game', 'status': 'open',
            'money_line': {'home': 3.29, 'away': 1.354, 'draw': None}}},
    }


def alert(snapshot, **extra):
    return {k: snapshot[k] for k in ('event_id', 'sport_id', 'starts', 'home', 'away')} | {
        'alerted': 1000, 'sect': 'Moneyline', 'period': 0, 'outcome': 'home',
        'to_price': 3.7, 'nvp': 4.0738, **extra,
    }


@pytest.fixture
def feed(monkeypatch):
    monkeypatch.setattr('src.pinnacle.sse.time.time', lambda: 1000.)
    value = PinnoddsSSEClient(api_key='offline', rest_snapshots_enabled=True)
    value.running = value.connected = True
    value.session = SimpleNamespace(get=AsyncMock(), close=AsyncMock())
    return value


def test_saved_tennis_snapshot_is_accepted_without_mutating_provider_data(feed):
    snapshot = saved_tennis_snapshot()
    original = deepcopy(snapshot)
    adapted = feed._event_object_to_pipeline_message(snapshot, strict=True)
    assert adapted['outcome_count'] == 2 and set(adapted['moneyline']) == {'home', 'away'}
    assert snapshot == original and snapshot['periods']['num_0']['money_line']['draw'] is None


@pytest.mark.asyncio
async def test_saved_snapshot_bootstraps_and_replays_only_original_fresh_nvp(feed):
    snapshot = saved_tennis_snapshot()
    feed.session.get.return_value = response({'events': [snapshot]})
    received = []
    feed.on_odds_update(received.append)
    await feed._process_sse_data(json.dumps(alert(snapshot)))
    await drain(feed)
    assert len(received) == 1
    assert received[0]['outcome_count'] == 2
    assert received[0]['source_updated_at'] == 1000
    assert feed.snapshot_requests == 1 and feed.snapshot_failures == 0
    assert feed.get_latest_pipeline_event(str(snapshot['event_id']), max_age_seconds=5)


@pytest.mark.asyncio
async def test_saved_snapshot_verifies_current_price_without_publishing_new_signal(feed):
    snapshot = saved_tennis_snapshot()
    feed.session.get.return_value = response({'events': [snapshot]})
    callback = Mock()
    feed.on_odds_update(callback)
    verified = await feed.verify_rest_event(alert(snapshot), timeout_seconds=2)
    assert verified['source_updated_at'] is None
    assert verified['source'] == 'pinnodds_rest_verification'
    assert verified['outcome_count'] == 2
    assert verified['observation_received_at'] == 1000
    callback.assert_not_called()


@pytest.mark.parametrize('sport', [1, 2, 3, 4, 5, 6, 7, 14])
@pytest.mark.parametrize('evidence', ['declared_three_way', 'cached_three_way'])
def test_no_three_way_evidence_can_be_downgraded(feed, sport, evidence):
    snapshot = saved_tennis_snapshot() | {'sport_id': sport}
    if evidence == 'declared_three_way':
        snapshot['outcome_count'] = 3
    else:
        previous = deepcopy(snapshot)
        previous['periods']['num_0']['money_line']['draw'] = 4
        feed._replace_event_book(feed._event_object_to_pipeline_message(previous))
    with pytest.raises(SnapshotValidationError, match='snapshot_required_draw_missing'):
        feed._event_object_to_pipeline_message(snapshot, strict=True)


@pytest.mark.parametrize('bad', ['', 'not-a-price', 0, 1, False, float('nan'), float('inf')])
def test_non_null_invalid_draw_is_never_treated_as_unused(feed, bad):
    snapshot = saved_tennis_snapshot()
    snapshot['periods']['num_0']['money_line']['draw'] = bad
    assert feed._event_object_to_pipeline_message(snapshot) is None


@pytest.mark.parametrize('sport', [3, 5, 6])
def test_two_way_us_sports_accept_an_empty_draw_slot(feed, sport):
    # Basketball, American football, baseball: moneyline includes overtime.
    snapshot = saved_tennis_snapshot() | {'sport_id': sport}
    assert snapshot['periods']['num_0']['money_line']['draw'] is None
    assert feed._event_object_to_pipeline_message(snapshot, strict=True)['outcome_count'] == 2


@pytest.mark.parametrize('sport', [3, 4])
def test_a_priced_draw_still_makes_a_us_sport_three_way(feed, sport):
    snapshot = saved_tennis_snapshot() | {'sport_id': sport}
    snapshot['periods']['num_0']['money_line']['draw'] = 4.5
    assert feed._event_object_to_pipeline_message(snapshot, strict=True)['outcome_count'] == 3


# Ice hockey (4) is also priced three-way on regulation time, so an empty draw may
# be a missing price; unproven until real Pinnodds hockey snapshots are checked.
@pytest.mark.parametrize('sport', [4, 7, 15])
def test_ambiguous_sports_still_require_two_way_evidence(feed, sport):
    snapshot = saved_tennis_snapshot() | {'sport_id': sport}
    with pytest.raises(SnapshotValidationError, match='snapshot_null_draw_structure_unknown'):
        feed._event_object_to_pipeline_message(snapshot, strict=True)
    snapshot['outcome_count'] = 2
    assert feed._event_object_to_pipeline_message(snapshot, strict=True)['outcome_count'] == 2


def test_cached_same_game_two_way_structure_is_usable_but_not_reused_across_identity_changes(feed):
    snapshot = saved_tennis_snapshot() | {'sport_id': 7}  # rugby: two-way needs evidence
    initial = deepcopy(snapshot)
    initial['periods']['num_0']['money_line'].pop('draw')
    feed._replace_event_book(feed._event_object_to_pipeline_message(initial))
    assert feed._event_object_to_pipeline_message(snapshot, strict=True)['outcome_count'] == 2
    snapshot['home'] = 'Different team'
    assert feed._event_object_to_pipeline_message(snapshot) is None


@pytest.mark.parametrize('count,accepted', [(2, True), (3, False), (None, False), (True, False)])
def test_ambiguous_sport_can_use_existing_verified_structure_cache(feed, count, accepted):
    snapshot = saved_tennis_snapshot() | {'sport_id': 7}  # rugby
    feed._outcome_count_provider = lambda _: count
    assert (feed._event_object_to_pipeline_message(snapshot) is not None) is accepted


def test_cached_three_way_takes_precedence_over_external_two_way_claim(feed):
    snapshot = saved_tennis_snapshot() | {'sport_id': 3}
    original = deepcopy(snapshot)
    original['periods']['num_0']['money_line']['draw'] = 4
    feed._replace_event_book(feed._event_object_to_pipeline_message(original))
    feed._outcome_count_provider = lambda _: 2
    assert feed._event_object_to_pipeline_message(snapshot) is None


@pytest.mark.parametrize('headers,reason', [
    ({'X-Data-Status': 'stale'}, 'snapshot_board_not_fresh'),
    ({'X-Data-Age-Ms': 'invalid'}, 'snapshot_board_not_fresh'),
    ({'X-Data-Board': 'prematch'}, 'snapshot_board_not_fresh'),
])
@pytest.mark.asyncio
async def test_bootstrap_reports_safe_specific_rejection_reasons(feed, headers, reason, caplog):
    snapshot = saved_tennis_snapshot()
    feed.session.get.return_value = response({'events': [snapshot]}, **headers)
    await feed._process_sse_data(json.dumps(alert(snapshot)))
    await drain(feed)
    stats = feed.get_stats()
    assert stats['snapshot_failure_reasons'][reason] == 2
    assert stats['last_snapshot_failure']['operation'] == 'bootstrap'
    assert reason in caplog.text
    assert 'offline' not in caplog.text
    stats['last_snapshot_failure']['reason'] = 'changed'
    assert feed.last_snapshot_failure['reason'] == reason  # Read-only projection.


@pytest.mark.asyncio
async def test_invalid_draw_reports_shape_without_echoing_untrusted_value(feed, caplog):
    snapshot = saved_tennis_snapshot()
    snapshot['periods']['num_0']['money_line']['draw'] = 'untrusted-sensitive-response-value'
    feed.session.get.return_value = response({'events': [snapshot]})
    await feed._process_sse_data(json.dumps(alert(snapshot)))
    await drain(feed)
    assert feed.last_snapshot_failure['reason'] == 'snapshot_draw_price_invalid'
    assert feed.last_snapshot_failure['evidence']['draw_state'] == 'invalid'
    assert 'untrusted-sensitive-response-value' not in caplog.text
    assert 'untrusted-sensitive-response-value' not in json.dumps(feed.get_stats())


@pytest.mark.asyncio
async def test_stream_board_classifies_nullable_two_way_and_retains_three_way_history():
    from tests.test_pinnodds_volleyball_board import _board, _Response
    snapshot = saved_tennis_snapshot()
    three = deepcopy(snapshot)
    three['periods']['num_0']['money_line']['draw'] = 4
    board, _, _ = _board([_Response(payload={'events': [snapshot]}),
        _Response(payload={'events': [three]}), _Response(payload={'events': [snapshot]})],
        plan='stream', sport_id=2, min_refresh_gap_seconds=0)
    assert await board.refresh()
    assert board.outcome_count(snapshot['event_id']) == 2
    assert await board.refresh()
    assert board.outcome_count(snapshot['event_id']) == 3
    assert await board.refresh()
    assert board.outcome_count(snapshot['event_id']) == 3


def test_missing_opponent_cannot_be_bootstrapped_from_sport(feed):
    snapshot = saved_tennis_snapshot()
    snapshot['periods']['num_0']['money_line']['away'] = None
    assert feed._event_object_to_pipeline_message(snapshot) is None


if __name__ == "__main__":
    pytest.main([__file__, "-v"])


@pytest.mark.asyncio
async def test_a_received_drop_counts_as_activity_even_when_it_is_never_dispatched(feed):
    snapshot = saved_tennis_snapshot()
    seen = []
    feed.drop_activity = lambda event_id, sport_id: seen.append((event_id, sport_id))
    feed.session.get.return_value = response({'events': [snapshot]}, **{'X-Data-Status': 'stale'})
    await feed._process_sse_data(json.dumps(alert(snapshot)))
    await drain(feed)
    key = str(alert(snapshot).get('event_id') or snapshot.get('event_id'))
    assert seen == [(key, 2)]
    await feed._process_sse_data(json.dumps(alert(snapshot, pinnodds_backfill=True)))
    await drain(feed)
    assert len(seen) == 1  # replayed after a disconnect: not live activity
