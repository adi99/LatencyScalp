"""
Test suite for Pinnodds SSE message validation.

Tests the _validate_message() method to ensure malformed messages
don't crash the bot.
"""

import asyncio
import time

import pytest

from src.pinnacle.sports import resolve_pinnodds_sports
from src.pinnacle.sse import PinnoddsSSEClient
from src.strategy.latency_tracker import alert_context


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


if __name__ == "__main__":
    pytest.main([__file__, "-v"])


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
