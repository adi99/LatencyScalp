"""REST snapshot initialization with fake HTTP responses; never uses credentials."""

import asyncio
import json
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from src.pinnacle.sse import PinnoddsSSEClient


def drop(**overrides):
    return {"alerted": time.time(), "id": 123, "sport_id": 7, "home": "A", "away": "B",
            "starts": "2026-10-02T12:00:00Z", "period": 0,
            "sect": "Moneyline", "outcome": "home", "to_price": 2.0,
            "nvp": 2.0, **overrides}


def event(**overrides):
    return {"source_updated_at": time.time(), "event_id": 123, "sport_id": 7, "home": "A", "away": "B",
            "starts": "2026-10-02T12:00:00Z", "event_type": "live",
            "periods": {"num_0": {"money_line": {"home": 2, "away": 4, "draw": 4}}},
            **overrides}


def response(payload=None, status=200, **headers):
    return SimpleNamespace(status=status, headers={"X-Data-Status": "fresh",
        "X-Data-Age-Ms": "0", "X-Data-Board": "live", **headers},
        json=AsyncMock(return_value={"events": [event()]} if payload is None else payload),
        release=Mock())


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: 1000.)
    feed = PinnoddsSSEClient(api_key="offline-test", snapshot_min_interval_seconds=0)
    feed.session = SimpleNamespace(get=AsyncMock(return_value=response()), close=AsyncMock())
    feed.running = feed.connected = True
    return feed


async def drain(client):
    while client.active_tasks:
        await asyncio.gather(*list(client.active_tasks))


@pytest.mark.asyncio
async def test_first_alert_fetches_three_way_snapshot_without_outcome_count(client):
    calls = []
    client.on_odds_update(calls.append)
    await client._process_sse_data(json.dumps(drop()))
    assert not calls
    await drain(client)
    assert calls == []
    assert client._event_books["123"]["outcome_count"] == 3
    await client._process_sse_data(json.dumps(drop(to_price=2.2, nvp=2.2)))
    await drain(client)
    assert calls == []  # Opponent/draw publication times remain unknown.
    url, = client.session.get.call_args.args
    assert url.endswith("/kit/v1/details")
    assert client.session.get.call_args.kwargs["params"] == {"event_id": "123"}


@pytest.mark.asyncio
async def test_snapshot_bootstrap_keeps_observation_separate_from_source(client):
    calls = []
    client.on_odds_update(calls.append)
    await client._process_sse_data(json.dumps(drop()))
    await drain(client)
    assert calls == []
    book = client._event_books['123']
    assert book['observation_received_at'] == 1000
    assert book['source_updated_at'] is None
    assert book['outcome_updated_at'] == {'home': 1000.0}  # Only the triggering SSE side is dated.
    assert client.get_latest_pipeline_event('123', max_age_seconds=5) is None


@pytest.mark.asyncio
async def test_two_way_snapshot_allows_later_nvp_without_confirmation_field(client, monkeypatch):
    client.session.get.return_value = response({"events": [event(periods={"num_0": {
        "money_line": {"home": 2, "away": 2}}})]})
    await client._process_sse_data(json.dumps(drop()))
    await drain(client)
    assert client.get_latest_pipeline_event("123", max_age_seconds=5)["moneyline"] == {"home":100,"away":100}
    monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: 1001.)
    await client._process_sse_data(json.dumps(drop(nvp=4.0)))
    await drain(client)
    cached = client.get_latest_pipeline_event("123", max_age_seconds=5)
    assert cached["moneyline"] == {"home": 300, "away": -300}
    assert client.session.get.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["stale", "unknown", "age", "missing", "identity", "special", "bad_draw", "http"])
async def test_unusable_snapshot_never_dispatches_or_creates_book(client, kind):
    result = response()
    if kind in ("stale", "unknown"):
        result.headers["X-Data-Status"] = kind
    elif kind == "age":
        result.headers["X-Data-Age-Ms"] = "60000"
    elif kind == "missing":
        result.json.return_value = {"events": []}
    elif kind == "identity":
        result.json.return_value = {"events": [event(home="Different team")]}
    elif kind == "special":
        result.json.return_value = {"events": [event(special="Draw No Bet")]}
    elif kind == "bad_draw":
        result.json.return_value = {"events": [event(periods={"num_0": {
            "money_line": {"home": 2, "away": 2, "draw": None}}})]}
    else:
        result.status = 403
    client.session.get.return_value = result
    callback = Mock()
    client.on_odds_update(callback)
    await client._process_sse_data(json.dumps(drop()))
    await drain(client)
    callback.assert_not_called()
    assert not client._event_books
    attempts = 1 if kind == "http" else 2
    assert client.snapshot_failures == attempts
    await client._process_sse_data(json.dumps(drop()))
    await drain(client)
    assert client.session.get.await_count == attempts  # Failure cooldown.
    assert result.release.call_count == attempts


@pytest.mark.asyncio
async def test_requests_deduplicate_and_changed_identity_rejects_inflight_snapshot(client):
    entered, resume = asyncio.Event(), asyncio.Event()

    async def delayed(*args, **kwargs):
        entered.set()
        await resume.wait()
        return response()

    client.session.get.side_effect = delayed
    await client._process_sse_data(json.dumps(drop()))
    await entered.wait()
    await client._process_sse_data(json.dumps(drop(home="Changed")))
    resume.set()
    await drain(client)
    assert client.session.get.await_count == 2
    assert not client._event_books


@pytest.mark.asyncio
async def test_429_honors_retry_after_globally(client):
    client.session.get.return_value = response(status=429, **{"Retry-After": "90"})
    before = __import__("time").monotonic()
    await client._process_sse_data(json.dumps(drop()))
    await drain(client)
    assert client._snapshot_next_request_at >= before + 90


@pytest.mark.asyncio
async def test_live_endpoint_and_headers_preserve_only_board_age(client):
    client.sse_url = "https://pinnodds.com/odds-drop"
    client.session.get.return_value = response(**{"X-Data-Board": "live", "X-Data-Age-Ms": "2000"})
    await client._process_sse_data(json.dumps(drop()))
    await drain(client)
    assert client.session.get.call_args.args[0].endswith("/kit/v1/details")
    assert client.get_latest_pipeline_event("123", max_age_seconds=1) is None
    assert client.get_latest_pipeline_event("123", max_age_seconds=3) is None
    assert client._event_books["123"]["board_age_seconds"] == 2


@pytest.mark.asyncio
async def test_shutdown_discards_inflight_snapshot(client):
    entered, resume = asyncio.Event(), asyncio.Event()

    async def delayed(*args, **kwargs):
        entered.set()
        await resume.wait()
        return response()

    client.session.get.side_effect = delayed
    await client._process_sse_data(json.dumps(drop()))
    await entered.wait()
    client.running = False
    resume.set()
    await drain(client)
    assert not client._event_books
    assert not client._snapshot_tasks


def test_latency_defaults_have_no_three_second_delay():
    feed = PinnoddsSSEClient()
    assert feed._snapshot_min_interval_seconds == 0
    assert feed._snapshot_retry_delay_seconds == .05


@pytest.mark.asyncio
async def test_transient_failure_retries_without_waiting_for_another_alert(client):
    first_request = asyncio.Event()
    timestamps = []

    async def fail_once(*args, **kwargs):
        timestamps.append(__import__("time").monotonic())
        first_request.set()
        if len(timestamps) == 1:
            raise TimeoutError("offline timeout")
        return response()

    client.session.get.side_effect = fail_once
    client.on_odds_update(Mock())
    await client._process_sse_data(json.dumps(drop()))
    await first_request.wait()
    assert not client.callbacks[0].called  # Failed snapshot never becomes a trade signal.
    await drain(client)
    assert len(timestamps) == 2
    assert .045 <= timestamps[1] - timestamps[0] < 1.5
    assert not client.callbacks[0].called
    assert client._event_books["123"]["outcome_count"] == 3
    assert client.get_latest_pipeline_event("123", max_age_seconds=5) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("recovers", [True, False])
async def test_prebuy_refresh_waits_for_verification_and_never_replays_callbacks(client, recovers):
    client._adapt_to_pipeline_messages(event(source_updated_at=990))
    assert client.get_latest_pipeline_event("123", max_age_seconds=5) is None
    client.session.get.side_effect = [TimeoutError("lost response"), response() if recovers else TimeoutError("still unavailable")]
    callback = Mock()
    client.on_odds_update(callback)
    fresh = await client.get_fresh_pipeline_event("123", max_age_seconds=5)
    assert fresh is None  # Even a successful REST retry has no event source time.
    assert client.session.get.await_count == 2
    callback.assert_not_called()  # Preflight returns to the original buy, without enqueueing a duplicate.


@pytest.mark.asyncio
async def test_warm_prebuy_validation_never_fetches_or_delays(client):
    client._adapt_to_pipeline_messages(event())
    fresh = await client.get_fresh_pipeline_event("123", max_age_seconds=5)
    assert fresh is not None
    client.session.get.assert_not_awaited()


@pytest.mark.asyncio
async def test_prebuy_respects_server_backoff_without_blocking_entry(client):
    client._adapt_to_pipeline_messages(event(source_updated_at=990))
    client._snapshot_next_request_at = __import__("time").monotonic() + 90
    assert await client.get_fresh_pipeline_event("123", max_age_seconds=5) is None
    client.session.get.assert_not_awaited()


@pytest.mark.asyncio
async def test_live_stream_is_the_default_and_alerts_are_in_play(client):
    calls = []
    client.on_odds_update(calls.append)
    assert client._build_sse_url().startswith("https://pinnodds.com/odds-drop")
    await client._process_sse_data(json.dumps(drop()))
    await drain(client)
    assert calls == []
    assert client._event_books["123"]["liveStatus"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", [
    drop(is_live=False), drop(event_type="prematch"), event(event_type="prematch"),
])
async def test_prematch_events_are_never_used(client, payload):
    calls = []
    client.on_odds_update(calls.append)
    await client._process_sse_data(json.dumps(payload))
    await drain(client)
    assert calls == [] and client.session.get.await_count == 0
    assert client.get_stats()["prematch_rejected"] == 1


@pytest.mark.asyncio
async def test_snapshot_from_the_prematch_board_is_rejected(client):
    client.session.get.return_value = response(**{"X-Data-Board": "prematch"})
    calls = []
    client.on_odds_update(calls.append)
    await client._process_sse_data(json.dumps(drop()))
    await drain(client)
    # The first attempt and its single retry both refuse the prematch board.
    assert calls == [] and client.snapshot_failures == 2


def test_replayed_prematch_events_are_rejected_too(client):
    assert client._adapt_to_pipeline_messages({**event(event_type="prematch"),
                                               "received_at": 1000.0,
                                               "source_updated_at": 1000.0}) == []
    assert client.get_stats()["prematch_rejected"] == 1


@pytest.mark.asyncio
async def test_betfair_path_never_calls_rest_for_bootstrap_refresh_or_direct_fetch(client):
    client.rest_snapshots_enabled = False
    client._outcome_count_provider = lambda _: 2
    calls = []
    client.on_odds_update(calls.append)
    await client._process_sse_data(json.dumps(drop(sport_id=3, nvp=2.5)))
    await drain(client)
    assert len(calls) == 1
    assert calls[0]["moneyline"] == {"home": 150, "away": -150}
    assert not client._bootstrap_snapshot(drop(), refresh=True)
    assert await client._fetch_moneyline_snapshot("123") is None
    assert await client._load_snapshot_attempt("123") is False
    assert await client.get_fresh_pipeline_event("123", max_age_seconds=5) is not None
    for side in client._event_books["123"]["outcome_updated_at"]:
        client._event_books["123"]["outcome_updated_at"][side] = 990
    assert await client.get_fresh_pipeline_event("123", max_age_seconds=5) is None
    client.session.get.assert_not_awaited()
    assert client.snapshot_requests == 0 and not client._snapshot_tasks


@pytest.mark.asyncio
async def test_betfair_path_with_missing_structure_stays_off_rest(client):
    client.rest_snapshots_enabled = False
    client._outcome_count_provider = lambda _: None
    calls = []
    client.on_odds_update(calls.append)
    await client._process_sse_data(json.dumps(drop(sport_id=3)))
    await drain(client)
    assert calls == []
    assert await client.get_fresh_pipeline_event("123", max_age_seconds=5) is None
    client.session.get.assert_not_awaited()
