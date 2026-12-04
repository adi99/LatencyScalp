"""Pinnodds SSE: snapshots, bootstrap, latest events and access errors."""
import asyncio
import json
import time
from unittest.mock import Mock

import pytest

from src.pinnacle import sse
from src.pinnacle.sse import PinnoddsSSEClient, PinnoddsAccessDenied
from tests.pinnacle.sse_helpers import (
    client,
    complete,
    drain,
    drop,
    drop_pinnacle_latest_events,
    event,
    feed,
    response,
)


class TestPinnacleSnapshotBootstrap:
    """REST snapshot initialization with fake HTTP responses; never uses credentials."""

    @pytest.mark.asyncio
    async def test_first_alert_fetches_three_way_snapshot_without_outcome_count(self, client):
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
    async def test_snapshot_bootstrap_keeps_observation_separate_from_source(self, client):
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
    async def test_two_way_snapshot_allows_later_nvp_without_confirmation_field(self, client, monkeypatch):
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
    async def test_unusable_snapshot_never_dispatches_or_creates_book(self, client, kind):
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
    async def test_requests_deduplicate_and_changed_identity_rejects_inflight_snapshot(self, client):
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
    async def test_429_honors_retry_after_globally(self, client):
        client.session.get.return_value = response(status=429, **{"Retry-After": "90"})
        before = __import__("time").monotonic()
        await client._process_sse_data(json.dumps(drop()))
        await drain(client)
        assert client._snapshot_next_request_at >= before + 90

    @pytest.mark.asyncio
    async def test_live_endpoint_and_headers_preserve_only_board_age(self, client):
        client.sse_url = "https://pinnodds.com/odds-drop"
        client.session.get.return_value = response(**{"X-Data-Board": "live", "X-Data-Age-Ms": "2000"})
        await client._process_sse_data(json.dumps(drop()))
        await drain(client)
        assert client.session.get.call_args.args[0].endswith("/kit/v1/details")
        assert client.get_latest_pipeline_event("123", max_age_seconds=1) is None
        assert client.get_latest_pipeline_event("123", max_age_seconds=3) is None
        assert client._event_books["123"]["board_age_seconds"] == 2

    @pytest.mark.asyncio
    async def test_shutdown_discards_inflight_snapshot(self, client):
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

    def test_latency_defaults_have_no_three_second_delay(self):
        feed = PinnoddsSSEClient()
        assert feed._snapshot_min_interval_seconds == 0
        assert feed._snapshot_retry_delay_seconds == .05

    @pytest.mark.asyncio
    async def test_transient_failure_retries_without_waiting_for_another_alert(self, client):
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
    async def test_prebuy_refresh_waits_for_verification_and_never_replays_callbacks(self, client, recovers):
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
    async def test_warm_prebuy_validation_never_fetches_or_delays(self, client):
        client._adapt_to_pipeline_messages(event())
        fresh = await client.get_fresh_pipeline_event("123", max_age_seconds=5)
        assert fresh is not None
        client.session.get.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_prebuy_respects_server_backoff_without_blocking_entry(self, client):
        client._adapt_to_pipeline_messages(event(source_updated_at=990))
        client._snapshot_next_request_at = __import__("time").monotonic() + 90
        assert await client.get_fresh_pipeline_event("123", max_age_seconds=5) is None
        client.session.get.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_live_stream_is_the_default_and_alerts_are_in_play(self, client):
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
    async def test_prematch_events_are_never_used(self, client, payload):
        calls = []
        client.on_odds_update(calls.append)
        await client._process_sse_data(json.dumps(payload))
        await drain(client)
        assert calls == [] and client.session.get.await_count == 0
        assert client.get_stats()["prematch_rejected"] == 1

    @pytest.mark.asyncio
    async def test_snapshot_from_the_prematch_board_is_rejected(self, client):
        client.session.get.return_value = response(**{"X-Data-Board": "prematch"})
        calls = []
        client.on_odds_update(calls.append)
        await client._process_sse_data(json.dumps(drop()))
        await drain(client)
        # The first attempt and its single retry both refuse the prematch board.
        assert calls == [] and client.snapshot_failures == 2

    def test_replayed_prematch_events_are_rejected_too(self, client):
        assert client._adapt_to_pipeline_messages({**event(event_type="prematch"),
                                                   "received_at": 1000.0,
                                                   "source_updated_at": 1000.0}) == []
        assert client.get_stats()["prematch_rejected"] == 1

    @pytest.mark.asyncio
    async def test_betfair_path_never_calls_rest_for_bootstrap_refresh_or_direct_fetch(self, client):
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
    async def test_betfair_path_with_missing_structure_stays_off_rest(self, client):
        client.rest_snapshots_enabled = False
        client._outcome_count_provider = lambda _: None
        calls = []
        client.on_odds_update(calls.append)
        await client._process_sse_data(json.dumps(drop(sport_id=3)))
        await drain(client)
        assert calls == []
        assert await client.get_fresh_pipeline_event("123", max_age_seconds=5) is None
        client.session.get.assert_not_awaited()


def latest(client, max_age=5.0):
    return client.get_latest_pipeline_event("1001", max_age_seconds=max_age)


EXPECTED = {
    "raw": {"home": 150, "away": -125},
    "nvp": {"home": 300, "away": -300},
    "complete": {"home": -200, "away": 200},
}


class TestPinnacleLatestEvents:
    """Offline regressions for authoritative selective-revalidation SSE snapshots."""

    @pytest.fixture
    def clock(self, monkeypatch):
        now = [1000.0]
        monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: now[0])
        return now

    @pytest.fixture
    def client(self, clock):
        return PinnoddsSSEClient(sse_url="https://test.invalid/odds-drop")

    @pytest.mark.asyncio
    async def test_rugby_nvp_update_preserves_known_three_way_book(self, client):
        await feed(client, "complete", sport_id=12, periods={"num_0": {
            "money_line": {"home": 2.0, "away": 4.0, "draw": 4.0}}})
        await client._process_sse_data(json.dumps(drop_pinnacle_latest_events("home", 2.0, sport_id=12, nvp=2.0)))
        event = latest(client)
        assert event["moneyline"] == {"home": 100, "away": 300, "draw": 300}
        assert event["outcome_count"] == 3
        assert "pinnodds_nvp_side" not in event

    @pytest.mark.asyncio
    async def test_expired_draw_cannot_turn_three_way_book_into_two_way(self, client, clock):
        await feed(client, "complete", sport_id=12, periods={"num_0": {
            "money_line": {"home": 2.0, "away": 4.0, "draw": 4.0}}})
        clock[0] += client._drop_book_max_age_seconds + 1
        for side in ("home", "away"):
            await client._process_sse_data(json.dumps(drop_pinnacle_latest_events(side, 2.0, sport_id=12, nvp=2.0)))
        assert latest(client) is None
        book = client._event_books["1001"]
        assert book["outcome_count"] == 3
        assert "draw" not in book["moneyline"]
        await client._process_sse_data(json.dumps(drop_pinnacle_latest_events("draw", 4.0, sport_id=12)))
        assert latest(client)["outcome_count"] == 3

    @pytest.mark.asyncio
    @pytest.mark.parametrize("sport_id", [3, 12])
    async def test_unconfirmed_single_side_nvp_does_not_infer_complement(self, client, sport_id):
        payload = drop_pinnacle_latest_events(sport_id=sport_id, nvp=4.0)
        payload.pop("outcome_count")
        await client._process_sse_data(json.dumps(payload))
        assert latest(client) is None
        assert "pinnodds_nvp_side" not in client._event_books["1001"]

    @pytest.mark.asyncio
    async def test_changed_identity_does_not_inherit_two_way_confirmation(self, client):
        await feed(client, "complete")
        payload = drop_pinnacle_latest_events(nvp=4.0, home="Different home team")
        payload.pop("outcome_count")
        await client._process_sse_data(json.dumps(payload))
        assert latest(client) is None
        assert "outcome_count" not in client._event_books["1001"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", EXPECTED)
    async def test_every_format_is_cached_before_callback(self, client, kind):
        observed = []

        def callback(message):
            observed.append(message)
            assert latest(client) == message

        client.on_odds_update(callback)
        await feed(client, kind)

        assert len(observed) == 1
        assert latest(client)["moneyline"] == EXPECTED[kind]
        assert client.get_latest_pipeline_event(1001, max_age_seconds=5) == latest(client)
        assert client.get_latest_pipeline_event("missing", max_age_seconds=5) is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side, expected", [
        ("home", {"home": 300, "away": -300}),
        ("away", {"home": -300, "away": 300}),
    ])
    async def test_nvp_preserves_complement_and_metadata(self, client, side, expected):
        client._adapt_to_pipeline_messages(complete())
        await client._process_sse_data(json.dumps(drop_pinnacle_latest_events(side, nvp=4.0, is_live=True)))
        event = latest(client)
        assert event["moneyline"] == expected
        assert event["pinnodds_nvp_side"] == side
        assert event["pinnodds_drop"]["nvp"] == 4.0
        assert event["source"] == "pinnodds_sse_drop"
        assert event["liveStatus"] == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize("period_key", ["num_0", "0"])
    @pytest.mark.parametrize("market_key", ["money_line", "moneyline"])
    @pytest.mark.parametrize("id_key", ["event_id", "id"])
    async def test_soccer_snapshot_requires_documented_moneyline_keys(self, client, period_key, market_key, id_key):
        payload = complete(
            sport_id=1,
            event_type="live",
            periods={period_key: {market_key: {"home": 2.5, "away": 3.0, "draw": 3.5}}},
        )
        payload[id_key] = payload.pop("event_id")
        await client._process_sse_data(json.dumps(payload))
        event = latest(client)
        if (period_key, market_key) != ('num_0', 'money_line'):
            assert event is None
            return
        assert event["moneyline"] == {"home": 150, "away": 200, "draw": 250}
        assert event["pinnodds_event_type"] == "live"
        assert event["source"] == "pinnodds_sse_event"
        assert event["liveStatus"] == 1
        assert "pinnodds_nvp_side" not in event

    @pytest.mark.asyncio
    @pytest.mark.parametrize("before", EXPECTED)
    @pytest.mark.parametrize("after", EXPECTED)
    async def test_latest_format_replaces_previous_without_fallback(self, client, clock, before, after):
        await feed(client, before)
        old_book = client._event_books["1001"]
        clock[0] += 1
        await feed(client, after)
        event = latest(client)
        assert event["moneyline"] == EXPECTED[after]
        assert ("pinnodds_nvp_side" in event) == (after == "nvp")
        assert ("pinnodds_event_type" in event) == (after == "complete")
        if after != "raw":
            assert client._event_books["1001"] is not old_book
        assert set(client._event_books["1001"]["outcome_updated_at"].values()) == {clock[0]}
        clock[0] += 6
        assert latest(client) is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("before", ["nvp", "complete"])
    async def test_raw_after_snapshot_rebuilds_without_mixing_or_old_fallback(self, client, before, clock):
        await feed(client, before)
        clock[0] += 1  # A genuinely newer raw price, not an ambiguous same-time conflict.
        await client._process_sse_data(json.dumps(drop_pinnacle_latest_events(price=2.8)))
        assert latest(client) is None
        assert client._event_books["1001"]["moneyline"] == {"home": 180}
        await client._process_sse_data(json.dumps(drop_pinnacle_latest_events("away", 1.8)))
        assert latest(client)["moneyline"] == {"home": 180, "away": -125}
        assert "pinnodds_nvp_side" not in latest(client)

    @pytest.mark.asyncio
    async def test_later_nvp_updates_price_without_retaining_old_raw_sides(self, client, clock):
        await feed(client, "raw")
        await feed(client, "nvp")
        clock[0] += 1
        await client._process_sse_data(json.dumps(drop_pinnacle_latest_events("away", nvp=2.5)))
        assert latest(client)["moneyline"] == {"home": -150, "away": 150}
        assert latest(client)["pinnodds_nvp_side"] == "away"

    @pytest.mark.asyncio
    async def test_later_complete_event_replaces_prices_and_metadata(self, client, clock):
        await feed(client, "complete")
        clock[0] += 4
        await feed(client, "complete", home="Renamed home", event_type="live",
                   periods={"num_0": {"money_line": {"home": 2.5, "away": 1.8}}})
        clock[0] += 4  # The original snapshot would now fail the age limit.
        event = latest(client)
        assert event["moneyline"] == {"home": 150, "away": -125}
        assert event["home"] == "Renamed home"
        assert event["liveStatus"] == 1
        assert event["pinnodds_event_type"] == "live"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("payload", [
        {"type": "ping"},
        drop_pinnacle_latest_events(sect="Spread"),
        drop_pinnacle_latest_events(to_price="invalid"),
        complete(periods={"num_0": {"money_line": {"home": 2.5}}}),
    ])
    async def test_ignored_updates_do_not_replace_or_refresh_last_valid_snapshot(self, client, clock, payload):
        await feed(client, "complete")
        clock[0] += 4
        await client._process_sse_data(json.dumps(payload))
        assert latest(client)["moneyline"] == EXPECTED["complete"]
        assert client._event_state_seen_at["1001"] == 1000.0
        clock[0] += 2
        assert latest(client) is None

    @pytest.mark.asyncio
    async def test_soccer_nvp_prices_only_the_alerted_outcome(self, client):
        for side in ("home", "away", "draw"):
            await client._process_sse_data(json.dumps(drop_pinnacle_latest_events(side, sport_id=1, nvp=4.0)))
            message = latest(client)
            assert message["moneyline"] == {side: 300}
            assert message["pinnodds_nvp_side"] == side
            assert message["pinnodds_nvp_probability"] == .25
            assert message["outcome_count"] == 3

    @pytest.mark.asyncio
    async def test_incomplete_soccer_snapshot_does_not_reuse_previous_draw(self, client):
        await client._process_sse_data(json.dumps(complete(
            sport_id=1,
            periods={"num_0": {"money_line": {"home": 2.5, "away": 3.0, "draw": 3.5}}},
        )))
        assert latest(client) is not None
        await feed(client, "complete", sport_id=1)
        assert latest(client) is None
        assert "draw" not in client._event_books["1001"]["moneyline"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", EXPECTED)
    async def test_age_boundary_and_read_does_not_refresh_timestamp(self, client, clock, kind):
        await feed(client, kind)
        clock[0] += 5
        assert latest(client) is not None
        assert client._event_state_seen_at["1001"] == 1000.0
        clock[0] += 0.001
        assert latest(client) is None

    @pytest.mark.asyncio
    async def test_raw_coherence_age_and_incomplete_update_remain_conservative(self, client, clock):
        client._drop_book_coherence_seconds = 1.0
        await feed(client, "raw")
        clock[0] += 2
        await client._process_sse_data(json.dumps(drop_pinnacle_latest_events(price=2.8)))
        assert latest(client, max_age=30) is None
        await client._process_sse_data(json.dumps(drop_pinnacle_latest_events("away", 1.8)))
        assert latest(client)["moneyline"] == {"home": 180, "away": -125}
        client._drop_book_max_age_seconds = 3.0
        clock[0] += 4
        await client._process_sse_data(json.dumps(drop_pinnacle_latest_events(price=2.5)))
        assert latest(client) is None
        assert "away" not in client._event_books["1001"]["moneyline"]
        assert "away" not in client._event_books["1001"]["outcome_updated_at"]

    @pytest.mark.asyncio
    async def test_raw_lookup_requires_oldest_required_side_to_be_fresh(self, client, clock):
        await client._process_sse_data(json.dumps(drop_pinnacle_latest_events()))
        clock[0] += 4
        await client._process_sse_data(json.dumps(drop_pinnacle_latest_events("away", 1.8)))
        clock[0] += 4
        assert latest(client) is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", EXPECTED)
    @pytest.mark.parametrize("field", ["home", "away", "starts"])
    async def test_required_metadata_is_still_checked(self, client, kind, field):
        await feed(client, kind)
        client._event_books["1001"][field] = None
        assert latest(client) is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", EXPECTED)
    async def test_required_timestamps_are_still_checked(self, client, kind):
        await feed(client, kind)
        client._event_books["1001"]["outcome_updated_at"].pop("away")
        assert latest(client) is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", EXPECTED)
    async def test_callback_and_lookup_results_cannot_mutate_cache(self, client, kind):
        def mutate(message):
            message["moneyline"]["home"] = 999
            if "pinnodds_drop" in message:
                message["pinnodds_drop"]["to_price"] = 999

        client.on_odds_update(mutate)
        await feed(client, kind)
        snapshot = latest(client)
        assert snapshot["moneyline"] == EXPECTED[kind]
        mutate(snapshot)
        assert latest(client)["moneyline"] == EXPECTED[kind]
        if kind != "complete":
            assert latest(client)["pinnodds_drop"]["to_price"] != 999

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", EXPECTED)
    async def test_cache_updates_even_when_callback_circuit_is_full(self, client, kind):
        client.max_concurrent_tasks = 0
        await feed(client, kind)
        assert client.dropped_events_count == 1
        assert latest(client)["moneyline"] == EXPECTED[kind]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", EXPECTED)
    async def test_ttl_cleanup_removes_all_format_state(self, client, clock, kind):
        client._event_state_ttl_seconds = 10.0
        await feed(client, kind)
        client._event_locks["1001"] = asyncio.Lock()
        clock[0] += 11
        client._cleanup_event_state(force=True)
        assert latest(client, max_age=300) is None
        for state in (client._event_books, client._event_state_seen_at,
                      client._latest_event_sequence, client._event_locks):
            assert "1001" not in state

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", EXPECTED)
    async def test_new_format_ingestion_runs_periodic_ttl_cleanup(self, client, clock, kind):
        client._event_state_ttl_seconds = 10.0
        await feed(client, "raw")
        clock[0] += 61
        await feed(client, kind, id=1002, event_id=1002)
        assert "1001" not in client._event_books
        assert client.get_latest_pipeline_event("1002", max_age_seconds=5) is not None

    @pytest.mark.asyncio
    async def test_overflow_eviction_uses_recency_across_formats(self, client, clock):
        client._max_event_state_entries = 2
        await feed(client, "raw")
        clock[0] += 1
        await feed(client, "nvp", id=1002)
        clock[0] += 1
        await feed(client, "complete")  # Replacement refreshes 1001's recency.
        clock[0] += 1
        await feed(client, "complete", event_id=1003)
        client._cleanup_event_state(force=True)
        assert set(client._event_books) == {"1001", "1003"}
        assert set(client._event_state_seen_at) == {"1001", "1003"}
        assert set(client._latest_event_sequence) == {"1001", "1003"}

    @pytest.mark.asyncio
    async def test_cleanup_retains_locked_event_until_released(self, client, clock):
        client._event_state_ttl_seconds = 10.0
        await feed(client, "nvp")
        lock = client._event_locks["1001"] = asyncio.Lock()
        async with lock:
            clock[0] += 11
            client._cleanup_event_state(force=True)
            assert "1001" in client._event_books
            assert latest(client) is None  # A retained lock does not waive age checks.
        client._cleanup_event_state(force=True)
        assert "1001" not in client._event_books

    @pytest.mark.asyncio
    async def test_overflow_eviction_skips_locked_snapshot(self, client, clock):
        client._max_event_state_entries = 1
        await feed(client, "nvp")
        lock = client._event_locks["1001"] = asyncio.Lock()
        async with lock:
            clock[0] += 1
            await feed(client, "complete", event_id=1002)
            client._cleanup_event_state(force=True)
            assert set(client._event_books) == {"1001"}
            assert latest(client)["moneyline"] == EXPECTED["nvp"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", EXPECTED)
    async def test_filtered_sports_never_enter_latest_cache(self, client, kind):
        await client.subscribe(["SOCCER"])
        await feed(client, kind)
        assert latest(client) is None
        assert client._event_books == {}


def snapshot(event_id=1):
    return {'event_id': event_id, 'sport_id': 2, 'home': 'A', 'away': 'B',
            'starts': '2026-10-28T08:00:00Z', 'event_type': 'live',
            'periods': {'num_0': {'money_line': {'home': 1.9, 'away': 2, 'draw': None}}}}


class _Response:
    def __init__(self, status, body):
        self.status = status
        self._body = body

    async def text(self):
        return self._body

    def close(self):
        pass


class _Session:
    def __init__(self, responses):
        self.responses = responses
        self.closed = False

    async def get(self, url, headers=None):
        return self.responses.pop(0)

    async def close(self):
        self.closed = True


def _client(monkeypatch, responses):
    session = _Session(responses)
    monkeypatch.setattr(sse.aiohttp, "ClientSession", lambda **_: session)
    client = PinnoddsSSEClient(api_key="offline-test")
    client.reconnect_delay = 0
    return client


def _sse_error(code):
    # Pinnodds frames SSE failures (https://pinnodds.com/docs#errors).
    return f'data: {{"type":"error","error":"{code}","message":"refused"}}\n\n'


class _SilentContent:
    """A stream that dropped without closing: the read times out."""

    def __aiter__(self):
        return self

    async def __anext__(self):
        raise asyncio.TimeoutError


class TestPinnacleAccessDenied:
    """A refused Pinnodds key or plan stops the feed instead of retrying forever."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status,body,code", [
        (403, _sse_error("plan_lacks_sse"), "plan_lacks_sse"),
        (401, _sse_error("unauthorized"), "unauthorized"),
        (401, _sse_error("invalid_key"), "invalid_key"),
        (403, ': keep-alive\ndata: {"type":"error","error":"plan_lacks_sse"}\n\n', "plan_lacks_sse"),
        (403, '{"type":"error","error":"plan_lacks_sse"}', "plan_lacks_sse"),
        (401, '{"error":"invalid_key"}', "invalid_key"),
        (403, "data: not json\n\n", "access_denied"),
        (403, "<html>Forbidden</html>", "access_denied"),
    ])
    async def test_connect_classifies_refused_access(self, monkeypatch, status, body, code):
        client = _client(monkeypatch, [_Response(status, body)])
        with pytest.raises(PinnoddsAccessDenied) as refused:
            await client.connect()
        assert (refused.value.status, refused.value.code) == (status, code)
        assert not client.connected

    @pytest.mark.asyncio
    @pytest.mark.parametrize("code,hint", [
        ("plan_lacks_sse", "does not include SSE"),
        ("invalid_key", "Check PINNODDS_API_KEY"),
    ])
    async def test_run_stops_on_refused_access_after_retrying_other_errors(self, monkeypatch, caplog, code, hint):
        client = _client(monkeypatch, [_Response(500, "busy"), _Response(403, _sse_error(code))])
        with pytest.raises(RuntimeError, match="Pinnodds live feed refused"):
            await asyncio.wait_for(client.run(["soccer"]), timeout=5)
        assert client.disabled_reason == code
        assert client.get_stats()["disabled_reason"] == client.disabled_reason
        assert not client.connected
        assert hint in caplog.text

    @pytest.mark.asyncio
    async def test_reconnects_back_off_exponentially_to_the_cap(self, monkeypatch):
        responses = [_Response(500, "busy") for _ in range(7)] + [_Response(403, _sse_error("invalid_key"))]
        client = _client(monkeypatch, responses)
        client.reconnect_delay = 1.0
        delays = []

        async def sleep(seconds):
            delays.append(seconds)

        monkeypatch.setattr(client, "_wait_for_reconnect", sleep)
        with pytest.raises(RuntimeError, match="Pinnodds live feed refused"):
            await asyncio.wait_for(client.run(["soccer"]), timeout=5)
        assert len(delays) == 7
        assert all(cap / 2 <= delay <= cap for delay, cap in zip(delays, [1, 2, 4, 8, 16, 30, 30]))

    @pytest.mark.asyncio
    async def test_a_connection_that_stayed_up_resets_the_backoff(self, monkeypatch):
        responses = [_Response(500, "busy"), _Response(500, "busy"), _Response(200, ""),
                     _Response(500, "busy"), _Response(403, _sse_error("invalid_key"))]
        client = _client(monkeypatch, responses)
        client.reconnect_delay = 1.0
        clock = [1000.0]
        delays = []

        async def sleep(seconds):
            delays.append(seconds)

        async def listen():
            clock[0] += client.max_reconnect_delay + 1
            raise ConnectionError("Pinnodds SSE stream ended")

        monkeypatch.setattr(client, "_wait_for_reconnect", sleep)
        monkeypatch.setattr(sse.time, "monotonic", lambda: clock[0])
        client.listen = listen
        with pytest.raises(RuntimeError, match="Pinnodds live feed refused"):
            await asyncio.wait_for(client.run(["soccer"]), timeout=5)
        assert len(delays) == 4
        assert all(cap / 2 <= delay <= cap for delay, cap in zip(delays, [1, 2, 1, 2]))

    @pytest.mark.asyncio
    async def test_close_interrupts_rate_limited_reconnect(self, monkeypatch):
        response = _Response(429, '{"retry_after_s": 120}')
        response.headers = {}
        client = _client(monkeypatch, [response])
        reconnecting = asyncio.Event()
        original_wait = client._wait_for_reconnect

        async def wait(delay):
            assert delay > 100
            reconnecting.set()
            await original_wait(delay)

        monkeypatch.setattr(client, "_wait_for_reconnect", wait)
        task = asyncio.create_task(client.run(["soccer"]))
        try:
            await asyncio.wait_for(reconnecting.wait(), timeout=2)
            await client.close()
            await asyncio.wait_for(task, timeout=2)
        finally:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        assert not client.connected

    @pytest.mark.asyncio
    async def test_stream_read_timeout_is_the_idle_limit(self, monkeypatch):
        created = []

        class _Recording(_Session):
            def __init__(self, **kwargs):
                super().__init__([_Response(200, "")])
                created.append(kwargs)

        monkeypatch.setattr(sse.aiohttp, "ClientSession", _Recording)
        client = PinnoddsSSEClient(api_key="offline-test", stream_idle_seconds=42)
        await client.connect()
        assert created[0]["timeout"].sock_read == 42
        assert created[0]["timeout"].total is None

    @pytest.mark.asyncio
    async def test_a_silent_stream_raises_and_is_reconnected(self, monkeypatch, caplog):
        silent = _Response(200, "")
        silent.content = _SilentContent()
        client = _client(monkeypatch, [silent, _Response(403, _sse_error("invalid_key"))])
        client.stream_idle_seconds = 60
        with pytest.raises(RuntimeError, match="Pinnodds live feed refused"):
            await asyncio.wait_for(client.run(["soccer"]), timeout=5)
        assert client.idle_timeout_count == 1
        assert client.get_stats()["idle_timeout_count"] == 1
        assert "sent no bytes for 60s" in caplog.text
        # It reconnected, and the next attempt's refusal stopped the feed.
        assert client.disabled_reason == "invalid_key"


# --- Pinnodds stream control frames (https://pinnodds.com/docs#sse-live, #sse-errors) ---


def test_an_eviction_by_a_newer_connection_stops_the_feed_and_other_caps_reconnect():
    from src.pinnacle.sse import EVICTED_BY_NEWER_CONNECTION
    feed = PinnoddsSSEClient(api_key="offline-test")
    evicted = {"type": "evicted", "reason": "evicted by newer connection", "cap": "user", "limit": 1}
    assert feed._is_control_message(evicted)
    with pytest.raises(PinnoddsAccessDenied) as stopped:
        feed._handle_control_message(evicted)
    assert stopped.value.code == EVICTED_BY_NEWER_CONNECTION
    for cap in ("ip", "global"):
        with pytest.raises(ConnectionError) as closed:
            feed._handle_control_message({"type": "evicted", "reason": "server connection limit reached", "cap": cap})
        assert not isinstance(closed.value, PinnoddsAccessDenied)


@pytest.mark.parametrize("code", ["expired", "invalid_token", "invalid_key", "plan_lacks_sse"])
def test_documented_key_and_plan_errors_stop_the_stream(code):
    feed = PinnoddsSSEClient(api_key="offline-test")
    with pytest.raises(PinnoddsAccessDenied):
        feed._handle_control_message({"type": "error", "error": code})


def test_a_stream_rate_limit_waits_for_its_retry_after_seconds():
    feed = PinnoddsSSEClient(api_key="offline-test")
    with pytest.raises(ConnectionError):
        feed._handle_control_message({"type": "error", "error": "rate_limited", "retry_after_s": 42})
    assert 40 < feed._stream_retry_at - time.monotonic() <= 42


@pytest.mark.parametrize("url,expected", [
    ("https://pinnodds.com/odds-drop", 1.0),             # no min_drop: every drop is streamed
    ("https://pinnodds.com/odds-drop?min_drop=3", 3.0),
    ("https://pinnodds.com/odds-drop?min_drop=0.2", 1.0),  # the server raises values below 1 to 1
    ("https://pinnodds.com/odds-drop?min_drop=x", 1.0),
])
def test_gap_recovery_asks_for_the_same_drops_the_stream_sends(url, expected):
    assert PinnoddsSSEClient(api_key="offline-test", sse_url=url)._stream_min_drop() == expected


def test_gap_recovery_reads_the_outcome_from_designation_as_api_drops_sends_it():
    # A real /api/drops moneyline row: the outcome is in "designation"; "side" is null.
    row = {"age_s": 3, "designation": "home", "drop_pct": 6.18, "event_id": 1641236754, "from": 1.781,
           "is_live": True, "market": "moneyline", "market_key": "s;0;m", "nvp": 1.7646, "period": 0,
           "points": None, "side": None, "sport_id": 3, "starts": "2026-11-28T09:00:00Z", "to": 1.671}
    feed = PinnoddsSSEClient(api_key="offline-test")
    assert feed._drop_key(row) == ("1641236754", "home", 1.781, 1.671)
    feed._event_books["1641236754"] = {"sport_id": 3, "starts": "2026-11-28T09:00:00Z", "home": "A", "away": "B"}
    item = feed._backfill_item(row, 1_000_000.0)
    assert item is not None and (item["outcome"], item["from_price"], item["to_price"]) == ("Home", 1.781, 1.671)
