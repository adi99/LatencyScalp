"""Offline regressions for authoritative selective-revalidation SSE snapshots."""

import asyncio
import json
import time

import pytest

from src.pinnacle.sse import PinnoddsSSEClient


@pytest.fixture
def clock(monkeypatch):
    now = [1000.0]
    monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: now[0])
    return now


@pytest.fixture
def client(clock):
    return PinnoddsSSEClient(sse_url="https://test.invalid/odds-drop")


def drop(side="home", price=2.5, **overrides):
    return {
        "alerted": time.time(),
        "id": 1001,
        "sport_id": 3,
        "home": "Home team",
        "away": "Away team",
        "starts": "2026-09-03T12:00:00Z",
        "sect": "Moneyline",
        "outcome": side,
        "to_price": price,
        "outcome_count": 2,
        **overrides,
    }


def complete(**overrides):
    return {
        "source_updated_at": time.time(),
        "event_id": 1001,
        "sport_id": 3,
        "home": "Home team",
        "away": "Away team",
        "starts": "2026-09-03T12:00:00Z",
        "event_type": "live",
        "periods": {"num_0": {"money_line": {"home": 1.5, "away": 3.0}}},
        **overrides,
    }


async def feed(client, kind, **overrides):
    if kind == "raw":
        payload = [drop(**overrides), drop("away", 1.8, **overrides)]
    elif kind == "nvp":
        payload = drop(nvp=4.0, **overrides)
        client._adapt_to_pipeline_messages(complete(**overrides))
    else:
        payload = complete(**overrides)
    await client._process_sse_data(json.dumps(payload))


def latest(client, max_age=5.0):
    return client.get_latest_pipeline_event("1001", max_age_seconds=max_age)


EXPECTED = {
    "raw": {"home": 150, "away": -125},
    "nvp": {"home": 300, "away": -300},
    "complete": {"home": -200, "away": 200},
}


@pytest.mark.asyncio
async def test_rugby_nvp_update_preserves_known_three_way_book(client):
    await feed(client, "complete", sport_id=12, periods={"num_0": {
        "money_line": {"home": 2.0, "away": 4.0, "draw": 4.0}}})
    await client._process_sse_data(json.dumps(drop("home", 2.0, sport_id=12, nvp=2.0)))
    event = latest(client)
    assert event["moneyline"] == {"home": 100, "away": 300, "draw": 300}
    assert event["outcome_count"] == 3
    assert "pinnodds_nvp_side" not in event


@pytest.mark.asyncio
async def test_expired_draw_cannot_turn_three_way_book_into_two_way(client, clock):
    await feed(client, "complete", sport_id=12, periods={"num_0": {
        "money_line": {"home": 2.0, "away": 4.0, "draw": 4.0}}})
    clock[0] += client._drop_book_max_age_seconds + 1
    for side in ("home", "away"):
        await client._process_sse_data(json.dumps(drop(side, 2.0, sport_id=12, nvp=2.0)))
    assert latest(client) is None
    book = client._event_books["1001"]
    assert book["outcome_count"] == 3
    assert "draw" not in book["moneyline"]
    await client._process_sse_data(json.dumps(drop("draw", 4.0, sport_id=12)))
    assert latest(client)["outcome_count"] == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("sport_id", [3, 12])
async def test_unconfirmed_single_side_nvp_does_not_infer_complement(client, sport_id):
    payload = drop(sport_id=sport_id, nvp=4.0)
    payload.pop("outcome_count")
    await client._process_sse_data(json.dumps(payload))
    assert latest(client) is None
    assert "pinnodds_nvp_side" not in client._event_books["1001"]


@pytest.mark.asyncio
async def test_changed_identity_does_not_inherit_two_way_confirmation(client):
    await feed(client, "complete")
    payload = drop(nvp=4.0, home="Different home team")
    payload.pop("outcome_count")
    await client._process_sse_data(json.dumps(payload))
    assert latest(client) is None
    assert "outcome_count" not in client._event_books["1001"]


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", EXPECTED)
async def test_every_format_is_cached_before_callback(client, kind):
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
async def test_nvp_preserves_complement_and_metadata(client, side, expected):
    client._adapt_to_pipeline_messages(complete())
    await client._process_sse_data(json.dumps(drop(side, nvp=4.0, is_live=True)))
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
async def test_complete_event_aliases_and_soccer(client, period_key, market_key, id_key):
    payload = complete(
        sport_id=1,
        event_type="live",
        periods={period_key: {market_key: {"home": 2.5, "away": 3.0, "draw": 3.5}}},
    )
    payload[id_key] = payload.pop("event_id")
    await client._process_sse_data(json.dumps(payload))
    event = latest(client)
    assert event["moneyline"] == {"home": 150, "away": 200, "draw": 250}
    assert event["pinnodds_event_type"] == "live"
    assert event["source"] == "pinnodds_sse_event"
    assert event["liveStatus"] == 1
    assert "pinnodds_nvp_side" not in event


@pytest.mark.asyncio
@pytest.mark.parametrize("before", EXPECTED)
@pytest.mark.parametrize("after", EXPECTED)
async def test_latest_format_replaces_previous_without_fallback(client, clock, before, after):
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
async def test_raw_after_snapshot_rebuilds_without_mixing_or_old_fallback(client, before, clock):
    await feed(client, before)
    clock[0] += 1  # A genuinely newer raw price, not an ambiguous same-time conflict.
    await client._process_sse_data(json.dumps(drop(price=2.8)))
    assert latest(client) is None
    assert client._event_books["1001"]["moneyline"] == {"home": 180}
    await client._process_sse_data(json.dumps(drop("away", 1.8)))
    assert latest(client)["moneyline"] == {"home": 180, "away": -125}
    assert "pinnodds_nvp_side" not in latest(client)


@pytest.mark.asyncio
async def test_later_nvp_updates_price_without_retaining_old_raw_sides(client, clock):
    await feed(client, "raw")
    await feed(client, "nvp")
    clock[0] += 1
    await client._process_sse_data(json.dumps(drop("away", nvp=2.5)))
    assert latest(client)["moneyline"] == {"home": -150, "away": 150}
    assert latest(client)["pinnodds_nvp_side"] == "away"


@pytest.mark.asyncio
async def test_later_complete_event_replaces_prices_and_metadata(client, clock):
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
    drop(sect="Spread"),
    drop(to_price="invalid"),
    complete(periods={"num_0": {"money_line": {"home": 2.5}}}),
])
async def test_ignored_updates_do_not_replace_or_refresh_last_valid_snapshot(client, clock, payload):
    await feed(client, "complete")
    clock[0] += 4
    await client._process_sse_data(json.dumps(payload))
    assert latest(client)["moneyline"] == EXPECTED["complete"]
    assert client._event_state_seen_at["1001"] == 1000.0
    clock[0] += 2
    assert latest(client) is None


@pytest.mark.asyncio
async def test_soccer_nvp_prices_only_the_alerted_outcome(client):
    for side in ("home", "away", "draw"):
        await client._process_sse_data(json.dumps(drop(side, sport_id=1, nvp=4.0)))
        message = latest(client)
        assert message["moneyline"] == {side: 300}
        assert message["pinnodds_nvp_side"] == side
        assert message["pinnodds_nvp_probability"] == .25
        assert message["outcome_count"] == 3


@pytest.mark.asyncio
async def test_incomplete_soccer_snapshot_does_not_reuse_previous_draw(client):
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
async def test_age_boundary_and_read_does_not_refresh_timestamp(client, clock, kind):
    await feed(client, kind)
    clock[0] += 5
    assert latest(client) is not None
    assert client._event_state_seen_at["1001"] == 1000.0
    clock[0] += 0.001
    assert latest(client) is None


@pytest.mark.asyncio
async def test_raw_coherence_age_and_incomplete_update_remain_conservative(client, clock):
    client._drop_book_coherence_seconds = 1.0
    await feed(client, "raw")
    clock[0] += 2
    await client._process_sse_data(json.dumps(drop(price=2.8)))
    assert latest(client, max_age=30) is None
    await client._process_sse_data(json.dumps(drop("away", 1.8)))
    assert latest(client)["moneyline"] == {"home": 180, "away": -125}
    client._drop_book_max_age_seconds = 3.0
    clock[0] += 4
    await client._process_sse_data(json.dumps(drop(price=2.5)))
    assert latest(client) is None
    assert "away" not in client._event_books["1001"]["moneyline"]
    assert "away" not in client._event_books["1001"]["outcome_updated_at"]


@pytest.mark.asyncio
async def test_raw_lookup_requires_oldest_required_side_to_be_fresh(client, clock):
    await client._process_sse_data(json.dumps(drop()))
    clock[0] += 4
    await client._process_sse_data(json.dumps(drop("away", 1.8)))
    clock[0] += 4
    assert latest(client) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", EXPECTED)
@pytest.mark.parametrize("field", ["home", "away", "starts"])
async def test_required_metadata_is_still_checked(client, kind, field):
    await feed(client, kind)
    client._event_books["1001"][field] = None
    assert latest(client) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", EXPECTED)
async def test_required_timestamps_are_still_checked(client, kind):
    await feed(client, kind)
    client._event_books["1001"]["outcome_updated_at"].pop("away")
    assert latest(client) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", EXPECTED)
async def test_callback_and_lookup_results_cannot_mutate_cache(client, kind):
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
async def test_cache_updates_even_when_callback_circuit_is_full(client, kind):
    client.max_concurrent_tasks = 0
    await feed(client, kind)
    assert client.dropped_events_count == 1
    assert latest(client)["moneyline"] == EXPECTED[kind]


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", EXPECTED)
async def test_ttl_cleanup_removes_all_format_state(client, clock, kind):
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
async def test_new_format_ingestion_runs_periodic_ttl_cleanup(client, clock, kind):
    client._event_state_ttl_seconds = 10.0
    await feed(client, "raw")
    clock[0] += 61
    await feed(client, kind, id=1002, event_id=1002)
    assert "1001" not in client._event_books
    assert client.get_latest_pipeline_event("1002", max_age_seconds=5) is not None


@pytest.mark.asyncio
async def test_overflow_eviction_uses_recency_across_formats(client, clock):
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
async def test_cleanup_retains_locked_event_until_released(client, clock):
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
async def test_overflow_eviction_skips_locked_snapshot(client, clock):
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
async def test_filtered_sports_never_enter_latest_cache(client, kind):
    await client.subscribe(["SOCCER"])
    await feed(client, kind)
    assert latest(client) is None
    assert client._event_books == {}
