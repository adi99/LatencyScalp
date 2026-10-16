"""Offline period-isolation and doubleheader-identity SSE regressions."""

from copy import deepcopy
import json
import time

import pytest

from src.matching.normalizer import PinnacleNormalizer
from src.pinnacle.sse import PinnoddsSSEClient


IDENTITY = {
    "game_number": 2,
    "gameNumber": "2",
    "game": 2,
    "matchup_number": "2",
    "description": "Doubleheader Game 2",
    "event_description": "Doubleheader Game 2",
    "name": "Doubleheader Game 2",
    "title": "Doubleheader Game 2",
}
BAD_PERIODS = [
    1, 2, -1, "1", "num_1", None, True, False, 0.5, -0.5,
    "0.5", "", "full_game", "num_0", [], {}, 0.0, "0.0",
]


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: 1000.0)
    return PinnoddsSSEClient(sse_url="https://test.invalid/unused")


def drop(side="home", **overrides):
    return {
        "alerted": time.time(),
        "id": 1001, "sport_id": 2,
        "home": "New York Yankees", "away": "Boston Red Sox",
        "starts": "2026-09-03T17:00:00Z",
        "period": 0,
        "sect": "Moneyline", "outcome": side, "to_price": 2.5,
        "outcome_count": 2,
        **overrides,
    }


def complete(**overrides):
    return {
        **drop(),
        "periods": {"num_0": {"money_line": {"home": 1.5, "away": 3.0}}},
        **overrides,
    }


def latest(client):
    return client.get_latest_pipeline_event("1001", max_age_seconds=5)


async def feed(client, kind, **overrides):
    if kind == "nvp" and client._is_full_game_drop(drop(**overrides)):
        client._adapt_to_pipeline_messages(complete(**overrides))
    payload = {
        "full": lambda: complete(**overrides),
        "nvp": lambda: drop(nvp=4.0, **overrides),
        # A coherent two-way book: 2.5 / 1.65 implies ~1.006 in total.
        "raw": lambda: [drop(**overrides), drop("away", **{"to_price": 1.65, **overrides})],
    }[kind]()
    await client._process_sse_data(json.dumps(payload))


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["raw", "nvp"])
@pytest.mark.parametrize("period", BAD_PERIODS)
async def test_bad_drop_period_cannot_replace_or_refresh_full_game(client, kind, period, monkeypatch):
    await feed(client, "full", game_number=2)
    before = deepcopy(client._event_books)
    seen = dict(client._event_state_seen_at)
    sequence = dict(client._latest_event_sequence)
    calls = []
    client.on_odds_update(calls.append)
    monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: 1004.0)

    def forbidden_nvp(**kwargs):
        pytest.fail("Unsupported period reached NVP synthesis")

    monkeypatch.setattr(client, "_nvp_drop_to_pipeline_message", forbidden_nvp)
    await feed(client, kind, period=period, game_number=1)

    assert calls == []
    assert client._event_books == before
    assert client._event_state_seen_at == seen
    assert client._latest_event_sequence == sequence
    assert latest(client)["moneyline"] == {"home": -200, "away": 200}
    assert latest(client)["game_number"] == 2
    assert client.get_stats()["unsupported_periods"] > 0
    monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: 1006.0)
    assert latest(client) is None


@pytest.mark.parametrize("period", BAD_PERIODS)
def test_bad_drop_period_creates_no_state_and_direct_nvp_also_rejects(client, period):
    payload = drop(period=period, nvp=4.0)
    assert client._adapt_to_pipeline_messages(payload) == []
    assert client._nvp_drop_to_pipeline_message(
        drop=payload, event_id="1001", sport_id=2, side="home",
    ) is None
    assert client._event_books == {}
    assert client._event_state_seen_at == {}


@pytest.mark.parametrize("period", BAD_PERIODS)
def test_bad_period_cannot_fill_or_poison_partial_raw_book(client, period):
    assert client._adapt_to_pipeline_messages(drop()) == []
    before = deepcopy(client._event_books)
    assert client._adapt_to_pipeline_messages(drop("away", period=period)) == []
    assert client._event_books == before
    assert latest(client) is None
    messages = client._adapt_to_pipeline_messages(drop("away", to_price=1.8))
    assert messages[0]["moneyline"] == {"home": 150, "away": -125}


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["raw", "nvp"])
@pytest.mark.parametrize("metadata", [{}, {"period": 0}, {"period": "0"}, {"period": " 0 "}])
async def test_absent_or_zero_period_is_full_game(client, kind, metadata):
    await feed(client, kind, **metadata)
    assert latest(client)["period"] == 0
    assert type(latest(client)["period"]) is int


@pytest.mark.parametrize("periods", [
    None, [], "invalid", {},
    {"num_1": {"money_line": {"home": 2.5, "away": 1.8}}},
    {"num_0": None}, {"num_0": []}, {"num_0": "invalid"},
    {"num_0": {}}, {"num_0": {"money_line": []}},
    {"num_0": {"money_line": {"home": 2.5}}},
    {"num_0": {}, "0": {"money_line": {"home": 2.5, "away": 1.8}}},
])
def test_invalid_full_event_never_falls_back_to_drop_or_another_period(client, periods):
    client._adapt_to_pipeline_messages(complete())
    before = deepcopy(client._event_books)
    # Deliberately includes a usable raw drop AND NVP to exercise fallthrough.
    payload = complete(periods=periods, nvp=4.0)
    assert client._adapt_to_pipeline_messages(payload) == []
    # Malformed current evidence invalidates prices without changing identity
    # or falling back to the embedded raw/NVP fields.
    before["1001"]["moneyline"] = {}
    before["1001"]["outcome_updated_at"] = {}
    assert client._event_books == before


def test_full_event_prefers_num_zero_over_alias_and_other_periods(client):
    payload = complete()
    payload["periods"].update({
        "num_1": {"money_line": {"home": 10.0, "away": 1.1}},
        "0": {"money_line": {"home": 20.0, "away": 1.2}},
        "num_2": "malformed",
    })
    message, = client._adapt_to_pipeline_messages(payload)
    assert message["period"] == 0
    assert message["moneyline"] == {"home": -200, "away": 200}
    assert latest(client) == message


def test_full_event_accepts_zero_alias_without_num_zero(client):
    payload = complete(periods={"0": {"money_line": {"home": 1.5, "away": 3.0}}})
    message, = client._adapt_to_pipeline_messages(payload)
    assert message["period"] == 0
    assert message["moneyline"] == {"home": -200, "away": 200}
    assert latest(client) == message


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["full", "nvp", "raw"])
@pytest.mark.parametrize("field", IDENTITY)
async def test_every_game_two_alias_survives_callback_and_latest(client, kind, field):
    calls = []
    client.on_odds_update(calls.append)
    await feed(client, kind, **{field: IDENTITY[field]})
    assert len(calls) == 1
    normalizer = PinnacleNormalizer(sport_mappings={2: "KXMLB"})
    for message in (calls[0], latest(client)):
        assert message[field] == IDENTITY[field]
        assert PinnacleNormalizer._extract_game_number(message) == 2
        normalized = await normalizer.normalize(message)
        assert normalized is not None
        assert normalized["game_number"] == 2
    calls[0][field] = "changed"
    snapshot = latest(client)
    assert snapshot[field] == IDENTITY[field]
    snapshot[field] = "changed again"
    assert latest(client)[field] == IDENTITY[field]


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["full", "nvp", "raw"])
async def test_all_identity_fields_are_preserved_together(client, kind):
    await feed(client, kind, **IDENTITY)
    assert {key: latest(client)[key] for key in IDENTITY} == IDENTITY


@pytest.mark.parametrize("field", IDENTITY)
@pytest.mark.parametrize("initially_complete", [False, True])
def test_raw_game_change_rebuilds_without_old_side_or_latest(client, field, initially_complete):
    old_value = 1 if isinstance(IDENTITY[field], int) else str(IDENTITY[field]).replace("2", "1")
    client._adapt_to_pipeline_messages(drop(**{field: old_value}))
    if initially_complete:
        client._adapt_to_pipeline_messages(drop("away", **{field: old_value}))
        assert latest(client) is not None
    assert client._adapt_to_pipeline_messages(drop("away", **{field: IDENTITY[field]})) == []
    assert client._event_books["1001"]["moneyline"] == {"away": 150}
    assert latest(client) is None
    message, = client._adapt_to_pipeline_messages(drop(**{field: IDENTITY[field]}))
    assert message[field] == IDENTITY[field]
    assert PinnacleNormalizer._extract_game_number(latest(client)) == 2


@pytest.mark.parametrize("old,new", [
    ({"game_number": 1}, {"title": "Game 2"}),
    ({"gameNumber": 1}, {"matchup_number": 2}),
    ({}, {"game_number": 2}),
    ({"game_number": 2}, {}),
])
def test_raw_alias_switch_addition_and_removal_do_not_inherit_old_identity(client, old, new):
    client._adapt_to_pipeline_messages(drop(**old))
    assert client._adapt_to_pipeline_messages(drop("away", **new)) == []
    message, = client._adapt_to_pipeline_messages(drop(**new))
    assert {key: message[key] for key in IDENTITY if key in message} == new


@pytest.mark.parametrize("start_key", ["starts", "start_ts", "start_time"])
def test_raw_start_change_rebuilds_even_when_game_number_unchanged(client, start_key):
    client._adapt_to_pipeline_messages(drop(game_number=2))
    payload = drop("away", game_number=2)
    payload.pop("starts")
    payload[start_key] = "2026-09-03T22:00:00Z"
    assert client._adapt_to_pipeline_messages(payload) == []
    assert latest(client) is None
    assert client._event_books["1001"]["moneyline"] == {"away": 150}
    payload["outcome"] = "home"
    message, = client._adapt_to_pipeline_messages(payload)
    assert message["starts"] == "2026-09-03T22:00:00Z"
    assert message["game_number"] == 2


def test_raw_source_payload_mutation_cannot_change_book_identity(client):
    payload = drop(game_number=2)
    client._adapt_to_pipeline_messages(payload)
    payload["game_number"] = 1
    assert client._event_books["1001"]["game_number"] == 2
    assert client._event_books["1001"]["pinnodds_drop"]["game_number"] == 2
