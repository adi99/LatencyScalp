"""Pinnacle event normalization: identity, odds, overround, timezones."""
import json
import time
from copy import deepcopy
from unittest.mock import Mock
from zoneinfo import ZoneInfoNotFoundError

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


class TestPinnacleEventIdentity:
    """Offline period-isolation and doubleheader-identity SSE regressions."""

    @pytest.fixture
    def client(self, monkeypatch):
        monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: 1000.0)
        return PinnoddsSSEClient(sse_url="https://test.invalid/unused")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["raw", "nvp"])
    @pytest.mark.parametrize("period", BAD_PERIODS)
    async def test_bad_drop_period_cannot_replace_or_refresh_full_game(self, client, kind, period, monkeypatch):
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
    def test_bad_drop_period_creates_no_state_and_direct_nvp_also_rejects(self, client, period):
        payload = drop(period=period, nvp=4.0)
        assert client._adapt_to_pipeline_messages(payload) == []
        assert client._nvp_drop_to_pipeline_message(
            drop=payload, event_id="1001", sport_id=2, side="home",
        ) is None
        assert client._event_books == {}
        assert client._event_state_seen_at == {}

    @pytest.mark.parametrize("period", BAD_PERIODS)
    def test_bad_period_cannot_fill_or_poison_partial_raw_book(self, client, period):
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
    async def test_absent_or_zero_period_is_full_game(self, client, kind, metadata):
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
    def test_invalid_full_event_never_falls_back_to_drop_or_another_period(self, client, periods):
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

    def test_full_event_prefers_num_zero_over_alias_and_other_periods(self, client):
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

    def test_full_event_accepts_zero_alias_without_num_zero(self, client):
        payload = complete(periods={"num_0": {"money_line": {"home": 1.5, "away": 3.0}}})
        message, = client._adapt_to_pipeline_messages(payload)
        assert message["period"] == 0
        assert message["moneyline"] == {"home": -200, "away": 200}
        assert latest(client) == message

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["full", "nvp", "raw"])
    @pytest.mark.parametrize("field", IDENTITY)
    async def test_every_game_two_alias_survives_callback_and_latest(self, client, kind, field):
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
    async def test_all_identity_fields_are_preserved_together(self, client, kind):
        await feed(client, kind, **IDENTITY)
        assert {key: latest(client)[key] for key in IDENTITY} == IDENTITY

    @pytest.mark.parametrize("field", IDENTITY)
    @pytest.mark.parametrize("initially_complete", [False, True])
    def test_raw_game_change_rebuilds_without_old_side_or_latest(self, client, field, initially_complete):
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
    def test_raw_alias_switch_addition_and_removal_do_not_inherit_old_identity(self, client, old, new):
        client._adapt_to_pipeline_messages(drop(**old))
        assert client._adapt_to_pipeline_messages(drop("away", **new)) == []
        message, = client._adapt_to_pipeline_messages(drop(**new))
        assert {key: message[key] for key in IDENTITY if key in message} == new

    @pytest.mark.parametrize("start_key", ["starts", "start_ts", "start_time"])
    def test_raw_start_change_rebuilds_even_when_game_number_unchanged(self, client, start_key):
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

    def test_raw_source_payload_mutation_cannot_change_book_identity(self, client):
        payload = drop(game_number=2)
        client._adapt_to_pipeline_messages(payload)
        payload["game_number"] = 1
        assert client._event_books["1001"]["game_number"] == 2
        assert client._event_books["1001"]["pinnodds_drop"]["game_number"] == 2


def _drop(side, price):
    return {
        "alerted": time.time(), "id": 1001, "sport_id": 3,
        "home": "Home team", "away": "Away team",
        "starts": "2026-09-03T12:00:00Z", "sect": "Moneyline",
        "outcome": side, "to_price": price, "outcome_count": 2,
    }


class TestPinnacleOddsParsing:
    """Pinnacle prices are parsed as decimal odds, including longshots above 100."""

    @pytest.mark.parametrize("decimal_odds,american", [
        (1.01, -10000), (1.5, -200), (2.0, 100), (2.5, 150),
        (51.0, 5000), (101.0, 10000), (151.0, 15000), (301.0, 30000),
    ])
    def test_decimal_prices_convert_to_american_regardless_of_size(self, decimal_odds, american):
        assert PinnoddsSSEClient._coerce_to_american(decimal_odds) == american
        assert PinnoddsSSEClient._coerce_to_american(str(decimal_odds)) == american

    @pytest.mark.parametrize("value", [
        None, "", "abc", 0, 0.5, 1.0, -145, -110, True, False, float("inf"), float("nan"),
    ])
    def test_invalid_decimal_prices_are_rejected(self, value):
        assert PinnoddsSSEClient._coerce_to_american(value) is None

    @pytest.fixture
    def client(self, monkeypatch):
        monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: 1000.0)
        return PinnoddsSSEClient(sse_url="https://test.invalid/odds-drop")

    @pytest.mark.asyncio
    async def test_longshot_above_decimal_100_keeps_its_small_probability(self, client):
        await client._process_sse_data(json.dumps([_drop("home", 1.01), _drop("away", 101.0)]))
        event = client.get_latest_pipeline_event("1001", max_age_seconds=5)
        assert event["moneyline"] == {"home": -10000, "away": 10000}

        normalized = await PinnacleNormalizer()._process_odds(event, "1001")
        assert normalized is not None
        # Raw implied 0.990 + 0.0099; previously the longshot was priced at ~33%.
        assert normalized["fair_away_prob"] == pytest.approx(0.0099 / 1.0, abs=0.001)
        assert normalized["fair_home_prob"] == pytest.approx(0.990, abs=0.001)

    @pytest.mark.asyncio
    async def test_rest_snapshot_longshot_is_also_parsed_as_decimal(self, client):
        message = client._event_object_to_pipeline_message({
            "event_id": 1001, "sport_id": 3, "home": "Home team", "away": "Away team",
            "starts": "2026-09-03T12:00:00Z",
            "periods": {"num_0": {"money_line": {"home": 1.01, "away": 101.0}}},
        })
        assert message["moneyline"] == {"home": -10000, "away": 10000}


def _message(home, away, draw=None):
    moneyline = {"home": home, "away": away}
    if draw is not None:
        moneyline["draw"] = draw
    return {"moneyline": moneyline}


class TestPinnacleOverround:
    """Pinnacle books with an implausible overround are rejected."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("moneyline", [
        (-10000, 101),        # The misparsed longshot book: implied sum ~1.49
        (-300, -300),         # Both sides favourites: ~1.50
        (150, 150),           # Both sides underdogs: ~0.80
        (-200, 300, 400),     # Three-way summing to ~1.12
    ])
    async def test_out_of_range_overround_is_rejected(self, moneyline):
        normalizer = PinnacleNormalizer()
        assert await normalizer._process_odds(_message(*moneyline), "E") is None
        await normalizer._flush_thread_local_filtering_metrics()
        assert normalizer.filtering_metrics["overround_out_of_range"] == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize("moneyline", [
        (-110, -110),         # Standard ~4.8% margin
        (-150, 130),          # ~3.5%
        (100, 100),           # No-vig book
        (150, 250, 230),      # Three-way ~1.03
    ])
    async def test_normal_books_are_accepted(self, moneyline):
        normalized = await PinnacleNormalizer()._process_odds(_message(*moneyline), "E")
        assert normalized is not None
        probabilities = [normalized["fair_home_prob"], normalized["fair_away_prob"]]
        if normalized.get("fair_draw_prob") is not None:
            probabilities.append(normalized["fair_draw_prob"])
        assert sum(probabilities) == pytest.approx(1.0)

    @pytest.mark.asyncio
    async def test_overround_bounds_are_configurable(self):
        book = _message(-110, -110)  # ~1.048
        assert await PinnacleNormalizer(max_overround=1.04)._process_odds(book, "E") is None
        assert await PinnacleNormalizer(max_overround=1.05)._process_odds(book, "E") is not None
        assert await PinnacleNormalizer(min_overround=1.0)._process_odds(_message(105, 105), "E") is None


class TestMatchingTimezone:
    """Event dates must use actual timezone rules and fail without timezone data."""

    @pytest.mark.parametrize("timestamp,expected", [
        ("2026-03-01T04:30:00Z", "2026-02-28"),
        ("2026-03-08T04:30:00Z", "2026-03-07"),
        ("2026-03-09T04:30:00Z", "2026-03-09"),
        ("2026-11-01T04:30:00Z", "2026-11-01"),
        ("2026-11-02T04:30:00Z", "2026-11-01"),
        ("2026-11-30T04:30:00Z", "2026-11-29"),
    ])
    def test_eastern_game_dates_around_dst_transitions(self, timestamp, expected):
        normalizer = PinnacleNormalizer()
        _, date = normalizer._parse_timestamp_sync(timestamp)
        assert date == expected

    def test_normalizer_requires_timezone_data_at_startup(self, monkeypatch):
        monkeypatch.setattr("src.matching.normalizer.ZoneInfo", Mock(side_effect=ZoneInfoNotFoundError("missing")))
        with pytest.raises(RuntimeError, match="America/New_York.*install tzdata"):
            PinnacleNormalizer()

    @pytest.mark.parametrize("zone", ["America/New_York", "America/Los_Angeles"])
    def test_timestamp_conversion_never_substitutes_an_approximate_zone(self, monkeypatch, zone):
        monkeypatch.setattr("src.matching.normalizer.ZoneInfo", Mock(side_effect=ZoneInfoNotFoundError("missing")))
        with pytest.raises(RuntimeError, match="Timezone data unavailable"):
            PinnacleNormalizer._parse_timestamp_sync("2026-03-01T04:30:00Z", zone)

    def test_start_without_an_offset_is_rejected_rather_than_read_as_local_time(self):
        # astimezone() would read it in this machine's zone, so the game date
        # would depend on where the bot runs while the matcher reads it as UTC.
        with pytest.raises(ValueError, match="no UTC offset"):
            PinnacleNormalizer._parse_timestamp_sync("2026-10-01T05:00:00")

    def test_start_with_an_offset_is_converted_to_utc(self):
        starts, date = PinnacleNormalizer._parse_timestamp_sync("2026-10-01T07:00:00+02:00")
        assert starts.utcoffset().total_seconds() == 0 and starts.hour == 5
        assert date == "2026-10-01"

    def test_custom_timezone_uses_its_own_calendar_date(self):
        _, date = PinnacleNormalizer._parse_timestamp_sync("2026-05-12T06:30:00Z", "America/Los_Angeles")
        assert date == "2026-05-11"
