"""Pinnacle prices are parsed as decimal odds, including longshots above 100."""

import asyncio
import json
import time
import pytest
from src.matching.normalizer import PinnacleNormalizer
from src.pinnacle.sse import PinnoddsSSEClient


@pytest.mark.parametrize("decimal_odds,american", [
    (1.01, -10000), (1.5, -200), (2.0, 100), (2.5, 150),
    (51.0, 5000), (101.0, 10000), (151.0, 15000), (301.0, 30000),
])
def test_decimal_prices_convert_to_american_regardless_of_size(decimal_odds, american):
    assert PinnoddsSSEClient._coerce_to_american(decimal_odds) == american
    assert PinnoddsSSEClient._coerce_to_american(str(decimal_odds)) == american


@pytest.mark.parametrize("value", [
    None, "", "abc", 0, 0.5, 1.0, -145, -110, True, False, float("inf"), float("nan"),
])
def test_invalid_decimal_prices_are_rejected(value):
    assert PinnoddsSSEClient._coerce_to_american(value) is None


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: 1000.0)
    return PinnoddsSSEClient(sse_url="https://test.invalid/odds-drop")


def _drop(side, price):
    return {
        "alerted": time.time(), "id": 1001, "sport_id": 3,
        "home": "Home team", "away": "Away team",
        "starts": "2026-09-03T12:00:00Z", "sect": "Moneyline",
        "outcome": side, "to_price": price, "outcome_count": 2,
    }


@pytest.mark.asyncio
async def test_longshot_above_decimal_100_keeps_its_small_probability(client):
    await client._process_sse_data(json.dumps([_drop("home", 1.01), _drop("away", 101.0)]))
    event = client.get_latest_pipeline_event("1001", max_age_seconds=5)
    assert event["moneyline"] == {"home": -10000, "away": 10000}

    normalized = await PinnacleNormalizer()._process_odds(event, "1001")
    assert normalized is not None
    # Raw implied 0.990 + 0.0099; previously the longshot was priced at ~33%.
    assert normalized["fair_away_prob"] == pytest.approx(0.0099 / 1.0, abs=0.001)
    assert normalized["fair_home_prob"] == pytest.approx(0.990, abs=0.001)


@pytest.mark.asyncio
async def test_rest_snapshot_longshot_is_also_parsed_as_decimal(client):
    message = client._event_object_to_pipeline_message({
        "event_id": 1001, "sport_id": 3, "home": "Home team", "away": "Away team",
        "starts": "2026-09-03T12:00:00Z",
        "periods": {"num_0": {"money_line": {"home": 1.01, "away": 101.0}}},
    })
    assert message["moneyline"] == {"home": -10000, "away": 10000}
