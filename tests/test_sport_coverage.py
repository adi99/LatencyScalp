"""Feed subscriptions must cover all supported sports without admitting handball."""

import time

import pytest

from src.matching.sports import DEFAULT_SPORTS_TO_MONITOR, PINNODDS_SPORTSMELD_SPORTS
from src.pinnacle.sports import resolve_pinnodds_sports
from src.pinnacle.sse import PinnoddsSSEClient


def test_default_subscriptions_cover_all_eight_sports():
    assert set(resolve_pinnodds_sports(DEFAULT_SPORTS_TO_MONITOR.split(","))) == set(PINNODDS_SPORTSMELD_SPORTS)
    assert resolve_pinnodds_sports(["VOLLEYBALL"]) == [14]


@pytest.mark.asyncio
@pytest.mark.parametrize("sport_id,label,accepted", [
    (14, None, True), (10, "Volleyball", True), (10, "Handball", False),
    (10, None, False), (15, "Handball", False),
])
async def test_volleyball_sse_subscription_separates_mixed_sport_drops(sport_id, label, accepted):
    client = PinnoddsSSEClient(sse_url="https://example.com/odds-drop", api_key="test")
    await client.subscribe(["VOLLEYBALL"])
    drop = {"id": 1, "sport_id": sport_id, "home": "Team A", "away": "Team B",
            "starts": 1790816400, "period": 0, "sect": "Moneyline", "outcome": "Home",
            "to_price": 2.0, "nvp": 2.0, "is_live": True, "outcome_count": 2}
    if label:
        drop["sport"] = label
    # Untimestamped events are rejected as stale; give the snapshot a source time.
    client._adapt_to_pipeline_messages({**drop, "event_id": 1, "alerted": time.time(),
        "periods": {"num_0": {"money_line": {"home": 2.0, "away": 2.0}}}})
    # Drops arrive through the adapter, which stamps their source time first.
    messages = client._adapt_to_pipeline_messages({**drop, "alerted": time.time()})
    message = messages[0] if messages else None
    assert (message is not None) is accepted
    if accepted:
        assert message["sport_id"] == 14
