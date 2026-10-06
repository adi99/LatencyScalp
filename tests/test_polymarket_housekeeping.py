"""Bounded Polymarket client state, strict squad matching and the merged watermark."""

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.polymarket_venue.matcher import name_score
from src.venues.router import VenueRoutingClient, _as_of
from tests.test_polymarket_trading_e2e import accepted, trade
from tests.test_polymarket_uncertain_and_risk_key import _client, _stamped

PM = "PM-t-mav"


async def _finished_order(trading, gateway, now, order_id, trade_id):
    gateway.responses.append(accepted(order_id, trade_ids=(trade_id,)))
    await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id=f"c-{order_id}")
    trading.record_trade(_stamped(trade(trade_id, order_id), now[0]))
    assert trading.orders[order_id]["finished"]


@pytest.mark.asyncio
async def test_settled_orders_and_trades_are_dropped_after_retention():
    trading, gateway, now, fills, _, _ = _client(retention_seconds=600)
    await _finished_order(trading, gateway, now, "o1", "t1")
    trading.record_trade(_stamped(trade("t9", "foreign", status="CONFIRMED"), now[0]))  # untracked order
    trading.prune()
    assert "o1" in trading.orders and "t1" in trading.trades  # still within retention

    now[0] += 601
    await trading.poll_once()  # prunes: over a minute since the last prune
    assert trading.orders == {} and trading.trades == {} and trading._order_trades == {}
    assert set(trading._pruned) == {"t1", "t9"}

    # A 24h reconciliation read sees the trade again: not re-added or re-delivered.
    delivered = len(fills)
    gateway.trades_list = [_stamped(trade("t1", "o1"), now[0] - 601)]
    assert len((await trading.get_fills())["fills"]) == 1
    trading.record_trade(_stamped(trade("t1", "o1"), now[0] - 601))
    assert trading.trades == {} and len(fills) == delivered

    # Keys older than any read window are forgotten too.
    now[0] += trading.fills_lookback_seconds + 601
    trading.prune()
    assert trading._pruned == {}


@pytest.mark.asyncio
async def test_unsettled_unfinished_and_uncertain_state_is_kept():
    trading, gateway, now, _, _, _ = _client(retention_seconds=0)
    gateway.responses.append(accepted("o1", status="delayed", making="0", taking="0", trade_ids=()))
    await trading.create_order(PM, "yes", "buy", 10, yes_price=48)  # not finished
    await _finished_order(trading, gateway, now, "o2", "t2")
    trading.record_trade(_stamped(trade("t2", "o2", status="MINED"), now[0]))  # unsettled again
    trading.uncertain["c"] = {"asset_id": "t-mav", "created": now[0]}
    trading.record_trade(_stamped(trade("t3", "foreign"), now[0]))  # may be the uncertain order's
    now[0] += 1
    trading.prune()
    assert set(trading.orders) == {"o1", "o2"} and set(trading.trades) == {"t2", "t3"}


@pytest.mark.parametrize("pinnacle,polymarket,matches", [
    ("manchester united", "manchester city", False),
    ("leeds united", "leeds", True),
    ("arsenal", "arsenal w", False),
    ("arsenal w", "arsenal women", True),
    ("arsenal ladies", "arsenal women", True),
    ("arsenal u21", "arsenal", False),
    ("arsenal u21", "arsenal u23", False),
    ("arsenal u21", "arsenal u21 fc", True),
    ("real madrid ii", "real madrid", False),
    ("barcelona b", "barcelona", False),
    ("jong ajax", "ajax", False),
    ("dallas mavericks", "mavericks", True),
])
def test_squads_and_city_clubs_are_told_apart(pinnacle, polymarket, matches):
    assert (name_score(pinnacle, polymarket) >= 0.6) is matches


def test_unreadable_watermarks_are_detected():
    assert _as_of({"as_of_time": "2026-10-06T12:00:00Z"}) == datetime(2026, 10, 6, 12, tzinfo=timezone.utc).timestamp()
    assert _as_of({"as_of_time": "2026-10-06T12:00:00"}) == datetime(2026, 10, 6, 12, tzinfo=timezone.utc).timestamp()
    for bad in (None, {}, {"as_of_time": ""}, {"as_of_time": 5}, {"as_of_time": "soon"}):
        assert _as_of(bad) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("kalshi,polymarket,expected", [
    ({"as_of_time": "2026-10-06T12:00:00Z"}, {"as_of_time": "2026-10-06T11:00:00Z"}, "polymarket"),
    ({"as_of_time": "2026-10-06T10:00:00Z"}, {"as_of_time": "2026-10-06T11:00:00Z"}, "kalshi"),
    ({}, {"as_of_time": "2026-10-06T11:00:00Z"}, "kalshi"),
    ({"as_of_time": "2026-10-06T10:00:00Z"}, {"as_of_time": "garbage"}, "polymarket"),
])
async def test_merged_watermark_passes_on_an_unreadable_one(kalshi, polymarket, expected):
    router = VenueRoutingClient(
        SimpleNamespace(get_user_data_timestamp=AsyncMock(return_value=kalshi)),
        SimpleNamespace(get_user_data_timestamp=AsyncMock(return_value=polymarket)),
    )
    assert await router.get_user_data_timestamp() is {"kalshi": kalshi, "polymarket": polymarket}[expected]
