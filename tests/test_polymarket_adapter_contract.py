"""The shared executor's supported adapter arguments are explicit."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from tests.polymarket_venue.trading_helpers import PM, client
from tests.polymarket_venue.trading_helpers import accepted


@pytest.mark.asyncio
@pytest.mark.parametrize("action,post_only,tif", [
    ("buy", False, "good_till_canceled"),
    ("buy", False, "fill_or_kill"),
    ("sell", False, "good_till_canceled"),
    ("sell", True, "immediate_or_cancel"),
    ("sell", True, "GTD"),
])
async def test_unsupported_tif_never_submits_or_tracks(action, post_only, tif):
    trading, gateway, now, *_ = client()
    result = await trading.create_order(PM, "yes", action, 10, yes_price=48,
        time_in_force=tif, post_only=post_only, expiration_ts=int(now[0]) + 5)
    assert result == {"error": "polymarket_unsupported_time_in_force", "not_submitted": True}
    assert gateway.posted == [] and trading.orders == {} and trading.uncertain == {}
    assert not trading._tasks


@pytest.mark.asyncio
async def test_non_limit_order_is_rejected_before_submission():
    trading, gateway, *_ = client()
    result = await trading.create_order(PM, "yes", "buy", 10, yes_price=48, order_type="market")
    assert result == {"error": "polymarket_unsupported_order_type", "not_submitted": True}
    assert gateway.posted == []


@pytest.mark.asyncio
@pytest.mark.parametrize("action,post_only,tif,expected", [
    ("buy", False, "immediate_or_cancel", "GTD"),
    ("sell", False, "immediate_or_cancel", "FAK"),
    ("sell", True, "good_till_canceled", "GTD"),
])
async def test_executor_tif_maps_to_existing_venue_policy(action, post_only, tif, expected):
    trading, gateway, now, *_ = client()
    gateway.responses.append(accepted("order", making="10" if action == "sell" else "4.8",
                                      taking="4.8" if action == "sell" else "10"))
    try:
        result = await trading.create_order(PM, "yes", action, 10, yes_price=48,
            time_in_force=tif, post_only=post_only, expiration_ts=int(now[0]) + 5)
        assert "order" in result
        assert gateway.posted[0]["order_type"] == expected
        assert bool(gateway.posted[0].get("post_only")) == post_only
    finally:
        tasks = list(trading._tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["closed", "canceled", "filled", None])
async def test_historical_status_is_rejected_before_account_read(status):
    trading, gateway, *_ = client()
    gateway.open_orders = AsyncMock()
    with pytest.raises(ValueError, match="only status='open'"):
        await trading.get_orders(status=status)
    gateway.open_orders.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", [0, -1, True, 1.5])
async def test_invalid_limit_is_rejected(limit):
    trading, gateway, *_ = client()
    gateway.open_orders = AsyncMock()
    with pytest.raises(ValueError, match="positive integer"):
        await trading.get_orders(limit=limit)
    gateway.open_orders.assert_not_awaited()


@pytest.mark.asyncio
async def test_order_filters_keep_pending_recovery_risk():
    trading, gateway, *_ = client()
    gateway.open = [{"id": "other", "asset_id": "other", "side": "BUY", "price": "0.5",
                     "original_size": "5", "size_matched": "0"}]
    gateway.responses.append(accepted("pending", status="delayed", making="0", taking="0", trade_ids=()))
    await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id="recover-me")
    all_orders = (await trading.get_orders())["orders"]
    assert len(all_orders) == 2
    filtered = (await trading.get_orders(ticker=PM, limit=1))["orders"]
    assert len(filtered) == 1
    assert filtered[0]["client_order_id"] == "recover-me" and filtered[0]["status"] == "pending"
    assert (await trading.get_orders(ticker="PM-absent"))["orders"] == []
