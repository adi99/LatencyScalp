"""Polymarket maker exits rest as post-only GTD sells and are cancelled at their expiry."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from src.polymarket_venue.trading import ENTRY_EXPIRATION_SECONDS
from tests.test_maker_exits import _maker_monitor
from tests.test_live_exit_targets import _position
from tests.test_polymarket_trading_e2e import accepted, trade
from tests.test_polymarket_uncertain_and_risk_key import _client, _stamped

PM = "PM-t-mav"
RESTING = dict(status="live", making="0", taking="0", trade_ids=())


async def _drain(trading):
    while trading._tasks:
        await asyncio.gather(*list(trading._tasks))


async def _maker_sell(trading, gateway, response, *, expires_in=5):
    gateway.responses.append(response)
    return await trading.create_order(PM, "yes", "sell", 10, yes_price=50, client_order_id="x1",
                                      post_only=True, expiration_ts=int(trading.clock()) + expires_in)


@pytest.mark.asyncio
async def test_a_maker_exit_rests_as_a_post_only_gtd_sell():
    trading, gateway, now, _, updates, _ = _client()
    placed = await _maker_sell(trading, gateway, accepted("m1", **RESTING))
    posted = gateway.posted[0]
    assert posted["side"] == "SELL" and posted["post_only"] is True and posted["order_type"] == "GTD"
    # The CLOB needs a GTD expiry at least 3 minutes out; it is only a backstop.
    assert posted["expiration"] == int(now[0]) + ENTRY_EXPIRATION_SECONDS
    assert placed["order"]["status"] == "pending"
    order = trading.orders["m1"]
    assert not order["done"] and not order["cancel_rest"]  # a sell is not an entry remainder
    trading.handle_user_event({"type": "order", "payload": {"id": "m1", "status": "LIVE", "size_matched": "0"}})
    assert gateway.cancelled == []  # still resting
    for task in list(trading._tasks):
        task.cancel()


@pytest.mark.asyncio
async def test_an_unfilled_maker_exit_is_cancelled_at_its_expiry_and_finishes_at_once():
    trading, gateway, now, _, updates, _ = _client()
    gateway.get_order = AsyncMock(return_value={"status": "CANCELED", "size_matched": "0"})
    await _maker_sell(trading, gateway, accepted("m1", **RESTING), expires_in=0)
    await _drain(trading)
    assert gateway.cancelled == ["m1"]
    assert updates[-1]["msg"]["status"] == "canceled" and updates[-1]["msg"]["fill_count_fp"] == "0.00"


@pytest.mark.asyncio
async def test_cancelling_a_part_filled_maker_exit_reports_its_fills_without_the_settle_grace():
    # A stop loss cancels the resting exit: the position must be released at once.
    trading, gateway, now, fills, updates, _ = _client(settle_grace_seconds=30)
    await _maker_sell(trading, gateway, accepted("m1", **RESTING), expires_in=60)
    maker_fill = _stamped(trade("t1", "taker-order", side="BUY", size="4", price="0.50", trader_side="MAKER",
                                maker_orders=[{"order_id": "m1", "maker_address": "0xME", "asset_id": "t-mav",
                                               "side": "SELL", "matched_amount": "4", "price": "0.50"}]), now[0])
    gateway.trades_list = [maker_fill]
    gateway.get_order = AsyncMock(return_value={"status": "CANCELED", "size_matched": "4"})
    await trading.cancel_order("m1")
    assert updates[-1]["msg"]["status"] == "canceled" and updates[-1]["msg"]["fill_count_fp"] == "4.00"
    fill = fills[-1]["msg"]
    assert fill["count_fp"] == "4.00" and fill["is_taker"] is False and fill["fee_cost"] == "0"
    for task in list(trading._tasks):
        task.cancel()


@pytest.mark.asyncio
async def test_a_maker_exit_that_would_cross_is_not_submitted_and_not_an_account_fault():
    trading, gateway, _, _, _, errors = _client()
    placed = await _maker_sell(trading, gateway, {"ok": False, "code": "post_only_would_cross",
                                                  "message": "invalid post-only order: order crosses book"})
    assert placed["not_submitted"] and placed["rejected"] and errors == []
    assert trading._tasks == set()  # nothing to expire


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled,maker", [(True, True), (False, False)])
async def test_polymarket_exits_rest_only_with_their_own_switch(enabled, maker):
    # The Kalshi switch is on in both cases; Polymarket follows its own.
    monitor = _maker_monitor(58, 61)
    monitor.config.POLYMARKET_MAKER_EXITS_ENABLED = enabled
    monitor.position_targets["TEST:yes"]["ticker"] = PM
    result = await monitor._check_exit_conditions(_position(52))
    assert result.should_exit and result.reason == "convergence" and result.maker is maker
    assert result.exit_price == (60 if maker else 58)


@pytest.mark.asyncio
async def test_the_kalshi_switch_alone_never_enables_polymarket_maker_exits():
    monitor = _maker_monitor(58, 61)
    monitor.position_targets["TEST:yes"]["ticker"] = PM
    assert not (await monitor._check_exit_conditions(_position(52))).maker
