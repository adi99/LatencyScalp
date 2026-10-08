"""Polymarket entries rest as share-sized GTD orders whose remainder is cancelled at once."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from src.polymarket_venue.trading import ENTRY_EXPIRATION_SECONDS
from tests.test_polymarket_trading_e2e import accepted, trade
from tests.test_polymarket_uncertain_and_risk_key import _client, _stamped

PM = "PM-t-mav"


async def _drain(trading):
    while trading._tasks:
        await asyncio.gather(*list(trading._tasks))


async def _buy(trading, gateway, response, client_order_id="c1"):
    gateway.responses.append(response)
    return await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id=client_order_id)


@pytest.mark.asyncio
async def test_entries_post_gtd_and_exits_post_fak():
    trading, gateway, now, _, updates, _ = _client()
    await _buy(trading, gateway, accepted("o1"))  # fully filled at placement
    entry = gateway.posted[0]
    assert entry["order_type"] == "GTD" and entry["expiration"] == int(now[0]) + ENTRY_EXPIRATION_SECONDS
    assert trading.orders["o1"]["done"] and trading.orders["o1"]["matched"] == 10
    await _drain(trading)
    assert gateway.cancelled == []  # nothing left to cancel

    gateway.responses.append(accepted("o2", making="10", taking="4.80"))
    await trading.create_order(PM, "yes", "sell", 10, yes_price=48)
    assert gateway.posted[1]["order_type"] == "FAK" and gateway.posted[1]["expiration"] is None
    assert trading.orders["o2"]["done"] and not trading.orders["o2"]["cancel_rest"]


@pytest.mark.asyncio
@pytest.mark.parametrize("response,matched,status", [
    (accepted("o1", taking="4", trade_ids=("t1",)), "4", "canceled"),   # partial fill, rest resting
    (accepted("o1", status="live", making="0", taking="0", trade_ids=()), "0", "canceled"),  # nothing filled
])
async def test_the_remainder_is_cancelled_and_the_order_finishes_without_waiting(response, matched, status):
    trading, gateway, now, fills, updates, _ = _client()
    if matched != "0":
        gateway.trades_list = [_stamped(trade("t1", "o1", size=matched), now[0])]
    gateway.get_order = AsyncMock(return_value={"status": "CANCELED", "size_matched": matched})
    placed = await _buy(trading, gateway, response)
    assert placed["order"]["status"] == "pending" and not trading.orders["o1"]["done"]
    await _drain(trading)
    assert gateway.cancelled == ["o1"]
    assert updates[-1]["msg"]["status"] == status and updates[-1]["msg"]["fill_count_fp"] == f"{matched}.00"
    assert [fill["msg"]["count_fp"] for fill in fills] == ([f"{matched}.00"] if matched != "0" else [])


@pytest.mark.asyncio
async def test_a_delayed_entry_is_never_cancelled_during_its_delay():
    trading, gateway, now, _, _, _ = _client()
    await _buy(trading, gateway, accepted("o1", status="delayed", making="0", taking="0", trade_ids=()))
    trading.handle_user_event({"type": "order", "payload": {"id": "o1", "status": "DELAYED"}})
    await trading.poll_once()  # still inside the market's 1s delay
    await _drain(trading)
    assert gateway.cancelled == []

    # Matching ran after the delay: 6 of 10 filled, the rest now rests.
    gateway.get_order = AsyncMock(return_value={"status": "CANCELED", "size_matched": "6"})
    trading.handle_user_event({"type": "order", "payload": {"id": "o1", "status": "LIVE", "size_matched": "6"}})
    await _drain(trading)
    assert gateway.cancelled == ["o1"] and trading.orders["o1"]["matched"] == 6


@pytest.mark.asyncio
async def test_the_poll_cancels_a_resting_entry_the_stream_did_not_report():
    trading, gateway, now, _, _, _ = _client()
    await _buy(trading, gateway, accepted("o1", status="delayed", making="0", taking="0", trade_ids=()))
    now[0] += 1.6  # delay (1s) + 0.5s
    gateway.get_order = AsyncMock(return_value={"status": "LIVE", "size_matched": "0"})
    await trading.poll_once()
    await _drain(trading)
    assert gateway.cancelled == ["o1"]


@pytest.mark.asyncio
async def test_an_entry_unmatched_after_its_delay_rests_and_is_cancelled():
    # UNMATCHED: the delay ended without a match and the GTD order was placed on the book.
    trading, gateway, now, _, updates, _ = _client()
    await _buy(trading, gateway, accepted("o1", status="delayed", making="0", taking="0", trade_ids=()))
    gateway.get_order = AsyncMock(return_value={"status": "CANCELED", "size_matched": "0"})
    trading.handle_user_event({"type": "order", "payload": {"id": "o1", "status": "UNMATCHED", "size_matched": "0"}})
    assert not trading.orders["o1"]["finished"]  # still resting until the cancel lands
    await _drain(trading)
    assert gateway.cancelled == ["o1"]
    assert updates[-1]["msg"]["status"] == "canceled" and updates[-1]["msg"]["fill_count_fp"] == "0.00"


@pytest.mark.asyncio
async def test_the_poll_cancels_an_unmatched_entry_the_stream_did_not_report():
    trading, gateway, now, _, _, _ = _client()
    await _buy(trading, gateway, accepted("o1", status="delayed", making="0", taking="0", trade_ids=()))
    now[0] += 1.6  # delay (1s) + 0.5s
    gateway.get_order = AsyncMock(return_value={"status": "UNMATCHED", "size_matched": "0"})
    await trading.poll_once()
    await _drain(trading)
    assert gateway.cancelled == ["o1"]


@pytest.mark.asyncio
async def test_an_unmatched_fak_exit_is_killed_not_cancelled():
    trading, gateway, now, _, updates, _ = _client()
    gateway.responses.append(accepted("o2", status="delayed", making="0", taking="0", trade_ids=()))
    await trading.create_order(PM, "yes", "sell", 10, yes_price=48)
    trading.handle_user_event({"type": "order", "payload": {"id": "o2", "status": "UNMATCHED", "size_matched": "0"}})
    await _drain(trading)
    assert gateway.cancelled == []
    assert updates[-1]["msg"]["status"] == "canceled" and updates[-1]["msg"]["fill_count_fp"] == "0.00"


@pytest.mark.asyncio
async def test_a_recovered_unmatched_gtd_order_is_reported_open():
    trading, gateway, _, _, _, _ = _client()
    gateway.get_order = AsyncMock(return_value={"id": "o9", "asset_id": "t-mav", "side": "BUY", "price": "0.48",
                                                "original_size": "10", "size_matched": "0",
                                                "status": "UNMATCHED", "order_type": "GTD"})
    assert (await trading.get_order("o9"))["order"]["status"] == "resting"


@pytest.mark.asyncio
async def test_orders_follow_the_streamed_tick_size():
    trading, gateway, _, _, _, _ = _client()
    trading.tick_sizes["t-mav"] = 0.1  # tick_size_change after the catalog was read
    placed = await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id="c1")
    assert placed == {"error": "polymarket_price_off_tick_0.1", "not_submitted": True} and gateway.posted == []

    trading.tick_sizes["t-mav"] = 0.001
    await _buy(trading, gateway, accepted("o1"))
    assert len(gateway.posted) == 1


@pytest.mark.asyncio
async def test_failed_or_refused_cancels_are_retried_and_reported():
    trading, gateway, now, _, updates, errors = _client()
    gateway.cancel_order = AsyncMock(side_effect=RuntimeError("network"))
    await _buy(trading, gateway, accepted("o1", status="live", making="0", taking="0", trade_ids=()))
    await _drain(trading)
    assert errors[-1]["kind"] == "remainder_cancel_failed" and not trading.orders["o1"]["cancel_sent"]

    # The order filled completely before the cancel landed: nothing to cancel.
    gateway.cancel_order = AsyncMock(return_value={"canceled": [], "not_canceled": {"o1": "matched"}})
    trading._request_cancel_rest("o1")
    await _drain(trading)
    assert not trading.orders["o1"]["done"] and not trading.orders["o1"]["cancel_sent"]
    now[0] += 2
    gateway.get_order = AsyncMock(return_value={"status": "MATCHED", "size_matched": "10"})
    gateway.trades_list = [_stamped(trade("t1", "o1"), now[0])]
    await trading.poll_once()
    assert updates[-1]["msg"]["status"] == "executed"


@pytest.mark.asyncio
async def test_a_cancel_without_a_readable_count_settles_on_trades_after_the_grace():
    trading, gateway, now, _, updates, _ = _client(settle_grace_seconds=30)
    await _buy(trading, gateway, accepted("o1", status="live", making="0", taking="0", trade_ids=()))
    await _drain(trading)  # cancelled; get_order has no record
    assert trading.orders["o1"]["done"] and trading.orders["o1"]["matched"] is None
    now[0] += 30
    await trading.poll_once()
    assert updates[-1]["msg"]["status"] == "canceled" and updates[-1]["msg"]["fill_count_fp"] == "0.00"


def test_cancel_requests_without_an_event_loop_are_left_for_the_poll():
    trading, _, now, _, _, _ = _client()
    trading.orders["o1"] = {"order_id": "o1", "cancel_rest": True, "done": False, "cancel_sent": False}
    trading._request_cancel_rest("o1")
    assert trading.orders["o1"]["cancel_sent"] is False
    trading._request_cancel_rest("missing")  # unknown orders are ignored
