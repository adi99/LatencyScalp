"""Polymarket trading: orders, exits, rejections and recovery."""
import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from polymarket.errors import (
    AutoCancelDailyLimitError,
    ConnectionLostError,
    RateLimitError,
    RequestRejectedError,
    TransportError,
)
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from src.polymarket_venue.catalog import parse_games, PolymarketCatalog
from src.polymarket_venue.market_index import PolymarketMarketIndex
from src.polymarket_venue.trading import (
    ENTRY_EXPIRATION_SECONDS,
    _definitive_rejection,
    PolymarketTradingClient,
)
from src.polymarket_venue.venue import PolymarketVenue
from src.venues.router import VenueRoutingClient
from src.venues.tickers import is_polymarket_order_id
from tests.strategy.exit_monitor.exit_rules_helpers import _position
from tests.main.orchestration_helpers import _bot
from tests.strategy.exit_monitor.exit_orders_helpers import _maker_monitor
from tests.polymarket_venue.trading_helpers import (
    FakeGateway,
    NOW,
    PM,
    TICKER,
    _buy,
    _client,
    _drain,
    _stamped,
    accepted,
    client,
    market,
    stack,
    trade,
    until,
)


class TestPolymarketEntryOrders:
    """Polymarket entries rest as share-sized GTD orders whose remainder is cancelled at once."""

    @pytest.mark.asyncio
    async def test_entries_post_gtd_and_exits_post_fak(self):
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
    async def test_the_remainder_is_cancelled_and_the_order_finishes_without_waiting(self, response, matched, status):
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
    async def test_a_delayed_entry_is_never_cancelled_during_its_delay(self):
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
    async def test_the_poll_cancels_a_resting_entry_the_stream_did_not_report(self):
        trading, gateway, now, _, _, _ = _client()
        await _buy(trading, gateway, accepted("o1", status="delayed", making="0", taking="0", trade_ids=()))
        now[0] += 1.6  # delay (1s) + 0.5s
        gateway.get_order = AsyncMock(return_value={"status": "LIVE", "size_matched": "0"})
        await trading.poll_once()
        await _drain(trading)
        assert gateway.cancelled == ["o1"]

    @pytest.mark.asyncio
    async def test_an_entry_unmatched_after_its_delay_rests_and_is_cancelled(self):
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
    async def test_the_poll_cancels_an_unmatched_entry_the_stream_did_not_report(self):
        trading, gateway, now, _, _, _ = _client()
        await _buy(trading, gateway, accepted("o1", status="delayed", making="0", taking="0", trade_ids=()))
        now[0] += 1.6  # delay (1s) + 0.5s
        gateway.get_order = AsyncMock(return_value={"status": "UNMATCHED", "size_matched": "0"})
        await trading.poll_once()
        await _drain(trading)
        assert gateway.cancelled == ["o1"]

    @pytest.mark.asyncio
    async def test_an_unmatched_fak_exit_is_killed_not_cancelled(self):
        trading, gateway, now, _, updates, _ = _client()
        gateway.responses.append(accepted("o2", status="delayed", making="0", taking="0", trade_ids=()))
        await trading.create_order(PM, "yes", "sell", 10, yes_price=48)
        trading.handle_user_event({"type": "order", "payload": {"id": "o2", "status": "UNMATCHED", "size_matched": "0"}})
        await _drain(trading)
        assert gateway.cancelled == []
        assert updates[-1]["msg"]["status"] == "canceled" and updates[-1]["msg"]["fill_count_fp"] == "0.00"

    @pytest.mark.asyncio
    async def test_a_recovered_unmatched_gtd_order_is_reported_open(self):
        trading, gateway, _, _, _, _ = _client()
        gateway.get_order = AsyncMock(return_value={"id": "o9", "asset_id": "t-mav", "side": "BUY", "price": "0.48",
                                                    "original_size": "10", "size_matched": "0",
                                                    "status": "UNMATCHED", "order_type": "GTD"})
        assert (await trading.get_order("o9"))["order"]["status"] == "resting"

    @pytest.mark.asyncio
    async def test_orders_follow_the_streamed_tick_size(self):
        trading, gateway, _, _, _, _ = _client()
        trading.tick_sizes["t-mav"] = 0.1  # tick_size_change after the catalog was read
        placed = await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id="c1")
        assert placed == {"error": "polymarket_price_off_tick_0.1", "not_submitted": True} and gateway.posted == []

        trading.tick_sizes["t-mav"] = 0.001
        await _buy(trading, gateway, accepted("o1"))
        assert len(gateway.posted) == 1

    @pytest.mark.asyncio
    async def test_failed_or_refused_cancels_are_retried_and_reported(self):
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
    async def test_a_cancel_without_a_readable_count_settles_on_trades_after_the_grace(self):
        trading, gateway, now, _, updates, _ = _client(settle_grace_seconds=30)
        await _buy(trading, gateway, accepted("o1", status="live", making="0", taking="0", trade_ids=()))
        await _drain(trading)  # cancelled; get_order has no record
        assert trading.orders["o1"]["done"] and trading.orders["o1"]["matched"] is None
        now[0] += 30
        await trading.poll_once()
        assert updates[-1]["msg"]["status"] == "canceled" and updates[-1]["msg"]["fill_count_fp"] == "0.00"

    def test_cancel_requests_without_an_event_loop_are_left_for_the_poll(self):
        trading, _, now, _, _, _ = _client()
        trading.orders["o1"] = {"order_id": "o1", "cancel_rest": True, "done": False, "cancel_sent": False}
        trading._request_cancel_rest("o1")
        assert trading.orders["o1"]["cancel_sent"] is False
        trading._request_cancel_rest("missing")  # unknown orders are ignored


RESTING = dict(status="live", making="0", taking="0", trade_ids=())


async def _maker_sell(trading, gateway, response, *, expires_in=5):
    gateway.responses.append(response)
    return await trading.create_order(PM, "yes", "sell", 10, yes_price=50, client_order_id="x1",
                                      post_only=True, expiration_ts=int(trading.clock()) + expires_in)


class TestPolymarketMakerExits:
    """Polymarket maker exits rest as post-only GTD sells and are cancelled at their expiry."""

    @pytest.mark.asyncio
    async def test_a_maker_exit_rests_as_a_post_only_gtd_sell(self):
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
    async def test_an_unfilled_maker_exit_is_cancelled_at_its_expiry_and_finishes_at_once(self):
        trading, gateway, now, _, updates, _ = _client()
        gateway.get_order = AsyncMock(return_value={"status": "CANCELED", "size_matched": "0"})
        await _maker_sell(trading, gateway, accepted("m1", **RESTING), expires_in=0)
        await _drain(trading)
        assert gateway.cancelled == ["m1"]
        assert updates[-1]["msg"]["status"] == "canceled" and updates[-1]["msg"]["fill_count_fp"] == "0.00"

    @pytest.mark.asyncio
    async def test_cancelling_a_part_filled_maker_exit_reports_its_fills_without_the_settle_grace(self):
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
    async def test_a_maker_exit_that_would_cross_is_not_submitted_and_not_an_account_fault(self):
        trading, gateway, _, _, _, errors = _client()
        placed = await _maker_sell(trading, gateway, {"ok": False, "code": "post_only_would_cross",
                                                      "message": "invalid post-only order: order crosses book"})
        assert placed["not_submitted"] and placed["rejected"] and errors == []
        assert trading._tasks == set()  # nothing to expire

    @pytest.mark.asyncio
    @pytest.mark.parametrize("enabled,maker", [(True, True), (False, False)])
    async def test_polymarket_exits_rest_only_with_their_own_switch(self, enabled, maker):
        # The Kalshi switch is on in both cases; Polymarket follows its own.
        monitor = _maker_monitor(58, 61)
        monitor.config.POLYMARKET_MAKER_EXITS_ENABLED = enabled
        monitor.position_targets["TEST:yes"]["ticker"] = PM
        result = await monitor._check_exit_conditions(_position(52))
        assert result.should_exit and result.reason == "convergence" and result.maker is maker
        assert result.exit_price == (60 if maker else 58)

    @pytest.mark.asyncio
    async def test_the_kalshi_switch_alone_never_enables_polymarket_maker_exits(self):
        monitor = _maker_monitor(58, 61)
        monitor.position_targets["TEST:yes"]["ticker"] = PM
        assert not (await monitor._check_exit_conditions(_position(52))).maker


# --- pausing for exchange restrictions -----------------------------------------

def _refuse(gateway, error):
    gateway.place_order = AsyncMock(side_effect=error)


class TestPolymarketOrderRejections:
    """Order posts the CLOB refused are not submitted; only unknown outcomes stay uncertain."""

    @pytest.mark.parametrize("error,expected", [
        (RequestRejectedError("not enough balance / allowance", status=400), ("http_400", False)),
        (RequestRejectedError("'0xabc' address in closed only mode", status=400), ("http_400", False)),
        (RequestRejectedError("Unauthorized", status=401), ("http_401", False)),
        (RequestRejectedError("order not found", status=404), ("http_404", False)),
        (AutoCancelDailyLimitError("limit", status=400), ("http_400", False)),  # subclasses count too
        (RequestRejectedError("Too Early", status=425), ("restricted_restarting", True)),
        (RequestRejectedError("restarting", status=425, restriction="restarting"), ("restricted_restarting", True)),
        (RequestRejectedError("Too Many Requests", status=429), ("restricted_rate_limited", True)),
        (RequestRejectedError("post-only mode", status=503, restriction="post_only"), ("restricted_post_only", True)),
        (RequestRejectedError("cancel-only", status=503, restriction="cancel_only"), ("restricted_cancel_only", True)),
        (RequestRejectedError("Service Unavailable", status=503), ("unavailable", True)),
        (RequestRejectedError("order timed out", status=500), ("order_timed_out", True)),
        # A maker exit the book moved through: expected, not an account fault.
        (RequestRejectedError("invalid post-only order: order crosses book", status=400),
         ("post_only_would_cross", True)),
        (RateLimitError("slow down", retry_after=2), ("rate_limited", True)),
    ])
    def test_refusals_are_definitive(self, error, expected):
        assert _definitive_rejection(error) == expected

    @pytest.mark.parametrize("error", [
        RequestRejectedError("Internal Server Error", status=500),  # outcome unknown
        RequestRejectedError("Bad Gateway", status=502),
        RequestRejectedError("Request Timeout", status=408),
        TransportError("connection reset"),
        ConnectionLostError("closed", code=1006, reason=""),
        TimeoutError("network"),
        RuntimeError("anything else"),
    ])
    def test_unknown_outcomes_are_not_definitive(self, error):
        assert _definitive_rejection(error) is None

    @pytest.mark.asyncio
    async def test_a_refused_entry_is_not_submitted_and_leaks_nothing(self):
        trading, gateway, _, _, _, errors = _client()
        gateway.place_order = AsyncMock(side_effect=RequestRejectedError("not enough balance / allowance", status=400))
        result = await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id="c1")
        assert result["not_submitted"] and result["rejected"] and result["error"].startswith("polymarket_http_400")
        assert trading.uncertain == {} and trading.orders == {}
        assert [e["kind"] for e in errors] == ["order_rejected"]  # an account fault reaches the kill switch
        assert trading.stats["rejected_http_400"] == 1

    @pytest.mark.asyncio
    async def test_exchange_restrictions_refuse_exits_without_alarming_the_kill_switch(self):
        trading, gateway, _, _, _, errors = _client()
        gateway.place_order = AsyncMock(
            side_effect=RequestRejectedError("post-only mode", status=503, restriction="post_only"),
        )
        result = await trading.create_order(PM, "yes", "sell", 10, yes_price=48, client_order_id="x1")
        assert result["not_submitted"] and result["error"].startswith("polymarket_restricted_post_only")
        assert trading.uncertain == {} and errors == []

    @pytest.mark.asyncio
    async def test_unknown_outcomes_are_still_tracked_as_uncertain(self):
        trading, gateway, _, _, _, errors = _client()
        gateway.place_order = AsyncMock(side_effect=RequestRejectedError("Internal Server Error", status=500))
        with pytest.raises(RequestRejectedError):
            await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id="c1")
        assert "c1" in trading.uncertain and errors[-1]["kind"] == "order_submission_failed"

    @pytest.mark.asyncio
    async def test_post_only_mode_pauses_entries_and_honours_retry_after_for_exits(self):
        trading, gateway, now, _, _, _ = _client()
        _refuse(gateway, RequestRejectedError("post-only mode", status=503, restriction="post_only", retry_after=79))
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
        calls = gateway.place_order.await_count

        # Within Retry-After nothing is sent, entries or exits.
        paused = await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
        exit_ = await trading.create_order(PM, "yes", "sell", 10, yes_price=48)
        assert paused["error"] == exit_["error"] == "polymarket_paused_restricted_post_only"
        assert paused["not_submitted"] and gateway.place_order.await_count == calls

        now[0] += 80  # past Retry-After: both may go again
        gateway.responses.append({"ok": True, "order_id": "o1", "status": "matched", "making_amount": 0,
                                  "taking_amount": 0, "trade_ids": []})
        gateway.place_order = AsyncMock(side_effect=lambda **order: gateway.responses.pop(0))
        assert "order" in await trading.create_order(PM, "yes", "sell", 10, yes_price=48)
        assert trading.stats["paused_restricted_post_only"] == 1

    @pytest.mark.asyncio
    async def test_without_retry_after_only_entries_wait_the_default(self):
        trading, gateway, now, _, _, _ = _client()
        _refuse(gateway, RequestRejectedError("Too Early", status=425))  # engine restarting
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
        assert (await trading.create_order(PM, "yes", "buy", 10, yes_price=48))["error"] == \
            "polymarket_paused_restricted_restarting"
        exit_ = await trading.create_order(PM, "yes", "sell", 10, yes_price=48)  # exits keep trying
        assert exit_["error"].startswith("polymarket_restricted_restarting") and gateway.place_order.await_count == 2
        now[0] += 10
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
        assert gateway.place_order.await_count == 3  # the default 10s pause is over

    @pytest.mark.asyncio
    @pytest.mark.parametrize("error", [
        RequestRejectedError("not enough balance / allowance", status=400),  # account fault: the kill switch handles it
        RequestRejectedError("order timed out", status=500),  # a burst; resubmit at once
    ])
    async def test_other_refusals_do_not_pause(self, error):
        trading, gateway, _, _, _, _ = _client()
        _refuse(gateway, error)
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
        assert gateway.place_order.await_count == 2

    @pytest.mark.asyncio
    async def test_a_shorter_restriction_never_shortens_a_longer_pause(self):
        trading, gateway, now, _, _, _ = _client()
        _refuse(gateway, RequestRejectedError("post-only mode", status=503, restriction="post_only"))
        await trading.create_order(PM, "yes", "sell", 10, yes_price=48)  # entries paused 120s by default
        _refuse(gateway, RateLimitError("slow", retry_after=1))
        await trading.create_order(PM, "yes", "sell", 10, yes_price=48)
        now[0] += 60
        assert (await trading.create_order(PM, "yes", "buy", 10, yes_price=48))["error"] ==         "polymarket_paused_restricted_post_only"  # still named for the longer pause
        _refuse(gateway, RateLimitError("slow", retry_after=0))  # no usable Retry-After: default only
        now[0] += 61
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
        assert gateway.place_order.await_count == 1


def stamped(trade_row, epoch):
    return {**trade_row, "matched_at": datetime.fromtimestamp(epoch, timezone.utc)}


class TestPolymarketTradingRecovery:
    """Polymarket trading client: recovery polling, account reads and order edge cases."""

    @pytest.mark.asyncio
    async def test_poll_finishes_a_delayed_order_from_trades_when_the_stream_is_silent(self):
        trading, gateway, now, fills, updates, _ = client()
        gateway.responses.append(accepted("o1", status="delayed", making="0", taking="0", trade_ids=()))
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id="c1")
        await trading.poll_once()  # inside the sports delay: nothing to do yet
        assert not trading.orders["o1"]["done"]
        now[0] += 5
        gateway.trades_list = [stamped(trade("t1", "o1", size="7"), now[0] - 1)]
        await trading.poll_once()
        assert [fill["msg"]["count_fp"] for fill in fills] == ["7.00"]
        assert not updates  # the CLOB forgot it: trades get a grace period before it finishes
        now[0] += trading.settle_grace_seconds
        await trading.poll_once()
        assert fills[0]["msg"]["client_order_id"] == "c1" and fills[0]["msg"]["fee_cost"]
        assert updates[-1]["msg"]["status"] == "canceled" and updates[-1]["msg"]["fill_count_fp"] == "7.00"
        assert (await trading.get_order("o1"))["order"]["status"] == "canceled"

    @pytest.mark.asyncio
    async def test_poll_uses_the_remote_order_and_settles_stuck_trades(self):
        trading, gateway, now, fills, updates, errors = client(settlement_alert_seconds=60)
        gateway.responses.append(accepted("o2", status="delayed", making="0", taking="0", trade_ids=()))
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
        now[0] += 10
        gateway.get_order = AsyncMock(return_value={"status": "LIVE"})
        await trading.poll_once()
        assert not trading.orders["o2"]["done"]
        gateway.get_order = AsyncMock(return_value={"status": "MATCHED", "size_matched": "10"})
        gateway.trades_list = [stamped(trade("t2", "o2", status="MINED"), now[0])]
        await trading.poll_once()
        assert trading.orders["o2"]["done"] and not fills
        now[0] += 61
        await trading.poll_once()
        assert errors and errors[0]["kind"] == "settlement_delayed"
        gateway.trades_list = [stamped(trade("t2", "o2"), now[0] - 61)]
        await trading.poll_once()
        assert len(fills) == 1 and updates[-1]["msg"]["status"] == "executed"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("observed", ["0", "9.5"])
    @pytest.mark.parametrize("late_status", ["CONFIRMED", "FAILED"])
    async def test_poll_preserves_known_matches_until_missing_trades_arrive(self, observed, late_status):
        trading, gateway, now, fills, updates, errors = client(settlement_alert_seconds=30)
        gateway.responses.append(accepted("o3", taking="10", trade_ids=("t3",)))
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
        if Decimal(observed):
            trading.record_trade(stamped(trade("t3", "o3", size=observed), now[0]))
        assert not trading.orders["o3"]["finished"]
        now[0] += 31
        await trading.poll_once()
        await trading.poll_once()
        assert not trading.orders["o3"]["finished"]
        assert trading.orders["o3"]["matched"] == Decimal("10")
        assert not updates
        assert (await trading.get_order("o3"))["order"]["status"] == "pending"
        assert len(errors) == 1 and errors[0]["kind"] == "settlement_delayed"

        missing = str(Decimal("10") - Decimal(observed))
        gateway.trades_list = [stamped(trade("late", "o3", size=missing, status=late_status), now[0] - 31)]
        await trading.poll_once()
        expected = Decimal("10") if late_status == "CONFIRMED" else Decimal(observed)
        assert trading.orders["o3"]["finished"]
        assert trading.orders["o3"]["matched"] == Decimal("10")
        assert Decimal(updates[-1]["msg"]["fill_count_fp"]) == expected
        assert sum(Decimal(fill["msg"]["count_fp"]) for fill in fills) == expected

    @pytest.mark.asyncio
    async def test_prefixed_trade_statuses_settle_like_plain_ones(self):
        # TypeScript-shaped payloads spell statuses TRADE_STATUS_*
        # (https://docs.polymarket.com/trading/realtime-order-updates).
        trading, gateway, now, fills, _, errors = client()
        gateway.responses.append(accepted("o6", trade_ids=("t6", "t7")))
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
        trading.record_trade(stamped(trade("t6", "o6", size="4", status="TRADE_STATUS_MINED"), now[0]))
        assert not fills
        trading.record_trade(stamped(trade("t6", "o6", size="4", status="TRADE_STATUS_CONFIRMED"), now[0]))
        assert [fill["msg"]["count_fp"] for fill in fills] == ["4.00"]
        trading.record_trade(stamped(trade("t7", "o7", size="6", status="trade_status_failed"), now[0]))
        assert len(fills) == 1 and not errors

    @pytest.mark.asyncio
    async def test_failed_trade_after_delivery_alerts_and_maker_fills_are_recognised(self):
        trading, gateway, now, fills, _, errors = client(fill_status="MINED")
        gateway.responses.append(accepted("o4", trade_ids=("t4",)))
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
        trading.record_trade(stamped(trade("t4", "o4", status="MINED"), now[0]))
        trading.record_trade(stamped(trade("t4", "o4", status="FAILED"), now[0]))
        assert len(fills) == 1 and errors[-1]["kind"] == "delivered_trade_failed"
        maker = {**trade("t5", "someone-else", side="BUY"), "trader_side": "MAKER", "maker_orders": [
            {"order_id": "m1", "maker_address": "0xme", "matched_amount": "3", "price": "0.47",
             "side": "SELL", "asset_id": "t-mav"},
            {"order_id": "m2", "maker_address": "0xother", "matched_amount": "3", "price": "0.47", "side": "SELL"}]}
        trading.record_trade(stamped(maker, now[0]))
        assert fills[-1]["msg"]["trade_id"] == "t5:m1" and fills[-1]["msg"]["is_taker"] is False
        assert fills[-1]["msg"]["fee_cost"] == "0" and fills[-1]["msg"]["outcome_side"] == "no"

    @pytest.mark.asyncio
    async def test_account_reads_use_kalshi_shapes(self):
        trading, gateway, now, _, _, _ = client()
        gateway.positions_list = [
            {"asset_id": "t-mav", "current_size": Decimal("10"), "entry_cost_usdc": Decimal("0"),
             "avg_price": Decimal("0.5"), "current_value": Decimal("6"), "last_event_at": None},
            {"asset_id": "dust", "current_size": Decimal("0.004")},
            {"asset_id": "flat", "current_size": Decimal("0")},
        ]
        positions = (await trading.get_positions())["positions"]
        assert positions == [{"ticker": PM, "position_fp": "10.00", "market_exposure_dollars": "5.0",
                              "last_updated_ts": 0, "venue": "polymarket", "current_value_dollars": "6"}]
        assert (await trading.get_positions("PM-other"))["positions"] == []
        balance = await trading.get_balance()
        assert balance == {"balance": 10000.0, "portfolio_value": 600.0}
        gateway.open = [{"id": "r1", "asset_id": "t-mav", "side": "SELL", "original_size": "5", "size_matched": "2",
                         "price": "0.6", "created_at": datetime.now(timezone.utc)}]
        gateway.responses.append(accepted("o6", status="delayed", making="0", taking="0", trade_ids=()))
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id="c6")
        orders = (await trading.get_orders())["orders"]
        assert orders[0]["remaining_count_fp"] == "3.00" and orders[0]["book_side"] == "ask"
        assert orders[1]["client_order_id"] == "c6" and orders[1]["status"] == "pending"
        gateway.trades_list = [stamped(trade("t6", "o6"), now[0]), stamped(trade("t7", "o6", status="MATCHED"), now[0])]
        fills = (await trading.get_fills(limit=10))["fills"]
        assert [fill["trade_id"] for fill in fills] == ["t6"]
        assert (await trading.get_fills(order_id="other"))["fills"] == []
        assert (await trading.get_order("unknown"))["order"]["status"] == "unknown"
        gateway.get_order = AsyncMock(return_value={"id": "r1", "asset_id": "t-mav", "side": "SELL",
                                                    "original_size": "5", "size_matched": "0", "price": "0.6"})
        assert (await trading.get_order("r1"))["order"]["status"] == "resting"
        cancelled = await trading.cancel_order("o6")
        assert cancelled["order"]["order_id"] == "o6" and trading.orders["o6"]["done"]
        assert (await trading.cancel_order("zzz"))["order"]["status"] == "pending"
        assert (await trading.cancel_all_resting_orders()) == {"cancelled": ["x"], "failed": [{"order_id": "y", "error": "gone"}]}
        as_of = datetime.fromisoformat((await trading.get_user_data_timestamp())["as_of_time"]).timestamp()
        assert as_of < now[0]
        assert trading.get_rate_limit_stats() == dict(trading.stats)

    @pytest.mark.asyncio
    async def test_order_guards_and_uncertain_submissions(self):
        trading, gateway, _, _, _, errors = client()
        assert (await trading.create_order(PM, "no", "buy", 10, yes_price=48))["error"] == "yes_only_entries"
        assert (await trading.create_order(PM, "no", "sell", 10, yes_price=48))["error"] == "yes_only_orders"
        assert (await trading.create_order(PM, "yes", "hold", 10, yes_price=48))["not_submitted"]
        # Only maker exits rest: post-only buys and non-expiring post-only sells are refused.
        assert (await trading.create_order(PM, "yes", "buy", 10, yes_price=48, post_only=True,
                                           expiration_ts=1))["error"] == "polymarket_post_only_must_be_expiring_sell"
        assert (await trading.create_order(PM, "yes", "sell", 10, yes_price=48, post_only=True))["error"] == \
            "polymarket_post_only_must_be_expiring_sell"
        assert (await trading.create_order(PM, "yes", "buy", 10.001, yes_price=48))["not_submitted"]
        assert (await trading.create_order(PM, "yes", "buy", 10, yes_price=48.5))["error"].startswith("polymarket_price_off_tick")
        assert (await trading.create_order(PM, "yes", "buy", 10, no_price=100))["error"] == "polymarket_price_out_of_range"
        assert (await trading.create_order("PM-unknown", "yes", "buy", 10, yes_price=48))["error"] == \
            "polymarket_market_not_indexed"
        trading.order_submission_validator = AsyncMock(return_value="stale_signal")
        assert (await trading.create_order(PM, "yes", "buy", 10, yes_price=48))["error"] == "stale_signal"
        trading.order_submission_validator = None
        tracker = Mock(prepare_attempt=AsyncMock(side_effect=RuntimeError("disk")))
        trading.latency_tracker = tracker
        assert (await trading.create_order(PM, "yes", "buy", 10, yes_price=48))["error"] == "latency_intent_persistence_failed"
        tracker.prepare_attempt = AsyncMock()

        class UserInputError(Exception):
            pass

        gateway.place_order = AsyncMock(side_effect=UserInputError("bad tick"))
        assert (await trading.create_order(PM, "yes", "buy", 10, yes_price=48))["error"].startswith("polymarket_invalid_order")
        gateway.place_order = AsyncMock(side_effect=TimeoutError("network"))
        with pytest.raises(TimeoutError):
            await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
        assert errors[-1]["kind"] == "order_submission_failed"
        tracker.stage.assert_any_call(None, "http_attempt_failed", attempt=1, error_type="TimeoutError")


ORDER = "0x" + "ab" * 32


KALSHI_ORDER = "5f0c8a3e-1d2b-4c6f-9a7e-2b8d4e6f1a3c"


def _restarted_client(**kwargs):
    gateway = FakeGateway()
    return PolymarketTradingClient(gateway, PolymarketMarketIndex(), **kwargs), gateway


def _remote(**values):
    return {"id": ORDER, "asset_id": "t-mav", "side": "BUY", "original_size": "10", "price": "0.48",
            "created_at": datetime.now(timezone.utc).isoformat(), **values}


def _venue(*, ready=True):
    catalog = PolymarketCatalog()
    if ready:
        catalog.load(parse_games([market()]))
    index = PolymarketMarketIndex()
    stream = SimpleNamespace(subscribe=AsyncMock(return_value=[]), max_game_hours=5.0,
                             books=SimpleNamespace(on_market_event=lambda callback: None),
                             clock=lambda: datetime.now(timezone.utc))
    return PolymarketVenue(
        catalog=catalog, stream=stream, matcher=None, index=index, books=None,
        market_index=None, orderbook_manager=None, trading=None, live=False,
    )


class TestPolymarketRestartRecovery:
    """Polymarket positions and orders that outlive the process that opened them."""

    def test_order_id_format_identifies_the_venue(self):
        assert is_polymarket_order_id(ORDER)
        assert not is_polymarket_order_id(KALSHI_ORDER)
        assert not is_polymarket_order_id("0x" + "ab" * 31)
        assert not is_polymarket_order_id(None)

    @pytest.mark.asyncio
    async def test_orders_from_before_a_restart_route_to_polymarket(self):
        trading = PolymarketTradingClient(FakeGateway(), PolymarketMarketIndex())
        kalshi = SimpleNamespace(get_order=AsyncMock(return_value={"order": {}}), cancel_order=AsyncMock())
        polymarket = SimpleNamespace(
            owns_order=trading.owns_order, get_order=AsyncMock(return_value={"order": {"order_id": ORDER}}),
            cancel_order=AsyncMock(return_value={"order": {}}),
        )
        router = VenueRoutingClient(kalshi, polymarket)
        await router.get_order(ORDER)
        await router.cancel_order(ORDER)
        polymarket.get_order.assert_awaited_once_with(ORDER)
        polymarket.cancel_order.assert_awaited_once_with(ORDER)
        await router.get_order(KALSHI_ORDER)
        kalshi.get_order.assert_awaited_once_with(KALSHI_ORDER)

    @pytest.mark.asyncio
    async def test_recovered_order_reports_its_settled_fill_count(self):
        trading, gateway = _restarted_client()
        gateway.get_order = AsyncMock(return_value=_remote(status="MATCHED", size_matched="10"))
        gateway.trades_list = [trade("t1", ORDER, size="6"), trade("t2", ORDER, size="4")]
        order = (await trading.get_order(ORDER))["order"]
        assert order["status"] == "executed" and order["fill_count_fp"] == "10.00"
        assert order["ticker"] == PM and order["ts_ms"] > 0

        gateway.trades_list = [trade("t1", ORDER, size="6"), trade("t2", ORDER, size="4", status="FAILED")]
        order = (await trading.get_order(ORDER))["order"]
        assert order["status"] == "canceled" and order["fill_count_fp"] == "6.00"

    @pytest.mark.asyncio
    async def test_recovered_order_stays_pending_until_its_trades_settle(self):
        trading, gateway = _restarted_client()
        gateway.get_order = AsyncMock(return_value=_remote(status="MATCHED", size_matched="10"))
        gateway.trades_list = [trade("t1", ORDER, status="MINED")]
        assert (await trading.get_order(ORDER))["order"]["status"] == "pending"
        gateway.trades_list = [trade("t1", ORDER, size="4")]  # trades API behind the CLOB
        pending = (await trading.get_order(ORDER))["order"]
        assert pending["status"] == "pending" and "fill_count_fp" not in pending

    @pytest.mark.asyncio
    async def test_recovered_order_without_any_record_is_unknown_and_open_orders_rest(self):
        trading, gateway = _restarted_client()
        assert (await trading.get_order(ORDER))["order"]["status"] == "unknown"
        gateway.trades_list = [trade("t1", ORDER, size="3")]
        gone = (await trading.get_order(ORDER))["order"]  # CLOB forgot it; trades remain
        assert gone["status"] == "canceled" and gone["fill_count_fp"] == "3.00"
        gateway.get_order = AsyncMock(return_value=_remote(status="DELAYED", size_matched="0"))
        assert (await trading.get_order(ORDER))["order"]["status"] == "resting"
        gateway.get_order = AsyncMock(return_value=_remote(status="SOMETHING_NEW", size_matched="0"))
        assert (await trading.get_order(ORDER))["order"]["status"] == "resting"  # unrecognised: may still fill
        gateway.get_order = AsyncMock(return_value=_remote(status="ORDER_STATUS_CANCELED", size_matched="3"))
        assert (await trading.get_order(ORDER))["order"]["fill_count_fp"] == "3.00"

    @pytest.mark.asyncio
    async def test_exits_are_sent_for_unindexed_outcomes_but_entries_are_not(self):
        trading, gateway = _restarted_client()
        gateway.responses.append({"ok": False, "code": "fak_not_filled", "message": ""})
        sell = await trading.create_order(PM, "yes", "sell", 10, yes_price=48)
        assert gateway.posted and sell["error"].startswith("polymarket_fak_not_filled")
        buy = await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
        assert buy["error"] == "polymarket_market_not_indexed"

    def test_held_only_outcomes_never_pass_the_closing_check(self):
        index = PolymarketMarketIndex()
        index.register_held(PM, event_ticker="PIN-1", label="Mavericks")
        metadata = index.get_market_metadata(PM)
        assert metadata["held_only"] and metadata["title"] == "Mavericks" and metadata["asset_id"] == "t-mav"
        assert index.held_only_tickers() == [PM]
        assert index.is_market_closing_soon(PM) and index.is_market_closing_soon("PM-unknown")

    @pytest.mark.asyncio
    async def test_restore_registers_catalog_outcomes_and_indexes_the_rest_exit_only(self):
        venue = _venue()
        await venue.restore({PM: {"event_id": "KXNBA-1"}, "PM-gone": {"market_label": "Old game"}})
        assert venue.index.get_market_metadata(PM)["event_ticker"] == "KXNBA-1"
        assert not venue.index.get_market_metadata(PM).get("held_only")
        gone = venue.index.get_market_metadata("PM-gone")
        assert gone["held_only"] and gone["title"] == "Old game" and gone["event_ticker"] == "PM-gone"
        held_call = next(call for call in venue.stream.subscribe.await_args_list if call.args == (["gone"],))
        # Exit-only outcomes are already expired: kept only while held.
        assert held_call.kwargs["game_start"] + timedelta(hours=5) <= datetime.now(timezone.utc)
        venue.stream.subscribe.reset_mock()
        await venue.restore({PM: {}})  # already indexed
        venue.stream.subscribe.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_restore_without_a_catalog_upgrades_once_the_game_is_listed(self):
        venue = _venue(ready=False)
        await venue.restore({PM: {"event_id": "KXNBA-1"}}, catalog_wait_seconds=0.01)
        assert venue.index.get_market_metadata(PM)["held_only"]
        venue.catalog.load(parse_games([market()]))
        await venue._upgrade_held()
        metadata = venue.index.get_market_metadata(PM)
        assert not metadata.get("held_only") and metadata["event_ticker"] == "KXNBA-1"
        assert metadata["tick_size"] == 0.01

    @pytest.mark.asyncio
    async def test_prefetch_loop_upgrades_held_outcomes(self):
        venue = _venue()
        venue.index.register_held(PM, event_ticker="PIN-1")
        task = asyncio.create_task(venue._prefetch_loop())
        for _ in range(20):
            await asyncio.sleep(0)
            if not venue.index.held_only_tickers():
                break
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        assert venue.index.held_only_tickers() == []

    @pytest.mark.asyncio
    async def test_bot_restores_held_polymarket_outcomes_and_their_pinnacle_links(self):
        bot = _bot()
        bot.polymarket = None
        await bot._restore_polymarket_markets()  # Polymarket disabled

        bot.polymarket = SimpleNamespace(restore=AsyncMock())
        bot.position_manager = SimpleNamespace(
            get_all_positions=AsyncMock(return_value=[
                {"ticker": "KXNBA-HOME", "risk_context": {}},
                {"ticker": PM, "risk_context": {"pinnacle_event_id": 77, "pinnacle_role": "away", "event_id": "E"}},
            ]),
            get_pending_orders=AsyncMock(return_value=[{"ticker": "PM-x", "execution_context": {"event_id": "E2"}}]),
        )
        await bot._restore_polymarket_markets()
        held = bot.polymarket.restore.await_args.args[0]
        assert set(held) == {PM, "PM-x"} and held["PM-x"] == {"event_id": "E2"}
        assert bot._ticker_pinnacle_event == {PM: "77"} and bot._ticker_pinnacle_role == {PM: "away"}

        bot.polymarket.restore = AsyncMock(side_effect=RuntimeError("catalog down"))
        bot._ticker_pinnacle_event, bot._ticker_pinnacle_role = {}, {}
        await bot._restore_polymarket_markets()  # logged; links still restored
        assert bot._ticker_pinnacle_role == {PM: "away"}

        bot.position_manager.get_all_positions = AsyncMock(return_value=[])
        bot.position_manager.get_pending_orders = AsyncMock(return_value=[])
        bot.polymarket.restore = AsyncMock()
        await bot._restore_polymarket_markets()
        bot.polymarket.restore.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_polymarket_entries_record_their_pinnacle_role(self, monkeypatch):
        from tests.main.entry_sizing_helpers import ASK, _book
        import main

        monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
        monkeypatch.setattr(main.Config, "MAX_ENTRY_TO_BID_DEPTH_RATIO", 1.0)
        monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees", lambda **_: (True, None))
        bot = _bot()
        _book(bot)
        bot._ticker_pinnacle_role[PM] = "home"
        bot.polymarket = object()
        bot._share_game_risk_key = AsyncMock()
        bot.position_manager.calculate_position_size.return_value = 10
        bot._edge_at_size = Mock(return_value=.2)
        # The execution-value gate (and its Polymarket delay requirement) has its
        # own tests; this one is about what an admitted entry records.
        bot._execution_value = Mock(return_value={"net_per_share": 1.0, "expected_net_dollars": 1.0})
        await bot._evaluate_side_entry(
            ticker=PM, side="yes", label="YES", fair_prob=.7, ask=ASK, edge=.2, edge_raw=.2,
            exit_price=60, market={"ticker": PM, "volume_24h": 1}, orderbook={},
            market_metadata={"event_ticker": "EVT", "venue": "polymarket"}, calculation={},
            odds_data={"id": "event", "sport_id": 6}, team_code="H", outcome_count=2,
        )
        assert "'pinnacle_role': 'home'" in str(bot.executor.execute_trade.await_args)
        bot._share_game_risk_key.assert_awaited_once()


ORDER_polymarket_uncertain_and_risk_key = "0x" + "cd" * 32


OTHER = "0x" + "ef" * 32


async def _timed_out_buy(trading, gateway, client_order_id="c1"):
    gateway.place_order = AsyncMock(side_effect=TimeoutError("network"))
    with pytest.raises(TimeoutError):
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id=client_order_id)


def _remote_polymarket_uncertain_and_risk_key(order_id, now, **values):
    return {"id": order_id, "asset_id": "t-mav", "side": "BUY", "price": "0.48", "original_size": "10",
            "created_at": datetime.fromtimestamp(now, timezone.utc).isoformat(), **values}


# --- one risk event per game across venues ---------------------------------

ODDS = {"id": "ev"}


KALSHI = dict(ticker="KX", fair_prob=.6, kalshi_yes_ask=45, kalshi_yes_bid=44)


def _risk_bot(positions, pending=()):
    bot = _bot()
    bot.position_manager = SimpleNamespace(
        get_all_positions=AsyncMock(return_value=list(positions)),
        get_pending_orders=AsyncMock(return_value=list(pending)),
    )
    bot._ticker_pinnacle_event = {"KX": "ev", PM: "ev", "KX-OTHER": "other"}
    return bot


def _context(event_id="KXEVT"):
    return {"event_id": event_id, "correlation_group": event_id, "outcome_group": f"event:{event_id}",
            "outcome": "DAL", "outcome_count": 2}


class TestPolymarketUncertainAndRiskKey:
    """Uncertain Polymarket submissions, and one risk event per game across venues."""

    @pytest.mark.asyncio
    async def test_timed_out_submission_is_identified_and_linked_to_its_client_order_id(self):
        trading, gateway, now, fills, updates, _ = _client()
        await _timed_out_buy(trading, gateway)
        assert "c1" in trading.uncertain
        as_of = datetime.fromisoformat((await trading.get_user_data_timestamp())["as_of_time"]).timestamp()
        assert as_of < now[0]  # snapshot not authoritative while the order is unidentified

        # Its fill arrives on the stream before the order is known.
        trading.record_trade(_stamped(trade("t1", ORDER_polymarket_uncertain_and_risk_key, size="10"), now[0] + 0.5))
        assert fills and "client_order_id" not in fills[0]["msg"]
        gateway.trades_list = [_stamped(trade("t1", ORDER_polymarket_uncertain_and_risk_key, size="10"), now[0] + 0.5)]
        assert (await trading.get_fills())["fills"] == []  # held back until identified

        gateway.get_order = AsyncMock(return_value=_remote_polymarket_uncertain_and_risk_key(ORDER_polymarket_uncertain_and_risk_key, now[0], status="MATCHED", size_matched="10"))
        now[0] += 2
        await trading.poll_once()
        assert "c1" not in trading.uncertain and trading.orders[ORDER_polymarket_uncertain_and_risk_key]["client_order_id"] == "c1"
        linked = [u["msg"] for u in updates if u["msg"]["order_id"] == ORDER_polymarket_uncertain_and_risk_key]
        assert linked[0]["client_order_id"] == "c1"
        assert linked[-1]["status"] == "executed" and linked[-1]["fill_count_fp"] == "10.00"
        assert (await trading.get_fills())["fills"][0]["client_order_id"] == "c1"
        assert trading.stats["uncertain_orders_adopted"] == 1

    @pytest.mark.asyncio
    async def test_an_open_order_with_the_same_terms_is_identified(self):
        trading, gateway, now, _, updates, _ = _client()
        await _timed_out_buy(trading, gateway)
        gateway.open = [_remote_polymarket_uncertain_and_risk_key(ORDER_polymarket_uncertain_and_risk_key, now[0], status="LIVE", size_matched="0")]
        gateway.get_order = AsyncMock(return_value=_remote_polymarket_uncertain_and_risk_key(ORDER_polymarket_uncertain_and_risk_key, now[0], status="LIVE", size_matched="0"))
        await trading.poll_once()
        order = trading.orders[ORDER_polymarket_uncertain_and_risk_key]
        assert not order["done"] and order["matched"] is None and updates[-1]["msg"]["client_order_id"] == "c1"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("remote", [
        {"price": "0.47"},                     # different limit
        {"original_size": "9"},                # different size
        {"side": "SELL"},                      # different side
        {"created_at": "1970-01-01T00:00:00+00:00"},  # placed before the attempt
    ])
    async def test_orders_with_other_terms_are_not_claimed(self, remote):
        trading, gateway, now, _, _, errors = _client(settlement_alert_seconds=30)
        await _timed_out_buy(trading, gateway)
        gateway.trades_list = [_stamped(trade("t1", ORDER_polymarket_uncertain_and_risk_key), now[0] + 1)]
        gateway.get_order = AsyncMock(return_value={**_remote_polymarket_uncertain_and_risk_key(ORDER_polymarket_uncertain_and_risk_key, now[0]), **remote})
        await trading.poll_once()
        assert "c1" in trading.uncertain and ORDER_polymarket_uncertain_and_risk_key not in trading.orders
        now[0] += 31
        await trading.poll_once()
        await trading.poll_once()  # alerted once
        assert [e["kind"] for e in errors].count("uncertain_order_unresolved") == 1

    @pytest.mark.asyncio
    async def test_ambiguous_matches_stay_uncertain(self):
        trading, gateway, now, _, _, errors = _client()
        await _timed_out_buy(trading, gateway, "c1")
        await _timed_out_buy(trading, gateway, "c2")  # same terms: cannot tell them apart
        gateway.trades_list = [_stamped(trade("t1", ORDER_polymarket_uncertain_and_risk_key), now[0] + 1)]
        gateway.get_order = AsyncMock(return_value=_remote_polymarket_uncertain_and_risk_key(ORDER_polymarket_uncertain_and_risk_key, now[0]))
        await trading.poll_once()
        await trading.poll_once()
        assert set(trading.uncertain) == {"c1", "c2"} and ORDER_polymarket_uncertain_and_risk_key not in trading.orders
        assert [e["kind"] for e in errors].count("uncertain_order_ambiguous") == 2

    @pytest.mark.asyncio
    async def test_unverifiable_and_unrelated_orders_are_skipped(self):
        trading, gateway, now, _, _, _ = _client()
        await _timed_out_buy(trading, gateway)
        gateway.trades_list = [_stamped(trade("t1", ORDER_polymarket_uncertain_and_risk_key), now[0] + 1), _stamped(trade("t0", OTHER), now[0] - 60)]
        await trading.poll_once()  # CLOB has no record of ORDER; OTHER predates the attempt
        assert "c1" in trading.uncertain
        trading.uncertain.clear()
        await trading._resolve_uncertain()  # nothing to do
        gateway.place_order = AsyncMock(side_effect=TimeoutError("network"))
        with pytest.raises(TimeoutError):
            await trading.create_order(PM, "yes", "buy", 10, yes_price=48)  # no client id: nothing to track
        assert trading.uncertain == {}

    @pytest.mark.asyncio
    async def test_kalshi_entry_is_evaluated_whatever_polymarket_holds(self):
        bot = _bot()
        bot._polymarket_candidate = AsyncMock(return_value=None)
        bot._evaluate_opportunity = AsyncMock()
        bot._capture_rejection = AsyncMock()
        bot.orderbook_manager.get_best_bid = Mock(return_value=KALSHI["kalshi_yes_bid"])
        bot._validate_entry_orderbook = Mock(return_value=True)
        # The execution-value gate is covered by the routing tests; Kalshi passes it here.
        bot._execution_value = Mock(return_value={"net_per_share": 1.0, "expected_net_dollars": 1.0})
        await bot._evaluate_routed("home", set(), ODDS, KALSHI)
        bot._evaluate_opportunity.assert_awaited_once()
        evaluated = dict(bot._evaluate_opportunity.await_args.kwargs)
        # Routing adds its evidence to the alert; the Kalshi candidate is otherwise unchanged.
        routing = evaluated.pop("odds_data")["_routing_evidence"]
        assert evaluated == KALSHI and routing["selected_ticker"] == "KX"
        bot._capture_rejection.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_new_entry_joins_the_risk_event_its_game_already_uses(self):
        bot = _risk_bot([{"ticker": PM, "risk_context": {"event_id": "PIN-ev"}}])
        context = _context()
        await bot._share_game_risk_key(context, "KX")
        assert context == {"event_id": "PIN-ev", "correlation_group": "PIN-ev"}  # no cross-venue hedge credit

    @pytest.mark.asyncio
    async def test_risk_event_is_unchanged_when_keys_agree_or_nothing_is_held(self):
        same = _context()
        await _risk_bot([], [{"ticker": PM, "execution_context": {"event_id": "KXEVT"}}])._share_game_risk_key(same, "KX")
        assert same == _context()

        unrelated = _context()
        bot = _risk_bot([
            {"ticker": "KX", "risk_context": {"event_id": "ignored-self"}},
            {"ticker": "KX-OTHER", "risk_context": {"event_id": "OTHER"}},
            {"ticker": PM, "risk_context": {}},
        ])
        await bot._share_game_risk_key(unrelated, "KX")
        assert unrelated == _context()

        unmapped = _context()
        await bot._share_game_risk_key(unmapped, "KX-UNMAPPED")
        assert unmapped == _context()
        bot.position_manager.get_all_positions.assert_awaited_once()  # unmapped ticker reads nothing

    # --- book reads on the entry path -------------------------------------------

    def test_top_of_book_reads_match_the_fully_converted_levels(self):
        import random

        from src.polymarket_venue.market_stream import PolymarketBooks
        from src.polymarket_venue.orderbook_view import PolymarketOrderbookView

        rng = random.Random(7)
        books = PolymarketBooks()
        view = PolymarketOrderbookView(books)
        for _ in range(200):
            tick = rng.choice([0.01, 0.001])
            books.bids["a"] = {round(rng.randint(1, 499) * tick, 4): 1.0 for _ in range(rng.randint(1, 40))}
            books.asks["a"] = {round(rng.randint(500, 999) * tick, 4): 1.0 for _ in range(rng.randint(1, 40))}
            for side in ("yes", "no"):
                other = "no" if side == "yes" else "yes"
                assert view.get_best_bid("PM-a", side) == max(view._levels("PM-a", side))
                assert view.get_best_ask("PM-a", side) == round(100 - max(view._levels("PM-a", other)), 4)
        books.bids["a"], books.asks["a"] = {}, {}
        assert view.get_best_bid("PM-a") is None and view.get_best_ask("PM-a", "no") is None
        assert view.get_best_bid("KX-1") is None and view.get_best_bid("PM-a", "maybe") is None

    # --- finishing orders the CLOB no longer reports ------------------------------

    @pytest.mark.asyncio
    async def test_a_forgotten_order_waits_for_lagging_trades_before_finishing(self):

        trading, gateway, now, fills, updates, errors = _client(settle_grace_seconds=30)
        gateway.responses.append(accepted("o1", status="delayed", making="0", taking="0", trade_ids=()))
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id="c1")
        now[0] += 5
        gateway.trades_list = [_stamped(trade("t1", "o1", size="4"), now[0] - 1)]
        await trading.poll_once()  # 404 from the CLOB; trades API shows 4 so far
        assert trading.orders["o1"]["done"] and not updates
        now[0] += 10
        gateway.trades_list.append(_stamped(trade("t2", "o1", size="6"), now[0] - 1))  # lagging trade
        await trading.poll_once()
        assert not updates
        now[0] += 20
        await trading.poll_once()
        assert updates[-1]["msg"]["status"] == "executed" and updates[-1]["msg"]["fill_count_fp"] == "10.00"
        assert [fill["msg"]["count_fp"] for fill in fills] == ["4.00", "6.00"] and not errors

        # A fill that still shows up after the terminal update is flagged.
        trading.record_trade(_stamped(trade("t3", "o1", size="1"), now[0]))
        assert errors[-1]["kind"] == "fill_after_terminal" and fills[-1]["msg"]["trade_id"] == "t3"

    @pytest.mark.asyncio
    async def test_a_reported_matched_size_still_finishes_immediately_and_cancels_get_the_grace(self):

        trading, gateway, now, _, updates, _ = _client(settle_grace_seconds=30)
        gateway.responses.append(accepted("o1", status="delayed", making="0", taking="0", trade_ids=()))
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id="c1")
        now[0] += 5
        gateway.get_order = AsyncMock(return_value={"status": "MATCHED", "size_matched": "10"})
        gateway.trades_list = [_stamped(trade("t1", "o1"), now[0] - 1)]
        await trading.poll_once()
        assert updates[-1]["msg"]["status"] == "executed"

        gateway.responses.append(accepted("o2", status="delayed", making="0", taking="0", trade_ids=()))
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id="c2")
        # The cancelled order's matched size is unreadable: it settles on trades after the grace.
        gateway.get_order = AsyncMock(return_value=None)
        # Cancellation is only possible once matching has left the pending delay.
        trading._note_delay_resolved(trading.orders['o2'], 'LIVE', 'user_stream')
        await trading.cancel_order("o2")
        await trading.poll_once()
        assert not trading.orders["o2"]["finished"]
        now[0] += 30
        await trading.poll_once()
        assert trading.orders["o2"]["finished"] and updates[-1]["msg"]["status"] == "canceled"


async def buy(stack, size=10, price=48):
    return await stack.executor.execute_trade(
        ticker=TICKER, side="yes", action="buy", price=price, size=size, edge=0.08, sizing_edge=0.08,
        pinnacle_price=0.6, kalshi_price=price / 100,
    )


class TestPolymarketTradingE2e:
    """Polymarket orders and fills through the real executor, ledger and reconciliation."""

    @pytest.mark.asyncio
    async def test_dust_cap_uses_venue_minimum_and_blocks_before_submission(self, stack):
        stack.manager.max_polymarket_dust_exposure = 1
        result = await stack.executor.execute_trade(ticker=TICKER, side='yes', action='buy', price=48,
            size=10, edge=.2, sizing_edge=.2, execution_context={'min_order_size': .01})
        assert result is None
        assert not stack.gateway.posted
        assert await stack.manager.get_pending_orders() == []

    @pytest.mark.asyncio
    async def test_fill_is_booked_only_after_on_chain_confirmation_then_reconciles(self, stack):
        stack.gateway.responses.append(accepted("o1"))
        client_order_id = await buy(stack)
        await until(lambda: stack.gateway.posted)
        posted = dict(stack.gateway.posted[0])
        expiration = posted.pop("expiration")
        # Entries are share-sized GTD orders: a FAK BUY would target collateral.
        assert posted == {"asset_id": "t-mav", "side": "BUY", "price": Decimal("0.48"),
                          "size": Decimal("10"), "order_type": "GTD"}
        assert 180 < expiration - stack.trading.clock() <= 300

        for status in ("MATCHED", "MINED"):
            stack.trading.handle_user_event({"type": "trade", "payload": trade(
                "t1", "o1", status=status, matched_at=NOW - timedelta(seconds=70))})
            await asyncio.sleep(0.05)
            assert await stack.manager.get_position(TICKER, "yes") is None
            exposure = stack.trading.pending_matched_exposure()
            assert exposure[0]['quantity'] == 10
            assert exposure[0]['notional_dollars'] == pytest.approx(4.8)
            # Unsettled trades hold the reconciliation watermark back.
            as_of = (await stack.trading.get_user_data_timestamp())["as_of_time"]
            assert datetime.fromisoformat(as_of) < datetime.now(timezone.utc)

        stack.trading.handle_user_event({"type": "trade", "payload": trade("t1", "o1")})
        await until(lambda: stack.executor.processed_fill_ids)
        position = await stack.manager.get_position(TICKER, "yes")
        assert position["size"] == 10 and position["entry_price"] == 48
        assert stack.trading.pending_matched_exposure() == []
        assert position['entry_time'].timestamp() == pytest.approx((NOW - timedelta(seconds=70)).timestamp(), abs=.001)
        await until(lambda: client_order_id not in stack.executor.pending_client_order_ids)
        assert await stack.manager.get_pending_orders() == []

        stack.gateway.trades_list = [trade("t1", "o1")]
        stack.gateway.positions_list = [{"asset_id": "t-mav", "current_size": Decimal("10"),
                                         "entry_cost_usdc": Decimal("4.8"), "avg_price": Decimal("0.48"),
                                         "current_value": Decimal("5"), "last_event_at": NOW}]
        summary = await stack.executor.run_continuous_reconciliation_once()
        assert summary["status"] == "completed", summary["discrepancies"]
        assert summary["equity"]["cash_cents"] == str(10_000 + 10_000.0)

        # Exit: a FAK sell at the bid closes the position once it settles.
        stack.gateway.responses.append(accepted("o2", making="10", taking="5.50", trade_ids=("t2",)))
        await stack.executor.execute_trade(ticker=TICKER, side="yes", action="sell", price=55, size=10,
                                           edge=0.0, close_reason="convergence")
        await until(lambda: len(stack.gateway.posted) == 2)
        assert stack.gateway.posted[1]["side"] == "SELL" and stack.gateway.posted[1]["price"] == Decimal("0.55")
        stack.trading.handle_user_event({"type": "trade", "payload": trade("t2", "o2", side="SELL", price="0.55")})
        await until(lambda: "t2" in stack.executor.processed_fill_ids)
        await until(lambda: True)
        assert await stack.manager.get_position(TICKER, "yes") is None

    @pytest.mark.asyncio
    async def test_missing_matched_trades_keep_executor_reservation_after_timeout(self, stack):
        stack.gateway.responses.append(accepted("missing-order", trade_ids=("late-trade",)))
        client_order_id = await buy(stack)
        await until(lambda: "missing-order" in stack.trading.orders)
        order = stack.trading.orders["missing-order"]
        stack.trading.clock = lambda: order["created"] + stack.trading.settlement_alert_seconds + 1
        await stack.trading.poll_once()
        assert not order["finished"]
        assert client_order_id in stack.executor.pending_client_order_ids
        assert any(row["client_order_id"] == client_order_id
                   for row in await stack.manager.get_pending_orders())
        assert await stack.manager.get_position(TICKER, "yes") is None

        stack.gateway.trades_list = [trade("late-trade", "missing-order")]
        await stack.trading.poll_once()
        await until(lambda: "late-trade" in stack.executor.processed_fill_ids)
        await until(lambda: client_order_id not in stack.executor.pending_client_order_ids)
        assert (await stack.manager.get_position(TICKER, "yes"))["size"] == 10
        assert await stack.manager.get_pending_orders() == []

    @pytest.mark.asyncio
    async def test_fak_rejection_releases_the_reservation_without_a_position(self, stack):
        stack.gateway.responses.append({"ok": False, "code": "fak_not_filled", "message": "no match"})
        client_order_id = await buy(stack)
        await until(lambda: client_order_id not in stack.executor.pending_client_order_ids)
        assert await stack.manager.get_pending_orders() == []
        assert await stack.manager.get_position(TICKER, "yes") is None
        assert stack.trading.stats["rejected_fak_not_filled"] == 1

    @pytest.mark.asyncio
    async def test_delayed_order_partially_fills_and_failed_trade_is_never_booked(self, stack):
        stack.gateway.responses.append(accepted("o3", status="delayed", making="0", taking="0", trade_ids=()))
        client_order_id = await buy(stack)
        await until(lambda: stack.gateway.posted)
        stack.trading.handle_user_event({"type": "trade", "payload": trade("t3", "o3", size="6")})
        stack.trading.handle_user_event({"type": "trade", "payload": trade("t4", "o3", size="2", status="FAILED")})
        await until(lambda: "t3" in stack.executor.processed_fill_ids)
        assert client_order_id in stack.executor.pending_client_order_ids  # still matching
        stack.trading.handle_user_event({"type": "order", "payload": {
            "id": "o3", "size_matched": "8", "status": "CANCELED", "order_event_type": "CANCELLATION"}})
        await until(lambda: client_order_id not in stack.executor.pending_client_order_ids)
        position = await stack.manager.get_position(TICKER, "yes")
        assert position["size"] == 6
        assert "t4" not in stack.executor.processed_fill_ids

    @pytest.mark.asyncio
    async def test_entries_respect_blocks_and_every_order_respects_the_minimum_size(self, stack):
        client_order_id = await buy(stack, size=3)  # below the 5-share minimum
        await until(lambda: client_order_id not in stack.executor.pending_client_order_ids)
        assert stack.gateway.posted == []
        stack.router.block_new_entries()
        assert (await stack.trading.create_order(TICKER, "yes", "buy", 10, yes_price=48))["not_submitted"]
        stack.router.kalshi.block_new_entries.assert_called_once()
        # The CLOB rejects any order below the minimum, so a 3-share sell is never sent.
        sent = len(stack.gateway.posted)
        result = await stack.trading.create_order(TICKER, "yes", "sell", 3, yes_price=48)
        assert result["not_submitted"] and result["error"].startswith("polymarket_below_min_order_size")
        assert len(stack.gateway.posted) == sent
        stack.gateway.responses.append({"ok": False, "code": "unknown", "message": "x"})
        result = await stack.trading.create_order(TICKER, "yes", "sell", 5, yes_price=48)
        assert result["rejected"] and stack.gateway.posted[-1]["size"] == Decimal("5")
