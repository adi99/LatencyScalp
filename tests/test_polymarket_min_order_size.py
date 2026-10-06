"""Polymarket rejects orders below the market minimum, so smaller positions are held to resolution."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from polymarket.errors import RequestRejectedError

from src.polymarket_venue.trading import _definitive_rejection
from src.strategy.exit_monitor import ExitCondition, PositionExitMonitor
from tests.test_polymarket_uncertain_and_risk_key import _client

PM = "PM-t-mav"


class Index:
    def __init__(self, minimum=5):
        self.metadata = {PM: {"min_order_size": minimum}}

    def get_market_metadata(self, ticker):
        return self.metadata.get(ticker)


def _monitor(minimum=5):
    executor = SimpleNamespace(execute_trade=AsyncMock(return_value="exit-1"))
    monitor = PositionExitMonitor(
        position_manager=SimpleNamespace(), orderbook_manager=SimpleNamespace(), executor=executor,
        config=SimpleNamespace(), market_index=Index(minimum),
    )
    return monitor, executor


def _position(size, ticker=PM):
    return {"ticker": ticker, "side": "yes", "size": size, "entry_price": 48}


@pytest.mark.parametrize("held,size,expected", [
    (10, 10, 10),   # whole position: unchanged
    (10, 2, 5),     # an exit below the minimum is raised to it
    (10, 7, 10),    # selling 7 would leave 3 (< 5): sell all 10
    (12, 7, 7),     # leaves 5: fine
    (5, 5, 5),      # exactly the minimum
    (6, 2, 6),      # raised to 5 would leave 1: sell all
    (3, 3, 0),      # below the minimum: held to resolution
])
def test_exits_are_fitted_to_the_minimum(held, size, expected):
    monitor, _ = _monitor()
    assert monitor._sellable_size(f"{PM}:yes", PM, held, size) == expected
    assert (f"{PM}:yes" in monitor.held_to_resolution) is (expected == 0)


def test_kalshi_and_unknown_minimums_are_untouched():
    monitor, _ = _monitor(minimum=None)
    assert monitor._sellable_size("PM:yes", PM, 3, 1) == 1  # no minimum known
    assert monitor._sellable_size("KX:yes", "KXNBA-1", 1, 1) == 1  # Kalshi: any whole contract
    monitor.market_index.metadata[PM] = {"min_order_size": "bad"}
    assert monitor._min_sell_size(PM) == 0
    monitor.market_index = None
    assert monitor._min_sell_size(PM) == 0


@pytest.mark.asyncio
async def test_a_sub_minimum_position_is_held_without_sending_and_released_when_it_grows(caplog):
    monitor, executor = _monitor()
    condition = ExitCondition(True, 47, "convergence")
    await monitor._execute_exit(_position(3), condition)
    await monitor._execute_exit(_position(3), condition)  # retried: still nothing sent, one alert
    executor.execute_trade.assert_not_awaited()
    assert monitor.get_statistics()["held_to_resolution"] == [f"{PM}:yes"]
    assert sum("cannot be sold" in record.message for record in caplog.records) == 1

    await monitor._execute_exit(_position(8), condition)  # another entry made it sellable
    assert executor.execute_trade.await_args.kwargs["size"] == 8
    assert monitor.held_to_resolution == {}


@pytest.mark.asyncio
async def test_a_partial_exit_never_leaves_an_unsellable_remainder():
    monitor, executor = _monitor()
    await monitor._execute_exit(_position(10), ExitCondition(True, 47, "timeout_lot", exit_size=7))
    assert executor.execute_trade.await_args.kwargs["size"] == 10


def test_the_clob_minimum_rejection_is_expected_not_an_account_fault():
    error = RequestRejectedError("order 0xabc is invalid. Size (3) lower than the minimum: 5", status=400)
    assert _definitive_rejection(error) == ("below_min_order_size", True)


@pytest.mark.asyncio
async def test_sells_below_a_known_minimum_are_refused_locally():
    trading, gateway, _, _, _, errors = _client()  # catalog minimum: 5
    gateway.place_order = AsyncMock()
    result = await trading.create_order(PM, "yes", "sell", 3, yes_price=48)
    assert result["not_submitted"] and result["error"].startswith("polymarket_below_min_order_size_5")
    gateway.place_order.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_minimum_stated_by_the_clob_is_learned_for_restored_positions():
    trading, gateway, _, _, _, errors = _client()
    trading.market_index.register_held("PM-gone", event_ticker="PIN-1")  # restored: no minimum known
    gateway.place_order = AsyncMock(side_effect=RequestRejectedError(
        "order 0xabc is invalid. Size (3) lower than the minimum: 5", status=400))
    result = await trading.create_order("PM-gone", "yes", "sell", 3, yes_price=48)
    assert result["not_submitted"] and result["error"].startswith("polymarket_below_min_order_size")
    assert trading.market_index.get_market_metadata("PM-gone")["min_order_size"] == 5.0
    assert errors == [] and trading.uncertain == {}

    # A message without a stated minimum, or an unindexed market, learns nothing.
    trading._learn_min_order_size("PM-gone", RuntimeError("lower than the minimum"))
    trading._learn_min_order_size("PM-other", RuntimeError("lower than the minimum: 7"))
    assert trading.market_index.get_market_metadata("PM-gone")["min_order_size"] == 5.0
