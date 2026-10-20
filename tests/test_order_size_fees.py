"""Entry fees follow Kalshi's per-order rounding, so they depend on order size."""

from unittest.mock import AsyncMock, Mock

import pytest

import main
from src.utils.liquidity_filter import FeeCalculator, kalshi_order_fee
from tests.test_main_orchestration import _bot


def test_order_fee_rounds_to_account_precision():
    # 0.07 x 0.52 x 0.48 = $0.017472 for one contract.
    assert kalshi_order_fee(52, 1, 0.07) == pytest.approx(0.02)
    assert kalshi_order_fee(52, 1, 0.07, precision=0.0001) == pytest.approx(0.0175)
    assert kalshi_order_fee(52, 100, 0.07) == pytest.approx(1.75)


def test_marginal_fee_is_the_unrounded_round_trip_rate():
    fees = FeeCalculator(fee_coefficient=0.07)

    # Entry at 52c, exit at 59c: 0.07 x (0.2496 + 0.2419).
    assert fees.marginal_fee_per_contract(52, 59) == pytest.approx(0.034405)


def test_edge_after_fees_depends_on_order_size():
    fees = FeeCalculator(fee_coefficient=0.07)

    one = fees.adjust_edge_for_fees(edge=0.09, price=52, size=1, exit_price=61)
    hundred = fees.adjust_edge_for_fees(edge=0.09, price=52, size=100, exit_price=61)
    unsized = fees.adjust_edge_for_fees(edge=0.09, price=52, size=None, exit_price=61)

    assert one == pytest.approx(0.05)          # 2c + 2c rounded fees
    assert hundred == pytest.approx(0.0558)    # $1.75 + $1.67 over 100 contracts
    assert unsized == pytest.approx(0.09 - fees.marginal_fee_per_contract(52, 61))
    assert one < hundred <= unsized


def _sizing_bot(monkeypatch, size):
    bot = _bot()
    bot.opportunity_scorer = None
    bot.fee_calculator = FeeCalculator(fee_coefficient=0.07)
    bot._capture_strategy_evaluation = AsyncMock()
    bot._validate_entry_orderbook = Mock(return_value=True)
    bot.position_manager.calculate_position_size = AsyncMock(return_value=size)
    liquidity = Mock(return_value=(True, "ok"))
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees", liquidity)
    monkeypatch.setattr(main.Config, "MIN_EDGE_THRESHOLD", .05)
    # These tests are about per-order fee rounding at the edge check. The
    # execution-value gate that follows (with its own convergence and decay
    # assumptions) is covered by its own tests, so it passes here.
    bot._execution_value = Mock(return_value={"net_per_share": 1.0, "expected_net_dollars": 1.0})
    return bot


@pytest.mark.asyncio
async def test_large_order_trades_an_edge_that_one_contract_would_not(monkeypatch):
    # Fair 60.7c, ask 51c, bid 50c: 8.7c realizable, exit modelled at 60c.
    # One contract pays 4c of rounded fees (4.7c left, below 5c); 100
    # contracts pay $1.75 + $1.68, about 3.4c each.
    bot = _sizing_bot(monkeypatch, size=100)

    await bot._evaluate_opportunity(
        "HOME", .607, 51, 49, "Home",
        kalshi_yes_bid=50, kalshi_no_bid=48,
    )

    bot.executor.execute_trade.assert_awaited_once()
    trade = bot.executor.execute_trade.await_args.kwargs
    assert trade["size"] == 100
    assert trade["edge"] == pytest.approx(0.087 - (1.75 + 1.68) / 100)


@pytest.mark.asyncio
async def test_small_order_is_rejected_after_rounded_fees(monkeypatch):
    bot = _sizing_bot(monkeypatch, size=1)

    await bot._evaluate_opportunity(
        "HOME", .607, 51, 49, "Home",
        kalshi_yes_bid=50, kalshi_no_bid=48,
    )

    bot.executor.execute_trade.assert_not_awaited()
    decision = bot._capture_strategy_evaluation.await_args_list[-1]
    assert decision.args[1] == "rejected"
    assert decision.args[2] == "edge_below_threshold_at_size"
    assert decision.args[0]["edge_at_size"] == pytest.approx(0.047)
