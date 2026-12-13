"""Fee and profit math, per-order fee rounding."""
from unittest.mock import AsyncMock, Mock

import pytest

import main
from src.utils.liquidity_filter import (
    FeeCalculator,
    LiquidityFilter,
    check_market_liquidity_and_fees,
    kalshi_order_fee,
)
from tests.main.orchestration_helpers import _bot


@pytest.mark.parametrize("volume,accepted", [(8999, False), (9000, True)])
def test_default_market_volume_cutoff(volume, accepted):
    book = {"yes": [{"price": 50, "size": 100, "type": "bid"},
                    {"price": 51, "size": 100, "type": "bid"},
                    {"price": 52, "size": 100, "type": "ask"}]}
    result = LiquidityFilter().check_liquidity({"volume_24h": volume}, book)
    assert result.is_liquid is accepted


def test_liquidity_accepts_subcent_quotes_at_the_configured_spread():
    liquidity = LiquidityFilter(max_bid_ask_spread=.03)
    result = liquidity.check_liquidity(
        {"ticker": "HOME", "volume_24h": 20_000},
        {"yes": [{"price": 13, "size": 100, "type": "bid"},
                 {"price": 13.01, "size": 100, "type": "bid"},
                 {"price": 16.01, "size": 100, "type": "ask"}]},
    )
    assert result.is_liquid
    assert result.bid_ask_spread == .03


class TestFeeProfitMath:
    def test_profitability_subtracts_round_trip_fees_once(self):
        calculator = FeeCalculator(min_profit_after_fees=0.0)

        # Fair 60%, buy price 50c -> raw expected value is 10c/contract.
        # Taker round-trip fee at 50c is 4c, so net is 6c/contract.
        profit = calculator.calculate_profit_after_fees(
            edge=0.10,
            price=50,
            size=1,
            side="yes",
        )

        assert profit == pytest.approx(0.06)

    def test_no_contract_profit_uses_buy_price_not_complement(self):
        calculator = FeeCalculator(min_profit_after_fees=0.0)

        # Buying NO at 35c with 50% fair NO probability has 15c raw EV.
        # Fees are charged from the traded 35c contract price: 2c each way, 4c total.
        profit = calculator.calculate_profit_after_fees(
            edge=0.15,
            price=35,
            size=1,
            side="no",
        )

        assert profit == pytest.approx(0.11)

    def test_adjust_edge_for_fees_returns_per_contract_net_edge(self):
        calculator = FeeCalculator()

        adjusted = calculator.adjust_edge_for_fees(
            edge=0.10,
            price=50,
            size=10,
            side="yes",
        )

        # Kalshi rounds per order: ceil(0.07 * 10 * 0.25) = $0.18 each way,
        # $0.36 round trip, 3.6c per contract (not 4c from per-contract rounding).
        assert adjusted == pytest.approx(0.064)

    def test_estimate_unrealized_pnl_subtracts_exit_fee_only(self):
        calculator = FeeCalculator()

        unrealized = calculator.estimate_unrealized_pnl(
            entry_price=50,
            mark_price=52,
            size=1,
            side="yes",
        )

        assert unrealized == pytest.approx(0.00)

    def test_estimate_unrealized_pnl_counts_loss_at_bid_with_exit_fee(self):
        calculator = FeeCalculator()

        unrealized = calculator.estimate_unrealized_pnl(
            entry_price=55,
            mark_price=50,
            size=2,
            side="yes",
        )

        assert unrealized == pytest.approx(-0.14)

    def test_liquidity_fee_check_accepts_raw_edge_and_subtracts_fees_once(self):
        calculator = FeeCalculator(min_profit_after_fees=0.05)
        liquidity_filter = LiquidityFilter(
            min_daily_volume=0,
            min_orderbook_depth=1,
            min_spread_levels=1,
            max_bid_ask_spread=1.0,
        )
        market = {"ticker": "TEST", "volume_24h": 1000}
        orderbook = {
            "yes": [
                {"price": 50, "type": "bid", "size": 10},
                {"price": 51, "type": "ask", "size": 10},
            ],
            "no": [
                {"price": 49, "type": "bid", "size": 10},
                {"price": 50, "type": "ask", "size": 10},
            ],
        }

        should_trade, reason = check_market_liquidity_and_fees(
            market=market,
            orderbook=orderbook,
            edge=0.10,
            price=50,
            size=1,
            side="yes",
            liquidity_filter=liquidity_filter,
            fee_calculator=calculator,
        )

        # Raw 10c EV minus one 4c round-trip fee = 6c, above the 5c threshold.
        # Passing a pre-adjusted 6c edge here would double-count fees and fail.
        assert should_trade
        assert "$0.060/contract" in reason

    def test_liquidity_check_is_specific_to_traded_side(self):
        calculator = FeeCalculator(min_profit_after_fees=0.0)
        liquidity_filter = LiquidityFilter(
            min_daily_volume=0,
            min_orderbook_depth=1,
            min_spread_levels=2,
            max_bid_ask_spread=0.05,
        )
        market = {"ticker": "TEST", "volume_24h": 1000}
        orderbook = {
            "yes": [
                {"price": 50, "type": "bid", "size": 10},
                {"price": 80, "type": "ask", "size": 10},
            ],
            "no": [
                {"price": 49, "type": "bid", "size": 10},
                {"price": 50, "type": "ask", "size": 10},
            ],
        }

        should_trade_yes, reason_yes = check_market_liquidity_and_fees(
            market=market,
            orderbook=orderbook,
            edge=0.40,
            price=80,
            size=1,
            side="yes",
            liquidity_filter=liquidity_filter,
            fee_calculator=calculator,
        )
        should_trade_no, reason_no = check_market_liquidity_and_fees(
            market=market,
            orderbook=orderbook,
            edge=0.10,
            price=50,
            size=1,
            side="no",
            liquidity_filter=liquidity_filter,
            fee_calculator=calculator,
        )

        assert not should_trade_yes
        assert "Wide spread" in reason_yes
        assert should_trade_no
        assert "$0.060/contract" in reason_no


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


class TestOrderSizeFees:
    """Entry fees follow Kalshi's per-order rounding, so they depend on order size."""

    def test_order_fee_rounds_to_account_precision(self):
        # 0.07 x 0.52 x 0.48 = $0.017472 for one contract.
        assert kalshi_order_fee(52, 1, 0.07) == pytest.approx(0.02)
        assert kalshi_order_fee(52, 1, 0.07, precision=0.0001) == pytest.approx(0.0175)
        assert kalshi_order_fee(52, 100, 0.07) == pytest.approx(1.75)

    def test_marginal_fee_is_the_unrounded_round_trip_rate(self):
        fees = FeeCalculator(fee_coefficient=0.07)

        # Entry at 52c, exit at 59c: 0.07 x (0.2496 + 0.2419).
        assert fees.marginal_fee_per_contract(52, 59) == pytest.approx(0.034405)

    def test_edge_after_fees_depends_on_order_size(self):
        fees = FeeCalculator(fee_coefficient=0.07)

        one = fees.adjust_edge_for_fees(edge=0.09, price=52, size=1, exit_price=61)
        hundred = fees.adjust_edge_for_fees(edge=0.09, price=52, size=100, exit_price=61)
        unsized = fees.adjust_edge_for_fees(edge=0.09, price=52, size=None, exit_price=61)

        assert one == pytest.approx(0.05)          # 2c + 2c rounded fees
        assert hundred == pytest.approx(0.0558)    # $1.75 + $1.67 over 100 contracts
        assert unsized == pytest.approx(0.09 - fees.marginal_fee_per_contract(52, 61))
        assert one < hundred <= unsized

    @pytest.mark.asyncio
    async def test_large_order_trades_an_edge_that_one_contract_would_not(self, monkeypatch):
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
    async def test_sized_edge_equal_to_the_threshold_is_accepted(self, monkeypatch):
        # 62c fair, 52c ask, 51c bid: 9c before fees and 5c after both
        # 2c order fees. The calculated edge must meet the inclusive minimum.
        bot = _sizing_bot(monkeypatch, size=1)

        await bot._evaluate_opportunity(
            "HOME", .62, 52, 49, "Home",
            kalshi_yes_bid=51, kalshi_no_bid=48,
        )

        bot.executor.execute_trade.assert_awaited_once()
        assert bot.executor.execute_trade.await_args.kwargs["edge"] == .05

    @pytest.mark.asyncio
    async def test_small_order_is_rejected_after_rounded_fees(self, monkeypatch):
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
