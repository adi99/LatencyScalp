import pytest

from src.utils.liquidity_filter import FeeCalculator, LiquidityFilter, check_market_liquidity_and_fees


def test_profitability_subtracts_round_trip_fees_once():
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


def test_no_contract_profit_uses_buy_price_not_complement():
    calculator = FeeCalculator(min_profit_after_fees=0.0)

    # Buying NO at 35c with 50% fair NO probability has 15c raw EV.
    # Fees are charged from the traded 35c contract price: 2c each way, 4c total.
    profit = calculator.calculate_profit_after_fees(
        edge=0.15,
        price=35,
        size=1,
        side="no",
    )

    assert calculator.calculate_fee_per_contract(price=35, side="no") == pytest.approx(0.04)
    assert profit == pytest.approx(0.11)


def test_adjust_edge_for_fees_returns_per_contract_net_edge():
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


def test_estimate_unrealized_pnl_subtracts_exit_fee_only():
    calculator = FeeCalculator()

    unrealized = calculator.estimate_unrealized_pnl(
        entry_price=50,
        mark_price=52,
        size=1,
        side="yes",
    )

    assert unrealized == pytest.approx(0.00)


def test_estimate_unrealized_pnl_counts_loss_at_bid_with_exit_fee():
    calculator = FeeCalculator()

    unrealized = calculator.estimate_unrealized_pnl(
        entry_price=55,
        mark_price=50,
        size=2,
        side="yes",
    )

    assert unrealized == pytest.approx(-0.14)


def test_liquidity_fee_check_accepts_raw_edge_and_subtracts_fees_once():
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


def test_liquidity_check_is_specific_to_traded_side():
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
