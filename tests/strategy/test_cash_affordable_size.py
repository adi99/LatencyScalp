"""The shard-cash cap uses each market's own, rounded entry fee."""
import pytest

from src.strategy.position_manager import PositionManager
from src.utils.fee_schedule import MarketFee
from src.utils.liquidity_filter import FeeCalculator


def _manager(cash, multiplier=1.0):
    pm = PositionManager(max_total_exposure=1000.0, max_correlated_exposure=1000.0)
    calculator = FeeCalculator(fee_lookup=lambda _ticker: MarketFee('quadratic', multiplier))
    pm.order_fee = lambda ticker, price, size: calculator.order_fee(size, price, ticker=ticker)
    pm.set_venue_cash({pm._cash_bucket('TEST'): cash})
    return pm


def test_fee_multiplier_above_one_cannot_exceed_cash():
    # The global 0.07 estimate allows 19 at 50c from $10; at a 2x multiplier
    # 19 cost $9.50 + $0.67 fee = $10.17. Eighteen cost $9.00 + $0.63.
    pm = _manager(10.0, multiplier=2.0)
    assert pm._cash_affordable_size('TEST', 50, 1000, 10.0) == 18


def test_fee_rounding_on_a_small_order_cannot_exceed_cash():
    # One contract at 50c pays a 2c fee after rounding: $0.52 > $0.518.
    pm = _manager(0.518)
    assert pm._cash_affordable_size('TEST', 50, 5, 0.518) == 0
    assert pm._cash_affordable_size('TEST', 50, 5, 0.52) == 1


def test_affordable_size_never_grows_and_handles_no_cash():
    pm = _manager(100.0)
    assert pm._cash_affordable_size('TEST', 50, 3, 100.0) == 3
    assert pm._cash_affordable_size('TEST', 50, 3, 0.0) == 0
    assert pm._cash_affordable_size('TEST', 50, 0, 100.0) == 0


@pytest.mark.asyncio
async def test_sizing_spends_at_most_the_shard_cash():
    pm = _manager(10.0, multiplier=2.0)
    pm.set_venue_cash({'kalshi': 1000.0})
    pm.register_market_shard('TEST', 1)
    pm.set_shard_cash({1: 10.0})
    size = await pm.calculate_position_size(ticker='TEST', edge=0.4, price=50)
    calculator = FeeCalculator(fee_lookup=lambda _ticker: MarketFee('quadratic', 2.0))
    assert size == 18
    assert 0.5 * size + calculator.order_fee(size, 50, ticker='TEST') <= 10.0


def test_without_an_order_fee_the_estimate_is_kept():
    pm = PositionManager(max_total_exposure=1000.0, max_correlated_exposure=1000.0)
    assert pm._cash_affordable_size('TEST', 50, 1000, 10.0) == 19
