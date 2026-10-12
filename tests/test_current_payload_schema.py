"""Only documented current exchange fields participate in accounting."""
import pytest

from src.strategy.executor import TradeExecutor
from tests.factories import make_executor


@pytest.mark.parametrize('payload', [
    {'yes_price': 50}, {'price': '.50'}, {'yes_price_dollars_fp': '.50'},
    {'limit_price': 50},
])
def test_obsolete_price_aliases_are_not_interpreted(payload):
    executor = make_executor()
    assert executor._extract_fill_price(payload, 'yes') is None


def test_documented_rest_and_v2_quantities():
    executor = make_executor()
    assert executor._extract_order_remaining_size({'remaining_count_fp': '.25'}) == .25
    assert executor._extract_order_remaining_size({'remaining_count': '.25'}) == .25
    assert executor._terminal_fill_count({'fill_count_fp': '.75'}) == .75
    assert executor._terminal_fill_count({'fill_count': '.75'}) == .75
    assert executor._terminal_fill_count({'filled_count': 1}) is None
    assert executor._extract_order_remaining_size({'quantity': 10, 'executed_count': 2}) == 0


def test_price_and_fee_aliases_cannot_override_current_fields():
    executor = make_executor()
    assert executor._extract_fill_price({'yes_price': 80, 'yes_price_dollars': '.5050'}, 'yes') == 50.5
    assert executor._extract_reported_fill_fee({'fee_cost': '.012', 'fee_cost_dollars': '10'}) == .012
    assert executor._extract_reported_fill_fee({'fee_cost_dollars': '10'}) is None
