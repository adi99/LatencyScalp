import asyncio

import pytest

from src.strategy.position_manager import PositionManager
from src.strategy.portfolio_risk import PortfolioRiskEngine
from tests.test_portfolio_risk import limits


async def reserve(manager, identity, ticker='PM-a', minimum=5):
    return await manager.reserve_pending_order(client_order_id=identity, ticker=ticker, side='yes',
        action='buy', size=10, price=50, edge=.3, risk_context={'min_order_size': minimum})


@pytest.mark.asyncio
async def test_concurrent_entries_cannot_exceed_the_full_residual_budget():
    manager = PositionManager(1000, 1000, max_polymarket_dust_exposure=3)
    sizes = await asyncio.gather(reserve(manager, 'one'), reserve(manager, 'two', 'PM-b'))
    assert sum(size > 0 for size in sizes) == 1
    dust = (await manager.get_portfolio_risk_snapshot())['polymarket_dust']
    assert dust['potential_dollars'] == pytest.approx(2.495)
    assert dust['actual_unsellable_dollars'] == 0


@pytest.mark.asyncio
async def test_actual_partial_fill_and_pending_remainder_share_the_cap():
    manager = PositionManager(1000, 1000, max_polymarket_dust_exposure=3)
    assert await reserve(manager, 'entry') > 0
    await manager.add_position('PM-a', 'yes', 2, 50, .3, risk_context={'min_order_size': 5})
    await manager.release_pending_order('entry', filled_size=2)
    assert await manager.polymarket_dust_within_limit()
    assert await reserve(manager, 'other', 'PM-b') == 0
    await manager.release_pending_order('entry')
    dust = (await manager.get_portfolio_risk_snapshot())['polymarket_dust']
    assert dust['actual_unsellable_dollars'] == 1
    assert dust['potential_dollars'] == 1


@pytest.mark.asyncio
async def test_unknown_minimum_and_zero_budget_block_entries_without_blocking_sells():
    manager = PositionManager(1000, 1000, max_polymarket_dust_exposure=0)
    assert await reserve(manager, 'unknown', minimum=None) == 0
    assert await reserve(manager, 'known') == 0
    await manager.add_position('PM-a', 'yes', 10, 50, .3, risk_context={'min_order_size': 5})
    assert await manager.reserve_pending_order(client_order_id='exit', ticker='PM-a', side='yes',
        action='sell', size=10, price=50, edge=0) == 10


def test_existing_subminimum_holdings_are_settlement_exposure():
    risk = PortfolioRiskEngine(limits())
    result = risk.snapshot([dict(ticker='PM-a', side='yes', size=2, entry_price=50,
                                risk_context={'min_order_size': 5})], [])
    assert result['settlement_exposure'] == 1


@pytest.mark.asyncio
async def test_minimum_change_rechecks_reserved_risk():
    manager = PositionManager(1000, 1000, max_polymarket_dust_exposure=3)
    assert await reserve(manager, 'entry') > 0
    manager.set_market_minimum('PM-a', 10)
    assert not await manager.polymarket_dust_within_limit()
