"""Exact held-cost accounting across incremental fills, exits and recovery."""

import asyncio
import json
from decimal import Decimal

import pytest

from src.strategy.position_manager import PositionManager


TICKER = "KXTEST-GAME-HOME"
OTHER = "KXTEST-GAME-AWAY"


def manager():
    return PositionManager(10000, 10000, 10000)


async def buy_fills(pm, side="yes", prices=(50, 51, 51)):
    for price in prices:
        await pm.add_position(TICKER, side, 1, price, 0.05)


@pytest.mark.asyncio
@pytest.mark.parametrize("side", ["yes", "no"])
async def test_three_fills_sell_at_51_produces_one_cent_not_three(side):
    pm = manager()
    await buy_fills(pm, side)
    position = await pm.get_position(TICKER, side, include_cost_basis=True)
    assert position['size'] == 3
    assert position['entry_price'] == pytest.approx(152 / 3)
    assert Decimal(position['total_cost_cents']) == 152
    assert await pm.get_total_exposure() == 1.52

    assert await pm.close_position(TICKER, 51, side=side) == 0.01
    assert pm.daily_pnl == 0.01
    assert await pm.get_total_exposure() == 0.0
    assert await pm.get_position(TICKER, side) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("side", ["yes", "no"])
async def test_repeated_small_fills_match_single_aggregate_basis(side):
    pm = manager()
    prices = (49, 51, 51, 50, 51) * 100
    await buy_fills(pm, side, prices)
    position = await pm.get_position(TICKER, side, include_cost_basis=True)
    assert position['size'] == len(prices)
    assert Decimal(position['total_cost_cents']) == sum(prices)
    assert position['entry_price'] == pytest.approx(sum(prices) / len(prices))
    assert await pm.get_total_exposure() == sum(prices) / 100
    assert await pm.close_position(TICKER, 51, side=side) == (51 * len(prices) - sum(prices)) / 100


@pytest.mark.asyncio
@pytest.mark.parametrize("side", ["yes", "no"])
async def test_partial_exit_then_buy_preserves_remaining_average_cost(side):
    pm = manager()
    await buy_fills(pm, side)
    first = await pm.close_position(TICKER, 51, size=1, side=side)
    partial = await pm.get_position(TICKER, side)
    assert partial['size'] == 2
    assert partial['entry_price'] == pytest.approx(152 / 3)
    assert partial['realized_pnl'] == pytest.approx(1 / 300)
    assert await pm.get_total_exposure() == pytest.approx(304 / 300)

    await pm.add_position(TICKER, side, 1, 49, 0.05)
    remaining = await pm.get_position(TICKER, side)
    assert remaining['size'] == 3
    assert remaining['entry_price'] == pytest.approx((304 / 3 + 49) / 3)
    # Total spend = 201 cents, total proceeds = 204 cents.
    second = await pm.close_position(TICKER, 51, side=side)
    assert first + second == pytest.approx(0.03)
    assert pm.daily_pnl == 0.03
    assert await pm.get_total_exposure() == 0


@pytest.mark.asyncio
async def test_partial_exits_consume_all_basis_without_residue():
    pm = manager()
    await buy_fills(pm)
    pnls = [await pm.close_position(TICKER, 51, size=1, side="yes") for _ in range(3)]
    assert pnls == pytest.approx([1 / 300] * 3)
    assert sum(pnls) == pytest.approx(0.01)
    assert pm.daily_pnl == 0.01
    assert not pm._position_accounting
    await pm.add_position(TICKER, "yes", 1, 40, 0.05)
    assert await pm.close_position(TICKER, 41, side="yes") == 0.01
    assert pm.daily_pnl == 0.02


@pytest.mark.asyncio
async def test_yes_and_no_costs_stay_separate_and_no_is_not_complemented():
    pm = manager()
    await buy_fills(pm, "yes")
    await buy_fills(pm, "no", (30, 31, 31))
    assert await pm.get_total_exposure() == 2.44
    assert await pm.close_position(TICKER, 51, side="yes") == 0.01
    assert await pm.get_total_exposure() == 0.92
    assert await pm.close_position(TICKER, 31, side="no") == 0.01
    assert pm.daily_pnl == 0.02


@pytest.mark.asyncio
@pytest.mark.parametrize("side", ["yes", "no"])
async def test_reconciled_fractional_cent_price_survives_fills_and_exits(side):
    pm = manager()
    await pm.replace_positions([{
        'ticker': TICKER, 'side': side, 'size': 2, 'entry_price': 50.5,
        'total_cost_cents': '101',
    }])
    assert (await pm.get_position(TICKER, side))['entry_price'] == 50.5
    await pm.add_position(TICKER, side, 1, 51, .05)
    assert await pm.get_total_exposure() == 1.52
    assert await pm.close_position(TICKER, 51, side=side) == 0.01


@pytest.mark.asyncio
async def test_reconciliation_uses_exact_cost_instead_of_lossy_average():
    pm = manager()
    await pm.replace_positions([{
        'ticker': TICKER, 'side': 'yes', 'size': 3,
        'entry_price': float(Decimal(152) / 3), 'total_cost_cents': '152',
    }])
    assert await pm.get_total_exposure() == 1.52
    assert await pm.close_position(TICKER, 51, side='yes') == 0.01


@pytest.mark.asyncio
async def test_replacements_clear_old_basis_and_pending_orders():
    pm = manager()
    await buy_fills(pm)
    await pm.replace_pending_orders([{
        'client_order_id': 'pending', 'ticker': OTHER, 'side': 'yes',
        'action': 'buy', 'size': 2, 'price': 50,
    }])
    await pm.replace_positions([{
        'ticker': TICKER, 'side': 'no', 'size': 2, 'entry_price': 30.5,
        'total_cost_cents': '61',
    }])
    assert await pm.get_position(TICKER, 'yes') is None
    assert await pm.get_pending_orders() == []
    assert await pm.get_total_exposure() == 0.61
    assert await pm.close_position(TICKER, 31, side='no') == 0.01
    await pm.replace_positions([])
    assert not pm._position_accounting
    assert await pm.get_total_exposure() == 0


@pytest.mark.asyncio
async def test_lossless_opt_in_snapshots_are_json_safe():
    pm = manager()
    await buy_fills(pm)
    await pm.close_position(TICKER, 51, size=1, side='yes')
    display = await pm.get_position(TICKER, 'yes')
    assert 'total_cost_cents' not in display
    assert isinstance(display['entry_price'], float)
    assert isinstance(display['realized_pnl'], float)
    snapshots = await pm.get_all_positions(include_cost_basis=True)
    # Dates require serialization; exact financial fields already do not.
    for snapshot in snapshots:
        snapshot['entry_time'] = snapshot['entry_time'].isoformat()
        for lot in snapshot['lots']:
            lot['entry_time'] = lot['entry_time'].isoformat()
    restored = manager()
    await restored.replace_positions(json.loads(json.dumps(snapshots)))
    before = await pm.get_position(TICKER, 'yes', include_cost_basis=True)
    after = await restored.get_position(TICKER, 'yes', include_cost_basis=True)
    assert before['total_cost_cents'] == after['total_cost_cents']
    assert before['realized_pnl_exact'] == after['realized_pnl_exact']
    assert await pm.close_position(TICKER, 51, side='yes') == await restored.close_position(TICKER, 51, side='yes')


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", ['total', 'correlated'])
async def test_true_cost_blocks_risk_that_rounded_average_would_allow(limit):
    pm = PositionManager(100, 1.515 if limit == 'total' else 100,
                         1.515 if limit == 'correlated' else 100)
    await buy_fills(pm)
    assert await pm.get_total_exposure() == 1.52
    assert pm._correlated_exposure_unlocked('KXTEST-GAME') == 1.52
    assert await pm.calculate_position_size(OTHER, 1.0, 1, 1.0) == 0


@pytest.mark.asyncio
async def test_pending_and_filled_exposure_sum_actual_costs():
    pm = manager()
    await buy_fills(pm)
    await pm.replace_pending_orders([{
        'client_order_id': 'pending', 'ticker': OTHER, 'side': 'no',
        'action': 'buy', 'size': 1, 'price': 51,
    }])
    assert await pm.get_total_exposure(include_pending=False) == 1.52
    assert await pm.get_total_exposure() == 2.03
    assert pm._correlated_exposure_unlocked('KXTEST-GAME') == 2.03
    stats = await pm.get_statistics()
    assert stats['total_exposure'] == 2.03
    assert stats['pending_exposure'] == 0.51


@pytest.mark.asyncio
async def test_concurrent_fills_are_atomic_and_fees_keep_public_pnl_numeric():
    pm = manager()
    await asyncio.gather(*[pm.add_position(TICKER, 'yes', 1, p, .05) for p in (50, 51, 51)])
    assert await pm.close_position(TICKER, 51, side='yes') == 0.01
    for _ in range(10):
        await pm.deduct_fees_from_daily_pnl(0.001)
    assert pm.daily_pnl == 0.0
    assert isinstance(pm.daily_pnl, float)


@pytest.mark.asyncio
async def test_zero_exit_is_noop_and_oversized_exit_consumes_only_held_cost():
    pm = manager()
    await buy_fills(pm)
    assert await pm.close_position(TICKER, 51, size=0, side='yes') == 0
    assert await pm.get_total_exposure() == 1.52
    assert await pm.close_position(TICKER, 51, size=10, side='yes') == 0.01


@pytest.mark.asyncio
async def test_invalid_replacement_cost_does_not_erase_existing_accounting():
    pm = manager()
    await buy_fills(pm)
    with pytest.raises(ValueError):
        await pm.replace_positions([{
            'ticker': TICKER, 'side': 'yes', 'size': 2, 'total_cost_cents': 'NaN',
        }])
    assert await pm.get_total_exposure() == 1.52
    assert await pm.close_position(TICKER, 51, side='yes') == 0.01
