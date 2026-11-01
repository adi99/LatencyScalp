import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from src.shadow.paper_exchange import PaperExchange, PaperTradingClient
from src.strategy.position_manager import PositionManager
from src.strategy.exit_monitor import PositionExitMonitor
from src.utils.liquidity_filter import FeeCalculator
from tests.test_paper_exchange import Book, PM
from config import Config


@pytest.mark.asyncio
@pytest.mark.parametrize('failed', [False, True])
async def test_paper_matches_reserve_exposure_but_are_not_fills_until_confirmation(failed):
    book, clock, release = Book(), [1000.0], asyncio.Event()
    book.set(PM, asks=[(50, 10)])
    async def sleep(seconds):
        if seconds == 2:
            await release.wait()
        else:
            await asyncio.sleep(0)
    paper = PaperExchange(book, fee_calculator=FeeCalculator(), latency_seconds=lambda _: 0,
                          confirmation_seconds=2, confirmation_failure_probability=int(failed),
                          sleep=sleep, clock=lambda: clock[0])
    client = PaperTradingClient(SimpleNamespace(), paper)
    fills, updates = [], []
    client.on_fill(fills.append)
    client.on_order_update(updates.append)
    try:
        result = await client.create_order(PM, 'yes', 'buy', 10, yes_price=50, client_order_id='c')
        order_id = result['order']['order_id']
        assert result['order']['status'] == 'pending_settlement'
        assert (await client.get_fills())['fills'] == []
        assert (await client.get_order(order_id))['order']['fill_count_fp'] == '0.00'
        pending = client.pending_matched_exposure()
        assert pending[0]['quantity'] == 10 and pending[0]['notional_dollars'] == 5
        assert pending[0]['matched_at'] == 1000
        # A cancel cannot erase an already matched, unresolved trade.
        assert (await client.cancel_order(order_id))['order']['status'] == 'pending_settlement'
        clock[0] = 1070
        release.set()
        for _ in range(5):
            await asyncio.sleep(0)
        assert client.pending_matched_exposure() == []
        assert updates[-1]['msg']['status'] == ('canceled' if failed else 'executed')
        assert len(fills) == (0 if failed else 1)
        if not failed:
            assert fills[0]['msg']['ts_ms'] == 1_000_000
            assert fills[0]['msg']['trade_status'] == 'CONFIRMED'
        assert len((await client.get_fills())['fills']) == len(fills)
    finally:
        await paper.close()


@pytest.mark.asyncio
async def test_confirmation_does_not_restart_hold_time_and_survives_recovery():
    manager = PositionManager(1000, 1000)
    matched_at = datetime.now(timezone.utc).timestamp() - 70
    await manager.add_position(PM, 'yes', 10, 50, .1, client_order_id='entry',
                               entry_fee=.1, entry_fees_known=True, matched_at=matched_at)
    position = await manager.get_position(PM, 'yes', include_cost_basis=True)
    monitor = PositionExitMonitor.__new__(PositionExitMonitor)
    monitor.config = SimpleNamespace(MAX_HOLD_TIME_SECONDS=60)
    assert monitor._expired_size(position, datetime.now(timezone.utc)) == 10
    assert position['entry_time'].timestamp() == pytest.approx(matched_at)
    await manager.replace_positions([position])
    recovered = await manager.get_position(PM, 'yes')
    assert recovered['entry_time'] == position['entry_time']
    assert recovered['entry_fees_known'] is True
    assert recovered['position_id'] == 'entry'
    assert recovered['lifetime_entry_quantity'] == 10


@pytest.mark.asyncio
async def test_late_confirmation_keeps_lots_sorted_by_match_time():
    manager = PositionManager(1000, 1000)
    stamp = datetime.now(timezone.utc).timestamp()
    await manager.add_position(PM, 'yes', 3, 50, .1, matched_at=stamp - 5)
    await manager.add_position(PM, 'yes', 4, 50, .1, matched_at=stamp - 70)
    position = await manager.get_position(PM, 'yes')
    assert [lot['size'] for lot in position['lots']] == [4, 3]
    assert position['entry_time'].timestamp() == pytest.approx(stamp - 70)


@pytest.mark.parametrize('field,value', [
    ('EXECUTION_REVERSAL_PROBABILITY', -.1), ('EXECUTION_FAILED_EXIT_PROBABILITY', float('nan')),
    ('EXECUTION_REVERSAL_LOSS_CENTS', -1), ('SHADOW_POLYMARKET_CONFIRMATION_SECONDS', float('inf')),
    ('SHADOW_POLYMARKET_FAILURE_PROBABILITY', 1.1),
])
def test_invalid_risk_and_confirmation_assumptions_fail_config_validation(field, value):
    cls = type('TestConfig', (Config,), {field: value})
    assert any(field in message for message in cls.validate())
