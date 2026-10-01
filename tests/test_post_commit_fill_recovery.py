"""Failures after SQL commit must never undo a live position or realized exit."""

from unittest.mock import AsyncMock, Mock

import pytest

from src.storage.ledger import TransactionalLedger
from tests.test_terminal_order_reconciliation import _executor, _fill


@pytest.mark.asyncio
@pytest.mark.parametrize('action', ['buy', 'sell'])
@pytest.mark.parametrize('failed_step', ['outbox', 'quality', 'terminal', 'terminal_persist'])
async def test_committed_fill_survives_failure_and_retries_once(action, failed_step):
    executor, monitor, metadata = await _executor(action)
    ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
    await ledger.initialize()
    executor.ledger = ledger
    quality = executor._quality_engine()
    quality.record_fill = Mock(wraps=quality.record_fill)
    executor.hard_risk = Mock()
    metadata['terminal_status'] = 'canceled'
    metadata['terminal_fill_count'] = 5
    owner, method = {
        'outbox': (ledger, 'pending_outbox'),
        'quality': (quality, 'record_fill'),
        'terminal': (executor, '_finalize_terminal_order'),
        'terminal_persist': (ledger, 'sync_runtime_state'),
    }[failed_step]
    original = getattr(owner, method)
    failing = Mock(side_effect=RuntimeError('post-commit failure')) if failed_step == 'quality' else AsyncMock(
        side_effect=RuntimeError('post-commit failure')
    )
    setattr(owner, method, failing)
    fill = _fill(metadata, size=5)
    fill['fee_cost'] = '0.10'
    try:
        await executor.handle_fill_update(fill)
        assert (await executor.position_manager.get_position('TEST', 'yes'))['size'] == 5
        assert executor.position_manager.daily_pnl == pytest.approx(-.10)
        saved = await ledger.load_runtime_state()
        assert saved['positions'][0]['size'] == 5
        assert saved['processed_fill_ids'] == {'fill-1'}
        assert executor.processed_fill_ids == {'fill-1'}
        assert 'TEST:yes' in monitor.position_targets
        assert 'fill-1' in executor._committed_fill_work
        executor.hard_risk.record_fill.assert_called_once()

        setattr(owner, method, original)
        # Periodic recovery works even if the exchange never redelivers a fill.
        await executor._retry_committed_fill_work()
        await executor.handle_fill_update(fill)
        assert executor._committed_fill_work == {}
        assert (await executor.position_manager.get_position('TEST', 'yes'))['size'] == 5
        assert executor.position_manager.daily_pnl == pytest.approx(-.10)
        assert metadata['filled_size'] == 5
        assert metadata['terminal_reconciled']
        saved = await ledger.load_runtime_state()
        assert saved['reservations'] == []
        executor.hard_risk.record_fill.assert_called_once()
        quality.record_fill.assert_called_once()
        assert await ledger.pending_outbox() == []
    finally:
        await ledger.close()


@pytest.mark.asyncio
async def test_redelivered_fill_retries_post_commit_work_without_double_fill():
    executor, _monitor, metadata = await _executor()
    original = executor.ledger.pending_outbox
    executor.ledger.pending_outbox = AsyncMock(side_effect=RuntimeError('query failed'))
    fill = _fill(metadata, size=5)
    await executor.handle_fill_update(fill)
    executor.ledger.pending_outbox = original
    await executor.handle_fill_update(fill)
    assert executor._committed_fill_work == {}
    assert (await executor.position_manager.get_position('TEST', 'yes'))['size'] == 5
    assert len(executor.position_manager.trades) == 1


@pytest.mark.asyncio
async def test_reconciliation_daemon_retries_without_redelivery():
    executor, _monitor, metadata = await _executor()
    original = executor.ledger.pending_outbox
    executor.ledger.pending_outbox = AsyncMock(side_effect=RuntimeError('query failed'))
    await executor.handle_fill_update(_fill(metadata, size=5))
    executor.ledger.pending_outbox = original
    executor.running = True
    executor.reconciliation_interval_seconds = .05

    async def reconcile():
        assert executor._committed_fill_work == {}
        executor.running = False

    executor.run_continuous_reconciliation_once = AsyncMock(side_effect=reconcile)
    await executor._continuous_reconciliation_loop()
    executor.run_continuous_reconciliation_once.assert_awaited_once()
