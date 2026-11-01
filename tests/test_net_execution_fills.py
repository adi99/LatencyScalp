import pytest
from sqlalchemy import select

from src.storage.ledger import TransactionalLedger, execution_samples
from src.strategy.execution_samples import ExecutionSampleRecorder
from tests.test_terminal_order_reconciliation import _executor, _fill
from tests.test_transactional_ledger import fill_arguments


@pytest.mark.asyncio
async def test_net_evidence_is_atomic_with_sells_and_counts_partial_exits_once():
    executor, _, metadata = await _executor('sell')
    ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
    await ledger.initialize()
    executor.ledger = ledger
    quality = executor._quality_engine()
    recorder = ExecutionSampleRecorder(ledger, run_id='run', mode='live', dashboard_revision='rev',
                                       trading_venues='kalshi')
    quality.sample_sink = recorder
    position = executor.position_manager.positions['TEST:yes']
    position.update(position_id='entry', lifetime_entry_quantity=10,
                    remaining_entry_fees='.10', entry_fees_known=True)
    try:
        first = _fill(metadata, 'first', 5)
        first['fee_cost'] = '.10'
        await executor.handle_fill_update(first)
        assert quality.net_execution_summary()['kalshi']['closed_positions'] == 0
        second = _fill(metadata, 'second', 5)
        second.update(fee_cost='.10', yes_price_dollars='.60')
        await executor.handle_fill_update(second)
        await executor.handle_fill_update(second)
        summary = quality.net_execution_summary()['kalshi']
        assert summary['closed_positions'] == 1
        assert summary['net_pnl_dollars'] == pytest.approx(.2)
        # No telemetry worker has run: these rows were committed with each fill.
        async with ledger.engine.connect() as connection:
            rows = (await connection.execute(select(execution_samples))).mappings().all()
        assert len(rows) == 2
        assert all(r['kind'] == 'realized_exit' and r['run_id'] == 'run' for r in rows)
        assert sum(r['details']['net_pnl_dollars'] for r in rows) == pytest.approx(.2)
    finally:
        await quality.close()
        await ledger.close()


@pytest.mark.asyncio
async def test_failed_fill_commit_cannot_leave_profitability_evidence_behind():
    ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
    await ledger.initialize()
    args = fill_arguments()
    args['fill']['trade'] = {
        'net_execution': dict(fill_id='fill-1', venue='kalshi', position_id='entry',
                              entry_quantity=2, quantity=2, net_pnl_dollars=-1,
                              fees_known=True, position_closed=True),
        'net_execution_run': dict(run_id='r', mode='live', dashboard_revision='rev', trading_venues='kalshi'),
    }
    def fail_after_evidence(step):
        if step == 'outbox':
            raise RuntimeError('crash after net evidence insert')
    try:
        with pytest.raises(RuntimeError, match='crash after'):
            await ledger.commit_fill(**args, failure_injector=fail_after_evidence)
        async with ledger.engine.connect() as connection:
            assert (await connection.execute(select(execution_samples))).all() == []
        assert await ledger.commit_fill(**args)
        assert not await ledger.commit_fill(**args)
        async with ledger.engine.connect() as connection:
            assert len((await connection.execute(select(execution_samples))).all()) == 1
    finally:
        await ledger.close()
