"""Atomic admission, bounded writes, crash recovery and lock timing."""
import asyncio
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from sqlalchemy import event, insert, select

from src.storage.ledger import (
    TransactionalLedger, capital_reservations, captured_events, daily_accounting,
    orders, position_cost_lots, strategy_decisions, writer_leases,
)
from tests._ledger_crash_worker import sample_order, sample_state
from tests.test_unsent_order_cleanup import _executor, _buy


def admission():
    order = {**sample_order(), 'client_order_id': 'new', 'order_id': None,
             'filled_size': 0, 'fees_paid': 0, 'status': 'pending'}
    reservation = {**sample_state()['reservations'][0], 'client_order_id': 'new', 'size': 3}
    return order, reservation


async def rows(ledger, table):
    async with ledger.engine.connect() as connection:
        return [dict(row) for row in (await connection.execute(select(table))).mappings()]


@pytest.mark.asyncio
async def test_admission_only_writes_affected_rows_and_recovers_after_restart(tmp_path):
    url = f"sqlite+aiosqlite:///{(tmp_path / 'ledger.db').as_posix()}"
    ledger = TransactionalLedger(url)
    await ledger.initialize()
    await ledger.sync_runtime_state(sample_state(), [sample_order()])
    tables = (position_cost_lots, capital_reservations, orders, daily_accounting)
    before = {t.name: await rows(ledger, t) for t in tables}
    statements = []

    def observe(conn, cursor, statement, parameters, context, many):
        statements.append(statement)

    event.listen(ledger.engine.sync_engine, 'before_cursor_execute', observe)
    ledger.configure_capture('session', 'config', 'sha')
    await ledger.admit_order(*admission())
    event.remove(ledger.engine.sync_engine, 'before_cursor_execute', observe)
    assert statements.count('BEGIN IMMEDIATE') == 1
    assert not any(s.startswith(('DELETE', 'UPDATE position_cost_lots', 'UPDATE daily_accounting'))
                   for s in statements)
    for table in tables:
        after = await rows(ledger, table)
        for previous in before[table.name]:
            assert previous in after  # Includes timestamps: unrelated rows are untouched.
    assert len(await rows(ledger, strategy_decisions)) == 1
    assert len(await rows(ledger, captured_events)) == 1
    await ledger.close()
    restarted = TransactionalLedger(url)
    state = await restarted.load_runtime_state()
    assert {r['client_order_id'] for r in state['reservations']} == {'new', 'client-1'}
    assert {o['client_order_id'] for o in state['orders']} == {'new', 'client-1'}
    await restarted.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', ['decision', 'fence'])
async def test_failure_rolls_back_whole_admission(failure, monkeypatch):
    ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
    await ledger.initialize()
    if failure == 'fence':
        ledger.configure_fencing('missing', 'owner', 1)
    else:
        original = ledger._record_decision

        async def fail_after_decision(*args):
            await original(*args)
            raise RuntimeError('injected after decision insert')

        monkeypatch.setattr(ledger, '_record_decision', fail_after_decision)
    with pytest.raises(RuntimeError):
        await ledger.admit_order(*admission())
    for table in (orders, capital_reservations, strategy_decisions):
        assert await rows(ledger, table) == []
    assert ledger.admission_timing_report()['failed'] == 1
    await ledger.close()


@pytest.mark.asyncio
async def test_executor_admission_never_exports_or_syncs_portfolio(monkeypatch):
    executor = await _executor()

    async def forbidden(*args):
        raise AssertionError('admission must not snapshot or sync the portfolio')

    monkeypatch.setattr(executor.position_manager, 'export_durable_state', forbidden)
    monkeypatch.setattr(executor.ledger, 'sync_runtime_state', forbidden)
    assert await _buy(executor) == 'new'
    assert len(await rows(executor.ledger, strategy_decisions)) == 1
    assert len(await rows(executor.ledger, capital_reservations)) == 1
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_database_lock_wait_is_separate_from_transaction_work(tmp_path):
    url = f"sqlite+aiosqlite:///{(tmp_path / 'locked.db').as_posix()}"
    ledger, blocker = TransactionalLedger(url), TransactionalLedger(url)
    await ledger.initialize()
    await blocker.initialize()
    started = asyncio.Event()

    def before_begin(conn, cursor, statement, parameters, context, many):
        if statement == 'BEGIN IMMEDIATE':
            started.set()

    event.listen(ledger.engine.sync_engine, 'before_cursor_execute', before_begin)
    async with blocker.engine.begin():
        task = asyncio.create_task(ledger.admit_order(*admission()))
        await asyncio.wait_for(started.wait(), 2)
        await asyncio.sleep(.05)
        assert not task.done()
    await asyncio.wait_for(task, 3)
    sample = ledger.admission_timings[-1]
    assert sample['lock_acquire_ms'] >= 40
    assert sample['transaction_ms'] >= 0
    assert sample['pool_wait_ms'] >= 0
    assert sample['committed']
    assert 0 <= sample['commit_ms'] <= sample['transaction_ms']
    assert ledger.admission_timing_report()['commit_ms']['samples'] == 1
    await ledger.close()
    await blocker.close()


@pytest.mark.asyncio
async def test_pool_wait_has_its_own_measurement():
    ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
    await ledger.initialize()
    async with ledger.engine.connect():
        task = asyncio.create_task(ledger.admit_order(*admission()))
        await asyncio.sleep(.05)
        assert not task.done()
    await asyncio.wait_for(task, 3)
    assert ledger.admission_timings[-1]['pool_wait_ms'] >= 40
    await ledger.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('committed', [False, True])
async def test_hard_crash_preserves_all_or_none_of_admission(tmp_path, committed):
    url = f"sqlite+aiosqlite:///{(tmp_path / 'crash.db').as_posix()}"
    step = 'admission-after-commit' if committed else 'admission-before-commit'
    result = await asyncio.to_thread(subprocess.run,
        [sys.executable, '-m', 'tests._ledger_crash_worker', url, step],
        cwd=Path(__file__).parents[1], capture_output=True, text=True, timeout=30)
    assert result.returncode == 91, result.stderr
    ledger = TransactionalLedger(url)
    for table in (orders, capital_reservations, strategy_decisions):
        assert len(await rows(ledger, table)) == int(committed)
    await ledger.close()


@pytest.mark.asyncio
async def test_repeated_admission_does_not_duplicate_decision_or_capture():
    ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
    await ledger.initialize()
    ledger.configure_capture('session', 'config', 'sha')
    await ledger.admit_order(*admission())
    await ledger.admit_order(*admission())
    for table in (orders, capital_reservations, strategy_decisions, captured_events):
        assert len(await rows(ledger, table)) == 1
    await ledger.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('lease_state', ['valid', 'replaced', 'expired'])
async def test_admission_enforces_current_writer_lease(lease_state):
    ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
    await ledger.initialize()
    now = datetime.now(timezone.utc)
    async with ledger.engine.begin() as connection:
        await connection.execute(insert(writer_leases).values(
            lease_key='writer', owner_id='owner',
            fencing_token=2 if lease_state == 'replaced' else 1,
            expires_at=now + timedelta(seconds=-30 if lease_state == 'expired' else 60),
            updated_at=now))
    ledger.configure_fencing('writer', 'owner', 1)
    if lease_state == 'valid':
        await ledger.admit_order(*admission())
        assert (await rows(ledger, strategy_decisions))[0]['fencing_token'] == 1
    else:
        with pytest.raises(RuntimeError, match='Stale writer fencing token'):
            await ledger.admit_order(*admission())
        for table in (orders, capital_reservations, strategy_decisions):
            assert await rows(ledger, table) == []
    await ledger.close()
