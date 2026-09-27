"""Non-fill runtime-state writes must never overwrite or pre-empt a fill commit."""

import asyncio

import pytest

from src.strategy.executor import _TaskReentrantLock
from tests.ledger_stub import LedgerStub
from tests.test_terminal_order_reconciliation import _executor, _fill


class _GatedLedger(LedgerStub):
    """Records each write when its transaction completes, optionally held open."""

    def __init__(self):
        super().__init__()
        self.writes = []
        self.sync_gate = None
        self.commit_gate = None
        self.commit_started = asyncio.Event()
        self.sync_started = asyncio.Event()

    @staticmethod
    def _position_sizes(runtime_state):
        return {
            f"{position['ticker']}:{position['side']}": position['size']
            for position in runtime_state.get('positions', [])
        }

    async def sync_runtime_state(self, runtime_state, order_rows=()):
        self.sync_started.set()
        if self.sync_gate is not None:
            await self.sync_gate.wait()
        self.writes.append(('sync', self._position_sizes(runtime_state)))

    async def commit_fill(self, **kwargs):
        self.commit_started.set()
        if self.commit_gate is not None:
            await self.commit_gate.wait()
        committed = await super().commit_fill(**kwargs)
        self.writes.append(('fill', self._position_sizes(kwargs['runtime_state'])))
        return committed


async def _settle():
    for _ in range(10):
        await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_slow_state_sync_cannot_overwrite_a_later_fill_commit():
    e, _monitor, metadata = await _executor()
    ledger = e.ledger = _GatedLedger()
    ledger.sync_gate = asyncio.Event()

    # A reservation/cleanup write starts first and its transaction is slow.
    sync_task = asyncio.create_task(e._persist_runtime_state([]))
    await ledger.sync_started.wait()

    # A fill arrives while that write is still in flight.
    fill_task = asyncio.create_task(e.handle_fill_update(_fill(metadata, size=5)))
    await _settle()
    ledger.sync_gate.set()
    await asyncio.wait_for(asyncio.gather(sync_task, fill_task), timeout=5)

    # The durable tables are rewritten wholesale, so the last write wins and
    # must be the one that includes the fill.
    assert [kind for kind, _ in ledger.writes] == ['sync', 'fill']
    assert ledger.writes[-1][1] == {'TEST:yes': 5}
    assert e.position_manager.positions['TEST:yes']['size'] == 5


@pytest.mark.asyncio
async def test_state_sync_waits_for_in_flight_fill_instead_of_persisting_it_early():
    e, _monitor, metadata = await _executor()
    ledger = e.ledger = _GatedLedger()
    ledger.commit_gate = asyncio.Event()

    fill_task = asyncio.create_task(e.handle_fill_update(_fill(metadata, size=5)))
    await ledger.commit_started.wait()

    # The fill is applied in memory but not yet committed. Persisting that
    # snapshot now would record its effect without the fill row, and a
    # restart would replay the fill on top of it.
    sync_task = asyncio.create_task(e._persist_runtime_state([]))
    await _settle()
    assert ledger.writes == []
    assert not sync_task.done()

    ledger.commit_gate.set()
    await asyncio.wait_for(asyncio.gather(fill_task, sync_task), timeout=5)
    assert ledger.writes == [('fill', {'TEST:yes': 5}), ('sync', {'TEST:yes': 5})]


@pytest.mark.asyncio
async def test_failed_fill_commit_is_never_persisted_by_a_waiting_sync():
    e, _monitor, metadata = await _executor()
    ledger = e.ledger = _GatedLedger()
    ledger.commit_gate = asyncio.Event()

    async def failing_commit(**kwargs):
        ledger.commit_started.set()
        await ledger.commit_gate.wait()
        raise RuntimeError('database unavailable')

    ledger.commit_fill = failing_commit
    fill_task = asyncio.create_task(e.handle_fill_update(_fill(metadata, size=5)))
    await ledger.commit_started.wait()
    sync_task = asyncio.create_task(e._persist_runtime_state([]))
    await _settle()

    ledger.commit_gate.set()
    await asyncio.wait_for(asyncio.gather(fill_task, sync_task, return_exceptions=True), timeout=5)
    # The fill was rolled back in memory; the waiting sync must not resurrect it.
    assert ledger.writes == [('sync', {})]
    assert 'TEST:yes' not in e.position_manager.positions


@pytest.mark.asyncio
async def test_fill_lock_is_reentrant_for_owner_and_exclusive_for_other_tasks():
    lock = _TaskReentrantLock()
    order = []

    async def other():
        async with lock:
            order.append('other')

    async with lock:
        async with lock:  # Terminal cleanup persists state inside a fill.
            order.append('nested')
        task = asyncio.create_task(other())
        await _settle()
        assert order == ['nested']
        assert lock.locked()
    await asyncio.wait_for(task, timeout=5)
    assert order == ['nested', 'other']
    assert not lock.locked()


@pytest.mark.asyncio
async def test_fill_lock_releases_after_exception():
    lock = _TaskReentrantLock()
    with pytest.raises(ValueError):
        async with lock:
            async with lock:
                raise ValueError('boom')
    assert not lock.locked()
    await asyncio.wait_for(lock.__aenter__(), timeout=1)
    await lock.__aexit__(None, None, None)
