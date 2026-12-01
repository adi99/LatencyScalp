"""Writer lease renewal under a busy ledger, lapse recovery and takeover fencing."""
import asyncio
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import select, update

from src.storage import DatabaseLeaderLease, LeaseUnavailable
from src.storage.lease import LeaseFenced
from src.storage.ledger import TransactionalLedger, writer_leases


def url(path):
    return "sqlite+aiosqlite:///" + path.as_posix()


async def _expire(ledger):
    async with ledger.engine.begin() as connection:
        await connection.execute(update(writer_leases).values(
            expires_at=datetime.now(timezone.utc) - timedelta(seconds=1)))


async def _wait_for(condition, timeout=5.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while not condition():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not reached")
        await asyncio.sleep(0.02)


@pytest.mark.asyncio
async def test_renewal_does_not_wait_behind_the_ledger_connection(tmp_path):
    ledger = TransactionalLedger(url(tmp_path / "ledger.db"))
    lease = DatabaseLeaderLease(ledger, lease_key="k", owner_id="a", ttl_seconds=15, renew_interval_seconds=5)
    try:
        await lease.acquire()

        async def hold_ledger_connection():
            # The ledger's only pooled connection is checked out (callers queue
            # behind it) without a transaction holding SQLite's write lock.
            async with ledger.engine.connect():
                await asyncio.sleep(6)

        holder = asyncio.create_task(hold_ledger_connection())
        await asyncio.sleep(0.1)
        renewed = await asyncio.wait_for(lease.renew(), timeout=2)
        assert renewed.fencing_token == 1 and not lease.lost
        assert await asyncio.wait_for(lease.assert_held(), timeout=2) == 1
        holder.cancel()
        with pytest.raises(asyncio.CancelledError):
            await holder
    finally:
        await lease.stop()
        await ledger.close()


@pytest.mark.asyncio
async def test_transient_renewal_failures_retry_until_the_lease_could_expire(tmp_path):
    ledger = TransactionalLedger(url(tmp_path / "ledger.db"))
    lost = []
    lease = DatabaseLeaderLease(ledger, lease_key="k", owner_id="a", ttl_seconds=0.6,
                                renew_interval_seconds=0.05, retry_interval_seconds=0.05,
                                on_lost=lost.append)
    real_renew, failures = lease.renew, []

    async def flaky_renew():
        if len(failures) < 3:
            failures.append(1)
            raise TimeoutError("pool busy")
        return await real_renew()

    lease.renew = flaky_renew
    try:
        await lease.start()
        await _wait_for(lambda: len(failures) == 3)
        await asyncio.sleep(0.2)
        assert not lease.lost and lost == []

        async def always_fail():
            raise TimeoutError("pool busy")

        lease.renew = always_fail
        lease.recover = always_fail
        await _wait_for(lambda: lease.lost)
        assert len(lost) == 1 and not lease.fenced
    finally:
        lease.renewal_task.cancel()
        await ledger.close()


@pytest.mark.asyncio
async def test_a_lapsed_lease_nobody_took_is_recovered_with_its_token(tmp_path):
    ledger = TransactionalLedger(url(tmp_path / "ledger.db"))
    lost, regained = [], []
    lease = DatabaseLeaderLease(ledger, lease_key="k", owner_id="a", ttl_seconds=30,
                                renew_interval_seconds=0.05, retry_interval_seconds=0.05,
                                on_lost=lost.append, on_regained=regained.append)
    try:
        await lease.start()
        await _expire(ledger)
        with pytest.raises(RuntimeError, match="Stale writer fencing token"):
            await ledger.record_decision("during-lapse", "accepted", None, {})
        await _wait_for(lambda: regained)
        assert len(lost) == 1 and not lease.lost and not lease.fenced
        assert regained[0].fencing_token == 1 == ledger.fencing_token
        assert await lease.assert_held() == 1
        await ledger.record_decision("after-recovery", "accepted", None, {})
    finally:
        await lease.stop()
        await ledger.close()


@pytest.mark.asyncio
async def test_a_lease_another_writer_took_stays_fenced(tmp_path):
    path = tmp_path / "ledger.db"
    first_ledger, second_ledger = TransactionalLedger(url(path)), TransactionalLedger(url(path))
    lost = []
    first = DatabaseLeaderLease(first_ledger, lease_key="k", owner_id="first", ttl_seconds=30,
                                renew_interval_seconds=0.05, retry_interval_seconds=0.05, on_lost=lost.append)
    second = DatabaseLeaderLease(second_ledger, lease_key="k", owner_id="second", ttl_seconds=30,
                                 renew_interval_seconds=10)
    try:
        await first.start()
        first.renewal_task.cancel()
        await _expire(first_ledger)
        assert (await second.acquire()).fencing_token == 2
        with pytest.raises(LeaseFenced):
            await first.renew()
        with pytest.raises(LeaseUnavailable):
            await first.assert_held()
        assert first.lost and first.fenced and isinstance(lost[0], LeaseFenced)
        with pytest.raises(LeaseUnavailable):
            await first.recover()
        with pytest.raises(RuntimeError, match="Stale writer fencing token"):
            await first_ledger.record_decision("stale", "accepted", None, {})
    finally:
        await second.stop()
        await first_ledger.close()
        await second_ledger.close()


@pytest.mark.asyncio
async def test_the_lease_connection_closes_with_the_ledger(tmp_path):
    ledger = TransactionalLedger(url(tmp_path / "ledger.db"))
    lease = DatabaseLeaderLease(ledger, lease_key="k", owner_id="a")
    await lease.acquire()
    assert lease.engine is not ledger.engine
    await ledger.close()
    assert ledger._companion is None

    memory = TransactionalLedger("sqlite+aiosqlite:///:memory:")
    try:
        assert DatabaseLeaderLease(memory, lease_key="k", owner_id="a").engine is memory.engine
    finally:
        await memory.close()


@pytest.mark.asyncio
async def test_a_write_lock_held_past_one_renewal_is_survived_by_retrying(tmp_path):
    ledger = TransactionalLedger(url(tmp_path / "ledger.db"))
    lost = []
    lease = DatabaseLeaderLease(ledger, lease_key="k", owner_id="a", ttl_seconds=8,
                                renew_interval_seconds=0.1, retry_interval_seconds=0.1, on_lost=lost.append)
    try:
        await lease.start()
        before = lease.state.expires_at
        # Every ledger transaction begins IMMEDIATE, so this holds the write
        # lock longer than the lease connection's 5 s busy timeout.
        async with ledger.engine.begin() as connection:
            await connection.execute(select(1))
            await asyncio.sleep(5.5)
        await _wait_for(lambda: lease.state.expires_at > before + timedelta(seconds=5))
        assert not lease.lost and lost == []
    finally:
        await lease.stop()
        await ledger.close()
