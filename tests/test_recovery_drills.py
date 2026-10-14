"""Storage fault and real backup/restore acceptance, entirely in temporary databases."""
import errno
from decimal import Decimal
import pytest
from src.storage.ledger import TransactionalLedger
from src.storage.maintenance import backup_database
from tests.test_transactional_ledger import fill_arguments


@pytest.mark.asyncio
async def test_backup_restore_preserves_exposure_cash_and_fill_deduplication(tmp_path):
    source, restored = tmp_path / 'original.db', tmp_path / 'restored.db'
    ledger = TransactionalLedger(f'sqlite+aiosqlite:///{source.as_posix()}')
    await ledger.initialize()
    assert await ledger.commit_fill(**fill_arguments())
    before = await ledger.load_runtime_state()
    # Backup a live WAL database using SQLite's backup API, then simulate a new host.
    backup_database(source, restored)
    await ledger.close()
    recovered = TransactionalLedger(f'sqlite+aiosqlite:///{restored.as_posix()}')
    try:
        await recovered.initialize()
        after = await recovered.load_runtime_state()
        assert after == before
        assert after['positions'][0]['size'] == 2
        assert Decimal(str(after['positions'][0]['total_cost_cents'])) == Decimal('83')
        assert Decimal(str(after['daily']['daily_pnl'])) == Decimal('-.03')
        assert not await recovered.commit_fill(**fill_arguments())
        assert await recovered.load_runtime_state() == after
    finally:
        await recovered.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('step', TransactionalLedger.COMMIT_STEPS)
async def test_disk_full_rolls_back_every_fill_boundary_then_replays_once(tmp_path, step):
    ledger = TransactionalLedger(f'sqlite+aiosqlite:///{(tmp_path / "ledger.db").as_posix()}')
    await ledger.initialize()
    def disk_full(current):
        if current == step:
            raise OSError(errno.ENOSPC, 'injected disk full')
    try:
        with pytest.raises(OSError):
            await ledger.commit_fill(**fill_arguments(), failure_injector=disk_full)
        assert (await ledger.load_runtime_state())['processed_fill_ids'] == set()
        assert await ledger.commit_fill(**fill_arguments())
        assert not await ledger.commit_fill(**fill_arguments())
    finally:
        await ledger.close()
