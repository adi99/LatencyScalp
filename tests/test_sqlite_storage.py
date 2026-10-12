import asyncio
from pathlib import Path
import sqlite3

import pytest
from sqlalchemy import Integer, MetaData, func, select

from config import Config, _resolve_ledger_url
from src.storage import DatabaseLeaderLease, LeaseUnavailable, TransactionalLedger
from src.storage.ledger import fills, metadata
from src.storage.maintenance import backup_database, migrate_database
from src.storage.sqlite import sqlite_database_path
from tests.test_transactional_ledger import fill_arguments


def url(path):
    return f"sqlite+aiosqlite:///{path.as_posix()}"


@pytest.mark.parametrize("value", [
    "postgresql+asyncpg://db/ledger", "sqlite+aiosqlite:///:memory:",
    "sqlite+aiosqlite:///", "sqlite+aiosqlite:///file:ledger?mode=memory&uri=true",
    "sqlite+aiosqlite://///server/share/ledger.db", "invalid", "sqlite+aiosqlite:///db?mode=ro",
])
def test_runtime_config_rejects_nonpersistent_or_nonlocal_ledger(value):
    config = type("SQLiteConfig", (Config,), {"LEDGER_DATABASE_URL": value})
    assert any("LEDGER_DATABASE_URL" in error for error in config.validate())
    assert _resolve_ledger_url(value) == value


def test_live_mode_allows_local_sqlite(tmp_path):
    config = type("SQLiteConfig", (Config,), {
        "OPERATING_MODE": "live", "LEDGER_DATABASE_URL": url(tmp_path / "live.db"),
    })
    assert not any("ledger" in error.lower() or "sqlite" in error.lower() for error in config.validate())
    assert sqlite_database_path(url(tmp_path / "live.db")) == (tmp_path / "live.db").as_posix()


@pytest.mark.asyncio
async def test_durable_pragmas_reapplied_after_reconnect(tmp_path):
    ledger = TransactionalLedger(url(tmp_path / "ledger.db"))
    try:
        for _ in range(2):
            await ledger.initialize()
            async with ledger.engine.connect() as connection:
                for pragma, expected in [("journal_mode", "wal"), ("synchronous", 2), ("busy_timeout", 5000)]:
                    assert (await connection.exec_driver_sql(f"PRAGMA {pragma}")).scalar() == expected
            await ledger.engine.dispose()
    finally:
        await ledger.close()


@pytest.mark.asyncio
async def test_concurrent_fills_are_applied_once_across_connections(tmp_path):
    ledgers = [TransactionalLedger(url(tmp_path / "ledger.db")) for _ in range(2)]
    try:
        await asyncio.gather(*(ledger.initialize() for ledger in ledgers))
        results = await asyncio.gather(*(
            ledgers[i % 2].commit_fill(**fill_arguments()) for i in range(20)
        ))
        assert results.count(True) == 1
        async with ledgers[0].engine.connect() as connection:
            assert await connection.scalar(select(func.count()).select_from(fills)) == 1
    finally:
        for ledger in ledgers:
            await ledger.close()


@pytest.mark.asyncio
async def test_concurrent_lease_acquisition_has_one_owner(tmp_path):
    ledgers = [TransactionalLedger(url(tmp_path / "ledger.db")) for _ in range(2)]
    leases = [DatabaseLeaderLease(ledger, lease_key="account:7", owner_id=str(i)) for i, ledger in enumerate(ledgers)]
    try:
        results = await asyncio.gather(*(lease.acquire() for lease in leases), return_exceptions=True)
        assert sum(isinstance(result, LeaseUnavailable) for result in results) == 1
        assert sum(lease.state is not None for lease in leases) == 1
    finally:
        for lease, ledger in zip(leases, ledgers):
            await lease.stop()
            await ledger.close()


def test_backup_includes_wal_and_never_overwrites(tmp_path):
    source, destination = tmp_path / "ledger.db", tmp_path / "backup.db"
    with sqlite3.connect(source) as writer:
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("PRAGMA wal_autocheckpoint=0")
        writer.execute("CREATE TABLE history (value TEXT)")
        writer.execute("INSERT INTO history VALUES ('preserve me')")
        writer.commit()
        assert Path(str(source) + "-wal").stat().st_size > 0
        backup_database(source, destination)
        with sqlite3.connect(destination) as reader:
            assert reader.execute("SELECT value FROM history").fetchall() == [("preserve me",)]
        with pytest.raises(FileExistsError):
            backup_database(source, destination)
        with pytest.raises(FileExistsError):
            backup_database(source, source)


@pytest.mark.asyncio
async def test_migration_preserves_existing_fills_and_backups(tmp_path):
    path = tmp_path / "ledger.db"
    ledger = TransactionalLedger(url(path))
    try:
        await ledger.initialize()
        await ledger.commit_fill(**fill_arguments())
        before = await ledger.load_runtime_state()
    finally:
        await ledger.close()
    backup = await migrate_database(url(path))
    assert backup.is_file()
    with sqlite3.connect(backup) as reader:
        assert reader.execute("SELECT count(*) FROM fills").fetchone()[0] == 1
    restored = TransactionalLedger(url(path))
    try:
        await restored.initialize()
        assert await restored.load_runtime_state() == before
        assert not await restored.commit_fill(**fill_arguments())
    finally:
        await restored.close()
    second_backup = await migrate_database(url(path))
    assert second_backup != backup


@pytest.mark.asyncio
async def test_migration_refuses_old_integer_quantity_ledgers(tmp_path):
    # Old ledgers stored contract quantities as INTEGER; they are not converted.
    path = tmp_path / "ledger.db"
    ledger = TransactionalLedger(url(path))
    old = MetaData()
    for table in metadata.sorted_tables:
        table.to_metadata(old)
    old.tables["fills"].c["size"].type = Integer()
    try:
        async with ledger.engine.begin() as connection:
            await connection.run_sync(old.create_all)
    finally:
        await ledger.close()
    with pytest.raises(RuntimeError, match="fills.size requires NUMERIC"):
        await migrate_database(url(path))
    with sqlite3.connect(path) as reader:
        assert dict((row[1], row[2]) for row in reader.execute("PRAGMA table_info(fills)"))["size"] == "INTEGER"


@pytest.mark.asyncio
async def test_migration_refuses_active_writer(tmp_path):
    path = tmp_path / "ledger.db"
    ledger = TransactionalLedger(url(path))
    lease = DatabaseLeaderLease(ledger, lease_key="account", owner_id="owner")
    try:
        await lease.acquire()
        with pytest.raises(RuntimeError, match="Stop the bot"):
            await migrate_database(url(path))
    finally:
        await lease.stop()
        await ledger.close()


@pytest.mark.asyncio
async def test_migration_rolls_back_unknown_schema(tmp_path):
    path = tmp_path / "ledger.db"
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE orders (client_order_id TEXT PRIMARY KEY, custom_history TEXT)")
        connection.execute("INSERT INTO orders VALUES ('original', 'retain this')")
    with pytest.raises(RuntimeError, match="Unsupported ledger schema: orders missing"):
        await migrate_database(url(path))
    with sqlite3.connect(path) as connection:
        assert connection.execute("SELECT * FROM orders").fetchall() == [("original", "retain this")]
