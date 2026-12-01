"""Consistent SQLite backups and explicit, history-preserving schema upgrades."""

import asyncio
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
import sqlite3
import uuid

from sqlalchemy import inspect

from .ledger import TransactionalLedger, create_missing_indexes, metadata
from .sqlite import sqlite_database_path


def backup_database(source: Path, destination: Path) -> Path:
    """Snapshot committed pages, including WAL, without overwriting any file."""
    source, destination = source.resolve(), destination.resolve()
    if not source.is_file():
        raise FileNotFoundError(source)
    destination.parent.mkdir(parents=True, exist_ok=True)
    # Exclusive creation also rejects source == destination and existing backups.
    with destination.open("xb"):
        pass
    try:
        with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as reader:
            with closing(sqlite3.connect(destination)) as writer:
                reader.backup(writer)
                if writer.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                    raise RuntimeError("SQLite backup failed integrity verification")
    except BaseException:
        destination.unlink(missing_ok=True)
        raise
    return destination


def _create_schema(connection) -> None:
    """Create missing tables; refuse a ledger whose schema is not current."""
    metadata.create_all(connection)
    TransactionalLedger._validate_schema(connection)
    create_missing_indexes(connection)


async def migrate_database(database_url: str) -> Path | None:
    """Back up, then create missing tables, while holding the SQLite write lock.

    Requires no active writer. A ledger in an older schema is refused, not
    converted.
    """
    path = Path(sqlite_database_path(database_url))
    existed = path.is_file()
    backup = None
    ledger = TransactionalLedger(database_url)
    try:
        async with ledger.engine.begin() as connection:
            tables = await connection.run_sync(lambda c: inspect(c).get_table_names())
            if "writer_leases" in tables:
                active = await connection.exec_driver_sql(
                    "SELECT 1 FROM writer_leases WHERE julianday(expires_at) > julianday('now') LIMIT 1"
                )
                if active.first():
                    raise RuntimeError("Stop the bot and wait for its writer lease to expire before migration")
            if existed:
                stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                backup = await asyncio.to_thread(
                    backup_database, path,
                    path.parent / "backups" / f"{path.stem}-{stamp}-{uuid.uuid4().hex[:8]}.db",
                )
            await connection.run_sync(_create_schema)
    finally:
        await ledger.close()
    return backup
