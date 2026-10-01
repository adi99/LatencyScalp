"""Consistent SQLite backups and explicit, history-preserving schema upgrades."""

import asyncio
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
import sqlite3
import uuid

from sqlalchemy import MetaData, inspect
from sqlalchemy.schema import CreateTable

from .ledger import TransactionalLedger, metadata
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


def _upgrade_schema(connection) -> None:
    """Upgrade known integer-quantity schemas; refuse unknown column changes."""
    inspector = inspect(connection)
    existing = set(inspector.get_table_names())
    for name, quantities in {
        "orders": ("quantity", "filled_quantity"),
        "fills": ("size",),
        "position_cost_lots": ("size",),
        "capital_reservations": ("size",),
    }.items():
        if name not in existing:
            continue
        columns = {c["name"]: c for c in inspector.get_columns(name)}
        expected = metadata.tables[name]
        if set(columns) != set(expected.columns.keys()):
            raise RuntimeError(f"Unsupported ledger schema: {name} columns differ")
        if not any(str(columns[q]["type"]).upper() == "INTEGER" for q in quantities):
            continue
        # Save user-created indexes/triggers as well as every row. Unique
        # constraints are recreated from the current table definition.
        extras = connection.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE tbl_name=? "
            "AND type IN ('index', 'trigger') AND sql IS NOT NULL", (name,),
        ).scalars().all()
        temporary = expected.to_metadata(MetaData(), name=f"_upgrade_{name}")
        connection.execute(CreateTable(temporary))
        names = ", ".join(f'"{c}"' for c in expected.columns.keys())
        connection.exec_driver_sql(
            f'INSERT INTO "{temporary.name}" ({names}) SELECT {names} FROM "{name}"'
        )
        # SQLite type affinity preserves existing numeric values; verify every
        # column before replacing the old table. The surrounding transaction
        # rolls back the entire upgrade on any error.
        different = connection.exec_driver_sql(
            f'SELECT {names} FROM "{name}" EXCEPT SELECT {names} FROM "{temporary.name}"'
        ).first()
        if different is not None:
            raise RuntimeError(f"Migration changed records in {name}")
        connection.exec_driver_sql(f'DROP TABLE "{name}"')
        connection.exec_driver_sql(f'ALTER TABLE "{temporary.name}" RENAME TO "{name}"')
        for sql in extras:
            connection.exec_driver_sql(sql)
    if "daily_accounting" in existing:
        columns = {c["name"] for c in inspector.get_columns("daily_accounting")}
        if columns == set(metadata.tables["daily_accounting"].columns.keys()) - {"portfolio_state"}:
            connection.exec_driver_sql("ALTER TABLE daily_accounting ADD COLUMN portfolio_state JSON")
    metadata.create_all(connection)
    TransactionalLedger._validate_schema(connection)


async def migrate_database(database_url: str) -> Path | None:
    """Back up and migrate while holding the SQLite write lock; require no writer."""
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
            await connection.run_sync(_upgrade_schema)
    finally:
        await ledger.close()
    return backup
