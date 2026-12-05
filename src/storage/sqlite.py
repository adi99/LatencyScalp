"""SQLite URL validation shared by configuration and storage tools."""

from pathlib import Path
from contextlib import asynccontextmanager

from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError


@asynccontextmanager
async def ledger_read_connection(engine):
    """Open a consistent read snapshot without asking SQLite for the writer lock."""
    async with engine.connect() as connection:
        await connection.execution_options(ledger_read=True)
        yield connection


def project_ledger_path(root: Path, *, paper: bool = False) -> Path:
    """Resolve the runtime ledger and refuse links outside the project."""
    root = root.resolve()
    name = 'ledger-shadow.db' if paper else 'ledger.db'
    path = (root / 'data' / name).resolve()
    if not path.is_relative_to(root):
        raise ValueError(f'{name} must resolve inside the project directory')
    return path


def sqlite_database_path(url: str, *, allow_memory: bool = False) -> str:
    """Accept plain local SQLite files; URI options must not bypass durability."""
    try:
        parsed = make_url(url)
    except ArgumentError as exc:
        raise ValueError("LEDGER_DATABASE_URL must be a valid SQLite URL") from exc
    if parsed.drivername != "sqlite+aiosqlite" or parsed.host or parsed.username:
        raise ValueError("LEDGER_DATABASE_URL must use sqlite+aiosqlite:/// with a local file")
    database = parsed.database
    if parsed.query or not database or database.startswith(("file:", "//", "\\\\")):
        raise ValueError("LEDGER_DATABASE_URL must name a local file without URI/query options")
    if database == ":memory:" and not allow_memory:
        raise ValueError("LEDGER_DATABASE_URL must use a persistent file, not :memory:")
    return database
