"""Offline ledger maintenance for the VPS image; no trading configuration import."""
import asyncio
from pathlib import Path
import sys

from sqlalchemy import create_engine
from src.storage.ledger import TransactionalLedger
from src.storage.maintenance import migrate_database


async def maintain(action):
    for name in ('ledger.db', 'ledger-shadow.db'):
        path = Path('/app/data') / name
        if action == 'migrate':
            await migrate_database('sqlite+aiosqlite:///' + str(path))
        elif path.exists():
            engine = create_engine('sqlite:///file:' + str(path) + '?mode=ro&uri=true')
            try:
                with engine.connect() as connection:
                    TransactionalLedger._validate_schema(connection)
            finally:
                engine.dispose()


if __name__ == '__main__':
    if len(sys.argv) != 2 or sys.argv[1] not in ('check', 'migrate'):
        raise SystemExit('Use check or migrate')
    asyncio.run(maintain(sys.argv[1]))
