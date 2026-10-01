"""Back up and upgrade the SQLite ledger before a deployment starts."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import Config
from src.storage.maintenance import migrate_database


async def migrate() -> None:
    backup = await migrate_database(Config.LEDGER_DATABASE_URL)
    if backup:
        print(f"Pre-migration backup: {backup}")


if __name__ == "__main__":
    asyncio.run(migrate())
    print("Ledger migrations completed")
