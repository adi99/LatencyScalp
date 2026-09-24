"""Apply idempotent ledger schema migrations before a deployment starts."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import Config
from src.storage import TransactionalLedger


async def migrate() -> None:
    ledger = TransactionalLedger(Config.LEDGER_DATABASE_URL)
    try:
        await ledger.initialize()
    finally:
        await ledger.close()


if __name__ == "__main__":
    asyncio.run(migrate())
    print("Ledger migrations completed")
