"""Create a verified SQLite backup, including committed WAL data."""

import argparse
from datetime import datetime, timezone
from pathlib import Path
import sys
import uuid

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import Config
from src.storage.maintenance import backup_database
from src.storage.sqlite import sqlite_database_path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path,
                        help="SQLite file to back up, such as data/operator.db (default: the configured ledger)")
    parser.add_argument("--output", type=Path, help="New backup file; existing files are never overwritten")
    args = parser.parse_args()
    source = args.source or Path(sqlite_database_path(Config.LEDGER_DATABASE_URL))
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    destination = args.output or source.parent / "backups" / f"{source.stem}-{stamp}-{uuid.uuid4().hex[:8]}.db"
    print(f"Verified backup: {backup_database(source, destination)}")


if __name__ == "__main__":
    main()
