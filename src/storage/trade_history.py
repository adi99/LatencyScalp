"""Permanent removal of exit history from an existing SQLite ledger."""

import json
import sqlite3
from contextlib import closing

from sqlalchemy.dialects.sqlite import dialect
from sqlalchemy.schema import CreateTable

from .ledger import removed_exit_fills


def delete_exit_trades(path, fill_ids):
    """Delete exit fills and trade details atomically, keeping execution receipts."""
    if not fill_ids:
        return 0
    params = (json.dumps(fill_ids),)
    exits = ("SELECT exchange_fill_id FROM fills WHERE action='sell' "
             "AND exchange_fill_id IN (SELECT value FROM json_each(?))")
    events = f"SELECT event_id FROM fills WHERE exchange_fill_id IN ({exits})"
    with closing(sqlite3.connect(path.as_uri() + '?mode=rw', uri=True, timeout=5)) as db, db:
        db.execute('BEGIN IMMEDIATE')
        db.execute(str(CreateTable(removed_exit_fills, if_not_exists=True).compile(dialect=dialect())))
        db.execute(f'''INSERT OR IGNORE INTO removed_exit_fills
            (exchange_fill_id, exchange_order_id, size, price_cents, fee, processed_at)
            SELECT exchange_fill_id, exchange_order_id, size, price_cents, fee, processed_at
            FROM fills WHERE exchange_fill_id IN ({exits})''', params)
        db.execute(f"UPDATE event_inbox SET payload='{{}}' WHERE event_id IN ({events})", params)
        db.execute(f"DELETE FROM side_effect_outbox WHERE status='delivered' AND event_id IN ({events})", params)
        db.execute(f'DELETE FROM fill_effect_checkpoints WHERE exchange_fill_id IN ({exits})', params)
        db.execute(f'DELETE FROM trade_records WHERE exchange_fill_id IN ({exits})', params)
        return db.execute(f'DELETE FROM fills WHERE exchange_fill_id IN ({exits})', params).rowcount
