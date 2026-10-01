import subprocess
import sys
import sqlite3
import uuid
from pathlib import Path

import pytest
from sqlalchemy import func, select

from src.storage.ledger import (
    TransactionalLedger, capital_reservations, daily_accounting,
    fill_effect_checkpoints, fills, inbox, orders, outbox,
    position_cost_lots, trade_records,
)
from tests._ledger_crash_worker import sample_order, sample_state


def fill_arguments():
    return {
        "fill": {
            "exchange_fill_id": "fill-1", "event_id": "fill:fill-1",
            "client_order_id": "client-1", "exchange_order_id": "order-1",
            "ticker": "KXTEST-YES", "side": "yes", "action": "buy",
            "size": 2, "price_cents": 41.5, "fee": 0.03,
        },
        "raw_payload": {"type": "fill", "trade_id": "fill-1"},
        "checkpoints": ["metadata_accounted", "position_applied", "fee_accounted"],
        "runtime_state": sample_state(),
        "order": sample_order(),
        "outbox_events": [{"topic": "metrics", "payload": {"fill_id": "fill-1"}}],
    }


@pytest.fixture
def ledger_database_path():
    directory = Path(__file__).parents[1] / ".ledger-test-data"
    directory.mkdir(exist_ok=True)
    path = directory / f"{uuid.uuid4().hex}.db"
    yield path
    for candidate in (path, Path(f"{path}-shm"), Path(f"{path}-wal")):
        if candidate.exists():
            candidate.unlink()


@pytest.mark.asyncio
@pytest.mark.parametrize("crash_step", TransactionalLedger.COMMIT_STEPS)
async def test_hard_crash_after_every_fill_step_restarts_identically(ledger_database_path, crash_step):
    database = ledger_database_path
    url = f"sqlite+aiosqlite:///{database.as_posix()}"
    result = subprocess.run(
        [sys.executable, "-m", "tests._ledger_crash_worker", url, crash_step],
        cwd=Path(__file__).parents[1], capture_output=True, text=True, timeout=30,
    )
    assert result.returncode == 91, result.stderr

    restarted = TransactionalLedger(url)
    await restarted.initialize()
    assert (await restarted.load_runtime_state())["processed_fill_ids"] == set()

    assert await restarted.commit_fill(**fill_arguments()) is True
    recovered = await restarted.load_runtime_state()
    assert recovered["processed_fill_ids"] == {"fill-1"}
    assert recovered["positions"] == sample_state()["positions"]
    assert recovered["reservations"] == sample_state()["reservations"]

    table_counts = {}
    async with restarted.engine.connect() as connection:
        for table in (
            inbox, fills, fill_effect_checkpoints, orders, position_cost_lots,
            capital_reservations, daily_accounting, trade_records, outbox,
        ):
            table_counts[table.name] = await connection.scalar(
                select(func.count()).select_from(table)
            )
    assert table_counts == {
        "event_inbox": 1, "fills": 1, "fill_effect_checkpoints": 3,
        "orders": 1, "position_cost_lots": 1, "capital_reservations": 1,
        "daily_accounting": 1, "trade_records": 1, "side_effect_outbox": 1,
    }
    assert await restarted.commit_fill(**fill_arguments()) is False
    await restarted.close()


@pytest.mark.asyncio
async def test_raw_inbox_and_strategy_decisions_are_idempotent(ledger_database_path):
    url = f"sqlite+aiosqlite:///{ledger_database_path.as_posix()}"
    ledger = TransactionalLedger(url)
    await ledger.initialize()
    assert await ledger.record_raw_message("order:o1:open", "order", {"status": "open"})
    assert not await ledger.record_raw_message("order:o1:open", "order", {"status": "open"})
    await ledger.record_decision("decision-1", "rejected", "stale_book", {"age": 3.2})
    await ledger.record_decision("decision-1", "rejected", "stale_book", {"age": 3.2})
    await ledger.close()


@pytest.mark.asyncio
async def test_initialize_rejects_outdated_daily_accounting_schema(
    ledger_database_path,
):
    connection = sqlite3.connect(ledger_database_path)
    connection.execute(
        "CREATE TABLE daily_accounting ("
        "accounting_day DATE PRIMARY KEY, net_realized_pnl NUMERIC NOT NULL, "
        "fees NUMERIC NOT NULL, trade_count INTEGER NOT NULL, updated_at DATETIME NOT NULL)"
    )
    connection.commit()
    connection.close()

    ledger = TransactionalLedger(
        f"sqlite+aiosqlite:///{ledger_database_path.as_posix()}"
    )
    try:
        with pytest.raises(RuntimeError, match="daily_accounting missing.*portfolio_state"):
            await ledger.initialize()
    finally:
        await ledger.close()


@pytest.mark.asyncio
async def test_initialize_rejects_integer_contract_columns():
    from sqlalchemy import MetaData, Integer
    from src.storage.ledger import metadata

    ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
    old = MetaData()
    for table in metadata.sorted_tables:
        table.to_metadata(old)
    old.tables['orders'].c.quantity.type = Integer()
    try:
        async with ledger.engine.begin() as connection:
            await connection.run_sync(old.create_all)
        with pytest.raises(RuntimeError, match='orders.quantity requires NUMERIC'):
            await ledger.initialize()
    finally:
        await ledger.close()
