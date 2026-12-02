"""Ledger indexes, unique-key validation, and the operator journal's journal mode."""
import sqlite3
from datetime import datetime, timezone

import pytest
from sqlalchemy import MetaData

from src.dashboard import analytics
from src.dashboard.operations import Journal
from src.storage.ledger import LEDGER_INDEXES, TransactionalLedger, metadata
from src.storage.retention import ANALYTICS_EVENT_TYPES_SQL


def url(path):
    return "sqlite+aiosqlite:///" + path.as_posix()


def _plan(path, sql, args):
    with sqlite3.connect(path) as db:
        return " ".join(row[3] for row in db.execute("EXPLAIN QUERY PLAN " + sql, args))


@pytest.mark.asyncio
async def test_dashboard_time_filters_use_the_ledger_indexes(tmp_path):
    path = tmp_path / "ledger.db"
    ledger = TransactionalLedger(url(path))
    await ledger.initialize()
    await ledger.close()
    day = datetime.now(timezone.utc).date().isoformat()
    where, args = analytics.captured_clause(analytics.filters({"start": day, "end": day}))
    plan = _plan(path, f"SELECT count(*) FROM captured_events WHERE event_type='strategy_evaluation' AND {where}", args)
    assert "ix_captured_events_type_time" in plan and "event_type=? AND wall_time>? AND wall_time<?" in plan
    where, args = analytics.clause(analytics.filters({"start": day, "end": day}), "created_at", "'x'", "'x'")
    plan = _plan(path, f"SELECT count(*) FROM strategy_decisions WHERE decision='rejected' AND {where}", args)
    assert "ix_strategy_decisions_decision_time" in plan
    for clause, index in [("NOT IN", "raw"), ("IN", "analytics")]:
        plan = _plan(path, "SELECT sequence, capture_session_id, wall_time FROM captured_events "
                     f"INDEXED BY ix_captured_events_{index}_retention "
                     f"WHERE wall_time < ? AND event_type {clause} ({ANALYTICS_EVENT_TYPES_SQL}) "
                     "ORDER BY wall_time, sequence LIMIT ?", (day, 1000))
        assert f"ix_captured_events_{index}_retention" in plan and "wall_time<?" in plan


@pytest.mark.asyncio
async def test_startup_adds_indexes_to_a_ledger_created_without_them(tmp_path):
    path = tmp_path / "ledger.db"
    ledger = TransactionalLedger(url(path))
    await ledger.initialize()
    await ledger.close()
    with sqlite3.connect(path) as db:
        for index in LEDGER_INDEXES:
            db.execute(f"DROP INDEX {index.name}")
    ledger = TransactionalLedger(url(path))
    await ledger.initialize()
    await ledger.close()
    with sqlite3.connect(path) as db:
        names = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='index'")}
    assert {index.name for index in LEDGER_INDEXES} <= names


@pytest.mark.asyncio
async def test_a_ledger_missing_a_unique_key_is_refused(tmp_path):
    old = MetaData()
    for table in metadata.sorted_tables:
        table.to_metadata(old)
    copy = old.tables["captured_events"]
    copy.constraints = {c for c in copy.constraints if getattr(c, "name", None) != "uq_capture_session_event"}
    path = tmp_path / "ledger.db"
    ledger = TransactionalLedger(url(path))
    try:
        async with ledger.engine.begin() as connection:
            await connection.run_sync(old.create_all)
        with pytest.raises(RuntimeError, match=r"captured_events lacks unique \[\['capture_session_id', 'event_id'\]\]"):
            await ledger.initialize()
    finally:
        await ledger.close()


def test_the_day_wide_text_prefilter_keeps_times_with_utc_offsets(tmp_path):
    path = tmp_path / "times.db"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE t (at TEXT)")
        db.executemany("INSERT INTO t VALUES (?)", [
            ("2026-11-30T23:00:00-05:00",),  # 2026-12-01 04:00 UTC: inside
            ("2026-12-01 03:00:00+05:00",),  # 2026-11-30 22:00 UTC: outside
            ("2026-12-01 12:00:00.000000",), ("2026-12-02 00:00:00.000000",)])
        where, args = analytics.clause({"start": "2026-12-01", "end": "2026-12-01", "mode": "all", "sport": ""},
                                       "at", "'x'", "'x'")
        kept = sorted(row[0] for row in db.execute(f"SELECT at FROM t WHERE {where}", args))
    assert kept == ["2026-11-30T23:00:00-05:00", "2026-12-01 12:00:00.000000"]


def test_the_operator_journal_uses_wal(tmp_path):
    Journal(tmp_path / "operator.db")
    with sqlite3.connect(tmp_path / "operator.db") as db:
        assert db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
