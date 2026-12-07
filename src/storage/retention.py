"""Bounded ledger retention for reconciliation runs and captured events.

Live reconciliation stores a run every few seconds and event capture stores
every feed message, so without retention the ledger grows without limit.

What is kept, and for whom:

- **Reconciliation runs.** Every run of the last ``reconciliation_days`` full
  UTC days. Before that, the last run of each UTC day, which carries that
  day's account evidence for the dashboard's bankroll history, and every run
  that recorded a discrepancy, for audit.
- **Captured events.** Analytics and session records (strategy evaluations,
  price verifications, capture session headers) for ``analytics_days``, which
  covers the dashboard's longest analytics range. Everything else, which is
  raw feed, order and fill traffic used only by replay, for ``capture_days``.
  A session that lost events is recorded in ``capture_retention``, so a
  replay of it reports that it starts partway through.

Retention uses its own connection, not the engine's single ledger connection:
SQLite folds the write-ahead log back into the database during commits, which
can take over a second after many deletes, and a fill must not queue behind
that. Every delete runs in a short batch transaction that checks the writer
fence, with a pause between batches. Space freed by deletes is reused by SQLite; shrinking the file is
a manual ``VACUUM`` with the engine stopped (dashboard/OPERATIONS.md).
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections import Counter
from datetime import datetime, time as day_time, timedelta, timezone
from typing import Any, Dict, Optional

from sqlalchemy import text

from .sqlite import ledger_read_connection

logger = logging.getLogger(__name__)

# Captured event types the dashboard's analytics and opportunity views read.
ANALYTICS_EVENT_TYPES = (
    "strategy_evaluation", "betfair_odds_verification", "pinnodds_rest_verification",
    "capture_session", "capture_incomplete",
)
ANALYTICS_EVENT_TYPES_SQL = ", ".join(f"'{event_type}'" for event_type in ANALYTICS_EVENT_TYPES)
BATCH_ROWS = 1000
BATCH_PAUSE_SECONDS = 0.05


def _stamp(value: datetime) -> str:
    """A UTC instant in the ledger's stored DateTime format."""
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value.strftime("%Y-%m-%d %H:%M:%S.%f")


def _midnight(value: datetime) -> datetime:
    return datetime.combine(value.astimezone(timezone.utc).date(), day_time(), tzinfo=timezone.utc)


class LedgerRetention:
    """Applies retention to one ledger. Resumable: deletes are idempotent.

    Captured events can arrive out of timestamp order. Select expired rows
    by wall time on every pass so late inserts are eligible too.
    """

    def __init__(self, ledger, *, reconciliation_days: int, capture_days: int, analytics_days: int,
                 batch_rows: int = BATCH_ROWS, pause_seconds: float = BATCH_PAUSE_SECONDS):
        if min(reconciliation_days, capture_days, analytics_days) < 1 or batch_rows < 1:
            raise ValueError("Retention windows and batch size must be positive")
        self.ledger = ledger
        # The same file and pragmas on a separate connection; an in-memory
        # ledger has nothing to share a file with, so it uses its own engine.
        from .sqlite import sqlite_database_path
        if sqlite_database_path(ledger.database_url, allow_memory=True) == ":memory:":
            self._connection_owner, self.engine = None, ledger.engine
        else:
            from .ledger import TransactionalLedger
            self._connection_owner = TransactionalLedger(ledger.database_url, name="retention")
            self.engine = self._connection_owner.engine
        self.reconciliation_days = reconciliation_days
        self.capture_days = capture_days
        self.analytics_days = max(analytics_days, capture_days)
        self.batch_rows = batch_rows
        self.pause_seconds = pause_seconds
        self.next_run_id = 0

    async def _first_key_at(self, table: str, key: str, column: str, at: datetime) -> int:
        """First key whose time is at or after ``at``; one past the last key if none."""
        async with ledger_read_connection(self.engine) as connection:
            # Separate statements: SQLite answers a lone min() or max() from
            # the key index, but scans the table for both in one statement.
            low = (await connection.execute(text(f"SELECT min({key}) FROM {table}"))).scalar()
            high = (await connection.execute(text(f"SELECT max({key}) FROM {table}"))).scalar()
            if low is None:
                return 0
            threshold, high = _stamp(at), high + 1
            while low < high:
                middle = (low + high) // 2
                row = (await connection.execute(text(
                    f"SELECT {key}, {column} >= :at FROM {table} WHERE {key} >= :middle ORDER BY {key} LIMIT 1"
                ), {"at": threshold, "middle": middle})).first()
                if row is None or row[1]:
                    high = middle
                else:
                    low = row[0] + 1
            return low

    async def close(self) -> None:
        if self._connection_owner is not None:
            await self._connection_owner.close()

    async def _pause(self) -> None:
        await asyncio.sleep(self.pause_seconds)

    async def _prune_runs(self, now: datetime) -> int:
        cutoff = _midnight(now) - timedelta(days=self.reconciliation_days)
        cutoff_id = await self._first_key_at("reconciliation_runs", "id", "started_at", cutoff)
        low = self.next_run_id
        deleted = 0
        while low < cutoff_id:
            async with ledger_read_connection(self.engine) as connection:
                row = (await connection.execute(text(
                    "SELECT id, started_at FROM reconciliation_runs WHERE id >= :low AND id < :cutoff "
                    "ORDER BY id LIMIT 1"), {"low": low, "cutoff": cutoff_id})).first()
            if row is None:
                break
            started = datetime.fromisoformat(str(row[1])).replace(tzinfo=timezone.utc)
            day_end = min(cutoff_id, await self._first_key_at(
                "reconciliation_runs", "id", "started_at", _midnight(started) + timedelta(days=1)))
            # A clock that stepped back can break the time order; always advance.
            day_end = max(day_end, row[0] + 1)
            async with ledger_read_connection(self.engine) as connection:
                keep = (await connection.execute(text(
                    "SELECT max(id) FROM reconciliation_runs WHERE id >= :low AND id < :end"),
                    {"low": row[0], "end": day_end})).scalar()
            while True:
                async with self.engine.begin() as connection:
                    await self.ledger._assert_fence(connection)
                    removed = (await connection.execute(text(
                        "DELETE FROM reconciliation_runs WHERE id IN ("
                        " SELECT id FROM reconciliation_runs WHERE id >= :low AND id < :keep"
                        " AND id NOT IN (SELECT run_id FROM reconciliation_discrepancies)"
                        " ORDER BY id LIMIT :limit)"),
                        {"low": row[0], "keep": keep, "limit": self.batch_rows})).rowcount
                deleted += removed
                if removed < self.batch_rows:
                    break
                await self._pause()
            low = day_end
            self.next_run_id = low
        return deleted

    async def _prune_events(self, before: datetime, *, raw: bool) -> int:
        """Delete expired raw or analytics events using their recorded wall time."""
        clause = "NOT IN" if raw else "IN"
        index = "ix_captured_events_raw_retention" if raw else "ix_captured_events_analytics_retention"
        cutoff = _stamp(before)
        deleted = 0
        while True:
            async with ledger_read_connection(self.engine) as connection:
                keys = (await connection.scalars(text(
                    f"SELECT sequence FROM captured_events INDEXED BY {index} "
                    f"WHERE wall_time < :cutoff AND event_type {clause} ({ANALYTICS_EVENT_TYPES_SQL}) "
                    "ORDER BY wall_time, sequence LIMIT :limit"),
                    {"cutoff": cutoff, "limit": self.batch_rows})).all()
            if not keys:
                break
            async with self.engine.begin() as connection:
                await self.ledger._assert_fence(connection)
                # Count only rows this transaction actually deletes. Another
                # maintenance pass could have removed candidates after the scan.
                rows = (await connection.execute(text(
                    "DELETE FROM captured_events WHERE sequence IN (SELECT value FROM json_each(:keys)) "
                    f"AND wall_time < :cutoff AND event_type {clause} ({ANALYTICS_EVENT_TYPES_SQL}) "
                    "RETURNING capture_session_id, wall_time"),
                    {"cutoff": cutoff, "keys": json.dumps(keys)})).all()
                trimmed, through = Counter(), {}
                for session, wall_time in rows:
                    trimmed[session] += 1
                    through[session] = max(through.get(session, str(wall_time)), str(wall_time))
                now = _stamp(datetime.now(timezone.utc))
                for session, count in trimmed.items():
                    await connection.execute(text(
                        "INSERT INTO capture_retention(capture_session_id, trimmed_events, trimmed_through, updated_at) "
                        "VALUES (:session, :count, :through, :now) ON CONFLICT(capture_session_id) DO UPDATE SET "
                        "trimmed_events = trimmed_events + excluded.trimmed_events, "
                        "trimmed_through = max(trimmed_through, excluded.trimmed_through), "
                        "updated_at = excluded.updated_at"),
                        {"session": session, "count": count, "through": through[session], "now": now})
            deleted += len(rows)
            if len(keys) < self.batch_rows:
                break
            await self._pause()
        return deleted

    async def apply(self, now: Optional[datetime] = None) -> Dict[str, Any]:
        """One retention pass; returns how many rows each step removed."""
        now = now or datetime.now(timezone.utc)
        runs = await self._prune_runs(now)
        raw = await self._prune_events(now - timedelta(days=self.capture_days), raw=True)
        analytics = await self._prune_events(now - timedelta(days=self.analytics_days), raw=False)
        result = {"reconciliation_runs": runs, "captured_events": raw, "analytics_events": analytics}
        if any(result.values()):
            logger.info("Ledger retention removed %s", result)
        return result
