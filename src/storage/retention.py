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
import logging
from collections import Counter
from datetime import datetime, time as day_time, timedelta, timezone
from typing import Any, Dict, Optional

from sqlalchemy import text

logger = logging.getLogger(__name__)

# Captured event types the dashboard's analytics and opportunity views read.
ANALYTICS_EVENT_TYPES = (
    "strategy_evaluation", "betfair_odds_verification", "pinnodds_rest_verification",
    "capture_session", "capture_incomplete",
)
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

    Rows are written as they happen, so ``started_at`` and ``wall_time`` rise
    with their integer keys; time cut-offs are found by binary search on the
    key instead of a scan. The cursors only skip rows this process already
    kept; after a restart the first pass checks them again.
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
            self._connection_owner = TransactionalLedger(ledger.database_url)
            self.engine = self._connection_owner.engine
        self.reconciliation_days = reconciliation_days
        self.capture_days = capture_days
        self.analytics_days = max(analytics_days, capture_days)
        self.batch_rows = batch_rows
        self.pause_seconds = pause_seconds
        self.cursors: Dict[str, int] = {}

    async def _first_key_at(self, table: str, key: str, column: str, at: datetime) -> int:
        """First key whose time is at or after ``at``; one past the last key if none."""
        async with self.engine.connect() as connection:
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
        low = self.cursors.get("runs", 0)
        deleted = 0
        while low < cutoff_id:
            async with self.engine.connect() as connection:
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
            async with self.engine.connect() as connection:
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
            self.cursors["runs"] = low
        return deleted

    async def _prune_events(self, name: str, before: int, *, raw: bool) -> int:
        """Delete captured events below sequence ``before``: every type except
        the analytics ones when ``raw``, otherwise the analytics ones."""
        clause = "NOT IN" if raw else "IN"
        types = ", ".join(f"'{event_type}'" for event_type in ANALYTICS_EVENT_TYPES)
        low, deleted = self.cursors.get(name, 0), 0
        while True:
            async with self.engine.begin() as connection:
                await self.ledger._assert_fence(connection)
                rows = (await connection.execute(text(
                    f"SELECT sequence, capture_session_id, wall_time FROM captured_events "
                    f"WHERE sequence > :low AND sequence < :before AND event_type {clause} ({types}) "
                    f"ORDER BY sequence LIMIT :limit"),
                    {"low": low, "before": before, "limit": self.batch_rows})).all()
                if not rows:
                    break
                trimmed, through = Counter(), {}
                for _sequence, session, wall_time in rows:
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
                await connection.execute(text(
                    "DELETE FROM captured_events WHERE sequence IN (SELECT value FROM json_each(:keys))"),
                    {"keys": "[" + ",".join(str(row[0]) for row in rows) + "]"})
            deleted += len(rows)
            low = rows[-1][0]
            self.cursors[name] = low
            if len(rows) < self.batch_rows:
                break
            await self._pause()
        return deleted

    async def apply(self, now: Optional[datetime] = None) -> Dict[str, Any]:
        """One retention pass; returns how many rows each step removed."""
        now = now or datetime.now(timezone.utc)
        runs = await self._prune_runs(now)
        capture_before = await self._first_key_at(
            "captured_events", "sequence", "wall_time", now - timedelta(days=self.capture_days))
        analytics_before = await self._first_key_at(
            "captured_events", "sequence", "wall_time", now - timedelta(days=self.analytics_days))
        raw = await self._prune_events("raw_events", capture_before, raw=True)
        analytics = await self._prune_events("analytics_events", analytics_before, raw=False)
        result = {"reconciliation_runs": runs, "captured_events": raw, "analytics_events": analytics}
        if any(result.values()):
            logger.info("Ledger retention removed %s", result)
        return result
