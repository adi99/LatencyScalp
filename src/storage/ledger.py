"""Transactional trading ledger.

The executor treats its Python dictionaries as a write-through cache.  A fill is
not acknowledged until this module has atomically stored the inbox event, fill,
effect checkpoints, positions, reservations, accounting, and outbox work.
"""

from __future__ import annotations

import asyncio
import json
import math
from collections import deque
from contextlib import asynccontextmanager
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
import sqlite3
import time
from typing import Any, Callable, Dict, Iterable, List, Optional

from sqlalchemy import (
    JSON, BigInteger, Column, Date, DateTime, Index, Integer, MetaData, Numeric, String,
    Table, UniqueConstraint, delete, event, func, insert, inspect as sa_inspect, or_, select, text, update,
)
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.pool import AsyncAdaptedQueuePool

from .retention import ANALYTICS_EVENT_TYPES_SQL
from .sqlite import ledger_read_connection, sqlite_database_path
from src.utils.logger import get_logger

logger = get_logger(__name__)

# A write transaction waiting for, or holding, the ledger's write lock this
# long is logged: SQLite's busy timeout is 5 s, after which another connection
# fails with "database is locked".
SLOW_WRITE_LOCK_SECONDS = 1.0


metadata = MetaData()

latency_signals = Table(
    "latency_signals", metadata,
    Column("signal_id", String(255), primary_key=True),
    Column("run_id", String(255), index=True),
    Column("context", JSON, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
)
latency_observations = Table(
    "latency_observations", metadata,
    Column("sequence", Integer, primary_key=True, autoincrement=True),
    Column("event_id", String(255), unique=True, nullable=False),
    Column("signal_id", String(255), index=True, nullable=False),
    Column("details", JSON, nullable=False),
)
# Acknowledgement, cancellation and markout samples from the execution-quality
# engine, so a stopped live run can still qualify a latency baseline.
execution_samples = Table(
    "execution_samples", metadata,
    Column("sequence", Integer, primary_key=True, autoincrement=True),
    Column("sample_id", String(255), unique=True, nullable=False),
    Column("run_id", String(255), index=True, nullable=False),
    Column("kind", String(32), nullable=False),
    Column("details", JSON, nullable=False),
    Column("observed_at", DateTime(timezone=True), nullable=False),
)

inbox = Table(
    "event_inbox", metadata,
    Column("event_id", String(255), primary_key=True),
    Column("event_type", String(64), nullable=False),
    Column("payload", JSON, nullable=False),
    Column("status", String(32), nullable=False, default="received"),
    Column("received_at", DateTime(timezone=True), nullable=False),
    Column("processed_at", DateTime(timezone=True)),
)
orders = Table(
    "orders", metadata,
    Column("client_order_id", String(255), primary_key=True),
    Column("exchange_order_id", String(255), unique=True),
    Column("ticker", String(255), nullable=False),
    Column("side", String(8), nullable=False),
    Column("action", String(8), nullable=False),
    Column("price_cents", Numeric(18, 8), nullable=False),
    Column("quantity", Numeric(20, 2), nullable=False),
    Column("filled_quantity", Numeric(20, 2), nullable=False, default=0),
    Column("fees", Numeric(24, 12), nullable=False, default=0),
    Column("status", String(32), nullable=False),
    Column("details", JSON, nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False),
)
fills = Table(
    "fills", metadata,
    Column("exchange_fill_id", String(255), primary_key=True),
    Column("event_id", String(255), nullable=False, unique=True),
    Column("client_order_id", String(255)),
    Column("exchange_order_id", String(255)),
    Column("ticker", String(255), nullable=False),
    Column("side", String(8), nullable=False),
    Column("action", String(8), nullable=False),
    Column("size", Numeric(20, 2), nullable=False),
    Column("price_cents", Numeric(18, 8), nullable=False),
    Column("fee", Numeric(24, 12), nullable=False),
    Column("raw_payload", JSON, nullable=False),
    Column("processed_at", DateTime(timezone=True), nullable=False),
)
# Compact execution receipts survive removal of a trade's history and raw payload.
removed_exit_fills = Table(
    'removed_exit_fills', metadata,
    Column('exchange_fill_id', String(255), primary_key=True),
    Column('exchange_order_id', String(255)),
    Column('size', Numeric(20, 2), nullable=False),
    Column('price_cents', Numeric(18, 8), nullable=False),
    Column('fee', Numeric(24, 12), nullable=False),
    Column('processed_at', DateTime(timezone=True), nullable=False),
)
fill_effect_checkpoints = Table(
    "fill_effect_checkpoints", metadata,
    Column("exchange_fill_id", String(255), primary_key=True),
    Column("effect", String(64), primary_key=True),
    Column("completed_at", DateTime(timezone=True), nullable=False),
    Column("details", JSON, nullable=False),
)
position_cost_lots = Table(
    "position_cost_lots", metadata,
    Column("position_key", String(512), primary_key=True),
    Column("ticker", String(255), nullable=False),
    Column("side", String(8), nullable=False),
    Column("size", Numeric(20, 2), nullable=False),
    Column("cost_cents", Numeric(28, 12), nullable=False),
    Column("realized_pnl", Numeric(28, 12), nullable=False),
    Column("details", JSON, nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False),
)
capital_reservations = Table(
    "capital_reservations", metadata,
    Column("client_order_id", String(255), primary_key=True),
    Column("ticker", String(255), nullable=False),
    Column("side", String(8), nullable=False),
    Column("action", String(8), nullable=False),
    Column("size", Numeric(20, 2), nullable=False),
    Column("price_cents", Numeric(18, 8), nullable=False),
    Column("exposure", Numeric(24, 12), nullable=False),
    Column("details", JSON, nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False),
)
daily_accounting = Table(
    "daily_accounting", metadata,
    Column("accounting_day", Date, primary_key=True),
    Column("net_realized_pnl", Numeric(28, 12), nullable=False),
    Column("fees", Numeric(28, 12), nullable=False),
    Column("trade_count", Integer, nullable=False),
    Column("portfolio_state", JSON),
    Column("updated_at", DateTime(timezone=True), nullable=False),
)
trade_records = Table(
    "trade_records", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("exchange_fill_id", String(255), nullable=False, unique=True),
    Column("details", JSON, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
)
reconciliation_runs = Table(
    "reconciliation_runs", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("started_at", DateTime(timezone=True), nullable=False),
    Column("completed_at", DateTime(timezone=True)),
    Column("status", String(32), nullable=False),
    Column("summary", JSON, nullable=False),
)
reconciliation_discrepancies = Table(
    "reconciliation_discrepancies", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("run_id", Integer, nullable=False),
    Column("kind", String(64), nullable=False),
    Column("entity_key", String(512)),
    Column("details", JSON, nullable=False),
)
strategy_decisions = Table(
    "strategy_decisions", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("decision_id", String(255), nullable=False, unique=True),
    Column("decision", String(32), nullable=False),
    Column("reason", String(255)),
    Column("fencing_token", BigInteger),
    Column("details", JSON, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
)
writer_leases = Table(
    "writer_leases", metadata,
    Column("lease_key", String(512), primary_key=True),
    Column("owner_id", String(255), nullable=False),
    Column("fencing_token", BigInteger, nullable=False),
    Column("expires_at", DateTime(timezone=True), nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False),
)
captured_events = Table(
    "captured_events", metadata,
    Column("sequence", BigInteger().with_variant(Integer, "sqlite"), primary_key=True, autoincrement=True),
    Column("capture_session_id", String(255), nullable=False),
    Column("event_id", String(255), nullable=False),
    Column("event_type", String(64), nullable=False),
    Column("source", String(64), nullable=False),
    Column("payload", JSON, nullable=False),
    Column("normalized", JSON, nullable=False),
    Column("config_version", String(64), nullable=False),
    Column("code_commit_sha", String(64), nullable=False),
    Column("wall_time", DateTime(timezone=True), nullable=False),
    Column("monotonic_ns", BigInteger, nullable=False),
    Column("fencing_token", BigInteger),
    UniqueConstraint("capture_session_id", "event_id", name="uq_capture_session_event"),
)
# Capture sessions that ledger retention trimmed: replay of such a session
# starts partway through, and says so (src/storage/retention.py).
capture_retention = Table(
    "capture_retention", metadata,
    Column("capture_session_id", String(255), primary_key=True),
    Column("trimmed_events", BigInteger, nullable=False),
    Column("trimmed_through", DateTime(timezone=True), nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False),
)
outbox = Table(
    "side_effect_outbox", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("event_id", String(255), nullable=False),
    Column("topic", String(128), nullable=False),
    Column("payload", JSON, nullable=False),
    Column("status", String(32), nullable=False, default="pending"),
    Column("attempts", Integer, nullable=False, default=0),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("delivered_at", DateTime(timezone=True)),
    UniqueConstraint("event_id", "topic", name="uq_outbox_event_topic"),
)

# Indexes for the dashboard's time-ranged reads and retention. captured_events holds every
# feed message, so filtering it by type and time must not scan the table.
# create_all only indexes tables it creates; initialize() adds these to
# ledgers created before they existed.
LEDGER_INDEXES = (
    Index("ix_captured_events_type_time", captured_events.c.event_type, captured_events.c.wall_time),
    Index("ix_captured_events_raw_retention", captured_events.c.wall_time,
          sqlite_where=text(f"event_type NOT IN ({ANALYTICS_EVENT_TYPES_SQL})")),
    Index("ix_captured_events_analytics_retention", captured_events.c.wall_time,
          sqlite_where=text(f"event_type IN ({ANALYTICS_EVENT_TYPES_SQL})")),
    Index("ix_strategy_decisions_decision_time",
          strategy_decisions.c.decision, strategy_decisions.c.created_at),
    Index("ix_latency_signals_created_at", latency_signals.c.created_at),
)


def create_missing_indexes(connection) -> None:
    """Add LEDGER_INDEXES that an older ledger lacks. Indexes hold no data."""
    for index in LEDGER_INDEXES:
        index.create(connection, checkfirst=True)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


async def database_now(connection) -> datetime:
    """The database's UTC clock to the millisecond.

    CURRENT_TIMESTAMP truncates to the second, which makes a lease expire up
    to a second early when renewed and later than stored when checked.
    """
    now = await connection.scalar(select(func.strftime("%Y-%m-%d %H:%M:%f", "now")))
    return datetime.fromisoformat(now).replace(tzinfo=timezone.utc)


def json_safe(value: Any) -> Any:
    """Return deterministic JSON-compatible data without runtime callbacks."""
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, dict):
        return {
            str(k): json_safe(v) for k, v in value.items()
            if not callable(v) and k not in {"exit_monitor"}
        }
    if isinstance(value, (list, tuple, set)):
        return [json_safe(v) for v in value if not callable(v)]
    # Runtime services, locks, clients, and callbacks are deliberately not
    # durable state. Keeping their repr would turn them into misleading data
    # after restart.
    return None


class TransactionalLedger:
    """Durable SQLite ledger for a single trading host."""

    COMMIT_STEPS = (
        "inbox", "fill", "checkpoints", "orders", "positions",
        "reservations", "accounting", "trade", "outbox", "processed",
    )

    def __init__(self, database_url: str, *, echo: bool = False, name: str = "ledger"):
        self.database_url = database_url
        self.name = name
        self.admission_timings = deque(maxlen=1000)
        database = sqlite_database_path(database_url, allow_memory=True)
        self._database = database
        self._companion: Optional["TransactionalLedger"] = None
        if database != ":memory:":
            Path(database).parent.mkdir(parents=True, exist_ok=True)
        self.engine: AsyncEngine = create_async_engine(
            database_url, echo=echo, poolclass=AsyncAdaptedQueuePool,
            pool_size=1, max_overflow=0, pool_timeout=5,
            connect_args={"timeout": 5},
        )

        @event.listens_for(self.engine.sync_engine, "connect")
        def configure_sqlite(dbapi_connection, _connection_record):
            # SQLAlchemy owns transaction boundaries, including DDL and SELECT.
            dbapi_connection.isolation_level = None
            cursor = dbapi_connection.cursor()
            try:
                cursor.execute("PRAGMA busy_timeout=5000")
                # Two processes can race the initial DELETE -> WAL conversion;
                # SQLite may return BUSY immediately despite busy_timeout.
                deadline = time.monotonic() + 5
                while True:
                    try:
                        cursor.execute("PRAGMA journal_mode=WAL")
                        break
                    except sqlite3.OperationalError as exc:
                        if (
                            getattr(exc, "sqlite_errorcode", 0) & 0xff
                            not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
                            or time.monotonic() >= deadline
                        ):
                            raise
                        dbapi_connection.run_async(lambda _: asyncio.sleep(0.05))
                mode = cursor.fetchone()[0]
                if database != ":memory:" and mode.lower() != "wal":
                    raise RuntimeError("SQLite ledger requires WAL journaling")
                cursor.execute("PRAGMA synchronous=FULL")
            finally:
                cursor.close()

        @event.listens_for(self.engine.sync_engine, "begin")
        def begin_sqlite(connection):
            if connection.get_execution_options().get("ledger_read"):
                connection.exec_driver_sql("BEGIN")
                return
            # Serialize short ledger transactions across processes as well as
            # tasks. Acquire the write lock BEFORE checking the lease or a fill
            # ID, preventing stale read-then-write decisions and lock upgrades.
            asked = time.monotonic()
            connection.exec_driver_sql("BEGIN IMMEDIATE")
            connection.info["write_lock"] = {
                "asked": asked, "held_from": time.monotonic(), "statements": 0,
                "first": None, "last": None,
            }

        @event.listens_for(self.engine.sync_engine, "before_cursor_execute")
        def note_statement(connection, _cursor, statement, *_args):
            lock = connection.info.get("write_lock")
            if lock is not None and not statement.startswith("BEGIN"):
                lock["statements"] += 1
                text = " ".join(statement.split())[:120]
                lock["first"] = lock["first"] or text
                lock["last"] = text

        def report_write_lock(connection, outcome):
            lock = connection.info.pop("write_lock", None)
            if lock is None:
                return
            ended = time.monotonic()
            waited, held = lock["held_from"] - lock["asked"], ended - lock["held_from"]
            if waited >= SLOW_WRITE_LOCK_SECONDS or held >= SLOW_WRITE_LOCK_SECONDS:
                # The ledger uses BEGIN IMMEDIATE for every transaction, so a
                # long hold blocks every other connection (lease renewal too).
                logger.warning(
                    "Slow SQLite write lock on %s connection: waited %.2fs, held %.2fs, "
                    "%d statements, %s; first: %s; last: %s",
                    self.name, waited, held, lock["statements"], outcome,
                    lock["first"], lock["last"],
                )

        @event.listens_for(self.engine.sync_engine, "commit")
        def report_commit(connection):
            report_write_lock(connection, "committed")

        @event.listens_for(self.engine.sync_engine, "rollback")
        def report_rollback(connection):
            report_write_lock(connection, "rolled back")
        self.fencing_token: Optional[int] = None
        self.fencing_lease_key: Optional[str] = None
        self.fencing_owner_id: Optional[str] = None
        self.capture_session_id: Optional[str] = None
        self.capture_config_version: Optional[str] = None
        self.capture_code_sha: Optional[str] = None

    async def initialize(self) -> None:
        async with self.engine.begin() as connection:
            await connection.run_sync(metadata.create_all)
            await connection.run_sync(self._validate_schema)
            await connection.run_sync(create_missing_indexes)

    @staticmethod
    def _validate_schema(connection) -> None:
        """Require the current schema; startup never upgrades existing data."""
        inspector = sa_inspect(connection)
        for table in metadata.sorted_tables:
            columns = {column['name']: column for column in inspector.get_columns(table.name)}
            missing = set(table.columns.keys()) - columns.keys()
            if missing:
                raise RuntimeError(f"Unsupported ledger schema: {table.name} missing {sorted(missing)}")
            # Duplicate-fill and exactly-once guarantees rest on these keys;
            # create_all never adds them to a table that already exists.
            declared = {frozenset(c.name for c in constraint.columns) for constraint in table.constraints
                        if isinstance(constraint, UniqueConstraint)}
            declared |= {frozenset([column.name]) for column in table.columns if column.unique}
            present = {frozenset(u["column_names"]) for u in inspector.get_unique_constraints(table.name)}
            present |= {frozenset(i["column_names"]) for i in inspector.get_indexes(table.name) if i["unique"]}
            primary_key = frozenset(inspector.get_pk_constraint(table.name)["constrained_columns"])
            if primary_key != frozenset(table.primary_key.columns.keys()):
                raise RuntimeError(f"Unsupported ledger schema: {table.name} primary key "
                                   f"{sorted(primary_key)} is not {sorted(table.primary_key.columns.keys())}")
            unenforced = declared - present - {primary_key}
            if unenforced:
                raise RuntimeError(f"Unsupported ledger schema: {table.name} lacks unique "
                                   f"{sorted(sorted(columns) for columns in unenforced)}")
        for table_name, names in {
            'orders': ('quantity', 'filled_quantity'), 'fills': ('size',),
            'position_cost_lots': ('size',), 'capital_reservations': ('size',),
        }.items():
            columns = {column['name']: column for column in inspector.get_columns(table_name)}
            for name in names:
                column_type = columns[name]['type']
                if not isinstance(column_type, Numeric) or column_type.scale != 2:
                    raise RuntimeError(
                        f"Unsupported ledger schema: {table_name}.{name} requires NUMERIC with scale 2"
                    )

    def configure_fencing(self, lease_key: str, owner_id: str, fencing_token: int) -> None:
        self.fencing_lease_key = lease_key
        self.fencing_owner_id = owner_id
        self.fencing_token = int(fencing_token)

    def clear_fencing(self) -> None:
        self.fencing_lease_key = None
        self.fencing_owner_id = None
        self.fencing_token = None

    def configure_capture(
        self, capture_session_id: str, config_version: str, code_commit_sha: str
    ) -> None:
        self.capture_session_id = capture_session_id
        self.capture_config_version = config_version
        self.capture_code_sha = code_commit_sha

    async def _assert_fence(self, connection) -> None:
        """Verify this writer still owns a non-expired lease in this transaction."""
        if self.fencing_token is None:
            return
        row = (await connection.execute(select(writer_leases).where(
            writer_leases.c.lease_key == self.fencing_lease_key
        ))).mappings().first()
        if not row:
            raise RuntimeError("Writer fencing lease no longer exists")
        expires_at = row["expires_at"]
        if expires_at.tzinfo is None:
            expires_at = expires_at.replace(tzinfo=timezone.utc)
        if (
            row["owner_id"] != self.fencing_owner_id
            or int(row["fencing_token"]) != self.fencing_token
            or expires_at <= await database_now(connection)
        ):
            raise RuntimeError("Stale writer fencing token")

    def companion_engine(self) -> AsyncEngine:
        """A second connection to this ledger file, with the same pragmas, closed with it.

        The ledger engine has exactly one connection, so a slow fill commit or
        read makes every other caller wait for it. Work that must not queue
        behind it, such as renewing the writer lease, uses this one instead.
        An in-memory ledger has no file to share and returns its own engine.
        """
        if self._database == ":memory:":
            return self.engine
        if self._companion is None:
            self._companion = TransactionalLedger(self.database_url, name="lease")
        return self._companion.engine

    async def close(self) -> None:
        if self._companion is not None:
            await self._companion.close()
            self._companion = None
        await self.engine.dispose()

    @staticmethod
    def _trip(step: str, failure_injector: Optional[Callable[[str], None]]) -> None:
        if failure_injector:
            failure_injector(step)

    async def processed_fill_ids(self) -> set[str]:
        async with ledger_read_connection(self.engine) as connection:
            rows = await connection.execute(self._committed_fill_ids())
            return set(rows.scalars())

    @staticmethod
    def _committed_fill_ids():
        return select(fills.c.exchange_fill_id).union_all(select(removed_exit_fills.c.exchange_fill_id))

    async def recent_fill_activity(self, since: datetime) -> List[Dict[str, Any]]:
        """Load committed fills used to reconstruct rolling risk windows."""
        async with ledger_read_connection(self.engine) as connection:
            columns = ('exchange_fill_id', 'size', 'price_cents', 'processed_at')
            activity = select(*(fills.c[name] for name in columns)).where(fills.c.processed_at >= since).union_all(
                select(*(removed_exit_fills.c[name] for name in columns)).where(removed_exit_fills.c.processed_at >= since))
            rows = (await connection.execute(activity.order_by('processed_at'))).mappings().all()
        activity = []
        for row in rows:
            processed_at = row["processed_at"]
            if processed_at.tzinfo is None:
                # SQLite returns DateTime(timezone=True) values without tzinfo;
                # ledger timestamps are always written in UTC.
                processed_at = processed_at.replace(tzinfo=timezone.utc)
            activity.append({
                "fill_id": row["exchange_fill_id"],
                "size": row["size"],
                "price_cents": row["price_cents"],
                "timestamp": processed_at.timestamp(),
            })
        return activity

    async def load_runtime_state(self) -> Dict[str, Any]:
        """Load the authoritative state used to warm in-memory caches."""
        async with ledger_read_connection(self.engine) as connection:
            position_rows = (await connection.execute(select(position_cost_lots))).mappings().all()
            reservation_rows = (await connection.execute(select(capital_reservations))).mappings().all()
            order_rows = (await connection.execute(select(orders))).mappings().all()
            today = datetime.now(timezone.utc).date()
            accounting_row = (await connection.execute(
                select(daily_accounting).where(daily_accounting.c.accounting_day == today)
            )).mappings().first()
            fill_rows = await connection.execute(self._committed_fill_ids())
        return {
            "positions": [dict(row["details"]) for row in position_rows],
            "reservations": [dict(row["details"]) for row in reservation_rows],
            "orders": [dict(row["details"]) for row in order_rows],
            "daily": ({
                "utc_day": accounting_row["accounting_day"].isoformat(),
                "daily_pnl": str(accounting_row["net_realized_pnl"]),
                "fees": str(accounting_row["fees"]),
                "daily_trades": accounting_row["trade_count"],
                "portfolio_state": accounting_row["portfolio_state"],
            } if accounting_row else None),
            "portfolio_risk": (
                accounting_row["portfolio_state"] if accounting_row else None
            ),
            "processed_fill_ids": set(fill_rows.scalars()),
        }

    async def load_fill_repair_state(
        self, fill_refs: Dict[str, tuple[Optional[str], Optional[str]]]
    ) -> tuple[set[str], list[Dict[str, Any]]]:
        """Look up committed fill IDs and durable intents for unmatched exchange fills."""
        if not fill_refs:
            return set(), []

        def keys(values):
            # One SQLite parameter even when the exchange returned thousands of IDs.
            return select(func.json_each(json.dumps(list(values))).table_valued("value").c.value)

        async with ledger_read_connection(self.engine) as connection:
            committed = set((await connection.scalars(select(fills.c.exchange_fill_id).where(
                fills.c.exchange_fill_id.in_(keys(fill_refs))
            ).union_all(select(removed_exit_fills.c.exchange_fill_id).where(
                removed_exit_fills.c.exchange_fill_id.in_(keys(fill_refs))
            )))).all())
            client_ids, exchange_ids = set(), set()
            for fill_id, (client_id, exchange_id) in fill_refs.items():
                if fill_id not in committed:
                    if client_id:
                        client_ids.add(client_id)
                    if exchange_id:
                        exchange_ids.add(exchange_id)
            if not (client_ids or exchange_ids):
                return committed, []
            intents = await connection.scalars(select(orders.c.details).where(or_(
                orders.c.client_order_id.in_(keys(client_ids)),
                orders.c.exchange_order_id.in_(keys(exchange_ids)),
            )))
            return committed, intents.all()

    async def load_reserved_orders(self) -> tuple[list[Dict[str, Any]], list[Dict[str, Any]]]:
        """Read reservations with their durable intents, including orphan reservations."""
        async with ledger_read_connection(self.engine) as connection:
            rows = (await connection.execute(select(capital_reservations.c.details, orders.c.details)
                .select_from(capital_reservations.outerjoin(
                    orders, capital_reservations.c.client_order_id == orders.c.client_order_id,
                )))).all()
        return [reservation for reservation, _ in rows], [order for _, order in rows if order is not None]

    async def record_order(self, order: Dict[str, Any]) -> None:
        now = _utcnow()
        values = self._order_values(order, now)
        async with self.engine.begin() as connection:
            await self._assert_fence(connection)
            await connection.execute(delete(orders).where(
                orders.c.client_order_id == values["client_order_id"]
            ))
            await connection.execute(insert(orders).values(**values))
            await self._write_order_latency(connection, order)

    async def _write_latency(self, connection, event, context):
        """Idempotent inserts, also usable inside order/fill transactions."""
        if not context or not event:
            return
        from sqlalchemy.dialects.sqlite import insert as upsert
        await connection.execute(upsert(latency_signals).values(
            signal_id=context['signal_id'], run_id=context.get('run_id'),
            context=json_safe(context), created_at=_utcnow(),
        ).on_conflict_do_nothing(index_elements=['signal_id']))
        await connection.execute(upsert(latency_observations).values(
            event_id=event['event_id'], signal_id=context['signal_id'],
            details=json_safe(event),
        ).on_conflict_do_nothing(index_elements=['event_id']))

    async def _write_order_latency(self, connection, order):
        context = (order.get('execution_context') or {}).get('latency_signal')
        for event in order.get('latency_events', []):
            await self._write_latency(connection, event, context)

    async def record_latency(self, event, context):
        async with self.engine.begin() as connection:
            await self._assert_fence(connection)
            await self._write_latency(connection, event, context)

    async def realized_pnl_total(self) -> Decimal:
        """Net realized P&L across every accounting day in this ledger."""
        async with ledger_read_connection(self.engine) as connection:
            total = (await connection.execute(
                select(func.coalesce(func.sum(daily_accounting.c.net_realized_pnl), 0)))).scalar()
        return Decimal(str(total or 0))

    async def fill_counts_by_order(self) -> Dict[str, Decimal]:
        """Contracts filled per exchange order ID, for orders known only from this ledger."""
        async with ledger_read_connection(self.engine) as connection:
            activity = select(fills.c.exchange_order_id, fills.c.size).union_all(
                select(removed_exit_fills.c.exchange_order_id, removed_exit_fills.c.size)).subquery()
            rows = (await connection.execute(select(activity.c.exchange_order_id, func.sum(activity.c.size))
                    .where(activity.c.exchange_order_id.is_not(None)).group_by(activity.c.exchange_order_id))).all()
        return {str(order_id): Decimal(str(size)) for order_id, size in rows}

    async def record_execution_samples(self, samples):
        """One transaction; idempotent by ``sample_id``. Telemetry, never trading state."""
        from sqlalchemy.dialects.sqlite import insert as upsert
        if not samples:
            return
        now = _utcnow()
        async with self.engine.begin() as connection:
            await self._assert_fence(connection)
            await connection.execute(upsert(execution_samples).values([
                {'sample_id': sample['sample_id'], 'run_id': sample['run_id'], 'kind': sample['kind'],
                 'details': json_safe(sample['details']), 'observed_at': now} for sample in samples
            ]).on_conflict_do_nothing(index_elements=['sample_id']))

    async def recent_live_execution_exits(self, since, limit=500):
        """Restore bounded actual-fill evidence; paper returns never qualify live."""
        query = (select(execution_samples.c.details)
                 .where(execution_samples.c.kind == 'realized_exit',
                        execution_samples.c.observed_at >= since,
                        execution_samples.c.details['mode'].as_string() == 'live')
                 .order_by(execution_samples.c.sequence.desc()).limit(limit))
        async with ledger_read_connection(self.engine) as connection:
            rows = list((await connection.execute(query)).scalars())
        return list(reversed(rows))

    async def latency_evidence(self, *, limit_signals=512, run_id=None):
        """Bound by signals, never truncate a selected signal's evidence."""
        if not 1 <= limit_signals <= 10000:
            raise ValueError('limit_signals must be between 1 and 10000')
        query = select(latency_signals).order_by(latency_signals.c.created_at.desc()).limit(limit_signals)
        if run_id is not None:
            query = query.where(latency_signals.c.run_id == run_id)
        async with ledger_read_connection(self.engine) as connection:
            signals = [dict(row) for row in (await connection.execute(query)).mappings()]
            ids = [row['signal_id'] for row in signals]
            events = [row['details'] for row in (await connection.execute(
                select(latency_observations).where(latency_observations.c.signal_id.in_(ids))
                .order_by(latency_observations.c.sequence)
            )).mappings()] if ids else []
        return signals, events

    async def admit_order(self, order: Dict[str, Any], reservation: Dict[str, Any]) -> None:
        """Commit one order, its reservation and accepted decision atomically.

        No portfolio snapshot is read or rewritten. The caller serializes this
        snapshot with fill/cleanup writes, just as for full runtime syncs.
        """
        client_id = str(order['client_order_id'])
        if str(reservation['client_order_id']) != client_id:
            raise ValueError('Order and reservation IDs must match')
        now = _utcnow()
        order_values = self._order_values(order, now)
        reservation_values = dict(
            client_order_id=client_id, ticker=reservation['ticker'],
            side=reservation['side'], action=reservation['action'],
            size=Decimal(str(reservation['size'])),
            price_cents=Decimal(str(reservation['price'])),
            exposure=Decimal(str(reservation.get('exposure', 0))),
            details=json_safe(reservation), updated_at=now,
        )
        timing = {'pool_wait_ms': None, 'lock_acquire_ms': None, 'commit_ms': None,
                  'transaction_ms': None, 'committed': False}
        started = time.monotonic()
        try:
            async with self.engine.connect() as connection:
                timing['pool_wait_ms'] = (time.monotonic() - started) * 1000
                lock_started = time.monotonic()
                transaction_started = None
                try:
                    # begin() invokes our BEGIN IMMEDIATE hook. Measure this
                    # separately from SQL work and the durable commit.
                    async with self._admission_transaction(connection, timing):
                        transaction_started = time.monotonic()
                        timing['lock_acquire_ms'] = (transaction_started - lock_started) * 1000
                        await self._assert_fence(connection)
                        for table, values in ((orders, order_values),
                                              (capital_reservations, reservation_values)):
                            await connection.execute(sqlite_insert(table).values(**values)
                                .on_conflict_do_update(index_elements=['client_order_id'], set_=values))
                        await self._write_order_latency(connection, order)
                        await self._record_decision(connection, f'{client_id}:accepted',
                                                    'accepted', None, order)
                    timing['committed'] = True
                finally:
                    if transaction_started is None:
                        timing['lock_acquire_ms'] = (time.monotonic() - lock_started) * 1000
                    else:
                        timing['transaction_ms'] = (time.monotonic() - transaction_started) * 1000
        finally:
            if timing['pool_wait_ms'] is None:
                timing['pool_wait_ms'] = (time.monotonic() - started) * 1000
            self.admission_timings.append(timing)

    @asynccontextmanager
    async def _admission_transaction(self, connection, timing):
        async with connection.begin() as transaction:
            yield
            started = time.monotonic()
            try:
                await transaction.commit()
            finally:
                timing['commit_ms'] = (time.monotonic() - started) * 1000

    def admission_timing_report(self) -> Dict[str, Any]:
        """Bounded local monotonic timings, including failed attempts."""
        samples = list(self.admission_timings)
        report = {'samples': len(samples),
                  'failed': sum(not row['committed'] for row in samples)}
        for stage in ('pool_wait_ms', 'lock_acquire_ms', 'transaction_ms', 'commit_ms'):
            values = sorted(row[stage] for row in samples if row[stage] is not None)
            report[stage] = {'samples': len(values), **{
                f'p{p}': values[max(0, math.ceil(len(values) * p / 100) - 1)] if values else None
                for p in (50, 95, 99)}}
        return report

    async def sync_runtime_state(
        self, runtime_state: Dict[str, Any], order_rows: Iterable[Dict[str, Any]] = ()
    ) -> None:
        """Atomically persist non-fill state such as new reservations/orders."""
        now = _utcnow()
        async with self.engine.begin() as connection:
            await self._assert_fence(connection)
            for order in order_rows:
                values = self._order_values(order, now)
                await connection.execute(delete(orders).where(
                    orders.c.client_order_id == values["client_order_id"]
                ))
                await connection.execute(insert(orders).values(**values))
                await self._write_order_latency(connection, order)
            await connection.execute(delete(position_cost_lots))
            for position in runtime_state.get("positions", []):
                await connection.execute(insert(position_cost_lots).values(
                    position_key=f"{position['ticker']}:{position['side']}",
                    ticker=position["ticker"], side=position["side"], size=Decimal(str(position["size"])),
                    cost_cents=Decimal(str(position["total_cost_cents"])),
                    realized_pnl=Decimal(str(position.get("realized_pnl_exact", 0))),
                    details=json_safe(position), updated_at=now,
                ))
            await connection.execute(delete(capital_reservations))
            for reservation in runtime_state.get("reservations", []):
                await connection.execute(insert(capital_reservations).values(
                    client_order_id=reservation["client_order_id"], ticker=reservation["ticker"],
                    side=reservation["side"], action=reservation["action"],
                    size=Decimal(str(reservation["size"])), price_cents=Decimal(str(reservation["price"])),
                    exposure=Decimal(str(reservation.get("exposure", 0))),
                    details=json_safe(reservation), updated_at=now,
                ))
            daily = runtime_state["daily"]
            day = date.fromisoformat(daily["utc_day"])
            await connection.execute(delete(daily_accounting).where(
                daily_accounting.c.accounting_day == day
            ))
            await connection.execute(insert(daily_accounting).values(
                accounting_day=day, net_realized_pnl=Decimal(str(daily["daily_pnl"])),
                fees=Decimal(str(daily.get("fees", 0))),
                trade_count=int(daily["daily_trades"]),
                portfolio_state=json_safe(runtime_state.get("portfolio_risk")),
                updated_at=now,
            ))

    async def record_decision(
        self, decision_id: str, decision: str, reason: Optional[str], details: Dict[str, Any]
    ) -> None:
        async with self.engine.begin() as connection:
            await self._assert_fence(connection)
            await self._record_decision(connection, decision_id, decision, reason, details)

    async def _record_decision(
        self, connection, decision_id: str, decision: str,
        reason: Optional[str], details: Dict[str, Any],
    ) -> None:
        """Write a decision/capture using the caller's fenced transaction."""
        existing = await connection.scalar(select(strategy_decisions.c.id).where(
            strategy_decisions.c.decision_id == decision_id
        ))
        if existing is None:
            safe_details = json_safe({**details, "fencing_token": self.fencing_token})
            await connection.execute(insert(strategy_decisions).values(
                decision_id=decision_id, decision=decision, reason=reason,
                fencing_token=self.fencing_token,
                details=safe_details,
                created_at=_utcnow(),
            ))
            if self.capture_session_id:
                await connection.execute(insert(captured_events).values(
                    capture_session_id=self.capture_session_id,
                    event_id=f"decision:{decision_id}", event_type="strategy_decision",
                    source="strategy", payload=safe_details,
                    normalized={
                        "decision_id": decision_id, "decision": decision,
                        "reason": reason, "details": safe_details,
                    },
                    config_version=self.capture_config_version,
                    code_commit_sha=self.capture_code_sha,
                    wall_time=_utcnow(), monotonic_ns=time.monotonic_ns(),
                    fencing_token=self.fencing_token,
                ))

    async def append_captured_events(self, events: List[Dict[str, Any]]) -> int:
        """Append events in order in one transaction; return how many were new.

        One commit and one bulk insert per batch keep capture ahead of the
        order-book stream (a commit per event managed ~20 events/s). A
        ``normalized`` copy identical to ``payload`` is stored empty, halving
        the JSON written; ``list_captured_events`` restores it on read.
        """
        if not events:
            return 0
        async with self.engine.begin() as connection:
            await self._assert_fence(connection)
            existing = set()
            for session_id in {event["capture_session_id"] for event in events}:
                ids = [e["event_id"] for e in events if e["capture_session_id"] == session_id]
                existing.update((session_id, event_id) for event_id in (await connection.execute(
                    select(captured_events.c.event_id).where(
                        captured_events.c.capture_session_id == session_id,
                        captured_events.c.event_id.in_(ids),
                    ))).scalars())
            rows = []
            for event in events:
                key = (event["capture_session_id"], event["event_id"])
                if key in existing:
                    continue
                existing.add(key)
                payload = event.get("payload", {})
                normalized = event.get("normalized", payload)
                rows.append(dict(
                    capture_session_id=event["capture_session_id"],
                    event_id=event["event_id"], event_type=event["event_type"],
                    source=event["source"], payload=json_safe(payload),
                    normalized={} if normalized == payload else json_safe(normalized),
                    config_version=event["config_version"],
                    code_commit_sha=event["code_commit_sha"],
                    wall_time=event["wall_time"], monotonic_ns=int(event["monotonic_ns"]),
                    fencing_token=self.fencing_token,
                ))
            if rows:
                # SQLite inserts in list order, keeping the autoincrement
                # sequence in observed order.
                await connection.execute(insert(captured_events), rows)
        return len(rows)

    async def list_captured_events(
        self, capture_session_id: str, *, after_sequence: int = 0
    ) -> List[Dict[str, Any]]:
        async with ledger_read_connection(self.engine) as connection:
            rows = (await connection.execute(
                select(captured_events).where(
                    captured_events.c.capture_session_id == capture_session_id,
                    captured_events.c.sequence > after_sequence,
                ).order_by(captured_events.c.sequence)
            )).mappings().all()
        events = [dict(row) for row in rows]
        for event in events:
            if not event.get("normalized"):
                event["normalized"] = event["payload"]
        return events

    async def capture_trim(self, capture_session_id: str) -> Optional[Dict[str, Any]]:
        """How many of a session's events ledger retention removed, or None."""
        async with ledger_read_connection(self.engine) as connection:
            row = (await connection.execute(select(capture_retention).where(
                capture_retention.c.capture_session_id == capture_session_id
            ))).mappings().first()
        if row is None:
            return None
        return {"trimmed_events": int(row["trimmed_events"]),
                "trimmed_through": json_safe(row["trimmed_through"])}

    async def record_raw_message(self, event_id: str, event_type: str, payload: Dict[str, Any]) -> bool:
        """Persist an inbound message; return False when it already exists."""
        async with self.engine.begin() as connection:
            await self._assert_fence(connection)
            existing = await connection.scalar(select(inbox.c.event_id).where(inbox.c.event_id == event_id))
            if existing is not None:
                return False
            await connection.execute(insert(inbox).values(
                event_id=event_id, event_type=event_type, payload=json_safe(payload),
                status="received", received_at=_utcnow(),
            ))
            return True

    async def commit_fill(
        self, *, fill: Dict[str, Any], raw_payload: Dict[str, Any],
        checkpoints: Iterable[str], runtime_state: Dict[str, Any],
        order: Dict[str, Any], outbox_events: Optional[List[Dict[str, Any]]] = None,
        failure_injector: Optional[Callable[[str], None]] = None,
        latency_event: Optional[Dict[str, Any]] = None,
    ) -> bool:
        """Atomically commit a fill and every durable trading effect.

        Returns False for a replay of an already committed exchange fill ID.
        The optional injector is deliberately public for crash-matrix tests.
        """
        fill_id = str(fill["exchange_fill_id"])
        event_id = str(fill.get("event_id") or f"fill:{fill_id}")
        now = _utcnow()
        async with self.engine.begin() as connection:
            await self._assert_fence(connection)
            if await connection.scalar(select(fills.c.exchange_fill_id).where(
                fills.c.exchange_fill_id == fill_id
            ).union_all(select(removed_exit_fills.c.exchange_fill_id).where(
                removed_exit_fills.c.exchange_fill_id == fill_id
            ))) is not None:
                return False

            await connection.execute(insert(inbox).values(
                event_id=event_id, event_type="fill", payload=json_safe(raw_payload),
                status="processing", received_at=now,
            ))
            self._trip("inbox", failure_injector)
            await connection.execute(insert(fills).values(
                exchange_fill_id=fill_id, event_id=event_id,
                client_order_id=fill.get("client_order_id"),
                exchange_order_id=fill.get("exchange_order_id"),
                ticker=fill["ticker"], side=fill["side"], action=fill["action"],
                size=Decimal(str(fill["size"])), price_cents=Decimal(str(fill["price_cents"])),
                fee=Decimal(str(fill.get("fee", 0))), raw_payload=json_safe(raw_payload),
                processed_at=now,
            ))
            self._trip("fill", failure_injector)
            for effect in checkpoints:
                await connection.execute(insert(fill_effect_checkpoints).values(
                    exchange_fill_id=fill_id, effect=effect, completed_at=now, details={},
                ))
            self._trip("checkpoints", failure_injector)

            await connection.execute(delete(orders).where(
                orders.c.client_order_id == str(order["client_order_id"])
            ))
            await connection.execute(insert(orders).values(**self._order_values(order, now)))
            await self._write_order_latency(connection, order)
            await self._write_latency(connection, latency_event,
                                      (order.get('execution_context') or {}).get('latency_signal'))
            self._trip("orders", failure_injector)

            await connection.execute(delete(position_cost_lots))
            for position in runtime_state.get("positions", []):
                await connection.execute(insert(position_cost_lots).values(
                    position_key=f"{position['ticker']}:{position['side']}",
                    ticker=position["ticker"], side=position["side"], size=Decimal(str(position["size"])),
                    cost_cents=Decimal(str(position["total_cost_cents"])),
                    realized_pnl=Decimal(str(position.get("realized_pnl_exact", 0))),
                    details=json_safe(position), updated_at=now,
                ))
            self._trip("positions", failure_injector)

            await connection.execute(delete(capital_reservations))
            for reservation in runtime_state.get("reservations", []):
                await connection.execute(insert(capital_reservations).values(
                    client_order_id=reservation["client_order_id"], ticker=reservation["ticker"],
                    side=reservation["side"], action=reservation["action"],
                    size=Decimal(str(reservation["size"])), price_cents=Decimal(str(reservation["price"])),
                    exposure=Decimal(str(reservation.get("exposure", 0))),
                    details=json_safe(reservation), updated_at=now,
                ))
            self._trip("reservations", failure_injector)

            day = date.fromisoformat(runtime_state["daily"]["utc_day"])
            await connection.execute(delete(daily_accounting).where(
                daily_accounting.c.accounting_day == day
            ))
            await connection.execute(insert(daily_accounting).values(
                accounting_day=day,
                net_realized_pnl=Decimal(str(runtime_state["daily"]["daily_pnl"])),
                fees=Decimal(str(runtime_state["daily"].get("fees", 0))),
                trade_count=int(runtime_state["daily"]["daily_trades"]),
                portfolio_state=json_safe(runtime_state.get("portfolio_risk")),
                updated_at=now,
            ))
            self._trip("accounting", failure_injector)
            await connection.execute(insert(trade_records).values(
                exchange_fill_id=fill_id, details=json_safe(fill.get("trade", fill)), created_at=now,
            ))
            self._trip("trade", failure_injector)
            trade = fill.get('trade') or {}
            net_exit, evidence_run = trade.get('net_execution'), trade.get('net_execution_run')
            if net_exit is not None and evidence_run is not None:
                from sqlalchemy.dialects.sqlite import insert as upsert
                await connection.execute(upsert(execution_samples).values(
                    sample_id=f"realized_exit:{fill_id}", run_id=evidence_run['run_id'], kind='realized_exit',
                    details=json_safe({**evidence_run, **net_exit, 'observed_at': now.timestamp()}),
                    observed_at=now,
                ).on_conflict_do_nothing(index_elements=['sample_id']))
            for event in outbox_events or []:
                await connection.execute(insert(outbox).values(
                    event_id=event_id, topic=event["topic"], payload=json_safe(event.get("payload", {})),
                    status="pending", attempts=0, created_at=now,
                ))
            self._trip("outbox", failure_injector)
            await connection.execute(update(inbox).where(inbox.c.event_id == event_id).values(
                status="processed", processed_at=now,
            ))
            self._trip("processed", failure_injector)
        return True

    async def record_reconciliation(
        self, summary: Dict[str, Any], discrepancies: Optional[List[Dict[str, Any]]] = None
    ) -> int:
        now = _utcnow()
        async with self.engine.begin() as connection:
            await self._assert_fence(connection)
            result = await connection.execute(insert(reconciliation_runs).values(
                started_at=now, completed_at=now,
                status=str(summary.get("status", "completed")), summary=json_safe(summary),
            ))
            run_id = int(result.inserted_primary_key[0])
            for discrepancy in discrepancies or []:
                await connection.execute(insert(reconciliation_discrepancies).values(
                    run_id=run_id, kind=discrepancy["kind"],
                    entity_key=discrepancy.get("entity_key"), details=json_safe(discrepancy),
                ))
        return run_id

    async def pending_outbox(self, limit: int = 100) -> List[Dict[str, Any]]:
        async with ledger_read_connection(self.engine) as connection:
            rows = (await connection.execute(
                select(outbox).where(outbox.c.status == "pending").order_by(outbox.c.id).limit(limit)
            )).mappings().all()
            return [dict(row) for row in rows]

    async def mark_outbox_delivered(self, outbox_id: int) -> None:
        async with self.engine.begin() as connection:
            await self._assert_fence(connection)
            await connection.execute(update(outbox).where(outbox.c.id == outbox_id).values(
                status="delivered", attempts=outbox.c.attempts + 1, delivered_at=_utcnow(),
            ))

    @staticmethod
    def _order_values(order: Dict[str, Any], now: datetime) -> Dict[str, Any]:
        return {
            "client_order_id": str(order["client_order_id"]),
            "exchange_order_id": str(order["order_id"]) if order.get("order_id") else None,
            "ticker": order["ticker"], "side": order["side"], "action": order["action"],
            "price_cents": Decimal(str(order["price"])),
            "quantity": Decimal(str(order.get("quantity", order.get("size", 0)))),
            "filled_quantity": Decimal(str(order.get("filled_size", 0))),
            "fees": Decimal(str(order.get("fees_paid", 0))),
            "status": str(order.get("status") or order.get("terminal_status") or "pending"),
            "details": json_safe(order), "updated_at": now,
        }
