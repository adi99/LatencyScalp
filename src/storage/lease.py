"""Database-backed single-writer lease with monotonically increasing fencing.

Renewal runs on its own database connection (``TransactionalLedger.companion_engine``),
so it never waits behind the ledger's single connection. A failed renewal is
retried until the lease could have expired; only then is it lost. A lost lease
whose row still names this owner and fencing token was never taken over, since
a takeover always changes the token, so it is recovered with the same token. A
lease another writer took over is fenced for good.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Optional

from sqlalchemy import insert, select, update
from sqlalchemy.exc import IntegrityError

from .ledger import TransactionalLedger, database_now, writer_leases
from .sqlite import ledger_read_connection

logger = logging.getLogger(__name__)


class LeaseUnavailable(RuntimeError):
    """Raised when a healthy writer already owns the account scope."""


class LeaseExpired(LeaseUnavailable):
    """This owner's lease lapsed, but no other writer has taken it over."""


class LeaseFenced(LeaseUnavailable):
    """Another writer took the lease over; this owner must never write again."""


@dataclass(frozen=True)
class LeaseState:
    lease_key: str
    owner_id: str
    fencing_token: int
    expires_at: datetime


class DatabaseLeaderLease:
    """Renewable lease whose token fences stale writers at the database."""

    def __init__(
        self, ledger: TransactionalLedger, *, lease_key: str, owner_id: str,
        ttl_seconds: float = 15.0, renew_interval_seconds: float = 5.0,
        retry_interval_seconds: Optional[float] = None,
        on_lost: Optional[Callable[[Exception], Any]] = None,
        on_regained: Optional[Callable[[LeaseState], Any]] = None,
    ):
        if ttl_seconds <= 0 or renew_interval_seconds <= 0:
            raise ValueError("Lease TTL and renewal interval must be positive")
        if renew_interval_seconds >= ttl_seconds:
            raise ValueError("Lease renewal interval must be shorter than its TTL")
        self.ledger = ledger
        self.lease_key = lease_key
        self.owner_id = owner_id
        self.ttl_seconds = ttl_seconds
        self.renew_interval_seconds = renew_interval_seconds
        self.retry_interval_seconds = (
            retry_interval_seconds if retry_interval_seconds is not None
            else min(1.0, renew_interval_seconds)
        )
        if self.retry_interval_seconds <= 0:
            raise ValueError("Lease retry interval must be positive")
        self.on_lost = on_lost
        self.on_regained = on_regained
        self.state: Optional[LeaseState] = None
        self.renewal_task: Optional[asyncio.Task] = None
        self.lost = False
        # True once another writer has taken the lease over; never recovered.
        self.fenced = False
        # Monotonic time before which the lease cannot have expired.
        self._valid_until = 0.0

    @property
    def engine(self):
        """The lease's own connection when the ledger offers one."""
        companion = getattr(self.ledger, "companion_engine", None)
        return companion() if callable(companion) else self.ledger.engine

    @staticmethod
    def _utc(value: datetime) -> datetime:
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value

    async def _database_now(self, connection) -> datetime:
        return await database_now(connection)

    def _held(self, token: int, expires_at: datetime, started: float) -> LeaseState:
        """Record a lease the database just granted or extended."""
        self.state = LeaseState(self.lease_key, self.owner_id, token, expires_at)
        # The database set expires_at from a clock read after ``started``.
        self._valid_until = started + self.ttl_seconds
        return self.state

    async def acquire(self) -> LeaseState:
        """Acquire an expired/missing lease or refuse while another owner is healthy."""
        await self.ledger.initialize()
        for attempt in range(2):
            started = time.monotonic()
            try:
                async with self.engine.begin() as connection:
                    now = await self._database_now(connection)
                    expires_at = now + timedelta(seconds=self.ttl_seconds)
                    takeover = await connection.execute(
                        update(writer_leases).where(
                            writer_leases.c.lease_key == self.lease_key,
                            writer_leases.c.expires_at <= now,
                        ).values(
                            owner_id=self.owner_id,
                            fencing_token=writer_leases.c.fencing_token + 1,
                            expires_at=expires_at,
                            updated_at=now,
                        )
                    )
                    if takeover.rowcount == 0:
                        existing = (await connection.execute(select(writer_leases).where(
                            writer_leases.c.lease_key == self.lease_key
                        ))).mappings().first()
                        if existing is None:
                            await connection.execute(insert(writer_leases).values(
                                lease_key=self.lease_key, owner_id=self.owner_id,
                                fencing_token=1, expires_at=expires_at, updated_at=now,
                            ))
                            token = 1
                        elif existing["owner_id"] == self.owner_id:
                            refreshed = await connection.execute(
                                update(writer_leases).where(
                                    writer_leases.c.lease_key == self.lease_key,
                                    writer_leases.c.owner_id == self.owner_id,
                                    writer_leases.c.fencing_token == existing["fencing_token"],
                                ).values(expires_at=expires_at, updated_at=now)
                            )
                            if refreshed.rowcount != 1:
                                raise LeaseUnavailable("Writer lease changed during acquisition")
                            token = int(existing["fencing_token"])
                        else:
                            healthy_until = self._utc(existing["expires_at"])
                            raise LeaseUnavailable(
                                f"Writer lease {self.lease_key!r} is owned by "
                                f"{existing['owner_id']!r} until {healthy_until.isoformat()}"
                            )
                    else:
                        token = int(await connection.scalar(select(
                            writer_leases.c.fencing_token
                        ).where(writer_leases.c.lease_key == self.lease_key)))
                self._held(token, expires_at, started)
                self.lost = False
                self.fenced = False
                self.ledger.configure_fencing(self.lease_key, self.owner_id, token)
                return self.state
            except IntegrityError:
                if attempt:
                    raise LeaseUnavailable("Concurrent writer won lease acquisition")
                await asyncio.sleep(0)
        raise LeaseUnavailable("Could not acquire writer lease")

    async def _lapse_reason(self, connection) -> LeaseUnavailable:
        """Why an update guarded by this owner's token matched no row."""
        row = (await connection.execute(select(writer_leases).where(
            writer_leases.c.lease_key == self.lease_key
        ))).mappings().first()
        if (row is not None and row["owner_id"] == self.owner_id
                and int(row["fencing_token"]) == self.state.fencing_token):
            return LeaseExpired("Writer lease expired before it was renewed")
        return LeaseFenced("Writer lease was taken over by another writer")

    async def renew(self) -> LeaseState:
        if not self.state or self.lost:
            raise LeaseUnavailable("Writer lease is not held")
        started = time.monotonic()
        async with self.engine.begin() as connection:
            now = await self._database_now(connection)
            expires_at = now + timedelta(seconds=self.ttl_seconds)
            result = await connection.execute(update(writer_leases).where(
                writer_leases.c.lease_key == self.lease_key,
                writer_leases.c.owner_id == self.owner_id,
                writer_leases.c.fencing_token == self.state.fencing_token,
                writer_leases.c.expires_at > now,
            ).values(expires_at=expires_at, updated_at=now))
            if result.rowcount != 1:
                raise await self._lapse_reason(connection)
        return self._held(self.state.fencing_token, expires_at, started)

    async def recover(self) -> LeaseState:
        """Re-extend a lost lease that no other writer took over, keeping its token.

        Every takeover increments the fencing token, so a row that still holds
        this owner and token proves no other writer wrote in the meantime; the
        fenced ledger rejected this process's own writes while it was lapsed.
        """
        if not self.state or self.fenced:
            raise LeaseUnavailable("Writer lease cannot be recovered")
        if not self.lost:
            return self.state
        started = time.monotonic()
        async with self.engine.begin() as connection:
            now = await self._database_now(connection)
            expires_at = now + timedelta(seconds=self.ttl_seconds)
            result = await connection.execute(update(writer_leases).where(
                writer_leases.c.lease_key == self.lease_key,
                writer_leases.c.owner_id == self.owner_id,
                writer_leases.c.fencing_token == self.state.fencing_token,
            ).values(expires_at=expires_at, updated_at=now))
            if result.rowcount != 1:
                raise LeaseFenced("Writer lease was taken over by another writer")
        state = self._held(self.state.fencing_token, expires_at, started)
        self.lost = False
        logger.warning("Writer lease %s recovered with fencing token %s",
                       self.lease_key, state.fencing_token)
        if self.on_regained:
            result = self.on_regained(state)
            if asyncio.iscoroutine(result):
                await result
        return state

    async def assert_held(self) -> int:
        if not self.state or self.lost:
            raise LeaseUnavailable("Writer lease is not held")
        async with ledger_read_connection(self.engine) as connection:
            now = await self._database_now(connection)
            row = (await connection.execute(select(writer_leases).where(
                writer_leases.c.lease_key == self.lease_key,
                writer_leases.c.owner_id == self.owner_id,
                writer_leases.c.fencing_token == self.state.fencing_token,
                writer_leases.c.expires_at > now,
            ))).mappings().first()
            reason = None if row else await self._lapse_reason(connection)
        if reason is not None:
            await self._mark_lost(reason)
            raise LeaseUnavailable("Writer lease is no longer valid")
        return self.state.fencing_token

    async def start(self) -> LeaseState:
        state = await self.acquire()
        self.renewal_task = asyncio.create_task(self._renewal_loop())
        return state

    async def _mark_lost(self, error: Exception) -> None:
        if isinstance(error, LeaseFenced):
            self.fenced = True
        if self.lost:
            return
        self.lost = True
        # Keep the stale fencing context installed.  Clearing it would turn a
        # fenced writer into an unfenced writer and allow later persistence to
        # bypass the database ownership check.
        if self.on_lost:
            result = self.on_lost(error)
            if asyncio.iscoroutine(result):
                await result

    async def _renewal_loop(self) -> None:
        """Renew on schedule; retry failures until expiry; recover an untaken lease."""
        failing = False
        while not self.fenced:
            try:
                await asyncio.sleep(
                    self.retry_interval_seconds if failing or self.lost
                    else self.renew_interval_seconds
                )
                if self.lost:
                    await self.recover()
                else:
                    await self.renew()
                failing = False
            except asyncio.CancelledError:
                return
            except LeaseFenced as exc:
                await self._mark_lost(exc)
                logger.critical("Writer lease %s fenced: %s", self.lease_key, exc)
                return
            except LeaseExpired as exc:
                failing = True
                await self._mark_lost(exc)
            except Exception as exc:
                # A busy database or a pool timeout. The lease stays this
                # writer's until it could have expired, so keep retrying.
                failing = True
                if self.lost:
                    logger.warning("Writer lease recovery failed; retrying: %s", exc)
                elif time.monotonic() >= self._valid_until:
                    await self._mark_lost(exc)
                else:
                    logger.warning("Writer lease renewal failed; retrying: %s", exc)

    async def stop(self) -> None:
        if self.renewal_task and self.renewal_task is not asyncio.current_task():
            self.renewal_task.cancel()
            try:
                await self.renewal_task
            except asyncio.CancelledError:
                pass
        if self.state and not self.lost:
            async with self.engine.begin() as connection:
                now = await self._database_now(connection)
                await connection.execute(update(writer_leases).where(
                    writer_leases.c.lease_key == self.lease_key,
                    writer_leases.c.owner_id == self.owner_id,
                    writer_leases.c.fencing_token == self.state.fencing_token,
                ).values(expires_at=now, updated_at=now))
        self.lost = True
        self.ledger.clear_fencing()

    async def inspect(self) -> Optional[Dict[str, Any]]:
        async with ledger_read_connection(self.engine) as connection:
            row = (await connection.execute(select(writer_leases).where(
                writer_leases.c.lease_key == self.lease_key
            ))).mappings().first()
        return dict(row) if row else None
