"""Database-backed single-writer lease with monotonically increasing fencing."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Dict, Optional

from sqlalchemy import func, insert, select, update
from sqlalchemy.exc import IntegrityError

from .ledger import TransactionalLedger, writer_leases


class LeaseUnavailable(RuntimeError):
    """Raised when a healthy writer already owns the account scope."""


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
        on_lost: Optional[Callable[[Exception], Any]] = None,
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
        self.on_lost = on_lost
        self.state: Optional[LeaseState] = None
        self.renewal_task: Optional[asyncio.Task] = None
        self.lost = False

    @staticmethod
    def _utc(value: datetime) -> datetime:
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value

    async def _database_now(self, connection) -> datetime:
        return self._utc(await connection.scalar(select(func.current_timestamp())))

    async def acquire(self) -> LeaseState:
        """Acquire an expired/missing lease or refuse while another owner is healthy."""
        await self.ledger.initialize()
        for attempt in range(2):
            try:
                async with self.ledger.engine.begin() as connection:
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
                self.state = LeaseState(
                    self.lease_key, self.owner_id, token, expires_at
                )
                self.lost = False
                self.ledger.configure_fencing(self.lease_key, self.owner_id, token)
                return self.state
            except IntegrityError:
                if attempt:
                    raise LeaseUnavailable("Concurrent writer won lease acquisition")
                await asyncio.sleep(0)
        raise LeaseUnavailable("Could not acquire writer lease")

    async def renew(self) -> LeaseState:
        if not self.state or self.lost:
            raise LeaseUnavailable("Writer lease is not held")
        async with self.ledger.engine.begin() as connection:
            now = await self._database_now(connection)
            expires_at = now + timedelta(seconds=self.ttl_seconds)
            result = await connection.execute(update(writer_leases).where(
                writer_leases.c.lease_key == self.lease_key,
                writer_leases.c.owner_id == self.owner_id,
                writer_leases.c.fencing_token == self.state.fencing_token,
                writer_leases.c.expires_at > now,
            ).values(expires_at=expires_at, updated_at=now))
            if result.rowcount != 1:
                raise LeaseUnavailable("Writer lease expired or was fenced")
        self.state = LeaseState(
            self.lease_key, self.owner_id, self.state.fencing_token, expires_at
        )
        return self.state

    async def assert_held(self) -> int:
        if not self.state or self.lost:
            raise LeaseUnavailable("Writer lease is not held")
        async with self.ledger.engine.connect() as connection:
            now = await self._database_now(connection)
            row = (await connection.execute(select(writer_leases).where(
                writer_leases.c.lease_key == self.lease_key,
                writer_leases.c.owner_id == self.owner_id,
                writer_leases.c.fencing_token == self.state.fencing_token,
                writer_leases.c.expires_at > now,
            ))).mappings().first()
        if not row:
            await self._mark_lost(LeaseUnavailable("Writer lease is no longer valid"))
            raise LeaseUnavailable("Writer lease is no longer valid")
        return self.state.fencing_token

    async def start(self) -> LeaseState:
        state = await self.acquire()
        self.renewal_task = asyncio.create_task(self._renewal_loop())
        return state

    async def _mark_lost(self, error: Exception) -> None:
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
        while not self.lost:
            try:
                await asyncio.sleep(self.renew_interval_seconds)
                await self.renew()
            except asyncio.CancelledError:
                return
            except Exception as exc:
                await self._mark_lost(exc)
                return

    async def stop(self) -> None:
        if self.renewal_task and self.renewal_task is not asyncio.current_task():
            self.renewal_task.cancel()
            try:
                await self.renewal_task
            except asyncio.CancelledError:
                pass
        if self.state and not self.lost:
            async with self.ledger.engine.begin() as connection:
                now = await self._database_now(connection)
                await connection.execute(update(writer_leases).where(
                    writer_leases.c.lease_key == self.lease_key,
                    writer_leases.c.owner_id == self.owner_id,
                    writer_leases.c.fencing_token == self.state.fencing_token,
                ).values(expires_at=now, updated_at=now))
        self.lost = True
        self.ledger.clear_fencing()

    async def inspect(self) -> Optional[Dict[str, Any]]:
        async with self.ledger.engine.connect() as connection:
            row = (await connection.execute(select(writer_leases).where(
                writer_leases.c.lease_key == self.lease_key
            ))).mappings().first()
        return dict(row) if row else None
