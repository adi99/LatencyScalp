from datetime import datetime, timedelta, timezone
from pathlib import Path
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import update

from src.replay import DeterministicEventRecorder, ReplayRunner, SimulatedClock
from src.storage import DatabaseLeaderLease, LeaseUnavailable, TransactionalLedger
from src.storage.ledger import writer_leases
from src.strategy.executor import TradeExecutor
from tests.factories import make_executor


@pytest.fixture
def database_path():
    directory = Path(__file__).parents[1] / ".ledger-test-data"
    directory.mkdir(exist_ok=True)
    path = directory / f"{uuid.uuid4().hex}.db"
    yield path
    for candidate in (path, Path(f"{path}-shm"), Path(f"{path}-wal")):
        if candidate.exists():
            candidate.unlink()


def _url(database_path):
    return f"sqlite+aiosqlite:///{database_path.as_posix()}"


@pytest.mark.asyncio
async def test_healthy_writer_refuses_second_owner_and_takeover_fences_old_writer(database_path):
    first_ledger = TransactionalLedger(_url(database_path))
    second_ledger = TransactionalLedger(_url(database_path))
    first = DatabaseLeaderLease(
        first_ledger, lease_key="account:7", owner_id="first",
        ttl_seconds=30, renew_interval_seconds=10,
    )
    second = DatabaseLeaderLease(
        second_ledger, lease_key="account:7", owner_id="second",
        ttl_seconds=30, renew_interval_seconds=10,
    )
    state = await first.acquire()
    assert state.fencing_token == 1
    with pytest.raises(LeaseUnavailable, match="owned by"):
        await second.acquire()

    async with first_ledger.engine.begin() as connection:
        await connection.execute(update(writer_leases).values(
            expires_at=datetime.now(timezone.utc) - timedelta(seconds=1)
        ))
    replacement = await second.acquire()
    assert replacement.fencing_token == 2
    with pytest.raises(LeaseUnavailable):
        await first.assert_held()
    assert first_ledger.fencing_token == 1
    with pytest.raises(RuntimeError, match="Stale writer fencing token"):
        await first_ledger.record_decision("stale", "accepted", None, {})

    await second.stop()
    await first_ledger.close()
    await second_ledger.close()


@pytest.mark.asyncio
async def test_capture_replay_uses_sequence_and_simulated_clock(database_path):
    ledger = TransactionalLedger(_url(database_path))
    await ledger.initialize()
    recorder = DeterministicEventRecorder(
        ledger, capture_session_id="session-1", config_version="cfg",
        code_commit_sha="abc123",
    )
    await recorder.capture(
        "pinnodds_update", source="pinnodds", payload={"id": "later"},
        wall_time=datetime(2026, 1, 1, tzinfo=timezone.utc), monotonic_ns=20,
    )
    await recorder.capture(
        "kalshi_fill_update", source="kalshi", payload={"id": "fill"},
        wall_time=datetime(2026, 1, 1, tzinfo=timezone.utc), monotonic_ns=30,
    )
    # Capture is asynchronous; drain flushes the queue to the ledger.
    assert await recorder.drain() is True
    events = await ledger.list_captured_events("session-1")
    observed = []
    clock = SimulatedClock()

    async def observe(payload):
        observed.append((payload["id"], clock.monotonic_ns()))

    runner = ReplayRunner({
        "pinnodds_update": observe,
        "kalshi_fill_update": observe,
    }, clock=clock)
    assert await runner.run(reversed(events)) == 2
    assert observed == [("later", 20), ("fill", 30)]
    assert all(event["config_version"] == "cfg" for event in events)
    assert all(event["code_commit_sha"] == "abc123" for event in events)
    await ledger.close()


@pytest.mark.asyncio
async def test_replay_rejects_clock_moving_backwards():
    runner = ReplayRunner({})
    events = [
        {"sequence": 1, "monotonic_ns": 2, "wall_time": "2026-01-01T00:00:00Z", "event_type": "x"},
        {"sequence": 2, "monotonic_ns": 1, "wall_time": "2026-01-01T00:00:01Z", "event_type": "x"},
    ]
    with pytest.raises(ValueError, match="moved backwards"):
        await runner.run(events)


@pytest.mark.asyncio
async def test_read_only_standby_never_submits_an_order():
    executor = make_executor()
    executor.read_only = True
    executor._replay_context = None
    executor.kalshi_client = SimpleNamespace(create_order=AsyncMock())
    result = await executor.execute_trade(
        "KXTEST", "yes", "buy", 50, 1, 0.1, sizing_edge=0.1
    )
    assert result is None
    executor.kalshi_client.create_order.assert_not_awaited()
