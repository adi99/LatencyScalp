"""Event capture backpressure and single-writer replay."""
import asyncio
import time
import uuid
from datetime import datetime, timezone, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import update

from src.replay import DeterministicEventRecorder, ReplayRunner, SimulatedClock
from src.storage import TransactionalLedger, DatabaseLeaderLease, LeaseUnavailable
from src.storage.ledger import writer_leases
from tests.factories import make_executor


class _SlowLedger:
    """A ledger whose commits take far longer than events arrive."""

    def __init__(self, delay=0.05):
        self.delay = delay
        self.batches = []

    def configure_capture(self, *args):
        pass

    async def append_captured_events(self, events):
        await asyncio.sleep(self.delay)
        self.batches.append([event["event_id"] for event in events])
        return len(events)


def _recorder(ledger, **kwargs):
    return DeterministicEventRecorder(
        ledger, capture_session_id="s", config_version="cfg", code_commit_sha="sha", **kwargs,
    )


class TestEventCaptureBackpressure:
    """Event capture must never block callers or hold shutdown (and the lease)."""

    @pytest.fixture
    def database_url(self):
        directory = Path(__file__).parents[2] / ".ledger-test-data"
        directory.mkdir(exist_ok=True)
        path = directory / f"{uuid.uuid4().hex}.db"
        yield f"sqlite+aiosqlite:///{path.as_posix()}"
        for candidate in (path, Path(f"{path}-shm"), Path(f"{path}-wal")):
            if candidate.exists():
                candidate.unlink()

    @pytest.mark.asyncio
    async def test_session_marks_replay_incomplete_when_orderbook_recording_is_off(self):
        ledger = _SlowLedger(delay=0)
        recorder = _recorder(ledger)
        await recorder.record_session({"KALSHI_ORDERBOOK_CAPTURE_ENABLED": False}, "shadow")
        assert await recorder.drain() is True
        assert [event_id for batch in ledger.batches for event_id in batch] == [
            "session:metadata", "session:orderbook_capture_disabled",
        ]

    @pytest.mark.asyncio
    async def test_capture_returns_without_waiting_for_the_database(self):
        ledger = _SlowLedger(delay=10)
        recorder = _recorder(ledger)
        started = time.perf_counter()
        for index in range(1000):
            assert await recorder.capture("pinnodds_update", source="p", payload={"i": index})
        assert time.perf_counter() - started < 1.0
        assert recorder._queue.qsize() >= 999
        assert await recorder.drain(timeout=0.05) is False

    @pytest.mark.asyncio
    async def test_writer_batches_in_observed_order(self):
        ledger = _SlowLedger(delay=0.01)
        recorder = _recorder(ledger, batch_size=100)
        for index in range(250):
            recorder.capture_nowait("kalshi_orderbook_delta", source="k", payload={"i": index})
        assert await recorder.drain() is True
        flattened = [event_id for batch in ledger.batches for event_id in batch]
        assert flattened == sorted(flattened) and len(flattened) == 250
        assert len(ledger.batches) <= 4

    @pytest.mark.asyncio
    async def test_full_queue_drops_and_marks_the_capture_incomplete(self, database_url):
        ledger = TransactionalLedger(database_url)
        await ledger.initialize()
        recorder = _recorder(ledger, max_queue=5)
        for index in range(8):
            recorder.capture_nowait("kalshi_orderbook_delta", source="k", payload={"i": index})
        assert recorder.dropped_events == 3

        assert await recorder.drain() is False
        events = await ledger.list_captured_events("s")
        assert [event["event_type"] for event in events][-1] == "capture_incomplete"
        assert events[-1]["payload"]["dropped_events"] == 3

        runner = ReplayRunner({})
        await runner.run(events)
        assert runner.capture_incomplete["dropped_events"] == 3
        await ledger.close()

    @pytest.mark.asyncio
    async def test_batch_write_skips_duplicates_and_keeps_order(self, database_url):
        ledger = TransactionalLedger(database_url)
        await ledger.initialize()
        now = datetime.now(timezone.utc)

        def event(event_id, ns):
            return {"capture_session_id": "s", "event_id": event_id, "event_type": "t",
                    "source": "x", "payload": {}, "config_version": "c",
                    "code_commit_sha": "h", "wall_time": now, "monotonic_ns": ns}

        assert await ledger.append_captured_events([event("a", 1), event("b", 2), event("a", 3)]) == 2
        assert await ledger.append_captured_events([event("b", 4), event("c", 5)]) == 1
        assert await ledger.append_captured_events([]) == 0
        assert [e["event_id"] for e in await ledger.list_captured_events("s")] == ["a", "b", "c"]
        await ledger.close()

    @pytest.mark.asyncio
    async def test_failed_batch_is_counted_and_writer_keeps_running(self):
        class _Flaky(_SlowLedger):
            calls = 0

            async def append_captured_events(self, events):
                self.calls += 1
                if self.calls == 1:
                    raise RuntimeError("disk full")
                return await super().append_captured_events(events)

        ledger = _Flaky(delay=0)
        recorder = _recorder(ledger)
        recorder.capture_nowait("a", source="x", payload={})
        await asyncio.sleep(0.01)
        recorder.capture_nowait("b", source="x", payload={})
        assert await recorder.drain() is False
        assert recorder.write_failures == 1
        assert ledger.batches[0] == ["x:b:00000000000000000002"]

    @pytest.mark.asyncio
    async def test_disabled_recorder_and_idle_drain(self):
        recorder = _recorder(_SlowLedger(), enabled=False)
        assert await recorder.capture("a", source="x", payload={}) is False
        assert await recorder.drain() is True

    @pytest.mark.asyncio
    async def test_identical_normalized_copy_is_not_stored_twice(self, database_url):
        from sqlalchemy import select
        from src.storage.ledger import captured_events

        ledger = TransactionalLedger(database_url)
        await ledger.initialize()
        now = datetime.now(timezone.utc)
        base = {"capture_session_id": "s", "event_type": "t", "source": "x",
                "config_version": "c", "code_commit_sha": "h", "wall_time": now}
        book = {"seq": 1, "msg": {"yes": [[1, 2]]}}
        await ledger.append_captured_events([
            {**base, "event_id": "same", "payload": book, "normalized": dict(book), "monotonic_ns": 1},
            {**base, "event_id": "implicit", "payload": book, "monotonic_ns": 2},
            {**base, "event_id": "different", "payload": book, "normalized": {"seq": 1}, "monotonic_ns": 3},
        ])
        async with ledger.engine.connect() as connection:
            stored = dict((await connection.execute(
                select(captured_events.c.event_id, captured_events.c.normalized))).all())
        assert stored == {"same": {}, "implicit": {}, "different": {"seq": 1}}
        events = {e["event_id"]: e["normalized"] for e in await ledger.list_captured_events("s")}
        assert events == {"same": book, "implicit": book, "different": {"seq": 1}}
        await ledger.close()


def _url(database_path):
    return f"sqlite+aiosqlite:///{database_path.as_posix()}"


class TestSingleWriterReplay:
    @pytest.fixture
    def database_path(self):
        directory = Path(__file__).parents[2] / ".ledger-test-data"
        directory.mkdir(exist_ok=True)
        path = directory / f"{uuid.uuid4().hex}.db"
        yield path
        for candidate in (path, Path(f"{path}-shm"), Path(f"{path}-wal")):
            if candidate.exists():
                candidate.unlink()

    @pytest.mark.asyncio
    async def test_healthy_writer_refuses_second_owner_and_takeover_fences_old_writer(self, database_path):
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
    async def test_capture_replay_uses_sequence_and_simulated_clock(self, database_path):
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
        await recorder.capture(
            "betfair_entry_timing", source="betfair_observer", payload={"result": "later"},
            wall_time=datetime(2026, 1, 1, tzinfo=timezone.utc), monotonic_ns=40,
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
        assert clock.monotonic_ns() == 30
        assert all(event["config_version"] == "cfg" for event in events)
        assert all(event["code_commit_sha"] == "abc123" for event in events)
        await ledger.close()

    @pytest.mark.asyncio
    async def test_replay_rejects_clock_moving_backwards(self):
        runner = ReplayRunner({})
        events = [
            {"sequence": 1, "monotonic_ns": 2, "wall_time": "2026-01-01T00:00:00Z", "event_type": "x"},
            {"sequence": 2, "monotonic_ns": 1, "wall_time": "2026-01-01T00:00:01Z", "event_type": "x"},
        ]
        with pytest.raises(ValueError, match="moved backwards"):
            await runner.run(events)

    @pytest.mark.asyncio
    async def test_read_only_standby_never_submits_an_order(self):
        executor = make_executor()
        executor.read_only = True
        executor._replay_context = None
        executor.kalshi_client = SimpleNamespace(create_order=AsyncMock())
        result = await executor.execute_trade(
            "KXTEST", "yes", "buy", 50, 1, 0.1, sizing_edge=0.1
        )
        assert result is None
        executor.kalshi_client.create_order.assert_not_awaited()



@pytest.mark.parametrize("value,expected", [(None, "False"), ("true", "True")])
def test_kalshi_orderbook_capture_is_off_by_default(value, expected):
    """Recording every in-play book update starved the Kalshi stream; replay opts in."""
    import os
    import subprocess
    import sys
    from pathlib import Path

    env = {k: v for k, v in os.environ.items() if k != "KALSHI_ORDERBOOK_CAPTURE_ENABLED"}
    if value is not None:
        env["KALSHI_ORDERBOOK_CAPTURE_ENABLED"] = value
    result = subprocess.run(
        [sys.executable, "-c", "import config; print(config.Config.KALSHI_ORDERBOOK_CAPTURE_ENABLED)"],
        cwd=Path(__file__).resolve().parents[2], env=env, capture_output=True, text=True, timeout=60,
    )
    assert result.stdout.strip().splitlines()[-1] == expected
