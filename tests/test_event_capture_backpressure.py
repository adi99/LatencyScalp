"""Event capture must never block callers or hold shutdown (and the lease)."""

import asyncio
from datetime import datetime, timezone
from pathlib import Path
import time
import uuid

import pytest

from src.replay import DeterministicEventRecorder, ReplayRunner
from src.storage import TransactionalLedger


@pytest.fixture
def database_url():
    directory = Path(__file__).parents[1] / ".ledger-test-data"
    directory.mkdir(exist_ok=True)
    path = directory / f"{uuid.uuid4().hex}.db"
    yield f"sqlite+aiosqlite:///{path.as_posix()}"
    for candidate in (path, Path(f"{path}-shm"), Path(f"{path}-wal")):
        if candidate.exists():
            candidate.unlink()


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


@pytest.mark.asyncio
async def test_capture_returns_without_waiting_for_the_database():
    ledger = _SlowLedger(delay=10)
    recorder = _recorder(ledger)
    started = time.perf_counter()
    for index in range(1000):
        assert await recorder.capture("pinnodds_update", source="p", payload={"i": index})
    assert time.perf_counter() - started < 1.0
    assert recorder.pending_events >= 999
    assert await recorder.drain(timeout=0.05) is False


@pytest.mark.asyncio
async def test_writer_batches_in_observed_order():
    ledger = _SlowLedger(delay=0.01)
    recorder = _recorder(ledger, batch_size=100)
    for index in range(250):
        recorder.capture_nowait("kalshi_orderbook_delta", source="k", payload={"i": index})
    assert await recorder.drain() is True
    flattened = [event_id for batch in ledger.batches for event_id in batch]
    assert flattened == sorted(flattened) and len(flattened) == 250
    assert len(ledger.batches) <= 4


@pytest.mark.asyncio
async def test_full_queue_drops_and_marks_the_capture_incomplete(database_url):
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
async def test_batch_write_skips_duplicates_and_keeps_order(database_url):
    ledger = TransactionalLedger(database_url)
    await ledger.initialize()
    now = datetime.now(timezone.utc)

    def event(event_id, ns):
        return {"capture_session_id": "s", "event_id": event_id, "event_type": "t",
                "source": "x", "payload": {}, "config_version": "c",
                "code_commit_sha": "h", "wall_time": now, "monotonic_ns": ns}

    assert await ledger.append_captured_events([event("a", 1), event("b", 2), event("a", 3)]) == 2
    assert await ledger.append_captured_events([event("b", 4), event("c", 5)]) == 1
    assert await ledger.append_captured_event(event("c", 6)) is False
    assert await ledger.append_captured_events([]) == 0
    assert [e["event_id"] for e in await ledger.list_captured_events("s")] == ["a", "b", "c"]
    await ledger.close()


@pytest.mark.asyncio
async def test_failed_batch_is_counted_and_writer_keeps_running():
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
async def test_disabled_recorder_and_idle_drain():
    recorder = _recorder(_SlowLedger(), enabled=False)
    assert await recorder.capture("a", source="x", payload={}) is False
    assert await recorder.drain() is True


@pytest.mark.asyncio
async def test_identical_normalized_copy_is_not_stored_twice(database_url):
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
