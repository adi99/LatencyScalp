"""Engine launch: stderr capture, early-death reporting and the engine-lock probe."""

import asyncio
import threading
import time
from unittest.mock import Mock
import uuid
import pytest
from src.dashboard.process import ProcessLock, locked, write_state
from src.utils.logger import register_secrets
from tests.test_dashboard_release import command, supervisor


def test_launch_captures_stderr_and_keeps_previous_run(tmp_path, monkeypatch):
    service = supervisor(tmp_path)
    log = tmp_path / "data" / "engine-stderr.log"
    log.parent.mkdir(parents=True, exist_ok=True)
    log.write_text("previous run")
    popen = Mock()
    monkeypatch.setattr("src.dashboard.supervisor.subprocess.Popen", popen)
    item = command()
    service.launch(item)
    stderr = popen.call_args.kwargs["stderr"]
    assert stderr.name == str(log) and stderr.closed  # Parent releases its copy
    assert (tmp_path / "data" / "engine-stderr.previous.log").read_text() == "previous run"
    assert service.child_instance == item["id"]


@pytest.mark.asyncio
async def test_start_that_dies_before_reporting_fails_with_redacted_stderr(tmp_path):
    service = supervisor(tmp_path)
    item = command()
    service.journal.submit(item, "session:test")
    service.journal.update(item["id"], "running", "Starting", instance=item["id"])
    secret = "sk-" + uuid.uuid4().hex
    register_secrets(secret)
    (tmp_path / "data").mkdir(exist_ok=True)
    (tmp_path / "data" / "engine-stderr.log").write_text(
        "Traceback (most recent call last):\n"
        f"  key={secret}\n"
        "ModuleNotFoundError: No module named 'missing_dependency'\n"
    )
    service.child = Mock(poll=Mock(return_value=1), returncode=1)
    service.child_instance = item["id"]
    await service.tick()
    record = service.journal.get(item["id"])
    assert record["state"] == "failed"
    assert "code 1 before reporting startup" in record["message"]
    assert "No module named 'missing_dependency'" in record["message"]
    assert secret not in record["message"]


@pytest.mark.asyncio
async def test_start_still_running_without_report_is_not_failed(tmp_path):
    service = supervisor(tmp_path)
    item = command()
    service.journal.submit(item, "session:test")
    service.journal.update(item["id"], "running", "Starting", instance=item["id"])
    service.child = Mock(poll=Mock(return_value=None))
    service.child_instance = item["id"]
    await service.tick()
    assert service.journal.get(item["id"])["state"] == "running"


def test_unreported_termination_shows_stderr(tmp_path):
    service = supervisor(tmp_path)
    (tmp_path / "data").mkdir()
    write_state(tmp_path / "data" / "engine-process.json",
                {"instance": "run-1", "pid": 4321, "state": "running", "mode": "shadow"})
    (tmp_path / "data" / "engine-stderr.log").write_text("MemoryError\n")
    service.child = Mock(pid=4321, poll=Mock(return_value=3))
    process = service.process_state()
    assert process["state"] == "failed" and process["exit_code"] == 3
    assert process["error_details"] == "MemoryError"


def test_acquire_waits_out_a_momentary_probe(tmp_path):
    path = tmp_path / "engine.lock"
    probe = ProcessLock(path)
    assert probe.acquire()
    threading.Timer(0.2, probe.close).start()
    engine = ProcessLock(path)
    try:
        assert engine.acquire(timeout=2.0)
    finally:
        engine.close()


def test_acquire_gives_up_when_lock_stays_held(tmp_path):
    path = tmp_path / "engine.lock"
    owner = ProcessLock(path)
    assert owner.acquire()
    contender = ProcessLock(path)
    try:
        started = time.monotonic()
        assert not contender.acquire(timeout=0.2)
        assert 0.2 <= time.monotonic() - started < 1.5
        assert not contender.acquire()  # Default stays non-blocking for probes.
    finally:
        contender.close()
        owner.close()
    assert not locked(path)
