"""Regressions for orphaned pending exits, sunk entry fees at convergence,
engine stderr capture and the engine-lock probe race."""

import asyncio
from datetime import datetime
import threading
import time
from unittest.mock import AsyncMock, Mock
import uuid

import pytest

from src.dashboard.process import ProcessLock, locked, write_state
from src.utils.logger import register_secrets
from tests.test_dashboard_release import command, status, supervisor
from tests.test_emergency_exits import setup


# --- #5: a pending exit nothing tracks no longer blocks the position --------

def _monitor_with_pending(age_seconds, *, tracked):
    monitor, position, book, _ = setup("yes", "stop_loss", size=8, depth=100)
    monitor.executor.pending_client_order_ids = {"exit-old": (time.time(), 0)} if tracked else {}
    monitor.executor.trade_metadata = {}
    monitor.pending_exit_orders["TEST:yes"] = ("exit-old", time.time() - age_seconds)
    return monitor, position


def test_stale_untracked_pending_exit_is_released():
    monitor, _ = _monitor_with_pending(60, tracked=False)
    assert monitor._release_orphaned_pending_exit("TEST:yes", monitor.pending_exit_orders["TEST:yes"])
    assert "TEST:yes" not in monitor.pending_exit_orders


@pytest.mark.parametrize("age,tracked", [(60, True), (1, False)])
def test_tracked_or_recent_pending_exit_is_kept(age, tracked):
    monitor, _ = _monitor_with_pending(age, tracked=tracked)
    pending = monitor.pending_exit_orders["TEST:yes"]
    assert not monitor._release_orphaned_pending_exit("TEST:yes", pending)
    assert monitor.pending_exit_orders["TEST:yes"] == pending


def test_pending_exit_is_kept_when_tracking_cannot_be_inspected():
    monitor, _ = _monitor_with_pending(60, tracked=False)
    del monitor.executor.pending_client_order_ids, monitor.executor.trade_metadata
    assert not monitor._release_orphaned_pending_exit("TEST:yes", monitor.pending_exit_orders["TEST:yes"])


def test_order_reserved_in_position_manager_is_still_tracked():
    monitor, _ = _monitor_with_pending(60, tracked=False)
    monitor.position_manager.pending_orders = {"exit-old": {"action": "sell"}}
    assert not monitor._release_orphaned_pending_exit("TEST:yes", monitor.pending_exit_orders["TEST:yes"])


@pytest.mark.asyncio
async def test_stop_loss_resumes_after_orphaned_pending_exit():
    monitor, _ = _monitor_with_pending(60, tracked=False)
    submitted = asyncio.Event()
    monitor.executor.execute_trade = AsyncMock(side_effect=lambda **_: submitted.set() or "exit-new")
    await monitor.start()
    try:
        await asyncio.wait_for(submitted.wait(), 1)
    finally:
        await monitor.stop()
    assert monitor.executor.execute_trade.await_args.kwargs["close_reason"] == "stop_loss"
    assert monitor.pending_exit_orders["TEST:yes"][0] == "exit-new"


@pytest.mark.asyncio
async def test_tracked_pending_exit_still_prevents_a_second_sell():
    monitor, _ = _monitor_with_pending(60, tracked=True)
    monitor.config.EXIT_MONITOR_INTERVAL = 0.01
    await monitor.start()
    try:
        await asyncio.sleep(0.1)
    finally:
        await monitor.stop()
    monitor.executor.execute_trade.assert_not_awaited()


# --- #6: the already-paid entry fee does not hold a converged position ------

@pytest.mark.asyncio
async def test_convergence_ignores_sunk_entry_fee():
    monitor, position, book, _ = setup("yes", size=8, depth=100)
    position["entry_time"] = datetime.now()
    book.bid, book.ask = 64, 66
    with_entry = monitor._calculate_net_profit(50, 64, 8, "yes", ticker="TEST")
    without_entry = monitor._calculate_net_profit(50, 64, 8, "yes", ticker="TEST", include_entry_fee=False)
    assert without_entry > with_entry
    # Profitable only once the sunk entry fee is excluded.
    monitor.config.MIN_NET_PROFIT_DOLLARS = (with_entry + without_entry) / 2
    condition = await monitor._check_exit_conditions(position)
    assert condition.should_exit and condition.reason == "convergence"


@pytest.mark.asyncio
async def test_break_even_still_requires_covering_both_fees():
    monitor, position, book, _ = setup("yes", size=8, depth=100)
    monitor.register_position("TEST", "yes", 50, 90, "entry-1")  # Far target: no convergence
    monitor.position_targets["TEST:yes"]["target_price"] = 90
    position["entry_time"] = datetime.now()
    monitor.config.MIN_HOLD_TIME_SECONDS = 0
    monitor.config.BREAK_EVEN_MIN_HOLD_SECONDS = 0
    book.bid, book.ask = 51, 53
    with_entry = monitor._calculate_net_profit(50, 51, 8, "yes", ticker="TEST")
    without_entry = monitor._calculate_net_profit(50, 51, 8, "yes", ticker="TEST", include_entry_fee=False)
    monitor.config.MIN_NET_PROFIT_DOLLARS = (with_entry + without_entry) / 2
    condition = await monitor._check_exit_conditions(position)
    assert not (condition.should_exit and condition.reason == "break_even")


# --- #7: engine stderr is kept and shown when startup fails ------------------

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


# --- #8: a momentary lock probe cannot make the engine exit -----------------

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
