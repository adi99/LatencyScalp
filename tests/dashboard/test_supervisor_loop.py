"""The supervisor's command loop must survive errors, or queued commands never run."""
import asyncio
import sqlite3
import threading
from unittest.mock import Mock

import pytest
from aiohttp.test_utils import TestClient, TestServer

from src.dashboard import supervisor as supervisor_module
from src.dashboard.supervisor import create_supervisor_app
from tests.dashboard.process_helpers import command, supervisor


async def _until(condition, timeout):
    deadline = asyncio.get_running_loop().time() + timeout
    while not condition():
        if asyncio.get_running_loop().time() > deadline:
            return False
        await asyncio.sleep(0.05)
    return True


@pytest.mark.asyncio
async def test_a_locked_operator_journal_delays_commands_but_never_stops_them(tmp_path, monkeypatch):
    log = Mock()
    monkeypatch.setattr(supervisor_module, 'logger', log, raising=False)
    service = supervisor(tmp_path)
    service.tick_interval = 0.05
    locked, release = threading.Event(), threading.Event()

    def hold_write_lock():
        # Longer than the journal's 3 s busy timeout, so its writes fail.
        db = sqlite3.connect(tmp_path / 'operator.db', isolation_level=None)
        db.execute('BEGIN EXCLUSIVE')
        locked.set()
        # Until the test has seen the loop fail: both the command's own state
        # write and the fallback "needs attention" write must hit the lock.
        release.wait(30)
        db.execute('COMMIT')
        db.close()

    # Queue the command and take the lock before the supervisor's loop starts,
    # so the loop meets the locked journal first.
    item = command()
    service.journal.submit(item, 'local-operator')
    holder = threading.Thread(target=hold_write_lock)
    holder.start()
    assert await asyncio.to_thread(locked.wait, 5)
    async with TestClient(TestServer(create_supervisor_app(service))):
        assert await _until(lambda: log.error.called, timeout=20)
        assert not service.launcher.called
        release.set()
        await asyncio.to_thread(holder.join, 5)
        assert await _until(lambda: service.launcher.called, timeout=8), 'command never ran after the lock cleared'
    assert service.launcher.call_count == 1
    assert service.launcher.call_args.args[0]['id'] == item['id']
    assert 'locked' in log.error.call_args.args[1]
    log.warning.assert_called_with('Supervisor command loop recovered')


@pytest.mark.asyncio
async def test_a_repeating_error_is_logged_once_and_the_loop_keeps_running(tmp_path, monkeypatch):
    log = Mock()
    monkeypatch.setattr(supervisor_module, 'logger', log, raising=False)
    service = supervisor(tmp_path)
    service.tick_interval = 0.01
    calls = []

    async def failing_tick():
        calls.append(1)
        if len(calls) <= 5:
            raise RuntimeError('state write failed')

    service.tick = failing_tick
    async with TestClient(TestServer(create_supervisor_app(service))):
        assert await _until(lambda: len(calls) > 6, timeout=5)
    assert log.error.call_count == 1
    assert log.warning.call_count == 1
