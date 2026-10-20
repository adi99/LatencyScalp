"""Dashboard hardening: session keys, token strength, idle polling, lenient
settings, audit retention and supervisor output."""
import asyncio
import sqlite3
from unittest.mock import Mock

import pytest
from aiohttp import WSServerHandshakeError
from aiohttp.test_utils import TestClient, TestServer

import src.dashboard.server as server
from src.dashboard import operations
from src.dashboard.operations import Journal
from src.dashboard.preferences import Preferences
from src.dashboard.queries import LedgerReader
from src.dashboard.admin import password_problem
from src.dashboard.server import SESSION_KEY_HEADER, create_app
from tests.dashboard_session import login, admin_store
from tests.test_dashboard import reader  # noqa: F401  (fixture)

TOKEN = 'Correct-Dashboard-Token-42'


def _app(reader, **kwargs):
    return create_app(reader, admin_store(TOKEN), control_url='http://127.0.0.1:1', **kwargs)


# --- Session key: the cookie alone is not enough ----------------------------

@pytest.mark.asyncio
async def test_cookie_without_session_key_is_rejected(reader):
    async with TestClient(TestServer(_app(reader, interval=60))) as client:
        response = await client.post('/api/session', json={'username': 'admin', 'password': TOKEN})
        key = (await response.json())['key']
        # What another localhost port would see: the cookie, but not the key.
        assert (await client.get('/api/snapshot')).status == 401
        assert (await client.get('/api/snapshot', headers={SESSION_KEY_HEADER: 'x' * len(key)})).status == 401
        assert (await client.get('/api/snapshot', headers={SESSION_KEY_HEADER: key})).status == 200
        with pytest.raises(WSServerHandshakeError):
            await client.ws_connect('/api/stream')
        # Browsers send the key as a WebSocket subprotocol.
        ws = await client.ws_connect('/api/stream', protocols=('latencyscalp', 'key.' + key))
        assert ws.protocol == 'latencyscalp'
        assert (await ws.receive_json(timeout=2))['ledger_available'] is True
        await ws.close()


@pytest.mark.parametrize('password,problem', [
    ('short', 'at least 12'),
    ('a' * 300, 'at most 256'),
    ('admin-account', None),
    ('Admin-Account', None),
    ('ADMIN', 'at least 12'),
    ('abababababab', 'too easy'),     # long enough but only two distinct characters
    ('correct horse battery', None),
])
def test_password_rules(password, problem):
    result = password_problem('admin', password)
    assert (result is None) if problem is None else (problem in result)


def test_password_equal_to_username_is_refused():
    assert 'too easy' in password_problem('operator-desk', 'Operator-Desk')


def test_dashboard_serves_without_an_admin_account_and_explains_setup(monkeypatch, capsys):
    monkeypatch.setattr('sys.argv', ['dashboard'])
    monkeypatch.setattr('src.dashboard.admin.AdminStore.load', lambda self: None)
    run = Mock()
    monkeypatch.setattr(server.web, 'run_app', run)
    server.main()
    run.assert_called_once()
    assert 'python -m src.dashboard.admin setup' in capsys.readouterr().out


# --- Ledger and engine are polled only while someone watches ----------------

@pytest.mark.asyncio
async def test_ledger_is_polled_only_while_watched(reader):
    calls = []
    original = reader.snapshot
    reader.snapshot = lambda: calls.append(1) or original()
    async with TestClient(TestServer(_app(reader, interval=.05))) as client:
        await login(client, TOKEN)
        await asyncio.sleep(.3)
        assert calls == []
        assert (await (await client.get('/api/snapshot')).json())['ledger_available'] is True
        assert len(calls) == 1
        assert (await client.get('/api/snapshot')).status == 200
        assert len(calls) == 1  # Fresh enough; no second read.
        ws = await client.ws_connect('/api/stream')
        for _ in range(3):
            await ws.receive_json(timeout=2)
        assert len(calls) >= 3
        await ws.close()
        await asyncio.sleep(.2)
        settled = len(calls)
        await asyncio.sleep(.3)
        assert len(calls) <= settled + 1


def test_pending_exit_is_read_in_one_query(reader):
    with sqlite3.connect(reader.path) as db:
        db.execute("INSERT INTO capital_reservations VALUES('exit-1','TEST-BASKETBALL','yes','sell',2,60,1.2,'{}','2026-01-01')")
    positions = LedgerReader(reader.path).snapshot()['positions']
    assert [p['pending_exit'] for p in positions] == [True]


# --- Invalid settings can be seen and fixed, but never used ------------------

def test_invalid_saved_value_is_shown_and_must_be_resolved(tmp_path, monkeypatch):
    store = Preferences(tmp_path / 'settings.json')
    store.write({'revision': '', 'credentials': {},
                 'values': {'MAX_DAILY_LOSS': -5, 'MAX_LOSS_CENTS': 40}})
    with pytest.raises(ValueError):
        store.read()  # The engine refuses to start with it.
    monkeypatch.setenv('MAX_TOTAL_EXPOSURE', 'not-a-number')
    public = store.public()
    assert public['invalid_overrides'] == ['MAX_DAILY_LOSS']
    assert public['environment_errors'] == ['MAX_TOTAL_EXPOSURE']
    assert public['values']['MAX_LOSS_CENTS'] == 40
    assert public['values']['MAX_TOTAL_EXPOSURE'] == 1000
    revision = public['revision']
    with pytest.raises(ValueError, match='MAX_DAILY_LOSS'):
        store.save({'MAX_LOSS_CENTS': 50}, revision)
    store.save({'MAX_DAILY_LOSS': 100}, revision)
    assert store.read()['values'] == {'MAX_DAILY_LOSS': 100, 'MAX_LOSS_CENTS': 40}
    store.write({**store._load(), 'values': {'MAX_DAILY_LOSS': -5}})
    store.save({}, store.revision(), ['MAX_DAILY_LOSS'])
    assert store.read()['values'] == {}


@pytest.mark.asyncio
async def test_settings_page_loads_with_invalid_saved_value(tmp_path, reader):
    store = Preferences(tmp_path / 'settings.json')
    store.write({'revision': '', 'credentials': {}, 'values': {'MAX_DAILY_LOSS': -5}})
    async with TestClient(TestServer(_app(reader, interval=60, preferences=store))) as client:
        await login(client, TOKEN)
        response = await client.get('/api/settings')
        assert response.status == 200
        assert (await response.json())['invalid_overrides'] == ['MAX_DAILY_LOSS']


# --- Audit history is bounded ------------------------------------------------

def test_audit_history_is_pruned_by_age_and_size(tmp_path, monkeypatch):
    path = tmp_path / 'operator.db'
    journal = Journal(path)
    with sqlite3.connect(path) as db:
        db.execute("INSERT INTO audit(time,actor,action,outcome) VALUES('2020-01-01T00:00:00+00:00','a','old','x')")
    monkeypatch.setattr(operations, 'AUDIT_MAX_ROWS', 5)
    monkeypatch.setattr(operations, 'PRUNE_EVERY', 3)
    for i in range(7):
        journal.audit('a', f'event-{i}', 'accepted')
    actions = [row['action'] for row in journal.activity()['items']]
    assert 'old' not in actions
    assert len(actions) <= 5 + operations.PRUNE_EVERY
    Journal(path)  # Opening the journal prunes too.
    assert [row['action'] for row in journal.activity()['items']] == [f'event-{i}' for i in range(6, 1, -1)]


# --- Supervisor output is kept -----------------------------------------------

def test_launcher_keeps_supervisor_output(tmp_path, monkeypatch):
    import src.dashboard.launcher as launcher
    import subprocess
    monkeypatch.setattr(launcher, 'ROOT', tmp_path)
    monkeypatch.setattr(launcher, 'load_dotenv', lambda path: None)
    monkeypatch.setattr(launcher, 'locked', lambda path: False)
    monkeypatch.setenv('CONTROL_PLANE_TOKEN', 'control-token-for-test')
    from src.dashboard.admin import Account
    monkeypatch.setattr('src.dashboard.admin.ensure_account', lambda: Account.create('admin', TOKEN))
    popen = Mock()
    monkeypatch.setattr(launcher.subprocess, 'Popen', popen)
    monkeypatch.setattr('src.dashboard.server.main', lambda: None)
    (tmp_path / 'data').mkdir()
    (tmp_path / 'data' / 'supervisor.log').write_text('last run')
    launcher.main()
    kwargs = popen.call_args.kwargs
    assert kwargs['stderr'] == subprocess.STDOUT
    assert kwargs['stdout'].name == str(tmp_path / 'data' / 'supervisor.log')
    assert kwargs['stdout'].closed  # Only the child keeps a handle.
    assert (tmp_path / 'data' / 'supervisor.previous.log').read_text() == 'last run'
