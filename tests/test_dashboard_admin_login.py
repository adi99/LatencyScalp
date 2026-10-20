"""Admin username/password sign-in, idle sign-out, password re-confirmation,
password change and reset, and the setup commands for desktop and VPS."""
import json
import os

import pytest
from aiohttp.test_utils import TestClient, TestServer

import src.dashboard.server as server
from src.dashboard import admin
from src.dashboard.admin import Account, AdminStore
from src.dashboard.credential_store import FileCredentialStore
from src.dashboard.operations import Journal
from src.dashboard.server import create_app
from tests.dashboard_session import MemoryVault, admin_store, confirm, login
from tests.test_dashboard import reader  # noqa: F401  (fixture)

PASSWORD = 'correct horse battery'


def _app(reader, store, **kwargs):
    return create_app(reader, store, control_url='http://127.0.0.1:1', interval=60, **kwargs)


@pytest.fixture(autouse=True)
def fast(monkeypatch):
    monkeypatch.setattr(server, 'FAILED_LOGIN_DELAY_SECONDS', 0)


# --- The account -----------------------------------------------------------

def test_only_a_salted_hash_is_stored_and_it_round_trips():
    vault = MemoryVault()
    store = AdminStore(vault)
    store.save(admin.create_account('admin', PASSWORD))
    stored = next(iter(vault.values.values()))
    assert PASSWORD not in stored and json.loads(stored)['username'] == 'admin'
    account = store.load()
    assert account.verify('admin', PASSWORD)
    assert not account.verify('admin', PASSWORD + 'x')
    assert not account.verify('someone', PASSWORD)
    assert not account.verify(None, PASSWORD) and not account.verify('admin', None)
    # The same password gets a new salt, so a reset ends old sessions.
    assert admin.create_account('admin', PASSWORD).fingerprint != account.fingerprint


@pytest.mark.parametrize('change', [{'n': 1024}, {'salt': 'AA=='}, {'username': 'bad name'}])
def test_weak_or_malformed_stored_accounts_are_refused(change):
    data = {**json.loads(Account.create('admin', PASSWORD).to_json()), **change}
    with pytest.raises(ValueError):
        Account.from_json(json.dumps(data))


def test_new_accounts_follow_the_rules():
    with pytest.raises(ValueError, match='at least 12'):
        admin.create_account('admin', 'short')
    with pytest.raises(ValueError, match='Username'):
        admin.create_account('two words', PASSWORD)


# --- Sign-in -------------------------------------------------------------------

@pytest.mark.asyncio
async def test_sign_in_needs_both_username_and_password(reader):
    async with TestClient(TestServer(_app(reader, admin_store(PASSWORD)))) as client:
        assert (await login(client, PASSWORD, username='someone')).status == 401
        wrong = await login(client, 'wrong password!')
        assert wrong.status == 401 and await wrong.text() == 'Wrong username or password'
        assert (await client.post('/api/session', json={'token': PASSWORD})).status == 401
        response = await login(client, PASSWORD)
        assert response.status == 200
        body = await response.json()
        assert body['username'] == 'admin' and body['idle_timeout_seconds'] == 30 * 60
        assert (await client.get('/api/snapshot')).status == 200


@pytest.mark.asyncio
async def test_without_an_account_sign_in_explains_setup(reader):
    store = AdminStore(MemoryVault())
    async with TestClient(TestServer(_app(reader, store))) as client:
        response = await login(client, PASSWORD)
        assert response.status == 503
        assert 'python -m src.dashboard.admin setup' in await response.text()


# --- Idle sign-out -------------------------------------------------------------

@pytest.mark.asyncio
async def test_background_refreshes_do_not_keep_an_idle_session_alive(reader, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(server.time, 'monotonic', lambda: clock[0])
    async with TestClient(TestServer(_app(reader, admin_store(PASSWORD)))) as client:
        await login(client, PASSWORD)
        clock[0] += 20 * 60
        assert (await client.get('/api/snapshot')).status == 200  # A refresh, not activity
        clock[0] += 11 * 60
        assert (await client.get('/api/snapshot')).status == 401


@pytest.mark.asyncio
async def test_reported_activity_keeps_the_session(reader, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(server.time, 'monotonic', lambda: clock[0])
    async with TestClient(TestServer(_app(reader, admin_store(PASSWORD)))) as client:
        await login(client, PASSWORD)
        for _ in range(3):
            clock[0] += 25 * 60
            assert (await client.post('/api/session/activity')).status == 200
        assert (await client.get('/api/snapshot')).status == 200
        clock[0] += 8 * 3600  # The absolute lifetime still applies
        assert (await client.post('/api/session/activity')).status == 401


# --- Re-confirmation -----------------------------------------------------------

def _command(action, mode):
    return {'id': '00000000-0000-4000-8000-000000000001', 'action': action, 'mode': mode, 'revision': ''}


@pytest.mark.asyncio
@pytest.mark.parametrize('action,mode,needed', [
    ('start', 'live', True), ('emergency_exit', 'live', True), ('emergency_exit', 'shadow', True),
    ('start', 'shadow', False), ('pause', 'live', False),
])
async def test_live_start_and_emergency_exit_need_the_password_again(reader, tmp_path, action, mode, needed):
    app = _app(reader, admin_store(PASSWORD), journal=Journal(tmp_path / 'ops.db'))
    async with TestClient(TestServer(app)) as client:
        await login(client, PASSWORD)
        status = (await client.post('/api/commands', json=_command(action, mode))).status
        assert (status == 428) is needed


@pytest.mark.asyncio
async def test_a_confirmation_is_single_use_short_lived_and_needs_the_right_password(reader, tmp_path, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(server.time, 'monotonic', lambda: clock[0])
    journal = Journal(tmp_path / 'ops.db')
    async with TestClient(TestServer(_app(reader, admin_store(PASSWORD), journal=journal))) as client:
        await login(client, PASSWORD)
        assert (await client.post('/api/session/confirm', json={'password': 'not it at all'})).status == 403
        await confirm(client, PASSWORD)
        first = await client.post('/api/commands', json=_command('emergency_exit', 'live'))
        assert first.status != 428
        again = await client.post('/api/commands', json=_command('emergency_exit', 'live'))
        assert again.status == 428
        await confirm(client, PASSWORD)
        clock[0] += 61
        assert (await client.post('/api/commands', json=_command('emergency_exit', 'live'))).status == 428
    outcomes = [(row['action'], row['outcome']) for row in journal.activity()['items']]
    assert ('command.submit', 'confirmation_required') in outcomes


@pytest.mark.asyncio
async def test_testing_a_connection_needs_no_confirmation(reader):
    async with TestClient(TestServer(_app(reader, admin_store(PASSWORD)))) as client:
        await login(client, PASSWORD)
        assert (await client.post('/api/connections/pinnodds/test')).status != 428
        assert (await client.delete('/api/connections/pinnodds', json={'revision': ''})).status == 428


# --- Changing and resetting the password -----------------------------------------

@pytest.mark.asyncio
async def test_changing_the_password_signs_every_session_out(reader):
    store = admin_store(PASSWORD)
    async with TestClient(TestServer(_app(reader, store))) as client:
        await login(client, PASSWORD)
        change = lambda current, new: client.post('/api/account/password', json={  # noqa: E731
            'current_password': current, 'new_password': new})
        assert (await change('wrong password!', 'a brand new password')).status == 403
        weak = await change(PASSWORD, 'short')
        assert weak.status == 400 and 'at least 12' in await weak.text()
        assert (await change(PASSWORD, 'a brand new password')).status == 200
        assert (await client.get('/api/snapshot')).status == 401
        assert (await login(client, PASSWORD)).status == 401
        assert (await login(client, 'a brand new password')).status == 200
    assert store.load().verify('admin', 'a brand new password')


@pytest.mark.asyncio
async def test_a_reset_from_the_terminal_ends_sessions_without_a_restart(reader, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(server.time, 'monotonic', lambda: clock[0])
    store = admin_store(PASSWORD)
    async with TestClient(TestServer(_app(reader, store))) as client:
        await login(client, PASSWORD)
        store.save(Account.create('admin', 'reset from the terminal'))
        clock[0] += 6  # The account is re-read every few seconds
        assert (await client.get('/api/snapshot')).status == 401


# --- Commands --------------------------------------------------------------------

def _answers(*values):
    values = iter(values)
    return lambda prompt='': next(values)


def test_setup_creates_once_and_reset_replaces_the_password(monkeypatch):
    monkeypatch.setattr('dotenv.load_dotenv', lambda *a, **k: None)
    vault, lines = MemoryVault(), []
    run = lambda action, *typed, name='admin': admin.main(  # noqa: E731
        [action], vault=vault, ask=_answers(name), read=_answers(*typed), out=lines.append)
    assert run('status') == 0 and lines[-1] == 'No admin account'
    # Too short, then a mismatch, then accepted: nothing is saved until it is right.
    assert run('setup', 'short', PASSWORD, 'different', PASSWORD, PASSWORD) == 0
    assert 'at least 12' in lines[-3] and lines[-2] == 'Passwords do not match'
    assert AdminStore(vault).load().verify('admin', PASSWORD)
    assert run('setup', PASSWORD, PASSWORD) == 1  # Never silently replaced
    assert run('reset', 'new password here', 'new password here') == 0
    assert AdminStore(vault).load().verify('admin', 'new password here')
    assert run('status') == 0 and lines[-1] == 'Admin account: admin'
    assert all(PASSWORD not in line for line in lines)


def test_launcher_requires_a_terminal_to_create_the_first_account():
    with pytest.raises(SystemExit, match='admin setup'):
        admin.ensure_account(interactive=False, vault=MemoryVault())


def test_file_backed_account_for_headless_hosts(tmp_path):
    vault = FileCredentialStore(tmp_path / 'secrets')
    AdminStore(vault).save(Account.create('admin', PASSWORD))
    assert AdminStore(vault).load().verify('admin', PASSWORD)
    if os.name != 'nt':
        assert (vault.path(admin.SERVICE, admin.ENTRY).stat().st_mode & 0o777) == 0o600
