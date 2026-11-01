"""Admin username/password sign-in, idle sign-out, password re-confirmation,
password change and reset, and the setup commands for desktop and VPS."""
import json
import os
import asyncio
from types import SimpleNamespace

import pytest
from aiohttp import WSMsgType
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
        assert body['username'] == 'admin' and 'idle_timeout_seconds' not in body
        assert (await client.get('/api/snapshot')).status == 200


@pytest.mark.asyncio
async def test_without_an_account_sign_in_explains_setup(reader):
    store = AdminStore(MemoryVault())
    async with TestClient(TestServer(_app(reader, store))) as client:
        response = await login(client, PASSWORD)
        assert response.status == 503
        assert 'python -m src.dashboard.admin setup' in await response.text()


# --- Staying signed in ---------------------------------------------------------

@pytest.mark.asyncio
async def test_a_session_never_times_out(reader, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(server.time, 'monotonic', lambda: clock[0])
    async with TestClient(TestServer(_app(reader, admin_store(PASSWORD)))) as client:
        response = await login(client, PASSWORD)
        assert response.cookies['monitor_session']['max-age'] == str(400 * 24 * 3600)
        clock[0] += 30 * 24 * 3600  # A month untouched
        assert (await client.get('/api/snapshot')).status == 200
        assert (await client.post('/api/session/activity')).status == 404  # No idle tracking
        await client.delete('/api/session')
        assert (await client.get('/api/snapshot')).status == 401


@pytest.mark.asyncio
async def test_a_session_survives_a_dashboard_restart(reader, tmp_path):
    from src.dashboard.server import SESSION_KEY_HEADER
    from src.dashboard.sessions import SessionStore
    path, store = tmp_path / 'sessions.json', admin_store(PASSWORD)
    async with TestClient(TestServer(_app(reader, store, sessions=SessionStore(path)))) as client:
        response = await login(client, PASSWORD)
        cookie, key = response.cookies['monitor_session'].value, (await response.json())['key']
    # Only digests are stored: the file alone cannot sign anyone in.
    assert cookie not in path.read_text() and key not in path.read_text()
    headers = {'Cookie': f'monitor_session={cookie}', SESSION_KEY_HEADER: key}
    async with TestClient(TestServer(_app(reader, store, sessions=SessionStore(path)))) as restarted:
        assert (await restarted.get('/api/snapshot', headers=headers)).status == 200
        await restarted.delete('/api/session', headers=headers)
    async with TestClient(TestServer(_app(reader, store, sessions=SessionStore(path)))) as again:
        assert (await again.get('/api/snapshot', headers=headers)).status == 401


@pytest.mark.asyncio
async def test_a_passing_credential_store_error_keeps_the_admin_signed_in(reader, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(server.time, 'monotonic', lambda: clock[0])
    store = admin_store(PASSWORD)
    async with TestClient(TestServer(_app(reader, store))) as client:
        await login(client, PASSWORD)
        monkeypatch.setattr(store, 'load', lambda: (_ for _ in ()).throw(RuntimeError('keychain busy')))
        clock[0] += 6  # The account is re-read every few seconds
        assert (await client.get('/api/snapshot')).status == 200


def test_a_damaged_sessions_file_only_requires_signing_in_again(tmp_path):
    from src.dashboard.sessions import SessionStore
    path = tmp_path / 'sessions.json'
    path.write_text('not json')
    store = SessionStore(path)
    assert len(store) == 0
    cookie, key = store.create('fingerprint')
    assert SessionStore(path).valid(cookie, 'fingerprint') and SessionStore(path).key_matches(cookie, key)
    assert not SessionStore(path).valid(cookie, 'other-password')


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


@pytest.mark.asyncio
@pytest.mark.parametrize('change', ['reset', 'delete'])
async def test_terminal_account_change_closes_stream_without_an_http_request(reader, monkeypatch, change):
    clock = [1000.0]
    # Replace only this module's clock, not asyncio's scheduling clock.
    monkeypatch.setattr(server, 'time', SimpleNamespace(
        monotonic=lambda: clock[0], time=server.time.time))
    store = admin_store(PASSWORD)
    app = create_app(reader, store, control_url='http://127.0.0.1:1',
                     supervisor_url='http://127.0.0.1:1', interval=.05)
    async with TestClient(TestServer(app)) as client:
        await login(client, PASSWORD)
        async with client.ws_connect('/api/stream') as ws:
            assert (await ws.receive(timeout=5)).type == WSMsgType.TEXT
            if change == 'reset':
                store.save(Account.create('admin', 'reset from the terminal'))
            else:
                store.vault.values.clear()
            clock[0] += 6
            # No HTTP request is made after the account change.
            async with asyncio.timeout(5):
                while True:
                    message = await ws.receive()
                    if message.type != WSMsgType.TEXT:
                        break
            assert message.type == WSMsgType.CLOSE
            assert message.data == 1008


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
