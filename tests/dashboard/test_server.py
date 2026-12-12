"""Dashboard server: sign-in, sessions, hardening and history removal."""
import asyncio
import json
import os
import sqlite3
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from aiohttp import WSMsgType, WSServerHandshakeError
from aiohttp.test_utils import TestClient, TestServer

import src.dashboard.server as server
from src.dashboard import admin, sessions, operations
from src.dashboard.admin import Account, AdminStore, password_problem
from src.dashboard.credential_store import FileCredentialStore
from src.dashboard.operations import Journal, MAX_REMOVE_IDS
from src.dashboard.preferences import Preferences
from src.dashboard.queries import LedgerReader
from src.dashboard.server import create_app, SESSION_KEY_HEADER
from src.dashboard.sessions import SessionStore
from tests.dashboard_session import MemoryVault, admin_store, confirm, login
from tests.dashboard.queries_helpers import reader
import re
from aiohttp import web
from src.dashboard import hosting
from src.storage.ledger import TransactionalLedger


PASSWORD = 'correct horse battery'


def _app(reader, store, **kwargs):
    return create_app(reader, store, control_url='http://127.0.0.1:1', interval=60, **kwargs)


# --- Re-confirmation -----------------------------------------------------------

def _command(action, mode):
    target = {'instance': 'engine-1'} if action == 'emergency_exit' else {}
    return {'id': '00000000-0000-4000-8000-000000000001', 'action': action, 'mode': mode, 'revision': '', **target}


# --- Commands --------------------------------------------------------------------

def _answers(*values):
    values = iter(values)
    return lambda prompt='': next(values)


class TestDashboardAdminLogin:
    """Admin username/password sign-in, idle sign-out, password re-confirmation,
password change and reset, and the setup commands for desktop and VPS."""

    @pytest.fixture(autouse=True)
    def fast(self, monkeypatch):
        monkeypatch.setattr(server, 'FAILED_LOGIN_DELAY_SECONDS', 0)

    # --- The account -----------------------------------------------------------

    def test_only_a_salted_hash_is_stored_and_it_round_trips(self):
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
    def test_weak_or_malformed_stored_accounts_are_refused(self, change):
        data = {**json.loads(Account.create('admin', PASSWORD).to_json()), **change}
        with pytest.raises(ValueError):
            Account.from_json(json.dumps(data))

    def test_new_accounts_follow_the_rules(self):
        with pytest.raises(ValueError, match='at least 12'):
            admin.create_account('admin', 'short')
        with pytest.raises(ValueError, match='Username'):
            admin.create_account('two words', PASSWORD)

    # --- Sign-in -------------------------------------------------------------------

    @pytest.mark.asyncio
    async def test_sign_in_needs_both_username_and_password(self, reader):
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
    async def test_without_an_account_sign_in_explains_setup(self, reader):
        store = AdminStore(MemoryVault())
        async with TestClient(TestServer(_app(reader, store))) as client:
            response = await login(client, PASSWORD)
            assert response.status == 503
            assert 'python -m src.dashboard.admin setup' in await response.text()

    # --- Staying signed in ---------------------------------------------------------

    @pytest.mark.asyncio
    async def test_a_session_never_times_out(self, reader, monkeypatch):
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
    async def test_a_session_survives_a_dashboard_restart(self, reader, tmp_path):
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
    async def test_a_passing_credential_store_error_keeps_the_admin_signed_in(self, reader, monkeypatch):
        clock = [1000.0]
        monkeypatch.setattr(server.time, 'monotonic', lambda: clock[0])
        store = admin_store(PASSWORD)
        async with TestClient(TestServer(_app(reader, store))) as client:
            await login(client, PASSWORD)
            monkeypatch.setattr(store, 'load', lambda: (_ for _ in ()).throw(RuntimeError('keychain busy')))
            clock[0] += 6  # The account is re-read every few seconds
            assert (await client.get('/api/snapshot')).status == 200

    def test_a_damaged_sessions_file_only_requires_signing_in_again(self, tmp_path):
        from src.dashboard.sessions import SessionStore
        path = tmp_path / 'sessions.json'
        path.write_text('not json')
        store = SessionStore(path)
        assert len(store) == 0
        cookie, key = store.create('fingerprint')
        assert SessionStore(path).valid(cookie, 'fingerprint') and SessionStore(path).key_matches(cookie, key)
        assert not SessionStore(path).valid(cookie, 'other-password')

    @pytest.mark.asyncio
    @pytest.mark.parametrize('action,mode,needed', [
        ('start', 'live', True), ('emergency_exit', 'live', True), ('emergency_exit', 'shadow', True),
        ('start', 'shadow', False), ('pause', 'live', False),
    ])
    async def test_live_start_and_emergency_exit_need_the_password_again(self, reader, tmp_path, action, mode, needed):
        app = _app(reader, admin_store(PASSWORD), journal=Journal(tmp_path / 'ops.db'))
        async with TestClient(TestServer(app)) as client:
            await login(client, PASSWORD)
            status = (await client.post('/api/commands', json=_command(action, mode))).status
            assert (status == 428) is needed

    @pytest.mark.asyncio
    async def test_a_confirmation_is_single_use_short_lived_and_needs_the_right_password(self, reader, tmp_path, monkeypatch):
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
    async def test_testing_a_connection_needs_no_confirmation(self, reader):
        async with TestClient(TestServer(_app(reader, admin_store(PASSWORD)))) as client:
            await login(client, PASSWORD)
            assert (await client.post('/api/connections/pinnodds/test')).status != 428
            assert (await client.delete('/api/connections/pinnodds', json={'revision': ''})).status == 428

    # --- Changing and resetting the password -----------------------------------------

    @pytest.mark.asyncio
    async def test_changing_the_password_signs_every_session_out(self, reader):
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
    async def test_a_reset_from_the_terminal_ends_sessions_without_a_restart(self, reader, monkeypatch):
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
    async def test_terminal_account_change_closes_stream_without_an_http_request(self, reader, monkeypatch, change):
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

    def test_setup_creates_once_and_reset_replaces_the_password(self, monkeypatch):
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

    def test_launcher_requires_a_terminal_to_create_the_first_account(self):
        with pytest.raises(SystemExit, match='admin setup'):
            admin.ensure_account(interactive=False, vault=MemoryVault())

    def test_file_backed_account_for_headless_hosts(self, tmp_path):
        vault = FileCredentialStore(tmp_path / 'secrets')
        AdminStore(vault).save(Account.create('admin', PASSWORD))
        assert AdminStore(vault).load().verify('admin', PASSWORD)
        if os.name != 'nt':
            assert (vault.path(admin.SERVICE, admin.ENTRY).stat().st_mode & 0o777) == 0o600


TOKEN = "correct-dashboard-token"


def _app_dashboard_login_security(reader, **kwargs):
    return create_app(reader, admin_store(TOKEN), control_url="http://127.0.0.1:1", interval=60, **kwargs)


def _assert_security_headers(response):
    assert response.headers["Cache-Control"] == "no-store"
    assert response.headers["X-Content-Type-Options"] == "nosniff"
    assert "frame-ancestors 'none'" in response.headers["Content-Security-Policy"]


class TestDashboardLoginSecurity:
    """Dashboard login: no lockout by flooding, slow wrong-token answers, token strength,
security headers on errors, and audited client errors."""

    @pytest.mark.asyncio
    async def test_failed_login_flood_cannot_lock_out_the_correct_token(self, reader, monkeypatch):
        monkeypatch.setattr(server, "FAILED_LOGIN_DELAY_SECONDS", 0)
        async with TestClient(TestServer(_app_dashboard_login_security(reader))) as client:
            statuses = [
                (await client.post("/api/session", json={"token": f"guess-{i}"})).status
                for i in range(server.FAILED_LOGIN_LIMIT + 5)
            ]
            assert statuses[:server.FAILED_LOGIN_LIMIT] == [401] * server.FAILED_LOGIN_LIMIT
            assert set(statuses[server.FAILED_LOGIN_LIMIT:]) == {429}

            response = await login(client, TOKEN)
            assert response.status == 200
            assert (await client.get("/api/snapshot")).status == 200

    @pytest.mark.asyncio
    async def test_wrong_token_is_answered_slowly_and_right_one_is_not(self, reader, monkeypatch):
        monkeypatch.setattr(server, "FAILED_LOGIN_DELAY_SECONDS", 0.2)
        async with TestClient(TestServer(_app_dashboard_login_security(reader))) as client:
            started = time.monotonic()
            assert (await login(client, "wrong")).status == 401
            assert time.monotonic() - started >= 0.2
            started = time.monotonic()
            assert (await login(client, TOKEN)).status == 200
            assert time.monotonic() - started < 0.2

    @pytest.mark.asyncio
    async def test_error_responses_have_security_headers(self, reader):
        app = _app_dashboard_login_security(reader)

        async def boom(request):
            raise RuntimeError("unexpected")

        app.router.add_get("/boom", boom)
        async with TestClient(TestServer(app)) as client:
            unauthorized = await client.get("/api/snapshot")
            assert unauthorized.status == 401
            _assert_security_headers(unauthorized)

            forbidden = await client.post("/api/session", json={"token": TOKEN},
                                          headers={"Origin": "https://evil.example"})
            assert forbidden.status == 403
            _assert_security_headers(forbidden)

            missing = await client.get("/no-such-page")
            assert missing.status == 404
            _assert_security_headers(missing)

            crashed = await client.get("/boom")
            assert crashed.status == 500
            _assert_security_headers(crashed)
            assert "unexpected" not in await crashed.text()

            ok = await login(client, TOKEN)
            assert ok.status == 200
            _assert_security_headers(ok)

    @pytest.mark.asyncio
    async def test_raised_client_error_is_audited_as_rejected(self, reader, tmp_path):
        journal = Journal(tmp_path / "operator.db")
        async with TestClient(TestServer(_app_dashboard_login_security(reader, journal=journal))) as client:
            response = await client.post("/api/session", data="not json",
                                         headers={"Content-Type": "application/json"})
            assert response.status == 400
        outcomes = [row["outcome"] for row in journal.activity()["items"]
                    if row["action"] == "session.login"]
        assert outcomes == ["rejected", "requested"]  # Newest first


class TestDashboardSessionConcurrency:
    """A later logout must not be overwritten by an earlier concurrent login."""

    @pytest.mark.parametrize("revoke_all", [False, True])
    def test_revocation_survives_an_overlapping_login_and_restart(self, tmp_path, monkeypatch, revoke_all):
        path = tmp_path / "sessions.json"
        store = SessionStore(path)
        cookie, key = store.create("account")
        store.confirm(cookie, 100)
        prepared, release, revoking, revoked = (threading.Event() for _ in range(4))
        replace = sessions.os.replace
        login_thread = []

        def delayed_replace(source, target):
            if threading.get_ident() in login_thread:
                prepared.set()
                assert release.wait(5), "Login was not released"
            return replace(source, target)

        def login():
            login_thread.append(threading.get_ident())
            return store.create("account")

        def revoke():
            revoking.set()
            if revoke_all:
                store.clear()
            else:
                store.remove(cookie)
            revoked.set()

        monkeypatch.setattr(sessions.os, "replace", delayed_replace)
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(login)
            try:
                assert prepared.wait(5)
                second = pool.submit(revoke)
                assert revoking.wait(5)
                # Without serialization, revocation completes while the older
                # login snapshot is waiting to overwrite it.
                revoked.wait(.2)
            finally:
                release.set()
            new_cookie, new_key = first.result(timeout=5)
            second.result(timeout=5)

        restored = SessionStore(path)
        for current in (store, restored):
            assert not current.valid(cookie, "account")
            assert not current.key_matches(cookie, key)
            assert current.valid(new_cookie, "account") is (not revoke_all)
            assert current.key_matches(new_cookie, new_key) is (not revoke_all)
        assert not store.take_confirmation(cookie, 0)


TOKEN_dashboard_hardening = 'Correct-Dashboard-Token-42'


def _app_dashboard_hardening(reader, **kwargs):
    return create_app(reader, admin_store(TOKEN_dashboard_hardening), control_url='http://127.0.0.1:1', **kwargs)


class TestDashboardHardening:
    """Dashboard hardening: session keys, token strength, idle polling, lenient
settings, audit retention and supervisor output."""

    # --- Session key: the cookie alone is not enough ----------------------------

    @pytest.mark.asyncio
    async def test_cookie_without_session_key_is_rejected(self, reader):
        async with TestClient(TestServer(_app_dashboard_hardening(reader, interval=60))) as client:
            response = await client.post('/api/session', json={'username': 'admin', 'password': TOKEN_dashboard_hardening})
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
    def test_password_rules(self, password, problem):
        result = password_problem('admin', password)
        assert (result is None) if problem is None else (problem in result)

    def test_password_equal_to_username_is_refused(self):
        assert 'too easy' in password_problem('operator-desk', 'Operator-Desk')

    def test_dashboard_serves_without_an_admin_account_and_explains_setup(self, monkeypatch, capsys):
        monkeypatch.setattr('sys.argv', ['dashboard'])
        monkeypatch.setattr('src.dashboard.admin.AdminStore.load', lambda self: None)
        run = Mock()
        monkeypatch.setattr(server.web, 'run_app', run)
        server.main()
        run.assert_called_once()
        assert 'python -m src.dashboard.admin setup' in capsys.readouterr().out

    # --- Ledger and engine are polled only while someone watches ----------------

    @pytest.mark.asyncio
    async def test_ledger_is_polled_only_while_watched(self, reader):
        calls = []
        original = reader.snapshot
        reader.snapshot = lambda: calls.append(1) or original()
        async with TestClient(TestServer(_app_dashboard_hardening(reader, interval=.05))) as client:
            await login(client, TOKEN_dashboard_hardening)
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

    def test_pending_exit_is_read_in_one_query(self, reader):
        with sqlite3.connect(reader.path) as db:
            db.execute("INSERT INTO capital_reservations VALUES('exit-1','TEST-BASKETBALL','yes','sell',2,60,1.2,'{}','2026-01-01')")
        positions = LedgerReader(reader.path).snapshot()['positions']
        assert [p['pending_exit'] for p in positions] == [True]

    # --- Invalid settings can be seen and fixed, but never used ------------------

    def test_invalid_saved_value_is_shown_and_must_be_resolved(self, tmp_path, monkeypatch):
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
    async def test_settings_page_loads_with_invalid_saved_value(self, tmp_path, reader):
        store = Preferences(tmp_path / 'settings.json')
        store.write({'revision': '', 'credentials': {}, 'values': {'MAX_DAILY_LOSS': -5}})
        async with TestClient(TestServer(_app_dashboard_hardening(reader, interval=60, preferences=store))) as client:
            await login(client, TOKEN_dashboard_hardening)
            response = await client.get('/api/settings')
            assert response.status == 200
            assert (await response.json())['invalid_overrides'] == ['MAX_DAILY_LOSS']

    # --- Audit history is bounded ------------------------------------------------

    def test_audit_history_is_pruned_by_age_and_size(self, tmp_path, monkeypatch):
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

    def test_launcher_keeps_supervisor_output(self, tmp_path, monkeypatch):
        import src.dashboard.launcher as launcher
        import subprocess
        monkeypatch.setattr(launcher, 'ROOT', tmp_path)
        monkeypatch.setattr(launcher, 'load_dotenv', lambda path: None)
        monkeypatch.setattr(launcher, 'locked', lambda path: False)
        monkeypatch.setenv('CONTROL_PLANE_TOKEN', 'control-token-for-test')
        from src.dashboard.admin import Account
        monkeypatch.setattr('src.dashboard.admin.ensure_account', lambda: Account.create('admin', TOKEN_dashboard_hardening))
        popen = Mock()
        monkeypatch.setattr(launcher.subprocess, 'Popen', popen)
        monkeypatch.setattr('src.dashboard.server.main', lambda: None)
        opened = []
        monkeypatch.setattr(launcher, 'open_when_ready', lambda: opened.append(True))
        monkeypatch.delenv('DASHBOARD_OPEN_BROWSER', raising=False)
        (tmp_path / 'data').mkdir()
        (tmp_path / 'data' / 'supervisor.log').write_text('last run')
        launcher.main()
        for thread in __import__('threading').enumerate():
            if thread.name == 'open-dashboard':
                thread.join(5)
        assert opened == [True]  # the sign-in page opens by default
        kwargs = popen.call_args.kwargs
        assert kwargs['stderr'] == subprocess.STDOUT
        assert kwargs['stdout'].name == str(tmp_path / 'data' / 'supervisor.log')
        assert kwargs['stdout'].closed  # Only the child keeps a handle.
        assert (tmp_path / 'data' / 'supervisor.previous.log').read_text() == 'last run'


def _ids(reader, journal, table, **kwargs):
    page = reader.page(table, hidden_uri=journal.attach_uri, **kwargs)
    return [item['id'] for item in page['items']], page


def _ledger_rows(reader):
    with sqlite3.connect(reader.path) as db:
        return (db.execute('SELECT count(*) FROM orders').fetchone()[0],
                db.execute('SELECT count(*) FROM fills').fetchone()[0])


# --- API -------------------------------------------------------------------------

def _app_dashboard_hidden_records(reader, journal):
    return create_app(reader, admin_store(PASSWORD), journal=journal, control_url='http://127.0.0.1:1', interval=60)


class TestDashboardHiddenRecords:
    """Verify reversible order hiding and permanent trade removal."""

    @pytest.fixture
    def journal(self, tmp_path):
        return Journal(tmp_path / 'ops.db')

    @pytest.fixture(autouse=True)
    def fast(self, monkeypatch):
        monkeypatch.setattr(server, 'FAILED_LOGIN_DELAY_SECONDS', 0)

    def test_hidden_records_leave_the_list_but_not_the_ledger(self, reader, journal):
        before = _ledger_rows(reader)
        assert journal.hide_records('orders', ['order-1', 'order-1']) == 1
        ids, page = _ids(reader, journal, 'orders')
        assert 'order-1' not in ids and page['total'] == 2 and page['hidden_total'] == 1
        # Show hidden: every record, with the hidden one flagged.
        ids, page = _ids(reader, journal, 'orders', show_hidden=True)
        assert len(ids) == 3 and {i['id'] for i in page['items'] if i['hidden']} == {'order-1'}
        assert _ledger_rows(reader) == before
        assert journal.restore_records('orders', ['order-1']) == 1
        assert _ids(reader, journal, 'orders')[1]['total'] == 3

    def test_trade_history_ignores_old_hidden_flags(self, reader, journal):
        journal.hide_records('trades', reader.record_ids('trades'))
        ids, page = _ids(reader, journal, 'trades')
        assert set(ids) == {'fill-0', 'fill-1'} and not page.get('hidden_total')

    @pytest.mark.asyncio
    async def test_trade_removal_deletes_older_fill_but_retains_execution_receipt(self, reader, journal):
        before = reader.snapshot()
        assert before['pnl_scopes']['replay']['exit_count'] == 2
        route = '/api/records/trades/delete'
        selection = {'ids': ['fill-0'], 'ledger': 'live'}
        async with TestClient(TestServer(_app_dashboard_hidden_records(reader, journal))) as client:
            await login(client, PASSWORD)
            assert (await client.post(route, json=selection)).status == 428
            await confirm(client, PASSWORD)
            assert (await client.post(route, json={**selection, 'ledger': 'shadow'})).status == 409
            await confirm(client, PASSWORD)
            response = await client.post(route, json=selection)
            assert response.status == 200, await response.text()
            assert await response.json() == {'deleted': 1}
            await confirm(client, PASSWORD)
            assert (await (await client.post(route, json=selection)).json()) == {'deleted': 0}
            page = await (await client.get('/api/trades?hidden=show')).json()
            assert [row['id'] for row in page['items']] == ['fill-1']
        with closing(sqlite3.connect(reader.path)) as db:
            for table in ('fills', 'trade_records'):
                assert db.execute(f'SELECT exchange_fill_id FROM {table}').fetchall() == [('fill-1',)]
            assert db.execute('SELECT exchange_fill_id FROM removed_exit_fills').fetchall() == [('fill-0',)]
        after = reader.snapshot()
        assert after['pnl_scopes']['replay']['exit_count'] == 1
        assert after['daily_pnl'] == before['daily_pnl']
        ledger = TransactionalLedger('sqlite+aiosqlite:///' + reader.path.as_posix())
        try:
            assert await ledger.processed_fill_ids() == {'fill-0', 'fill-1'}
            assert await ledger.load_fill_repair_state({'fill-0': (None, None)}) == ({'fill-0'}, [])
            activity = await ledger.recent_fill_activity(datetime.now(timezone.utc) - timedelta(minutes=10))
            assert {fill['fill_id'] for fill in activity} == {'fill-0', 'fill-1'}
        finally:
            await ledger.close()

    @pytest.mark.asyncio
    async def test_filtered_pdf_is_generated_before_deletion_and_failure_keeps_rows(self, reader, journal, monkeypatch):
        with closing(sqlite3.connect(reader.path)) as db, db:
            db.execute("UPDATE fills SET ticker = 'TEST-HOCKEY' WHERE exchange_fill_id = 'fill-1'")
        from src.dashboard import release
        render_pdf = release.trade_pdf
        generator = Mock(side_effect=OSError('PDF generation failed'))
        monkeypatch.setattr(release, 'trade_pdf', generator)
        route = '/api/records/trades/delete'
        selection = {'all': True, 'ledger': 'live', 'search': 'basket', 'mode': 'replay', 'pdf': True}
        async with TestClient(TestServer(_app_dashboard_hidden_records(reader, journal))) as client:
            await login(client, PASSWORD)
            await confirm(client, PASSWORD)
            assert (await client.post(route, json={**selection, 'pdf': 'true'})).status == 400
            await confirm(client, PASSWORD)
            assert (await client.post(route, json=selection)).status == 503
            assert set(_ids(reader, journal, 'trades')[0]) == {'fill-0', 'fill-1'}

            def generate(trades, ledger):
                assert ledger == 'live'
                assert [row['id'] for row in trades] == ['fill-0']
                assert 'fill-0' in _ids(reader, journal, 'trades')[0]
                return render_pdf(trades, ledger)

            generator.side_effect = generate
            await confirm(client, PASSWORD)
            response = await client.post(route, json=selection)
            assert response.status == 200, await response.text()
            assert response.content_type == 'application/pdf'
            assert response.headers['Content-Disposition'] == 'attachment; filename="latencyscalp-removed-trades.pdf"'
            assert response.headers['X-Deleted-Count'] == '1'
            assert (await response.read()).startswith(b'%PDF-')
            assert _ids(reader, journal, 'trades')[0] == ['fill-1']
            await confirm(client, PASSWORD)
            assert (await (await client.post(route, json=selection)).json()) == {'deleted': 0}

    def test_record_ids_cover_orders_and_exit_fills(self, reader):
        assert sorted(reader.record_ids('orders')) == ['order-0', 'order-1', 'order-2']
        assert sorted(reader.record_ids('trades')) == ['fill-0', 'fill-1']
        with pytest.raises(ValueError):
            reader.record_ids('fills')

    @pytest.mark.parametrize('kind,ids', [('fills', ['a']), ('orders', []), ('orders', [1]), ('orders', 'all'),
                                          ('orders', ['x' * 256])])
    def test_record_selection_is_validated(self, journal, kind, ids):
        with pytest.raises(ValueError):
            journal.hide_records(kind, ids)

    def test_the_ledger_connection_stays_read_only(self, reader, journal):
        with pytest.raises(sqlite3.OperationalError):
            with __import__('contextlib').closing(reader.connect()) as db:
                db.execute('ATTACH DATABASE ? AS ops', (journal.attach_uri,))
                db.execute("INSERT INTO ops.hidden_records VALUES('orders','x','now')")

    @pytest.mark.asyncio
    async def test_remove_selected_and_all_then_restore(self, reader, journal):
        before = _ledger_rows(reader)
        async with TestClient(TestServer(_app_dashboard_hidden_records(reader, journal))) as client:
            assert (await client.post('/api/records/orders/hide', json={'ids': ['order-0']})).status == 401
            await login(client, PASSWORD)
            # Reversible and money-neutral, so no password re-entry.
            response = await client.post('/api/records/orders/hide', json={'ids': ['order-0']})
            assert response.status == 200 and await response.json() == {'hidden': 1}
            page = await (await client.get('/api/orders')).json()
            assert page['total'] == 2 and page['hidden_total'] == 1
            assert (await (await client.post('/api/records/orders/hide', json={'all': True})).json()) == {'hidden': 2}
            assert (await (await client.get('/api/orders')).json())['items'] == []
            shown = await (await client.get('/api/orders?hidden=show')).json()
            assert len(shown['items']) == 3 and all(item['hidden'] for item in shown['items'])
            assert (await (await client.post('/api/records/orders/restore', json={'all': True})).json()) == {'restored': 3}
            assert (await (await client.get('/api/orders')).json())['total'] == 3
            assert (await client.post('/api/records/orders/hide', json={})).status == 400
            assert (await client.post('/api/records/fills/hide', json={'all': True})).status == 404
        assert _ledger_rows(reader) == before
        actions = {(row['action'], row['outcome']) for row in journal.activity()['items']}
        assert {('records.orders.hide', 'accepted'), ('records.orders.restore', 'accepted')} <= actions

    @pytest.mark.asyncio
    async def test_bulk_history_changes_are_filtered_across_pages(self, reader, journal):
        from contextlib import closing
        with closing(sqlite3.connect(reader.path)) as db, db:
            db.execute("UPDATE orders SET details=json_set(details,'$.operating_mode','live') WHERE client_order_id='order-1'")
            db.execute("UPDATE orders SET ticker='TEST-HOCKEY' WHERE client_order_id='order-2'")
            db.execute("INSERT INTO orders SELECT 'order-3', NULL, ticker, side, action, price_cents, quantity, "
                       "filled_quantity, fees, status, details, updated_at FROM orders WHERE client_order_id='order-0'")
        journal.hide_records('orders', ['order-1'])
        async with TestClient(TestServer(_app_dashboard_hidden_records(reader, journal))) as client:
            await login(client, PASSWORD)
            filtered = await (await client.get('/api/orders?search=basket&mode=replay&limit=1')).json()
            assert filtered['total'] == 2 and filtered['hidden_total'] == 0
            selection = {'all': True, 'search': 'basket', 'mode': 'replay', 'ledger': filtered['ledger']}
            assert (await client.post('/api/records/orders/hide', json={**selection, 'ledger': 'shadow'})).status == 409
            assert (await (await client.post('/api/records/orders/hide', json=selection)).json()) == {'hidden': 2}
            visible = await (await client.get('/api/orders')).json()
            assert [row['id'] for row in visible['items']] == ['order-2']
            assert (await (await client.post('/api/records/orders/restore', json=selection)).json()) == {'restored': 2}
            visible = await (await client.get('/api/orders')).json()
            assert {row['id'] for row in visible['items']} == {'order-0', 'order-2', 'order-3'}


def _command_dashboard_history_removal(journal, action='pause', state=None):
    command_id = str(uuid.uuid4())
    journal.submit({'id': command_id, 'action': action, 'mode': 'shadow', 'revision': ''}, 'session:test')
    if state:
        journal.update(command_id, state, 'done')
    return command_id


def _app_dashboard_history_removal(reader, journal):
    return create_app(reader, admin_store(PASSWORD), journal=journal, control_url='http://127.0.0.1:1', interval=60)


# --- Incidents -----------------------------------------------------------------

def _observe(journal, *rows):
    journal.observe_incidents([{'venue': venue, 'code': code, 'state': state, 'effect': 'Entries blocked'}
                               for venue, code, state in rows])


def _age(journal, venue, code, seconds):
    """Make an effect look last observed ``seconds`` ago."""
    from contextlib import closing
    from datetime import datetime, timedelta, timezone
    stamp = (datetime.now(timezone.utc) - timedelta(seconds=seconds)).isoformat()
    with closing(journal.connect()) as db:
        db.execute('UPDATE incident_state SET observed_at=? WHERE venue=? AND code=?', (stamp, venue, code))
        db.commit()


class TestDashboardHistoryRemoval:
    """Removing command and audit history from Operations."""

    # --- Journal -----------------------------------------------------------------

    def test_finished_commands_are_removed_and_active_ones_kept(self, tmp_path):
        journal = Journal(tmp_path / 'ops.db')
        done = _command_dashboard_history_removal(journal, 'start', 'completed')
        failed = _command_dashboard_history_removal(journal, 'start', 'failed')
        queued = _command_dashboard_history_removal(journal)
        assert journal.remove_commands([done, queued]) == (1, 1)
        assert {c['id'] for c in journal.commands()} == {failed, queued}
        assert journal.remove_commands() == (1, 1)
        assert [c['id'] for c in journal.commands()] == [queued]

    def test_a_removed_command_id_cannot_run_again(self, tmp_path):
        journal = Journal(tmp_path / 'ops.db')
        done = _command_dashboard_history_removal(journal, 'start', 'completed')
        journal.remove_commands([done])
        with pytest.raises(ValueError, match='removed command'):
            journal.submit({'id': done, 'action': 'start', 'mode': 'shadow', 'revision': ''}, 'session:test')
        # Still refused after a restart: the tombstone is durable.
        with pytest.raises(ValueError, match='removed command'):
            Journal(tmp_path / 'ops.db').submit({'id': done, 'action': 'start', 'mode': 'shadow', 'revision': ''}, 'x')

    def test_audit_rows_are_removed_by_id_or_all(self, tmp_path):
        journal = Journal(tmp_path / 'ops.db')
        for i in range(5):
            journal.audit('session:test', f'event-{i}', 'accepted')
        ids = [row['id'] for row in journal.activity()['items']]
        assert journal.remove_audit(ids[:2]) == 2
        assert journal.activity()['total'] == 3
        assert journal.remove_audit([999999]) == 0
        assert journal.remove_audit() == 3
        assert journal.activity()['total'] == 0

    @pytest.mark.parametrize('ids', [[], ['x'] * (MAX_REMOVE_IDS + 1), [1], ['a' * 65], 'abc'])
    def test_command_selection_is_validated(self, tmp_path, ids):
        with pytest.raises(ValueError):
            Journal(tmp_path / 'ops.db').remove_commands(ids)

    @pytest.mark.parametrize('ids', [[], ['1'], [True], [1.0]])
    def test_audit_selection_is_validated(self, tmp_path, ids):
        with pytest.raises(ValueError):
            Journal(tmp_path / 'ops.db').remove_audit(ids)

    # --- API ---------------------------------------------------------------------

    @pytest.fixture
    def journal(self, tmp_path):
        return Journal(tmp_path / 'ops.db')

    @pytest.fixture(autouse=True)
    def fast(self, monkeypatch):
        monkeypatch.setattr(server, 'FAILED_LOGIN_DELAY_SECONDS', 0)

    @pytest.mark.asyncio
    async def test_removing_history_needs_a_session_and_the_password_again(self, reader, journal):
        done = _command_dashboard_history_removal(journal, 'start', 'completed')
        async with TestClient(TestServer(_app_dashboard_history_removal(reader, journal))) as client:
            assert (await client.post('/api/history/commands/remove', json={'all': True})).status == 401
            await login(client, PASSWORD)
            assert (await client.post('/api/history/commands/remove', json={'all': True})).status == 428
            assert [c['id'] for c in journal.commands()] == [done]
            await confirm(client, PASSWORD)
            response = await client.post('/api/history/commands/remove', json={'ids': [done]})
            assert response.status == 200 and await response.json() == {'removed': 1, 'kept': 0}
            assert journal.commands() == []

    @pytest.mark.asyncio
    async def test_remove_all_audit_leaves_a_record_of_the_removal(self, reader, journal):
        for i in range(3):
            journal.audit('session:test', f'event-{i}', 'accepted')
        async with TestClient(TestServer(_app_dashboard_history_removal(reader, journal))) as client:
            await login(client, PASSWORD)
            await confirm(client, PASSWORD)
            response = await client.post('/api/history/audit/remove', json={'all': True})
            assert response.status == 200 and (await response.json())['removed'] >= 3
        rows = [(row['action'], row['outcome']) for row in journal.activity()['items']]
        assert rows == [('history.audit.remove', 'accepted')]

    @pytest.mark.asyncio
    async def test_queued_commands_survive_remove_all(self, reader, journal):
        queued = _command_dashboard_history_removal(journal)
        async with TestClient(TestServer(_app_dashboard_history_removal(reader, journal))) as client:
            await login(client, PASSWORD)
            await confirm(client, PASSWORD)
            response = await client.post('/api/history/commands/remove', json={'all': True})
            assert await response.json() == {'removed': 0, 'kept': 1}
        assert [c['id'] for c in journal.commands()] == [queued]

    @pytest.mark.asyncio
    @pytest.mark.parametrize('body', [{}, {'all': False}, {'ids': [1], 'all': True}, {'ids': 'all'}, ['all']])
    async def test_malformed_removal_requests_change_nothing(self, reader, journal, body):
        done = _command_dashboard_history_removal(journal, 'start', 'completed')
        async with TestClient(TestServer(_app_dashboard_history_removal(reader, journal))) as client:
            await login(client, PASSWORD)
            await confirm(client, PASSWORD)
            assert (await client.post('/api/history/commands/remove', json=body)).status == 400
        assert [c['id'] for c in journal.commands()] == [done]

    def test_only_stale_current_effects_are_removed(self, tmp_path):
        journal = Journal(tmp_path / 'ops.db')
        _observe(journal, ('kalshi', 'feed_stale', 'blocked'), ('kalshi', 'book_stale', 'blocked'),
                 ('engine', 'connection', 'blocked'))
        _age(journal, 'kalshi', 'feed_stale', 60)
        _age(journal, 'kalshi', 'book_stale', 60)
        # Selected: the stale one goes, the ongoing one (observed just now) stays.
        assert journal.remove_incident_state([['kalshi', 'feed_stale'], ['kalshi', 'feed_stale'],
                                              ['engine', 'connection']]) == (1, 1)
        # Remove all: every stale effect goes, ongoing ones stay.
        assert journal.remove_incident_state() == (1, 1)
        assert [r['code'] for r in journal.incidents()['current']] == ['connection']

    def test_an_effect_becomes_removable_once_it_stops_being_observed(self, tmp_path):
        from datetime import datetime, timedelta, timezone
        journal = Journal(tmp_path / 'ops.db')
        _observe(journal, ('engine', 'connection', 'blocked'))
        assert journal.remove_incident_state() == (0, 1)
        later = lambda: datetime.now(timezone.utc) + timedelta(seconds=16)  # noqa: E731
        assert journal.remove_incident_state(clock=later) == (1, 0)
        assert journal.incidents()['current'] == []

    def test_recorded_transitions_are_removed_by_id_or_all(self, tmp_path):
        journal = Journal(tmp_path / 'ops.db')
        _observe(journal, ('kalshi', 'feed_stale', 'blocked'))
        _observe(journal, ('kalshi', 'feed_stale', 'healthy'))
        _observe(journal, ('kalshi', 'feed_stale', 'blocked'))
        ids = [row['id'] for row in journal.incidents()['events']]
        assert journal.remove_incident_events(ids[:1]) == 1
        assert journal.incidents()['retained_events'] == 2
        assert journal.remove_incident_events() == 2
        assert journal.incidents()['events'] == []
        assert len(journal.incidents()['current']) == 1  # Current effects are separate

    @pytest.mark.parametrize('keys', [[], [['kalshi']], [['kalshi', 1]], ['kalshi:feed'], [['', 'code']]])
    def test_effect_selection_is_validated(self, tmp_path, keys):
        with pytest.raises(ValueError):
            Journal(tmp_path / 'ops.db').remove_incident_state(keys)

    @pytest.mark.asyncio
    async def test_incident_removal_needs_the_password_and_is_audited(self, reader, journal):
        _observe(journal, ('kalshi', 'feed_stale', 'blocked'), ('kalshi', 'book_stale', 'blocked'))
        _age(journal, 'kalshi', 'feed_stale', 60)
        async with TestClient(TestServer(_app_dashboard_history_removal(reader, journal))) as client:
            await login(client, PASSWORD)
            assert (await client.post('/api/history/incident-effects/remove', json={'all': True})).status == 428
            assert {r['code'] for r in journal.incidents()['current']} >= {'feed_stale', 'book_stale'}
            await confirm(client, PASSWORD)
            response = await client.post('/api/history/incident-effects/remove',
                                         json={'ids': [['kalshi', 'feed_stale'], ['kalshi', 'book_stale']]})
            assert await response.json() == {'removed': 1, 'kept': 1}  # book_stale is still ongoing
            assert any(r['code'] == 'book_stale' for r in journal.incidents()['current'])
            assert not any(r['code'] == 'feed_stale' for r in journal.incidents()['current'])
            await confirm(client, PASSWORD)
            response = await client.post('/api/history/incidents/remove', json={'all': True})
            # The live monitor also records engine observations, so count at least ours.
            assert (await response.json())['removed'] >= 1
        assert not any(r['code'] == 'feed_stale' for r in journal.incidents()['events'])
        actions = {(row['action'], row['outcome']) for row in journal.activity()['items']}
        assert ('history.incident-effects.remove', 'accepted') in actions
        assert ('history.incidents.remove', 'accepted') in actions


# --- Snapshot health row, match review, alerts and hosted first-run setup ------


@pytest.mark.asyncio
async def test_health_rows_and_paper_balance_are_shape_checked(reader):
    good = {'key': 'kalshi', 'label': 'Kalshi order books', 'status': 'warn', 'rate': {'value': 12.5, 'unit': 'updates/min'},
            'errors': {'value': 2, 'label': 'sequence gaps (1 min)'}, 'latency': {'value_ms': 3.0, 'label': 'p95'},
            'note': 'x' * 500, 'secret': 'dropped'}
    pinnodds = {'key': 'pinnodds', 'status': 'ok', 'activity': {
        'counts': [{'label': 'Raw odds items', 'value': 0, 'secret': 'dropped'}, 'bad'],
        'stream_age_ms': 1200, 'odds_age_ms': True, 'secret': 'dropped',
    }}
    status = {'operating_mode': 'shadow', 'paper_account': {'starting_balance': 1000},
              'health_row': [good, {'status': 'exploded'}, 'nonsense', {**good, 'rate': {'value': True}}, pinnodds]}
    engine = web.Application()
    engine.router.add_get('/status', lambda request: web.json_response(status))
    async with TestServer(engine) as control:
        app = create_app(reader, admin_store('test-token'), control_url=str(control.make_url('')).rstrip('/'))
        async with TestClient(TestServer(app)) as client:
            await login(client, 'test-token')
            data = await (await client.get('/api/snapshot')).json()
    rows = data['health_row']
    assert len(rows) == 3 and 'secret' not in rows[0] and len(rows[0]['note']) == 200
    assert rows[0]['rate'] == {'value': 12.5, 'unit': 'updates/min'} and rows[1]['rate']['value'] is None
    assert rows[2]['activity'] == {'counts': [{'label': 'Raw odds items', 'value': 0}],
                                    'stream_age_ms': 1200, 'odds_age_ms': None}
    assert data['paper_account'] == {'starting_balance': 1000}


async def _engine(status):
    app = web.Application()
    app.router.add_get('/status', lambda request: web.json_response(status))
    return TestServer(app)


@pytest.mark.asyncio
async def test_match_review_lists_rejections_and_alias_changes_need_the_password(reader, tmp_path, monkeypatch):
    alias_file = tmp_path / 'aliases.json'
    monkeypatch.setenv('ESPORTS_TEAM_ALIASES_FILE', str(alias_file))
    rejection = {'event_id': '7', 'sport': 'esports_cs2', 'home': 'NAVI', 'away': 'ALKA', 'starts_utc': None,
                 'game_date_et': '2026-11-21', 'reason': 'no_match', 'candidates': []}
    async with await _engine({'match_review': {'rejections': [rejection], 'alias_file': str(alias_file)}}) as engine:
        app = create_app(reader, admin_store(PASSWORD), control_url=str(engine.make_url('')).rstrip('/'),
                         control_token='token', preferences=Preferences(tmp_path / 'p.json', vault=MemoryVault()))
        async with TestClient(TestServer(app)) as client:
            await login(client, PASSWORD)
            review = await (await client.get('/api/match-review')).json()
            assert review['rejections'] == [rejection] and review['groups'] == [] and review['engine_online']
            body = {'names': ['NAVI', 'Natus Vincere']}
            assert (await client.post('/api/esports-aliases', json=body)).status == 428
            assert not alias_file.exists()
            await confirm(client, PASSWORD)
            response = await client.post('/api/esports-aliases', json=body)
            assert response.status == 200 and (await response.json())['groups'] == [['NAVI', 'Natus Vincere']]
            await confirm(client, PASSWORD)
            bad = await client.post('/api/esports-aliases', json={'names': ['G2', 'G2 Esports']})
            assert bad.status == 400 and 'already match' in await bad.text()
            await confirm(client, PASSWORD)
            assert (await client.delete('/api/esports-aliases', json={'group': ['NAVI', 'Natus Vincere']})).status == 200
            assert json.loads(alias_file.read_text())['teams'] == []


@pytest.mark.asyncio
async def test_alerts_api_reports_rules_channels_and_active_alerts(reader, tmp_path, monkeypatch):
    monkeypatch.delenv('ALERT_WEBHOOK_URL', raising=False)
    store = Preferences(tmp_path / 'p.json', vault=MemoryVault())
    store.save_credential('telegram', {'TELEGRAM_BOT_TOKEN': 'b', 'TELEGRAM_CHAT_ID': '1'}, store.revision())
    async with await _engine({'alerts': [{'code': 'disk_space_exhaustion'}, {'code': 'brand_new_problem'}]}) as engine:
        app = create_app(reader, admin_store(PASSWORD), control_url=str(engine.make_url('')).rstrip('/'),
                         control_token='token', preferences=store, root=tmp_path)
        async with TestClient(TestServer(app)) as client:
            await login(client, PASSWORD)
            data = await (await client.get('/api/alerts')).json()
            items = {a['code']: a for a in data['alerts']}
            assert data['channels'] == {'webhook': False, 'telegram': True, 'ntfy': False}
            assert items['disk_space_exhaustion']['active'] and items['disk_space_exhaustion']['severity'] == 'urgent'
            assert items['brand_new_problem']['active'] and not items['brand_new_problem']['known']
            assert data['alerts'][0]['severity'] == 'urgent'  # most severe first
            rules = {'pipeline_latency': {'deliver': True, 'delay_seconds': 300}}
            assert (await client.put('/api/alerts/rules', json={'rules': rules})).status == 428
            await confirm(client, PASSWORD)
            assert (await client.put('/api/alerts/rules', json={'rules': rules})).status == 200
            items = {a['code']: a for a in (await (await client.get('/api/alerts')).json())['alerts']}
            assert items['pipeline_latency']['delay_seconds'] == 300
            await confirm(client, PASSWORD)
            assert (await client.put('/api/alerts/rules', json={'rules': {'x': {'deliver': 'no'}}})).status == 400


HOSTED_HOST = '203-0-113-7.sslip.io'


HOSTED_PASSWORD = 'a long hosted password'


class EmptyAdminStore:
    """An in-memory admin store that starts without an account."""

    def __init__(self):
        from src.dashboard.admin import AdminStore
        self.inner = AdminStore(MemoryVault())

    def load(self):
        return self.inner.load()

    def save(self, account):
        self.inner.save(account)


@pytest.fixture
def hosted_env(monkeypatch, tmp_path):
    monkeypatch.setenv('DASHBOARD_HOSTED', '1')
    monkeypatch.setenv('DASHBOARD_ALLOWED_HOSTS', HOSTED_HOST)
    monkeypatch.delenv('DASHBOARD_SETUP_CODE', raising=False)
    return tmp_path


def _hosted_app(reader, root, store=None):
    return create_app(reader, store or EmptyAdminStore(), root=root)


async def _setup(client, code, username='owner', password=HOSTED_PASSWORD, **headers):
    return await client.post('/api/session/setup', json={'code': code, 'username': username, 'password': password},
                             headers={'Host': HOSTED_HOST, 'X-Forwarded-Proto': 'https', 'Origin': f'https://{HOSTED_HOST}', **headers})


@pytest.mark.asyncio
async def test_the_first_admin_is_created_once_with_the_setup_code(reader, hosted_env):
    code = hosting.ensure_setup_code(hosted_env)
    async with TestClient(TestServer(_hosted_app(reader, hosted_env))) as client:
        status = await client.get('/api/session/setup', headers={'Host': HOSTED_HOST})
        assert (await status.json()) == {'setup_required': True}
        assert (await _setup(client, 'WRON-GCOD-EWRO-NGCO')).status == 403
        weak = await _setup(client, code, password='short')
        assert weak.status == 400 and 'at least 12' in await weak.text()
        created = await _setup(client, code)
        assert created.status == 200
        body = await created.json()
        assert body['authenticated'] and body['username'] == 'owner'
        cookie = created.headers['Set-Cookie']
        assert 'Secure' in cookie and 'HttpOnly' in cookie and 'SameSite=Strict' in cookie
        # The session works through the proxy, and the code is gone for good.
        # A Secure cookie is not sent back over this plain-HTTP test client; the browser sends it over HTTPS.
        session = re.search(r'monitor_session=([^;]+)', cookie).group(1)
        snapshot = await client.get('/api/snapshot', headers={'Host': HOSTED_HOST, SESSION_KEY_HEADER: body['key'],
                                                              'Cookie': f'monitor_session={session}'})
        assert snapshot.status == 200
        assert (await (await client.get('/api/session/setup', headers={'Host': HOSTED_HOST})).json()) == {'setup_required': False}
        assert (await _setup(client, code)).status == 409
    assert not hosting.setup_code_path(hosted_env).exists()


@pytest.mark.asyncio
async def test_hosted_mode_rejects_other_hosts_and_cross_site_origins(reader, hosted_env):
    async with TestClient(TestServer(_hosted_app(reader, hosted_env))) as client:
        assert (await client.get('/', headers={'Host': 'evil.example'})).status == 403
        assert (await client.get('/api/session/setup', headers={'Host': HOSTED_HOST})).status == 200
        # Behind the proxy the browser's origin is https; a plain-http or foreign origin is refused.
        assert (await _setup(client, 'X', Origin='https://evil.example')).status == 403
        assert (await _setup(client, 'X', **{'X-Forwarded-Proto': 'http'})).status == 403


@pytest.mark.asyncio
async def test_local_installs_have_no_browser_setup(reader, tmp_path, monkeypatch):
    monkeypatch.delenv('DASHBOARD_HOSTED', raising=False)
    async with TestClient(TestServer(_hosted_app(reader, tmp_path))) as client:
        assert (await client.get('/api/session/setup')).status == 404
        assert (await client.post('/api/session/setup', json={})).status == 404
        assert (await client.get('/', headers={'Host': HOSTED_HOST})).status == 403


# --- start-local opens the sign-in page -------------------------------------------


def test_the_browser_opens_once_the_dashboard_answers():
    from src.dashboard import launcher
    answers, opened, clock = iter([False, False, True]), [], [0.0]

    def sleep(seconds):
        clock[0] += seconds
    assert launcher.open_when_ready('http://127.0.0.1:8080/', ready=lambda url: next(answers),
                                    open_page=lambda url: opened.append(url) or True,
                                    sleep=sleep, clock=lambda: clock[0])
    assert opened == ['http://127.0.0.1:8080/'] and clock[0] == 1.0


def test_a_dashboard_that_never_answers_or_no_browser_opens_nothing():
    from src.dashboard import launcher
    clock = [0.0]

    def sleep(seconds):
        clock[0] += seconds
    opened = []
    assert not launcher.open_when_ready(ready=lambda url: False, open_page=opened.append,
                                        sleep=sleep, clock=lambda: clock[0], wait=3)
    assert opened == [] and clock[0] >= 3

    def no_browser(url):
        raise RuntimeError('no display')
    assert not launcher.open_when_ready(ready=lambda url: True, open_page=no_browser)


@pytest.mark.parametrize('value,wanted', [(None, True), ('true', True), ('false', False), ('0', False), (' No ', False)])
def test_opening_the_browser_can_be_turned_off(monkeypatch, value, wanted):
    from src.dashboard import launcher
    if value is None:
        monkeypatch.delenv('DASHBOARD_OPEN_BROWSER', raising=False)
    else:
        monkeypatch.setenv('DASHBOARD_OPEN_BROWSER', value)
    assert launcher.browser_wanted() is wanted


def test_a_clients_abrupt_disconnect_is_not_reported_but_other_errors_are():
    from src.dashboard.server import ignore_connection_reset
    loop = Mock()
    ignore_connection_reset(loop, {'message': 'Exception in callback', 'exception': ConnectionResetError(10054)})
    loop.default_exception_handler.assert_not_called()
    other = {'message': 'boom', 'exception': RuntimeError('boom')}
    ignore_connection_reset(loop, other)
    loop.default_exception_handler.assert_called_once_with(other)
    previous = Mock()
    ignore_connection_reset(loop, other, previous)
    previous.assert_called_once_with(loop, other)
