"""Operator controls: secrets, private keys, session keys and exits."""
import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa, ec

from scripts import polymarket_session_key as script
from src.dashboard.preferences import Preferences, validate, load_startup_preferences
from src.dashboard.private_keys import validate_pem
from src.dashboard.server import create_app
from src.utils.health_check import ControlPlaneServer
from tests.dashboard_session import login, admin_store, confirm
from tests.factories import make_bot
from tests.dashboard.product_helpers import Vault, bot_and_request


async def fake_supervisor(readable_after_submit=True):
    """A supervisor that records commands; its status turns unreadable once asked to."""
    commands, state = [], {'readable': True}
    async def status(request):
        if not state['readable']:
            return web.Response(text='not json')
        return web.json_response({'engine_online': True, 'mode': 'shadow', 'revision': '', 'commands': commands})
    async def submit(request):
        item = await request.json()
        existing = next((c for c in commands if c['id'] == item['id']), None)
        if existing is None:
            existing = {**item, 'state': 'requested', 'message': 'Queued'}
            commands.append(existing)
        state['readable'] = readable_after_submit
        return web.json_response(existing, status=202)
    app = web.Application()
    app.router.add_get('/status', status)
    app.router.add_post('/commands', submit)
    return app, commands


class TestDashboardProduct:
    """Local operator controls: secret isolation, persistence and authoritative admission."""

    @pytest.mark.parametrize('values', [
        {'MAX_DAILY_LOSS': float('nan')}, {'MAX_LOSS_CENTS': 1.2},
        {'MAX_LOSS_CENTS': True}, {'MAX_DAILY_LOSS': -1},
        {'SPORTS_TO_MONITOR': []}, {'SPORTS_TO_MONITOR': ['golf']},
        {'SECRET_PROVIDER': 'plaintext'}, {'OPERATING_MODE': 'live'},
        {'MIN_EDGE_THRESHOLD': '0.1'}, [], None,
        {'BETFAIR_ODDS_VERIFICATION_MODE': 'bypass'},
        {'PINNODDS_REST_VERIFICATION_ENABLED': True},
    ])
    def test_reject_invalid_configuration(self, values):
        with pytest.raises(ValueError): validate(values)

    def test_atomic_revision_and_secret_isolation(self, tmp_path, monkeypatch):
        store = Preferences(tmp_path / 'settings.json', vault=Vault())
        saved = store.save({'SPORTS_TO_MONITOR': ['soccer'], 'MAX_DAILY_LOSS': 125}, '')
        before = store.path.read_bytes()
        with pytest.raises(ValueError): store.save({'MAX_DAILY_LOSS': 200}, '')
        assert store.path.read_bytes() == before
        saved = store.save_credential('pinnodds', {'PINNODDS_API_KEY': 'secret-never-in-json'}, saved['revision'])
        assert 'secret-never-in-json' not in store.path.read_text()
        assert 'secret-never-in-json' not in json.dumps(store.public())
        assert store.public()['credentials']['pinnodds'] is True
        assert store.credential('pinnodds')['PINNODDS_API_KEY'] == 'secret-never-in-json'
        monkeypatch.setattr('src.dashboard.preferences.Preferences', lambda: store)
        monkeypatch.setenv('MAX_DAILY_LOSS', '500')
        monkeypatch.setenv('SPORTS_TO_MONITOR', 'tennis')
        revision, credentials = load_startup_preferences()
        import os
        assert os.environ['MAX_DAILY_LOSS'] == '125'
        assert os.environ['SPORTS_TO_MONITOR'] == 'soccer'
        assert revision == saved['revision']
        assert credentials['PINNODDS_API_KEY'] == 'secret-never-in-json'
        assert 'PINNODDS_API_KEY' not in store.read()['values']

    def test_store_failure_does_not_activate_credentials(self, tmp_path):
        store = Preferences(tmp_path/'settings.json', vault=Vault())
        store.write = lambda data: (_ for _ in ()).throw(OSError('disk full'))
        with pytest.raises(OSError):
            store.save_credential('pinnodds', {'PINNODDS_API_KEY': 'secret'}, '')
        assert not store.vault.values
        assert not store.path.exists()

    def test_startup_rereads_when_a_credential_is_replaced_mid_load(self, tmp_path, monkeypatch):
        store = Preferences(tmp_path/'settings.json', vault=Vault())
        before = store.save_credential('pinnodds', {'PINNODDS_API_KEY': 'original'}, '')
        after = store.save_credential('pinnodds', {'PINNODDS_API_KEY': 'replacement'}, before['revision'])
        # The replaced secret is gone, so a stale revision cannot resolve it.
        with pytest.raises(RuntimeError):
            store.credential('pinnodds', data=before)
        reads = iter([before, after])
        monkeypatch.setattr(store, 'read', lambda: next(reads))
        monkeypatch.setattr('src.dashboard.preferences.Preferences', lambda: store)
        revision, credentials = load_startup_preferences()
        assert revision == after['revision']
        assert credentials['PINNODDS_API_KEY'] == 'replacement'

    def test_verification_choices_and_cross_field_validation(self, tmp_path, monkeypatch):
        store = Preferences(tmp_path/'settings.json', vault=Vault())
        monkeypatch.setenv('MIN_HOLD_TIME_SECONDS', '5')
        with pytest.raises(ValueError, match='Maximum hold'):
            store.save({'MAX_HOLD_TIME_SECONDS': 4}, '')
        assert not store.path.exists()
        saved = store.save({'BETFAIR_ODDS_VERIFICATION_MODE': 'enforce', 'PINNODDS_REST_VERIFICATION_ENABLED': ''}, '')
        assert saved['values']['PINNODDS_REST_VERIFICATION_ENABLED'] == ''
        assert store.public()['values']['BETFAIR_ODDS_VERIFICATION_MODE'] == 'enforce'

    @pytest.mark.asyncio
    async def test_operator_api_auth_revision_and_engine_failures(self, tmp_path):
        # Settings-page pause/resume go through the supervisor's command queue.
        from src.dashboard.operations import Journal
        from src.dashboard.supervisor import Supervisor, create_supervisor_app
        store = Preferences(tmp_path/'settings.json', vault=Vault())
        calls = []
        state = {'dashboard_revision': '', 'trading_mode': 'active', 'operating_mode': 'shadow', 'not_ready_reasons': []}
        async def status(request): return web.json_response(state)
        async def action(request):
            assert request.headers['Authorization'] == 'Bearer control-secret'
            calls.append(request.path)
            if request.path == '/resume': return web.json_response({'error': 'hard halt'}, status=409)
            state['trading_mode'] = 'paused'
            return web.json_response({'mode': 'paused'})
        engine = web.Application()
        engine.router.add_get('/status', status)
        engine.router.add_post('/pause', action)
        engine.router.add_post('/resume', action)
        async with TestServer(engine) as engine_server:
            engine_url = str(engine_server.make_url('')).rstrip('/')
            journal = Journal(tmp_path/'operator.db')
            supervisor = Supervisor(journal, 'control-secret', engine_url, root=tmp_path, preferences=store)
            async with TestServer(create_supervisor_app(supervisor)) as supervisor_server:
                app = create_app(None, admin_store('login'), preferences=store, control_url=engine_url, control_token='control-secret',
                                 journal=journal, supervisor_url=str(supervisor_server.make_url('')).rstrip('/'))
                async with TestClient(TestServer(app)) as client:
                    assert (await client.put('/api/settings', json={})).status == 401
                    await login(client, 'login')
                    assert (await client.post('/api/control/pause', headers={'Origin': 'https://evil.example'})).status == 403
                    assert not calls
                    response = await client.post('/api/control/pause')
                    assert response.status == 200 and (await response.json())['state'] == 'completed'
                    assert calls == ['/pause']
                    response = await client.post('/api/control/resume')
                    assert response.status == 409 and 'Engine rejected' in await response.text()
                    initial = await (await client.get('/api/settings')).json()
                    assert initial['engine_online'] is True
                    assert initial['trading_mode'] == 'paused'
                    result = await client.put('/api/settings', json={'revision': '', 'values': {'MAX_DAILY_LOSS': 100}})
                    assert result.status == 200
                    before = len(calls)
                    response = await client.post('/api/control/resume')
                    assert response.status == 409 and 'pending engine restart' in await response.text()
                    assert len(calls) == before
                    latest = await (await client.get('/api/settings')).json()
                    assert latest['applied_revision'] != latest['revision']
                    assert (await client.put('/api/settings', json={'revision': '', 'values': {}})).status == 400
                    assert (await client.post('/api/control/kill')).status == 404
                    actions = [c['action'] for c in journal.commands()]
                    assert actions.count('pause') == 1 and actions.count('resume') == 2
                    await client.delete('/api/session')
                    assert (await client.post('/api/control/pause')).status == 401

    @pytest.mark.asyncio
    async def test_resume_does_not_clear_risk_or_readiness_blocks(self, monkeypatch):
        from main import LatencyBot
        from config import Config
        monkeypatch.setattr(Config, 'DASHBOARD_REVISION', '')
        monkeypatch.setattr(Preferences, 'read', lambda self: {'revision': ''})
        bot = make_bot()
        bot.exchange_lifecycle = SimpleNamespace(operator_resume=AsyncMock(return_value={'mode': 'active'}))
        bot.executor = SimpleNamespace(get_execution_quality_summary=lambda: {'suspended': True})
        bot._control_plane_status = AsyncMock(return_value={'not_ready_reasons': ['trading_paused']})
        with pytest.raises(RuntimeError, match='execution_quality'):
            await bot._dashboard_resume()
        bot.exchange_lifecycle.operator_resume.assert_not_awaited()
        bot.executor.get_execution_quality_summary = lambda: {}
        bot._control_plane_status.return_value = {'not_ready_reasons': ['trading_paused', 'kalshi_disconnected']}
        with pytest.raises(RuntimeError, match='kalshi_disconnected'):
            await bot._dashboard_resume()
        bot._control_plane_status.return_value = {'not_ready_reasons': ['trading_paused']}
        assert (await bot._dashboard_resume())['mode'] == 'active'
        monkeypatch.setattr(Preferences, 'read', lambda self: {'revision': 'new'})
        with pytest.raises(RuntimeError, match='pending engine restart'):
            await bot._dashboard_resume()

    @pytest.mark.asyncio
    async def test_connection_save_is_masked_and_tests_are_rate_limited(self, tmp_path, monkeypatch):
        store = Preferences(tmp_path/'settings.json', vault=Vault())
        mock_probe = AsyncMock(return_value={'ok': True, 'message': 'Authenticated request succeeded.'})
        monkeypatch.setattr('src.dashboard.product.probe', mock_probe)
        async with TestClient(TestServer(create_app(None, admin_store('login'), preferences=store))) as client:
            await login(client, 'login')
            await confirm(client, 'login')
            response = await client.put('/api/connections/pinnodds', json={'revision': '', 'values': {'PINNODDS_API_KEY': 'private-key-value'}})
            assert response.status == 200
            response = await client.get('/api/settings')
            public = await response.text()
            assert 'private-key-value' not in public
            assert json.loads(public)['engine_online'] is False
            assert (await client.post('/api/connections/pinnodds/test')).status == 200
            mock_probe.assert_awaited_once_with('pinnodds', {'PINNODDS_API_KEY': 'private-key-value'})
            assert (await client.post('/api/connections/pinnodds/test')).status == 429
            assert (await client.post('/api/control/pause')).status == 503

    def test_saved_configuration_starts_paused(self):
        from src.strategy.lifecycle import ExchangeLifecycle, ExchangeLifecycleState
        machine = ExchangeLifecycle()
        machine.pause('operator_pause')
        machine.begin_reconciliation()
        machine.reconciliation_complete({'status': 'completed'})
        assert machine.state == ExchangeLifecycleState.PAUSED
        machine.clear_pause('operator_pause')
        machine.reconciliation_complete({'status': 'completed'})
        machine.enable_trading()
        assert machine.state == ExchangeLifecycleState.TRADING

    def test_save_stores_only_supplied_overrides_and_reset_restores_environment(self, tmp_path, monkeypatch):
        monkeypatch.setenv('MAX_DAILY_LOSS', '250')
        store = Preferences(tmp_path/'settings.json', vault=Vault())
        saved = store.save({'MAX_LOSS_CENTS': 40}, '')
        public = store.public()
        assert public['overrides'] == ['MAX_LOSS_CENTS']
        assert public['values']['MAX_DAILY_LOSS'] == 250 and public['environment_values']['MAX_DAILY_LOSS'] == 250
        monkeypatch.setenv('MAX_DAILY_LOSS', '300')
        assert store.public()['values']['MAX_DAILY_LOSS'] == 300
        saved = store.save({'MAX_DAILY_LOSS': 100}, saved['revision'], ['MAX_LOSS_CENTS'])
        assert store.read()['values'] == {'MAX_DAILY_LOSS': 100}
        for bad in (['OPERATING_MODE'], 'MAX_DAILY_LOSS', [1]):
            with pytest.raises(ValueError):
                store.save({}, saved['revision'], bad)
        with pytest.raises(ValueError):
            store.save({'MAX_DAILY_LOSS': 50}, saved['revision'], ['MAX_DAILY_LOSS'])

    def test_replacing_or_removing_a_credential_deletes_the_old_secret(self, tmp_path):
        store = Preferences(tmp_path/'settings.json', vault=Vault())
        first = store.save_credential('pinnodds', {'PINNODDS_API_KEY': 'old-key'}, '')
        second = store.save_credential('pinnodds', {'PINNODDS_API_KEY': 'new-key'}, first['revision'])
        assert [json.loads(v) for v in store.vault.values.values()] == [{'PINNODDS_API_KEY': 'new-key'}]
        assert store.credential('pinnodds') == {'PINNODDS_API_KEY': 'new-key'}
        with pytest.raises(ValueError):
            store.remove_credential('pinnodds', 'stale')
        removed = store.remove_credential('pinnodds', second['revision'])
        assert not store.vault.values and store.credential('pinnodds') is None
        with pytest.raises(ValueError):
            store.remove_credential('pinnodds', removed['revision'])
        with pytest.raises(ValueError):
            store.remove_credential('unknown', removed['revision'])

    @pytest.mark.asyncio
    async def test_remove_connection_api_is_audited(self, tmp_path):
        from src.dashboard.operations import Journal
        store = Preferences(tmp_path/'settings.json', vault=Vault())
        saved = store.save_credential('pinnodds', {'PINNODDS_API_KEY': 'never-record-this'}, '')
        journal = Journal(tmp_path/'operator.db')
        async with TestClient(TestServer(create_app(None, admin_store('login'), preferences=store, journal=journal))) as client:
            assert (await client.delete('/api/connections/pinnodds', json={'revision': saved['revision']})).status == 401
            await login(client, 'login')
            assert (await client.delete('/api/connections/pinnodds', json={'revision': 'stale'})).status == 428
            await confirm(client, 'login')
            assert (await client.delete('/api/connections/pinnodds', json={'revision': 'stale'})).status == 400
            await confirm(client, 'login')
            response = await client.delete('/api/connections/pinnodds', json={'revision': saved['revision']})
            assert response.status == 200 and (await response.json())['removed'] is True
        assert not store.vault.values
        actions = [row['action'] for row in journal.activity()['items']]
        assert 'connection.pinnodds.remove' in actions

    @pytest.mark.asyncio
    async def test_settings_control_reuses_a_supplied_command_id_and_reports_unread_results(self, tmp_path):
        from uuid import uuid4
        store = Preferences(tmp_path/'settings.json', vault=Vault())
        supervisor, commands = await fake_supervisor(readable_after_submit=False)
        async with TestServer(supervisor) as server:
            app = create_app(None, admin_store('login'), preferences=store, control_token='control-secret',
                             supervisor_url=str(server.make_url('')).rstrip('/'))
            async with TestClient(TestServer(app)) as client:
                await login(client, 'login')
                assert (await client.post('/api/control/pause', json={'id': 'not-a-uuid'})).status == 400
                command_id = str(uuid4())
                response = await client.post('/api/control/pause', json={'id': command_id})
                # Recorded, but its outcome could not be read: not a failure.
                assert response.status == 202
                assert await response.json() == {'id': command_id, 'state': 'unconfirmed', 'message':
                    'The command was recorded, but its result could not be read. Follow it in Operations.'}
                assert [c['id'] for c in commands] == [command_id]


class TestDashboardPrivateKeys:
    """Private-key import uses generated test keys, never account credentials."""

    @pytest.fixture(scope='module')
    def pem(self):
        key=rsa.generate_private_key(public_exponent=65537,key_size=2048)
        return key.private_bytes(serialization.Encoding.PEM,serialization.PrivateFormat.PKCS8,serialization.NoEncryption()).decode()

    def test_import_creates_and_links_rsa_file_without_exposing_pem(self, tmp_path,pem):
        name,prefix='kalshi_production','KALSHI_PROD'
        store=Preferences(tmp_path/'settings.json',vault=Vault())
        saved=store.save_credential(name,{prefix+'_API_KEY_ID':'test-id'},'',pem)
        credential=store.credential(name)
        path=Path(credential[prefix+'_PRIVATE_KEY'])
        assert path.is_absolute() and path.parent==tmp_path/'private-keys' and path.suffix=='.pem'
        assert path.name.startswith(name+'-')
        assert serialization.load_pem_private_key(path.read_bytes(),None).key_size==2048
        assert 'PRIVATE KEY' not in json.dumps(store.public())
        assert pem not in store.path.read_text() and pem not in json.dumps(list(store.vault.values.values()))
        assert store.read()['revision']==saved['revision']
        if os.name!='nt':assert path.stat().st_mode & 0o077==0

    def test_replacement_keeps_running_engine_key_and_failed_save_rolls_back(self, tmp_path,pem,monkeypatch):
        store=Preferences(tmp_path/'settings.json',vault=Vault())
        first=store.save_credential('kalshi_production',{'KALSHI_PROD_API_KEY_ID':'one'},'',pem)
        old_path=Path(store.credential('kalshi_production')['KALSHI_PROD_PRIVATE_KEY'])
        second=store.save_credential('kalshi_production',{'KALSHI_PROD_API_KEY_ID':'one'},first['revision'],pem)
        assert old_path.exists()
        before=set((tmp_path/'private-keys').iterdir())
        refs=dict(store.vault.values)
        monkeypatch.setattr(store,'write',Mock(side_effect=OSError('disk unavailable')))
        with pytest.raises(OSError):store.save_credential('kalshi_production',{'KALSHI_PROD_API_KEY_ID':'two'},second['revision'],pem)
        assert set((tmp_path/'private-keys').iterdir())==before
        assert store.vault.values==refs
        assert store.credential('kalshi_production')['KALSHI_PROD_API_KEY_ID']=='one'

    def test_vault_failure_removes_new_file(self, tmp_path,pem):
        vault=Vault();vault.set_password=Mock(side_effect=RuntimeError('vault unavailable'))
        store=Preferences(tmp_path/'settings.json',vault=vault)
        with pytest.raises(RuntimeError):store.save_credential('kalshi_production',{'KALSHI_PROD_API_KEY_ID':'test'},'',pem)
        assert not list((tmp_path/'private-keys').glob('*.pem'))
        assert not store.path.exists()

    def test_stale_revision_never_writes_keys(self, tmp_path,pem):
        store=Preferences(tmp_path/'settings.json',vault=Vault())
        with pytest.raises(ValueError):store.save_credential('kalshi_production',{'KALSHI_PROD_API_KEY_ID':'test'},'stale',pem)
        assert not (tmp_path/'private-keys').exists()

    def test_reject_invalid_encrypted_small_and_non_rsa_keys(self, pem):
        rsa_key=rsa.generate_private_key(public_exponent=65537,key_size=1024)
        ec_key=ec.generate_private_key(ec.SECP256R1())
        encrypted=serialization.load_pem_private_key(pem.encode(),None).private_bytes(serialization.Encoding.PEM,serialization.PrivateFormat.PKCS8,serialization.BestAvailableEncryption(b'test'))
        for value in ('invalid secret material','x'*16385,encrypted.decode(),rsa_key.private_bytes(serialization.Encoding.PEM,serialization.PrivateFormat.PKCS8,serialization.NoEncryption()).decode(),ec_key.private_bytes(serialization.Encoding.PEM,serialization.PrivateFormat.PKCS8,serialization.NoEncryption()).decode()):
            with pytest.raises(ValueError) as error:validate_pem(value)
            assert value not in str(error.value)

    def test_ed25519_keys_are_accepted(self):
        # Kalshi API keys may be Ed25519 as well as RSA.
        from cryptography.hazmat.primitives.asymmetric import ed25519
        key=ed25519.Ed25519PrivateKey.generate()
        pem=key.private_bytes(serialization.Encoding.PEM,serialization.PrivateFormat.PKCS8,serialization.NoEncryption()).decode()
        assert serialization.load_pem_private_key(validate_pem(pem),None).public_key()==key.public_key()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('sub,group', [(0, ''), (1, ''), (0, 'group-only')])
    async def test_import_api_auth_redaction_and_startup_path_compatibility(self, tmp_path,pem,monkeypatch,sub,group):
        from unittest.mock import AsyncMock
        discover = AsyncMock()
        monkeypatch.setattr('src.dashboard.kalshi_setup.discover_account', discover)
        store=Preferences(tmp_path/'settings.json',vault=Vault())
        saved=store.save({'KALSHI_SUBACCOUNT': sub, 'KALSHI_ORDER_GROUP_ID': group}, '')
        body={'revision':saved['revision'],'values':{'KALSHI_PROD_API_KEY_ID':'test'},'private_key_pem':pem}
        async with TestClient(TestServer(create_app(None, admin_store('login'),preferences=store))) as client:
            assert (await client.put('/api/connections/kalshi_production',json=body)).status==401
            await login(client, 'login')
            assert (await client.put('/api/connections/kalshi_production',json=body,headers={'Origin':'https://other.example'})).status==403
            # Saving a credential needs the password again.
            assert (await client.put('/api/connections/kalshi_production',json=body)).status==428
            await confirm(client, 'login')
            response=await client.put('/api/connections/kalshi_production',json=body)
            assert response.status==200
            assert store.read()['values']['KALSHI_SUBACCOUNT'] == 0
            assert store.read()['values']['KALSHI_ORDER_GROUP_ID'] == ''
            discover.assert_not_awaited()
            assert 'PRIVATE KEY' not in await response.text()
            assert 'PRIVATE KEY' not in await (await client.get('/api/settings')).text()
            assert 'PRIVATE KEY' not in await (await client.get('/api/activity')).text()
            from src.kalshi.auth import KalshiAuth
            saved=store.credential('kalshi_production')
            auth=KalshiAuth(saved['KALSHI_PROD_API_KEY_ID'],saved['KALSHI_PROD_PRIVATE_KEY'])
            assert auth.private_key.key_size==2048

    @pytest.mark.asyncio
    async def test_discovery_failure_preserves_explicit_routing(self, tmp_path,pem,monkeypatch):
        from unittest.mock import AsyncMock
        discover = AsyncMock(side_effect=TimeoutError())
        monkeypatch.setattr('src.dashboard.kalshi_setup.discover_account', discover)
        store=Preferences(tmp_path/'settings.json',vault=Vault())
        previous=store.save({'KALSHI_SUBACCOUNT': 1, 'KALSHI_ORDER_GROUP_ID': 'old-prod'}, '')
        body={'revision':previous['revision'],'values':{'KALSHI_PROD_API_KEY_ID':'replacement'},'private_key_pem':pem}
        async with TestClient(TestServer(create_app(None, admin_store('login'),preferences=store))) as client:
            await login(client, 'login')
            await confirm(client, 'login')
            response=await client.put('/api/connections/kalshi_production',json=body)
            assert response.status==200
            result=await response.json()
            assert result['saved'] and 'setup incomplete' in result['message']
            assert store.credential('kalshi_production')['KALSHI_PROD_API_KEY_ID']=='replacement'
            values=store.read()['values']
            assert values['KALSHI_SUBACCOUNT']==1 and values['KALSHI_ORDER_GROUP_ID']=='old-prod'
            assert discover.call_args.args[1]['KALSHI_ORDER_GROUP_ID']=='old-prod'
            assert (await client.put('/api/connections/kalshi_production',json=body)).status==428  # One confirmation, one action
            await confirm(client, 'login')
            stale=await client.put('/api/connections/kalshi_production',json=body)
            assert stale.status==400
            assert discover.await_count==1

    @pytest.mark.asyncio
    async def test_kalshi_demo_connection_no_longer_exists(self, tmp_path,pem,monkeypatch):
        from unittest.mock import AsyncMock
        discover = AsyncMock()
        monkeypatch.setattr('src.dashboard.kalshi_setup.discover_account', discover)
        store=Preferences(tmp_path/'settings.json',vault=Vault())
        previous=store.save({'KALSHI_SUBACCOUNT': 2, 'KALSHI_ORDER_GROUP_ID': 'prod'}, '')
        body={'revision':previous['revision'],'values':{'KALSHI_DEMO_API_KEY_ID':'demo-key'},'private_key_pem':pem}
        async with TestClient(TestServer(create_app(None, admin_store('login'),preferences=store))) as client:
            await login(client, 'login')
            response=await client.put('/api/connections/kalshi_demo',json=body)
        assert response.status==400
        assert 'kalshi_demo' not in store.public()['connections']
        discover.assert_not_awaited()
        assert not (tmp_path/'private-keys').exists()


SECRETS = {
    "POLYMARKET_OWNER_PRIVATE_KEY": "0x" + "1" * 64,
    "POLYMARKET_BUILDER_API_KEY": "bk",
    "POLYMARKET_BUILDER_API_SECRET": "bs",
    "POLYMARKET_BUILDER_API_PASSPHRASE": "bp",
}


WALLET = "0x" + "a" * 40


SESSION_KEY = "0x" + "c" * 64


SESSION_ADDRESS = "0x" + "b" * 40


UNTIL = datetime(2027, 4, 4, 12, tzinfo=timezone.utc)


class Owner:
    def __init__(self, events, fail=False):
        self.wallet = WALLET
        self.events = events
        self.fail = fail
        self.close = AsyncMock()

    async def authorize_session_key(self, *, address, scopes):
        self.events.append(("authorize", address, scopes))
        if self.fail:
            raise RuntimeError("relayer rejected")
        key = SimpleNamespace(address=address, scopes=tuple(scopes), valid_until=UNTIL)
        return SimpleNamespace(session_key=key)

    async def fetch_session_keys(self):
        return (SimpleNamespace(address=SESSION_ADDRESS, scopes=("CLOB",), valid_until=UNTIL),)

    async def revoke_session_key(self, *, address):
        self.events.append(("revoke", address))


def factory_for(owner, seen):
    async def factory(**kwargs):
        seen.update(kwargs)
        return owner
    return factory


def args(*argv):
    return script.parser().parse_args(list(argv))


class TestPolymarketSessionKey:
    """Session-key setup script: storage before authorization, list, revoke, secret handling."""

    @pytest.mark.asyncio
    async def test_create_stores_in_dashboard_before_authorizing(self, tmp_path):
        events, seen, lines = [], {}, []
        owner = Owner(events)
        store = Preferences(tmp_path / "settings.json", vault=Vault())
        original = store.save_credential

        def tracking_save(*a, **k):
            events.append(("stored",))
            return original(*a, **k)

        store.save_credential = tracking_save
        code = await script.create(args("create"), SECRETS, factory=factory_for(owner, seen),
                                   keygen=lambda: (SESSION_KEY, SESSION_ADDRESS), store=store, out=lines.append)
        assert code == 0
        assert events == [("stored",), ("authorize", SESSION_ADDRESS, ("CLOB",))]
        assert seen == {"private_key": SECRETS["POLYMARKET_OWNER_PRIVATE_KEY"], "wallet": None}
        assert store.credential("polymarket_session") == {"POLYMARKET_SESSION_KEY": SESSION_KEY}
        assert store.credential("polymarket") is None  # a saved wallet key would be left alone
        assert store.public()["values"]["POLYMARKET_WALLET_ADDRESS"] == WALLET
        text = "\n".join(lines)
        assert SESSION_KEY not in text and SECRETS["POLYMARKET_OWNER_PRIVATE_KEY"] not in text
        assert "2027-04-04" in text and "Dashboard" in text
        owner.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_create_to_file_keeps_the_key_when_authorization_fails(self, tmp_path):
        events, lines = [], []
        owner = Owner(events, fail=True)
        with pytest.raises(RuntimeError):
            await script.create(args("--wallet", WALLET, "create", "--store", "file", "--scope", "ALL"), SECRETS,
                                factory=factory_for(owner, {}), keygen=lambda: (SESSION_KEY, SESSION_ADDRESS),
                                key_directory=tmp_path / "private-keys", out=lines.append)
        saved = list((tmp_path / "private-keys").glob("polymarket-session-*.key"))
        assert len(saved) == 1 and saved[0].read_text() == SESSION_KEY
        assert events == [("authorize", SESSION_ADDRESS, ("ALL",))]
        owner.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_create_to_file_prints_bot_settings(self, tmp_path):
        lines = []
        await script.create(args("create", "--store", "file"), SECRETS, factory=factory_for(Owner([]), {}),
                            keygen=lambda: (SESSION_KEY, SESSION_ADDRESS), key_directory=tmp_path / "keys",
                            out=lines.append)
        text = "\n".join(lines)
        assert "SECRET_PROVIDER=file" in text and "POLYMARKET_SESSION_KEY_FILE=" in text
        assert f"POLYMARKET_WALLET_ADDRESS={WALLET}" in text and SESSION_KEY not in text

    def test_file_store_refuses_linked_directories(self, tmp_path):
        target = tmp_path / "real"
        target.mkdir()
        link = tmp_path / "link"
        try:
            link.symlink_to(target, target_is_directory=True)
        except OSError:
            pytest.skip("symlinks unavailable")
        with pytest.raises(SystemExit):
            script.store_in_file(SESSION_KEY, link)

    @pytest.mark.asyncio
    async def test_list_and_revoke(self):
        lines, events = [], []
        owner = Owner(events)
        assert await script.list_keys(args("list"), SECRETS, factory=factory_for(owner, {}), out=lines.append) == 0
        assert SESSION_ADDRESS in lines[0] and "2027-04-04" in lines[0]
        owner.fetch_session_keys = AsyncMock(return_value=())
        await script.list_keys(args("list"), SECRETS, factory=factory_for(owner, {}), out=lines.append)
        assert "No active session keys" in lines[-1]
        assert await script.revoke(args("revoke", "--address", SESSION_ADDRESS), SECRETS,
                                   factory=factory_for(owner, {}), out=lines.append) == 0
        assert events == [("revoke", SESSION_ADDRESS)] and "Revoked" in lines[-1]

    def test_secrets_come_from_environment_or_hidden_prompts(self):
        prompts = []

        def prompt(question):
            prompts.append(question)
            return " typed "

        values = script.read_secrets({"POLYMARKET_OWNER_PRIVATE_KEY": "0xenv"}, prompt)
        assert values["POLYMARKET_OWNER_PRIVATE_KEY"] == "0xenv" and values["POLYMARKET_BUILDER_API_KEY"] == "typed"
        assert len(prompts) == 3 and all("hidden" in q for q in prompts)
        with pytest.raises(SystemExit):
            script.read_secrets({}, lambda q: "")

    @pytest.mark.asyncio
    async def test_owner_client_uses_builder_credentials(self, monkeypatch):
        import polymarket

        created = {}

        class Client:
            @classmethod
            async def create(cls, **kwargs):
                created.update(kwargs)
                return "client"

        monkeypatch.setattr(polymarket, "AsyncSecureClient", Client)
        assert await script.owner_client(SECRETS, WALLET) == "client"
        assert created["wallet"] == WALLET and created["api_key"].key == "bk"
        assert created["api_key"].passphrase == "bp"

    def test_main_dispatches_and_reports_failures(self, capsys):
        calls = []

        def run(coroutine):
            calls.append(coroutine.cr_code.co_name)
            coroutine.close()
            return 0

        assert script.main(["list"], run=run, secrets=SECRETS) == 0
        assert calls == ["list_keys"]

        def failing(coroutine):
            coroutine.close()
            raise RuntimeError("relayer down")

        assert script.main(["revoke", "--address", SESSION_ADDRESS], run=failing, secrets=SECRETS) == 1
        assert "revoke failed: RuntimeError: relayer down" in capsys.readouterr().err

    def test_new_session_key_is_a_valid_wallet_key(self):
        from src.dashboard.preferences import polymarket_private_key

        key, address = script.new_session_key()
        assert polymarket_private_key(key) == key and address.startswith("0x") and len(address) == 42


class TestDashboardPositionExit:
    """Offline operator exits and production routing; never contact an exchange."""

    @pytest.mark.asyncio
    async def test_manual_exit_is_idempotent_scoped_and_depth_bounded(self, monkeypatch):
        bot, request, position, book = bot_and_request(monkeypatch)
        result = await bot._operator_exit_position(request)
        assert result['state'] == 'accepted'
        assert bot.exit_monitor.operator_exit_positions == {'TEST:yes'}
        assert not getattr(bot.exit_monitor, 'emergency_requested', False)
        condition = await bot.exit_monitor._check_exit_conditions(position)
        assert condition.reason == 'operator_exit' and condition.exit_size == 2
        await bot.exit_monitor._execute_exit(position, condition)
        bot.exit_monitor.executor.execute_trade.assert_awaited_once()
        assert bot.exit_monitor.executor.execute_trade.await_args.kwargs['size'] == 2
        await bot._operator_exit_position(request)
        bot.exit_monitor.executor.execute_trade.assert_awaited_once()
        bot.exit_monitor.mark_position_closed('TEST', 'operator_exit', 'yes')
        assert not bot.exit_monitor.operator_exit_positions
        # Retrying an accepted request cannot close a new position with the same ticker.
        await bot._operator_exit_position(request)
        assert not bot.exit_monitor.operator_exit_positions

    @pytest.mark.asyncio
    @pytest.mark.parametrize('field,value', [('instance','old'), ('mode','replay'), ('position_token','stale'), ('side','no')])
    async def test_manual_exit_rejects_stale_engine_position_and_unsupported_side(self, monkeypatch,field,value):
        bot, request, _, _ = bot_and_request(monkeypatch)
        with pytest.raises(RuntimeError):await bot._operator_exit_position({**request,field:value})
        assert not bot.exit_monitor.operator_exit_positions
        bot.exit_monitor.executor.execute_trade.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_manual_exit_respects_pending_orders_and_liquidity_loss(self, monkeypatch):
        bot, request, position, book = bot_and_request(monkeypatch)
        await bot._operator_exit_position(request)
        condition=await bot.exit_monitor._check_exit_conditions(position)
        bot.exit_monitor.pending_exit_orders['TEST:yes']=('pending',0)
        await bot.exit_monitor._execute_exit(position,condition)
        bot.exit_monitor.executor.execute_trade.assert_not_awaited()
        bot.exit_monitor.pending_exit_orders.clear()
        book.depth=0
        await bot.exit_monitor._execute_exit(position,condition)
        bot.exit_monitor.executor.execute_trade.assert_not_awaited()
        assert 'TEST:yes' in bot.exit_monitor.operator_exit_positions
        assert await bot._validate_queued_entry({'ticker':'TEST','side':'yes'}) == 'operator_exit_in_progress'

    @pytest.mark.asyncio
    async def test_authenticated_dashboard_exit_reaches_engine_without_supervisor(self, monkeypatch,tmp_path):
        bot, request, _, _ = bot_and_request(monkeypatch)
        control = ControlPlaneServer(status_provider=lambda:{}, pause_handler=lambda:{'mode':'paused'},
            resume_handler=lambda:{'mode':'active'}, kill_handler=lambda:{}, auth_token='control',
            position_exit_handler=bot._operator_exit_position)
        async with TestClient(TestServer(control.app)) as engine:
            assert (await engine.post('/exit_position',json=request)).status==401
            app=create_app(None, admin_store('login'),control_url=str(engine.make_url('')).rstrip('/'),control_token='control',
                           preferences=Preferences(tmp_path/'settings.json'),supervisor_url='http://127.0.0.1:1')
            async with TestClient(TestServer(app)) as client:
                assert (await client.post('/api/positions/exit',json=request)).status==401
                await login(client, 'login')
                assert (await client.post('/api/positions/exit',json=request,headers={'Origin':'https://other.example'})).status==403
                assert (await client.post('/api/positions/exit',json=request)).status==200
                assert (await client.post('/api/positions/exit',json=request)).status==200
                assert (await client.post('/api/positions/exit',json={**request,'price':100})).status==400
                # Pause/resume need the supervisor; position exits do not.
                assert (await client.post('/api/control/pause')).status==503
                audit=await (await client.get('/api/activity')).json()
                assert any(r['action']=='position.exit' and r['outcome']=='accepted' for r in audit['items'])

    @pytest.mark.parametrize('baseline_ready,stage', [(True, 'production'), (False, 'tiny_production')])
    def test_production_start_uses_production_endpoint_pair_and_keeps_risk_limits(self, tmp_path,monkeypatch,baseline_ready,stage):
        from tests.dashboard.process_helpers import supervisor, command
        service=supervisor(tmp_path)
        popen=Mock();monkeypatch.setattr('src.dashboard.supervisor.subprocess.Popen',popen)
        monkeypatch.setattr(service.latency_gate,'status',lambda: {'ready': baseline_ready, 'reasons': []})
        monkeypatch.setenv('KALSHI_BASE_URL','https://external-api.demo.kalshi.co/trade-api/v2')
        monkeypatch.setenv('DEPLOYMENT_STAGE','shadow')
        monkeypatch.setenv('MAX_DAILY_LOSS','25')
        service.launch(command(mode='live'))
        env=popen.call_args.kwargs['env']
        # Without a valid baseline, live collects one at the tiny stage.
        assert env['OPERATING_MODE']=='live' and env['DEPLOYMENT_STAGE']==stage
        assert service.child_stage==stage
        assert env['KALSHI_BASE_URL']=='https://external-api.kalshi.com/trade-api/v2'
        assert env['KALSHI_WS_URL']=='wss://external-api-ws.kalshi.com/trade-api/ws/v2'
        assert env['MAX_DAILY_LOSS']=='25' and env['DASHBOARD_START_PAUSED']=='true'

    def test_production_account_settings_are_validated_and_do_not_store_secrets(self):
        values={'KALSHI_SUBACCOUNT':1,'KALSHI_ORDER_GROUP_ID':str(uuid.uuid4()),'SECRET_PROVIDER':'keyring'}
        assert validate(values)==values
        for invalid in ({'KALSHI_SUBACCOUNT':64},{'KALSHI_ORDER_GROUP_ID':'bad/path'},{'KALSHI_PROD_API_KEY_ID':'secret'}):
            with pytest.raises(ValueError):validate(invalid)

    def test_runner_retains_configuration_failure_for_operator(self, tmp_path,monkeypatch):
        import json
        import os
        from src.dashboard import runner
        monkeypatch.setattr(runner,'ROOT',tmp_path)
        monkeypatch.setenv('LATENCYSCALP_PROCESS_INSTANCE','configuration-test')
        monkeypatch.setenv('OPERATING_MODE','live')
        def rejected(*args,**kwargs):
            os.environ['LATENCYSCALP_STARTUP_ERRORS']=json.dumps(['KALSHI_ORDER_GROUP_ID is required'])
            raise SystemExit(1)
        monkeypatch.setattr(runner.runpy,'run_path',rejected)
        with pytest.raises(SystemExit) as error:runner.main()
        assert error.value.code==1
        state=json.loads((tmp_path/'data/engine-process.json').read_text())
        assert state['state']=='failed' and state['startup_errors']==['KALSHI_ORDER_GROUP_ID is required']
