"""Local operator controls: secret isolation, persistence and authoritative admission."""
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
from src.dashboard.preferences import Preferences, validate, load_startup_preferences
from src.dashboard.server import create_app
from tests.dashboard_session import login, admin_store, confirm
from tests.factories import make_bot


class Vault:
    def __init__(self): self.values = {}
    def set_password(self, service, name, value): self.values[(service, name)] = value
    def get_password(self, service, name): return self.values.get((service, name))
    def delete_password(self, service, name): self.values.pop((service, name), None)


@pytest.mark.parametrize('values', [
    {'MAX_DAILY_LOSS': float('nan')}, {'MAX_LOSS_CENTS': 1.2},
    {'MAX_LOSS_CENTS': True}, {'MAX_DAILY_LOSS': -1},
    {'SPORTS_TO_MONITOR': []}, {'SPORTS_TO_MONITOR': ['golf']},
    {'SECRET_PROVIDER': 'plaintext'}, {'OPERATING_MODE': 'live'},
    {'MIN_EDGE_THRESHOLD': '0.1'}, [], None,
    {'BETFAIR_ODDS_VERIFICATION_MODE': 'bypass'},
    {'PINNODDS_REST_VERIFICATION_ENABLED': True},
])
def test_reject_invalid_configuration(values):
    with pytest.raises(ValueError): validate(values)


def test_atomic_revision_and_secret_isolation(tmp_path, monkeypatch):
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


def test_store_failure_does_not_activate_credentials(tmp_path):
    store = Preferences(tmp_path/'settings.json', vault=Vault())
    store.write = lambda data: (_ for _ in ()).throw(OSError('disk full'))
    with pytest.raises(OSError):
        store.save_credential('pinnodds', {'PINNODDS_API_KEY': 'secret'}, '')
    assert not store.vault.values
    assert not store.path.exists()


def test_startup_rereads_when_a_credential_is_replaced_mid_load(tmp_path, monkeypatch):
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


def test_verification_choices_and_cross_field_validation(tmp_path, monkeypatch):
    store = Preferences(tmp_path/'settings.json', vault=Vault())
    monkeypatch.setenv('MIN_HOLD_TIME_SECONDS', '5')
    with pytest.raises(ValueError, match='Maximum hold'):
        store.save({'MAX_HOLD_TIME_SECONDS': 4}, '')
    assert not store.path.exists()
    saved = store.save({'BETFAIR_ODDS_VERIFICATION_MODE': 'enforce', 'PINNODDS_REST_VERIFICATION_ENABLED': ''}, '')
    assert saved['values']['PINNODDS_REST_VERIFICATION_ENABLED'] == ''
    assert store.public()['values']['BETFAIR_ODDS_VERIFICATION_MODE'] == 'enforce'


@pytest.mark.asyncio
async def test_operator_api_auth_revision_and_engine_failures(tmp_path):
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
async def test_resume_does_not_clear_risk_or_readiness_blocks(monkeypatch):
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
async def test_connection_save_is_masked_and_tests_are_rate_limited(tmp_path, monkeypatch):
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


def test_saved_configuration_starts_paused():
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


def test_save_stores_only_supplied_overrides_and_reset_restores_environment(tmp_path, monkeypatch):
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


def test_replacing_or_removing_a_credential_deletes_the_old_secret(tmp_path):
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
async def test_remove_connection_api_is_audited(tmp_path):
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


@pytest.mark.asyncio
async def test_settings_control_reuses_a_supplied_command_id_and_reports_unread_results(tmp_path):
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
