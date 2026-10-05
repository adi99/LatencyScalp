"""Local operator controls: secret isolation, persistence and authoritative admission."""
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
from src.dashboard.preferences import Preferences, validate, load_startup_preferences
from src.dashboard.server import create_app


class Vault:
    def __init__(self): self.values = {}
    def set_password(self, service, name, value): self.values[(service, name)] = value
    def get_password(self, service, name): return self.values.get((service, name))
    def delete_password(self, service, name): self.values.pop((service, name), None)


@pytest.mark.parametrize('values', [
    {'MAX_DAILY_LOSS': float('nan')}, {'MAX_POSITION_SIZE': 1.2},
    {'MAX_POSITION_SIZE': True}, {'MAX_DAILY_LOSS': -1},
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


def test_startup_credentials_use_captured_revision(tmp_path):
    store = Preferences(tmp_path/'settings.json', vault=Vault())
    before = store.save_credential('pinnodds', {'PINNODDS_API_KEY': 'original'}, '')
    store.save_credential('pinnodds', {'PINNODDS_API_KEY': 'replacement'}, before['revision'])
    assert store.credential('pinnodds', data=before)['PINNODDS_API_KEY'] == 'original'
    assert store.credential('pinnodds')['PINNODDS_API_KEY'] == 'replacement'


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
    store = Preferences(tmp_path/'settings.json', vault=Vault())
    calls = []
    state = {'dashboard_revision': '', 'trading_mode': 'active', 'not_ready_reasons': []}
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
    async with TestServer(engine) as server:
        app = create_app(None, 'login', demo=False, preferences=store, control_url=str(server.make_url('')).rstrip('/'), control_token='control-secret')
        async with TestClient(TestServer(app)) as client:
            assert (await client.put('/api/settings', json={})).status == 401
            await client.post('/api/session', json={'token': 'login'})
            assert (await client.post('/api/control/pause', headers={'Origin': 'https://evil.example'})).status == 403
            assert not calls
            assert (await client.post('/api/control/pause')).status == 200
            assert calls == ['/pause']
            assert (await client.post('/api/control/resume')).status == 409
            initial = await (await client.get('/api/settings')).json()
            assert initial['engine_online'] is True
            assert initial['trading_mode'] == 'paused'
            result = await client.put('/api/settings', json={'revision': '', 'values': {'MAX_DAILY_LOSS': 100}})
            assert result.status == 200
            before = len(calls)
            assert (await client.post('/api/control/resume')).status == 409
            assert len(calls) == before
            latest = await (await client.get('/api/settings')).json()
            assert latest['applied_revision'] != latest['revision']
            assert (await client.put('/api/settings', json={'revision': '', 'values': {}})).status == 400
            assert (await client.post('/api/control/kill')).status == 404
            await client.delete('/api/session')
            assert (await client.post('/api/control/pause')).status == 401


@pytest.mark.asyncio
async def test_demo_is_isolated_and_credential_responses_are_redacted(tmp_path):
    store = Preferences(tmp_path/'settings.json', vault=Vault(), demo=True)
    async with TestClient(TestServer(create_app(None, 'demo', demo=True, preferences=store))) as client:
        await client.post('/api/session', json={'token': 'demo'})
        assert (await client.post('/api/control/pause')).status == 200
        assert (await (await client.get('/api/settings')).json())['trading_mode'] == 'paused'
        assert (await client.post('/api/control/resume')).status == 200
        response = await client.put('/api/connections/pinnodds', json={'revision': '', 'values': {'PINNODDS_API_KEY': 'sensitive'}})
        assert response.status == 400
        assert 'sensitive' not in await response.text()
        assert not store.path.exists()
        assert not store.vault.values


@pytest.mark.asyncio
async def test_resume_does_not_clear_risk_or_readiness_blocks(monkeypatch):
    from main import LatencyBot
    from config import Config
    monkeypatch.setattr(Config, 'DASHBOARD_REVISION', '')
    monkeypatch.setattr(Preferences, 'read', lambda self: {'revision': ''})
    bot = object.__new__(LatencyBot)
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
    async with TestClient(TestServer(create_app(None, 'login', preferences=store))) as client:
        await client.post('/api/session', json={'token': 'login'})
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
