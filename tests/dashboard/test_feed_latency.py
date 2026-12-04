import os
from datetime import datetime, timedelta, timezone

import pytest
from aiohttp.test_utils import TestClient, TestServer

from src.dashboard.feed_latency import report
from src.dashboard.preferences import Preferences, load_startup_preferences
from src.dashboard.queries import LedgerReader
from src.dashboard.server import create_app
from src.storage.ledger import TransactionalLedger
from tests.dashboard_session import admin_store, login


def test_settings_save_and_reset_feed_observer(tmp_path, monkeypatch):
    monkeypatch.setenv('PINNODDS_WS_OBSERVER_ENABLED', 'false')
    settings = Preferences(tmp_path / 'settings.json')
    monkeypatch.setattr('src.dashboard.preferences.Preferences', lambda: settings)
    assert settings.public()['values']['PINNODDS_WS_OBSERVER_ENABLED'] == 'false'
    revision = settings.save({'PINNODDS_WS_OBSERVER_ENABLED': 'true'}, '')['revision']
    assert load_startup_preferences()[0] == revision
    assert os.environ['PINNODDS_WS_OBSERVER_ENABLED'] == 'true'
    monkeypatch.setenv('PINNODDS_WS_OBSERVER_ENABLED', 'false')
    settings.save({}, revision, ['PINNODDS_WS_OBSERVER_ENABLED'])
    assert settings.public()['values']['PINNODDS_WS_OBSERVER_ENABLED'] == 'false'


@pytest.mark.asyncio
async def test_feed_latency_api_requires_login_and_returns_recent_pairs(tmp_path):
    path = tmp_path / 'ledger.db'
    ledger = TransactionalLedger('sqlite+aiosqlite:///' + path.as_posix())
    await ledger.initialize()
    ledger.configure_capture('session', 'config', 'sha')
    now = datetime.now(timezone.utc)
    quote = {'TICKER:yes': {'bid': 40, 'ask': 42}}

    def event(index, lead, when, kind='pinnodds_ws_pair'):
        payload = {'event_id': '42', 'websocket_lead_ms': lead,
                   'websocket': {'kalshi_quotes': quote}, 'sse': {'kalshi_quotes': {}}}
        return {'event_id': str(index), 'event_type': kind, 'source': 'observer',
                'capture_session_id': 'session', 'config_version': 'config', 'code_commit_sha': 'sha',
                'wall_time': when, 'monotonic_ns': index, 'payload': payload, 'normalized': payload}

    await ledger.append_captured_events([
        event(1, 900, now - timedelta(hours=25)),
        event(2, -10, now - timedelta(hours=1)), event(3, 20, now), event(4, 0, now),
        event(5, 1000, now, kind='pinnodds_update'),
    ])
    await ledger.close()

    password = 'test-operator-pass'
    app = create_app(LedgerReader(path), admin_store(password))
    async with TestClient(TestServer(app)) as client:
        assert (await client.get('/api/feed-latency')).status == 401
        assert (await login(client, password)).status == 200
        response = await client.get('/api/feed-latency')
        assert response.status == 200
        result = await response.json()
    assert result['ledger'] == 'live'
    assert result['sample_count'] == 3
    assert result['median_websocket_lead_ms'] == 0
    assert result['websocket_first_count'] == result['sse_first_count'] == 1
    assert [row['websocket_lead_ms'] for row in result['recent']] == [0, 20, -10]
    assert result['recent'][0]['websocket']['kalshi_quotes'] == quote


def test_missing_ledger_reports_an_empty_window(tmp_path):
    assert report(LedgerReader(tmp_path / 'missing.db'))['sample_count'] == 0
