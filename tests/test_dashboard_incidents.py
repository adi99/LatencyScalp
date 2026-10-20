import json
from uuid import uuid4
from types import SimpleNamespace

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from src.dashboard.incidents import observations, diagnostic_bundle
from src.dashboard.operations import Journal
from src.dashboard.preferences import Preferences
from src.dashboard.settings_evidence import loaded_values
from src.dashboard.server import create_app
from tests.dashboard_session import login, admin_store


def test_configuration_history_is_atomic_and_excludes_sensitive_values(tmp_path):
    store = Preferences(tmp_path / 'settings.json')
    first = store.save({'MIN_EDGE_THRESHOLD': .05, 'KALSHI_ORDER_GROUP_ID': 'account-private'}, '')
    second = store.save({'MIN_EDGE_THRESHOLD': .06}, first['revision'])
    final = store.save({}, second['revision'], ['MIN_EDGE_THRESHOLD'])
    history = store.public()['history']
    assert 'account-private' not in json.dumps(history)
    assert history[0]['sensitive_settings_changed']
    assert history[1]['changes'] == [{'key': 'MIN_EDGE_THRESHOLD', 'before': .05, 'after': .06, 'reset': False}]
    assert history[2]['changes'][0]['reset'] is True
    assert history[2]['revision'] == final['revision']
    with pytest.raises(ValueError):
        store.save({'MIN_EDGE_THRESHOLD': .07}, first['revision'])
    assert store.public()['history'] == history
    assert loaded_values(SimpleNamespace(MIN_EDGE_THRESHOLD=.05, POLYMARKET_PRIVATE_KEY='hidden', KALSHI_SUBACCOUNT=2)) == {'MIN_EDGE_THRESHOLD': .05}


def test_incidents_record_transitions_without_duplicates_or_false_offline_recovery(tmp_path):
    journal = Journal(tmp_path / 'ops.db')
    status = {'trading_venues': 'polymarket', 'polymarket_feed_connected': False,
              'book_evidence': {'polymarket': {'markets': 2, 'stale': 2}},
              'ready': False, 'trading_mode': 'paused', 'reconciliation': {'status': 'expected_lag'}}
    journal.observe_incidents(observations(status))
    count = journal.incidents()['retained_events']
    journal.observe_incidents(observations(status))
    assert journal.incidents()['retained_events'] == count
    status['polymarket_feed_connected'] = True
    journal.observe_incidents(observations(status))
    latest = journal.incidents()['events'][0]
    assert latest['code'] == 'feed' and latest['recovery'] == 'Recovered'
    assert next(r for r in journal.incidents()['current'] if r['venue'] == 'polymarket' and r['code'] == 'books')['state'] == 'blocked'
    journal.observe_incidents(observations(None))
    assert not any(e['recovery'] == 'Recovered' for e in journal.incidents()['events'] if e['id'] > latest['id'])
    # Durable history survives reopening the operator journal.
    assert Journal(tmp_path / 'ops.db').incidents()['retained_events'] == journal.incidents()['retained_events']


def test_incident_collection_does_not_contend_with_session_audits():
    from concurrent.futures import ThreadPoolExecutor
    journal = Journal(':memory:')
    try:
        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = [pool.submit(journal.observe_incidents, observations(None)) for _ in range(12)]
            futures += [pool.submit(journal.audit, 'session:test', 'session.login', 'accepted') for _ in range(12)]
            for future in futures:
                future.result()
        assert journal.activity()['total'] == 12
        assert journal.incidents()['retained_events'] == len(observations(None))
    finally:
        journal.anchor.close()


def test_diagnostic_export_excludes_free_text_and_invalid_settings():
    secret = 'sensitive-secret-path'
    bundle = diagnostic_bundle({'revision': 'a' * 32,
        'values': {'MIN_EDGE_THRESHOLD': .06, 'POLYMARKET_PRIVATE_KEY': secret, 'KALSHI_ORDER_GROUP_ID': secret},
        'history': [{'revision': 'b' * 32, 'changes': [{'key': 'POLYMARKET_WALLET_ADDRESS', 'after': secret}]}]},
        {'current': [], 'events': []}, [{'id': str(uuid4()), 'action': 'pause', 'state': 'requested', 'mode': 'live',
            'message': secret, 'actor': secret, 'revision': secret, 'created_at': secret}])
    assert secret not in json.dumps(bundle)
    assert bundle['settings'] == {'MIN_EDGE_THRESHOLD': .06}
    assert bundle['commands'][0]['state'] == 'requested'
    assert bundle['commands'][0]['revision'] is None


@pytest.mark.asyncio
async def test_settings_loaded_values_and_diagnostic_download_are_authenticated(tmp_path):
    store = Preferences(tmp_path / 'settings.json')
    store.save({'MIN_EDGE_THRESHOLD': .06}, '')
    async def status(request):
        return web.json_response({'dashboard_revision': 'a' * 32, 'operating_mode': 'live', 'trading_mode': 'paused',
            'loaded_settings': {'MIN_EDGE_THRESHOLD': .05, 'API_KEY': 'secret'},
            'positions': [{}, {}], 'orders': [{}], 'risk': {'uncertain_orders': 1}})
    engine = web.Application()
    engine.router.add_get('/status', status)
    async with TestServer(engine) as control:
        app = create_app(SimpleNamespace(), admin_store('test-token'), preferences=store, journal=Journal(tmp_path / 'ops.db'),
                         control_url=str(control.make_url('')).rstrip('/'), control_token='control')
        async with TestClient(TestServer(app)) as client:
            assert (await client.get('/api/diagnostics')).status == 401
            assert (await client.get('/api/incidents')).status == 401
            await login(client, 'test-token')
            settings = await (await client.get('/api/settings')).json()
            assert settings['loaded_values'] == {'MIN_EDGE_THRESHOLD': .05}
            assert settings['restart']['positions'] == 2
            assert settings['restart']['uncertain_orders'] == 1
            response = await client.get('/api/diagnostics')
            assert response.status == 200 and 'attachment' in response.headers['Content-Disposition']
            data = await response.json()
            assert data['loaded_revision'] == 'a' * 32 and data['saved_revision'] == store.revision()
            assert 'secret' not in json.dumps(data)
