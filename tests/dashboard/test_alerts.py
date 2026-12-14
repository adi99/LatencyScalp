"""Alert delivery: hold and mute rules, per-channel retries, Telegram and ntfy."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4
import json

from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
import pytest

from src.dashboard import alerts as alerts_module, alert_catalog
from src.dashboard.alert_catalog import AlertRules, describe, message
from src.dashboard.alerts import WebhookAlerts
from src.dashboard.incidents import observations, diagnostic_bundle
from src.dashboard.operations import Journal
from src.dashboard.preferences import Preferences
from src.dashboard.server import create_app
from src.dashboard.settings_evidence import loaded_values
from tests.dashboard_session import login, admin_store


def _alerts(tmp_path, rules=None, credentials=None, url=''):
    return WebhookAlerts(tmp_path / 'alerts.json', url, rules=rules, credentials=credentials)


def test_a_held_alert_is_sent_only_once_it_lasts_and_never_if_it_clears_first(tmp_path):
    rules = AlertRules(tmp_path / 'rules.json')
    rules.save({'pipeline_latency': {'deliver': True, 'delay_seconds': 300}})
    alerts = _alerts(tmp_path, rules)
    alerts.observe({'pipeline_latency'}, now=1000)
    alerts.observe({'pipeline_latency'}, now=1200)
    assert alerts.state['pending'] == []
    alerts.observe(set(), now=1250)  # cleared in time: no critical, so no resolved either
    assert alerts.state['pending'] == []
    alerts.observe({'pipeline_latency'}, now=2000)
    alerts.observe({'pipeline_latency'}, now=2300)
    (event,) = alerts.state['pending']
    assert (event['code'], event['state'], event['severity']) == ('pipeline_latency', 'critical', 'warning')
    assert event['title'] and event['runbook'] and event['delivered'] == []
    alerts.observe(set(), now=2400)
    assert alerts.state['pending'][-1]['state'] == 'resolved'


def test_a_muted_alert_is_not_sent_and_state_written_before_rules_still_resolves(tmp_path):
    rules = AlertRules(tmp_path / 'rules.json')
    rules.save({'portfolio_loss_cooldown': {'deliver': False}})
    alerts = _alerts(tmp_path, rules)
    alerts.observe({'portfolio_loss_cooldown'})
    assert alerts.state['pending'] == []

    path = tmp_path / 'old.json'
    path.write_text(json.dumps({'active': ['disk_space_exhaustion'], 'pending': []}))
    old = WebhookAlerts(path)
    old.observe(set())
    assert [e['state'] for e in old.state['pending']] == ['resolved']


@pytest.mark.asyncio
async def test_each_channel_is_retried_on_its_own(tmp_path):
    credentials = Mock(return_value={'telegram': {'TELEGRAM_BOT_TOKEN': 't', 'TELEGRAM_CHAT_ID': '1'}, 'ntfy': None})
    alerts = _alerts(tmp_path, credentials=credentials, url='https://alerts.example/hook')
    alerts.send = AsyncMock()
    telegram = AsyncMock(side_effect=[RuntimeError('down'), None])
    original = alerts_module.send_telegram
    alerts_module.send_telegram = telegram
    try:
        alerts.observe({'disk_space_exhaustion'})
        with pytest.raises(RuntimeError):
            await alerts.deliver()
        assert alerts.state['pending'][0]['delivered'] == ['webhook'] and 'telegram' in alerts.channel_errors
        await alerts.deliver()
    finally:
        alerts_module.send_telegram = original
    assert alerts.send.await_count == 1 and telegram.await_count == 2  # the webhook is not sent twice
    assert alerts.state['pending'] == [] and alerts.channel_errors == {}
    assert telegram.await_args.args[1].startswith('🔴 URGENT: Disk space')


@pytest.mark.asyncio
async def test_unreadable_saved_channels_are_reported_and_retried(tmp_path):
    alerts = _alerts(tmp_path, credentials=Mock(side_effect=RuntimeError('vault locked')))
    alerts.observe({'disk_space_exhaustion'})
    await alerts.deliver()
    assert len(alerts.state['pending']) == 1 and 'connections' in alerts.channel_errors


class _Post:
    def __init__(self, status=200):
        self.calls, self.status = [], status

    def __call__(self, url, **kwargs):
        self.calls.append((url, kwargs))
        outer = self

        class Response:
            status = outer.status

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False
        return Response()


def _session(monkeypatch, post):
    class Session:
        def __init__(self, **kwargs):
            self.post = post

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False
    monkeypatch.setattr(alerts_module, 'ClientSession', Session)


@pytest.mark.asyncio
async def test_telegram_and_ntfy_messages_never_follow_redirects(monkeypatch):
    post = _Post()
    _session(monkeypatch, post)
    await alerts_module.send_telegram({'TELEGRAM_BOT_TOKEN': 'abc', 'TELEGRAM_CHAT_ID': '42'}, 'hello')
    await alerts_module.send_ntfy({'NTFY_TOPIC_URL': 'https://ntfy.sh/topic', 'NTFY_TOKEN': 'tk'}, 'hello',
                                  title='Disk space', priority='5', event_id='e1')
    (telegram_url, telegram), (ntfy_url, ntfy) = post.calls
    assert telegram_url == 'https://api.telegram.org/botabc/sendMessage' and telegram['json']['chat_id'] == '42'
    assert ntfy_url == 'https://ntfy.sh/topic' and ntfy['headers']['Priority'] == '5'
    assert ntfy['headers']['Authorization'] == 'Bearer tk' and ntfy['data'] == b'hello'
    assert telegram['allow_redirects'] is ntfy['allow_redirects'] is False
    post.status = 401
    with pytest.raises(RuntimeError, match='401'):
        await alerts_module.send_telegram({'TELEGRAM_BOT_TOKEN': 'abc', 'TELEGRAM_CHAT_ID': '42'}, 'x')
    with pytest.raises(ValueError):
        await alerts_module.send_ntfy({'NTFY_TOPIC_URL': 'http://ntfy.sh/topic'}, 'x')


@pytest.mark.asyncio
async def test_status_names_the_channels_found_on_the_last_delivery_pass(tmp_path):
    alerts = _alerts(tmp_path)
    assert alerts.channel_names == []
    alerts.credentials = Mock(return_value={'telegram': {'TELEGRAM_BOT_TOKEN': 't', 'TELEGRAM_CHAT_ID': '1'}, 'ntfy': None})
    await alerts.channels()
    assert alerts.channel_names == ['telegram']  # Telegram alone counts as set up; no webhook needed
    with_webhook = _alerts(tmp_path, url='https://alerts.example/hook')
    assert with_webhook.channel_names == ['webhook']


# --- Telegram "Find my chat" ---------------------------------------------------------

TOKEN = '123456789:AAHxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx'


class _Get:
    def __init__(self, status=200, payload=None):
        self.calls, self.status, self.payload = [], status, payload

    def __call__(self, url, **kwargs):
        self.calls.append((url, kwargs))
        outer = self

        class Response:
            status = outer.status

            async def json(self, content_type=None):
                return outer.payload

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False
        return Response()


def _get_session(monkeypatch, get):
    class Session:
        def __init__(self, **kwargs):
            self.get = get

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False
    monkeypatch.setattr(alerts_module, 'ClientSession', Session)


@pytest.mark.asyncio
async def test_find_my_chat_lists_each_chat_that_messaged_the_bot_newest_first(monkeypatch):
    updates = {'ok': True, 'result': [
        {'update_id': 1, 'message': {'chat': {'id': 42, 'type': 'private', 'first_name': 'Adi', 'username': 'adi'}}},
        {'update_id': 2, 'my_chat_member': {'chat': {'id': -100777, 'type': 'supergroup', 'title': 'Bot alerts'}}},
        {'update_id': 3, 'message': {'chat': {'id': 42, 'type': 'private', 'first_name': 'Adi'}}},
        {'update_id': 4, 'message': 'not a dict'},
    ]}
    get = _Get(payload=updates)
    _get_session(monkeypatch, get)
    chats = await alerts_module.telegram_chats(' ' + TOKEN + ' ')
    assert chats == [{'id': '42', 'name': 'Adi', 'type': 'private'},
                     {'id': '-100777', 'name': 'Bot alerts', 'type': 'supergroup'}]
    (url, kwargs), = get.calls
    assert url == f'https://api.telegram.org/bot{TOKEN}/getUpdates' and kwargs['allow_redirects'] is False
    assert 'offset' not in kwargs['params']  # reading never marks the bot's messages as handled


@pytest.mark.asyncio
@pytest.mark.parametrize('status,match', [(401, 'rejected the bot token'), (404, 'rejected the bot token'),
                                          (409, 'webhook')])
async def test_find_my_chat_explains_telegram_refusals(monkeypatch, status, match):
    _get_session(monkeypatch, _Get(status=status, payload={'ok': False}))
    with pytest.raises(ValueError, match=match):
        await alerts_module.telegram_chats(TOKEN)


@pytest.mark.parametrize('token', ['', 'abc', '123:short', 'https://api.telegram.org/bot123:x', TOKEN + '/x'])
def test_only_botfather_tokens_are_sent_to_telegram(token):
    with pytest.raises(ValueError, match='not a Telegram bot token'):
        alerts_module.telegram_token(token)


# --- Stale alerts, Telegram refusals and quiet messages ----------------------------------


def _event(code, state, observed_at, delivered=None):
    return {'id': f'{code}-{state}-{observed_at}', 'code': code, 'state': state, 'observed_at': observed_at,
            'title': code, 'severity': 'urgent', 'runbook': 'r', 'delivered': delivered or []}


def test_alerts_raised_and_cleared_before_anyone_was_told_are_dropped(tmp_path):
    alerts = _alerts(tmp_path)
    now = 1_000_000.0
    alerts.state.update(active=['disk_space_exhaustion'], pending=[
        _event('engine_unreachable', 'critical', now - 60), _event('engine_unreachable', 'resolved', now - 30),
        _event('pipeline_latency', 'critical', now - 7 * 3600),           # stale and cleared: dropped
        _event('disk_space_exhaustion', 'critical', now - 7 * 3600),      # stale but still active: kept
        _event('reconciliation_mismatch', 'critical', now - 7 * 3600, ['webhook']),  # already told someone: kept
    ])
    assert alerts.prune(now) == 3
    assert [e['code'] for e in alerts.state['pending']] == ['disk_space_exhaustion', 'reconciliation_mismatch']
    text = WebhookAlerts.text(alerts.state['pending'][0], now)
    assert text.endswith('Raised 7 h ago') and WebhookAlerts.text(_event('x', 'critical', now - 30), now).endswith('Code: x')


@pytest.mark.asyncio
async def test_a_hopeless_telegram_is_paused_until_its_settings_change(tmp_path):
    saved = {'telegram': {'TELEGRAM_BOT_TOKEN': 't', 'TELEGRAM_CHAT_ID': '1'}, 'ntfy': None}
    alerts = _alerts(tmp_path, credentials=Mock(side_effect=lambda: saved), url='https://alerts.example/hook')
    alerts.send = AsyncMock()
    telegram = AsyncMock(side_effect=alerts_module.TelegramError(400, 'Bad Request: chat not found'))
    original = alerts_module.send_telegram
    alerts_module.send_telegram = telegram
    try:
        alerts.observe({'disk_space_exhaustion'})
        await alerts.deliver()  # the webhook still gets it; Telegram does not hold the queue
        assert alerts.state['pending'] == [] and 'chat not found' in alerts.channel_errors['telegram']
        alerts.observe(set())
        await alerts.deliver()
        assert telegram.await_count == 1  # paused: not tried again with the same settings
        saved['telegram'] = {'TELEGRAM_BOT_TOKEN': 't', 'TELEGRAM_CHAT_ID': '2'}
        telegram.side_effect = None
        alerts.observe({'disk_space_exhaustion'})
        await alerts.deliver()
        assert telegram.await_count == 2 and 'telegram' not in alerts.channel_errors
        assert alerts.channel_names == ['webhook', 'telegram']
    finally:
        alerts_module.send_telegram = original


@pytest.mark.asyncio
async def test_telegram_rate_limits_wait_for_retry_after(tmp_path, monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(alerts_module.time, 'monotonic', lambda: clock[0])
    alerts = _alerts(tmp_path, credentials=Mock(return_value={'telegram': {'TELEGRAM_BOT_TOKEN': 't', 'TELEGRAM_CHAT_ID': '1'}}))
    telegram = AsyncMock(side_effect=[alerts_module.TelegramError(429, 'Too Many Requests: retry after 30', 30), None])
    monkeypatch.setattr(alerts_module, 'send_telegram', telegram)
    alerts.observe({'disk_space_exhaustion'})
    with pytest.raises(alerts_module.TelegramError):
        await alerts.deliver()
    with pytest.raises(RuntimeError, match='rate limited'):
        await alerts.deliver()  # 10 s later: still inside Telegram's 30 s
    assert telegram.await_count == 1
    clock[0] += 31
    await alerts.deliver()
    assert telegram.await_count == 2 and alerts.state['pending'] == []


@pytest.mark.asyncio
async def test_only_urgent_alerts_make_a_sound(monkeypatch):
    assert not alerts_module.quiet({'code': 'disk_space_exhaustion', 'state': 'critical'})
    assert alerts_module.quiet({'code': 'pipeline_latency', 'state': 'critical'})
    assert alerts_module.quiet({'code': 'disk_space_exhaustion', 'state': 'resolved'})
    post = _Post()
    _session(monkeypatch, post)
    await alerts_module.send_telegram({'TELEGRAM_BOT_TOKEN': 'abc', 'TELEGRAM_CHAT_ID': '42'}, 'x', silent=True)
    assert post.calls[0][1]['json']['disable_notification'] is True


@pytest.mark.asyncio
async def test_telegram_refusals_carry_telegrams_reason(monkeypatch):
    class Refused:
        status = 403

        async def json(self, content_type=None):
            return {'ok': False, 'error_code': 403, 'description': 'Forbidden: bot was blocked by the user'}
    error = await alerts_module.telegram_error(Refused())
    assert error.permanent and 'blocked' in str(error)
    assert not alerts_module.TelegramError(429, 'Too Many Requests', 5).permanent
    assert alerts_module.TelegramError(400, 'Bad Request: chat not found').permanent


# Alert catalog

def test_every_engine_alert_code_has_a_runbook():
    import ast
    import inspect
    import main

    source = ast.parse(inspect.getsource(main.LatencyBot))
    codes = set()
    for node in ast.walk(source):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == 'alert':
            code = node.args[1]
            assert isinstance(code, ast.Constant) and isinstance(code.value, str)
            codes.add(code.value)
    assert codes and codes <= set(alert_catalog.CATALOG), codes - set(alert_catalog.CATALOG)
    for code, (title, severity, runbook) in alert_catalog.CATALOG.items():
        assert title and severity in alert_catalog.SEVERITIES and len(runbook) > 40


def test_unknown_codes_still_get_a_title_and_advice():
    title, severity, runbook = describe('brand_new_problem')
    assert (title, severity) == ('Brand new problem', 'warning') and 'engine log' in runbook


def test_messages_lead_with_severity_title_and_what_to_do():
    text = message({'code': 'disk_space_exhaustion', 'state': 'critical'})
    assert text.startswith('🔴 URGENT: Disk space is running out\nWhat to do: Free space')
    assert message({'code': 'disk_space_exhaustion', 'state': 'resolved'}).startswith('✅ Resolved: Disk space')


def test_rules_are_validated_saved_and_a_broken_file_mutes_nothing(tmp_path):
    rules = AlertRules(tmp_path / 'rules.json')
    assert rules.rule('pipeline_latency') == (True, 0)
    rules.save({'pipeline_latency': {'deliver': True, 'delay_seconds': 300}, 'portfolio_loss_cooldown': {'deliver': False}})
    assert rules.rule('pipeline_latency') == (True, 300) and rules.rule('portfolio_loss_cooldown') == (False, 0)
    for bad in ({'x': {'deliver': 'yes'}}, {'x': {'delay_seconds': -1}}, {'x': {'delay_seconds': 90000}}, {'x': {'other': 1}}, []):
        with pytest.raises(ValueError):
            rules.save(bad)
    (tmp_path / 'rules.json').write_text('not json')
    assert rules.rule('portfolio_loss_cooldown') == (True, 0)
    recommended = alert_catalog.recommended()
    assert recommended['disk_space_exhaustion']['delay_seconds'] == 0 and recommended['pipeline_latency']['delay_seconds'] == 300


# Dashboard incidents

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
    assert loaded_values(SimpleNamespace(MIN_EDGE_THRESHOLD=.05, PINNODDS_API_KEY='hidden', KALSHI_SUBACCOUNT=2)) == {'MIN_EDGE_THRESHOLD': .05}


def test_incidents_record_transitions_without_duplicates_or_false_offline_recovery(tmp_path):
    journal = Journal(tmp_path / 'ops.db')
    status = {'feeds': {'kalshi_connected': False},
              'book_evidence': {'kalshi': {'markets': 2, 'stale': 2}},
              'ready': False, 'trading_mode': 'paused', 'reconciliation': {'status': 'expected_lag'}}
    journal.observe_incidents(observations(status))
    count = journal.incidents()['retained_events']
    journal.observe_incidents(observations(status))
    assert journal.incidents()['retained_events'] == count
    status['feeds']['kalshi_connected'] = True
    journal.observe_incidents(observations(status))
    latest = journal.incidents()['events'][0]
    assert latest['code'] == 'feed' and latest['recovery'] == 'Recovered'
    assert next(r for r in journal.incidents()['current'] if r['venue'] == 'kalshi' and r['code'] == 'books')['state'] == 'blocked'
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
        'values': {'MIN_EDGE_THRESHOLD': .06, 'PINNODDS_API_KEY': secret, 'KALSHI_ORDER_GROUP_ID': secret},
        'history': [{'revision': 'b' * 32, 'changes': [{'key': 'KALSHI_SUBACCOUNT', 'after': secret}]}]},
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
