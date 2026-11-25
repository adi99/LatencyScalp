"""Esports match review (alias editing) and alert delivery with rules, runbooks, Telegram and ntfy."""
import json
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from src.dashboard import alert_catalog, alerts as alerts_module, match_review
from src.dashboard.alert_catalog import AlertRules, describe, message
from src.dashboard.alerts import WebhookAlerts
from src.dashboard.preferences import Preferences
from src.dashboard.server import create_app
from src.matching.esports_matcher import TeamAliases
from tests.dashboard.queries_helpers import ledger, reader  # noqa: F401 (fixtures)
from tests.dashboard_session import MemoryVault, admin_store, confirm, login
from tests.matching.sportsmeld_matcher_helpers import make_matcher
from tests.matching.test_esports_matcher import STARTS, cs2_game, esport, resolve

PASSWORD = 'correct horse battery staple'


# --- Alias file editing ------------------------------------------------------


def test_aliases_start_a_group_extend_it_and_never_join_two_teams(tmp_path):
    path = tmp_path / 'aliases.json'
    assert match_review.read_groups(path) == []
    assert match_review.add_alias(path, ['Natus Vincere', 'NAVI']) == [['Natus Vincere', 'NAVI']]
    # A third spelling joins the group it shares a name with; a repeat adds nothing.
    assert match_review.add_alias(path, ['NAVI', 'NAVI.GG']) == [['Natus Vincere', 'NAVI', 'NAVI.GG']]
    assert match_review.add_alias(path, ['NAVI', 'Natus Vincere']) == [['Natus Vincere', 'NAVI', 'NAVI.GG']]
    match_review.add_alias(path, ['Ninjas In Pyjamas', 'NIP'])
    with pytest.raises(ValueError, match='different alias groups'):
        match_review.add_alias(path, ['NAVI', 'NIP'])
    # The engine's own loader accepts what was written.
    aliases = TeamAliases(path)
    assert aliases.canonical('nip') == aliases.canonical('ninjasinpyjamas')


@pytest.mark.parametrize('names,error', [
    (['only one'], '2 to 10'), (['G2 Esports', 'G2'], 'already match'), (['DENDELE CS', 'DENDELE'], 'already match'),
    (['ok', '!!!'], 'letters or digits'), (['a' * 101, 'b'], '2 to 10'), ('NAVI', '2 to 10'),
])
def test_invalid_or_unnecessary_aliases_are_refused(tmp_path, names, error):
    with pytest.raises(ValueError, match=error):
        match_review.add_alias(tmp_path / 'aliases.json', names)


def test_an_invalid_file_is_reported_not_overwritten_and_groups_can_be_removed(tmp_path):
    path = tmp_path / 'aliases.json'
    path.write_text('{"version": 2}')
    with pytest.raises(ValueError, match='invalid'):
        match_review.add_alias(path, ['NAVI', 'Natus Vincere'])
    assert path.read_text() == '{"version": 2}'
    path.unlink()
    match_review.add_alias(path, ['NAVI', 'Natus Vincere'])
    with pytest.raises(ValueError, match='Reload'):
        match_review.remove_alias(path, ['Other', 'Group'])
    assert match_review.remove_alias(path, ['NAVI', 'Natus Vincere']) == []


def test_the_alias_path_follows_the_engine_setting(tmp_path, monkeypatch):
    monkeypatch.delenv('ESPORTS_TEAM_ALIASES_FILE', raising=False)
    assert match_review.alias_path(tmp_path) == tmp_path / 'data' / 'esports-team-aliases.json'
    monkeypatch.setenv('ESPORTS_TEAM_ALIASES_FILE', str(tmp_path / 'elsewhere.json'))
    assert match_review.alias_path('/ignored') == tmp_path / 'elsewhere.json'


@pytest.mark.asyncio
async def test_the_matcher_lists_esports_rejections_with_their_candidate_games():
    game = "KXCS2GAME-26NOV211600NAVIALKAA"
    matcher, _, _, _ = make_matcher({"KXCS2GAME": cs2_game(game, ("Natus Vincere", "ALKA"), ("NAVI", "ALKAA"))})
    await resolve(matcher, esport("7", home="NAVI"))
    await resolve(matcher, esport("8", starts=STARTS + timedelta(hours=5), home="Natus Vincere"))
    rows = {row["event_id"]: row for row in matcher.review_rejections()}
    assert rows["7"]["reason"] == "no_match" and rows["7"]["home"] == "NAVI"
    assert rows["7"]["candidates"] == [{"event_ticker": game, "outcomes": ["Natus Vincere", "ALKA"],
                                        "start_time_utc": rows["7"]["candidates"][0]["start_time_utc"], "start_time_exact": True}]
    assert rows["8"]["reason"] == "start_time_mismatch"


# --- Alert catalog and rules ------------------------------------------------


def test_every_engine_alert_code_has_a_runbook():
    import inspect
    import main
    source = inspect.getsource(main.LatencyBot)
    raised = set(__import__('re').findall(r'"([a-z_]+)"\s*,\s*[^)]*\)\s*$|alert\([^,]+,\s*[\'"]([a-z_]+)[\'"]', source, flags=0))
    codes = {code for pair in raised for code in pair if code}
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


# --- Delivery ----------------------------------------------------------------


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


def test_alert_connections_are_saved_securely_but_never_loaded_into_the_engine(tmp_path, monkeypatch):
    from src.dashboard import preferences as module
    store = Preferences(tmp_path / 'prefs.json', vault=MemoryVault())
    with pytest.raises(ValueError, match='HTTPS'):
        store.save_credential('ntfy', {'NTFY_TOPIC_URL': 'https://user:pw@ntfy.sh/t'}, store.revision())
    store.save_credential('ntfy', {'NTFY_TOPIC_URL': 'https://ntfy.sh/t', 'NTFY_TOKEN': 'tk'}, store.revision())
    store.save_credential('telegram', {'TELEGRAM_BOT_TOKEN': 'b', 'TELEGRAM_CHAT_ID': '1'}, store.revision())
    assert store.credential('ntfy') == {'NTFY_TOPIC_URL': 'https://ntfy.sh/t', 'NTFY_TOKEN': 'tk'}
    monkeypatch.setattr(module, 'Preferences', lambda: store)
    for name in ('TELEGRAM_BOT_TOKEN', 'NTFY_TOPIC_URL', 'NTFY_TOKEN'):
        monkeypatch.delenv(name, raising=False)
    module.load_startup_preferences()
    import os
    assert not {'TELEGRAM_BOT_TOKEN', 'NTFY_TOPIC_URL', 'NTFY_TOKEN'} & set(os.environ)


# --- Dashboard API ----------------------------------------------------------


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


@pytest.mark.asyncio
async def test_testing_an_alert_connection_sends_a_test_message(monkeypatch):
    from src.dashboard import product
    sent = AsyncMock()
    monkeypatch.setattr(alerts_module, 'send_telegram', sent)
    result = await product.probe('telegram', {'TELEGRAM_BOT_TOKEN': 'b', 'TELEGRAM_CHAT_ID': '1'})
    assert result['ok'] and 'test' in sent.await_args.args[1].lower()
    monkeypatch.setattr(alerts_module, 'send_ntfy', AsyncMock(side_effect=RuntimeError('ntfy rejected delivery (HTTP 403)')))
    result = await product.probe('ntfy', {'NTFY_TOPIC_URL': 'https://ntfy.sh/t'})
    assert not result['ok'] and 'HTTP 403' in result['message']
