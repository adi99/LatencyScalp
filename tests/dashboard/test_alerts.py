"""Alert delivery: hold and mute rules, per-channel retries, Telegram and ntfy."""
import json
from unittest.mock import AsyncMock, Mock

import pytest

from src.dashboard import alerts as alerts_module
from src.dashboard.alert_catalog import AlertRules
from src.dashboard.alerts import WebhookAlerts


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
