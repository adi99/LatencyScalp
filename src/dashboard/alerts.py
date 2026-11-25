"""Persistent, at-least-once alerts, monitored by the independent supervisor.

Alert codes come from the engine's /status (and the supervisor's own checks).
Each change is queued and persisted before delivery is attempted, then sent to
every configured channel: the HTTPS webhook (ALERT_WEBHOOK_URL), Telegram and
ntfy (saved in Setup → Connections). Delivery is tracked per channel, so a
failing channel is retried without re-sending to the others.

Per-alert rules (alert_catalog.AlertRules) can mute an alert or hold it until
it has lasted a while; a held alert that clears in time is never sent, and its
"resolved" is sent only when its "critical" was. Messages carry the code, the
catalog title, severity and runbook, never details (they may contain secrets).
"""
import asyncio
import json
import logging
import time
import uuid
from urllib.parse import urlsplit
from aiohttp import ClientSession, ClientTimeout
from .alert_catalog import describe, message
from .process import write_state

logger = logging.getLogger(__name__)

NTFY_PRIORITY = {'urgent': '5', 'warning': '4', 'info': '3'}


def https_url(url, name):
    parsed = urlsplit(url or '')
    if parsed.scheme != 'https' or not parsed.hostname or parsed.username or parsed.password or parsed.fragment:
        raise ValueError(f'{name} must be an HTTPS URL without embedded credentials or fragment')
    return url


async def send_telegram(credentials, text):
    token, chat = credentials['TELEGRAM_BOT_TOKEN'], credentials['TELEGRAM_CHAT_ID']
    async with ClientSession(timeout=ClientTimeout(total=10)) as client:
        async with client.post(f'https://api.telegram.org/bot{token}/sendMessage',
                               json={'chat_id': chat, 'text': text, 'disable_web_page_preview': True},
                               allow_redirects=False) as response:
            if not 200 <= response.status < 300:
                raise RuntimeError(f'Telegram rejected delivery (HTTP {response.status})')


async def send_ntfy(credentials, text, *, title='LatencyScalp', priority='3', event_id=None):
    url = https_url(credentials['NTFY_TOPIC_URL'], 'The ntfy topic URL')
    headers = {'Title': title.encode('ascii', 'replace').decode(), 'Priority': priority, 'Tags': 'chart_with_upwards_trend'}
    if credentials.get('NTFY_TOKEN'):
        headers['Authorization'] = 'Bearer ' + credentials['NTFY_TOKEN']
    if event_id:
        headers['X-Message-Id'] = event_id
    async with ClientSession(timeout=ClientTimeout(total=10)) as client:
        async with client.post(url, data=text.encode('utf-8'), headers=headers, allow_redirects=False) as response:
            if not 200 <= response.status < 300:
                raise RuntimeError(f'ntfy rejected delivery (HTTP {response.status})')


class WebhookAlerts:
    def __init__(self, path, url='', token='', *, rules=None, credentials=None):
        """``rules`` is an AlertRules (deliver everything at once without it); ``credentials``
        returns {'telegram': {...} | None, 'ntfy': {...} | None} from the saved connections."""
        self.path, self.url, self.token = path, url, token
        self.rules, self.credentials = rules, credentials
        if url:
            https_url(url, 'ALERT_WEBHOOK_URL')
        try:
            self.state = json.loads(path.read_text(encoding='utf8'))
            if not isinstance(self.state.get('active'), list) or not isinstance(self.state.get('pending'), list):
                raise ValueError('Invalid alert state')
        except FileNotFoundError:
            self.state = {'active': [], 'pending': []}
        # State written before rules existed: everything active was already queued.
        self.state.setdefault('since', {code: time.time() for code in self.state['active']})
        self.state.setdefault('notified', list(self.state['active']))
        self.last_error = None
        self.channel_errors = {}

    def save(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        write_state(self.path, self.state)

    def _rule(self, code):
        if self.rules is None:
            return True, 0
        try:
            return self.rules.rule(code)
        except Exception:
            return True, 0  # a broken rules file never mutes an alert

    def _queue(self, code, state, now):
        title, severity, runbook = describe(code)
        self.state['pending'].append({'id': uuid.uuid4().hex, 'code': code, 'state': state, 'observed_at': now,
                                      'title': title, 'severity': severity, 'runbook': runbook, 'delivered': []})

    def observe(self, codes, now=None):
        now = time.time() if now is None else now
        codes = set(codes)
        since, notified = self.state['since'], set(self.state['notified'])
        for code in sorted(codes | set(self.state['active']) | notified):
            if code in codes:
                since.setdefault(code, now)
                deliver, delay = self._rule(code)
                if code not in notified and deliver and now - since[code] >= delay:
                    self._queue(code, 'critical', now)
                    notified.add(code)
            else:
                since.pop(code, None)
                # A held alert that cleared in time was never sent, so neither is its end.
                if code in notified:
                    self._queue(code, 'resolved', now)
                    notified.discard(code)
        self.state['active'] = sorted(codes)
        self.state['notified'] = sorted(notified)
        self.save()  # Persist before attempting delivery. Never drop an undelivered event.

    async def send(self, payload):
        headers = {'Idempotency-Key': payload['id']}
        if self.token:
            headers['Authorization'] = 'Bearer ' + self.token
        body = {k: payload[k] for k in ('id', 'code', 'state', 'observed_at', 'title', 'severity', 'runbook') if k in payload}
        async with ClientSession(timeout=ClientTimeout(total=5)) as client:
            async with client.post(self.url, json=body, headers=headers, allow_redirects=False) as response:
                if not 200 <= response.status < 300:
                    raise RuntimeError('Webhook rejected delivery')

    async def channels(self):
        """Configured channels as (name, sender); saved connections are read once per delivery pass."""
        found = []
        if self.url:
            found.append(('webhook', self.send))
        if self.credentials is not None:
            try:
                saved = await asyncio.to_thread(self.credentials) or {}
            except Exception:
                saved = {}
                self.channel_errors['connections'] = 'Saved alert connections could not be read from the credential store'
            telegram, ntfy = saved.get('telegram'), saved.get('ntfy')
            if telegram:
                found.append(('telegram', lambda event, c=telegram: send_telegram(c, message(event))))
            if ntfy:
                found.append(('ntfy', lambda event, c=ntfy: send_ntfy(
                    c, message(event), title=('Resolved: ' if event['state'] == 'resolved' else '') + describe(event['code'])[0],
                    priority='3' if event['state'] == 'resolved' else NTFY_PRIORITY[describe(event['code'])[1]],
                    event_id=event['id'])))
        return found

    async def deliver(self):
        channels = await self.channels()
        if not channels:
            return
        # Limit each poll's work; retry the same event ID after an ambiguous response.
        for _ in range(min(5, len(self.state['pending']))):
            event = self.state['pending'][0]
            delivered = event.setdefault('delivered', [])
            failure = None
            for name, sender in channels:
                if name in delivered:
                    continue
                try:
                    await sender(event)
                except Exception as error:
                    failure = failure or error
                    self.channel_errors[name] = f'{name} delivery failed; it will be retried'
                    continue
                self.channel_errors.pop(name, None)
                delivered.append(name)
                self.save()
            if failure is not None:
                raise failure
            self.state['pending'].pop(0)
            self.save()

    def status(self):
        return {'active': list(self.state['active']), 'pending': len(self.state['pending']),
                'error': self.last_error, 'channel_errors': dict(self.channel_errors)}

    async def monitor(self, supervisor):
        while True:
            try:
                try:
                    status = await supervisor.engine()
                    codes = {a['code'] for a in status.get('alerts', []) if isinstance(a, dict) and a.get('code')}
                    health = status.get('feeds', {}).get('pinnodds_health') or {}
                    if health.get('state') in ('expired', 'unknown', 'degraded'):
                        codes.add('pinnodds_health_' + health['state'])
                except Exception:
                    process = await asyncio.to_thread(supervisor.process_state)
                    codes = set(self.state['active'])
                    if process.get('lock_held') or process.get('state') == 'failed':
                        codes.add('engine_unreachable')
                await asyncio.to_thread(self.observe, codes)
                await self.deliver()
                self.last_error = None
            except Exception:
                # No URL, response body or exception text in logs (webhooks often contain secrets).
                self.last_error = 'Alert persistence or delivery failed; pending events will retry'
                logger.error(self.last_error)
            await asyncio.sleep(10)
