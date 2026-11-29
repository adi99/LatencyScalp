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
import hashlib
import json
import logging
import re
import time
import uuid
from urllib.parse import urlsplit
from aiohttp import ClientSession, ClientTimeout
from .alert_catalog import describe, message
from .process import write_state

logger = logging.getLogger(__name__)

NTFY_PRIORITY = {'urgent': '5', 'warning': '4', 'info': '3'}
# An alert nobody could be told about for this long (no channel, or every channel failing)
# is dropped if its problem has since cleared; if it is still active it is sent, dated.
STALE_ALERT_SECONDS = 6 * 3600
# Messages say how long ago the alert was raised once delivery is this late.
LATE_NOTE_SECONDS = 120


class TelegramError(RuntimeError):
    """Telegram refused a message; ``description`` is Telegram's own reason."""

    def __init__(self, status, description, retry_after=None):
        super().__init__(f'Telegram rejected delivery (HTTP {status}): {description}')
        self.status, self.description, self.retry_after = status, description, retry_after

    @property
    def permanent(self):
        """Retrying cannot help until the token or chat ID changes (bad token, unknown chat, bot blocked)."""
        return self.status in (401, 403, 404) or (
            self.status == 400 and any(text in self.description.lower()
                                       for text in ('chat not found', 'chat_id is empty', 'peer_id_invalid')))


def ago(seconds):
    """Rounded age for a message: '4 min', '3 h', '2 days'."""
    if seconds < 3600:
        return f'{max(1, round(seconds / 60))} min'
    if seconds < 2 * 86400:
        return f'{round(seconds / 3600)} h'
    return f'{round(seconds / 86400)} days'


def quiet(event):
    """Only urgent problems make the phone sound; warnings, info and 'resolved' arrive silently."""
    return event['state'] == 'resolved' or describe(event['code'])[1] != 'urgent'


def https_url(url, name):
    parsed = urlsplit(url or '')
    if parsed.scheme != 'https' or not parsed.hostname or parsed.username or parsed.password or parsed.fragment:
        raise ValueError(f'{name} must be an HTTPS URL without embedded credentials or fragment')
    return url


async def telegram_error(response):
    """A TelegramError from a refused Bot API response ({"ok": false, "description", "parameters"})."""
    try:
        data = await response.json(content_type=None)
    except Exception:
        data = None
    data = data if isinstance(data, dict) else {}
    description = str(data.get('description') or f'HTTP {response.status}')[:200]
    parameters = data.get('parameters') if isinstance(data.get('parameters'), dict) else {}
    retry_after = parameters.get('retry_after')
    retry_after = retry_after if isinstance(retry_after, (int, float)) and not isinstance(retry_after, bool) else None
    return TelegramError(response.status, description, retry_after)


TELEGRAM_TOKEN = re.compile(r'\d{5,15}:[A-Za-z0-9_-]{30,64}')


def telegram_token(value):
    """A BotFather bot token (``123456789:AA...``), stripped; anything else never reaches a URL."""
    token = str(value or '').strip()
    if not TELEGRAM_TOKEN.fullmatch(token):
        raise ValueError('That is not a Telegram bot token. Copy it from @BotFather; it looks like 123456789:AA…')
    return token


async def telegram_chats(token):
    """Chats that recently messaged the bot, newest first: [{'id', 'name', 'type'}].

    Reads the bot's pending updates without an ``offset``, so nothing is marked as
    handled and the same chats are found again on the next try.
    """
    token = telegram_token(token)
    async with ClientSession(timeout=ClientTimeout(total=10)) as client:
        async with client.get(f'https://api.telegram.org/bot{token}/getUpdates', params={'limit': '100'},
                              allow_redirects=False) as response:
            if response.status in (401, 404):
                raise ValueError('Telegram rejected the bot token. Copy it again from @BotFather.')
            if response.status == 409:
                raise ValueError('This bot has a webhook set, so its messages cannot be read here. Remove the '
                                 'webhook (deleteWebhook) or enter the chat ID yourself.')
            if not 200 <= response.status < 300:
                raise ValueError(f'Telegram did not answer (HTTP {response.status}). Try again shortly.')
            data = await response.json(content_type=None)
    chats = {}
    for update in reversed(data.get('result') or [] if isinstance(data, dict) else []):
        if not isinstance(update, dict):
            continue
        for kind in ('message', 'edited_message', 'channel_post', 'my_chat_member', 'chat_member'):
            item = update.get(kind)
            chat = item.get('chat') if isinstance(item, dict) else None
            if not isinstance(chat, dict) or chat.get('id') is None:
                continue
            key = str(chat['id'])
            if key not in chats:
                name = chat.get('title') or ' '.join(
                    str(part) for part in (chat.get('first_name'), chat.get('last_name')) if part)
                chats[key] = {'id': key, 'name': name or chat.get('username') or key, 'type': str(chat.get('type') or '')}
    return list(chats.values())


async def send_telegram(credentials, text, *, silent=False):
    """Send one message; ``silent`` delivers it without a sound (Telegram's disable_notification)."""
    token, chat = credentials['TELEGRAM_BOT_TOKEN'], credentials['TELEGRAM_CHAT_ID']
    async with ClientSession(timeout=ClientTimeout(total=10)) as client:
        async with client.post(f'https://api.telegram.org/bot{token}/sendMessage',
                               json={'chat_id': chat, 'text': text, 'disable_web_page_preview': True,
                                     'disable_notification': bool(silent)},
                               allow_redirects=False) as response:
            if not 200 <= response.status < 300:
                raise await telegram_error(response)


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
        # Channels found on the last delivery pass (every 10 s), for status without a credential read.
        self.channel_names = ['webhook'] if url else []
        # Telegram refused for good (bad token, unknown chat, bot blocked): paused until its
        # saved token or chat ID changes, so the queue is not held by a channel that cannot work.
        self.paused = {}
        # Earliest next attempt per channel, from Telegram's retry_after on HTTP 429.
        self.retry_at = {}
        self._fingerprints = {}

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
            names = [name for name, _ in found]
            if telegram:
                names.append('telegram')
                fingerprint = hashlib.sha256(
                    f"{telegram.get('TELEGRAM_BOT_TOKEN')}\0{telegram.get('TELEGRAM_CHAT_ID')}".encode()).hexdigest()
                self._fingerprints['telegram'] = fingerprint
                if self.paused.get('telegram') not in (None, fingerprint):
                    # New token or chat ID saved: try again.
                    self.paused.pop('telegram')
                    self.channel_errors.pop('telegram', None)
                if 'telegram' not in self.paused:
                    found.append(('telegram', lambda event, c=telegram: send_telegram(
                        c, self.text(event), silent=quiet(event))))
            if ntfy:
                names.append('ntfy')
                found.append(('ntfy', lambda event, c=ntfy: send_ntfy(
                    c, self.text(event), title=('Resolved: ' if event['state'] == 'resolved' else '') + describe(event['code'])[0],
                    priority='3' if event['state'] == 'resolved' else NTFY_PRIORITY[describe(event['code'])[1]],
                    event_id=event['id'])))
            self.channel_names = names
        else:
            self.channel_names = [name for name, _ in found]
        return found

    @staticmethod
    def text(event, now=None):
        """The chat message, dated when it is delivered late."""
        now = time.time() if now is None else now
        late = now - float(event.get('observed_at') or now)
        return message(event) + (f'\nRaised {ago(late)} ago' if late >= LATE_NOTE_SECONDS else '')

    def prune(self, now=None):
        """Drop queued alerts nobody needs any more; returns how many were dropped.

        - A problem raised and cleared before either message reached any channel:
          both are dropped (nothing to act on).
        - An alert undelivered for STALE_ALERT_SECONDS whose problem has cleared is
          dropped with its "resolved"; one still active is kept and sent, dated.
        """
        now = time.time() if now is None else now
        pending, active = self.state['pending'], set(self.state['active'])
        drop = set()
        for i, event in enumerate(pending):
            if event['state'] != 'critical' or event.get('delivered') or i in drop:
                continue
            later = next((j for j in range(i + 1, len(pending)) if pending[j]['code'] == event['code']
                          and pending[j]['state'] == 'resolved' and not pending[j].get('delivered')), None)
            stale = now - float(event.get('observed_at') or now) >= STALE_ALERT_SECONDS
            if later is not None:
                drop |= {i, later}
            elif stale and event['code'] not in active:
                drop.add(i)
        if drop:
            self.state['pending'] = [event for i, event in enumerate(pending) if i not in drop]
            self.save()
        return len(drop)

    async def deliver(self):
        self.prune()
        channels = await self.channels()
        if not channels:
            return
        # Limit each poll's work; retry the same event ID after an ambiguous response.
        for _ in range(min(5, len(self.state['pending']))):
            event = self.state['pending'][0]
            delivered = event.setdefault('delivered', [])
            failure = None
            for name, sender in channels:
                if name in delivered or name in self.paused:
                    continue
                if time.monotonic() < self.retry_at.get(name, 0):
                    failure = failure or RuntimeError(f'{name} is rate limited')
                    continue
                try:
                    await sender(event)
                except TelegramError as error:
                    if error.permanent:
                        # Retrying cannot help: stop holding the queue for this channel.
                        self.paused[name] = self._fingerprints.get(name, '')
                        self.channel_errors[name] = (f'Telegram: {error.description}. Fix the bot token or chat ID '
                                                     'under Setup → Connections; alerts resume once it changes.')
                        continue
                    if error.retry_after is not None:
                        self.retry_at[name] = time.monotonic() + error.retry_after
                    self.channel_errors[name] = f'Telegram: {error.description}; it will be retried'
                    failure = failure or error
                    continue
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
