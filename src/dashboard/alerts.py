"""Persistent, at-least-once HTTPS alerts, monitored by the independent supervisor."""
import asyncio
import json
import logging
import time
import uuid
from urllib.parse import urlsplit
from aiohttp import ClientSession, ClientTimeout
from .process import write_state

logger = logging.getLogger(__name__)


class WebhookAlerts:
    def __init__(self, path, url='', token=''):
        self.path, self.url, self.token = path, url, token
        if url:
            parsed = urlsplit(url)
            if parsed.scheme != 'https' or not parsed.hostname or parsed.username or parsed.password or parsed.fragment:
                raise ValueError('ALERT_WEBHOOK_URL must be an HTTPS URL without embedded credentials or fragment')
        try:
            self.state = json.loads(path.read_text(encoding='utf8'))
            if not isinstance(self.state.get('active'), list) or not isinstance(self.state.get('pending'), list):
                raise ValueError('Invalid alert state')
        except FileNotFoundError:
            self.state = {'active': [], 'pending': []}
        self.last_error = None

    def save(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        write_state(self.path, self.state)

    def observe(self, codes):
        codes = set(codes)
        active = set(self.state['active'])
        for code in sorted(codes ^ active):
            # Send codes only: provider errors may contain credentials or account data.
            self.state['pending'].append({'id': uuid.uuid4().hex, 'code': code,
                'state': 'critical' if code in codes else 'resolved', 'observed_at': time.time()})
        self.state['active'] = sorted(codes)
        self.save()  # Persist before attempting delivery. Never drop an undelivered event.

    async def send(self, payload):
        headers = {'Idempotency-Key': payload['id']}
        if self.token:
            headers['Authorization'] = 'Bearer ' + self.token
        async with ClientSession(timeout=ClientTimeout(total=5)) as client:
            async with client.post(self.url, json=payload, headers=headers, allow_redirects=False) as response:
                if not 200 <= response.status < 300:
                    raise RuntimeError('Webhook rejected delivery')

    async def deliver(self):
        if not self.url:
            return
        # Limit each poll's work; retry the same event ID after an ambiguous response.
        for _ in range(min(5, len(self.state['pending']))):
            await self.send(self.state['pending'][0])
            self.state['pending'].pop(0)
            self.save()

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
