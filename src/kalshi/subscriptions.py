"""Acknowledged WebSocket subscription state, independent of market data."""

import asyncio
import json
import time


class SubscriptionState:
    MARKET_CHANNELS = {'orderbook_delta', 'trade'}

    def __init__(self, owner, ack_timeout=5.0, inventory_interval=60.0):
        self.owner = owner
        self.ack_timeout = ack_timeout
        self.inventory_interval = inventory_interval
        self.desired = {}
        self.confirmed = {}
        self.pending = {}
        self.lock = asyncio.Lock()
        self.reconciling = False
        self.inventory = []
        self.last_inventory = time.monotonic()

    def reset_connection(self, *, disconnected=False):
        self.pending.clear()
        self.confirmed.clear()
        self.owner.channel_sids.clear()
        self.owner.subscribed_tickers.clear()
        self.reconciling = disconnected
        self.last_inventory = time.monotonic()

    async def desire(self, channel, tickers=()):
        async with self.lock:
            self.desired.setdefault(channel, set()).update(tickers)
            await self._drive()

    async def remove_market(self, ticker):
        async with self.lock:
            for channel in self.MARKET_CHANNELS:
                self.desired.setdefault(channel, set()).discard(ticker)
            await self._drive()

    async def _send(self, command, params, *, channel=None, action=None, tickers=(), sid=None):
        request_id = self.owner._get_request_id()
        self.pending[request_id] = dict(channel=channel, action=action,
            tickers=set(tickers), sid=sid, deadline=time.monotonic() + self.ack_timeout)
        message = {'id': request_id, 'cmd': command}
        if params is not None:
            message['params'] = params
        try:
            async with asyncio.timeout(self.ack_timeout):
                await self.owner.websocket.send(json.dumps(message))
        except BaseException:
            # A failed send can still have reached the server. Never replay on
            # this connection with a fabricated confirmed state.
            await self.owner.close()
            raise

    async def _drive(self):
        if (self.reconciling or self.owner.websocket is None
                or any(p['action'] == 'inventory' for p in self.pending.values())):
            return
        for channel, desired in self.desired.items():
            if any(p['channel'] == channel for p in self.pending.values()):
                continue
            sid = self.owner.channel_sids.get(channel)
            confirmed = self.confirmed.setdefault(channel, set())
            if sid is None:
                if channel in self.MARKET_CHANNELS and (
                        not desired or self.owner.market_subscription_backlogged):
                    continue
                tickers = sorted(desired)[:100]
                params = {'channels': [channel]}
                if channel in self.MARKET_CHANNELS:
                    params['market_tickers'] = tickers
                if channel == 'orderbook_delta':
                    params['use_yes_price'] = True
                await self._send('subscribe', params, channel=channel,
                                 action='subscribe', tickers=tickers)
            elif channel in self.MARKET_CHANNELS:
                removing = confirmed - desired
                adding = desired - confirmed
                if not removing and (not adding or self.owner.market_subscription_backlogged):
                    continue
                action = 'delete_markets' if removing else 'add_markets'
                tickers = sorted(removing or adding)[:100]
                await self._send('update_subscription',
                    {'sids': [sid], 'market_tickers': tickers, 'action': action},
                    channel=channel, action=action, tickers=tickers, sid=sid)

    async def reconcile(self, *, uncertain=False):
        async with self.lock:
            await self._reconcile(uncertain=uncertain)

    async def _reconcile(self, *, uncertain):
        if self.owner.websocket is None:
            return
        if uncertain and not self.reconciling:
            self.owner._notify_disconnect()
        self.reconciling = self.reconciling or uncertain
        if any(p['action'] == 'inventory' for p in self.pending.values()):
            return
        if uncertain:
            self.pending.clear()
        await self._send('list_subscriptions', None, action='inventory')

    async def acknowledge(self, data):
        async with self.lock:
            request = self.pending.get(data.get('id'))
            if request is None:
                return False
            if time.monotonic() >= request['deadline']:
                if request['action'] != 'inventory':
                    await self._reconcile(uncertain=True)
                else:
                    await self.owner.close()
                return True
            self.pending.pop(data['id'])
            if data.get('type') == 'error':
                if request['action'] == 'inventory':
                    await self.owner.close()
                else:
                    await self._reconcile(uncertain=True)
                return True
            if request['action'] == 'inventory':
                entries = data.get('msg')
                valid = data.get('type') == 'ok' and isinstance(entries, list)
                inventory = {}
                if valid:
                    for entry in entries:
                        if (not isinstance(entry, dict) or not isinstance(entry.get('channel'), str)
                                or type(entry.get('sid')) is not int or entry['sid'] <= 0
                                or entry['channel'] in inventory):
                            valid = False
                            break
                        inventory[entry['channel']] = entry['sid']
                self.inventory = entries if valid else []
                self.last_inventory = time.monotonic()
                # The documented inventory has channel/SID, not market membership.
                # After a lost acknowledgement it cannot prove which add/delete
                # took effect: rebuild on a fresh connection instead of guessing.
                if self.reconciling or not valid or inventory != self.owner.channel_sids:
                    await self.owner.close()
                else:
                    await self._drive()
                return True
            channel, action = request['channel'], request['action']
            payload = data.get('msg')
            if action == 'subscribe':
                valid = (data.get('type') == 'subscribed' and isinstance(payload, dict)
                         and payload.get('channel') == channel
                         and type(payload.get('sid')) is int and payload['sid'] > 0)
                sid = payload.get('sid') if isinstance(payload, dict) else None
                valid = valid and sid not in self.owner.channel_sids.values()
            else:
                sid = request['sid']
                valid = data.get('type') == 'ok' and data.get('sid') == sid
                if valid and isinstance(payload, dict) and 'market_tickers' in payload:
                    reported = payload['market_tickers']
                    expected = set(self.confirmed.get(channel, set()))
                    if action == 'delete_markets':
                        expected.difference_update(request['tickers'])
                    else:
                        expected.update(request['tickers'])
                    valid = (isinstance(reported, list) and all(isinstance(t, str) for t in reported)
                             and set(reported) == expected)
            if not valid:
                await self._reconcile(uncertain=True)
                return True
            self.owner.channel_sids[channel] = sid
            confirmed = self.confirmed.setdefault(channel, set())
            if action == 'delete_markets':
                confirmed.difference_update(request['tickers'])
            else:
                confirmed.update(request['tickers'])
            if channel == 'orderbook_delta':
                self.owner.subscribed_tickers.clear()
                self.owner.subscribed_tickers.update(confirmed)
            self.owner._error_log().clear('websocket_command')
            await self._drive()
            return True

    async def check_deadlines(self):
        async with self.lock:
            now = time.monotonic()
            expired = [p for p in self.pending.values() if now >= p['deadline']]
            if any(p['action'] == 'inventory' for p in expired):
                await self.owner.close()
            elif expired:
                await self._reconcile(uncertain=True)
            elif not self.pending and now - self.last_inventory >= self.inventory_interval:
                await self._reconcile(uncertain=False)
            else:
                # An acknowledgement may arrive while the receive queue is
                # backlogged. Retry additions after it drains, even with no new ack.
                await self._drive()

    async def watch(self):
        while self.owner.websocket is not None:
            await asyncio.sleep(min(.25, self.ack_timeout / 4))
            await self.check_deadlines()
