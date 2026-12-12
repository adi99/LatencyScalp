"""Local monitoring server: python -m src.dashboard."""
import argparse
import asyncio
import hashlib
import json
import math
import os
import time
from contextlib import suppress
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from aiohttp import ClientSession, ClientTimeout, web
from dotenv import load_dotenv
from src.utils.logger import get_logger
from . import hosting
from .queries import LedgerReader

ROOT = Path(__file__).resolve().parents[2]
logger = get_logger(__name__)
SECURITY_HEADERS = {
    'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff',
    'Content-Security-Policy': "default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; frame-ancestors 'none'",
}
# A wrong password is answered slowly; the right one never waits or is locked
# out, so a flood of local guesses cannot lock the admin out. Guessing is
# bounded by the password rules (admin.password_problem) and the scrypt cost.
FAILED_LOGIN_DELAY_SECONDS = 0.5
FAILED_LOGIN_LIMIT = 10
# Sessions never time out; they end at sign-out or a password change. The
# cookie uses the longest lifetime browsers keep (400 days).
SESSION_COOKIE_MAX_AGE = 400 * 24 * 3600
# A re-entered password authorizes one sensitive request within this window.
CONFIRM_WINDOW_SECONDS = 60
SESSION_KEY_HEADER = 'X-Dashboard-Key'
SESSION_KEY_PROTOCOL = 'key.'
WS_PROTOCOL = 'latencyscalp'


async def _sensitive(request, action):
    """Requests that move real money, change credentials or erase history need the password again."""
    if action == 'command.submit':
        try:
            body = await request.json()  # aiohttp keeps the body for the handler
        except (ValueError, TypeError):
            return False
        if not isinstance(body, dict):
            return False
        return body.get('action') == 'emergency_exit' or (body.get('action') == 'start' and body.get('mode') == 'live')
    # An alias joining two teams trades the wrong one; muting alerts hides problems.
    return (action in ('deployment.submit', 'records.trades.delete', 'alerts.rules') or action.startswith(('history.', 'aliases.'))
            or (action.startswith('connection.') and not action.endswith(('.test', '.find_chat'))))


def create_app(reader, admin, *, control_url='http://127.0.0.1:9090', control_token='', interval=2, preferences=None,
               journal=None, supervisor_url='http://127.0.0.1:9091', sessions=None, root=None):
    from .operations import Journal
    from .preferences import Preferences
    from .sessions import SessionStore
    journal = journal or Journal(':memory:')
    preferences = preferences or Preferences()
    app = web.Application(client_max_size=32768)
    sessions = sessions if sessions is not None else SessionStore()
    peers = {}
    # The admin account is re-read every few seconds, so a reset from the
    # terminal signs every session out without restarting the dashboard.
    account = {'value': None, 'read_at': None}
    account_refresh_seconds = 5

    async def current_account(force=False):
        now = time.monotonic()
        if force or account['read_at'] is None or now - account['read_at'] >= account_refresh_seconds:
            try:
                account['value'] = await asyncio.to_thread(admin.load)
            except Exception:
                # Keep the last account read: a passing credential-store error
                # must not sign the admin out. A reset or deletion still does.
                logger.exception('Dashboard admin account could not be read')
            account['read_at'] = now
        return account['value']

    def signed_in(cookie):
        """Whether the cookie belongs to a session for the current admin password."""
        current = account['value']
        return sessions.valid(cookie, current.fingerprint if current else None)
    snapshot = {'sequence': 0, 'ledger_available': False, 'engine_online': False, 'error': 'Connecting to ledger',
                'positions': [], 'orders': {'items': [], 'total': 0}, 'trades': {'items': [], 'total': 0}, 'feeds': {}}

    def authorized(request):
        # Browsers send the cookie to every port on this host, so the cookie
        # alone is not enough: the page also proves it holds the session key,
        # which other origins cannot read.
        cookie = request.cookies.get('monitor_session')
        if not signed_in(cookie):
            return False
        supplied = request.headers.get(SESSION_KEY_HEADER, '')
        if not supplied and request.path == '/api/stream':
            # Browsers cannot set WebSocket headers; the key travels as a subprotocol.
            offered = (p.strip() for p in request.headers.get('Sec-WebSocket-Protocol', '').split(','))
            supplied = next((p[len(SESSION_KEY_PROTOCOL):] for p in offered if p.startswith(SESSION_KEY_PROTOCOL)), '')
        return sessions.key_matches(cookie, supplied)

    def session_expired(cookie):
        return not signed_in(cookie)

    def origin_ok(request):
        origin = request.headers.get('Origin')
        return origin is None or origin == f'{hosting.public_scheme(request)}://{request.host}'

    @web.middleware
    async def security(request, handler):
        # Error responses are raised, not returned, so they get the same
        # headers here; otherwise a 401/403/404 would ship without CSP.
        try:
            response = await guarded(request, handler)
        except web.HTTPException as exc:
            exc.headers.update(SECURITY_HEADERS)
            raise
        except Exception:
            logger.exception('Unhandled dashboard error on %s %s', request.method, request.path)
            raise web.HTTPInternalServerError(headers=SECURITY_HEADERS) from None
        response.headers.update(SECURITY_HEADERS)
        return response

    async def guarded(request, handler):
        # Locally only 127.0.0.1; a hosted install also answers to its proxy's public name.
        if not hosting.host_allowed(request.host):
            raise web.HTTPForbidden()
        if not origin_ok(request):
            raise web.HTTPForbidden()
        await current_account()
        if (request.path.startswith('/api/') and request.path not in ('/api/session', '/api/session/setup')
                and not authorized(request)):
            raise web.HTTPUnauthorized()
        cookie = request.cookies.get('monitor_session')
        request['actor'] = 'session:' + hashlib.sha256(request.cookies.get('monitor_session', '').encode()).hexdigest()[:16]
        action = None
        if request.method in ('POST', 'PUT', 'DELETE'):
            if request.path == '/api/settings': action = 'settings.save'
            elif request.path == '/api/session': action = 'session.login' if request.method == 'POST' else 'session.logout'
            elif request.path == '/api/session/confirm': action = 'session.confirm'
            elif request.path == '/api/session/setup': action = 'session.setup'
            elif request.path == '/api/account/password': action = 'account.password'
            elif request.path == '/api/commands': action = 'command.submit'
            elif request.path == '/api/deployment/jobs': action = 'deployment.submit'
            elif request.path == '/api/positions/exit': action = 'position.exit'
            elif request.path == '/api/esports-aliases': action = 'aliases.' + ('add' if request.method == 'POST' else 'remove')
            elif request.path == '/api/alerts/rules': action = 'alerts.rules'
            elif request.path.startswith('/api/connections/'):
                from .preferences import CONNECTIONS
                provider = request.path.split('/')[3]
                if provider in CONNECTIONS:
                    action = 'connection.' + provider + ('.test' if request.path.endswith('/test') else
                                                         '.find_chat' if request.path.endswith('/chats') else
                                                         '.remove' if request.method == 'DELETE' else '.save')
            elif request.path.startswith('/api/records/') and request.path.count('/') == 4:
                action = 'records.' + '.'.join(request.path.split('/')[3:5])
            elif request.path in ('/api/history/commands/remove', '/api/history/audit/remove',
                                  '/api/history/incidents/remove', '/api/history/incident-effects/remove'):
                action = 'history.' + request.path.split('/')[3] + '.remove'
        if action:
            await asyncio.to_thread(journal.audit, request['actor'], action, 'requested')
        if action and signed_in(cookie) and await _sensitive(request, action):
            # One confirmation, one action.
            if not sessions.take_confirmation(cookie, time.monotonic()):
                await asyncio.to_thread(journal.audit, request['actor'], action, 'confirmation_required')
                raise web.HTTPPreconditionRequired(text='Re-enter your password to confirm this action')
        try:
            response = await handler(request)
        except web.HTTPException as exc:
            # A raised 4xx is an ordinary rejection (bad input, conflict),
            # not an unconfirmed failure.
            if action:
                await asyncio.to_thread(journal.audit, request['actor'], action, outcome(exc.status))
            raise
        except Exception:
            if action:
                await asyncio.to_thread(journal.audit, request['actor'], action, 'failed_or_unconfirmed')
            raise
        if action:
            revision = (await asyncio.to_thread(preferences.revision)) if action == 'settings.save' or action.startswith('connection.') else None
            await asyncio.to_thread(journal.audit, request['actor'], action, outcome(response.status), revision)
        return response

    def outcome(status):
        return 'accepted' if status < 400 else 'rejected' if status < 500 else 'failed_or_unconfirmed'
    app.middlewares.append(security)
    failed_logins = []

    async def json_body(request):
        try:
            body = await request.json()
        except (ValueError, TypeError):
            raise web.HTTPBadRequest(text='Expected a JSON object')
        if not isinstance(body, dict):
            raise web.HTTPBadRequest(text='Expected a JSON object')
        return body

    async def check_password(username, password, wrong=web.HTTPUnauthorized):
        """Verify against the current account. Failures are slowed and counted.

        A signed-in re-check answers 403 for a wrong password, so the page can
        tell it from an expired session (401).
        """
        current = await current_account(force=True)
        if current is None:
            raise web.HTTPServiceUnavailable(
                text='No admin account. Run: python -m src.dashboard.admin setup')
        # The correct password is checked first so that a flood of bad
        # guesses from any local process can never lock the admin out; the
        # delay and 429 only slow casual attempts.
        if await asyncio.to_thread(current.verify, username, password):
            return current
        now = time.monotonic()
        failed_logins[:] = [t for t in failed_logins[-1000:] if t > now - 60]
        failed_logins.append(now)
        await asyncio.sleep(FAILED_LOGIN_DELAY_SECONDS)
        if len(failed_logins) > FAILED_LOGIN_LIMIT:
            raise web.HTTPTooManyRequests(text='Too many failed attempts; the correct password still works')
        raise wrong(text='Wrong username or password')

    async def login(request):
        body = await json_body(request)
        current = await check_password(body.get('username'), body.get('password'))
        session, key = await asyncio.to_thread(sessions.create, current.fingerprint)
        # The page keeps the key in this origin's storage and sends it with
        # every request; see authorized().
        return signed_in_response(request, current, session, key)

    def signed_in_response(request, current, session, key):
        response = web.json_response({'authenticated': True, 'key': key, 'username': current.username})
        # Over HTTPS (a hosted install behind its proxy) the cookie is never sent in clear.
        response.set_cookie('monitor_session', session, httponly=True, samesite='Strict',
                            max_age=SESSION_COOKIE_MAX_AGE, secure=hosting.public_scheme(request) == 'https')
        return response

    setup_lock = asyncio.Lock()
    data_root = Path(root) if root else ROOT

    async def setup_status(request):
        """Hosted installs only: whether the first admin account still has to be created."""
        if not hosting.hosted():
            raise web.HTTPNotFound()
        return web.json_response({'setup_required': await current_account(force=True) is None})

    async def setup(request):
        """Hosted installs only: create the first admin account with the one-time setup code."""
        from .admin import create_account
        if not hosting.hosted():
            raise web.HTTPNotFound()
        body = await json_body(request)
        async with setup_lock:
            if await current_account(force=True) is not None:
                raise web.HTTPConflict(text='The admin account already exists. Sign in instead.')
            if not await asyncio.to_thread(hosting.setup_code_matches, data_root, body.get('code')):
                now = time.monotonic()
                failed_logins[:] = [t for t in failed_logins[-1000:] if t > now - 60]
                failed_logins.append(now)
                await asyncio.sleep(FAILED_LOGIN_DELAY_SECONDS)
                if len(failed_logins) > FAILED_LOGIN_LIMIT:
                    raise web.HTTPTooManyRequests(text='Too many failed attempts; wait a minute')
                raise web.HTTPForbidden(text='Wrong setup code')
            username, password = body.get('username'), body.get('password')
            if not isinstance(username, str) or not isinstance(password, str):
                raise web.HTTPBadRequest(text='Enter a username and password')
            try:
                created = create_account(username.strip(), password)
            except ValueError as exc:
                raise web.HTTPBadRequest(text=str(exc)) from None
            await asyncio.to_thread(admin.save, created)
            await asyncio.to_thread(hosting.clear_setup_code, data_root)
            current = await current_account(force=True)
        logger.info('Dashboard admin account %s created with the setup code', current.username)
        session, key = await asyncio.to_thread(sessions.create, current.fingerprint)
        return signed_in_response(request, current, session, key)

    async def confirm(request):
        body = await json_body(request)
        current = account['value']
        await check_password(current.username if current else None, body.get('password'), web.HTTPForbidden)
        sessions.confirm(request.cookies.get('monitor_session'), time.monotonic() + CONFIRM_WINDOW_SECONDS)
        return web.json_response({'confirmed': True, 'expires_in_seconds': CONFIRM_WINDOW_SECONDS})

    async def change_password(request):
        from .admin import create_account
        body = await json_body(request)
        current = account['value']
        await check_password(current.username if current else None, body.get('current_password'), web.HTTPForbidden)
        new = body.get('new_password')
        if not isinstance(new, str):
            raise web.HTTPBadRequest(text='Enter a new password')
        try:
            replacement = create_account(current.username, new)
        except ValueError as exc:
            raise web.HTTPBadRequest(text=str(exc)) from None
        await asyncio.to_thread(admin.save, replacement)
        await current_account(force=True)
        await asyncio.to_thread(sessions.clear)  # Every session, this one included, signs in again
        response = web.json_response({'changed': True})
        response.del_cookie('monitor_session')
        return response

    async def logout(request):
        await asyncio.to_thread(sessions.remove, request.cookies.get('monitor_session'))
        response = web.json_response({'authenticated': False})
        response.del_cookie('monitor_session')
        return response

    async def current():
        # Nobody is streaming, so the update loop is idle; refresh on demand.
        if not peers and time.time() - snapshot.get('observed_at', 0) >= interval:
            await refresh()
        return snapshot

    async def state(request):
        return web.json_response(await current())

    async def page(request):
        try:
            # Records hidden in Orders / Trade history stay in the ledger; the
            # operator journal lists them and the reader leaves them out.
            limit, offset = int(request.query.get('limit', 25)), int(request.query.get('offset', 0))
            data, ledger = await read_history(lambda selected: selected.page(request.match_info['view'],
                limit, offset, request.query.get('search', ''), request.query.get('mode', 'all'),
                hidden_uri=journal.attach_uri,
                show_hidden=request.query.get('hidden') == 'show'))
            return web.json_response({**data, 'ledger': ledger})
        except ValueError:
            raise web.HTTPBadRequest(text='Invalid filter or pagination')
        except Exception:
            logger.exception('Could not read dashboard history')
            return web.json_response({'error': 'Ledger unavailable'}, status=503)

    async def stream(request):
        if len(peers) >= 32:
            raise web.HTTPTooManyRequests()
        ws = web.WebSocketResponse(heartbeat=20, max_msg_size=1024, protocols=(WS_PROTOCOL,))
        await ws.prepare(request)
        first = await current()
        peers[ws] = request.cookies['monitor_session']
        viewers.set()
        try:
            await ws.send_json(first)
            async for _ in ws:
                if not authorized(request):
                    break
        finally:
            peers.pop(ws, None)
            await ws.close()
        return ws

    async def index(request):
        path = ROOT / 'dashboard' / 'dist' / 'index.html'
        if not path.exists():
            return web.Response(text='Build the dashboard first: cd dashboard; npm ci; npm run build', status=503)
        return web.FileResponse(path)

    http = None
    refresh_lock = asyncio.Lock()
    viewers = asyncio.Event()

    async def engine_status():
        try:
            async with http.get(control_url + '/status', headers={'Authorization': f'Bearer {control_token}'}) as response:
                response.raise_for_status()
                return await response.json()
        except Exception:
            return None

    async def choose_ledger(status):
        """Follow the engine to the ledger it writes: shadow paper trading has its own."""
        select = getattr(reader, 'select', None)
        if select is None:
            return
        if status is not None:
            ledger = status.get('ledger') if isinstance(status, dict) else None
            if ledger not in ('live', 'shadow'):
                raise RuntimeError('Engine status does not identify a supported trading ledger. Update the engine.')
            select(ledger)
            return
        try:  # Engine offline: the last supervised run decides.
            async with http.get(supervisor_url + '/status', headers={'Authorization': f'Bearer {control_token}'}) as response:
                response.raise_for_status()
                mode = ((await response.json()).get('process') or {}).get('mode')
        except Exception:
            return
        paper = os.getenv('SHADOW_PAPER_TRADING', 'true').strip().lower() == 'true'
        select('shadow' if mode == 'shadow' and paper else 'live')

    async def read_history(read, *args, expected_ledger=None, **kwargs):
        selected = reader
        ledger = 'live'
        if getattr(reader, 'select', None) is not None:
            # Resolve without a snapshot and pin the reader before handing it to a worker.
            async with refresh_lock:
                await choose_ledger(await engine_status())
                selected, ledger = reader.current_reader, reader.active
        if expected_ledger is not None and expected_ledger != ledger:
            raise web.HTTPConflict(text='The trading ledger changed. Refresh the view and try again.')
        return await asyncio.to_thread(read, selected, *args, **kwargs), ledger

    def health_rows(rows):
        """The engine's pipeline health rows, shape-checked; None when not reported."""
        if not isinstance(rows, list):
            return None
        def number(value):
            return value if isinstance(value, (int, float)) and not isinstance(value, bool) else None
        result = []
        for row in rows[:10]:
            if not isinstance(row, dict) or row.get('status') not in ('ok', 'warn', 'down', 'idle'):
                continue
            rate, errors, latency = (row.get(k) if isinstance(row.get(k), dict) else {} for k in ('rate', 'errors', 'latency'))
            stage = {'key': str(row.get('key', ''))[:40], 'label': str(row.get('label', ''))[:80], 'status': row['status'],
                           'rate': {'value': number(rate.get('value')), 'unit': str(rate.get('unit', ''))[:40]},
                           'errors': {'value': number(errors.get('value')), 'label': str(errors.get('label', ''))[:60]},
                           'latency': {'value_ms': number(latency.get('value_ms')), 'label': str(latency.get('label', ''))[:60]},
                           'note': str(row['note'])[:200] if row.get('note') else None}
            activity = row.get('activity')
            if stage['key'] == 'pinnodds' and isinstance(activity, dict) and isinstance(activity.get('counts'), list):
                stage['activity'] = {
                    'counts': [
                        {'label': item['label'][:60], 'value': number(item.get('value'))}
                        for item in activity['counts'][:12]
                        if isinstance(item, dict) and isinstance(item.get('label'), str)
                    ],
                    'stream_age_ms': number(activity.get('stream_age_ms')),
                    'odds_age_ms': number(activity.get('odds_age_ms')),
                }
            result.append(stage)
        return result

    def paper_account(report):
        """The engine's paper starting balance, when it reports a valid one."""
        value = (report or {}).get('starting_balance') if isinstance(report, dict) else None
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 <= value < 1e12:
            return None
        return {'starting_balance': value}

    def live_edges(report):
        """The engine's live edge board, shape-checked and bounded; None when not reported."""
        if not isinstance(report, dict) or not isinstance(report.get('markets'), list):
            return None
        fields = ('ticker', 'title', 'team', 'sport', 'fair_cents', 'bid_cents', 'ask_cents', 'spread_cents',
                  'gap_cents', 'net_edge_cents', 'to_threshold_cents', 'pinnacle_age_seconds',
                  'book_age_seconds', 'status', 'last_decision', 'last_reason', 'evaluated_at')
        markets = [{key: row.get(key) for key in fields}
                   for row in report['markets'][:300] if isinstance(row, dict) and isinstance(row.get('ticker'), str)]
        return {'markets': markets, **{key: report.get(key) for key in
                ('min_edge_cents', 'max_spread_cents', 'max_reference_age_seconds')}}

    async def collect():
        status = await engine_status()
        ledger = None
        try:
            await choose_ledger(status)
            ledger = getattr(reader, 'active', 'live')
            data = await asyncio.to_thread(reader.snapshot)
        except Exception as exc:
            data = {'ledger_available': False, 'positions': [], 'positions_total': None,
                    'orders': {'items': [], 'total': 0}, 'trades': {'items': [], 'total': 0},
                    'error': str(exc) if ledger is None else 'Ledger unavailable. Start or configure the bot; '
                             'existing data is never created or migrated by this service.'}
        if ledger is not None:
            data.setdefault('ledger', ledger)
        from .readiness import readiness
        data.update(readiness=readiness(None), engine_online=False, mode='unknown', trading_mode='offline', ready=False, feeds={},
                    provider_errors=[], live_edges=None, health_row=None)
        try:
            if status is None:
                raise RuntimeError('Engine unavailable')
            data.update(readiness=readiness(status), engine_online=True, engine_observed_at=time.time(), mode=status.get('operating_mode', 'unknown'),
                process_instance=status.get('process_instance'),
                trading_mode=status.get('trading_mode', 'unknown'), ready=bool(status.get('ready')),
                feeds={k: status.get('feeds', {}).get(k) for k in ('kalshi_connected', 'pinnodds_connected', 'pinnodds_age_seconds', 'books_synchronized')},
                alerts=[a.get('code', 'unknown') for a in status.get('alerts', [])],
                provider_errors=[e for e in status.get('provider_errors', []) if isinstance(e, dict)][:10],
                latency=status.get('latency_timing', {}).get('latency_ms', {}) if status.get('latency_timing') else {},
                live_edges=live_edges(status.get('live_edges')),
                paper_account=paper_account(status.get('paper_account')),
                health_row=health_rows(status.get('health_row')))
            for p in data['positions']:
                control = status.get('position_controls', {}).get(p['id'], {})
                p['exit_token'] = control.get('token')
                p['pending_exit'] = p['pending_exit'] or bool(control.get('exit_requested'))
                p['exit_state'] = control.get('exit_state', 'Unavailable (not reported by the engine)')
                p['uncertain_orders'] = control.get('uncertain_orders')
                p['urgent_exit_status'] = control.get('urgent_exit_status')
                target = control.get('verified_target')
                if isinstance(target, dict) and p['mode'] in ('unknown', status.get('operating_mode')):
                    position_id = p.get('position_id')
                    same_position = position_id == target.get('position_id') and (
                        position_id is not None or (p.get('entry_time') and p['entry_time'] == target.get('entry_time'))
                    )
                    price, valid_until = target.get('cents'), target.get('valid_until')
                    if (same_position and type(price) in (int, float) and 0 < price < 100
                            and type(valid_until) in (int, float) and math.isfinite(valid_until)):
                        p['target'] = price
                        p['target_verified_until'] = valid_until
                mark = status.get('position_marks', {}).get(p['id'])
                if (mark and p['mode'] == status.get('operating_mode') and p['mode'] != 'unknown'
                        and 0 <= time.time() - mark['observed_at'] <= 3
                        and Decimal(str(mark['quantity'])) == Decimal(p['quantity'])):
                    p['bid'] = mark['bid_cents']
                    p['quote_status'] = 'Fresh'
                    if p['entry_fees'] is not None:
                        p['unrealized_pnl'] = str(Decimal(p['quantity']) * Decimal(str(p['bid'])) / 100 - Decimal(p['cost']) - Decimal(str(p['entry_fees'])) - Decimal(str(mark['exit_fee'])))
            venue_cash = status.get('risk', {}).get('venue_cash') or {}
            for row in data.get('venue_exposure', []):
                cash = venue_cash.get(row['venue'], {})
                row['available_cash'] = str(cash['available']) if cash.get('available') is not None else None
                row['cash_observed_at'] = cash.get('observed_at')
            data['uncertain_order_count'] = status.get('risk', {}).get('uncertain_orders')
            reconciliation = status.get('reconciliation') or {}
            cash = venue_cash.get('kalshi', {})
            if cash.get('available') is not None and status.get('operating_mode') == 'live':
                value = Decimal(str(cash['available']))
                if value.is_finite() and value >= 0:
                    observed = cash.get('observed_at')
                    data['account_equity'] = {
                        'value': str(value), 'mode': status['operating_mode'],
                        'as_of': (datetime.fromtimestamp(observed, timezone.utc).isoformat()
                                  if observed is not None else reconciliation.get('user_data_as_of')),
                        'reconciliation_status': reconciliation.get('status', 'unknown'),
                    }
        except Exception:
            # History remains available when the engine is stopped.
            pass
        return data

    async def refresh():
        nonlocal snapshot
        async with refresh_lock:
            data = await collect()
            data.update(sequence=snapshot['sequence'] + 1, observed_at=time.time())
            snapshot = data

    async def run_updates():
        while True:
            if not peers:
                # Poll the ledger and engine only while someone is watching.
                viewers.clear()
                await viewers.wait()
            started = time.monotonic()
            await refresh()
            # A streaming-only page makes no further HTTP requests. Refresh
            # here too so a terminal password reset revokes its cached account.
            await current_account()
            for ws in list(peers):
                try:
                    if session_expired(peers[ws]):
                        peers.pop(ws, None)
                        with suppress(Exception):
                            await asyncio.wait_for(ws.close(code=1008, message=b'Session expired'), timeout=.2)
                        continue
                    await asyncio.wait_for(ws.send_json(snapshot), timeout=.2)
                except Exception:
                    peers.pop(ws, None)
                    with suppress(Exception):
                        await asyncio.wait_for(ws.close(), timeout=.2)
            await asyncio.sleep(max(.1, interval - (time.monotonic() - started)))

    async def lifecycle(app):
        nonlocal http
        http = ClientSession(timeout=ClientTimeout(total=1))
        task = asyncio.create_task(run_updates())
        async def monitor_incidents():
            from .incidents import observations
            while True:
                status = None
                try:
                    async with http.get(control_url + '/status', headers={'Authorization': f'Bearer {control_token}'}) as response:
                        response.raise_for_status()
                        status = await response.json()
                except Exception:
                    pass
                try:
                    await asyncio.to_thread(journal.observe_incidents, observations(status))
                except Exception:
                    logger.warning('Incident observations could not be persisted')
                await asyncio.sleep(5)
        incident_task = asyncio.create_task(monitor_incidents())
        yield
        incident_task.cancel()
        with suppress(asyncio.CancelledError):
            await incident_task
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
        for ws in list(peers):
            await ws.close(code=1001, message=b'Server shutdown')
        await http.close()

    app.cleanup_ctx.append(lifecycle)
    app.router.add_post('/api/session', login)
    app.router.add_delete('/api/session', logout)
    app.router.add_post('/api/session/confirm', confirm)
    app.router.add_get('/api/session/setup', setup_status)
    app.router.add_post('/api/session/setup', setup)
    app.router.add_post('/api/account/password', change_password)
    app.router.add_get('/api/snapshot', state)
    app.router.add_get('/api/{view:orders|trades}', page)
    app.router.add_get('/api/stream', stream)
    from .product import register_product
    register_product(app, control_url=control_url, control_token=control_token, preferences=preferences,
                     supervisor_url=supervisor_url, root=root)
    from .deployment import register_deployment
    register_deployment(app, preferences)
    from .release import register_release
    register_release(app, journal, supervisor_url=supervisor_url, token=control_token,
                     preferences=preferences, control_url=control_url, read_history=read_history)
    async def incident_history(request):
        from .incidents import safe_commands
        data = await asyncio.to_thread(journal.incidents)
        data['commands'] = safe_commands(await asyncio.to_thread(journal.commands))
        return web.json_response(data)
    async def diagnostics(request):
        from .incidents import diagnostic_bundle
        settings = await asyncio.to_thread(preferences.public)
        bundle = diagnostic_bundle(settings, await asyncio.to_thread(journal.incidents), await asyncio.to_thread(journal.commands))
        from .incidents import revision
        from .settings_evidence import safe_values
        bundle.update(loaded_revision=None, loaded_settings={}, engine_evidence_available=False)
        try:
            async with http.get(control_url + '/status', headers={'Authorization': f'Bearer {control_token}'}) as response:
                response.raise_for_status()
                state = await response.json()
            bundle.update(loaded_revision=revision(state.get('dashboard_revision')),
                          loaded_settings=safe_values(state.get('loaded_settings') or {}), engine_evidence_available=True)
        except Exception:
            pass
        return web.Response(body=json.dumps(bundle, indent=2).encode(), content_type='application/json',
                            headers={'Content-Disposition': 'attachment; filename="latencyscalp-diagnostics.json"'})
    app.router.add_get('/api/incidents', incident_history)
    app.router.add_get('/api/diagnostics', diagnostics)
    app.router.add_get('/', index)
    assets = ROOT / 'dashboard' / 'dist' / 'assets'
    if assets.exists():
        app.router.add_static('/assets/', assets)
    return app


def main():
    load_dotenv(ROOT / '.env')
    from .admin import AdminStore
    if os.getenv('CONTROL_PLANE_TOKEN_FILE') or os.getenv('DASHBOARD_CREDENTIAL_BACKEND') == 'file':
        from .credential_store import load_admin_tokens
        load_admin_tokens()
    parser = argparse.ArgumentParser(description='Local LatencyScalp dashboard')
    parser.add_argument('--port', type=int, default=8080)
    args = parser.parse_args()
    admin = AdminStore()
    if admin.load() is None:
        # Still serve: the page explains how to create the account, and a
        # VPS can be set up while the service runs.
        if hosting.hosted():
            print('No dashboard admin account yet: open the dashboard and create it with the setup code.', flush=True)
        else:
            print('No dashboard admin account. Run: python -m src.dashboard.admin setup')
    from .operations import Journal
    from .queries import ActiveLedgerReader
    from src.storage.sqlite import project_ledger_path
    ledgers = ActiveLedgerReader(LedgerReader(project_ledger_path(ROOT)),
                                 LedgerReader(project_ledger_path(ROOT, paper=True)))
    from .sessions import SessionStore
    app = create_app(ledgers, admin, journal=Journal(None),
        sessions=SessionStore(ROOT / 'data' / 'dashboard-sessions.json'),
        supervisor_url=f"http://127.0.0.1:{int(os.getenv('SUPERVISOR_PORT', '9091'))}",
        control_url=f"http://127.0.0.1:{os.getenv('CONTROL_PLANE_PORT', '9090')}",
        control_token=os.getenv('CONTROL_PLANE_TOKEN', ''))
    app.on_startup.append(_quiet_connection_resets)
    # Hosted installs listen inside their private container network, behind the HTTPS proxy.
    host = os.getenv('DASHBOARD_HOST', '127.0.0.1') if hosting.hosted() else '127.0.0.1'
    web.run_app(app, host=host, port=args.port, access_log=None)


def ignore_connection_reset(loop, context, fallback=None):
    """Event-loop exception handler that drops a client's abrupt disconnect.

    On Windows, asyncio's proactor transport logs a full traceback
    (``ConnectionResetError`` in ``_call_connection_lost``) whenever a browser or
    script closes a connection abruptly. Nothing is wrong and the dashboard keeps
    serving, so it is not shown; everything else goes to the usual handler.
    """
    if isinstance(context.get('exception'), ConnectionResetError):
        return
    if fallback is None:
        loop.default_exception_handler(context)
    else:
        fallback(loop, context)


async def _quiet_connection_resets(app):
    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda loop, context: ignore_connection_reset(loop, context, previous))
