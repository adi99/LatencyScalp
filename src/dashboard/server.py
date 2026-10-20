"""Local monitoring server: python -m src.dashboard."""
import argparse
import asyncio
import hmac
import hashlib
import json
import os
import secrets
import time
from contextlib import suppress
from decimal import Decimal
from pathlib import Path

from aiohttp import ClientSession, ClientTimeout, web
from dotenv import load_dotenv
from src.utils.logger import get_logger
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
SESSION_LIFETIME_SECONDS = 8 * 3600
# Signed out after this long without the operator touching the page; the
# page's own refreshes do not count (see /api/session/activity).
IDLE_TIMEOUT_SECONDS = 30 * 60
# A re-entered password authorizes one sensitive request within this window.
CONFIRM_WINDOW_SECONDS = 60
SESSION_KEY_HEADER = 'X-Dashboard-Key'
SESSION_KEY_PROTOCOL = 'key.'
WS_PROTOCOL = 'latencyscalp'


async def _sensitive(request, action):
    """Requests that move real money or change credentials need the password again."""
    if action == 'command.submit':
        try:
            body = await request.json()  # aiohttp keeps the body for the handler
        except (ValueError, TypeError):
            return False
        if not isinstance(body, dict):
            return False
        return body.get('action') == 'emergency_exit' or (body.get('action') == 'start' and body.get('mode') == 'live')
    return action == 'deployment.submit' or (action.startswith('connection.') and not action.endswith('.test'))


def create_app(reader, admin, *, control_url='http://127.0.0.1:9090', control_token='', interval=2, preferences=None,
               journal=None, supervisor_url='http://127.0.0.1:9091'):
    from .operations import Journal
    from .preferences import Preferences
    journal = journal or Journal(':memory:')
    preferences = preferences or Preferences()
    app = web.Application(client_max_size=32768)
    sessions = {}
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
                logger.exception('Dashboard admin account could not be read')
                account['value'] = None
            account['read_at'] = now
        return account['value']

    def live_session(cookie):
        """The session behind a cookie while it is unexpired, recently used and current."""
        session = sessions.get(cookie or '')
        now = time.monotonic()
        current = account['value']
        if (not session or session['expires'] <= now or now - session['active'] > IDLE_TIMEOUT_SECONDS
                or current is None or session['account'] != current.fingerprint):
            return None
        return session
    snapshot = {'sequence': 0, 'ledger_available': False, 'engine_online': False, 'error': 'Connecting to ledger',
                'positions': [], 'orders': {'items': [], 'total': 0}, 'trades': {'items': [], 'total': 0}, 'feeds': {}}

    def authorized(request):
        # Browsers send the cookie to every port on this host, so the cookie
        # alone is not enough: the page also proves it holds the session key,
        # which other origins cannot read.
        session = live_session(request.cookies.get('monitor_session'))
        if session is None:
            return False
        supplied = request.headers.get(SESSION_KEY_HEADER, '')
        if not supplied and request.path == '/api/stream':
            # Browsers cannot set WebSocket headers; the key travels as a subprotocol.
            offered = (p.strip() for p in request.headers.get('Sec-WebSocket-Protocol', '').split(','))
            supplied = next((p[len(SESSION_KEY_PROTOCOL):] for p in offered if p.startswith(SESSION_KEY_PROTOCOL)), '')
        return hmac.compare_digest(supplied.encode(), session['key'].encode())

    def session_expired(cookie):
        return live_session(cookie) is None

    def origin_ok(request):
        origin = request.headers.get('Origin')
        return origin is None or origin == f'{request.scheme}://{request.host}'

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
        if request.host.split(':')[0] not in ('localhost', '127.0.0.1'):
            raise web.HTTPForbidden()
        if not origin_ok(request):
            raise web.HTTPForbidden()
        await current_account()
        if request.path.startswith('/api/') and request.path != '/api/session' and not authorized(request):
            raise web.HTTPUnauthorized()
        session = live_session(request.cookies.get('monitor_session'))
        if session is not None and request.method in ('POST', 'PUT', 'DELETE'):
            session['active'] = time.monotonic()  # Changes are always the operator's own
        request['actor'] = 'session:' + hashlib.sha256(request.cookies.get('monitor_session', '').encode()).hexdigest()[:16]
        action = None
        if request.method in ('POST', 'PUT', 'DELETE'):
            if request.path == '/api/settings': action = 'settings.save'
            elif request.path == '/api/session': action = 'session.login' if request.method == 'POST' else 'session.logout'
            elif request.path == '/api/session/confirm': action = 'session.confirm'
            elif request.path == '/api/account/password': action = 'account.password'
            elif request.path == '/api/commands': action = 'command.submit'
            elif request.path == '/api/deployment/jobs': action = 'deployment.submit'
            elif request.path == '/api/positions/exit': action = 'position.exit'
            elif request.path.startswith('/api/connections/'):
                from .preferences import CONNECTIONS
                provider = request.path.split('/')[3]
                if provider in CONNECTIONS:
                    action = 'connection.' + provider + ('.test' if request.path.endswith('/test') else
                                                         '.remove' if request.method == 'DELETE' else '.save')
            elif request.path in ('/api/control/pause', '/api/control/resume'):
                action = 'control.' + request.path.rsplit('/', 1)[1]
        if action:
            await asyncio.to_thread(journal.audit, request['actor'], action, 'requested')
        if action and session is not None and await _sensitive(request, action):
            if session['confirmed_until'] <= time.monotonic():
                await asyncio.to_thread(journal.audit, request['actor'], action, 'confirmation_required')
                raise web.HTTPPreconditionRequired(text='Re-enter your password to confirm this action')
            session['confirmed_until'] = 0  # One confirmation, one action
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
        now = time.monotonic()
        for cookie in list(sessions):
            if sessions[cookie]['expires'] <= now:
                del sessions[cookie]
        if len(sessions) >= 32:
            del sessions[next(iter(sessions))]
        session = secrets.token_urlsafe(32)
        key = secrets.token_urlsafe(32)
        sessions[session] = {'expires': now + SESSION_LIFETIME_SECONDS, 'key': key, 'active': now,
                             'account': current.fingerprint, 'confirmed_until': 0}
        # The page keeps the key in this origin's storage and sends it with
        # every request; see authorized().
        response = web.json_response({'authenticated': True, 'key': key, 'username': current.username,
                                      'idle_timeout_seconds': IDLE_TIMEOUT_SECONDS})
        response.set_cookie('monitor_session', session, httponly=True, samesite='Strict',
                            max_age=SESSION_LIFETIME_SECONDS)
        return response

    async def activity(request):
        # Sent by the page while the operator is using it (the middleware
        # records the time); background refreshes never call this, so an
        # unattended page signs out.
        return web.json_response({'idle_timeout_seconds': IDLE_TIMEOUT_SECONDS})

    async def confirm(request):
        body = await json_body(request)
        current = account['value']
        await check_password(current.username if current else None, body.get('password'), web.HTTPForbidden)
        session = live_session(request.cookies.get('monitor_session'))
        session['confirmed_until'] = time.monotonic() + CONFIRM_WINDOW_SECONDS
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
        sessions.clear()  # Every session, this one included, signs in again
        response = web.json_response({'changed': True})
        response.del_cookie('monitor_session')
        return response

    async def logout(request):
        sessions.pop(request.cookies.get('monitor_session'), None)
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
            data = await asyncio.to_thread(reader.page, request.match_info['view'],
                int(request.query.get('limit', 25)), int(request.query.get('offset', 0)),
                request.query.get('search', ''), request.query.get('mode', 'all'),
                request.query.get('venue', 'all'))
            return web.json_response(data)
        except ValueError:
            raise web.HTTPBadRequest(text='Invalid filter or pagination')
        except Exception:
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
            # Engines that do not report a ledger write to the live one.
            select(status.get('ledger') or 'live')
            return
        try:  # Engine offline: the last supervised run decides.
            async with http.get(supervisor_url + '/status', headers={'Authorization': f'Bearer {control_token}'}) as response:
                response.raise_for_status()
                mode = ((await response.json()).get('process') or {}).get('mode')
        except Exception:
            return
        paper = os.getenv('SHADOW_PAPER_TRADING', 'true').strip().lower() == 'true'
        select('shadow' if mode == 'shadow' and paper else 'live')

    async def collect():
        status = await engine_status()
        await choose_ledger(status)
        try:
            data = await asyncio.to_thread(reader.snapshot)
        except Exception:
            data = {'ledger_available': False, 'positions': [], 'positions_total': None,
                    'orders': {'items': [], 'total': 0}, 'trades': {'items': [], 'total': 0},
                    'error': 'Ledger unavailable. Start or configure the bot; existing data is never created or migrated by this service.'}
        data.setdefault('ledger', getattr(reader, 'active', 'live'))
        from .readiness import readiness
        data.update(readiness=readiness(None), engine_online=False, mode='unknown', trading_mode='offline', ready=False, feeds={},
                    provider_errors=[])
        try:
            if status is None:
                raise RuntimeError('Engine unavailable')
            data.update(readiness=readiness(status), engine_online=True, engine_observed_at=time.time(), mode=status.get('operating_mode', 'unknown'),
                process_instance=status.get('process_instance'),
                trading_mode=status.get('trading_mode', 'unknown'), ready=bool(status.get('ready')),
                trading_venues=status.get('trading_venues', 'kalshi'),
                feeds={k: status.get('feeds', {}).get(k) for k in ('kalshi_connected', 'pinnodds_connected', 'pinnodds_age_seconds', 'books_synchronized')},
                alerts=[a.get('code', 'unknown') for a in status.get('alerts', [])],
                provider_errors=[e for e in status.get('provider_errors', []) if isinstance(e, dict)][:10],
                latency=status.get('latency_timing', {}).get('latency_ms', {}) if status.get('latency_timing') else {})
            for p in data['positions']:
                control = status.get('position_controls', {}).get(p['id'], {})
                p['exit_token'] = control.get('token')
                p['pending_exit'] = p['pending_exit'] or bool(control.get('exit_requested'))
                p['exit_state'] = control.get('exit_state', 'Unavailable (engine update required)')
                p['uncertain_orders'] = control.get('uncertain_orders')
                mark = status.get('position_marks', {}).get(p['id'])
                if (mark and p['mode'] == status.get('operating_mode') and p['mode'] != 'unknown'
                        and 0 <= time.time() - mark['observed_at'] <= 3
                        and Decimal(str(mark['quantity'])) == Decimal(p['quantity'])):
                    p['bid'] = mark['bid_cents']
                    p['quote_status'] = 'Fresh'
                    if p['entry_fees'] is not None:
                        p['unrealized_pnl'] = str(Decimal(p['quantity']) * Decimal(str(p['bid'])) / 100 - Decimal(p['cost']) - Decimal(str(p['entry_fees'])) - Decimal(str(mark['exit_fee'])))
            for row in data.get('venue_exposure', []):
                cash = (status.get('risk', {}).get('venue_cash') or {}).get(row['venue'], {})
                row['available_cash'] = str(cash['available']) if cash.get('available') is not None else None
                row['cash_observed_at'] = cash.get('observed_at')
            data['uncertain_order_count'] = status.get('risk', {}).get('uncertain_orders')
            reconciliation = status.get('reconciliation') or {}
            equity = (reconciliation.get('equity') or {}).get('account_equity_cents')
            if equity is not None and status.get('operating_mode') == 'live':
                value = Decimal(str(equity)) / 100
                if value.is_finite() and value >= 0:
                    data['account_equity'] = {
                        'value': str(value), 'mode': status['operating_mode'],
                        'venues': status.get('trading_venues', 'kalshi'),
                        'as_of': reconciliation.get('user_data_as_of'),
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
    app.router.add_post('/api/session/activity', activity)
    app.router.add_post('/api/session/confirm', confirm)
    app.router.add_post('/api/account/password', change_password)
    app.router.add_get('/api/snapshot', state)
    app.router.add_get('/api/{view:orders|trades}', page)
    app.router.add_get('/api/stream', stream)
    from .product import register_product
    register_product(app, control_url=control_url, control_token=control_token, preferences=preferences)
    from .deployment import register_deployment
    register_deployment(app, preferences)
    from .release import register_release
    register_release(app, reader, journal, supervisor_url=supervisor_url, token=control_token,
                     preferences=preferences, control_url=control_url)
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
        print('No dashboard admin account. Run: python -m src.dashboard.admin setup')
    from .operations import Journal
    from .queries import ledger_path
    from .queries import ActiveLedgerReader, SHADOW_LEDGER
    ledgers = ActiveLedgerReader(LedgerReader(ledger_path(ROOT)), LedgerReader(ledger_path(ROOT, SHADOW_LEDGER)))
    app = create_app(ledgers, admin, journal=Journal(None),
        supervisor_url=f"http://127.0.0.1:{int(os.getenv('SUPERVISOR_PORT', '9091'))}",
        control_url=f"http://127.0.0.1:{os.getenv('CONTROL_PLANE_PORT', '9090')}",
        control_token=os.getenv('CONTROL_PLANE_TOKEN', ''))
    web.run_app(app, host='127.0.0.1', port=args.port, access_log=None)
