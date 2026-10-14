"""Local monitoring server: python -m src.dashboard."""
import argparse
import asyncio
import hmac
import hashlib
import json
import math
import os
import secrets
import time
from contextlib import suppress
from decimal import Decimal
from pathlib import Path

from aiohttp import ClientSession, ClientTimeout, web
from dotenv import load_dotenv
from src.storage.sqlite import sqlite_database_path
from src.utils.logger import get_logger
from .queries import LedgerReader

ROOT = Path(__file__).resolve().parents[2]
logger = get_logger(__name__)
SECURITY_HEADERS = {
    'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff',
    'Content-Security-Policy': "default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; frame-ancestors 'none'",
}
# A wrong token is answered slowly; the right one never waits or is locked out.
# Since the right token always works, these only slow casual guessing; the real
# protection is the token's strength (see token_problem).
FAILED_LOGIN_DELAY_SECONDS = 0.5
FAILED_LOGIN_LIMIT = 10
MIN_DASHBOARD_TOKEN_LENGTH = 16
MIN_DASHBOARD_TOKEN_BITS = 80
SESSION_KEY_HEADER = 'X-Dashboard-Key'
SESSION_KEY_PROTOCOL = 'key.'
WS_PROTOCOL = 'latencyscalp'


def token_problem(token):
    """Why a configured DASHBOARD_TOKEN is too weak, or None."""
    if len(token) < MIN_DASHBOARD_TOKEN_LENGTH:
        return f'must be at least {MIN_DASHBOARD_TOKEN_LENGTH} characters'
    alphabet = sum(size for test, size in ((str.islower, 26), (str.isupper, 26), (str.isdigit, 10),
                                           (lambda c: not c.isalnum(), 33)) if any(test(c) for c in token))
    if len(set(token)) < 10 or len(token) * math.log2(alphabet) < MIN_DASHBOARD_TOKEN_BITS:
        return 'is too easy to guess; use a long random value'
    return None


def create_app(reader, token, *, control_url='http://127.0.0.1:9090', control_token='', interval=2, preferences=None,
               journal=None, supervisor_url='http://127.0.0.1:9091'):
    from .operations import Journal
    from .preferences import Preferences
    journal = journal or Journal(':memory:')
    preferences = preferences or Preferences()
    app = web.Application(client_max_size=32768)
    sessions = {}
    peers = {}
    snapshot = {'sequence': 0, 'ledger_available': False, 'engine_online': False, 'error': 'Connecting to ledger',
                'positions': [], 'orders': {'items': [], 'total': 0}, 'trades': {'items': [], 'total': 0}, 'feeds': {}}

    def authorized(request):
        # Browsers send the cookie to every port on this host, so the cookie
        # alone is not enough: the page also proves it holds the session key,
        # which other origins cannot read.
        session = sessions.get(request.cookies.get('monitor_session', ''))
        if not session or session['expires'] <= time.monotonic():
            return False
        supplied = request.headers.get(SESSION_KEY_HEADER, '')
        if not supplied and request.path == '/api/stream':
            # Browsers cannot set WebSocket headers; the key travels as a subprotocol.
            offered = (p.strip() for p in request.headers.get('Sec-WebSocket-Protocol', '').split(','))
            supplied = next((p[len(SESSION_KEY_PROTOCOL):] for p in offered if p.startswith(SESSION_KEY_PROTOCOL)), '')
        return hmac.compare_digest(supplied.encode(), session['key'].encode())

    def session_expired(cookie):
        return (sessions.get(cookie) or {}).get('expires', 0) <= time.monotonic()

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
        if request.path.startswith('/api/') and request.path != '/api/session' and not authorized(request):
            raise web.HTTPUnauthorized()
        request['actor'] = 'session:' + hashlib.sha256(request.cookies.get('monitor_session', '').encode()).hexdigest()[:16]
        action = None
        if request.method in ('POST', 'PUT', 'DELETE'):
            if request.path == '/api/settings': action = 'settings.save'
            elif request.path == '/api/session': action = 'session.login' if request.method == 'POST' else 'session.logout'
            elif request.path == '/api/commands': action = 'command.submit'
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

    async def login(request):
        # The correct token is checked first so that a flood of bad guesses
        # from any local process can never lock the operator out. That means
        # guessing is bounded only by the token's strength (enforced at
        # startup); the delay and 429 just slow casual attempts.
        try:
            body = await request.json()
        except (ValueError, TypeError):
            raise web.HTTPBadRequest(text='Expected a JSON object')
        if not isinstance(body, dict):
            raise web.HTTPBadRequest()
        supplied = body.get('token', '')
        if not isinstance(supplied, str) or not hmac.compare_digest(supplied.encode(), token.encode()):
            now = time.monotonic()
            failed_logins[:] = [t for t in failed_logins[-1000:] if t > now - 60]
            failed_logins.append(now)
            await asyncio.sleep(FAILED_LOGIN_DELAY_SECONDS)
            if len(failed_logins) > FAILED_LOGIN_LIMIT:
                raise web.HTTPTooManyRequests(text='Too many failed logins; the correct token still works')
            raise web.HTTPUnauthorized()
        now = time.monotonic()
        for cookie in list(sessions):
            if sessions[cookie]['expires'] <= now:
                del sessions[cookie]
        if len(sessions) >= 32:
            del sessions[next(iter(sessions))]
        session = secrets.token_urlsafe(32)
        key = secrets.token_urlsafe(32)
        sessions[session] = {'expires': now + 8 * 3600, 'key': key}
        # The page keeps the key in this origin's storage and sends it with
        # every request; see authorized().
        response = web.json_response({'authenticated': True, 'key': key})
        response.set_cookie('monitor_session', session, httponly=True, samesite='Strict', max_age=8*3600)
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

    async def collect():
        try:
            data = await asyncio.to_thread(reader.snapshot)
        except Exception:
            data = {'ledger_available': False, 'positions': [], 'positions_total': None,
                    'orders': {'items': [], 'total': 0}, 'trades': {'items': [], 'total': 0},
                    'error': 'Ledger unavailable. Start or configure the bot; existing data is never created or migrated by this service.'}
        from .readiness import readiness
        data.update(readiness=readiness(None), engine_online=False, mode='unknown', trading_mode='offline', ready=False, feeds={},
                    provider_errors=[])
        try:
            async with http.get(control_url + '/status', headers={'Authorization': f'Bearer {control_token}'}) as response:
                response.raise_for_status()
                status = await response.json()
            data.update(readiness=readiness(status), engine_online=True, mode=status.get('operating_mode', 'unknown'),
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
                mark = status.get('position_marks', {}).get(p['id'])
                if mark and time.time() - mark['observed_at'] <= 3 and Decimal(str(mark['quantity'])) == Decimal(p['quantity']):
                    p['bid'] = mark['bid_cents']
                    p['quote_status'] = 'Fresh'
                    if p['entry_fees'] is not None:
                        p['unrealized_pnl'] = str(Decimal(p['quantity']) * Decimal(str(p['bid'])) / 100 - Decimal(p['cost']) - Decimal(str(p['entry_fees'])) - Decimal(str(mark['exit_fee'])))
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
        yield
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
        for ws in list(peers):
            await ws.close(code=1001, message=b'Server shutdown')
        await http.close()

    app.cleanup_ctx.append(lifecycle)
    app.router.add_post('/api/session', login)
    app.router.add_delete('/api/session', logout)
    app.router.add_get('/api/snapshot', state)
    app.router.add_get('/api/{view:orders|trades}', page)
    app.router.add_get('/api/stream', stream)
    from .product import register_product
    register_product(app, control_url=control_url, control_token=control_token, preferences=preferences)
    from .release import register_release
    register_release(app, reader, journal, supervisor_url=supervisor_url, token=control_token,
                     preferences=preferences)
    app.router.add_get('/', index)
    assets = ROOT / 'dashboard' / 'dist' / 'assets'
    if assets.exists():
        app.router.add_static('/assets/', assets)
    return app


def main():
    load_dotenv(ROOT / '.env')
    parser = argparse.ArgumentParser(description='Local LatencyScalp dashboard')
    parser.add_argument('--port', type=int, default=8080)
    args = parser.parse_args()
    configured = os.getenv('DASHBOARD_TOKEN')
    problem = token_problem(configured) if configured else None
    if problem:
        raise SystemExit(f'DASHBOARD_TOKEN {problem}; remove it to have a random token generated')
    token = configured or secrets.token_urlsafe(24)
    if not configured:
        print('Dashboard access token:', token)
    path = Path(sqlite_database_path(os.getenv('LEDGER_DATABASE_URL', 'sqlite+aiosqlite:///./data/ledger.db')))
    if not path.is_absolute():
        path = ROOT / path
    from .operations import Journal
    app = create_app(LedgerReader(path), token, journal=Journal(None),
        supervisor_url=f"http://127.0.0.1:{int(os.getenv('SUPERVISOR_PORT', '9091'))}",
        control_url=f"http://127.0.0.1:{os.getenv('CONTROL_PLANE_PORT', '9090')}",
        control_token=os.getenv('CONTROL_PLANE_TOKEN', ''))
    web.run_app(app, host='127.0.0.1', port=args.port, access_log=None)
