"""Local monitoring server: python -m src.dashboard [--demo]."""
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
FAILED_LOGIN_DELAY_SECONDS = 0.5
FAILED_LOGIN_LIMIT = 10
MIN_DASHBOARD_TOKEN_LENGTH = 16


def create_app(reader, token, *, control_url='http://127.0.0.1:9090', control_token='', demo=False, interval=2, preferences=None,
               journal=None, supervisor_url='http://127.0.0.1:9091'):
    from .operations import Journal
    from .preferences import Preferences
    journal = journal or Journal(':memory:')
    preferences = preferences or Preferences(demo=demo)
    demo_state = {'mode': 'active', 'online': True}
    app = web.Application(client_max_size=32768)
    sessions = {}
    peers = {}
    snapshot = {'sequence': 0, 'ledger_available': False, 'engine_online': False, 'error': 'Connecting to ledger',
                'positions': [], 'orders': {'items': [], 'total': 0}, 'trades': {'items': [], 'total': 0}, 'feeds': {}}

    def authorized(request):
        session = request.cookies.get('monitor_session', '')
        return sessions.get(session, 0) > time.monotonic()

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
                    action = 'connection.' + provider + ('.test' if request.path.endswith('/test') else '.save')
            elif request.path in ('/api/control/pause', '/api/control/resume'):
                action = 'legacy.' + request.path.rsplit('/', 1)[1]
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
            revision = (await asyncio.to_thread(preferences.read))['revision'] if action == 'settings.save' or action.startswith('connection.') else None
            await asyncio.to_thread(journal.audit, request['actor'], action, outcome(response.status), revision)
        return response

    def outcome(status):
        return 'accepted' if status < 400 else 'rejected' if status < 500 else 'failed_or_unconfirmed'
    app.middlewares.append(security)
    failed_logins = []

    async def login(request):
        # The correct token is checked first so that a flood of bad guesses
        # from any local process can never lock the operator out. Guessing is
        # bounded by the token's strength (enforced at startup) and slowed by
        # the per-failure delay; past the limit failures report 429.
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
        for key in list(sessions):
            if sessions[key] <= now:
                del sessions[key]
        if len(sessions) >= 32:
            del sessions[next(iter(sessions))]
        session = secrets.token_urlsafe(32)
        sessions[session] = now + 8 * 3600
        response = web.json_response({'authenticated': True})
        response.set_cookie('monitor_session', session, httponly=True, samesite='Strict', max_age=8*3600)
        return response

    async def logout(request):
        sessions.pop(request.cookies.get('monitor_session'), None)
        response = web.json_response({'authenticated': False})
        response.del_cookie('monitor_session')
        return response

    async def state(request):
        return web.json_response(snapshot)

    async def page(request):
        try:
            if demo:
                items = snapshot[request.match_info['view']]
                search = request.query.get('search', '').lower()
                mode = request.query.get('mode', 'all')
                filtered = [r for r in items['items'] if search in r['ticker'].lower() and (mode == 'all' or r['mode'] == mode)]
                return web.json_response({**items, 'items': filtered, 'total': len(filtered)})
            data = await asyncio.to_thread(reader.page, request.match_info['view'],
                int(request.query.get('limit', 25)), int(request.query.get('offset', 0)),
                request.query.get('search', ''), request.query.get('mode', 'all'))
            return web.json_response(data)
        except ValueError:
            raise web.HTTPBadRequest(text='Invalid filter or pagination')
        except Exception:
            return web.json_response({'error': 'Ledger unavailable'}, status=503)

    async def stream(request):
        if len(peers) >= 32:
            raise web.HTTPTooManyRequests()
        ws = web.WebSocketResponse(heartbeat=20, max_msg_size=1024)
        await ws.prepare(request)
        peers[ws] = request.cookies['monitor_session']
        try:
            await ws.send_json(snapshot)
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

    async def run_updates(app):
        nonlocal snapshot
        async with ClientSession(timeout=ClientTimeout(total=1)) as client:
            while True:
                started = time.monotonic()
                if demo:
                    from .demo import demo_snapshot
                    data = demo_snapshot()
                    data['positions'] = [p for p in data['positions'] if p['id'] not in demo_state.get('exited', set())]
                    data['positions_total'] = len(data['positions'])
                    data['process_instance'] = 'preview'
                    for p in data['positions']:
                        p['exit_token'] = p['id']
                    data.update(trading_mode=demo_control(), ready=demo_control() == 'active', engine_online=demo_state['online'])
                    if not demo_state['online']:
                        data.update(positions=[], positions_total=0, exposure='0')
                else:
                    try:
                        data = await asyncio.to_thread(reader.snapshot)
                    except Exception:
                        data = {'ledger_available': False, 'positions': [], 'positions_total': None,
                                'orders': {'items': [], 'total': 0}, 'trades': {'items': [], 'total': 0},
                                'error': 'Ledger unavailable. Start or configure the bot; existing data is never created or migrated by this service.'}
                    data.update(engine_online=False, mode='unknown', trading_mode='offline', ready=False, feeds={})
                    try:
                        async with client.get(control_url + '/status', headers={'Authorization': f'Bearer {control_token}'}) as response:
                            response.raise_for_status()
                            status = await response.json()
                        data.update(engine_online=True, mode=status.get('operating_mode', 'unknown'),
                            process_instance=status.get('process_instance'),
                            trading_mode=status.get('trading_mode', 'unknown'), ready=bool(status.get('ready')),
                            feeds={k: status.get('feeds', {}).get(k) for k in ('kalshi_connected', 'pinnodds_connected', 'pinnodds_age_seconds', 'books_synchronized')},
                            alerts=[a.get('code', 'unknown') for a in status.get('alerts', [])],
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
                data.update(sequence=snapshot['sequence'] + 1, observed_at=time.time(), demo=demo)
                snapshot = data
                for ws in list(peers):
                    try:
                        if sessions.get(peers[ws], 0) <= time.monotonic():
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
        task = asyncio.create_task(run_updates(app))
        yield
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
        for ws in list(peers):
            await ws.close(code=1001, message=b'Server shutdown')

    app.cleanup_ctx.append(lifecycle)
    app.router.add_post('/api/session', login)
    app.router.add_delete('/api/session', logout)
    app.router.add_get('/api/snapshot', state)
    app.router.add_get('/api/{view:orders|trades}', page)
    app.router.add_get('/api/stream', stream)
    from .product import register_product
    demo_control = register_product(app, control_url=control_url, control_token=control_token, demo=demo, preferences=preferences, demo_state=demo_state)
    from .release import register_release
    register_release(app, reader, journal, supervisor_url=supervisor_url, token=control_token,
                     demo_state=demo_state, demo=demo, preferences=preferences)
    app.router.add_get('/', index)
    assets = ROOT / 'dashboard' / 'dist' / 'assets'
    if assets.exists():
        app.router.add_static('/assets/', assets)
    return app


def main():
    load_dotenv(ROOT / '.env')
    parser = argparse.ArgumentParser(description='Local LatencyScalp dashboard')
    parser.add_argument('--port', type=int, default=8080)
    parser.add_argument('--demo', action='store_true', help='Use clearly labelled synthetic data, no bot or ledger access')
    args = parser.parse_args()
    configured = os.getenv('DASHBOARD_TOKEN')
    if configured and not args.demo and len(configured) < MIN_DASHBOARD_TOKEN_LENGTH:
        raise SystemExit(f'DASHBOARD_TOKEN must be at least {MIN_DASHBOARD_TOKEN_LENGTH} characters; '
                         'remove it to have a random token generated')
    token = 'demo' if args.demo else configured or secrets.token_urlsafe(24)
    if not os.getenv('DASHBOARD_TOKEN') or args.demo:
        print('Dashboard access token:', token)
    path = Path(sqlite_database_path(os.getenv('LEDGER_DATABASE_URL', 'sqlite+aiosqlite:///./data/ledger.db')))
    if not path.is_absolute():
        path = ROOT / path
    from .operations import Journal
    app = create_app(LedgerReader(path), token, demo=args.demo,
        journal=Journal(':memory:' if args.demo else None),
        supervisor_url=f"http://127.0.0.1:{int(os.getenv('SUPERVISOR_PORT', '9091'))}",
        control_url=f"http://127.0.0.1:{os.getenv('CONTROL_PLANE_PORT', '9090')}",
        control_token=os.getenv('CONTROL_PLANE_TOKEN', ''))
    web.run_app(app, host='127.0.0.1', port=args.port, access_log=None)
