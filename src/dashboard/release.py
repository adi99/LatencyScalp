"""Dashboard routes for process operations, audit history and historical analytics."""
import asyncio
import time
from uuid import uuid4
from aiohttp import ClientError, ClientSession, ClientTimeout, web
from . import analytics


CONTROL_WAIT_SECONDS = 15


def register_release(app, reader, journal, *, supervisor_url, token, preferences=None):
    if preferences is None:
        from .preferences import Preferences
        preferences = Preferences()

    async def proxy(path, method='GET', body=None, actor='local-operator'):
        if not token:
            raise web.HTTPServiceUnavailable(text='Set CONTROL_PLANE_TOKEN and start the local supervisor')
        try:
            async with ClientSession(timeout=ClientTimeout(total=5)) as client:
                async with client.request(method, supervisor_url + path, json=body,
                    headers={'Authorization': 'Bearer ' + token, 'X-Operator': actor}) as response:
                    if response.status >= 400:
                        raise web.HTTPConflict(text='Supervisor rejected this command. Check for another running operation, mode or confirmation.')
                    return await response.json()
        except (ClientError, OSError, ValueError, asyncio.TimeoutError):
            raise web.HTTPServiceUnavailable(text='Supervisor unavailable. An interrupted command may still be running; retry with the same command ID.') from None

    async def operations(request):
        try:
            return web.json_response(await proxy('/status'))
        except web.HTTPException:
            return web.json_response({'supervisor_online': False, 'engine_online': False, 'mode': 'unknown',
                'trading_mode': 'unknown', 'positions': None, 'orders': None, 'commands': journal.commands(),
                'reasons': ['Supervisor unavailable; engine may still be running. Supervisor output is in data/supervisor.log']})

    async def command(request):
        try:
            data = await request.json()
            if not isinstance(data, dict):
                raise ValueError()
            # Actor comes from the authenticated session, never the request body.
            actor = request.get('actor', 'local-operator')
            result = await proxy('/commands', 'POST', data, actor)
            return web.json_response(result, status=202)
        except (ValueError, KeyError, TypeError):
            raise web.HTTPBadRequest(text='Invalid or conflicting command') from None

    async def capture_baseline(request):
        return web.json_response(await proxy('/latency-baseline', 'POST',
            {'revision': await asyncio.to_thread(preferences.revision)}, request.get('actor', 'local-operator')))

    async def control(request):
        # Pause and resume share the supervisor's command queue with
        # Operations, so both pages get the same checks and history.
        action = request.match_info['action']
        actor = request.get('actor', 'local-operator')
        status = await proxy('/status')
        if not status.get('engine_online'):
            raise web.HTTPServiceUnavailable(text='Engine is unavailable; no action was confirmed')
        if action == 'resume':
            revision = await asyncio.to_thread(preferences.revision)
        else:
            revision = status.get('revision') or ''
        item = {'id': str(uuid4()), 'action': action, 'mode': status.get('mode'), 'revision': revision}
        result = await proxy('/commands', 'POST', item, actor)
        deadline = time.monotonic() + CONTROL_WAIT_SECONDS
        while result['state'] in ('requested', 'running') and time.monotonic() < deadline:
            await asyncio.sleep(.5)
            commands = (await proxy('/status')).get('commands', [])
            result = next((c for c in commands if c['id'] == item['id']), result)
        if result['state'] == 'completed':
            return web.json_response({'state': 'completed', 'message': result['message']})
        if result['state'] in ('requested', 'running'):
            return web.json_response({'state': result['state'], 'message': 'Still in progress; follow it in Operations.'}, status=202)
        raise web.HTTPConflict(text=result['message'])

    async def activity(request):
        try:
            result = await asyncio.to_thread(journal.activity, int(request.query.get('offset', 0)))
        except ValueError:
            raise web.HTTPBadRequest(text='Invalid pagination') from None
        return web.json_response(result)

    async def report(request):
        try:
            f = analytics.filters(request.query)
            if request.path.endswith('.csv'):
                csv = await asyncio.to_thread(analytics.export, reader, f)
                return web.Response(text=csv, content_type='text/csv', headers={
                    'Content-Disposition': 'attachment; filename="latencyscalp-exit-fills.csv"'})
            return web.json_response(await asyncio.to_thread(analytics.report, reader, f))
        except ValueError as exc:
            raise web.HTTPBadRequest(text=str(exc)) from None
        except Exception:
            raise web.HTTPServiceUnavailable(text='Historical analytics unavailable; no results were fabricated') from None

    app.router.add_get('/api/operations', operations)
    app.router.add_post('/api/latency-baseline', capture_baseline)
    app.router.add_post('/api/commands', command)
    app.router.add_post('/api/control/{action:pause|resume}', control)
    app.router.add_get('/api/activity', activity)
    app.router.add_get('/api/analytics', report)
    app.router.add_get('/api/exports/trades.csv', report)
