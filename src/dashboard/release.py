"""Dashboard routes for process operations, audit history and historical analytics."""
import asyncio
from datetime import datetime, timezone
from aiohttp import ClientError, ClientSession, ClientTimeout, web
from . import analytics


def register_release(app, reader, journal, *, supervisor_url, token, demo_state, demo=False, preferences=None):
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
        if demo:
            return web.json_response({'supervisor_online': True, 'demo': True, 'engine_online': demo_state['online'],
                'mode': 'demo', 'trading_mode': demo_state['mode'], 'positions': 4 - len(demo_state.get('exited', set())) if demo_state['online'] else 0,
                'orders': 0, 'ready': demo_state['mode'] == 'active', 'process': {'state': 'running' if demo_state['online'] else 'stopped'},
                'commands': journal.commands(), 'reasons': []})
        try:
            return web.json_response(await proxy('/status'))
        except web.HTTPException:
            return web.json_response({'supervisor_online': False, 'engine_online': False, 'mode': 'unknown',
                'trading_mode': 'unknown', 'positions': None, 'orders': None, 'commands': journal.commands(),
                'reasons': ['Supervisor unavailable; engine may still be running']})

    async def command(request):
        try:
            data = await request.json()
            if not isinstance(data, dict):
                raise ValueError()
            # Actor comes from the authenticated session, never the request body.
            actor = request.get('actor', 'local-operator')
            if demo:
                data.pop('confirmation', None)
                if data.get('mode') != 'demo':
                    raise ValueError('Preview commands require demo mode')
                result = journal.submit(data, actor)
                if result['state'] == 'requested':
                    name = result['action']
                    demo_state['online'] = name not in ('shutdown', 'emergency_exit')
                    demo_state['mode'] = 'paused' if name in ('start', 'pause') else 'active' if name == 'resume' else 'offline'
                    journal.update(result['id'], 'completed', 'Simulated preview command; no engine or exchange was contacted')
                return web.json_response(journal.get(result['id']), status=202)
            result = await proxy('/commands', 'POST', data, actor)
            return web.json_response(result, status=202)
        except (ValueError, KeyError, TypeError):
            raise web.HTTPBadRequest(text='Invalid or conflicting command') from None

    async def activity(request):
        try:
            result = await asyncio.to_thread(journal.activity, int(request.query.get('offset', 0)))
        except ValueError:
            raise web.HTTPBadRequest(text='Invalid pagination') from None
        return web.json_response(result)

    async def report(request):
        try:
            f = analytics.filters(request.query)
            if demo:
                from .demo import demo_snapshot
                rows = demo_snapshot()['trades']['items']
                rows = [r for r in rows if f['start'] <= r['time'][:10] <= f['end'] and (f['mode'] == 'all' or r['mode'] == f['mode']) and (not f['sport'] or r['sport'].lower().replace(' ', '_') == f['sport'])]
                data = {**analytics.summarize(rows), 'filters': f, 'latency': None, 'verification': None,
                        'generated_at': datetime.now(timezone.utc).isoformat(), 'demo': True}
            elif request.path.endswith('.csv'):
                csv = await asyncio.to_thread(analytics.export, reader, f)
            else:
                data = await asyncio.to_thread(analytics.report, reader, f)
            if request.path.endswith('.csv'):
                if demo:
                    csv = analytics.csv_text(rows)
                return web.Response(text=csv, content_type='text/csv', headers={
                    'Content-Disposition': 'attachment; filename="latencyscalp-exit-fills.csv"'})
            return web.json_response(data)
        except ValueError as exc:
            raise web.HTTPBadRequest(text=str(exc)) from None
        except Exception:
            raise web.HTTPServiceUnavailable(text='Historical analytics unavailable; no results were fabricated') from None

    app.router.add_get('/api/operations', operations)
    app.router.add_post('/api/commands', command)
    app.router.add_get('/api/activity', activity)
    app.router.add_get('/api/analytics', report)
    app.router.add_get('/api/exports/trades.csv', report)
