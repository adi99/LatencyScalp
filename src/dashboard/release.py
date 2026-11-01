"""Dashboard routes for process operations, audit history and historical analytics."""
import asyncio
import time
from uuid import UUID, uuid4
from aiohttp import ClientError, ClientSession, ClientTimeout, web
from . import analytics


CONTROL_WAIT_SECONDS = 15


def register_release(app, reader, journal, *, supervisor_url, token, preferences=None,
                     control_url='http://127.0.0.1:9090'):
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

    async def engine(path, method='GET'):
        """The engine's own control plane, used only while the supervisor is unreachable."""
        if not token:
            raise web.HTTPServiceUnavailable(text='CONTROL_PLANE_TOKEN is not configured for the dashboard')
        try:
            async with ClientSession(timeout=ClientTimeout(total=5 if method == 'POST' else 2)) as client:
                async with client.request(method, control_url + path,
                                          headers={'Authorization': 'Bearer ' + token}) as response:
                    data = await response.json()
                    if response.status >= 400 or not isinstance(data, dict):
                        raise web.HTTPConflict(text=(data.get('error') if isinstance(data, dict) else None)
                                               or 'Engine rejected the request')
                    return data
        except (ClientError, OSError, ValueError, asyncio.TimeoutError):
            raise web.HTTPServiceUnavailable(text='Engine is unavailable') from None

    async def operations(request):
        try:
            return web.json_response(await proxy('/status'))
        except web.HTTPException:
            pass
        offline = {'supervisor_online': False, 'engine_online': False, 'mode': 'unknown',
                   'trading_mode': 'unknown', 'positions': None, 'orders': None,
                   'commands': await asyncio.to_thread(journal.commands),
                   'reasons': ['Supervisor unavailable; engine may still be running. Supervisor output is in data/supervisor.log']}
        try:
            # Without the supervisor, report the engine directly so emergency
            # exit stays available while it is reachable.
            status = await engine('/status')
        except web.HTTPException:
            return web.json_response(offline)
        return web.json_response({**offline, 'engine_online': True,
            'mode': status.get('operating_mode', 'unknown'), 'trading_mode': status.get('trading_mode', 'unknown'),
            'instance': status.get('process_instance'), 'revision': status.get('dashboard_revision'),
            'positions': len(status.get('positions') or []), 'orders': len(status.get('orders') or []),
            'shutdown_requested': bool(status.get('shutdown_requested')),
            'emergency_exit_requested': bool(status.get('emergency_exit_requested')),
            'reasons': ['Supervisor unavailable; only emergency exit is offered, sent directly to the engine. '
                        'Supervisor output is in data/supervisor.log']})

    async def command(request):
        try:
            data = await request.json()
            if not isinstance(data, dict):
                raise ValueError()
            # Actor comes from the authenticated session, never the request body.
            actor = request.get('actor', 'local-operator')
        except (ValueError, KeyError, TypeError):
            raise web.HTTPBadRequest(text='Invalid or conflicting command') from None
        try:
            result = await proxy('/commands', 'POST', data, actor)
        except web.HTTPServiceUnavailable:
            if data.get('action') != 'emergency_exit':
                raise
            return await direct_emergency_exit(data, actor)
        return web.json_response(result, status=202)

    async def direct_emergency_exit(data, actor):
        # The engine's emergency exit is idempotent, so sending it here is safe
        # even if the supervisor also recorded and later delivers the command.
        try:
            await engine('/emergency_exit', 'POST')
        except web.HTTPException as exc:
            await asyncio.to_thread(journal.audit, actor, 'command.emergency_exit.direct', 'failed_or_unconfirmed')
            raise web.HTTPServiceUnavailable(
                text='Supervisor and engine are unavailable; emergency exit was not confirmed. '
                     + (exc.text or '')) from None
        await asyncio.to_thread(journal.audit, actor, 'command.emergency_exit.direct', 'accepted')
        return web.json_response({'id': data.get('id'), 'state': 'sent_to_engine', 'message':
            'Supervisor unavailable: emergency exit was sent directly to the engine. It is not in command '
            'history; follow the engine state and positions.'}, status=202)

    async def capture_baseline(request):
        source = 'engine'
        if request.can_read_body:
            try:
                data = await request.json()
            except ValueError:
                raise web.HTTPBadRequest(text='Expected a JSON object') from None
            source = data.get('source', 'engine') if isinstance(data, dict) else None
            if source not in ('engine', 'recorded'):
                raise web.HTTPBadRequest(text='Baseline source must be engine or recorded')
        return web.json_response(await proxy('/latency-baseline', 'POST',
            {'revision': await asyncio.to_thread(preferences.revision), 'source': source},
            request.get('actor', 'local-operator')))

    async def control(request):
        # Pause and resume share the supervisor's command queue with
        # Operations, so both pages get the same checks and history.
        action = request.match_info['action']
        actor = request.get('actor', 'local-operator')
        # The page may supply the command ID so that a retry after an
        # uncertain response reuses it rather than queueing a second command.
        command_id = str(uuid4())
        if request.can_read_body:
            try:
                data = await request.json()
                supplied = data.get('id') if isinstance(data, dict) else None
                if supplied is not None:
                    if not isinstance(supplied, str) or str(UUID(supplied)) != supplied:
                        raise ValueError()
                    command_id = supplied
            except (ValueError, TypeError):
                raise web.HTTPBadRequest(text='Invalid command ID') from None
        status = await proxy('/status')
        if not status.get('engine_online'):
            raise web.HTTPServiceUnavailable(text='Engine is unavailable; no action was confirmed')
        if action == 'resume':
            revision = await asyncio.to_thread(preferences.revision)
        else:
            revision = status.get('revision') or ''
        item = {'id': command_id, 'action': action, 'mode': status.get('mode'), 'revision': revision}
        try:
            result = await proxy('/commands', 'POST', item, actor)
        except web.HTTPServiceUnavailable:
            raise web.HTTPServiceUnavailable(text=f'Supervisor unavailable; command {command_id} may have been '
                                                  'recorded. Retry uses the same command ID.') from None
        deadline = time.monotonic() + CONTROL_WAIT_SECONDS
        while result['state'] in ('requested', 'running') and time.monotonic() < deadline:
            await asyncio.sleep(.5)
            try:
                commands = (await proxy('/status')).get('commands', [])
            except web.HTTPServiceUnavailable:
                # The command is recorded; only its outcome is unknown here.
                return web.json_response({'id': command_id, 'state': 'unconfirmed', 'message':
                    'The command was recorded, but its result could not be read. Follow it in Operations.'}, status=202)
            result = next((c for c in commands if c['id'] == item['id']), result)
        if result['state'] == 'completed':
            return web.json_response({'id': command_id, 'state': 'completed', 'message': result['message']})
        if result['state'] in ('requested', 'running'):
            return web.json_response({'id': command_id, 'state': result['state'],
                                      'message': 'Still in progress; follow it in Operations.'}, status=202)
        raise web.HTTPConflict(text=result['message'])

    async def activity(request):
        try:
            result = await asyncio.to_thread(journal.activity, int(request.query.get('offset', 0)))
        except ValueError:
            raise web.HTTPBadRequest(text='Invalid pagination') from None
        return web.json_response(result)

    async def remove_history(request):
        # {"ids": [...]} removes the selected rows; {"all": true} removes every row.
        kind = request.match_info['kind']
        try:
            data = await request.json()
            if not isinstance(data, dict) or set(data) not in ({'ids'}, {'all'}) or data.get('all') not in (None, True):
                raise ValueError('Send "ids" or "all": true')
            ids = None if data.get('all') else data['ids']
            if kind in ('commands', 'incident-effects'):
                # Queued or running commands and ongoing effects are kept.
                remove = journal.remove_commands if kind == 'commands' else journal.remove_incident_state
                removed, kept = await asyncio.to_thread(remove, ids)
                return web.json_response({'removed': removed, 'kept': kept})
            remove = {'audit': journal.remove_audit, 'incidents': journal.remove_incident_events}[kind]
            removed = await asyncio.to_thread(remove, ids)
            return web.json_response({'removed': removed, 'kept': 0})
        except ValueError as exc:
            raise web.HTTPBadRequest(text=str(exc) or 'Invalid selection') from None

    async def records(request):
        # Hiding only changes what Orders and Trade history list; the trading
        # ledger, positions, P&L and reconciliation are untouched.
        kind, verb = request.match_info['kind'], request.match_info['verb']
        try:
            data = await request.json()
            if not isinstance(data, dict) or set(data) not in ({'ids'}, {'all'}) or data.get('all') not in (None, True):
                raise ValueError('Send "ids" or "all": true')
            if verb == 'restore':
                count = await asyncio.to_thread(journal.restore_records, kind, None if data.get('all') else data['ids'])
                return web.json_response({'restored': count})
            ids = data['ids'] if 'ids' in data else await asyncio.to_thread(reader.record_ids, kind)
            count = 0
            for start in range(0, len(ids), 500):
                count += await asyncio.to_thread(journal.hide_records, kind, ids[start:start + 500])
            return web.json_response({'hidden': count})
        except ValueError as exc:
            raise web.HTTPBadRequest(text=str(exc) or 'Invalid selection') from None
        except Exception:
            raise web.HTTPServiceUnavailable(text='Ledger unavailable; nothing was hidden') from None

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
    app.router.add_post('/api/history/{kind:commands|audit|incidents|incident-effects}/remove', remove_history)
    app.router.add_post('/api/records/{kind:orders|trades}/{verb:hide|restore}', records)
    app.router.add_get('/api/analytics', report)
    async def opportunities(request):
        from . import opportunities as evidence
        try:
            if request.query.get('id'):
                result = await asyncio.to_thread(evidence.detail, reader, request.query['id'])
                if result is None:
                    raise web.HTTPNotFound(text='Opportunity evidence not found')
            else:
                result = await asyncio.to_thread(evidence.listing, reader, analytics.filters(request.query), int(request.query.get('offset', 0)))
            return web.json_response(result)
        except ValueError as exc:
            raise web.HTTPBadRequest(text=str(exc)) from None
        except web.HTTPException:
            raise
        except Exception:
            raise web.HTTPServiceUnavailable(text='Opportunity evidence unavailable; no stages were reconstructed') from None
    app.router.add_get('/api/opportunities', opportunities)
    app.router.add_get('/api/exports/trades.csv', report)
