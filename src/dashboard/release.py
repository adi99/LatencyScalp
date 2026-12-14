"""Dashboard routes for process operations, audit history and historical analytics."""
import asyncio
import logging
from aiohttp import ClientError, ClientSession, ClientTimeout, web
from . import analytics, feed_latency
from .operations import validate_command
from .trade_report import trade_pdf
from src.storage.trade_history import delete_exit_trades


def register_release(app, journal, *, supervisor_url, token, preferences=None,
                     control_url='http://127.0.0.1:9090', read_history):
    if preferences is None:
        from .preferences import Preferences
        preferences = Preferences()
    trade_removal_lock = asyncio.Lock()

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

    async def engine(path, method='GET', body=None):
        """The engine's own control plane, used only while the supervisor is unreachable."""
        if not token:
            raise web.HTTPServiceUnavailable(text='CONTROL_PLANE_TOKEN is not configured for the dashboard')
        try:
            async with ClientSession(timeout=ClientTimeout(total=5 if method == 'POST' else 2)) as client:
                async with client.request(method, control_url + path, json=body,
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
            'pinnodds_ws_observer': status.get('pinnodds_ws_observer'),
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
            if data.get('action') == 'emergency_exit':
                validate_command(data)
            # Actor comes from the authenticated session, never the request body.
            actor = request.get('actor', 'local-operator')
        except (ValueError, KeyError, TypeError) as exc:
            raise web.HTTPBadRequest(text=str(exc) or 'Invalid or conflicting command') from None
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
            await engine('/operator/emergency_exit', 'POST', {'mode': data['mode'], 'instance': data['instance']})
        except web.HTTPConflict:
            await asyncio.to_thread(journal.audit, actor, 'command.emergency_exit.direct', 'rejected')
            raise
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
        # Hiding only changes what Orders lists; the trading
        # ledger, positions, P&L and reconciliation are untouched.
        kind, verb = request.match_info['kind'], request.match_info['verb']
        try:
            data = await request.json()
            if not isinstance(data, dict):
                raise ValueError('Send "ids" or "all": true')
            restoring = verb == 'restore'
            apply = journal.restore_records if restoring else journal.hide_records
            ledger = data.get('ledger')
            if ledger is not None and ledger not in ('live', 'shadow'):
                raise ValueError('Invalid trading ledger')
            if data.get('all') is True and set(data) <= {'all', 'search', 'mode', 'ledger'}:
                ids, _ = await read_history(lambda selected: selected.record_ids(
                    kind, data.get('search', ''), data.get('mode', 'all'),
                    hidden_uri=journal.attach_uri, hidden_only=restoring), expected_ledger=ledger)
                count = await asyncio.to_thread(apply, kind, ids, bulk=True) if ids else 0
            elif 'ids' in data and set(data) <= {'ids', 'ledger'} and isinstance(data['ids'], list):
                if ledger is None:
                    count = await asyncio.to_thread(apply, kind, data['ids'])
                else:
                    count, _ = await read_history(lambda selected: apply(kind, data['ids']), expected_ledger=ledger)
            else:
                raise ValueError('Send "ids" or "all": true')
            return web.json_response({'restored' if restoring else 'hidden': count})
        except ValueError as exc:
            raise web.HTTPBadRequest(text=str(exc) or 'Invalid selection') from None
        except web.HTTPException:
            raise
        except Exception:
            raise web.HTTPServiceUnavailable(text='Ledger unavailable; nothing was hidden') from None

    async def delete_trades(request):
        try:
            data = await request.json()
            if not isinstance(data, dict) or not set(data) <= {'ids', 'all', 'search', 'mode', 'ledger', 'pdf'}:
                raise ValueError('Invalid trade selection')
            ledger = data.get('ledger')
            if ledger not in ('live', 'shadow'):
                raise ValueError('Refresh Trade History to identify the current ledger')
            ids = data.get('ids')
            if data.get('all') is True and 'ids' not in data:
                ids = None
            elif ('all' in data or not isinstance(ids, list) or not 1 <= len(ids) <= 500
                  or any(not isinstance(value, str) or not 1 <= len(value) <= 255 for value in ids)):
                raise ValueError('Select exit fills or choose all matching trades')
            download = data.get('pdf', False)
            if not isinstance(download, bool):
                raise ValueError('PDF download must be true or false')
            async with trade_removal_lock:
                (path, selection), ledger = await read_history(lambda selected: (
                    selected.path, selected.exit_trades(data.get('search', ''), data.get('mode', 'all'), ids,
                                                        report=download)
                ), expected_ledger=ledger)
                if not selection:
                    return web.json_response({'deleted': 0})
                fill_ids = selection
                if download:
                    try:
                        pdf = await asyncio.to_thread(trade_pdf, selection, ledger)
                    except Exception:
                        raise web.HTTPServiceUnavailable(text='The PDF could not be generated. The trades are still in the ledger.') from None
                    fill_ids = [row['id'] for row in selection]
                try:
                    count = await asyncio.to_thread(delete_exit_trades, path, fill_ids)
                except Exception:
                    raise web.HTTPServiceUnavailable(text='The ledger could not delete the trades.') from None
                if download and count:
                    return web.Response(body=pdf, content_type='application/pdf', headers={
                        'Content-Disposition': 'attachment; filename="latencyscalp-removed-trades.pdf"',
                        'X-Deleted-Count': str(count),
                    })
                return web.json_response({'deleted': count})
        except ValueError as exc:
            raise web.HTTPBadRequest(text=str(exc) or 'Invalid trade selection') from None
        except web.HTTPException:
            raise
        except Exception:
            raise web.HTTPServiceUnavailable(text='The trading ledger could not be read.') from None

    async def report(request):
        try:
            f = analytics.filters(request.query)
            if request.path.endswith('.csv'):
                csv, _ = await read_history(analytics.export, f, expected_ledger=request.query.get('ledger'))
                return web.Response(text=csv, content_type='text/csv', headers={
                    'Content-Disposition': 'attachment; filename="latencyscalp-exit-fills.csv"'})
            result, ledger = await read_history(analytics.report, f)
            return web.json_response({**result, 'ledger': ledger})
        except ValueError as exc:
            raise web.HTTPBadRequest(text=str(exc)) from None
        except web.HTTPException:
            raise
        except Exception:
            logging.getLogger(__name__).exception('Historical analytics failed')
            raise web.HTTPServiceUnavailable(text='Historical analytics unavailable; no results were fabricated') from None

    async def observer_report(request):
        try:
            result, ledger = await read_history(feed_latency.report)
        except web.HTTPException:
            raise
        except Exception:
            raise web.HTTPServiceUnavailable(text='Feed latency comparisons are unavailable.') from None
        return web.json_response({**result, 'ledger': ledger})

    app.router.add_get('/api/operations', operations)
    app.router.add_post('/api/latency-baseline', capture_baseline)
    app.router.add_post('/api/commands', command)
    app.router.add_get('/api/activity', activity)
    app.router.add_post('/api/history/{kind:commands|audit|incidents|incident-effects}/remove', remove_history)
    app.router.add_post('/api/records/{kind:orders}/{verb:hide|restore}', records)
    app.router.add_post('/api/records/trades/delete', delete_trades)
    app.router.add_get('/api/analytics', report)
    app.router.add_get('/api/feed-latency', observer_report)

    async def opportunities(request):
        from . import opportunities as evidence
        try:
            if request.query.get('id'):
                result, ledger = await read_history(evidence.detail, request.query['id'],
                                                    expected_ledger=request.query.get('ledger'))
                if result is None:
                    raise web.HTTPNotFound(text='Opportunity evidence not found')
            else:
                result, ledger = await read_history(evidence.listing, analytics.filters(request.query),
                                                    int(request.query.get('offset', 0)))
            return web.json_response({**result, 'ledger': ledger})
        except ValueError as exc:
            raise web.HTTPBadRequest(text=str(exc)) from None
        except web.HTTPException:
            raise
        except Exception:
            raise web.HTTPServiceUnavailable(text='Opportunity evidence unavailable; no stages were reconstructed') from None
    app.router.add_get('/api/opportunities', opportunities)
    app.router.add_get('/api/exports/trades.csv', report)
