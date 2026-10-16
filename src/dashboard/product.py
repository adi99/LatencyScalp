"""Authenticated dashboard operations; exchange order submission is not exposed."""
import asyncio
import time
from aiohttp import ClientError, ClientSession, ClientTimeout, web
from .preferences import (
    CONNECTIONS, DEFAULT_SPORTSMELD_PLAN, SPORTSMELD_CUSTOM_FIELDS, Preferences, sportsmeld_plan_limits,
)
from src.matching.sportsmeld_plans import plan_summary as sportsmeld_plan_summary
from src.pinnacle.account import classify_account
from src.utils.provider_errors import explain


async def pinnodds_capability(client, values, rest_ok, account=None):
    """Use the provider panel's read-only account endpoint, never a second SSE socket.

    ``account`` is the ``/panel/api/me`` body when the caller already read it.
    """
    state = 'unknown'
    plan = None
    try:
        response = None
        if account is None:
            response = await client.get('https://pinnodds.com/panel/api/me',
                headers={'x-api-key': values['PINNODDS_API_KEY']}, allow_redirects=False)
        try:
            if response is None or response.status == 200:
                if account is None:
                    account = await response.json()
                plan = classify_account(account)
                feature = account.get('plan', {}).get('features', {}).get('sse')
                expiry = account.get('plan_expires_at')
                if isinstance(feature, bool):
                    state = 'available' if feature else 'unavailable'
                    if expiry is not None:
                        if not isinstance(expiry, (int, float)) or isinstance(expiry, bool):
                            state = 'unknown'
                        elif expiry <= time.time() * 1000:
                            state = 'unavailable'
        finally:
            if response is not None:
                response.release()
    except (ClientError, OSError, asyncio.TimeoutError, ValueError, AttributeError, TypeError):
        pass
    if plan is not None and state == 'unknown' and plan.sse is not None:
        state = 'available' if plan.sse and not plan.expired else 'unavailable'
    plan_name = (plan.label or plan.plan_id) if plan is not None else None
    plan_text = ''
    if plan is not None and plan.usable:
        plan_text = f' Plan: {plan_name} (the engine uses {plan.plan}).'
    elif plan_name:
        plan_text = f' Plan: {plan_name}.'
    error = None
    if plan is not None and plan.expired:
        error = explain('pinnodds', None, 'plan_expired')
    elif state == 'unavailable':
        error = explain('pinnodds', 403, 'plan_lacks_sse')
    return {'ok': rest_ok and state == 'available', 'rest_ok': rest_ok, 'sse': state, 'error': error,
            'plan': plan.plan if plan is not None and plan.usable else None, 'plan_label': plan_name,
            'message': f'REST: {"authenticated" if rest_ok else "verification failed"}. '
                       f'SSE entitlement: {state}.{plan_text} Feed health is checked by the engine; '
                       'no test stream was opened.'}


async def polymarket_probe(values, client, gateway_factory=None):
    """Region access, API-credential derivation and balance. Never places an order."""
    from src.polymarket_venue.gateway import SdkPolymarketGateway, check_geoblock
    try:
        geo = await check_geoblock(client)
    except Exception:
        return {'ok': False, 'message': 'Could not reach Polymarket to check region access. Check the network and try again.'}
    region = geo.get('country') or 'unknown'
    if geo.get('blocked'):
        return {'ok': False, 'error': explain('polymarket', None, 'geoblocked', f'geoblock: {region}'),
                'message': f'Polymarket blocks trading from this network ({region}). The engine will block Polymarket entries.'}
    if gateway_factory is None:
        try:
            import polymarket  # noqa: F401  (native dependencies can be blocked by OS policy)
        except (ImportError, OSError):
            return {'ok': False, 'message': 'The Polymarket SDK could not load on this computer (see docs/POLYMARKET.md). The key was saved but not verified.'}
    session = values.get('POLYMARKET_SESSION_KEY')
    if session and not values.get('POLYMARKET_WALLET_ADDRESS'):
        return {'ok': False, 'message': 'A session key trades for your Deposit Wallet: save its Deposit Wallet address with the session key in Connections first.'}
    factory = gateway_factory or SdkPolymarketGateway
    # Tests the wallet the engine will trade: the saved address, or for a
    # wallet private key with none saved, the key's own Deposit Wallet.
    gateway = factory(private_key=session or values['POLYMARKET_PRIVATE_KEY'],
                      wallet=values.get('POLYMARKET_WALLET_ADDRESS') or None)
    try:
        await gateway.start()
        balance = await gateway.collateral_balance()
        closed_only = await gateway.closed_only()
        wallet = gateway.wallet
    except Exception as error:
        status = getattr(error, 'status', None)
        return {'ok': False, 'error': explain('polymarket', status if isinstance(status, int) else None, None, str(error)),
                'message': 'Polymarket rejected the key or wallet, or is unreachable. Check the key, wallet address and network.'}
    finally:
        try:
            await gateway.close()
        except Exception:
            pass
    if closed_only:
        return {'ok': False, 'error': explain('polymarket', None, 'close_only'),
                'message': f'Wallet {wallet} is in close-only mode: positions can be closed but not opened.'}
    return {'ok': True, 'message': f'Region {region} allowed. Wallet {wallet} authenticated; {balance:.2f} pUSD available. No order was placed.'}


def sportsmeld_plan_check(values, reported_limit):
    """Confirm access, and that the chosen plan matches the rate SportsMeld reports for the token."""
    try:
        # A connection saved before plans were chosen uses the default plan, as the engine does.
        plan = sportsmeld_plan_limits({**values, 'SPORTSMELD_PLAN': values.get('SPORTSMELD_PLAN') or DEFAULT_SPORTSMELD_PLAN})
    except ValueError as error:
        return {'ok': False, 'message': f'SportsMeld token verified, but the plan is not usable: {error}.'}
    summary = f'Plan {sportsmeld_plan_summary(plan)}; the bot uses only these limits.'
    try:
        reported = float(reported_limit)
    except (TypeError, ValueError):
        return {'ok': True, 'message': f'SportsMeld token and event-matching access verified. {summary}'}
    if reported < plan.requests_per_second:
        return {'ok': False, 'message': (
            f"SportsMeld allows this token {reported:g} requests/second, less than the {plan.name} plan's "
            f'{plan.requests_per_second:g}. Choose the plan you hold; until then the bot paces at {reported:g}.')}
    if reported > plan.requests_per_second:
        return {'ok': True, 'message': (
            f"SportsMeld token verified. It allows {reported:g} requests/second, more than the {plan.name} plan's "
            f'{plan.requests_per_second:g}: if you hold a higher plan, choose it to use its limits. {summary}')}
    return {'ok': True, 'message': f'SportsMeld token, event matching and plan verified. {summary}'}


async def probe(name, values):
    """Use fixed service origins and read-only requests; never follow redirects with secrets."""
    async with ClientSession(timeout=ClientTimeout(total=10)) as client:
        if name in ('polymarket', 'polymarket_session'):
            return await polymarket_probe(values, client)
        if name.startswith('kalshi_'):
            from src.kalshi.auth import KalshiAuth
            prefix = 'KALSHI_DEMO' if name == 'kalshi_demo' else 'KALSHI_PROD'
            auth = await asyncio.to_thread(KalshiAuth, values[prefix + '_API_KEY_ID'], values[prefix + '_PRIVATE_KEY'])
            origin = 'https://external-api.demo.kalshi.co' if name == 'kalshi_demo' else 'https://external-api.kalshi.com'
            path = '/trade-api/v2/portfolio/balance'
            response = await client.get(origin + path, headers=auth.get_headers('GET', path), allow_redirects=False)
        elif name == 'pinnodds':
            # The account endpoint authenticates the key and names its plan in
            # one small request; a full odds board would spend the plan's REST
            # allowance (Stream: 100 a day, counted by Pinnodds across restarts).
            response = await client.get('https://pinnodds.com/panel/api/me',
                                        headers={'x-api-key': values['PINNODDS_API_KEY']}, allow_redirects=False)
        elif name == 'sportsmeld':
            # Unlike public demo name pairs, match-events always requires an active token.
            response = await client.post('https://sportsmeld.arbitragex.pro/api/match-events',
                json={'sport': 'soccer', 'sources': [
                    {'name': 'connection_check_a', 'events': [{'id': 'a', 'left': 'Arsenal', 'right': 'Chelsea'}]},
                    {'name': 'connection_check_b', 'events': [{'id': 'b', 'left': 'Arsenal', 'right': 'Chelsea'}]}]},
                headers={'Authorization': 'Bearer ' + values['SPORTSMELD_API_KEY']}, allow_redirects=False)
        else:
            response = await client.get('https://betfair-odds.com/betfair/v1/me',
                headers={'x-portal-apikey': values['BETFAIR_ODDS_API_KEY']}, allow_redirects=False)
        try:
            ok = 200 <= response.status < 300
            if name == 'pinnodds':
                if not ok:
                    # Documented REST errors carry {"error": code} (docs#errors).
                    try:
                        data = await response.json(content_type=None)
                        code = data.get('error') if isinstance(data, dict) else None
                    except Exception:
                        code = None
                    error = explain('pinnodds', response.status, code)
                    return {'ok': False, 'rest_ok': False, 'sse': 'unknown', 'error': error,
                            'message': f"{error['title']}. {error['cause']}"}
                try:
                    account = await response.json(content_type=None)
                except Exception:
                    account = None
                finally:
                    response.release()
                return await pinnodds_capability(client, values, ok, account if isinstance(account, dict) else None)
            if name == 'sportsmeld':
                messages = {
                    401: 'SportsMeld rejected the token: invalid or expired. Use the separate SportsMeld token, not your Pinnodds key.',
                    403: 'SportsMeld token is valid but has no active plan or event-matching permission. Activate the SportsMeld plan with the provider.',
                    429: 'SportsMeld rate limit reached. Wait before testing again.',
                    400: 'SportsMeld rejected the test request or plan limits.',
                    422: 'SportsMeld rejected the test request format.',
                }
                if ok:
                    data = await response.json()
                    ok = isinstance(data, dict) and isinstance(data.get('matched'), list)
                    if not ok:
                        return {'ok': False, 'message': 'SportsMeld returned an unexpected response; access could not be verified.'}
                    return sportsmeld_plan_check(values, response.headers.get('X-RateLimit-Limit'))
                try:
                    data = await response.json(content_type=None)
                except Exception:
                    data = None
                detail = data.get('detail') if isinstance(data, dict) and isinstance(data.get('detail'), str) else None
                code = data.get('error') if isinstance(data, dict) else None
                return {'ok': False, 'error': explain('sportsmeld', response.status, code, detail),
                        'message': messages.get(response.status, f'SportsMeld returned HTTP {response.status}. Try again later or check provider availability.')}
            if name == 'betfair' and ok:
                account = await response.json()
                enabled = account.get('active') is True and account.get('ws_active') is True and 'ws_live' in account.get('capabilities', [])
                return {'ok': enabled, 'message': 'Key and live-stream entitlement verified. Feed health is checked by the engine.' if enabled else 'Key accepted, but an active live-stream entitlement is missing.'}
            result = {'ok': ok, 'message': 'Authenticated request succeeded.' if ok else f'Service returned HTTP {response.status}. Check key and subscription.'}
            if not ok and name.startswith('kalshi_'):
                # Kalshi REST errors: {"error": {"code", "message", "details"}}.
                try:
                    data = await response.json(content_type=None)
                except Exception:
                    data = None
                inner = data.get('error') if isinstance(data, dict) else None
                code = inner.get('code') if isinstance(inner, dict) and isinstance(inner.get('code'), str) else None
                detail = (inner.get('message') or inner.get('details')) if isinstance(inner, dict) else None
                result['error'] = explain('kalshi', response.status, code, detail)
                result['message'] = f"{result['error']['title']}. {result['error']['cause']}"
            return result
        finally:
            response.release()


def register_product(app, *, control_url, control_token, preferences=None):
    store = preferences or Preferences()
    lock = asyncio.Lock()
    last_probe = {}

    async def engine(path='/status', method='GET', payload=None):
        if not control_token:
            raise web.HTTPServiceUnavailable(text='CONTROL_PLANE_TOKEN is not configured for the dashboard')
        try:
            async with ClientSession(timeout=ClientTimeout(total=15)) as client:
                async with client.request(method, control_url + path, json=payload, headers={'Authorization': 'Bearer ' + control_token}) as response:
                    if response.status == 401:
                        raise web.HTTPServiceUnavailable(text='Engine control authentication failed')
                    data = await response.json()
                    if response.status >= 400:
                        raise web.HTTPConflict(text=data.get('error', 'Engine rejected action'))
                    return data
        except (ClientError, OSError, asyncio.TimeoutError, ValueError):
            raise web.HTTPServiceUnavailable(text='Engine is unavailable; no action was confirmed') from None

    async def body(request):
        try:
            data = await request.json()
        except (ValueError, TypeError):
            raise web.HTTPBadRequest(text='Expected a JSON object')
        if not isinstance(data, dict):
            raise web.HTTPBadRequest(text='Expected a JSON object')
        return data

    async def read(request):
        try:
            data = await asyncio.to_thread(store.public)
            status = await engine()
            data.update(engine_online=True, applied_revision=status.get('dashboard_revision'),
                        trading_mode=status.get('trading_mode'), operating_mode=status.get('operating_mode', 'unknown'), reasons=status.get('not_ready_reasons', []),
                        running_venues=status.get('trading_venues'))
        except web.HTTPException as exc:
            data.update(engine_online=False, applied_revision=None, trading_mode='offline', reasons=[exc.text],
                        running_venues=None)
        return web.json_response(data)

    async def save(request):
        data = await body(request)
        async with lock:
            try:
                await asyncio.to_thread(store.save, data.get('values'), data.get('revision'), data.get('reset', []))
            except ValueError as exc:
                raise web.HTTPBadRequest(text=str(exc)) from None
            except Exception:
                raise web.HTTPServiceUnavailable(text='Could not persist settings') from None
        return web.json_response({'saved': True, 'message': 'Saved for the next engine restart.'})

    async def credential(request):
        data = await body(request)
        name = request.match_info['name']
        message = 'Saved securely. Applies after engine restart.'
        async with lock:
            try:
                preferred = (await asyncio.to_thread(store.public))['values']
                saved = await asyncio.to_thread(store.save_credential, name, data.get('values'), data.get('revision'), data.get('private_key_pem'))
            except ValueError as exc:
                raise web.HTTPBadRequest(text=str(exc)) from None
            except Exception:
                raise web.HTTPServiceUnavailable(text='Credential store unavailable; credentials were not activated') from None
            if name == 'kalshi_demo':
                message = 'Saved securely. Demo uses the primary account (0) without an order group. Applies after engine restart.'
            elif name.startswith('kalshi_'):
                from .kalshi_setup import discover_account, account_fields
                from src.utils.account_routing import account_routing
                try:
                    sub_field, group_field = account_fields(name)
                    sub, group = account_routing(int(preferred.get(sub_field) or 0), preferred.get(group_field))
                    settings = {sub_field: sub, group_field: group or ''}
                    if group:
                        credentials = await asyncio.to_thread(store.credential, name)
                        discovered = await discover_account(name, credentials, settings)
                        if discovered != settings:
                            raise ValueError('The configured subaccount and order group were not confirmed by Kalshi.')
                    await asyncio.to_thread(store.save, settings, saved['revision'])
                    message = (f"Saved securely. Using subaccount {sub} and order group {group}." if group else
                               'Saved securely. Using primary account (0) without an order group.') + ' Applies after engine restart.'
                except ValueError as exc:
                    message = 'Credentials saved; account setup incomplete. ' + str(exc)
                except Exception:
                    message = 'Credentials saved; account setup incomplete. Could not discover and save Kalshi account settings. Check access and network, then save the connection again.'
        return web.json_response({'saved': True, 'message': message})

    async def remove_credential(request):
        data = await body(request)
        async with lock:
            try:
                await asyncio.to_thread(store.remove_credential, request.match_info['name'], data.get('revision'))
            except ValueError as exc:
                raise web.HTTPBadRequest(text=str(exc)) from None
            except Exception:
                raise web.HTTPServiceUnavailable(text='Credential store unavailable; the credential was not removed') from None
        return web.json_response({'removed': True, 'message': 'Removed. After the next engine restart, .env or file credentials apply.'})

    async def test(request):
        name = request.match_info['name']
        if name not in CONNECTIONS:
            raise web.HTTPNotFound()
        if time.monotonic() - last_probe.get(name, -100) < 10:
            raise web.HTTPTooManyRequests(text='Wait ten seconds before testing again')
        last_probe[name] = time.monotonic()
        try:
            values = await asyncio.to_thread(store.credential, name)
            if not values:
                raise web.HTTPBadRequest(text='Save this connection first')
            if name in ('polymarket', 'polymarket_session'):
                wallet = (await asyncio.to_thread(store.public))['values'].get('POLYMARKET_WALLET_ADDRESS')
                values = {**values, 'POLYMARKET_WALLET_ADDRESS': wallet}
            elif name == 'sportsmeld':
                # The plan is a plain setting saved with the key.
                saved = (await asyncio.to_thread(store.public))['values']
                values = {**values, **{k: saved.get(k, '') for k in ('SPORTSMELD_PLAN', *SPORTSMELD_CUSTOM_FIELDS)}}
            return web.json_response(await probe(name, values))
        except web.HTTPException:
            raise
        except Exception as error:
            result = {'ok': False, 'message': 'Connection test failed. Check credentials, key file and network.'}
            provider = 'kalshi' if name.startswith('kalshi_') else name
            if provider in ('pinnodds', 'sportsmeld', 'kalshi') and isinstance(error, (ClientError, OSError, asyncio.TimeoutError)):
                result['error'] = explain(provider, None, detail=type(error).__name__)
            return web.json_response(result)

    async def exit_position(request):
        data = await body(request)
        from uuid import UUID
        required = {'id', 'ticker', 'side', 'mode', 'instance', 'position_token'}
        try:
            if set(data) != required or any(not isinstance(v, str) or len(v) > 255 for v in data.values()):
                raise ValueError()
            if str(UUID(data['id'])) != data['id']:
                raise ValueError()
        except (ValueError, TypeError):
            raise web.HTTPBadRequest(text='Invalid position exit request') from None
        return web.json_response(await engine('/exit_position', 'POST', data))

    app.router.add_get('/api/settings', read)
    app.router.add_put('/api/settings', save)
    app.router.add_put('/api/connections/{name}', credential)
    app.router.add_delete('/api/connections/{name}', remove_credential)
    app.router.add_post('/api/connections/{name}/test', test)
    app.router.add_post('/api/positions/exit', exit_position)
