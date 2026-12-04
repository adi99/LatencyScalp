"""Dashboard connection probes and Kalshi account setup."""

from unittest.mock import AsyncMock, MagicMock

import pytest

from src.dashboard.kalshi_setup import discover_account, ACCOUNT_FIELDS
from src.dashboard.preferences import Preferences, load_startup_preferences
from src.dashboard.product import probe


def response(status=200, data=None, headers=None):
    item = MagicMock(status=status)
    item.json = AsyncMock(return_value=data)
    item.headers = dict(headers or {})
    return item


def client_mock(monkeypatch):
    client = MagicMock()
    client.get = AsyncMock()
    client.post = AsyncMock()
    session = MagicMock()
    session.__aenter__ = AsyncMock(return_value=client)
    session.__aexit__ = AsyncMock(return_value=False)
    monkeypatch.setattr('src.dashboard.product.ClientSession', lambda **kwargs: session)
    return client


@pytest.mark.asyncio
@pytest.mark.parametrize('status,word', [(401, 'invalid or expired'), (403, 'no active plan'), (429, 'rate limit')])
async def test_sportsmeld_errors(monkeypatch, status, word):
    client = client_mock(monkeypatch)
    client.post.return_value = response(status)
    result = await probe('sportsmeld', {'SPORTSMELD_API_KEY': 'test-secret'})
    assert not result['ok'] and word in result['message']
    args, kwargs = client.post.call_args
    assert args[0].endswith('/api/match-events')
    assert kwargs['headers'] == {'Authorization': 'Bearer test-secret'}
    assert not kwargs['allow_redirects']
    assert len(kwargs['json']['sources']) == 2
    assert 'test-secret' not in str(result)


@pytest.mark.asyncio
async def test_sportsmeld_success_requires_expected_response(monkeypatch):
    client = client_mock(monkeypatch)
    for body, expected in [({'matched': []}, True), ({'error': 'bad'}, False)]:
        client.post.return_value = response(data=body)
        assert (await probe('sportsmeld', {'SPORTSMELD_API_KEY': 'test'}))['ok'] is expected


@pytest.mark.asyncio
@pytest.mark.parametrize("plan,reported,ok,words", [
    ({'SPORTSMELD_PLAN': 'scout'}, '15', True, ['plan verified', 'Scout: 15 requests/second, 5 sources']),
    ({'SPORTSMELD_PLAN': 'scout'}, '3', False, ['allows this token 3', 'less than the Scout', 'paces at 3']),
    ({'SPORTSMELD_PLAN': 'bettor'}, '15', True, ['more than the Bettor', 'choose it']),
    ({}, None, True, ['access verified', 'Bettor: 3 requests/second']),   # saved before plans: default
    ({'SPORTSMELD_PLAN': 'custom', 'SPORTSMELD_CUSTOM_REQUESTS_PER_SECOND': '40',
      'SPORTSMELD_CUSTOM_MAX_SOURCES': '10', 'SPORTSMELD_CUSTOM_MAX_EVENTS_PER_SOURCE': '1000'},
     '40', True, ['Custom: 40 requests/second, 10 sources and 1000 events']),
    ({'SPORTSMELD_PLAN': 'custom'}, '40', False, ['plan is not usable']),
])
async def test_sportsmeld_test_checks_the_chosen_plan(monkeypatch, plan, reported, ok, words):
    client = client_mock(monkeypatch)
    client.post.return_value = response(
        data={'matched': []}, headers={'X-RateLimit-Limit': reported} if reported else {})
    result = await probe('sportsmeld', {'SPORTSMELD_API_KEY': 'test', **plan})
    assert result['ok'] is ok
    assert all(word in result['message'] for word in words), result['message']


@pytest.mark.asyncio
@pytest.mark.parametrize('account,state', [
    ({'plan': {'features': {'sse': True}}}, 'available'),
    ({'plan': {'features': {'sse': False}}}, 'unavailable'),
    ({'plan': {'features': {'sse': True}}, 'plan_expires_at': 1}, 'unavailable'),
    ({'plan': {'features': {'sse': 'true'}}}, 'unknown'),
    ({}, 'unknown'),
])
async def test_pinnodds_entitlement_without_stream(monkeypatch, account, state):
    client = client_mock(monkeypatch)
    replies = [response(data=account)]
    client.get.side_effect = replies
    result = await probe('pinnodds', {'PINNODDS_API_KEY': 'test-secret'})
    assert result['sse'] == state
    assert result['ok'] is (state == 'available')
    assert result['rest_ok']
    # One small account read: no odds board, which would spend the plan's REST allowance.
    assert [call.args[0] for call in client.get.call_args_list] == ['https://pinnodds.com/panel/api/me']
    assert client.get.call_args.kwargs['headers'] == {'x-api-key': 'test-secret'}
    for reply in replies:
        reply.release.assert_called()
    assert 'test-secret' not in str(result)


@pytest.mark.asyncio
async def test_pinnodds_capability_failure_preserves_rest_result(monkeypatch):
    client = client_mock(monkeypatch)
    unreadable = response()
    unreadable.json = AsyncMock(side_effect=ValueError('not json'))
    client.get.side_effect = [unreadable, TimeoutError()]
    result = await probe('pinnodds', {'PINNODDS_API_KEY': 'test'})
    assert result['rest_ok'] and result['sse'] == 'unknown' and not result['ok']


STREAM_CAPS = {'perMin': 20, 'perHour': 100, 'perDay': 100}


@pytest.mark.asyncio
@pytest.mark.parametrize('account,state,plan,words', [
    ({'plan': {'id': 'stream_30d', 'label': 'Stream', 'limits': STREAM_CAPS},
      'status': 'active', 'plan_expires_at': None}, 'available', 'stream', ['Plan: Stream (the engine uses stream)']),
    ({'plan': {'id': 'scale_30d', 'label': 'Scale', 'limits': {'perSec': 30}, 'features': {'sse': True}}},
     'available', 'scale', ['Plan: Scale (the engine uses scale)']),
    ({'plan': {'id': 'trial', 'label': 'Trial', 'limits': STREAM_CAPS},
      'status': 'active', 'plan_expires_at': None}, 'unavailable', None, ['Plan: Trial.']),
])
async def test_pinnodds_test_reports_the_detected_plan(monkeypatch, account, state, plan, words):
    client = client_mock(monkeypatch)
    client.get.side_effect = [response(data=account)]
    result = await probe('pinnodds', {'PINNODDS_API_KEY': 'test-secret'})
    assert result['sse'] == state and result['plan'] == plan
    assert all(word in result['message'] for word in words), result['message']


# Dashboard kalshi setup

def mock_api(monkeypatch, accounts, groups, status=200):
    client = MagicMock()
    replies = []
    for body in ({'subaccount_balances': [{'subaccount_number': n} for n in accounts]}, {'order_groups': groups}):
        response = MagicMock(status=status)
        response.json = AsyncMock(return_value=body)
        context = MagicMock()
        context.__aenter__ = AsyncMock(return_value=response)
        context.__aexit__ = AsyncMock(return_value=False)
        replies.append(context)
    client.get.side_effect = replies
    session = MagicMock()
    session.__aenter__ = AsyncMock(return_value=client)
    session.__aexit__ = AsyncMock(return_value=False)
    monkeypatch.setattr('src.dashboard.kalshi_setup.ClientSession', lambda **kwargs: session)
    monkeypatch.setattr('src.dashboard.kalshi_setup.KalshiAuth', lambda *args: MagicMock(get_headers=lambda *args: {}))
    return client


def group(name='group-one', enabled=True, shard=0):
    return {'id': name, 'is_auto_cancel_enabled': enabled, 'exchange_index': shard}


@pytest.mark.asyncio
async def test_discover_unique_existing_pair(monkeypatch):
    origin = 'https://external-api.kalshi.com'
    client = mock_api(monkeypatch, [0, 1, 1], [group()])
    result = await discover_account({'KALSHI_PROD_API_KEY_ID': 'test', 'KALSHI_PROD_PRIVATE_KEY': 'test'}, {})
    sub, gid = ACCOUNT_FIELDS
    assert result == {sub: 1, gid: 'group-one'}
    assert client.get.call_args.kwargs['params'] == {'subaccount': 1}
    for call in client.get.call_args_list:
        assert call.args[0].startswith(origin + '/')
        assert call.kwargs['allow_redirects'] is False


@pytest.mark.asyncio
@pytest.mark.parametrize('accounts,groups,preferred,reason', [
    ([0], [], {}, 'No dedicated'),
    ([1, 2], [], {}, 'Multiple subaccounts'),
    ([1], [], {}, 'No enabled'),
    ([1], [group(enabled=False)], {}, 'No enabled'),
    ([1], [group(shard=1)], {}, 'No enabled'),
    ([1], [group('a'), group('b')], {}, 'Multiple order groups'),
])
async def test_no_guessing(monkeypatch, accounts, groups, preferred, reason):
    mock_api(monkeypatch, accounts, groups)
    with pytest.raises(ValueError, match=reason):
        await discover_account({'KALSHI_PROD_API_KEY_ID': 'test', 'KALSHI_PROD_PRIVATE_KEY': 'test'}, preferred)


@pytest.mark.asyncio
async def test_preferred_pair_is_revalidated(monkeypatch):
    client = mock_api(monkeypatch, [1, 2], [group('a'), group('b')])
    preferred = {'KALSHI_SUBACCOUNT': 2, 'KALSHI_ORDER_GROUP_ID': 'b'}
    assert await discover_account({'KALSHI_PROD_API_KEY_ID': 'test', 'KALSHI_PROD_PRIVATE_KEY': 'test'}, preferred) == preferred
    assert client.get.call_args.kwargs['params'] == {'subaccount': 2}


@pytest.mark.asyncio
async def test_api_error_is_redacted(monkeypatch):
    mock_api(monkeypatch, [], [], 403)
    with pytest.raises(ValueError, match='HTTP 403'):
        await discover_account({'KALSHI_PROD_API_KEY_ID': 'secret', 'KALSHI_PROD_PRIVATE_KEY': 'secret'}, {})


@pytest.mark.parametrize('mode', ['live', 'shadow'])
def test_startup_applies_saved_account_routing(tmp_path, monkeypatch, mode):
    store = Preferences(tmp_path / 'settings.json')
    store.save({'KALSHI_SUBACCOUNT': 2, 'KALSHI_ORDER_GROUP_ID': 'prod'}, '')
    monkeypatch.setattr('src.dashboard.preferences.Preferences', lambda: store)
    monkeypatch.setenv('OPERATING_MODE', mode)
    monkeypatch.setenv('KALSHI_SUBACCOUNT', '0')
    monkeypatch.setenv('KALSHI_ORDER_GROUP_ID', '')
    load_startup_preferences()
    import os
    assert (os.environ['KALSHI_SUBACCOUNT'], os.environ['KALSHI_ORDER_GROUP_ID']) == ('2', 'prod')


@pytest.mark.parametrize('name', [
    'KALSHI_DEMO_SUBACCOUNT', 'KALSHI_DEMO_ORDER_GROUP_ID', 'POLYMARKET_TRADING_ENABLED', 'MAX_POSITION_SIZE',
])
def test_settings_that_no_longer_exist_are_rejected(tmp_path, name):
    import json
    path = tmp_path / 'settings.json'
    path.write_text(json.dumps({'revision': 'r1', 'credentials': {}, 'values': {
        'KALSHI_SUBACCOUNT': 3, name: 1}}))
    store = Preferences(path)
    with pytest.raises(ValueError, match='Unknown settings'):
        store.read()  # The engine does not start until the file is fixed.
    with pytest.raises(ValueError, match='Unknown settings'):
        store.save({name: 1}, 'r1')
    assert 'KALSHI_DEMO_SUBACCOUNT' not in store.public()['fields']


def test_minimum_edge_is_flagged_for_percent_entry(tmp_path):
    fields = Preferences(tmp_path / 'settings.json').public()['fields']
    assert fields['MIN_EDGE_THRESHOLD']['percent'] is True
    assert fields['MIN_EDGE_THRESHOLD']['label'] == 'Minimum net edge (%)'
    assert (fields['MIN_EDGE_THRESHOLD']['min'], fields['MIN_EDGE_THRESHOLD']['max']) == (0, 1)
    assert fields['MAX_LOSS_CENTS']['percent'] is False
