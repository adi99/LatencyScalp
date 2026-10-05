from unittest.mock import AsyncMock, MagicMock

import pytest

from src.dashboard.kalshi_setup import discover_account, account_fields
from src.dashboard.preferences import Preferences, load_startup_preferences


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
@pytest.mark.parametrize('name,prefix,origin', [
    ('kalshi_production', 'KALSHI_PROD', 'https://external-api.kalshi.com'),
    ('kalshi_demo', 'KALSHI_DEMO', 'https://external-api.demo.kalshi.co'),
])
async def test_discover_unique_existing_pair(monkeypatch, name, prefix, origin):
    client = mock_api(monkeypatch, [0, 1, 1], [group()])
    result = await discover_account(name, {prefix+'_API_KEY_ID': 'test', prefix+'_PRIVATE_KEY': 'test'}, {})
    sub, gid = account_fields(name)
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
        await discover_account('kalshi_production', {'KALSHI_PROD_API_KEY_ID': 'test', 'KALSHI_PROD_PRIVATE_KEY': 'test'}, preferred)


@pytest.mark.asyncio
async def test_preferred_pair_is_revalidated(monkeypatch):
    client = mock_api(monkeypatch, [1, 2], [group('a'), group('b')])
    preferred = {'KALSHI_SUBACCOUNT': 2, 'KALSHI_ORDER_GROUP_ID': 'b'}
    assert await discover_account('kalshi_production', {'KALSHI_PROD_API_KEY_ID': 'test', 'KALSHI_PROD_PRIVATE_KEY': 'test'}, preferred) == preferred
    assert client.get.call_args.kwargs['params'] == {'subaccount': 2}


@pytest.mark.asyncio
async def test_api_error_is_redacted(monkeypatch):
    mock_api(monkeypatch, [], [], 403)
    with pytest.raises(ValueError, match='HTTP 403'):
        await discover_account('kalshi_production', {'KALSHI_PROD_API_KEY_ID': 'secret', 'KALSHI_PROD_PRIVATE_KEY': 'secret'}, {})


@pytest.mark.parametrize('mode,expected', [('live', ('2','prod')), ('demo', ('0',''))])
def test_startup_routes_separate_environments(tmp_path, monkeypatch, mode, expected):
    # Production routing never leaks into demo, which uses the primary account.
    store = Preferences(tmp_path / 'settings.json')
    store.save({'KALSHI_SUBACCOUNT': 2, 'KALSHI_ORDER_GROUP_ID': 'prod'}, '')
    monkeypatch.setattr('src.dashboard.preferences.Preferences', lambda: store)
    monkeypatch.setenv('OPERATING_MODE', mode)
    monkeypatch.setenv('KALSHI_SUBACCOUNT', '0')
    monkeypatch.setenv('KALSHI_ORDER_GROUP_ID', '')
    load_startup_preferences()
    import os
    assert (os.environ['KALSHI_SUBACCOUNT'], os.environ['KALSHI_ORDER_GROUP_ID']) == expected


def test_retired_demo_routing_fields_are_dropped_from_old_settings(tmp_path):
    import json
    path = tmp_path / 'settings.json'
    path.write_text(json.dumps({'revision': 'r1', 'credentials': {}, 'values': {
        'KALSHI_SUBACCOUNT': 3, 'KALSHI_DEMO_SUBACCOUNT': 1, 'KALSHI_DEMO_ORDER_GROUP_ID': 'old-demo'}}))
    store = Preferences(path)
    assert store.read()['values'] == {'KALSHI_SUBACCOUNT': 3}
    public = store.public()
    assert 'KALSHI_DEMO_SUBACCOUNT' not in public['fields']
    assert 'KALSHI_DEMO_ORDER_GROUP_ID' not in public['values']
    with pytest.raises(ValueError, match='Unknown settings'):
        store.save({'KALSHI_DEMO_ORDER_GROUP_ID': 'demo'}, 'r1')
    saved = store.save({'KALSHI_SUBACCOUNT': 4}, 'r1')
    assert json.loads(path.read_text())['values'] == {'KALSHI_SUBACCOUNT': 4} and saved['revision'] != 'r1'


def test_minimum_edge_is_flagged_for_percent_entry(tmp_path):
    fields = Preferences(tmp_path / 'settings.json').public()['fields']
    assert fields['MIN_EDGE_THRESHOLD']['percent'] is True
    assert fields['MIN_EDGE_THRESHOLD']['label'] == 'Minimum net edge (%)'
    assert (fields['MIN_EDGE_THRESHOLD']['min'], fields['MIN_EDGE_THRESHOLD']['max']) == (0, 1)
    assert fields['MAX_POSITION_SIZE']['percent'] is False
