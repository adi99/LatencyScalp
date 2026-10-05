"""Connection tests must establish capabilities without opening trading feeds."""
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.dashboard.product import probe


def response(status=200, data=None):
    item = MagicMock(status=status)
    item.json = AsyncMock(return_value=data)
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
@pytest.mark.parametrize('account,state', [
    ({'plan': {'features': {'sse': True}}}, 'available'),
    ({'plan': {'features': {'sse': False}}}, 'unavailable'),
    ({'plan': {'features': {'sse': True}}, 'plan_expires_at': 1}, 'unavailable'),
    ({'plan': {'features': {'sse': 'true'}}}, 'unknown'),
    ({}, 'unknown'),
])
async def test_pinnodds_entitlement_without_stream(monkeypatch, account, state):
    client = client_mock(monkeypatch)
    replies = [response(), response(data=account)]
    client.get.side_effect = replies
    result = await probe('pinnodds', {'PINNODDS_API_KEY': 'test-secret'})
    assert result['sse'] == state
    assert result['ok'] is (state == 'available')
    assert result['rest_ok']
    assert [call.args[0] for call in client.get.call_args_list] == [
        'https://pinnodds.com/kit/v1/markets', 'https://pinnodds.com/panel/api/me']
    for reply in replies:
        reply.release.assert_called()
    assert 'test-secret' not in str(result)


@pytest.mark.asyncio
async def test_pinnodds_capability_failure_preserves_rest_result(monkeypatch):
    client = client_mock(monkeypatch)
    client.get.side_effect = [response(), TimeoutError()]
    result = await probe('pinnodds', {'PINNODDS_API_KEY': 'test'})
    assert result['rest_ok'] and result['sse'] == 'unknown' and not result['ok']
