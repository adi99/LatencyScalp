"""REST observations confirm entry prices without renewing the SSE signal."""
import asyncio
from copy import deepcopy
from unittest.mock import AsyncMock, Mock

import pytest
import main
from tests.test_pinnacle_snapshot_bootstrap import client, event, response
from tests.test_main_orchestration import _bot


@pytest.mark.asyncio
async def test_rest_verification_with_betfair_keeps_source_cache_untouched(client):
    client.rest_snapshots_enabled = False
    signal = client._event_object_to_pipeline_message(event())
    client._replace_event_book(signal)
    before = deepcopy(client._event_books)
    result = await client.verify_rest_event(signal, timeout_seconds=1)
    assert result['source_updated_at'] is None
    assert result['observation_received_at'] == 1000
    assert result['source'] == 'pinnodds_rest_verification'
    assert result['moneyline'] == signal['moneyline']
    assert client._event_books == before
    assert client.session.get.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['stale', 'board', 'age', 'missing', 'identity', 'prematch', 'draw', 'http', 'slow'])
async def test_rest_verification_rejects_unusable_response(client, kind):
    signal = client._event_object_to_pipeline_message(event())
    result = response()
    if kind == 'stale': result.headers['X-Data-Status'] = 'stale'
    if kind == 'board': result.headers['X-Data-Board'] = 'prematch'
    if kind == 'age': result.headers['X-Data-Age-Ms'] = '2000'
    if kind == 'missing': result.json.return_value = {'events': []}
    if kind == 'identity': result.json.return_value = {'events': [event(home='Wrong')]}
    if kind == 'prematch': result.json.return_value = {'events': [event(event_type='prematch')]}
    if kind == 'draw': result.json.return_value = {'events': [event(periods={'num_0': {'money_line': {'home': 2, 'away': 2}}})]}
    if kind == 'http': result.status = 429
    client.session.get.return_value = result
    if kind == 'slow':
        async def slow(*args, **kwargs):
            await asyncio.sleep(.05)
            return result
        client.session.get.side_effect = slow
    assert await client.verify_rest_event(signal, timeout_seconds=.01) is None
    assert not client._event_books


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['valid', 'reversal', 'unavailable', 'changed', 'expired', 'mapping'])
async def test_submission_uses_rest_probability_and_rechecks_signal(monkeypatch, kind):
    monkeypatch.setattr(main.Config, 'PINNODDS_PLAN', 'pro_sse')
    monkeypatch.setattr(main.Config, 'PINNODDS_REST_VERIFICATION_ENABLED', True)
    monkeypatch.setattr(main.Config, 'OPERATING_MODE', 'shadow')
    monkeypatch.setattr(main.Config, 'BETFAIR_ODDS_VERIFICATION_MODE', 'off')
    bot = _bot()
    bot._validate_entry_orderbook = Mock(return_value=True)
    bot.orderbook_manager.get_best_bid = Mock(return_value=40)
    signal = bot.pinnodds_feed.get_latest_pipeline_event.return_value
    snapshot = {**signal, 'source': 'pinnodds_rest_verification', 'source_updated_at': None, 'observation_received_at': 1000,
                'observation_monotonic': main.time.monotonic(), 'board_age_seconds': 0,
                'request_duration_seconds': .01}
    bot.pinnodds_feed.verify_rest_event = AsyncMock(return_value=snapshot)
    bot.mapping_pipeline.get_fresh_fair_prob_for_ticker.side_effect = [.7, .52 if kind == 'reversal' else .65]
    expected = None
    if kind == 'reversal': expected = 'entry_edge_expired'
    if kind == 'unavailable':
        bot.pinnodds_feed.verify_rest_event.return_value = None
        expected = 'pinnodds_rest_unavailable'
    if kind == 'changed':
        bot.pinnodds_feed.get_latest_pipeline_event.side_effect = [signal, signal, None]
        expected = 'pinnacle_signal_changed'
    if kind == 'expired':
        snapshot['observation_monotonic'] -= 10
        expected = 'pinnodds_rest_unavailable'  # Expired observations never enter the shared verification cache.
    if kind == 'mapping':
        bot.mapping_pipeline.get_fresh_fair_prob_for_ticker.side_effect = [.7, None]
        expected = 'rest_mapping_invalidated'
    metadata = {'ticker': 'HOME', 'side': 'yes', 'price': 45, 'quantity': 2,
                'execution_context': {'pinnacle_event_id': 'event'}}
    assert await bot._validate_queued_entry(metadata) == expected
    if kind == 'valid':
        evidence = metadata['execution_context']['pinnodds_rest_verification']
        assert evidence['source_updated_at'] is None
        assert evidence['fair_probability'] == .65


@pytest.mark.asyncio
async def test_replay_never_requests_rest(monkeypatch):
    monkeypatch.setattr(main.Config, 'OPERATING_MODE', 'replay')
    monkeypatch.setattr(main.Config, 'BETFAIR_ODDS_VERIFICATION_MODE', 'off')
    bot = _bot()
    bot._validate_entry_orderbook = Mock(return_value=True)
    bot.orderbook_manager.get_best_bid = Mock(return_value=40)
    metadata = {'ticker': 'HOME', 'side': 'yes', 'price': 45, 'quantity': 2,
                'execution_context': {'pinnacle_event_id': 'event'}}
    assert await bot._validate_queued_entry(metadata) is None
    bot.pinnodds_feed.verify_rest_event.assert_not_awaited()

@pytest.mark.asyncio
async def test_verification_respects_http_backoff_without_reusing_result(client):
    signal = client._event_object_to_pipeline_message(event())
    client.session.get.return_value = response(status=429, **{'Retry-After': '60'})
    assert await client.verify_rest_event(signal, timeout_seconds=1) is None
    assert await client.verify_rest_event(signal, timeout_seconds=1) is None
    assert client.session.get.await_count == 1


@pytest.mark.asyncio
async def test_lock_wait_is_bounded_and_cancellation_propagates(client):
    signal = client._event_object_to_pipeline_message(event())
    await client._snapshot_lock.acquire()
    try:
        assert await client.verify_rest_event(signal, timeout_seconds=.01) is None
        task = asyncio.create_task(client.verify_rest_event(signal, timeout_seconds=1))
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        client._snapshot_lock.release()
    client.session.get.assert_not_awaited()


@pytest.mark.parametrize('budget', [0, -1, float('nan'), float('inf')])
def test_invalid_rest_budget_rejected_by_configuration(budget):
    from tests.test_config_comprehensive import _variant
    errors = _variant(PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS=budget).validate()
    assert any('PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS' in item for item in errors)
