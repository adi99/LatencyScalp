import asyncio
import time
import json
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, Mock

import pytest

import main
from src.betfair_odds.verifier import VerificationResult
from tests.test_main_orchestration import _bot
from tests.test_live_exit_targets import _monitor, _position
from tests.test_betfair_odds_verifier import _verifier, _event, _two_way, _pinnacle


EVENT = dict(id='1', sport_id=3, home='A', away='B', starts='2026-10-27T12:00:00Z',
             period=0, outcome_count=2, source='pinnodds_sse_drop', source_updated_at=123)


def real_price_bot(monkeypatch):
    bot = _bot()
    del bot._verified_price
    bot._contract_rules_check = Mock(return_value={'verified': True, 'betfair_compatible': True})
    bot._betfair_odds_check = AsyncMock(return_value=None)
    bot._fresh_fair_prob = AsyncMock(return_value=.6)
    monkeypatch.setattr(main.Config, 'pinnodds_rest_verification_for', lambda *args: True)
    return bot


def snapshot():
    return {**EVENT, 'source': 'pinnodds_rest_verification', 'source_updated_at': None,
            'observation_monotonic': time.monotonic(), 'board_age_seconds': .05,
            'observation_received_at': time.time(), 'request_duration_seconds': .01}


@pytest.mark.asyncio
async def test_recent_alert_and_incident_confirmation_are_not_current_prices(monkeypatch):
    bot = real_price_bot(monkeypatch)
    monkeypatch.setattr(main.Config, 'pinnodds_rest_verification_for', lambda *args: False)
    incident = VerificationResult(True, 'verified_suspension', verification_kind='incident')
    bot._betfair_odds_check.return_value = incident
    fair, proof = await bot._verified_price(EVENT, 'HOME', .7, ask=50)
    assert fair is None and proof['status'] == 'recent_alert'
    assert proof['verified'] is False
    bot.pinnodds_feed.verify_rest_event.assert_not_awaited()


@pytest.mark.asyncio
async def test_fresh_rest_price_is_used_and_concurrent_requests_share_one_observation(monkeypatch):
    bot = real_price_bot(monkeypatch)
    bot.pinnodds_feed.verify_rest_event = AsyncMock(return_value=snapshot())
    results = await asyncio.gather(*(bot._verified_price(EVENT, 'HOME', .7, ask=50) for _ in range(4)))
    assert all(fair == .6 and proof['source'] == 'pinnodds_rest' for fair, proof in results)
    bot.pinnodds_feed.verify_rest_event.assert_awaited_once()


@pytest.mark.asyncio
async def test_expired_observation_never_becomes_fresh_by_reusing_the_alert(monkeypatch):
    bot = real_price_bot(monkeypatch)
    old = snapshot()
    old['observation_monotonic'] -= 10
    bot.pinnodds_feed.verify_rest_event = AsyncMock(return_value=old)
    fair, proof = await bot._verified_price(EVENT, 'HOME', .7, ask=50)
    assert fair is None and not proof['verified']


@pytest.mark.asyncio
async def test_failed_observation_is_unavailable_not_an_alert_fallback(monkeypatch):
    bot = real_price_bot(monkeypatch)
    bot.pinnodds_feed.verify_rest_event = AsyncMock(side_effect=RuntimeError('provider unavailable'))
    fair, proof = await bot._verified_price(EVENT, 'HOME', .7, ask=50)
    assert fair is None and not proof['verified']
    assert not bot._verified_price_tasks


@pytest.mark.asyncio
@pytest.mark.parametrize('change', [dict(source='pinnodds_sse_drop'), dict(outcome_count=3), dict(period=1),
                                  dict(request_duration_seconds=2)])
async def test_price_observation_cannot_change_the_reviewed_contract_scope(monkeypatch, change):
    bot = real_price_bot(monkeypatch)
    bot.pinnodds_feed.verify_rest_event = AsyncMock(return_value={**snapshot(), **change})
    assert (await bot._verified_price(EVENT, 'HOME', .7, ask=50))[0] is None


@pytest.mark.asyncio
async def test_exit_observation_never_waits_for_rest_io(monkeypatch):
    bot = real_price_bot(monkeypatch)
    release = asyncio.Event()
    async def observe(*args, **kwargs):
        await release.wait()
        return snapshot()
    bot.pinnodds_feed.verify_rest_event = AsyncMock(side_effect=observe)
    fair, proof = await bot._verified_price(EVENT, 'HOME', .7, ask=50, stage='exit')
    assert fair is None
    release.set()
    await asyncio.gather(*bot._reevaluation_tasks)
    fair, proof = await bot._verified_price(EVENT, 'HOME', .7, ask=50, stage='exit')
    assert fair == .6 and proof['verified']


@pytest.mark.asyncio
async def test_price_confirmation_requires_compatible_independent_source_rules(monkeypatch):
    bot = real_price_bot(monkeypatch)
    monkeypatch.setattr(main.Config, 'pinnodds_rest_verification_for', lambda *args: False)
    price = VerificationResult(True, 'verified', verification_kind='price', betfair_odds_prob=.6, quote_age_seconds=.1)
    bot._betfair_odds_check.return_value = price
    assert (await bot._verified_price(EVENT, 'HOME', .7, ask=50))[0] == .6
    bot._contract_rules_check.return_value = {'verified': True, 'betfair_compatible': False}
    assert (await bot._verified_price(EVENT, 'HOME', .7, ask=50))[0] is None


@pytest.mark.asyncio
async def test_unverified_old_target_cannot_trigger_convergence_but_can_take_profit():
    monitor, _ = _monitor(59, 60, entry_price=52, target_price=58, fair_prob=None)
    position = _position(52)
    assert not (await monitor._check_exit_conditions(position)).should_exit
    position['entry_time'] = datetime.now(timezone.utc) - timedelta(seconds=10)
    assert (await monitor._check_exit_conditions(position)).reason == 'break_even'
    assert monitor.position_targets['TEST:yes']['fair_value_status'] == 'unverified'


@pytest.mark.asyncio
async def test_stop_never_calls_the_price_provider():
    monitor, calls = _monitor(40, 41, entry_price=52, target_price=60, fair_prob=None)
    assert (await monitor._check_exit_conditions(_position(52))).reason == 'stop_loss'
    assert calls == []


def test_exit_price_verification_does_not_require_an_entry_edge():
    verifier = _verifier({'live': {'e': _event('New York Yankees', 'Boston Red Sox', _two_way())}})
    result = verifier.verify(_pinnacle(), role='home', pinnacle_prob=.62, ask_cents=90, bid_cents=89, price_only=True)
    assert result.price_verified
    entry = verifier.verify(_pinnacle(), role='home', pinnacle_prob=.62, ask_cents=90, bid_cents=89)
    assert not entry.verified


@pytest.mark.asyncio
async def test_missing_rule_review_blocks_queued_entry_before_pricing(monkeypatch):
    bot = _bot()
    bot._contract_rules_check.return_value = {'verified': False, 'reason': 'contract_rules_unverified'}
    metadata = dict(ticker='HOME', side='yes', price=45, quantity=2,
                    execution_context={'pinnacle_event_id': 'event'})
    assert await bot._validate_queued_entry(metadata) == 'contract_rules_unverified'
    bot._verified_price.assert_not_awaited()


@pytest.mark.asyncio
async def test_reviewed_rules_and_real_rest_evidence_admit_then_changed_rules_block(tmp_path, monkeypatch):
    from tests.test_contract_rules import review
    bot = real_price_bot(monkeypatch)
    del bot._contract_rules_check
    event = {**EVENT, 'source_updated_at': time.time()}
    metadata = {'settlement_rules': {'description': 'Full game including overtime'}}
    row = review(event, metadata, ticker='HOME')
    row.update(reviewed_at=time.time() - 1, expires_at=time.time() + 60)
    path = tmp_path / 'rules.json'
    path.write_text(json.dumps(dict(version=1, reviews=[row])))
    monkeypatch.setattr(main.Config, 'CONTRACT_RULES_FILE', str(path))
    bot.market_index.get_market_metadata = Mock(return_value=metadata)
    bot.pinnodds_feed.get_latest_pipeline_event = Mock(return_value=event)
    bot.pinnodds_feed.verify_rest_event = AsyncMock(return_value=snapshot())
    bot._validate_entry_orderbook = Mock(return_value=True)
    bot._fee_adjusted_exit_edge = Mock(return_value=(.2, 60, .2))
    bot._execution_value = Mock(return_value={'net_per_share': 1})
    bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(40, 45))
    bot.orderbook_manager.get_best_bid = Mock(return_value=40)
    order = dict(ticker='HOME', side='yes', price=45, quantity=2,
                 execution_context={'pinnacle_event_id': '1'})
    assert await bot._validate_queued_entry(order) is None
    assert order['execution_context']['price_evidence']['verified']
    assert order['execution_context']['contract_rules']['verified']
    metadata['settlement_rules']['description'] = 'Regulation only'
    assert await bot._validate_queued_entry(order) == 'contract_rules_changed'
