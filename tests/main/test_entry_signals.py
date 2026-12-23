"""Entry signals: price evidence, verification, devig and edge."""
import asyncio
import json
import time
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import config
import main
from config import Config
from main import LatencyBot
from src.matching.market_index import StaleCloseTimeError
from src.matching.normalizer import PinnacleNormalizer
from src.matching.pipeline import MarketMappingPipeline
from src.strategy.exit_monitor import PositionExitMonitor
from src.strategy.position_manager import PositionManager
from src.utils.liquidity_filter import FeeCalculator, kalshi_order_fee
from tests.betfair_odds.verifier_helpers import _verifier, _event, _two_way, _pinnacle
from tests.factories import make_executor
from tests.strategy.exit_monitor.exit_orders_helpers import setup as _exit_setup
from tests.strategy.exit_monitor.exit_rules_helpers import _monitor, _position
from tests.main.orchestration_helpers import _bot, _assignment
from tests.pinnacle.sse_helpers import client, event, response
from tests.strategy.executor.reconciliation_helpers import _executor, _fill
from tests.main.entry_signals_helpers import _evaluating_bot


EVENT = dict(id='1', sport_id=3, home='A', away='B', starts='2026-10-27T12:00:00Z',
             period=0, outcome_count=2, source='pinnodds_sse_drop', source_updated_at=123)


def real_price_bot(monkeypatch):
    bot = _bot()
    del bot._verified_price
    bot._contract_rules_check = Mock(return_value={'verified': True, 'betfair_compatible': True})
    bot._fresh_fair_prob = AsyncMock(return_value=.6)
    monkeypatch.setattr(main.Config, 'pinnodds_rest_verification_for', lambda *args: True)
    return bot


def snapshot():
    return {**EVENT, 'source': 'pinnodds_rest_verification', 'source_updated_at': None,
            'observation_monotonic': time.monotonic(), 'board_age_seconds': .05,
            'observation_received_at': time.time(), 'request_duration_seconds': .01}


class TestHeldPrice:
    """Exits price a held market from the newest of the alert stream and one
    shared REST copy, at most PINNODDS_ENTRY_MAX_AGE_SECONDS old."""

    def _held_bot(self, monkeypatch, *, alert_age, board_age=2.0):
        """An alert priced .7 and a REST board priced .6, of the given ages."""
        bot = real_price_bot(monkeypatch)
        now = time.time()
        alert = {**EVENT, 'source_updated_at': now - alert_age, 'received_at': now - alert_age}
        bot._ticker_pinnacle_event['HOME'] = '1'
        bot.pinnodds_feed.get_latest_pipeline_event = Mock(
            side_effect=lambda _id, max_age_seconds: alert if alert_age <= max_age_seconds else None)
        bot.pinnodds_feed.verify_rest_event = AsyncMock(
            side_effect=lambda *a, **k: {**snapshot(), 'board_age_seconds': board_age})
        bot._fresh_fair_prob = AsyncMock(
            side_effect=lambda event, ticker: .6 if event['source'] == 'pinnodds_rest_verification' else .7)
        return bot

    async def _settled(self, bot):
        await asyncio.gather(*bot._reevaluation_tasks)
        return await bot._recent_fair_value('HOME', 'yes')

    @pytest.mark.asyncio
    async def test_a_silent_stream_is_filled_by_a_rest_copy_two_seconds_old(self, monkeypatch):
        bot = self._held_bot(monkeypatch, alert_age=10)
        assert await bot._recent_fair_value('HOME', 'yes') is None  # never waits for REST
        assert await self._settled(bot) == .6
        assert await bot._live_fair_value('HOME', 'yes') is None  # but it is not a verified price
        limits = bot.pinnodds_feed.verify_rest_event.await_args.kwargs
        assert limits['max_age_seconds'] == Config.PINNODDS_ENTRY_MAX_AGE_SECONDS
        assert limits['timeout_seconds'] == Config.PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS

    @pytest.mark.asyncio
    async def test_a_board_older_than_the_latest_alert_does_not_undo_its_move(self, monkeypatch):
        bot = self._held_bot(monkeypatch, alert_age=1, board_age=2.0)
        await bot._recent_fair_value('HOME', 'yes')
        assert await self._settled(bot) == .7

    @pytest.mark.asyncio
    async def test_a_fresh_board_older_than_the_alert_is_not_a_verified_price(self, monkeypatch):
        # Within the 1 s limit, but read just before the alert: not its move.
        bot = self._held_bot(monkeypatch, alert_age=.1, board_age=.5)
        await bot._live_fair_value('HOME', 'yes')
        await asyncio.gather(*bot._reevaluation_tasks)
        bot.exit_monitor.position_targets['HOME:yes'] = {}
        assert await bot._live_fair_value('HOME', 'yes') is None
        evidence = bot.exit_monitor.position_targets['HOME:yes']['price_evidence']
        assert evidence['failure'] == 'board_older_than_alert'
        assert await bot._recent_fair_value('HOME', 'yes') == .7

    @pytest.mark.asyncio
    async def test_a_board_read_after_the_alert_replaces_it(self, monkeypatch):
        bot = self._held_bot(monkeypatch, alert_age=3, board_age=.5)
        assert await bot._recent_fair_value('HOME', 'yes') == .7
        assert await self._settled(bot) == .6

    @pytest.mark.asyncio
    async def test_a_price_older_than_the_limit_is_no_price(self, monkeypatch):
        bot = self._held_bot(monkeypatch, alert_age=10, board_age=Config.PINNODDS_ENTRY_MAX_AGE_SECONDS + .1)
        await bot._recent_fair_value('HOME', 'yes')
        assert await self._settled(bot) is None

    @pytest.mark.asyncio
    async def test_the_last_price_covers_a_gap_only_until_it_is_too_old(self, monkeypatch):
        bot = self._held_bot(monkeypatch, alert_age=1)
        assert await bot._recent_fair_value('HOME', 'yes') == .7
        bot.pinnodds_feed.get_latest_pipeline_event = Mock(return_value=None)
        bot.pinnodds_feed.verify_rest_event = AsyncMock(return_value=None)
        assert await self._settled(bot) == .7
        fair, _ = bot._held_fair_values['HOME']
        bot._held_fair_values['HOME'] = (fair, time.time() - Config.PINNODDS_ENTRY_MAX_AGE_SECONDS - .1)
        assert await bot._recent_fair_value('HOME', 'yes') is None

    @pytest.mark.asyncio
    async def test_many_exit_checks_share_one_request_a_second(self, monkeypatch):
        bot = self._held_bot(monkeypatch, alert_age=10)
        for _ in range(50):
            await bot._recent_fair_value('HOME', 'yes')
            await bot._live_fair_value('HOME', 'yes')
            await asyncio.sleep(0)
        assert bot.pinnodds_feed.verify_rest_event.await_count == 1
        held = next(iter(bot._held_rest_copies.values()))
        held['requested_at'] -= bot.HELD_PRICE_REFRESH_SECONDS
        await bot._recent_fair_value('HOME', 'yes')
        await asyncio.gather(*bot._reevaluation_tasks)
        assert bot.pinnodds_feed.verify_rest_event.await_count == 2

    @pytest.mark.asyncio
    async def test_a_game_silent_for_minutes_is_still_priced(self, monkeypatch):
        bot = self._held_bot(monkeypatch, alert_age=10)
        await bot._recent_fair_value('HOME', 'yes')
        bot.pinnodds_feed.get_latest_pipeline_event = Mock(return_value=None)  # the alert left the feed
        assert await self._settled(bot) == .6

    @pytest.mark.asyncio
    async def test_no_rest_request_when_the_plan_or_settings_exclude_it(self, monkeypatch):
        bot = self._held_bot(monkeypatch, alert_age=1)
        monkeypatch.setattr(main.Config, 'pinnodds_rest_verification_for', lambda *args: False)
        assert await bot._recent_fair_value('HOME', 'yes') == .7
        bot.pinnodds_feed.verify_rest_event.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('change', [dict(outcome_count=3), dict(period=1), dict(source='pinnodds_sse_drop')])
    async def test_a_copy_of_another_contract_is_never_used(self, monkeypatch, change):
        bot = self._held_bot(monkeypatch, alert_age=10)
        bot.pinnodds_feed.verify_rest_event = AsyncMock(side_effect=lambda *a, **k: {**snapshot(), **change})
        await bot._recent_fair_value('HOME', 'yes')
        assert await self._settled(bot) is None


class TestCurrentPriceEvidence:
    @pytest.mark.asyncio
    async def test_stale_pinnodds_alert_cannot_be_rescued_by_betfair(self, monkeypatch):
        bot = real_price_bot(monkeypatch)
        monkeypatch.setattr(main.Config, 'pinnodds_rest_verification_for', lambda *args: False)
        bot.betfair_odds_verifier = Mock()
        fair, proof = await bot._verified_price(EVENT, 'HOME', .7)
        assert fair is None and proof['status'] == 'recent_alert'
        assert proof['verified'] is False
        bot.betfair_odds_verifier.verify.assert_not_called()
        bot.pinnodds_feed.verify_rest_event.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_fresh_rest_price_is_used_and_concurrent_requests_share_one_observation(self, monkeypatch):
        bot = real_price_bot(monkeypatch)
        bot.pinnodds_feed.verify_rest_event = AsyncMock(return_value=snapshot())
        results = await asyncio.gather(*(bot._verified_price(EVENT, 'HOME', .7) for _ in range(4)))
        assert all(fair == .6 and proof['source'] == 'pinnodds_rest' for fair, proof in results)
        bot.pinnodds_feed.verify_rest_event.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_expired_observation_never_becomes_fresh_by_reusing_the_alert(self, monkeypatch):
        bot = real_price_bot(monkeypatch)
        old = snapshot()
        old['observation_monotonic'] -= 10
        bot.pinnodds_feed.verify_rest_event = AsyncMock(return_value=old)
        fair, proof = await bot._verified_price(EVENT, 'HOME', .7)
        assert fair is None and not proof['verified']

    @pytest.mark.asyncio
    async def test_failed_observation_is_unavailable_not_an_alert_fallback(self, monkeypatch):
        bot = real_price_bot(monkeypatch)
        bot.pinnodds_feed.verify_rest_event = AsyncMock(side_effect=RuntimeError('provider unavailable'))
        fair, proof = await bot._verified_price(EVENT, 'HOME', .7)
        assert fair is None and not proof['verified']
        assert not bot._verified_price_tasks

    @pytest.mark.asyncio
    @pytest.mark.parametrize('change', [dict(source='pinnodds_sse_drop'), dict(outcome_count=3), dict(period=1),
                                      dict(request_duration_seconds=2)])
    async def test_price_observation_cannot_change_the_reviewed_contract_scope(self, monkeypatch, change):
        bot = real_price_bot(monkeypatch)
        bot.pinnodds_feed.verify_rest_event = AsyncMock(return_value={**snapshot(), **change})
        assert (await bot._verified_price(EVENT, 'HOME', .7))[0] is None

    @pytest.mark.asyncio
    async def test_exit_observation_never_waits_for_rest_io(self, monkeypatch):
        bot = real_price_bot(monkeypatch)
        release = asyncio.Event()
        async def observe(*args, **kwargs):
            await release.wait()
            return snapshot()
        bot.pinnodds_feed.verify_rest_event = AsyncMock(side_effect=observe)
        fair, proof = await bot._verified_price(EVENT, 'HOME', .7, stage='exit')
        assert fair is None
        release.set()
        await asyncio.gather(*bot._reevaluation_tasks)
        fair, proof = await bot._verified_price(EVENT, 'HOME', .7, stage='exit')
        assert fair == .6 and proof['verified']

    @pytest.mark.asyncio
    async def test_fresh_pinnodds_sse_is_used_when_rest_is_off(self, monkeypatch):
        bot = real_price_bot(monkeypatch)
        monkeypatch.setattr(main.Config, 'pinnodds_rest_verification_for', lambda: False)
        bot.betfair_odds_verifier = Mock()
        fresh = {**EVENT, 'source_updated_at': time.time()}
        fair, proof = await bot._verified_price(fresh, 'HOME', .7)
        assert fair == .7 and proof['source'] == 'pinnodds_sse'
        assert (await bot._verified_price({**fresh, 'source': 'pinnodds_rest_snapshot'}, 'HOME', .7))[0] is None
        bot.betfair_odds_verifier.verify.assert_not_called()
        bot.pinnodds_feed.verify_rest_event.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_unverified_old_target_cannot_trigger_convergence_but_can_take_profit(self):
        monitor, _ = _monitor(59, 60, entry_price=52, target_price=58, fair_prob=None)
        position = _position(52)
        assert not (await monitor._check_exit_conditions(position)).should_exit
        position['entry_time'] = datetime.now(timezone.utc) - timedelta(seconds=10)
        assert (await monitor._check_exit_conditions(position)).reason == 'break_even'
        assert monitor.position_targets['TEST:yes']['fair_value_status'] == 'unverified'

    @pytest.mark.asyncio
    async def test_stop_never_calls_the_price_provider(self):
        monitor, calls = _monitor(40, 41, entry_price=52, target_price=60, fair_prob=None)
        assert (await monitor._check_exit_conditions(_position(52))).reason == 'stop_loss'
        assert calls == []

    def test_exit_price_verification_does_not_require_an_entry_edge(self):
        verifier = _verifier({'live': {'e': _event('New York Yankees', 'Boston Red Sox', _two_way())}})
        result = verifier.verify(_pinnacle(), role='home', pinnacle_prob=.62, ask_cents=90, bid_cents=89, price_only=True)
        assert result.price_verified
        entry = verifier.verify(_pinnacle(), role='home', pinnacle_prob=.62, ask_cents=90, bid_cents=89)
        assert not entry.verified

    @pytest.mark.asyncio
    async def test_contract_rule_reviews_never_block_entries(self, tmp_path, monkeypatch):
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
        bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(40, 45))
        bot.orderbook_manager.get_best_bid = Mock(return_value=40)
        order = dict(ticker='HOME', side='yes', price=45, quantity=2,
                     execution_context={'pinnacle_event_id': '1'})
        assert await bot._validate_queued_entry(order) is None
        assert order['execution_context']['price_evidence']['verified']
        assert order['execution_context']['contract_rules']['verified']
        assert order['execution_context']['contract_rules']['reason'] == 'contract_rules_compatible'
        # Reviews never block trading (paper or live): changed rules, no review
        # and a review finding different payout rules all trade; the review
        # outcome is kept as review_reason.
        metadata['settlement_rules']['description'] = 'Regulation only'
        assert await bot._validate_queued_entry(order) is None
        rules = order['execution_context']['contract_rules']
        assert rules['reason'] == 'contract_rules_not_enforced'
        assert rules['review_reason'] == 'contract_rules_changed'
        assert rules['betfair_compatible'] is False
        path.write_text(json.dumps(dict(version=1, reviews=[])))
        assert bot._contract_rules_check(event, 'HOME')['review_reason'] == 'contract_rules_unverified'
        metadata['settlement_rules']['description'] = 'Full game including overtime'
        mismatch = review(event, metadata, ticker='HOME')
        mismatch.update(reviewed_at=time.time() - 1, expires_at=time.time() + 60)
        mismatch['venue_rules'] = {**mismatch['venue_rules'], 'overtime': 'excluded'}
        path.write_text(json.dumps(dict(version=1, reviews=[mismatch])))
        assert await bot._validate_queued_entry(order) is None
        assert order['execution_context']['contract_rules']['review_reason'] == 'contract_rules_mismatch'


class TestRestEntryVerification:
    """REST observations confirm entry prices without renewing the SSE signal."""

    @pytest.mark.asyncio
    async def test_rest_verification_with_betfair_keeps_source_cache_untouched(self, client):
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
    async def test_a_held_price_check_accepts_an_older_board_than_an_entry(self, client):
        signal = client._event_object_to_pipeline_message(event())
        result = response()
        result.headers['X-Data-Age-Ms'] = '2000'
        client.session.get.return_value = result
        assert await client.verify_rest_event(signal, timeout_seconds=1) is None
        assert client.verification_failure(signal['id'])['reason'] == 'snapshot_observation_expired'
        copy = await client.verify_rest_event(signal, timeout_seconds=1, max_age_seconds=5)
        assert copy['board_age_seconds'] == 2 and copy['moneyline'] == signal['moneyline']
        assert await client.verify_rest_event(signal, timeout_seconds=1, max_age_seconds=1.5) is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize('kind', ['stale', 'board', 'age', 'missing', 'identity', 'prematch', 'draw', 'http', 'slow'])
    async def test_rest_verification_rejects_unusable_response(self, client, kind):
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
    async def test_submission_uses_rest_probability_and_rechecks_signal(self, monkeypatch, kind):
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
    async def test_replay_never_requests_rest(self, monkeypatch):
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
    async def test_verification_respects_http_backoff_without_reusing_result(self, client):
        signal = client._event_object_to_pipeline_message(event())
        client.session.get.return_value = response(status=429, **{'Retry-After': '60'})
        assert await client.verify_rest_event(signal, timeout_seconds=1) is None
        assert await client.verify_rest_event(signal, timeout_seconds=1) is None
        assert client.session.get.await_count == 1

    @pytest.mark.asyncio
    async def test_lock_wait_is_bounded_and_cancellation_propagates(self, client):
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
    def test_invalid_rest_budget_rejected_by_configuration(self, budget):
        from tests.test_config_comprehensive import _variant
        errors = _variant(PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS=budget).validate()
        assert any('PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS' in item for item in errors)


class TestOutcomeValidation:
    """Fresh devig checks and independent execution eligibility for matched outcomes."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("check,expected", [
        (.52, "devig_sensitive_edge"), (.65, None), (None, None),
        (float("nan"), "devig_sensitive_edge"),
    ])
    async def test_submission_checks_fresh_alternate_probability(self, monkeypatch, check, expected):
        monkeypatch.setattr(main.Config, "PINNODDS_REST_VERIFICATION_ENABLED", False)
        monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
        bot = _bot()
        ticker = "HOME"
        bot._validate_entry_orderbook = Mock(return_value=True)
        bot.mapping_pipeline.process = AsyncMock(return_value={"team_assignments": {
            "H": {"ticker": ticker, "fair_prob": .7, "check_fair_prob": check},
        }})
        bot.mapping_pipeline.get_fresh_fair_prob_for_ticker = (
            MarketMappingPipeline.get_fresh_fair_prob_for_ticker.__get__(bot.mapping_pipeline))
        bot._fee_adjusted_exit_edge = Mock(wraps=bot._fee_adjusted_exit_edge)
        metadata = {"ticker": ticker, "side": "yes", "price": 45, "quantity": 7,
                    "execution_context": {"pinnacle_event_id": "event"}}
        assert await bot._validate_queued_entry(metadata) == expected
        if check in (.52, .65):
            alternate = bot._fee_adjusted_exit_edge.call_args_list[-1]
            assert alternate.args[0] == check
            assert alternate.kwargs["size"] == 7
        bot.mapping_pipeline.process.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("failed_source", ["signal", "rest"])
    async def test_rest_verification_cannot_erase_a_failed_devig_check(self, monkeypatch, failed_source):
        monkeypatch.setattr(main.Config, "PINNODDS_PLAN", "pro_sse")
        monkeypatch.setattr(main.Config, "PINNODDS_REST_VERIFICATION_ENABLED", True)
        monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
        monkeypatch.setattr(main.Config, "OPERATING_MODE", "shadow")
        bot = _bot()
        bot._validate_entry_orderbook = Mock(return_value=True)
        checks = [.52, .65] if failed_source == "signal" else [.65, .52]
        bot.mapping_pipeline.process = AsyncMock(side_effect=[
            {"team_assignments": {"H": {"ticker": "HOME", "fair_prob": .7, "check_fair_prob": check}}}
            for check in checks
        ])
        bot.mapping_pipeline.get_fresh_fair_prob_for_ticker = (
            MarketMappingPipeline.get_fresh_fair_prob_for_ticker.__get__(bot.mapping_pipeline))
        metadata = {"ticker": "HOME", "side": "yes", "price": 45, "quantity": 2,
                    "execution_context": {"pinnacle_event_id": "event"}}
        assert await bot._validate_queued_entry(metadata) == "devig_sensitive_edge"
        assert bot.mapping_pipeline.process.await_count == 2

    @pytest.mark.asyncio
    async def test_updated_check_probability_is_not_reused_from_earlier_validation(self, monkeypatch):
        monkeypatch.setattr(main.Config, "PINNODDS_REST_VERIFICATION_ENABLED", False)
        monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
        bot = _bot()
        bot._validate_entry_orderbook = Mock(return_value=True)
        bot.mapping_pipeline.process = AsyncMock(side_effect=[
            {"team_assignments": {"H": {"ticker": "HOME", "fair_prob": .7, "check_fair_prob": check}}}
            for check in [.65, .52]
        ])
        bot.mapping_pipeline.get_fresh_fair_prob_for_ticker = (
            MarketMappingPipeline.get_fresh_fair_prob_for_ticker.__get__(bot.mapping_pipeline))
        metadata = {"ticker": "HOME", "side": "yes", "price": 45, "quantity": 2,
                    "execution_context": {"pinnacle_event_id": "event"}}
        assert await bot._validate_queued_entry(metadata) is None
        assert await bot._validate_queued_entry(metadata) == "devig_sensitive_edge"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("bad", ["HOME", "AWAY"])
    @pytest.mark.parametrize("failure", ["metadata", "closing", "close_time", "book", "price", "exception"])
    async def test_unusable_outcome_does_not_suppress_healthy_outcome(self, bad, failure):
        bot = _bot()
        bot.circuit_breaker.call.return_value = _assignment()
        bot._evaluate_opportunity = AsyncMock()
        bot._capture_rejection = AsyncMock()
        bot._validate_entry_orderbook = Mock(return_value=True)
        if failure == "metadata":
            bot.mapping_pipeline.market_index.get_market_metadata.side_effect = (
                lambda ticker: None if ticker == bad else {"close_time_utc": "future"})
        elif failure in ("closing", "close_time", "exception"):
            async def closing(ticker, **kwargs):
                if ticker != bad:
                    return False
                if failure == "close_time":
                    raise StaleCloseTimeError("old")
                if failure == "exception":
                    raise RuntimeError("unusable market")
                return True
            bot.mapping_pipeline.market_index.check_market_closing_soon.side_effect = closing
        elif failure == "book":
            bot._validate_entry_orderbook.side_effect = lambda **kwargs: kwargs["ticker"] != bad
        else:
            bot.orderbook_manager.get_best_bid_ask.side_effect = (
                lambda ticker, side: (40, None if ticker == bad else 45))
        await bot.handle_odds_update({"id": "event", "home": "Home", "away": "Away"})
        bot._evaluate_opportunity.assert_awaited_once()
        assert bot._evaluate_opportunity.await_args.kwargs["ticker"] == ("AWAY" if bad == "HOME" else "HOME")


# Pinnodds' worked example: 1.20 / 6.50 / 13.00, about 6.4% margin.
LOPSIDED = {"home": -500, "draw": 550, "away": 1200}


def _message(moneyline):
    return {"id": "E", "moneyline": moneyline}


class TestDevigRobustness:
    """Three-way entries must survive a second devig method (see docs/STRATEGY.md)."""

    @pytest.mark.asyncio
    async def test_three_way_books_also_carry_the_check_method_fair_values(self):
        result = await PinnacleNormalizer()._process_odds(_message(LOPSIDED), "E")
        assert result["devig_check_method"] == "multiplicative"
        check = [result[f"check_fair_{role}_prob"] for role in ("home", "draw", "away")]
        assert sum(check) == pytest.approx(1)
        # Power takes more margin from the longshots, so it rates the favourite higher.
        assert result["check_fair_home_prob"] < result["fair_home_prob"]
        assert result["check_fair_home_prob"] == pytest.approx(.783, abs=.001)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("normalizer,moneyline", [
        (PinnacleNormalizer(), {"home": -120, "away": 105}),  # two-way: nothing to check
        (PinnacleNormalizer(devig_check_method_three_way=None), LOPSIDED),  # disabled
        (PinnacleNormalizer(devig_check_method_three_way="power"), LOPSIDED),  # same method
    ])
    async def test_no_check_values_when_there_is_nothing_to_compare(self, normalizer, moneyline):
        result = await normalizer._process_odds(_message(moneyline), "E")
        assert not any(key.startswith("check_fair") or key == "devig_check_method" for key in result)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("check_fair,passes", [
        (.59, True),    # 6c realizable under the check method too
        (.56, False),   # 3c: the edge exists only under power devig
        (None, True),   # no complete three-way book was devigged locally
    ])
    async def test_three_way_edges_must_clear_the_threshold_under_both_methods(self, monkeypatch, check_fair, passes):
        bot, _liquidity = _evaluating_bot(monkeypatch)
        await bot._evaluate_opportunity(
            "HOME", .60, 52, 49, "Home", kalshi_yes_bid=51, kalshi_no_bid=44, check_fair_prob=check_fair,
        )
        assert bot.executor.execute_trade.await_count == (1 if passes else 0)
        first = bot._capture_strategy_evaluation.await_args_list[0]
        calculation, reason = first.args[0], first.kwargs["reason"]
        assert calculation["devig_check_fair_probability_yes"] == check_fair
        if passes:
            assert reason is None
        else:
            assert reason == "devig_sensitive_edge"
            assert calculation["devig_check_fee_adjusted_edge"] == pytest.approx(.03)

    @pytest.mark.asyncio
    async def test_kalshi_alerts_pass_the_check_value_to_evaluation(self):
        from types import SimpleNamespace
        from tests.main.orchestration_helpers import _bot
        bot = _bot()
        bot._evaluate_opportunity = AsyncMock()
        bot._validate_entry_orderbook = Mock(return_value=True)
        bot.mapping_pipeline.process = AsyncMock(return_value={"team_assignments": {
            "H": {"pinnacle_role": "home", "ticker": "HOME", "fair_prob": .6, "check_fair_prob": .58},
            "A": {"pinnacle_role": "away", "ticker": "AWAY", "fair_prob": .3, "check_fair_prob": .31},
        }})
        async def call(func, *args):
            return await func(*args)
        bot.circuit_breaker = SimpleNamespace(call=call)
        bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(40, 42))
        await bot.handle_odds_update({"id": "e", "home": "H", "away": "A"})
        checks = {c.kwargs["ticker"]: c.kwargs["check_fair_prob"] for c in bot._evaluate_opportunity.await_args_list}
        assert checks == {"HOME": .58, "AWAY": .31}

    @pytest.mark.parametrize("value,valid", [("multiplicative", True), ("off", True), ("bogus", False)])
    def test_check_method_setting_is_validated(self, value, valid):
        cls = type("TestConfig", (config.Config,), {})
        cls.DEVIG_CHECK_METHOD_THREE_WAY = value
        errors = [e for e in cls.validate() if e.startswith("DEVIG_CHECK_METHOD_THREE_WAY")]
        assert (not errors) is valid


class TestExitAdjustedEdge:
    """Entry edge must reflect selling at the bid within the hold window."""

    @pytest.mark.parametrize("fair,ask,bid,expected", [
        (.60, 52, 51, .07),   # 1c spread: 8c to settlement, 7c realizable
        (.60, 52, 47, .03),   # 5c spread eats most of the settlement edge
        (.55, 52, 45, -.04),  # Wider spread than settlement edge: a losing scalp
    ])
    def test_exit_adjusted_edge_subtracts_the_spread_paid_to_exit(self, fair, ask, bid, expected):
        assert LatencyBot._exit_adjusted_edge(fair, ask, bid) == pytest.approx(expected)

    @pytest.mark.parametrize("ask,bid", [
        (52, None), (None, 51), (52, 52), (52, 60), (52, 0), (100, 99), (52, True),
    ])
    def test_exit_adjusted_edge_requires_a_valid_uncrossed_exit_bid(self, ask, bid):
        assert LatencyBot._exit_adjusted_edge(.6, ask, bid) is None

    @pytest.mark.asyncio
    async def test_settlement_edge_alone_does_not_trigger_entry(self, monkeypatch):
        bot, liquidity = _evaluating_bot(monkeypatch)
        # Fair 60%, ask 52c: an 8c edge to settlement clears the 5c threshold,
        # but a 5c spread leaves only 3c when the position is sold at the bid.
        await bot._evaluate_opportunity(
            "HOME", .60, 52, 49, "Home",
            kalshi_yes_bid=47, kalshi_no_bid=44,
        )

        bot.executor.execute_trade.assert_not_awaited()
        bot.position_manager.calculate_position_size.assert_not_awaited()
        liquidity.assert_not_called()
        calculation = bot._capture_strategy_evaluation.await_args_list[0].args[0]
        assert calculation["yes_settlement_edge"] == pytest.approx(.08)
        assert calculation["yes_raw_edge"] == pytest.approx(.03)
        assert bot._capture_strategy_evaluation.await_args_list[0].kwargs["reason"] == "edge_below_threshold"

    @pytest.mark.asyncio
    async def test_sizing_profit_and_execution_use_exit_adjusted_edge(self, monkeypatch):
        bot, liquidity = _evaluating_bot(monkeypatch)
        await bot._evaluate_opportunity(
            "HOME", .60, 52, 49, "Home",
            kalshi_yes_bid=51, kalshi_no_bid=44,
        )

        bot.executor.execute_trade.assert_awaited_once()
        trade = bot.executor.execute_trade.await_args.kwargs
        assert trade["side"] == "yes"
        assert trade["sizing_edge"] == pytest.approx(.07)
        assert trade["edge"] == pytest.approx(.07)
        assert bot.position_manager.calculate_position_size.await_args.kwargs["edge"] == pytest.approx(.07)
        assert liquidity.call_args.kwargs["edge"] == pytest.approx(.07)
        # The first profit check is the strategy's own; the execution-value
        # estimate then prices its modelled exit bid separately.
        profit_edge = bot.fee_calculator.calculate_profit_after_fees.call_args_list[0].kwargs["edge"]
        assert profit_edge == pytest.approx(.07)

    @pytest.mark.asyncio
    async def test_missing_exit_bid_rejects_without_error(self, monkeypatch):
        bot, _liquidity = _evaluating_bot(monkeypatch)
        bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(None, 52))
        await bot._evaluate_opportunity("HOME", .90, 52, 20, "Home")

        bot.executor.execute_trade.assert_not_awaited()
        calculation = bot._capture_strategy_evaluation.await_args_list[0].args[0]
        assert calculation["yes_raw_edge"] is None
        assert calculation["yes_fee_adjusted_edge"] is None
        assert calculation["yes_fee_per_contract"] is None
        assert bot.orderbook_manager.get_best_bid_ask.call_count == 2

    @pytest.mark.asyncio
    async def test_handle_odds_update_passes_live_bids_to_evaluation(self):
        bot = _bot()
        bot._evaluate_opportunity = AsyncMock()
        bot._validate_entry_orderbook = Mock(return_value=True)
        bot.mapping_pipeline.process = AsyncMock(return_value={
            "team_assignments": {
                "H": {"pinnacle_role": "home", "ticker": "HOME", "fair_prob": .6},
                "A": {"pinnacle_role": "away", "ticker": "AWAY", "fair_prob": .4},
            },
        })
        async def call(func, *args):
            return await func(*args)

        bot.circuit_breaker = SimpleNamespace(call=call)
        books = {("HOME", "yes"): (51, 52), ("HOME", "no"): (47, 49),
                 ("AWAY", "yes"): (46, 48), ("AWAY", "no"): (50, 53)}
        bot.orderbook_manager.get_best_bid_ask = Mock(side_effect=lambda t, s: books[(t, s)])
        bot.orderbook_manager.get_best_bid = Mock(side_effect=lambda t, s: books[(t, s)][0])
        # Venue routing's execution-value gate is covered by its own tests; here
        # every outcome passes it so the bids handed to evaluation can be checked.

        await bot.handle_odds_update({"id": "e", "home": "H", "away": "A"})

        calls = {call.kwargs["ticker"]: call.kwargs for call in bot._evaluate_opportunity.await_args_list}
        assert (calls["HOME"]["kalshi_yes_bid"], calls["HOME"]["kalshi_no_bid"]) == (51, 47)
        assert (calls["AWAY"]["kalshi_yes_bid"], calls["AWAY"]["kalshi_no_bid"]) == (46, 50)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("bid,passes", [(79, True), (70, False), (None, False)])
    async def test_selective_revalidation_uses_exit_adjusted_edge(self, monkeypatch, bid, passes):
        bot, _liquidity = _evaluating_bot(monkeypatch)
        opportunity = SimpleNamespace(ticker="HOME", side="yes", execution={}, price=80, size=10)
        bot._resolve_fresh_pinnacle_price = AsyncMock(return_value=.87)
        bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(bid, 80))

        result = await bot._revalidate_selective_opportunity(opportunity)

        # Settlement edge is 7c in every case; only the exit-adjusted edge differs.
        assert (result is not None) is passes
        if passes:
            assert result["sizing_edge"] == pytest.approx(.06)


class _NewYorkClock(datetime):
    """A clock whose naive now() is New York wall-clock time."""

    frozen = None  # aware UTC instant
    utc_offset_hours = 0

    @classmethod
    def now(cls, tz=None):
        if tz is not None:
            return cls.frozen.astimezone(tz)
        return (cls.frozen + timedelta(hours=cls.utc_offset_hours)).replace(tzinfo=None)


def _convergence_monitor(bid, ask, target=60):
    monitor, position, book, _index = _exit_setup("yes", "stop_loss", size=8, depth=100)
    position.update(
        entry_price=50, pinnacle_target_price=target,
        entry_time=datetime.now(timezone.utc) - timedelta(seconds=20),
    )
    monitor.register_reconciled_position(position)
    # Convergence needs a fresh, verified Pinnacle value on the check itself;
    # a stored target alone can only take profit at break even
    # (tests/test_current_price_evidence.py).
    monitor.fair_value_provider = AsyncMock(return_value=target / 100)
    monitor.config.CONVERGENCE_THRESHOLD_CENTS = 2
    book.bid, book.ask = bid, ask
    return monitor, position


class TestFeeClockConvergence:
    """Kalshi fee model, UTC hold time, and convergence-target regressions."""

    # --- #9: one per-order fee model -------------------------------------------

    @pytest.mark.parametrize("price,size,coefficient,expected", [
        (50, 100, .07, 1.75),    # float math gives 1.7500000000000002 -> $1.76
        (50, 1, .07, .02),
        (30, 10, .07, .15),
        (50, 100, .0175, .44),   # maker: ceil(0.4375)
        (1, 1, .07, .01),
    ])
    def test_order_fee_rounds_up_once_per_order(self, price, size, coefficient, expected):
        assert kalshi_order_fee(price, size, coefficient) == pytest.approx(expected)

    def test_order_fee_zones_and_limits(self):
        assert kalshi_order_fee(50, 0, .07) == 0.0
        assert kalshi_order_fee(3, 10, .07, fee_free_min_price=5) == 0.0
        assert kalshi_order_fee(97, 10, .07, fee_free_max_price=95) == 0.0
        assert kalshi_order_fee(50, 100, .07, max_fee=.01) == pytest.approx(1.00)
        assert kalshi_order_fee(1, 10, .07, min_fee=.02) == pytest.approx(.20)

    def test_round_trip_is_one_entry_and_one_exit_order(self):
        calculator = FeeCalculator()
        # Per-contract rounding used to charge 100 x 2c each way ($4.00).
        assert calculator.calculate_fees(100, 50) == pytest.approx(3.50)
        # Exit fees are charged at the exit price, not the entry price.
        assert calculator.calculate_fees(10, 50, exit_price=90) == pytest.approx(.18 + .07)
        assert calculator.calculate_one_way_fees(100, 50) == pytest.approx(1.75)

    def test_configured_maker_coefficient_is_used(self):
        assert FeeCalculator(maker_fee_coefficient=.01).order_fee(100, 50, is_maker=True) == pytest.approx(.25)
        assert FeeCalculator().order_fee(100, 50, is_maker=True) == pytest.approx(.44)

    def test_edge_and_profit_checks_use_expected_exit_price(self):
        calculator = FeeCalculator(min_profit_after_fees=0)
        # 10 contracts: entry at 50c ($0.18) and exit at 90c ($0.07).
        assert calculator.adjust_edge_for_fees(.10, 50, 10, exit_price=90) == pytest.approx(.075)
        assert calculator.calculate_profit_after_fees(.10, 50, 10, exit_price=90) == pytest.approx(.75)
        ok, per_contract, _ = calculator.is_profitable(.10, 50, 10, exit_price=90)
        assert ok and per_contract == pytest.approx(.075)

    @pytest.mark.parametrize("price", [1, 7, 33, 50, 68, 99])
    @pytest.mark.parametrize("size", [1, 3, 10, 57, 100])
    @pytest.mark.parametrize("is_maker", [False, True])
    def test_entry_fill_and_exit_estimates_agree(self, price, size, is_maker):
        calculator = FeeCalculator(
            fee_coefficient=Config.KALSHI_FEE_COEFFICIENT,
            maker_fee_coefficient=Config.KALSHI_MAKER_FEE_COEFFICIENT,
            min_fee=Config.KALSHI_MIN_FEE, max_fee=Config.KALSHI_MAX_FEE,
            fee_free_min_price=Config.KALSHI_FEE_FREE_MIN_PRICE,
            fee_free_max_price=Config.KALSHI_FEE_FREE_MAX_PRICE,
        )
        executor = make_executor()
        monitor = PositionExitMonitor(None, None, None, Config)

        expected = calculator.order_fee(size, price, is_maker)
        assert executor._calculate_estimated_fill_fee(price, size, is_maker) == pytest.approx(expected)
        assert monitor._calculate_kalshi_fee(price, size, is_maker) == pytest.approx(expected)

    @pytest.mark.parametrize("ask,edge,expected", [
        (52, .07, 59), (52, None, None), (95, .10, 99), (2, -.05, 1),
    ])
    def test_expected_exit_price(self, ask, edge, expected):
        assert LatencyBot._expected_exit_price(ask, edge) == expected

    @pytest.mark.asyncio
    async def test_entry_fee_checks_receive_expected_exit_price(self, monkeypatch):
        bot = _bot()
        bot.opportunity_scorer = None
        bot._capture_strategy_evaluation = AsyncMock()
        bot._validate_entry_orderbook = Mock(return_value=True)
        liquidity = Mock(return_value=(True, "ok"))
        monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees", liquidity)
        monkeypatch.setattr(main.Config, "MIN_EDGE_THRESHOLD", .05)

        await bot._evaluate_opportunity(
            "HOME", .60, 52, 49, "Home",
            kalshi_yes_bid=51, kalshi_no_bid=44,
        )

        # Fair 60c minus the 1c spread: the modelled exit is at 59c.
        yes_adjust = bot.fee_calculator.adjust_edge_for_fees.call_args_list[0].kwargs
        assert yes_adjust["exit_price"] == 59
        assert liquidity.call_args.kwargs["exit_price"] == 59
        # The first profit check is the strategy's own; the execution-value
        # estimate then prices its modelled exit bid separately.
        assert bot.fee_calculator.calculate_profit_after_fees.call_args_list[0].kwargs["exit_price"] == 59

    @pytest.mark.asyncio
    async def test_selective_revalidation_passes_expected_exit_price(self, monkeypatch):
        bot = _bot()
        liquidity = Mock(return_value=(True, "ok"))
        monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees", liquidity)
        monkeypatch.setattr(main.Config, "MIN_EDGE_THRESHOLD", .05)
        bot._validate_entry_orderbook = Mock(return_value=True)
        bot._resolve_fresh_pinnacle_price = AsyncMock(return_value=.60)
        bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(51, 52))

        assert await bot._revalidate_selective_opportunity(
            SimpleNamespace(ticker="HOME", side="yes", execution={}, price=52, size=2)
        )
        assert bot.fee_calculator.adjust_edge_for_fees.call_args.kwargs["exit_price"] == 59
        assert liquidity.call_args.kwargs["exit_price"] == 59

    # --- #10: hold time in UTC -------------------------------------------------

    @pytest.mark.asyncio
    async def test_positions_record_timezone_aware_utc_entry_times(self):
        pm = PositionManager(1000, 300)
        await pm.add_position("TEST", "yes", 5, 50, .1)
        position = pm.positions["TEST:yes"]
        assert position["entry_time"].tzinfo is timezone.utc
        assert position["lots"][0]["entry_time"].tzinfo is timezone.utc

    @pytest.mark.asyncio
    async def test_hold_time_is_unaffected_by_daylight_saving_fall_back(self, monkeypatch):
        for module in ("src.strategy.position_manager", "src.strategy.exit_monitor"):
            monkeypatch.setattr(f"{module}.datetime", _NewYorkClock)

        # Enter at 01:30 EDT (05:30 UTC).
        _NewYorkClock.frozen = datetime(2026, 11, 1, 5, 30, tzinfo=timezone.utc)
        _NewYorkClock.utc_offset_hours = -4
        pm = PositionManager(1000, 300)
        await pm.add_position("TEST", "yes", 4, 50, .1)

        # 40 minutes later clocks have fallen back: it is 01:10 EST (06:10 UTC).
        # The local wall clock reads 20 minutes *earlier* than the entry, so a
        # local-time hold timer would not time out for another 80 minutes.
        _NewYorkClock.frozen = datetime(2026, 11, 1, 6, 10, tzinfo=timezone.utc)
        _NewYorkClock.utc_offset_hours = -5
        monitor, _position, _book, _index = _exit_setup("yes", "timeout", size=4, depth=100)
        position = await pm.get_position("TEST", "yes")

        condition = await monitor._check_exit_conditions(position)

        assert condition.reason == "timeout"
        assert condition.exit_size == 4

    @pytest.mark.asyncio
    @pytest.mark.parametrize("entered", [
        datetime.now(timezone.utc) - timedelta(seconds=90),
        datetime.now(timezone(timedelta(hours=5, minutes=30))) - timedelta(seconds=90),
    ])
    async def test_hold_time_accepts_utc_and_offset_times(self, entered):
        monitor, position, _book, _index = _exit_setup("yes", "timeout", size=4, depth=100)
        position["entry_time"] = entered

        assert (await monitor._check_exit_conditions(position)).reason == "timeout"

    # --- #11: convergence target ------------------------------------------------

    @pytest.mark.asyncio
    async def test_convergence_target_is_rounded_not_truncated(self):
        e, monitor, metadata = await _executor()
        metadata["pinnacle_price"] = .58  # .58 * 100 == 57.99999999999999

        await e.handle_fill_update(_fill(metadata, size=5))

        assert monitor.position_targets["TEST:yes"]["target_price"] == 58
        assert e.position_manager.positions["TEST:yes"]["pinnacle_target_price"] == 58

    @pytest.mark.asyncio
    async def test_repriced_market_with_a_spread_counts_as_converged(self):
        # Ask 61 is past fair 60; the 57 bid is 3c below it because of the spread.
        monitor, position = _convergence_monitor(57, 61)
        condition = await monitor._check_exit_conditions(position)
        assert condition.reason == "convergence"
        assert condition.exit_price == 57

    @pytest.mark.asyncio
    async def test_market_past_the_target_counts_as_converged(self):
        monitor, position = _convergence_monitor(66, 68)
        assert (await monitor._check_exit_conditions(position)).reason == "convergence"

    @pytest.mark.asyncio
    async def test_market_short_of_the_target_has_not_converged(self):
        monitor, position = _convergence_monitor(55, 57)
        assert (await monitor._check_exit_conditions(position)).reason != "convergence"


class TestPriceCheckFailureReasons:
    """Every refused price check names why (11 Dec 2026: 88 of 90 had no reason)."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("change, failure", [
        (dict(outcome_count=3), 'outcome_count_mismatch'),
        (dict(period=1), 'period_mismatch'),
        (dict(board_age_seconds=1.0), 'rest_copy_too_old'),
    ])
    async def test_a_rest_copy_that_cannot_confirm_says_why(self, monkeypatch, change, failure):
        bot = real_price_bot(monkeypatch)
        bot.pinnodds_feed.verify_rest_event = AsyncMock(return_value={**snapshot(), **change})
        fair, proof = await bot._verified_price(EVENT, 'HOME', .7)
        assert fair is None and proof['reason'] == 'current_price_unverified'
        assert proof['failure'] == failure

    @pytest.mark.asyncio
    async def test_the_pinnodds_reason_is_carried_when_no_rest_copy_arrives(self, monkeypatch):
        bot = real_price_bot(monkeypatch)
        bot.pinnodds_feed.verify_rest_event = AsyncMock(return_value=None)
        bot.pinnodds_feed.verification_failure = Mock(return_value={
            'reason': 'rest_allowance_used', 'evidence': {'blocked_for_seconds': 12.0}})
        fair, proof = await bot._verified_price(EVENT, 'HOME', .7)
        assert fair is None
        assert proof['failure'] == 'rest_allowance_used'
        assert proof['failure_evidence'] == {'blocked_for_seconds': 12.0}

    @pytest.mark.asyncio
    async def test_a_rest_copy_the_pipeline_cannot_price_says_so(self, monkeypatch):
        bot = real_price_bot(monkeypatch)
        bot._fresh_fair_prob = AsyncMock(return_value=None)
        bot.pinnodds_feed.verify_rest_event = AsyncMock(return_value=snapshot())
        fair, proof = await bot._verified_price(EVENT, 'HOME', .7)
        assert fair is None and proof['failure'] == 'no_fair_price_from_rest_copy'

    @pytest.mark.asyncio
    @pytest.mark.parametrize('change, failure', [
        (dict(period=1), 'period_mismatch'),
        (dict(board_age_seconds=2), 'rest_copy_too_old'),
    ])
    async def test_unusable_submission_snapshot_cannot_touch_matcher(self, monkeypatch, change, failure):
        bot = real_price_bot(monkeypatch)
        fair, proof = await bot._verified_price(
            EVENT, 'HOME', .7, stage='submission', snapshot={**snapshot(), **change},
        )
        assert fair is None and proof['failure'] == failure
        bot._fresh_fair_prob.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_stream_only_check_says_the_alert_was_too_old(self, monkeypatch):
        bot = real_price_bot(monkeypatch)
        monkeypatch.setattr(main.Config, 'pinnodds_rest_verification_for', lambda *args: False)
        fair, proof = await bot._verified_price({**EVENT, 'source_updated_at': time.time() - 30}, 'HOME', .7)
        assert fair is None and proof['failure'] == 'alert_too_old'


class TestPinnoddsCheckFailureReasons:
    @pytest.mark.asyncio
    async def test_disconnected_stream_is_named(self, client):
        client.connected = False
        assert await client.verify_rest_event({'event_id': '123'}, timeout_seconds=1.0) is None
        assert client.verification_failure('123')['reason'] == 'stream_not_connected'

    @pytest.mark.asyncio
    async def test_used_rest_allowance_is_named(self, client):
        client.rest_budget = SimpleNamespace(try_acquire=lambda **_: False, used=lambda: {'second': 9},
                                             blocked_for=0.0)
        assert await client.verify_rest_event({'event_id': '123'}, timeout_seconds=1.0) is None
        failure = client.verification_failure('123')
        assert failure['reason'] == 'rest_allowance_used' and failure['evidence']['used'] == {'second': 9}

    @pytest.mark.asyncio
    async def test_a_stale_board_names_its_age(self, client):
        client.session.get.return_value = response(**{"X-Data-Age-Ms": "1000"})
        assert await client.verify_rest_event({'event_id': '123'}, timeout_seconds=1.0) is None
        assert client.verification_failure('123')['reason'] in ('snapshot_observation_expired',
                                                                 'snapshot_board_not_fresh')
