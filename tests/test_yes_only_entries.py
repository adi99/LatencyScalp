"""YES-only entries at every admission boundary; NO exits remain supported."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.kalshi.async_client import KalshiAsyncClient
from tests.test_main_orchestration import _bot
from tests.test_unsent_order_cleanup import _executor
from tests.factories import make_exit_monitor, make_kalshi_client


@pytest.mark.asyncio
@pytest.mark.parametrize('outcome_count', [2, 3])
async def test_no_opportunity_telemetry_removed_for_every_event_type(monkeypatch, outcome_count):
    bot = _bot()
    bot._evaluate_side_entry = AsyncMock()
    bot._capture_strategy_evaluation = AsyncMock()
    await bot._evaluate_opportunity('HOME', .2, 90, 20, 'Home',
        kalshi_yes_bid=89, kalshi_no_bid=19, outcome_count=outcome_count)
    bot._evaluate_side_entry.assert_not_awaited()
    bot._capture_strategy_evaluation.assert_awaited_once()
    evaluation = bot._capture_strategy_evaluation.await_args
    assert evaluation.kwargs["reason"] == "edge_below_threshold"
    assert "no_fee_adjusted_edge" not in evaluation.args[0]


@pytest.mark.asyncio
async def test_direct_no_entry_rejected_without_reservation():
    executor = await _executor()
    try:
        assert await executor.execute_trade(ticker='TEST', side='no', action='buy',
            price=20, size=10, edge=.2, sizing_edge=.2) is None
        assert executor.order_queue.empty()
        assert await executor.position_manager.get_pending_orders() == []
        assert executor.order_rejection_count == 1
    finally:
        await executor.ledger.close()


@pytest.mark.asyncio
async def test_queued_and_ranked_no_candidates_rejected_before_signal_lookup():
    bot = _bot()
    assert await bot._validate_queued_entry({'side': 'no'}) == 'yes_only_entries'
    assert await bot._revalidate_selective_opportunity(SimpleNamespace(side='no')) is None
    bot.pinnodds_feed.get_latest_pipeline_event.assert_not_called()
    bot.mapping_pipeline.get_fresh_fair_prob_for_ticker.assert_not_awaited()


@pytest.mark.asyncio
async def test_executor_submission_validator_rejects_old_no_intent():
    executor = await _executor()
    try:
        assert await executor._validate_entry_submission({'action': 'buy', 'side': 'no'}) == 'yes_only_entries'
    finally:
        await executor.ledger.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('action,reason', [('buy', 'yes_only_entries'), ('sell', 'yes_only_orders')])
async def test_sdk_boundary_rejects_no_orders_without_token_wait_or_submission(action, reason):
    client = make_kalshi_client()
    client._execute_with_rate_limit = AsyncMock()
    client.client = SimpleNamespace(create_order_v2=AsyncMock())
    result = await client.create_order(ticker='TEST', side='no', action=action,
        count=10, no_price=20, client_order_id='client')
    assert result == {'error': reason, 'not_submitted': True}
    client._execute_with_rate_limit.assert_not_awaited()
    client.client.create_order_v2.assert_not_awaited()


@pytest.mark.asyncio
async def test_existing_no_holding_cannot_be_sold_through_executor():
    executor = await _executor()
    try:
        await executor.position_manager.add_position('TEST', 'no', 10, 50, .1)
        order_id = await executor.execute_trade(ticker='TEST', side='no', action='sell',
            price=55, size=10, edge=0)
        assert order_id is None
        assert executor.order_queue.empty()
        assert await executor.position_manager.get_pending_orders() == []
        assert (await executor.position_manager.get_position('TEST', 'no'))['size'] == 10
        assert await executor._validate_entry_submission({'side': 'no', 'action': 'sell'}) == 'yes_only_orders'
    finally:
        await executor.ledger.close()


@pytest.mark.asyncio
async def test_no_exit_registration_decision_and_submission_disabled():
    from src.strategy.exit_monitor import PositionExitMonitor, ExitCondition
    monitor = make_exit_monitor()
    monitor.position_targets = {}
    monitor.pending_exit_orders = {}
    monitor.executor = SimpleNamespace(execute_trade=AsyncMock())
    assert monitor.register_position('TEST', 'no', 50, 65, 'entry') is False
    position = {'ticker': 'TEST', 'side': 'no', 'entry_price': 50, 'size': 10}
    assert monitor.register_reconciled_position(position) is False
    assert monitor.register_reconciled_pending_exit({
        'ticker': 'TEST', 'side': 'no', 'client_order_id': 'exit', 'action': 'sell'}) is False
    assert monitor.position_targets == monitor.pending_exit_orders == {}
    decision = await monitor._check_exit_conditions(position)
    assert not decision.should_exit and decision.reason == 'yes_only_orders'
    await monitor._execute_exit(position, ExitCondition(True, 60, 'timeout', 'forced'))
    monitor.executor.execute_trade.assert_not_awaited()
