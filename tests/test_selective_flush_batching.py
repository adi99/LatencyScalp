"""Selective execution ranks every candidate from one odds update together."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import main
from src.strategy.opportunity_scorer import Opportunity, OpportunityScorer
from tests.test_main_orchestration import _bot


def _assignment():
    return {
        "team_assignments": {
            "H": {"pinnacle_role": "home", "ticker": "HOME", "fair_prob": .6},
            "A": {"pinnacle_role": "away", "ticker": "AWAY", "fair_prob": .4},
        },
    }


def _bot_with_queueing_evaluations(scores):
    bot = _bot()
    bot._opportunity_flush_event = asyncio.Event()
    bot.opportunity_scorer = OpportunityScorer(min_total_score=0)
    bot._validate_entry_orderbook = Mock(return_value=True)
    # Venue routing's execution-value gate is covered by its own tests; every
    # outcome passes it here so ranking of the whole update can be checked.
    bot._execution_value = Mock(return_value={"net_per_share": 1.0, "expected_net_dollars": 1.0})
    bot.mapping_pipeline.process = AsyncMock(return_value=_assignment())

    async def call(func, *args):
        return await func(*args)

    bot.circuit_breaker = SimpleNamespace(call=call)
    event_set_during_evaluation = []

    async def evaluate(**kwargs):
        event_set_during_evaluation.append(bot._opportunity_flush_event.is_set())
        score = scores.get(kwargs["ticker"])
        if score is None:
            return
        opportunity = Opportunity(
            ticker=kwargs["ticker"], side="yes", action="buy",
            price=kwargs["kalshi_yes_ask"], size=2, edge=.1,
        )
        opportunity.total_score = score
        bot._queue_selective_opportunity(opportunity, pinnacle_price=.6, kalshi_price=.4)
        # Real evaluation awaits event capture and ledger writes, giving the
        # ranking loop chances to run before the next market is evaluated.
        for _ in range(10):
            await asyncio.sleep(0)

    bot._evaluate_opportunity = AsyncMock(side_effect=evaluate)
    return bot, event_set_during_evaluation


@pytest.mark.asyncio
async def test_flush_is_signalled_only_after_the_whole_update_is_evaluated():
    bot, event_set_during_evaluation = _bot_with_queueing_evaluations({"HOME": .7, "AWAY": .9})

    await bot.handle_odds_update({"id": "e", "home": "H", "away": "A"})

    assert event_set_during_evaluation == [False, False]
    assert bot._opportunity_flush_event.is_set()
    assert bot._selective_flush_pending is False


@pytest.mark.asyncio
async def test_running_ranking_loop_executes_better_away_side_first(monkeypatch):
    monkeypatch.setattr(main.Config, "SELECTIVE_EXECUTION_MAX_PER_FLUSH", 1)
    monkeypatch.setattr(main.Config, "SELECTIVE_EXECUTION_FLUSH_INTERVAL_SECONDS", 30)
    bot, _ = _bot_with_queueing_evaluations({"HOME": .7, "AWAY": .9})
    bot._revalidate_selective_opportunity = AsyncMock(return_value={
        "price": 40, "size": 2, "edge": .1, "sizing_edge": .1,
        "pinnacle_price": .6, "kalshi_price": .4,
    })
    loop_task = asyncio.create_task(bot._selective_execution_loop())
    try:
        await bot.handle_odds_update({"id": "e", "home": "H", "away": "A"})
        for _ in range(50):
            if bot.executor.execute_trade.await_count:
                break
            await asyncio.sleep(0)
    finally:
        loop_task.cancel()
        await asyncio.gather(loop_task, return_exceptions=True)

    # Previously the home side was executed as soon as it was queued, before
    # the better away side from the same update existed to be ranked.
    first = bot.executor.execute_trade.await_args_list[0].kwargs
    assert first["ticker"] == "AWAY"


@pytest.mark.asyncio
async def test_no_signal_when_nothing_was_queued():
    bot, _ = _bot_with_queueing_evaluations({})

    await bot.handle_odds_update({"id": "e", "home": "H", "away": "A"})

    assert not bot._opportunity_flush_event.is_set()


@pytest.mark.asyncio
async def test_signal_still_sent_when_update_fails_after_queueing():
    bot, _ = _bot_with_queueing_evaluations({"HOME": .7})
    original = bot._evaluate_opportunity.side_effect

    async def fail_on_away(**kwargs):
        if kwargs["ticker"] == "AWAY":
            raise RuntimeError("book vanished")
        await original(**kwargs)

    bot._evaluate_opportunity.side_effect = fail_on_away

    await bot.handle_odds_update({"id": "e", "home": "H", "away": "A"})

    assert bot._opportunity_flush_event.is_set()


def test_signal_without_event_loop_clears_pending_flag():
    bot = _bot()
    bot._opportunity_flush_event = None
    bot._selective_flush_pending = True
    bot._signal_selective_flush()
    assert bot._selective_flush_pending is False
