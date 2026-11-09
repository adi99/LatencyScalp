"""Opportunity scoring, lots and selective batching."""
import asyncio
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import main
from src.strategy.opportunity_scorer import Opportunity, OpportunityScorer
from src.strategy.position_manager import PositionManager
from tests.strategy.exit_monitor.exit_orders_helpers import setup as _emergency_setup
from tests.main.orchestration_helpers import _bot


class TestOpportunityScorer:
    def test_liquidity_score_uses_live_volume_and_size_fields(self):
        scorer = OpportunityScorer(min_edge_threshold=0.01, min_total_score=0.0)
        market = {
            "ticker": "TEST-MARKET",
            "volume_24h": 50000,
            "status": "open",
        }
        orderbook = {
            "yes": [
                {"price": 50, "type": "bid", "size": 100},
                {"price": 51, "type": "ask", "size": 100},
                {"price": 49, "type": "bid", "size": 25},
            ],
            "no": [
                {"price": 49, "type": "bid", "size": 100},
                {"price": 50, "type": "ask", "size": 100},
                {"price": 48, "type": "bid", "size": 25},
            ],
        }

        opportunity = scorer.score_opportunity(
            ticker="TEST-MARKET",
            side="yes",
            action="buy",
            price=50,
            size=10,
            edge=0.05,
            market=market,
            orderbook=orderbook,
            expected_value=5.0,
        )

        assert opportunity is not None
        assert opportunity.liquidity_score >= 0.85

    def test_pop_best_opportunities_removes_highest_ranked_only(self):
        scorer = OpportunityScorer(min_edge_threshold=0.01, min_total_score=0.0)
        low = Opportunity(
            ticker="LOW",
            side="yes",
            action="buy",
            price=50,
            size=1,
            edge=0.02,
            edge_score=0.1,
        )
        high = Opportunity(
            ticker="HIGH",
            side="yes",
            action="buy",
            price=50,
            size=1,
            edge=0.08,
            edge_score=0.9,
        )
        scorer.add_opportunity(low)
        scorer.add_opportunity(high)

        popped = scorer.pop_best_opportunities(limit=1)

        assert popped == [high]
        assert scorer.get_best_opportunities(limit=10) == [low]

    def test_spread_is_read_from_the_requested_side(self):
        """The YES spread comes from the YES levels, not the NO ones."""
        scorer = OpportunityScorer(min_edge_threshold=0.02, min_total_score=0.3)
        orderbook = {
            'yes': [
                {'type': 'bid', 'price': 48, 'size': 100},
                {'type': 'ask', 'price': 52, 'size': 100},  # YES spread = 4 cents
            ],
            'no': [
                {'type': 'bid', 'price': 46, 'size': 100},
                {'type': 'ask', 'price': 54, 'size': 100},  # NO spread = 8 cents
            ],
        }
        assert scorer._get_bid_ask_spread(orderbook, 'yes') == 0.04


KEY = "TEST:yes"


async def _two_lot_position(old_age=70, new_age=10, old_size=4, new_size=6):
    pm = PositionManager(10_000, 10_000)
    await pm.add_position("TEST", "yes", old_size, 50, .1)
    await pm.add_position("TEST", "yes", new_size, 54, .1)
    now = datetime.now(timezone.utc)
    lots = pm.positions[KEY]["lots"]
    lots[0]["entry_time"] = now - timedelta(seconds=old_age)
    lots[1]["entry_time"] = now - timedelta(seconds=new_age)
    pm.positions[KEY]["entry_time"] = lots[0]["entry_time"]
    return pm


def _monitor_for(position):
    monitor, template, book, _index = _emergency_setup("yes", "timeout", size=position["size"], depth=100)
    template.clear()
    template.update(position)
    return monitor, template, book


def _opportunity(ticker="T", side="yes", edge=.1):
    return Opportunity(
        ticker=ticker, side=side, action="buy", price=40, size=5, edge=edge,
        liquidity_score=1, edge_score=1, size_score=1, urgency_score=1,
    )


class TestPositionLots:
    """Hold-time limits apply per entry lot, and repeated signals do not stack buys."""

    @pytest.mark.asyncio
    async def test_each_add_records_its_own_lot(self):
        pm = await _two_lot_position()
        position = await pm.get_position("TEST", "yes")
        assert [lot["size"] for lot in position["lots"]] == [4, 6]
        assert position["size"] == 10
        assert position["entry_time"] == position["lots"][0]["entry_time"]
        # Snapshots must not alias internal lot state.
        position["lots"][0]["size"] = 99
        assert pm.positions[KEY]["lots"][0]["size"] == 4

    @pytest.mark.asyncio
    async def test_closing_consumes_oldest_lots_first(self):
        pm = await _two_lot_position()
        newer_time = pm.positions[KEY]["lots"][1]["entry_time"]

        await pm.close_position("TEST", 55, size=5, side="yes")

        assert pm.positions[KEY]["lots"] == [{"size": 5, "entry_time": newer_time}]
        assert pm.positions[KEY]["entry_time"] == newer_time

    @pytest.mark.asyncio
    async def test_lots_survive_a_durable_round_trip(self):
        pm = await _two_lot_position()
        durable = json.loads(json.dumps((await pm.export_durable_state())["positions"]))

        restored = PositionManager(10_000, 10_000)
        await restored.replace_positions(durable)

        assert restored.positions[KEY]["lots"] == pm.positions[KEY]["lots"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("lots", [
        None,
        [{"size": 3, "entry_time": "2026-09-28T10:00:00Z"}],  # sizes do not sum
        [{"size": 10, "entry_time": "not a time"}],
        [{"size": 10, "entry_time": "2026-09-28T10:00:00"}],  # no timezone
        [{"size": 0, "entry_time": "2026-09-28T10:00:00Z"}],
        ["junk"],
    ])
    async def test_unusable_lots_fall_back_to_one_lot(self, lots):
        pm = PositionManager(10_000, 10_000)
        await pm.replace_positions([{
            "ticker": "TEST", "side": "yes", "size": 10, "total_cost_cents": "500",
            "entry_time": "2026-09-28T10:00:00Z", "lots": lots,
        }])
        assert pm.positions[KEY]["lots"] == [
            {"size": 10, "entry_time": datetime(2026, 9, 28, 10, 0, tzinfo=timezone.utc)}
        ]

    @pytest.mark.asyncio
    async def test_entry_times_are_restored_as_utc(self):
        pm = PositionManager(10_000, 10_000)
        await pm.replace_positions([{
            "ticker": "TEST", "side": "yes", "size": 2, "total_cost_cents": "100",
            "entry_time": "2026-09-28T10:00:00Z",
        }])
        entry_time = pm.positions[KEY]["entry_time"]
        assert entry_time == datetime(2026, 9, 28, 10, 0, tzinfo=timezone.utc)
        assert entry_time.tzinfo is timezone.utc

    def test_entry_times_without_a_timezone_are_not_guessed(self):
        assert PositionManager._parse_entry_time("2026-09-28T10:00:00") is None
        assert PositionManager._parse_entry_time(datetime(2026, 9, 28, 10, 0)) is None
        assert PositionManager._parse_entry_time("2026-09-28T15:30:00+05:30") == datetime(
            2026, 9, 28, 10, 0, tzinfo=timezone.utc)

    @pytest.mark.asyncio
    async def test_timeout_sells_only_lots_past_the_hold_limit(self):
        pm = await _two_lot_position(old_age=70, new_age=10)
        monitor, position, _book = _monitor_for(await pm.get_position("TEST", "yes"))

        condition = await monitor._check_exit_conditions(position)

        assert condition.reason == "timeout"
        assert condition.exit_size == 4

        await monitor._execute_exit(position, condition)
        assert monitor.executor.execute_trade.await_args.kwargs["size"] == 4

    @pytest.mark.asyncio
    async def test_added_contracts_get_their_full_hold_window(self):
        pm = await _two_lot_position(old_age=70, new_age=10)
        await pm.close_position("TEST", 55, size=4, side="yes")
        monitor, position, _book = _monitor_for(await pm.get_position("TEST", "yes"))

        condition = await monitor._check_exit_conditions(position)

        # Before, the timer ran from the first entry, so these 6 contracts added
        # 10s ago would already have been forced out.
        assert condition.reason != "timeout"
        assert not condition.should_exit

    @pytest.mark.asyncio
    async def test_all_expired_lots_are_sold_together(self):
        pm = await _two_lot_position(old_age=90, new_age=65)
        monitor, position, _book = _monitor_for(await pm.get_position("TEST", "yes"))

        condition = await monitor._check_exit_conditions(position)

        assert condition.reason == "timeout"
        assert condition.exit_size == 10

    def test_repeated_signals_keep_one_queued_opportunity_per_market_side(self):
        scorer = OpportunityScorer()
        first, second = _opportunity(edge=.1), _opportunity(edge=.2)
        other_side, other_market = _opportunity(side="no"), _opportunity(ticker="U")

        for opportunity in (first, second, other_side, other_market):
            scorer.add_opportunity(opportunity)

        assert first not in scorer.opportunities
        assert second in scorer.opportunities
        assert {(o.ticker, o.side) for o in scorer.opportunities} == {("T", "yes"), ("T", "no"), ("U", "yes")}
        assert len(scorer.pop_best_opportunities(limit=10)) == 3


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


class TestSelectiveFlushBatching:
    """Selective execution ranks every candidate from one odds update together."""

    @pytest.mark.asyncio
    async def test_flush_is_signalled_only_after_the_whole_update_is_evaluated(self):
        bot, event_set_during_evaluation = _bot_with_queueing_evaluations({"HOME": .7, "AWAY": .9})

        await bot.handle_odds_update({"id": "e", "home": "H", "away": "A"})

        assert event_set_during_evaluation == [False, False]
        assert bot._opportunity_flush_event.is_set()
        assert bot._selective_flush_pending is False

    @pytest.mark.asyncio
    async def test_running_ranking_loop_executes_better_away_side_first(self, monkeypatch):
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
    async def test_no_signal_when_nothing_was_queued(self):
        bot, _ = _bot_with_queueing_evaluations({})

        await bot.handle_odds_update({"id": "e", "home": "H", "away": "A"})

        assert not bot._opportunity_flush_event.is_set()

    @pytest.mark.asyncio
    async def test_signal_still_sent_when_update_fails_after_queueing(self):
        bot, _ = _bot_with_queueing_evaluations({"HOME": .7})
        original = bot._evaluate_opportunity.side_effect

        async def fail_on_away(**kwargs):
            if kwargs["ticker"] == "AWAY":
                raise RuntimeError("book vanished")
            await original(**kwargs)

        bot._evaluate_opportunity.side_effect = fail_on_away

        await bot.handle_odds_update({"id": "e", "home": "H", "away": "A"})

        assert bot._opportunity_flush_event.is_set()

    def test_signal_without_event_loop_clears_pending_flag(self):
        bot = _bot()
        bot._opportunity_flush_event = None
        bot._selective_flush_pending = True
        bot._signal_selective_flush()
        assert bot._selective_flush_pending is False
