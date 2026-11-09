"""LatencyBot orchestration: feeds, venue routing and uncovered sports."""
import asyncio
import json
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import config
import main
from main import LatencyBot
from src.betfair_odds import covers_sport
from src.matching.market_index import StaleCloseTimeError
from src.utils.circuit_breaker import CircuitBreakerOpenError
from src.venues.router import VenueRoutingClient
from tests.pinnacle.sse_helpers import client, drain, drop
from tests.main.orchestration_helpers import _assignment, _bot, _init


class TestMainOrchestration:
    @pytest.fixture(autouse=True)
    def independent_of_saved_betfair_mode(self, monkeypatch):
        monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
        monkeypatch.setattr(main.Config, "BETFAIR_ODDS_API_KEY", None)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("failure", [None, "missing", "stale", "mapping", "book", "edge", "changed"])
    async def test_queued_entry_revalidates_current_signal_and_original_limit(self, failure):
        bot = _bot()
        bot._validate_entry_orderbook = Mock(return_value=True)
        bot.orderbook_manager.get_best_bid = Mock(return_value=40)
        bot._fee_adjusted_exit_edge = Mock(return_value=(.2, 40, .2))
        metadata = {"ticker": "HOME", "side": "yes", "price": 45, "quantity": 2,
                    "execution_context": {"pinnacle_event_id": "event"}}
        expected = None
        if failure == "missing":
            metadata["execution_context"] = {}
            expected = "missing_pinnacle_event"
        elif failure == "stale":
            bot.pinnodds_feed.get_latest_pipeline_event.return_value = None
            expected = "stale_pinnacle_signal"
        elif failure == "mapping":
            bot.mapping_pipeline.get_fresh_fair_prob_for_ticker.return_value = None
            expected = "mapping_invalidated"
        elif failure == "book":
            bot._validate_entry_orderbook.return_value = False
            expected = "orderbook_validation_failed"
        elif failure == "edge":
            bot._fee_adjusted_exit_edge.return_value = (0, 40, -0.1)
            expected = "entry_edge_expired"
        elif failure == "changed":
            bot.pinnodds_feed.get_latest_pipeline_event.side_effect = [{"id": "event"}, None]
            expected = "pinnacle_signal_changed"
        assert await bot._validate_queued_entry(metadata) == expected
        if failure is None:
            fair, price, bid, side = bot._fee_adjusted_exit_edge.call_args.args
            assert fair == pytest.approx(.7)
            assert (price, bid, side) == (45, 40, "yes")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("refresh_result", [None, {"id": "event"}])
    async def test_prebuy_verifies_refreshed_signal_before_accepting_entry(self, refresh_result):
        bot = _bot()
        bot.pinnodds_feed.get_latest_pipeline_event.side_effect = [None, refresh_result, refresh_result]
        bot.pinnodds_feed.get_fresh_pipeline_event.return_value = refresh_result
        bot._validate_entry_orderbook = Mock(return_value=True)
        bot.orderbook_manager.get_best_bid = Mock(return_value=40)
        bot._fee_adjusted_exit_edge = Mock(return_value=(.2, 40, .2))
        metadata = {"ticker": "HOME", "side": "yes", "price": 45, "quantity": 2,
                    "execution_context": {"pinnacle_event_id": "event"}}
        result = await bot._validate_queued_entry(metadata)
        bot.pinnodds_feed.get_fresh_pipeline_event.assert_awaited_once()
        if refresh_result is None:
            assert result == "stale_pinnacle_signal"
            bot._validate_entry_orderbook.assert_not_called()
            bot.mapping_pipeline.get_fresh_fair_prob_for_ticker.assert_not_awaited()
        else:
            assert result is None
            bot._validate_entry_orderbook.assert_called_once()
            bot._fee_adjusted_exit_edge.assert_called_once()

    @pytest.mark.asyncio
    async def test_small_orchestration_helpers_cover_success_and_failure_paths(self):
        bot = _bot()
        await bot._on_writer_lease_lost(RuntimeError("lost"))
        bot.exchange_lifecycle.force_exit_only.assert_called_with(
            "writer_lease_lost", error="lost"
        )
        bot.exchange_lifecycle = None
        await bot._on_writer_lease_lost(RuntimeError("lost"))
        bot.executor.block_new_entries.assert_called_with("writer_lease_lost")
        bot.executor = None
        await bot._on_writer_lease_lost(RuntimeError("lost"))
        assert bot._unmapped_event_key({"id": 7}) == "pinnodds:7"
        assert bot._unmapped_event_key({"sport_id": 1, "home": " A ", "away": "B", "starts": "x"}) == "pinnodds:1:a:b:x"
        bot._on_circuit_open(); bot._on_circuit_close(); bot._on_circuit_half_open()

    @pytest.mark.asyncio
    async def test_load_markets_batches_subscriptions_and_handles_empty_and_error(self, monkeypatch):
        bot = _bot()
        bot.mapping_pipeline.market_index.market_metadata = {f"T{i}": {} for i in range(101)}
        bot.orderbook_manager.is_ready.return_value = False
        monkeypatch.setattr(main.asyncio, "sleep", AsyncMock())
        await bot.load_kalshi_markets()
        assert bot.kalshi_client.subscribe_orderbook.await_count == 2

        bot.mapping_pipeline.market_index.market_metadata = {}
        await bot.load_kalshi_markets()

        bot.mapping_pipeline.initialize.side_effect = RuntimeError("bad")
        with pytest.raises(RuntimeError, match="bad"):
            await bot.load_kalshi_markets()

    @pytest.mark.asyncio
    async def test_handle_odds_update_happy_path_evaluates_both_teams(self):
        bot = _bot()
        bot._execution_value = Mock(return_value={'net_per_share': .02, 'expected_net_dollars': 1})
        bot.circuit_breaker.call.return_value = _assignment()
        bot._validate_entry_orderbook = Mock(return_value=True)
        bot._evaluate_opportunity = AsyncMock()
        await bot.handle_odds_update({"id": "e", "home": "Home", "away": "Away"})
        assert bot._evaluate_opportunity.await_count == 2
        assert len(bot._pipeline_latencies) == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "mode",
        ["circuit", "unmapped", "pending", "duplicate", "missing_ticker", "metadata", "stale", "closing", "home_guard", "away_guard", "home_price", "away_price", "exception"],
    )
    async def test_handle_odds_update_rejection_paths(self, monkeypatch, mode):
        bot = _bot()
        bot._capture_rejection = AsyncMock()
        assignment = _assignment()
        bot.circuit_breaker.call.return_value = assignment
        bot._validate_entry_orderbook = Mock(return_value=True)
        bot._evaluate_opportunity = AsyncMock()

        if mode == "circuit":
            bot.circuit_breaker.call.side_effect = CircuitBreakerOpenError("open")
        elif mode == "unmapped":
            bot.circuit_breaker.call.return_value = None
        elif mode == "pending":
            bot.circuit_breaker.call.return_value = None
            bot.mapping_pipeline.is_match_pending.return_value = True
        elif mode == "duplicate":
            bot.circuit_breaker.call.return_value = None
            bot.mapping_pipeline.duplicate_of.return_value = "e0"
        elif mode == "missing_ticker":
            assignment["team_assignments"]["H"]["ticker"] = ""
        elif mode == "metadata":
            bot.mapping_pipeline.market_index.get_market_metadata.side_effect = None
            bot.mapping_pipeline.market_index.get_market_metadata.return_value = None
        elif mode == "stale":
            bot.mapping_pipeline.market_index.check_market_closing_soon.side_effect = StaleCloseTimeError("old")
        elif mode == "closing":
            bot.mapping_pipeline.market_index.check_market_closing_soon.return_value = True
        elif mode == "home_guard":
            bot._validate_entry_orderbook.side_effect = [False]
        elif mode == "away_guard":
            bot._validate_entry_orderbook.side_effect = [True, True, False]
        elif mode == "home_price":
            bot.orderbook_manager.get_best_bid_ask.side_effect = [(1, None), (1, 2)]
        elif mode == "away_price":
            bot.orderbook_manager.get_best_bid_ask.side_effect = [(1, 2), (1, 2), (1, None), (1, 2)]
        elif mode == "exception":
            bot.circuit_breaker.call.side_effect = ValueError("unexpected")

        await bot.handle_odds_update({"id": "e", "home": "Home", "away": "Away"})
        if mode != "exception":
            bot._capture_rejection.assert_awaited()
        if mode == "pending":
            # An event SportsMeld has not answered yet is not an unmapped event.
            assert bot._capture_rejection.await_args.args[0] == "match_pending"
            assert bot._unmapped_event_count == 0
            bot.kill_switch.record_unmapped_event.assert_not_called()
        elif mode == "duplicate":
            # A second Pinnodds listing of a mapped game is not an unmapped event.
            assert bot._capture_rejection.await_args.args[0] == "duplicate_listing"
            assert bot._capture_rejection.await_args.kwargs["held_by"] == "e0"
            assert bot._unmapped_event_count == 0
            bot.kill_switch.record_unmapped_event.assert_not_called()
        elif mode == "unmapped":
            assert bot._unmapped_event_count == 1

    def test_orderbook_validation_and_mark_helpers(self):
        bot = _bot()
        failed = SimpleNamespace(ok=False, reason="snapshot stale")
        bot.orderbook_guard.validate.return_value = failed
        assert not bot._validate_entry_orderbook(ticker="T", side="yes", price=50, size=1)
        bot.kill_switch.record_orderbook_check.assert_called_with(stale=True)
        bot._record_orderbook_validation("T", SimpleNamespace(ok=False, reason="depth"))
        bot.kill_switch.record_orderbook_check.assert_called_with(stale=False)
        assert bot._resolve_kill_switch_mark_price(entry_price=50, best_bid=40) == 40
        assert bot._resolve_kill_switch_mark_price(entry_price=3, best_bid=None) == 0

    @pytest.mark.asyncio
    async def test_capture_queue_and_fresh_price_helpers(self):
        bot = _bot()
        await bot._capture_strategy_evaluation({"x": 1}, "accepted", None)
        bot.event_recorder.capture.assert_awaited()
        bot.event_recorder = None
        await bot._capture_strategy_evaluation({}, "rejected", "why")
        bot.event_recorder = SimpleNamespace(capture=AsyncMock())
        await bot._capture_rejection("why", x=1)
        opportunity = SimpleNamespace(
            ticker="T", side="yes", action="buy", price=20, size=2, edge=.2,
            expected_value=1, liquidity_score=1, edge_score=1, size_score=1,
            urgency_score=1, total_score=1, execution=None,
        )
        bot.opportunity_scorer = SimpleNamespace(min_total_score=.5, add_opportunity=Mock())
        bot._opportunity_flush_event = asyncio.Event()
        await bot._capture_scored_opportunity(opportunity, "queued", None)
        bot._queue_selective_opportunity(
            opportunity, pinnacle_price=.7, kalshi_price=.2, risk_context={"sport": "1"},
        )
        assert opportunity.execution["risk_context"] == {"sport": "1"}
        # Queueing defers the wake-up until the odds update finishes evaluating.
        assert not bot._opportunity_flush_event.is_set()
        bot._signal_selective_flush()
        assert bot._opportunity_flush_event.is_set()
        assert bot._pinnacle_event_id_from_odds(None) is None
        assert bot._pinnacle_event_id_from_odds({"event_id": 4}) == "4"
        assert bot._pinnacle_event_id_from_odds({}) is None
        assert await bot._resolve_fresh_pinnacle_price(opportunity, "yes") is None
        opportunity.execution.update(pinnacle_event_id="e", team_code="H")
        assert await bot._resolve_fresh_pinnacle_price(opportunity, "yes") == .7
        assert await bot._resolve_fresh_pinnacle_price(opportunity, "no") == pytest.approx(.3)
        bot.pinnodds_feed.get_latest_pipeline_event.return_value = None
        assert await bot._resolve_fresh_pinnacle_price(opportunity, "yes") is None
        bot.pinnodds_feed.get_latest_pipeline_event.return_value = {}
        bot.mapping_pipeline.get_fresh_fair_prob_for_ticker.return_value = None
        assert await bot._resolve_fresh_pinnacle_price(opportunity, "yes") is None
        bot.pinnodds_feed.get_latest_pipeline_event.return_value = {"id": "e"}
        bot.mapping_pipeline.get_fresh_fair_prob_for_ticker.return_value = 0
        assert await bot._resolve_fresh_pinnacle_price(opportunity, "yes") is None

    @pytest.mark.asyncio
    async def test_evaluate_opportunity_executes_only_profitable_yes(self, monkeypatch):
        bot = _bot()
        bot.orderbook_manager.get_best_bid.return_value = 9
        bot._capture_strategy_evaluation = AsyncMock()
        bot._validate_entry_orderbook = Mock(return_value=True)
        monkeypatch.setattr(
            "src.utils.liquidity_filter.check_market_liquidity_and_fees",
            Mock(return_value=(True, "ok")),
        )
        monkeypatch.setattr(main.Config, "MIN_EDGE_THRESHOLD", .05)

        await bot._evaluate_opportunity(
            "HOME", .5, 10, 10, "Home", {"id": "e"}, "H",
            kalshi_yes_bid=9, kalshi_no_bid=9,
        )

        assert bot.executor.execute_trade.await_count == 1
        assert bot.executor.execute_trade.await_args.kwargs['side'] == 'yes'

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "mode",
        ["metadata", "snapshot", "yes_zero", "yes_guard", "illiquid"],
    )
    async def test_evaluate_opportunity_rejections(self, monkeypatch, mode):
        bot = _bot()
        bot._capture_strategy_evaluation = AsyncMock()
        bot._capture_rejection = AsyncMock()
        bot._validate_entry_orderbook = Mock(return_value=True)
        liquidity = Mock(return_value=(True, "ok"))
        monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees", liquidity)
        monkeypatch.setattr(main.Config, "MIN_EDGE_THRESHOLD", .05)
        fair, yes_ask, no_ask = .5, 10, 10
        if mode == "metadata":
            bot.mapping_pipeline.market_index.get_market_metadata.side_effect = None
            bot.mapping_pipeline.market_index.get_market_metadata.return_value = None
        elif mode == "snapshot":
            bot.orderbook_manager.get_orderbook_snapshot.return_value = None
        elif mode == "yes_zero":
            bot.position_manager.calculate_position_size.side_effect = [0, 2]
        elif mode == "yes_guard":
            bot._validate_entry_orderbook.side_effect = [False, True]
        elif mode == "illiquid":
            liquidity.return_value = (False, "thin")
        await bot._evaluate_opportunity(
            "HOME", fair, yes_ask, no_ask, "Home",
            kalshi_yes_bid=yes_ask - 1, kalshi_no_bid=no_ask - 1,
        )
        assert bot._capture_strategy_evaluation.awaited or bot._capture_rejection.awaited

    @pytest.mark.asyncio
    @pytest.mark.parametrize("score_mode", ["execute", "low", "none"])
    async def test_evaluate_opportunity_scoring_paths(self, monkeypatch, score_mode):
        bot = _bot()
        bot.orderbook_manager.get_best_bid.return_value = 19
        bot._capture_strategy_evaluation = AsyncMock()
        bot._capture_scored_opportunity = AsyncMock()
        bot._queue_selective_opportunity = Mock()
        bot._validate_entry_orderbook = Mock(return_value=True)
        monkeypatch.setattr(main.Config, "MIN_EDGE_THRESHOLD", .05)
        monkeypatch.setattr(
            "src.utils.liquidity_filter.check_market_liquidity_and_fees",
            Mock(return_value=(True, "ok")),
        )
        opportunity = SimpleNamespace(total_score=.8)
        scorer = SimpleNamespace(
            min_total_score=.5,
            score_opportunity=Mock(return_value=None if score_mode == "none" else opportunity),
            should_execute=Mock(return_value=score_mode == "execute"),
        )
        bot.opportunity_scorer = scorer
        # Only YES is profitable, keeping each expected scorer outcome unambiguous.
        await bot._evaluate_opportunity(
            "HOME", .8, 20, 90, "Home", kalshi_yes_bid=19, kalshi_no_bid=89,
        )
        if score_mode == "execute":
            bot._queue_selective_opportunity.assert_called_once()
        elif score_mode == "low":
            bot._capture_scored_opportunity.assert_awaited()
        else:
            bot._capture_strategy_evaluation.assert_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("score_mode", ["execute", "low", "none"])
    async def test_profitable_no_is_never_scored_or_queued(self, monkeypatch, score_mode):
        bot = _bot()
        bot._capture_strategy_evaluation = AsyncMock()
        bot._capture_scored_opportunity = AsyncMock()
        bot._queue_selective_opportunity = Mock()
        bot._validate_entry_orderbook = Mock(return_value=True)
        monkeypatch.setattr(main.Config, "MIN_EDGE_THRESHOLD", .05)
        monkeypatch.setattr(
            "src.utils.liquidity_filter.check_market_liquidity_and_fees",
            Mock(return_value=(True, "ok")),
        )
        opportunity = SimpleNamespace(total_score=.8)
        bot.opportunity_scorer = SimpleNamespace(
            min_total_score=.5,
            score_opportunity=Mock(return_value=None if score_mode == "none" else opportunity),
            should_execute=Mock(return_value=score_mode == "execute"),
        )
        # Only NO is profitable.
        await bot._evaluate_opportunity(
            "HOME", .2, 90, 20, "Home", kalshi_yes_bid=89, kalshi_no_bid=19,
        )
        bot.opportunity_scorer.score_opportunity.assert_not_called()
        bot._queue_selective_opportunity.assert_not_called()
        bot.executor.execute_trade.assert_not_awaited()
        bot._capture_strategy_evaluation.assert_awaited_once()
        evaluation = bot._capture_strategy_evaluation.await_args
        assert evaluation.kwargs["reason"] == "edge_below_threshold"
        assert "no_fee_adjusted_edge" not in evaluation.args[0]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "mode", ["pinnacle", "metadata", "snapshot", "ask", "edge", "size", "sized_edge", "guard", "liquidity", "success"]
    )
    async def test_revalidate_selective_opportunity_paths(self, monkeypatch, mode):
        bot = _bot()
        opportunity = SimpleNamespace(ticker="HOME", side="yes", execution={}, price=45, size=2)
        bot._resolve_fresh_pinnacle_price = AsyncMock(return_value=.8)
        bot._validate_entry_orderbook = Mock(return_value=True)
        liquidity = Mock(return_value=(True, "ok"))
        monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees", liquidity)
        monkeypatch.setattr(main.Config, "MIN_EDGE_THRESHOLD", .05)
        if mode == "pinnacle": bot._resolve_fresh_pinnacle_price.return_value = None
        elif mode == "metadata":
            bot.mapping_pipeline.market_index.get_market_metadata.side_effect = None
            bot.mapping_pipeline.market_index.get_market_metadata.return_value = None
        elif mode == "snapshot": bot.orderbook_manager.get_orderbook_snapshot.return_value = None
        elif mode == "ask": bot.orderbook_manager.get_best_bid_ask.return_value = (1, None)
        elif mode == "edge":
            bot.fee_calculator.adjust_edge_for_fees.side_effect = None
            bot.fee_calculator.adjust_edge_for_fees.return_value = 0
        elif mode == "size": bot.position_manager.calculate_position_size.return_value = 0
        elif mode == "sized_edge": bot._edge_at_size = Mock(return_value=0)
        elif mode == "guard": bot._validate_entry_orderbook.return_value = False
        elif mode == "liquidity": liquidity.return_value = (False, "thin")
        result = await bot._revalidate_selective_opportunity(opportunity)
        assert (result is not None) is (mode == "success")

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "event_id,event,fair_prob,side,expected",
        [
            (None, {"id": "event"}, .7, "yes", None),
            ("event", None, .7, "yes", None),
            ("event", {"id": "event"}, None, "yes", None),
            ("event", {"id": "event"}, 0, "yes", None),
            ("event", {"id": "event"}, 1, "yes", None),
            ("event", {"id": "event"}, .7, "yes", .7),
            ("event", {"id": "event"}, .7, "no", None),
        ],
    )
    async def test_live_fair_value_requires_fresh_valid_probability(self, event_id, event, fair_prob, side, expected):
        bot = _bot()
        if event_id is not None:
            bot._ticker_pinnacle_event["HOME"] = event_id
        bot.pinnodds_feed.get_latest_pipeline_event.return_value = event
        bot.mapping_pipeline.get_fresh_fair_prob_for_ticker.return_value = fair_prob
        result = await bot._live_fair_value("HOME", side)
        if expected is None:
            assert result is None
        else:
            assert result == pytest.approx(expected)
        if event_id is None or side != 'yes':
            bot.pinnodds_feed.get_latest_pipeline_event.assert_not_called()
        elif event is None:
            bot.mapping_pipeline.get_fresh_fair_prob_for_ticker.assert_not_awaited()
        else:
            bot.mapping_pipeline.get_fresh_fair_prob_for_ticker.assert_awaited_once_with(event, "HOME")

    @pytest.mark.asyncio
    async def test_flush_selective_opportunities_filters_and_executes(self):
        bot = _bot()
        stale = SimpleNamespace(ticker="OLD", side="yes", action="buy", total_score=.1, execution={})
        invalid = SimpleNamespace(ticker="BAD", side="no", action="buy", total_score=.7, execution={})
        good = SimpleNamespace(ticker="GOOD", side="yes", action="buy", total_score=.9, execution={"sport": "NFL"})
        bot.opportunity_scorer = SimpleNamespace(
            pop_best_opportunities=Mock(return_value=[stale, invalid, good]),
            should_execute=Mock(side_effect=[False, True, True]),
            get_best_opportunities=Mock(return_value=[]),
        )
        bot._revalidate_selective_opportunity = AsyncMock(side_effect=[None, {
            "price": 30, "size": 2, "edge": .2, "sizing_edge": .21,
            "pinnacle_price": .5, "kalshi_price": .3,
        }])
        await bot._flush_selective_opportunities()
        bot.executor.execute_trade.assert_awaited_once()
        bot.opportunity_scorer = None
        await bot._flush_selective_opportunities()

    @pytest.mark.asyncio
    async def test_background_loops_cover_work_cancel_and_error(self, monkeypatch):
        bot = _bot()
        bot.kalshi_client.market_cache = SimpleNamespace(
            cleanup=AsyncMock(), get_stats=Mock(return_value={"size": 1, "max_size": 2, "hit_rate": .5})
        )
        bot.kalshi_client.get_rate_limit_stats = Mock(return_value={
            "read_requests": 1, "read_limit": 2, "read_utilization": .5,
            "read_tokens_available": 1, "read_token_capacity": 2,
            "write_requests": 1, "write_limit": 2, "write_utilization": .5,
            "write_tokens_available": 1, "write_token_capacity": 2,
        })
        bot.pinnodds_feed.get_stats.return_value = {
            "total_events": 1, "active_tasks": 9, "utilization": 90,
            "semaphore_in_use": 9, "semaphore_limit": 10, "semaphore_utilization": 90,
            "max_concurrent_tasks": 10, "dropped_events": 1, "drop_rate": 100,
            "circuit_open": True,
        }

        async def one_iteration(_):
            bot.running = False

        monkeypatch.setattr(main.asyncio, "sleep", one_iteration)
        bot._ticker_pinnacle_event = {"HOME": "active-event", "EXPIRED": "old-event"}
        bot.mapping_pipeline.market_index.get_market_metadata.side_effect = (
            lambda ticker: {"ticker": ticker} if ticker == "HOME" else None
        )
        await bot._cache_cleanup_loop()
        assert bot._ticker_pinnacle_event == {"HOME": "active-event"}
        bot.running = True
        await bot._stats_logging_loop()
        bot.running = True
        trip = SimpleNamespace(reason="loss", details={})
        bot.kill_switch.evaluate.return_value = trip
        bot._request_kill_switch_shutdown = AsyncMock()
        await bot._kill_switch_loop()
        bot._request_kill_switch_shutdown.assert_awaited_once_with(trip)

    @pytest.mark.asyncio
    async def test_background_loop_timeout_error_and_cancellation_paths(self, monkeypatch):
        bot = _bot()
        bot._opportunity_flush_event = asyncio.Event()
        bot._flush_selective_opportunities = AsyncMock(side_effect=RuntimeError("flush"))
        calls = 0
        async def timeout_then_stop(awaitable, **_kwargs):
            nonlocal calls
            awaitable.close()
            calls += 1
            if calls == 1:
                raise asyncio.TimeoutError
            bot.running = False
        monkeypatch.setattr(main.asyncio, "wait_for", timeout_then_stop)
        async def stop_sleep(_):
            bot.running = False
        monkeypatch.setattr(main.asyncio, "sleep", stop_sleep)
        await bot._selective_execution_loop()

        bot = _bot()
        bot._opportunity_flush_event = None
        bot._flush_selective_opportunities = AsyncMock()
        async def stop_plain_sleep(_):
            bot.running = False
        monkeypatch.setattr(main.asyncio, "sleep", stop_plain_sleep)
        await bot._selective_execution_loop()
        bot._flush_selective_opportunities.assert_awaited_once()

        bot = _bot()
        monkeypatch.setattr(main.asyncio, "sleep", AsyncMock(side_effect=asyncio.CancelledError))
        await bot._cache_cleanup_loop()
        bot.running = True
        await bot._stats_logging_loop()
        bot.running = True
        await bot._kill_switch_loop()

        bot = _bot()
        async def stop_after_sleep(_):
            bot.running = False
        monkeypatch.setattr(main.asyncio, "sleep", stop_after_sleep)
        bot.kalshi_client.market_cache = SimpleNamespace(cleanup=AsyncMock(side_effect=RuntimeError("cache")))
        await bot._cache_cleanup_loop()
        bot.running = True
        bot.pinnodds_feed.get_stats.side_effect = RuntimeError("stats")
        await bot._stats_logging_loop()
        bot.running = True
        bot.kill_switch.evaluate.side_effect = RuntimeError("kill")
        await bot._kill_switch_loop()

    @pytest.mark.asyncio
    async def test_position_kill_switch_restore_and_percentiles(self):
        bot = _bot()
        assert bot._estimate_position_unrealized_pnl({}) == 0
        assert bot._estimate_position_unrealized_pnl({"ticker": "T", "side": "yes", "size": 0}) == 0
        assert bot._estimate_position_unrealized_pnl({"ticker": "T", "side": "yes", "size": 2, "entry_price": 50}) == 2
        bot.orderbook_manager.get_best_bid_ask.side_effect = RuntimeError("book")
        assert bot._estimate_position_unrealized_pnl({"ticker": "T", "side": "yes", "size": 2, "entry_price": 50}) == 2
        bot.position_manager.get_all_positions.return_value = [{"ticker": "T", "side": "yes", "size": 2, "entry_price": 50}]
        state = await bot._kill_switch_state()
        assert state["unrealized_pnl"] == 2
        bot._pinnodds_started = True
        bot.pinnodds_feed.connected = False
        state = await bot._kill_switch_state()
        assert not state["pinnodds_connected"]
        # Stream liveness is any bytes (keep-alives included), not odds updates.
        bot.pinnodds_feed.last_message_at, bot.pinnodds_feed.last_odds_message_at = 200.0, 100.0
        assert (await bot._kill_switch_state())["pinnodds_last_message_at"] == 200.0
        bot.position_manager.get_pending_orders.return_value = [{"id": 1}]
        await bot._restore_exit_monitor_state()
        assert LatencyBot._nearest_percentile([], .95) == 0
        assert LatencyBot._nearest_percentile([3, 1, 2], .5) == 2

    @pytest.mark.asyncio
    async def test_control_plane_status_reports_readiness_alerts_and_lease(self, monkeypatch):
        bot = _bot()
        now = main.time.time()
        bot.pinnodds_feed.last_odds_message_at = now - 100
        bot.pinnodds_feed.connected = False
        bot.kalshi_client.connected = False
        bot.kalshi_client.auth_error_count = 99
        bot.orderbook_manager.pending_resync = {"T": True}
        bot.orderbook_manager.sequence_gap_count = 2
        bot.position_manager.daily_pnl = -900
        bot.position_manager.get_all_positions.return_value = [{"ticker": "T", "side": "yes"}]
        bot.position_manager.get_pending_orders.return_value = [{"id": "o"}]
        bot.executor.last_reconciliation = {"status": "failed", "discrepancy_count": 1, "discrepancies": ["x"]}
        bot.executor.fill_mismatch_count = 1
        bot.executor.persistence_failure_count = 1
        bot.executor.order_rejection_count = 6
        bot.executor.order_rejection_times = [now] * 6
        bot.executor.order_ack_latencies_ms = [1000]
        bot.executor.trading_mode.return_value = "exit_only"
        quality = bot.executor.get_execution_quality_summary.return_value
        quality["suspended"] = True
        quality["suspension_reason"] = "poor"
        bot._pipeline_latencies.extend([1000])
        lease_state = SimpleNamespace(fencing_token=7, expires_at=datetime.now(timezone.utc))
        bot.writer_lease = SimpleNamespace(state=lease_state, lost=False)
        monkeypatch.setattr(main.shutil, "disk_usage", lambda _: SimpleNamespace(free=0))
        monkeypatch.setattr(main.Config, "MIN_DISK_FREE_BYTES", 1)
        monkeypatch.setattr(main.Config, "MAX_API_ERRORS", 2)
        monkeypatch.setattr(main.Config, "MAX_DAILY_LOSS", 1000)
        monkeypatch.setattr(main.Config, "MAX_PIPELINE_LATENCY_MS", 100)

        status = await bot._control_plane_status()

        assert not status["ready"]
        assert status["writer_lease"]["fencing_token"] == 7
        assert len(status["alerts"]) >= 10
        assert status["metric_values"]["latency_scalp_active_alerts"] == len(status["alerts"])
        # Existing codes should not be emitted as new alerts a second time.
        await bot._control_plane_status()

        bot.writer_lease = SimpleNamespace(state=None, lost=True)
        unhealthy = await bot._control_plane_status()
        assert "writer_lease_unhealthy" in unhealthy["not_ready_reasons"]

    def test_request_shutdown_before_event_loop_and_duplicate_request(self):
        bot = _bot()
        bot.request_shutdown()
        assert not bot.running
        bot.executor.block_new_entries.assert_called_once()
        bot.request_shutdown()
        bot.executor.block_new_entries.assert_called_once()

    @pytest.mark.asyncio
    async def test_kill_switch_duplicate_and_selective_loop_cancellation(self, monkeypatch):
        bot = _bot()
        bot.kill_switch_trip = SimpleNamespace(reason="already")
        await bot._request_kill_switch_shutdown(SimpleNamespace(reason="new"))
        bot.pinnodds_feed.close.assert_not_awaited()

        bot.running = True
        bot._opportunity_flush_event = asyncio.Event()
        async def cancel_wait(awaitable, **_kwargs):
            awaitable.close()
            raise asyncio.CancelledError
        monkeypatch.setattr(main.asyncio, "wait_for", cancel_wait)
        await bot._selective_execution_loop()

    @pytest.mark.asyncio
    async def test_run_success_standby_and_early_shutdown(self, monkeypatch):
        bot = _bot()
        bot.shutdown = AsyncMock()
        bot.load_kalshi_markets = AsyncMock()
        bot._cache_cleanup_loop = AsyncMock()
        bot._stats_logging_loop = AsyncMock()
        bot._kill_switch_loop = AsyncMock()
        bot._selective_execution_loop = AsyncMock()
        bot._restore_exit_monitor_state = AsyncMock()
        bot.opportunity_scorer = SimpleNamespace()
        monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "writer")
        await bot.run()
        bot.ledger.initialize.assert_awaited_once()
        bot.executor.start.assert_awaited_once()
        bot.exit_monitor.start.assert_awaited_once()
        bot.pinnodds_feed.run.assert_awaited_once()
        bot.shutdown.assert_awaited_once()
        await asyncio.sleep(0)

        early = _bot()
        early._shutdown_requested = True
        early.shutdown = AsyncMock()
        await early.run()
        early.shutdown.assert_awaited_once()

        leased = _bot()
        leased.shutdown = AsyncMock()
        leased.load_kalshi_markets = AsyncMock()
        leased._cache_cleanup_loop = AsyncMock()
        leased._stats_logging_loop = AsyncMock()
        leased._kill_switch_loop = AsyncMock()
        leased._restore_exit_monitor_state = AsyncMock()
        leased.writer_lease = SimpleNamespace(start=AsyncMock(return_value=SimpleNamespace(lease_key="key", fencing_token=2)))
        leased.control_plane = SimpleNamespace(start=AsyncMock())
        await leased.run()
        leased.writer_lease.start.assert_awaited_once()
        leased.control_plane.start.assert_awaited_once()
        await asyncio.sleep(0)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("failure", [main.LeaseUnavailable("held"), RuntimeError("boom"), KeyboardInterrupt()])
    async def test_run_handles_startup_failures(self, monkeypatch, failure):
        bot = _bot()
        bot.shutdown = AsyncMock()
        bot.ledger.initialize.side_effect = failure
        await bot.run()
        bot.shutdown.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_resolve_shutdown_exposure_registers_and_starts_monitor(self, monkeypatch):
        bot = _bot()
        position = {"ticker": "T", "side": "yes", "size": 2}
        unsafe = {"safe_to_disconnect": False, "positions": [position], "pending_order_ids": ["o"], "busy": True}
        safe = {"safe_to_disconnect": True, "positions": [], "pending_order_ids": [], "busy": False}
        bot.executor.emergency_stop.side_effect = [unsafe, unsafe, safe]
        bot.exit_monitor.running = False
        times = iter([0, 31])
        fake_loop = SimpleNamespace(time=lambda: next(times))
        monkeypatch.setattr(main.asyncio, "get_running_loop", lambda: fake_loop)
        monkeypatch.setattr(main.asyncio, "sleep", AsyncMock())
        await bot._resolve_shutdown_exposure()
        assert bot.exit_monitor.register_reconciled_position.call_count >= 1
        bot.exit_monitor.start.assert_awaited()

    @pytest.mark.asyncio
    async def test_shutdown_standby_stops_all_optional_resources(self):
        bot = _bot()
        bot.running = True
        bot.mapping_pipeline._started = True
        bot.mapping_pipeline._initialized = True
        bot.control_plane = SimpleNamespace(stop=AsyncMock())
        bot._control_plane_started = True
        bot.writer_lease = SimpleNamespace(stop=AsyncMock())
        bot.kill_switch_trip = SimpleNamespace(reason="loss", details={"pnl": -1})
        bot._pipeline_latencies.extend([1, 2, 3])
        bot.opportunity_execution_task = asyncio.create_task(asyncio.sleep(60))
        bot.cache_cleanup_task = asyncio.create_task(asyncio.sleep(60))
        bot.stats_logging_task = asyncio.create_task(asyncio.sleep(60))
        bot.kill_switch_task = asyncio.create_task(asyncio.sleep(60))
        bot.pinnodds_feed.get_stats.return_value.update({
            "total_events": 2, "dropped_events": 1, "drop_rate": 50,
            "active_tasks": 1, "max_concurrent_tasks": 2,
            "semaphore_limit": 2, "semaphore_in_use": 1,
            "semaphore_utilization": 50, "semaphore_wait_count": 1,
        })
        monkeypatch = pytest.MonkeyPatch()
        monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "standby")
        try:
            await bot.shutdown()
        finally:
            monkeypatch.undo()
        bot.executor.stop.assert_awaited_once()
        bot.mapping_pipeline.stop.assert_awaited_once()
        bot.control_plane.stop.assert_awaited_once()
        bot.event_recorder.drain.assert_awaited_once()
        bot.writer_lease.stop.assert_awaited_once()
        bot.ledger.close.assert_awaited_once()

        bot.circuit_breaker.get_stats.return_value.last_failure_time = datetime.now()
        # The logging-only failure timestamp path is covered by a second safe shutdown.
        bot.opportunity_execution_task = bot.cache_cleanup_task = bot.stats_logging_task = bot.kill_switch_task = None
        await bot.shutdown()

    def test_main_entrypoint_replay_and_live_paths(self, monkeypatch, capsys):
        import sys
        import types

        replay_module = types.ModuleType("scripts.replay_events")
        replay_module.replay = AsyncMock()
        monkeypatch.setitem(sys.modules, "scripts.replay_events", replay_module)
        monkeypatch.setattr(main.Config, "OPERATING_MODE", "replay")
        monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
        def run_replay(coro):
            coro.close()
            return {"events": 1}
        monkeypatch.setattr(main.asyncio, "run", run_replay)
        main.main()
        assert '"events": 1' in capsys.readouterr().out

        fake_bot = SimpleNamespace(run=AsyncMock(), request_shutdown=Mock())
        monkeypatch.setattr(main.Config, "OPERATING_MODE", "shadow")
        monkeypatch.setattr(main, "LatencyBot", Mock(return_value=fake_bot))
        registered = {}
        monkeypatch.setattr(main.signal, "signal", lambda sig, handler: registered.setdefault(sig, handler))
        def run_live(coro):
            coro.close()
        monkeypatch.setattr(main.asyncio, "run", run_live)
        main.main()
        registered[main.signal.SIGINT](None, None)
        fake_bot.request_shutdown.assert_called_once()

    def test_main_entrypoint_error_paths(self, monkeypatch):
        monkeypatch.setattr(main.Config, "OPERATING_MODE", "replay")
        monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: ["bad", "worse"]))
        with pytest.raises(SystemExit) as exc:
            main.main()
        assert exc.value.code == 1

        fake_bot = SimpleNamespace(run=AsyncMock(), request_shutdown=Mock())
        monkeypatch.setattr(main.Config, "OPERATING_MODE", "shadow")
        monkeypatch.setattr(main, "LatencyBot", Mock(return_value=fake_bot))
        monkeypatch.setattr(main.signal, "signal", Mock())
        def keyboard(coro):
            coro.close()
            raise KeyboardInterrupt
        monkeypatch.setattr(main.asyncio, "run", keyboard)
        main.main()

        def fatal(coro):
            coro.close()
            raise RuntimeError("fatal")
        monkeypatch.setattr(main.asyncio, "run", fatal)
        with pytest.raises(SystemExit) as exc:
            main.main()
        assert exc.value.code == 1

    @pytest.mark.asyncio
    async def test_shutdown_releases_writer_lease_even_if_capture_drain_fails(self):
        bot = _bot()
        bot.mapping_pipeline._started = True
        bot.writer_lease = SimpleNamespace(stop=AsyncMock())
        bot.event_recorder.drain = AsyncMock(side_effect=RuntimeError("database locked"))
        monkeypatch = pytest.MonkeyPatch()
        monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "standby")
        try:
            with pytest.raises(RuntimeError, match="database locked"):
                await bot.shutdown()
        finally:
            monkeypatch.undo()
        bot.writer_lease.stop.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_quiet_pinnodds_stream_is_not_an_alert_but_a_silent_one_is(self, monkeypatch):
        bot = _bot()
        now = main.time.time()
        monkeypatch.setattr(main.Config, "PINNODDS_STREAM_IDLE_SECONDS", 60)
        bot.pinnodds_feed.connected = True
        # No monitored game moved for 100 s, but keep-alives arrived 5 s ago.
        bot.pinnodds_feed.last_odds_message_at = now - 100
        bot.pinnodds_feed.last_message_at = now - 5
        status = await bot._control_plane_status()
        codes = {item["code"] for item in status["alerts"]}
        assert "pinnodds_stream_silent" not in codes and "feed_staleness" not in codes
        # Signal age is still reported, for information.
        assert status["feeds"]["pinnodds_age_seconds"] == pytest.approx(100, abs=1)
        assert status["metric_values"]["latency_scalp_pinnodds_stream_age_seconds"] == pytest.approx(5, abs=1)

        # Nothing at all for longer than the idle limit: the stream is silent.
        bot.pinnodds_feed.last_message_at = now - 90
        status = await bot._control_plane_status()
        silent = [item for item in status["alerts"] if item["code"] == "pinnodds_stream_silent"]
        assert silent and silent[0]["details"] == pytest.approx(90, abs=1)

    @pytest.mark.asyncio
    async def test_stream_silence_counts_from_feed_start_until_the_first_bytes(self, monkeypatch):
        bot = _bot()
        now = main.time.time()
        monkeypatch.setattr(main.Config, "PINNODDS_STREAM_IDLE_SECONDS", 60)
        bot.pinnodds_feed.last_message_at = None
        bot._pinnodds_started_at = None
        codes = {item["code"] for item in (await bot._control_plane_status())["alerts"]}
        assert "pinnodds_stream_silent" not in codes  # feed not started yet
        bot._pinnodds_started_at = now - 2
        codes = {item["code"] for item in (await bot._control_plane_status())["alerts"]}
        assert "pinnodds_stream_silent" not in codes  # just started
        bot._pinnodds_started_at = now - 61
        codes = {item["code"] for item in (await bot._control_plane_status())["alerts"]}
        assert "pinnodds_stream_silent" in codes  # started, never heard anything


PM = "PM-asset"


def _variant(**values):
    return type("TestConfig", (config.Config,), values)


def _venue(match_result, *, register=PM):
    outcome = SimpleNamespace(name="Mavericks")
    match = SimpleNamespace(game="game", outcomes={"home": outcome, "away": SimpleNamespace(name="Rockets")})
    return SimpleNamespace(
        matcher=SimpleNamespace(match=Mock(return_value=(match, "matched") if match_result else (None, "no_match"))),
        register=AsyncMock(return_value=register),
    )


ODDS = {"id": "ev"}


KALSHI = dict(ticker="KX", fair_prob=.6, kalshi_yes_ask=45, kalshi_yes_bid=44)


POLY = dict(ticker=PM, fair_prob=.6, kalshi_yes_ask=40, kalshi_yes_bid=39)


class TestMainPolymarketRouting:
    """Polymarket wiring and venue routing in the bot orchestrator."""

    def test_polymarket_trading_settings_are_validated(self):
        assert _variant(POLYMARKET_TRADING_ENABLED=False, OPERATING_MODE="live")._validate_polymarket_trading() == []
        assert _variant(POLYMARKET_TRADING_ENABLED=True, OPERATING_MODE="replay")._validate_polymarket_trading() == []
        assert _variant(POLYMARKET_TRADING_ENABLED=True, OPERATING_MODE="shadow")._validate_polymarket_trading() == []
        missing = _variant(POLYMARKET_TRADING_ENABLED=True, OPERATING_MODE="live", POLYMARKET_PRIVATE_KEY=None,
                           POLYMARKET_SESSION_KEY=None)
        assert any("needs POLYMARKET_PRIVATE_KEY or POLYMARKET_SESSION_KEY" in e
                   for e in missing._validate_polymarket_trading())
        placeholder = _variant(POLYMARKET_TRADING_ENABLED=True, OPERATING_MODE="live", POLYMARKET_PRIVATE_KEY="your-key")
        assert any("placeholder" in e for e in placeholder._validate_polymarket_trading())
        errors = _variant(
            POLYMARKET_TRADING_ENABLED=True, OPERATING_MODE="live", POLYMARKET_PRIVATE_KEY="0x" + "1" * 64,
            POLYMARKET_FILL_CONFIRMATION="SOON", POLYMARKET_SETTLE_GRACE_SECONDS=0,
            POLYMARKET_SETTLEMENT_ALERT_SECONDS=float("inf"), POLYMARKET_MAX_GAME_HOURS=-1,
            POLYMARKET_MIN_DAILY_VOLUME_USD=-5,
        )._validate_polymarket_trading()
        assert len(errors) == 5

    def test_trading_wires_polymarket_into_books_index_executor_and_kill_switch(self, monkeypatch):
        bot, instances = _init(monkeypatch)
        assert bot.polymarket is not None and not bot.polymarket.live
        client = main.TradeExecutor.call_args.kwargs["kalshi_client"]
        # Shadow paper trading wraps the routing client; it supplies market data only.
        from src.shadow.paper_exchange import PaperTradingClient
        assert isinstance(client, PaperTradingClient)
        routing = client._real
        assert isinstance(routing, VenueRoutingClient) and routing.kalshi is instances["KalshiAsyncClient"]
        assert bot.orderbook_manager is bot.polymarket.orderbook_manager
        assert bot.market_index is bot.polymarket.market_index
        assert bot.polymarket.trading.latency_tracker is bot.latency_tracker
        assert bot.mapping_pipeline.on_normalized == bot._on_normalized
        assert bot._on_polymarket_book_update in bot.polymarket.stream.books.listeners
        # Latency milestones and competing trades follow Polymarket's market channel too.
        assert bot.latency_tracker.on_polymarket_book_update in bot.polymarket.stream.books.listeners
        assert bot.latency_tracker.on_polymarket_trade in bot.polymarket.stream.books.trade_listeners
        bot.polymarket.trading._api_error("x")
        instances["KillSwitchManager"].record_api_error.assert_called_once()

    def test_observer_shares_the_trading_market_data(self, monkeypatch):
        build = Mock(return_value=SimpleNamespace(on_normalized=Mock()))
        monkeypatch.setattr(main, "build_lag_observer", build)
        bot, _ = _init(monkeypatch, observer=True)
        catalog, stream, matcher = build.call_args.kwargs["market_data"]
        assert catalog is bot.polymarket.catalog and stream is bot.polymarket.stream and matcher is bot.polymarket.matcher

    def test_normalized_events_are_bounded(self):
        bot = _bot()
        bot._normalized_events = main.OrderedDict()
        bot.polymarket_observer = None
        for i in range(5002):
            bot._on_normalized({}, {"event_id": str(i)})
        bot._on_normalized({}, {})
        assert len(bot._normalized_events) == 5000 and "0" not in bot._normalized_events

    def test_polymarket_book_updates_wake_exits_for_indexed_markets(self):
        bot = _bot()
        bot._venue_market_index = SimpleNamespace(get_market_metadata=lambda t: {"ticker": t} if t == PM else None)
        bot.exit_monitor = SimpleNamespace(on_orderbook_update=Mock())
        bot._on_polymarket_book_update("asset")
        bot._on_polymarket_book_update("other")
        bot.exit_monitor.on_orderbook_update.assert_called_once_with(
            {"type": "orderbook_delta", "msg": {"market_ticker": PM}})

    def test_static_risk_context_labels_polymarket_markets(self):
        context = main.LatencyBot._static_risk_context(
            ticker=PM, side="yes", market_metadata={"venue": "polymarket", "event_ticker": "PIN-1",
                                                    "outcome_name": "Mavericks", "title": "Mavericks vs. Rockets"},
            odds_data={}, team_code="Mavericks", outcome_count=2)
        assert context["venue"] == "polymarket" and context["market_label"] == "Mavericks — Mavericks vs. Rockets"
        assert context["event_id"] == "PIN-1"

    @pytest.mark.asyncio
    async def test_fresh_fair_prob_by_venue(self):
        bot = _bot()
        assert await bot._fresh_fair_prob({}, "KX") == .7
        assert await bot._fresh_fair_prob({}, PM) is None  # no role mapped
        bot._ticker_pinnacle_role[PM] = "home"
        bot.mapping_pipeline.normalizer = SimpleNamespace(normalize=AsyncMock(return_value={"fair_home_prob": .55}))
        assert await bot._fresh_fair_prob({}, PM) == .55
        bot.mapping_pipeline.normalizer.normalize.return_value = {"fair_home_prob": 1.2}
        assert await bot._fresh_fair_prob({}, PM) is None
        bot.mapping_pipeline.normalizer.normalize.side_effect = RuntimeError("bad")
        assert await bot._fresh_fair_prob({}, PM) is None

    @pytest.mark.asyncio
    async def test_cross_venue_event_key(self):
        bot = _bot()
        bot._ticker_pinnacle_event = {"KX-A": "ev", PM: "ev", "KX-B": "other"}
        bot.mapping_pipeline.market_index.get_market_metadata = Mock(
            side_effect=lambda t: {"event_ticker": "KXEV"} if t == "KX-A" else {})
        assert bot._cross_venue_event_key("ev") == "KXEV"
        assert bot._cross_venue_event_key("other") == "PIN-other"

    @pytest.mark.asyncio
    async def test_polymarket_candidate_paths(self):
        bot = _bot()
        bot._normalized_events = {"ev": {"event_id": "ev", "fair_home_prob": .6, "fair_away_prob": .4}}
        bot.polymarket = None
        assert await bot._polymarket_candidate(ODDS, "home") is None
        bot.polymarket = _venue(True)
        assert await bot._polymarket_candidate({"id": "missing"}, "home") is None
        bot.polymarket = _venue(False)
        bot._capture_rejection = AsyncMock()
        assert await bot._polymarket_candidate(ODDS, "home") is None
        assert bot._capture_rejection.call_args.args[0] == "polymarket_no_match"
        bot.polymarket = _venue(True)
        bot._validate_entry_orderbook = Mock(return_value=False)
        assert await bot._polymarket_candidate(ODDS, "home") is None
        assert bot._capture_rejection.call_args.args[0] == "polymarket_orderbook_validation"
        assert bot._ticker_pinnacle_event[PM] == "ev" and bot._ticker_pinnacle_role[PM] == "home"
        bot._validate_entry_orderbook = Mock(return_value=True)
        bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(40, None))
        assert await bot._polymarket_candidate(ODDS, "home") is None
        assert bot._capture_rejection.call_args.args[0] == "polymarket_orderbook_missing_prices"
        bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(40, 45))
        candidate = await bot._polymarket_candidate(ODDS, "away")
        assert candidate["ticker"] == PM and candidate["fair_prob"] == .4
        assert candidate["team_name"] == "Rockets" and candidate["outcome_count"] == 2
        bot.polymarket.register.assert_awaited_with("game", bot.polymarket.matcher.match.return_value[0].outcomes["away"],
                                                    event_ticker="PIN-ev")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("candidate,values,expected", [
        (None, {"KX": .08}, ["KX"]),
        (POLY, {"KX": .08, PM: .08}, ["KX"]),
        (POLY, {"KX": .05, PM: .1}, [PM]),
        (POLY, {"KX": .1, PM: .05}, ["KX"]),
        (POLY, {"KX": None, PM: .1}, [PM]),
        (POLY, {"KX": None, PM: None}, []),
    ])
    async def test_routing_selects_one_venue(self, candidate, values, expected):
        bot = _bot()
        bot._polymarket_candidate = AsyncMock(return_value=candidate)
        bot._cap_size_to_liquidity = Mock(return_value=(10, {}))
        bot._execution_value = lambda ticker, *args: (dict(net_per_share=.02, expected_net_dollars=values[ticker])
                                                    if values.get(ticker) is not None else None)
        bot._validate_entry_orderbook = Mock(return_value=True)
        bot._evaluate_opportunity = AsyncMock(return_value=True)
        bot._capture_strategy_evaluation = AsyncMock()
        routed = set()
        await bot._evaluate_routed("home", routed, ODDS, KALSHI)
        assert routed == {"home"}
        assert [call.kwargs["ticker"] for call in bot._evaluate_opportunity.await_args_list] == expected
        if expected:
            await bot._evaluate_routed("home", set(), ODDS, KALSHI)
            assert bot._evaluate_opportunity.await_count == 1  # late resolution cannot buy both

    @pytest.mark.asyncio
    async def test_polymarket_only_evaluation(self):
        bot = _bot()
        bot.polymarket = None
        await bot._evaluate_polymarket_only(ODDS, set())
        bot.polymarket = object()
        bot._polymarket_candidate = AsyncMock(side_effect=[None, POLY])
        bot._select_directional_venue = AsyncMock()
        await bot._evaluate_polymarket_only(ODDS, {"home"})  # away: no candidate
        await bot._evaluate_polymarket_only(ODDS, {"home"})  # a Kalshi position on the game does not block it
        bot._select_directional_venue.assert_awaited_once_with(ODDS, "away", [POLY])

    @pytest.mark.asyncio
    async def test_alert_handler_contains_polymarket_failures(self):
        bot = _bot()
        bot.polymarket = object()
        bot.mapping_pipeline.process = AsyncMock(return_value=None)
        bot._evaluate_polymarket_only = AsyncMock(side_effect=RuntimeError("boom"))
        await bot.handle_odds_update({"id": "ev", "home": "A", "away": "B"})
        bot._evaluate_polymarket_only.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_run_starts_and_shutdown_stops_polymarket(self, monkeypatch):
        bot = _bot()
        bot.polymarket = SimpleNamespace(start=AsyncMock(), stop=AsyncMock())
        bot.mapping_pipeline.sportsmeld_client = SimpleNamespace(close=AsyncMock())
        bot.load_kalshi_markets = AsyncMock()
        for loop in ("_cache_cleanup_loop", "_stats_logging_loop", "_kill_switch_loop",
                     "_restore_exit_monitor_state"):
            setattr(bot, loop, AsyncMock())
        monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "standby")
        # Standby stays alive until shutdown is requested (covered by
        # test_a_standby_opens_no_drop_stream_and_spends_no_rest_budget); this
        # test exercises startup and cleanup, not that wait.
        bot._wait_for_shutdown = AsyncMock()
        await bot.run()
        await asyncio.sleep(0)
        bot.polymarket.start.assert_awaited_once()
        bot.polymarket.stop.assert_awaited_once()
        # The shared SportsMeld client is closed even though the Kalshi pipeline never started.
        bot.mapping_pipeline.sportsmeld_client.close.assert_awaited_once()


RUGBY, VOLLEYBALL, BASKETBALL = 7, 14, 3


# --- Pinnodds REST structure for uncovered sports -------------------------

def _betfair_client(client):
    """Betfair-configured feed: REST only for sports betfair-odds lacks."""
    client.rest_snapshots_enabled = False
    client.rest_snapshot_sport_ids = frozenset({RUGBY, VOLLEYBALL})
    client._outcome_count_provider = lambda _event: None   # betfair-odds has no data
    return client


# --- REST entry verification default -------------------------------------

def _config(mode, requested=None, plan="pro_sse"):
    enabled = config._rest_verification_enabled(requested, mode, plan)
    return type("TestConfig", (config.Config,), {
        "PINNODDS_PLAN": plan,
        "BETFAIR_ODDS_VERIFICATION_MODE": mode,
        "PINNODDS_REST_VERIFICATION_REQUESTED": requested,
        "PINNODDS_REST_VERIFICATION_ENABLED": enabled,
    })


class TestBetfairUncoveredSports:
    """Sports betfair-odds does not carry (rugby, volleyball) run on Pinnodds SSE and REST.

Enforce mode keeps blocking unconfirmed entries in the sports betfair-odds
does carry; for the others there is nothing to confirm against."""

    @pytest.mark.parametrize("sport,expected", [
        (1, True), (6, True), ("3", True),
        (RUGBY, False), (VOLLEYBALL, False), (None, False), ("KXNFL", False), (True, False),
    ])
    def test_covers_sport(self, sport, expected):
        assert covers_sport(sport) is expected

    @pytest.mark.asyncio
    async def test_uncovered_sport_bootstraps_structure_from_pinnodds_rest(self, client):
        client = _betfair_client(client)
        await client._process_sse_data(json.dumps(drop(sport_id=RUGBY)))
        await drain(client)
        client.session.get.assert_awaited_once()
        assert client._event_books["123"]["outcome_count"] == 3   # from the REST snapshot
        assert client.get_stats()["rest_snapshot_sport_ids"] == [RUGBY, VOLLEYBALL]

    @pytest.mark.asyncio
    async def test_covered_sport_stays_off_pinnodds_rest(self, client):
        client = _betfair_client(client)
        await client._process_sse_data(json.dumps(drop(sport_id=BASKETBALL)))
        await drain(client)
        client.session.get.assert_not_awaited()
        assert not client._bootstrap_snapshot(drop(sport_id=BASKETBALL), refresh=True)
        assert await client._fetch_moneyline_snapshot("123") is None
        assert await client._load_snapshot_attempt("123") is False
        assert await client.get_fresh_pipeline_event("123", max_age_seconds=5) is None
        client.session.get.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_rest_policy_follows_the_events_own_sport(self, client):
        client = _betfair_client(client)
        assert client._rest_snapshots_for(RUGBY) and client._rest_snapshots_for(VOLLEYBALL)
        assert not client._rest_snapshots_for(BASKETBALL) and not client._rest_snapshots_for(None)
        assert client._event_sport_id("missing") is None
        client._event_books["9"] = {"sport_id": VOLLEYBALL}
        assert client._event_sport_id("9") == VOLLEYBALL
        with pytest.raises(ValueError):          # the fake board only lists event 123...
            await client._fetch_moneyline_snapshot("9")
        client.session.get.assert_awaited_once()  # ...but REST was requested for volleyball
        client.rest_snapshots_enabled = True                               # no Betfair: every sport
        assert client._rest_snapshots_for(BASKETBALL)

    @pytest.mark.parametrize("mode,requested,covered,expected", [
        ("enforce", None, True, False),     # betfair-odds confirms covered sports
        ("enforce", None, False, True),     # nothing to confirm against: Pinnodds REST instead
        ("enforce", "", False, True),
        ("enforce", "false", False, False), # explicit values apply to every sport
        ("enforce", "true", True, True),
        ("observe", None, True, True),
        ("off", None, False, True),
    ])
    def test_rest_verification_covers_sports_betfair_odds_cannot(self, mode, requested, covered, expected):
        assert _config(mode, requested).pinnodds_rest_verification_for(covered) is expected

    @pytest.mark.parametrize("mode", ["enforce", "observe", "off"])
    @pytest.mark.parametrize("requested", [None, "", "true", "false"])
    @pytest.mark.parametrize("covered", [True, False])
    def test_rest_verification_is_never_used_on_the_stream_plan(self, mode, requested, covered):
        stream = _config(mode, requested, plan="stream")
        assert stream.PINNODDS_REST_VERIFICATION_ENABLED is False
        assert stream.pinnodds_rest_verification_for(covered) is False

    # --- enforcement and refresh policy in the bot ---------------------------

    @pytest.mark.parametrize("sport,expected", [
        (RUGBY, True), (str(VOLLEYBALL), True), (BASKETBALL, False),
        (None, False), ("KXRUGBY", False), (True, False),   # unknown never counts as uncovered
    ])
    def test_only_a_known_uncovered_sport_is_exempt(self, sport, expected):
        assert main.LatencyBot._betfair_uncovered_sport(sport) is expected

    @pytest.mark.parametrize("mode,sport,enforced", [
        ("enforce", BASKETBALL, True), ("enforce", None, True),
        ("enforce", RUGBY, False), ("enforce", VOLLEYBALL, False),
        ("observe", BASKETBALL, False), ("off", BASKETBALL, False),
    ])
    def test_enforcement_applies_only_where_betfair_odds_can_confirm(self, monkeypatch, mode, sport, enforced):
        monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", mode)
        assert main.LatencyBot._betfair_enforced(sport) is enforced

    @pytest.mark.parametrize("key,sport,allowed", [
        (None, BASKETBALL, True), (None, None, True),
        ("betfair", RUGBY, True), ("betfair", BASKETBALL, False), ("betfair", None, False),
    ])
    def test_stale_refresh_policy(self, monkeypatch, key, sport, allowed):
        monkeypatch.setattr(main.Config, "BETFAIR_ODDS_API_KEY", key)
        assert main.LatencyBot._pinnodds_refresh_allowed(sport) is allowed

    @pytest.mark.asyncio
    async def test_uncovered_sport_refreshes_a_stale_signal_from_pinnodds_rest(self, monkeypatch):
        monkeypatch.setattr(main.Config, "BETFAIR_ODDS_API_KEY", "betfair")
        bot = _bot()
        bot.pinnodds_feed.get_latest_pipeline_event = Mock(return_value=None)
        bot.pinnodds_feed.get_fresh_pipeline_event = AsyncMock(return_value=None)
        opportunity = SimpleNamespace(ticker="HOME", execution={
            "pinnacle_event_id": "event", "team_code": "H", "risk_context": {"sport": str(RUGBY)}})
        assert await bot._resolve_fresh_pinnacle_price(opportunity, "yes") is None
        bot.pinnodds_feed.get_fresh_pipeline_event.assert_awaited_once()
