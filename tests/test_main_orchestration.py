import asyncio
from collections import OrderedDict, defaultdict, deque
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import main
from main import LatencyBot
from src.matching.market_index import StaleCloseTimeError
from src.utils.circuit_breaker import CircuitBreakerOpenError
from tests.factories import make_bot


@pytest.fixture(autouse=True)
def independent_of_saved_betfair_mode(monkeypatch):
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_API_KEY", None)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [None, "missing", "stale", "mapping", "book", "edge", "changed"])
async def test_queued_entry_revalidates_current_signal_and_original_limit(failure):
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


def _bot():
    bot = make_bot()
    bot.strategy_run_id = "run"
    bot.running = True
    bot.kill_switch_trip = None
    bot._pipeline_latencies = deque()
    bot._unmapped_event_count = 0
    bot._ticker_pinnacle_event = {}
    bot._ticker_pinnacle_role = {}
    bot._pending_alerts = OrderedDict()
    bot._reevaluation_tasks = set()
    bot._resolved_venues = {}
    bot._staleness_rejection_count = 0
    bot._orderbook_staleness_rejection_count = 0
    bot._active_alert_codes = set()
    bot._pinnodds_started = False
    bot._control_plane_started = False
    bot._capture_config_snapshot = {}
    bot._opportunity_flush_event = None
    bot.opportunity_execution_task = None
    bot.cache_cleanup_task = None
    bot.kill_switch_task = None
    bot.event_recorder = SimpleNamespace(capture=AsyncMock(), record_session=AsyncMock(), drain=AsyncMock())
    bot.kill_switch = SimpleNamespace(
        record_latency=Mock(), record_unmapped_event=Mock(),
        record_orderbook_check=Mock(), evaluate=Mock(return_value=None),
    )
    metadata = {"close_time_utc": "later", "volume_24h": 100_000, "series_ticker": "KXNFL"}
    index = SimpleNamespace(
        market_metadata={"HOME": metadata, "AWAY": metadata},
        get_market_metadata=Mock(side_effect=lambda ticker: metadata),
        check_market_closing_soon=AsyncMock(return_value=False),
    )
    bot.mapping_pipeline = SimpleNamespace(
        market_index=index, initialize=AsyncMock(), start=AsyncMock(), stop=AsyncMock(),
        process=AsyncMock(), is_match_pending=Mock(return_value=False), duplicate_of=Mock(return_value=None),
        get_stats=AsyncMock(return_value={
            "market_index": {"total_markets": 2, "metrics": {"markets_by_series": {"x": 2}}},
            "matcher": {
                "mapped_events": 1, "resolved": 1, "unmatched": 0, "rejections": {},
                "pending": 0, "hit_rate": "100%", "event_calls": 1, "name_calls": 2,
            },
            "sportsmeld": {"requests": 3, "rate_limited": 0, "retries": 0, "failures": 0},
        }),
        get_fresh_fair_prob_for_ticker=AsyncMock(return_value=.7),
        _started=True, _initialized=True,
    )
    bot.orderbook_manager = SimpleNamespace(
        is_ready=Mock(return_value=True),
        get_best_bid_ask=Mock(return_value=(40, 45)),
        # Deep book: liquidity caps never bind unless a test sets them.
        get_best_bid=Mock(return_value=40), get_depth=Mock(return_value=1000),
        get_orderbook_snapshot=Mock(return_value={"yes": [[40, 100]], "no": [[50, 100]]}),
        pending_resync={}, snapshot_received={"HOME": True}, sequence_gap_count=0,
    )
    bot.orderbook_guard = SimpleNamespace(validate=Mock(return_value=SimpleNamespace(ok=True, reason="ok")))
    bot.fee_calculator = SimpleNamespace(
        adjust_edge_for_fees=Mock(side_effect=lambda edge, **_: edge),
        calculate_profit_after_fees=Mock(return_value=1.0),
        estimate_unrealized_pnl=Mock(return_value=2.0),
    )
    bot.liquidity_filter = Mock()
    bot.position_manager = SimpleNamespace(
        urgent_entry_block_reason=AsyncMock(return_value=None), max_urgent_exit_exposure=100.0,
        set_market_minimum=Mock(), polymarket_dust_within_limit=AsyncMock(return_value=True),
        calculate_position_size=AsyncMock(return_value=2),
        get_all_positions=AsyncMock(return_value=[]),
        get_pending_orders=AsyncMock(return_value=[]),
        get_portfolio_risk_snapshot=AsyncMock(return_value={
            "gross": 0, "netted_loss": 0, "liquidity_adjusted_loss": 0,
            "unresolved_exposure": 0, "settlement_exposure": 0,
            "drawdown": 0, "turnover": 0, "fee_spend": 0,
            "cooldown_remaining_seconds": 0,
        }),
        get_statistics=AsyncMock(return_value={}), daily_pnl=0,
    )
    bot.executor = SimpleNamespace(
        execute_trade=AsyncMock(return_value="order"), block_new_entries=Mock(),
        pause_entries=Mock(), resume_entries=Mock(), operator_kill=AsyncMock(),
        start=AsyncMock(), stop=AsyncMock(), emergency_stop=AsyncMock(return_value={"safe_to_disconnect": True}),
        risk_snapshot=AsyncMock(return_value={}), get_execution_quality_summary=Mock(return_value={
            "suspended": False, "suspension_reason": None,
            "fill_latency_ms": {"p95": 0}, "cancellation_latency_ms": {"p95": 0},
            "expected_vs_realized": {"slippage_cents": {"mean": 0}},
            "markouts_cents": {"1000": {"adverse_selection_rate": 0}},
            "fees": {"mean_absolute_error_dollars": 0},
            "queue_fill_probability": {"probability": 0},
        }),
        last_reconciliation={"status": "completed", "discrepancy_count": 0},
        order_ack_latencies_ms=[], order_rejection_times=[], order_rejection_count=0,
        fill_mismatch_count=0, persistence_failure_count=0,
        trading_mode=Mock(return_value="active"),
        _log_background_task_result=lambda _: None,
    )
    bot.exit_monitor = SimpleNamespace(
        urgent_exit_status=Mock(return_value=None),
        position_targets={}, pending_exit_orders={}, running=True,
        register_reconciled_state=Mock(return_value={"positions": 0, "pending_exits": 0}),
        register_reconciled_position=Mock(), _position_key=lambda t, s: f"{t}:{s}",
        start=AsyncMock(), stop=AsyncMock(), get_statistics=Mock(return_value={"exits_by_reason": {}}),
    )
    bot.kalshi_client = SimpleNamespace(
        subscribe_orderbook=AsyncMock(), subscribe_orders=AsyncMock(), subscribe_fills=AsyncMock(),
        connect=AsyncMock(), close=AsyncMock(), connected=True,
        stream_ws=SimpleNamespace(running=True, websocket=object()), auth_error_count=0,
    )
    bot.pinnodds_feed = SimpleNamespace(
        close=AsyncMock(), run=AsyncMock(), on_odds_update=Mock(), connected=True,
        last_odds_message_at=None, get_latest_pipeline_event=Mock(return_value={"id": "event"}),
        get_fresh_pipeline_event=AsyncMock(return_value=None),
        get_stats=Mock(return_value=defaultdict(int)),
    )
    bot.circuit_breaker = SimpleNamespace(call=AsyncMock(), get_stats=Mock(return_value=SimpleNamespace(
        total_calls=0, successful_calls=0, failed_calls=0, rejected_calls=0,
        times_opened=0, times_closed=0, current_state="closed", last_failure_time=None,
    )))
    bot.opportunity_scorer = None
    bot.writer_lease = None
    bot.control_plane = None
    bot.exchange_lifecycle = SimpleNamespace(
        prepare=AsyncMock(), activate=AsyncMock(), stop=AsyncMock(),
        force_exit_only=Mock(),
        snapshot=Mock(return_value={"state": "TRADING"}),
    )
    bot.ledger = SimpleNamespace(initialize=AsyncMock(), close=AsyncMock(),
                                 fill_counts_by_order=AsyncMock(return_value={}),
                                 realized_pnl_total=AsyncMock(return_value=0))
    bot.pinnodds_feed.verify_rest_event = AsyncMock(side_effect=lambda event, **_: {
        **event, 'source': 'pinnodds_rest_verification', "source_updated_at": None, "observation_received_at": main.time.time(),
        "observation_monotonic": main.time.monotonic(), "board_age_seconds": 0,
        "request_duration_seconds": .01,
    })
    # Handler tests isolate downstream admission; routing eligibility has its
    # own tests using the real preview method.
    async def routing_preview(candidate, odds):
        value = bot._execution_value(
            candidate['ticker'], candidate['fair_prob'], candidate['kalshi_yes_ask'],
            bot.orderbook_manager.get_best_bid(candidate['ticker'], 'yes'), 2, odds)
        if value and value['net_per_share'] >= main.Config.MIN_PROFIT_AFTER_FEES:
            return {'ticker': candidate['ticker'], 'execution_value': value}
        return None
    bot._routing_candidate_value = AsyncMock(side_effect=routing_preview)
    return bot


@pytest.mark.asyncio
@pytest.mark.parametrize("refresh_result", [None, {"id": "event"}])
async def test_prebuy_verifies_refreshed_signal_before_accepting_entry(refresh_result):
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
async def test_small_orchestration_helpers_cover_success_and_failure_paths():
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
async def test_load_markets_batches_subscriptions_and_handles_empty_and_error(monkeypatch):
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


def _assignment():
    return {
        "team_codes": ["H", "A"],
        "team_assignments": {
            "H": {"pinnacle_role": "home", "ticker": "HOME", "fair_prob": .6},
            "A": {"pinnacle_role": "away", "ticker": "AWAY", "fair_prob": .4},
        },
    }


@pytest.mark.asyncio
async def test_handle_odds_update_happy_path_evaluates_both_teams():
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
async def test_handle_odds_update_rejection_paths(monkeypatch, mode):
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


def test_orderbook_validation_and_mark_helpers():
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
async def test_capture_queue_and_fresh_price_helpers():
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
async def test_evaluate_opportunity_executes_only_profitable_yes(monkeypatch):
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
async def test_evaluate_opportunity_rejections(monkeypatch, mode):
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
async def test_evaluate_opportunity_scoring_paths(monkeypatch, score_mode):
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
async def test_profitable_no_is_never_scored_or_queued(monkeypatch, score_mode):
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
async def test_revalidate_selective_opportunity_paths(monkeypatch, mode):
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
async def test_live_fair_value_requires_fresh_valid_probability(event_id, event, fair_prob, side, expected):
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
async def test_flush_selective_opportunities_filters_and_executes():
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
async def test_background_loops_cover_work_cancel_and_error(monkeypatch):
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
async def test_background_loop_timeout_error_and_cancellation_paths(monkeypatch):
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
async def test_position_kill_switch_restore_and_percentiles():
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
async def test_control_plane_status_reports_readiness_alerts_and_lease(monkeypatch):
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


def test_request_shutdown_before_event_loop_and_duplicate_request():
    bot = _bot()
    bot.request_shutdown()
    assert not bot.running
    bot.executor.block_new_entries.assert_called_once()
    bot.request_shutdown()
    bot.executor.block_new_entries.assert_called_once()


@pytest.mark.asyncio
async def test_kill_switch_duplicate_and_selective_loop_cancellation(monkeypatch):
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
async def test_run_success_standby_and_early_shutdown(monkeypatch):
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
async def test_run_handles_startup_failures(monkeypatch, failure):
    bot = _bot()
    bot.shutdown = AsyncMock()
    bot.ledger.initialize.side_effect = failure
    await bot.run()
    bot.shutdown.assert_awaited_once()


@pytest.mark.asyncio
async def test_resolve_shutdown_exposure_registers_and_starts_monitor(monkeypatch):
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
async def test_shutdown_standby_stops_all_optional_resources():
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


def test_main_entrypoint_replay_and_live_paths(monkeypatch, capsys):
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


def test_main_entrypoint_error_paths(monkeypatch):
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
async def test_shutdown_releases_writer_lease_even_if_capture_drain_fails():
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
async def test_quiet_pinnodds_stream_is_not_an_alert_but_a_silent_one_is(monkeypatch):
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
async def test_stream_silence_counts_from_feed_start_until_the_first_bytes(monkeypatch):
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
