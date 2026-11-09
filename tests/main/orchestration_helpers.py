"""Shared builders for test_orchestration.py (latencyBot orchestration: feeds, venue routing and uncovered sports); other test modules use them too."""
from collections import OrderedDict, defaultdict, deque
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import main
from tests.factories import make_bot
from tests.main.startup_helpers import _replace_components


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


def _assignment():
    return {
        "team_codes": ["H", "A"],
        "team_assignments": {
            "H": {"pinnacle_role": "home", "ticker": "HOME", "fair_prob": .6},
            "A": {"pinnacle_role": "away", "ticker": "AWAY", "fair_prob": .4},
        },
    }


def _init(monkeypatch, *, observer=False):
    instances = _replace_components(monkeypatch)
    monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
    monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
    monkeypatch.setattr(main.Config, "OPERATING_MODE", "shadow")
    monkeypatch.setattr(main.Config, "POLYMARKET_TRADING_ENABLED", True)
    monkeypatch.setattr(main.Config, "POLYMARKET_OBSERVER_ENABLED", observer)
    return main.LatencyBot(), instances
