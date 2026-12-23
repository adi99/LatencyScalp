"""Main entry point for Kalshi latency sports bot."""

import asyncio
import contextvars
import hashlib
import json
import math
import os
import shutil
import signal
import sys
import time
import uuid
from collections import OrderedDict
from dataclasses import asdict
from pathlib import Path
from typing import Dict, Any, Optional
from urllib.parse import urlparse

from config import Config
from src.dashboard.exposure import exit_evidence
from src.kalshi.async_client import KalshiAsyncClient
from src.kalshi.websocket import KalshiOrderbookManager
from src.pinnacle.limits import pinnacle_stake_limit
from src.pinnacle.nvp import NvpMoveTracker
from src.pinnacle.health import PLANS as PINNODDS_PLANS, PinnoddsHealthMonitor, PinnoddsRestBudget
from src.pinnacle.account import detect_plan
from src.betfair_odds.account import detect_betfair_plan
from src.utils.provider_errors import ProviderErrorLog
from src.pinnacle.sport_board import PinnoddsSportBoard, VOLLEYBALL_SPORT_ID, board_runs_on
from src.pinnacle.sports import resolve_pinnodds_sports
from src.pinnacle.sse import PinnoddsSSEClient
from src.pinnacle.ws_observer import PinnoddsWSObserver
from src.betfair_odds import BetfairOddsFeed, BetfairOddsVerifier
from src.betfair_odds.observer import BetfairTimingObserver
from src.matching.sports import ESPORTS_SPORT_ID, PINNODDS_SPORTS
from src.matching.pipeline import MarketMappingPipeline, PipelineConfig
from src.matching.market_index import StaleCloseTimeError
from src.strategy.position_manager import PositionManager
from src.strategy.entry_drop import drop_percent
from src.strategy.executor import TradeExecutor
from src.strategy.exit_monitor import PositionExitMonitor
from src.strategy.opportunity_scorer import OpportunityScorer
from src.strategy.latency_tracker import LatencyTracker, alert_context, ask_depth, timestamp
from src.strategy.lifecycle import ExchangeLifecycleSupervisor
from src.strategy.settlement import KalshiSettlements, SettlementMonitor
from src.strategy.portfolio_risk import PortfolioRiskEngine, PortfolioRiskLimits
from src.storage import DatabaseLeaderLease, LeaseUnavailable, TransactionalLedger
from src.storage.sqlite import sqlite_database_path
from src.replay import DeterministicEventRecorder, configuration_fingerprint, git_commit_sha
from src.utils.logger import get_logger, register_secrets, set_log_context, logging_stats, shutdown_logging
from src.utils.runtime_timing import EventLoopLag
from src.utils.circuit_breaker import CircuitBreaker, CircuitBreakerConfig, CircuitBreakerOpenError
from src.utils.kill_switch import KillSwitchConfig, KillSwitchManager, in_kalshi_weekly_maintenance
from src.utils.orderbook_guard import OrderbookGuard, executable_buy_depth
from src.utils.health_check import ControlPlaneServer

logger = get_logger(__name__, log_file=Config.LOG_FILE, level=Config.LOG_LEVEL)

# Alerts kept while their game's SportsMeld match is pending (one per game).
MAX_PENDING_ALERTS = 5000


# Telemetry only: entries and exits never read the cached latency report.
LATENCY_REPORT_TTL_SECONDS = 5.0

# Sport of the alert being evaluated, so every strategy evaluation captured
# while evaluating it can be filtered by sport in the dashboard.
_EVALUATION_SPORT: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar('evaluation_sport', default=None)
_EVALUATION_ALERT_ID: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar('evaluation_alert_id', default=None)


class LatencyBot:
    """Main bot orchestrator."""

    # Esports only. A Pinnacle game silent for GAP seconds, then alerting again,
    # has reopened (a break between maps, a suspension). Its first prices can
    # still carry the view from before the break while Kalshi has moved on: one
    # CS2 entry 10 s into a new map bought at a fair value 18c above Kalshi and
    # lost that map. Entries wait until alerts have flowed for BLOCK seconds
    # without a pause of STEADY seconds: a lone alert during the break must not
    # use the wait up before the map starts. MAX seconds bounds the whole wait.
    # Other sports have no maps, and there the first alert after a quiet spell
    # is a tradeable move. All fixed.
    PINNACLE_REOPEN_GAP_SECONDS = 300.0
    PINNACLE_REOPEN_ENTRY_BLOCK_SECONDS = 120.0
    PINNACLE_REOPEN_STEADY_SECONDS = 60.0
    PINNACLE_REOPEN_MAX_SECONDS = 1200.0
    # How often a held game's Pinnacle price is re-read over REST. Every exit
    # check shares that copy, so book updates never multiply the requests.
    HELD_PRICE_REFRESH_SECONDS = 1.0
    
    def __init__(self):
        """Initialize bot components."""
        register_secrets(
            Config.KALSHI_API_KEY_ID,
            Config.KALSHI_PRIVATE_KEY_PATH,
            Config.PINNODDS_API_KEY,
            Config.SPORTSMELD_API_KEY,
            Config.BETFAIR_ODDS_API_KEY,
            Config.CONTROL_PLANE_TOKEN,
            Config.LEDGER_DATABASE_URL,
        )
        logger.info("Initializing Kalshi Latency Bot...")
        self.strategy_run_id = str(uuid.uuid4())
        set_log_context(strategy_run_id=self.strategy_run_id)

        # The key's plan sets the REST budget, /health cadence, REST
        # verification and volleyball, so read it before anything uses it.
        plan_errors = []
        if (Config.OPERATING_MODE != "replay" and Config.PINNODDS_PLAN_DETECTION
                and Config.PINNODDS_API_KEY):
            parsed = urlparse(Config.PINNODDS_SSE_URL)
            plan_errors, plan_warnings = Config.apply_pinnodds_plan_detection(
                detect_plan(f"{parsed.scheme}://{parsed.netloc}", Config.PINNODDS_API_KEY))
            for warning in plan_warnings:
                logger.warning(warning)
            if Config.PINNODDS_PLAN_SOURCE == "detected":
                logger.info("Pinnodds plan detected from the account: %s", Config.PINNODDS_PLAN)

        # Validate configuration
        errors = plan_errors + Config.validate()
        if errors:
            if os.getenv('LATENCYSCALP_PROCESS_INSTANCE'):
                os.environ['LATENCYSCALP_STARTUP_ERRORS'] = json.dumps(errors[:20])
            logger.error("Configuration errors:")
            for error in errors:
                logger.error(f"  - {error}")
            sys.exit(1)

        Config.print_config()

        self.ledger = TransactionalLedger(Config.LEDGER_DATABASE_URL)
        config_version, config_snapshot = configuration_fingerprint(Config)
        self._capture_config_snapshot = config_snapshot
        self.event_recorder = DeterministicEventRecorder(
            self.ledger,
            capture_session_id=(Config.REPLAY_CAPTURE_SESSION_ID or self.strategy_run_id),
            config_version=config_version,
            code_commit_sha=git_commit_sha(Path(__file__).resolve().parent),
            enabled=(
                Config.EVENT_CAPTURE_ENABLED
                and Config.INSTANCE_ROLE == "writer"
                and Config.OPERATING_MODE != "replay"
            ),
        )
        lease_scope = (
            Config.WRITER_LEASE_KEY
            or hashlib.sha256(
                (
                    f"{Config.KALSHI_BASE_URL}|{Config.KALSHI_API_KEY_ID}|"
                    f"{Config.KALSHI_SUBACCOUNT}"
                ).encode("utf-8")
            ).hexdigest()[:32]
        )
        self.writer_lease = (
            DatabaseLeaderLease(
                self.ledger,
                lease_key=f"kalshi-account:{lease_scope}",
                owner_id=self.strategy_run_id,
                ttl_seconds=Config.WRITER_LEASE_TTL_SECONDS,
                renew_interval_seconds=Config.WRITER_LEASE_RENEW_INTERVAL_SECONDS,
                on_lost=self._on_writer_lease_lost,
                on_regained=self._on_writer_lease_regained,
            )
            if Config.INSTANCE_ROLE == "writer" and Config.OPERATING_MODE != "replay"
            else None
        )
        
        # Orderbook manager for maintaining local orderbook state
        self.orderbook_manager = KalshiOrderbookManager()
        
        # Initialize Kalshi async client (official SDK with async support)
        # Pass orderbook_manager so WebSocket updates are automatically fed into it
        self.kalshi_client = KalshiAsyncClient(
            base_url=Config.KALSHI_BASE_URL,
            ws_url=Config.KALSHI_WS_URL,
            key_id=Config.KALSHI_API_KEY_ID,
            private_key_path=Config.KALSHI_PRIVATE_KEY_PATH,
            read_rate_limit=Config.KALSHI_READ_RATE_LIMIT,
            write_rate_limit=Config.KALSHI_WRITE_RATE_LIMIT,
            read_token_capacity=Config.KALSHI_READ_TOKEN_CAPACITY,
            write_token_capacity=Config.KALSHI_WRITE_TOKEN_CAPACITY,
            rest_connect_timeout_seconds=Config.KALSHI_REST_CONNECT_TIMEOUT_SECONDS,
            rest_request_timeout_seconds=Config.KALSHI_REST_REQUEST_TIMEOUT_SECONDS,
            rest_operation_timeout_seconds=Config.KALSHI_REST_OPERATION_TIMEOUT_SECONDS,
            orderbook_manager=self.orderbook_manager,
            subaccount=Config.KALSHI_SUBACCOUNT,
            order_group_id=Config.KALSHI_ORDER_GROUP_ID,
            event_recorder=self.event_recorder,
            capture_orderbooks=Config.KALSHI_ORDERBOOK_CAPTURE_ENABLED,
        )
        
        logger.info("Pinnodds SSE feed enabled")
        # Every Pinnodds REST call shares the plan's request allowance. On Stream
        # it is spent on live sport boards;
        # Pro + SSE and Scale also use backfill, snapshots and entry verification.
        pinnodds_plan = PINNODDS_PLANS[Config.PINNODDS_PLAN]
        self.pinnodds_rest_budget = PinnoddsRestBudget(pinnodds_plan)
        boards_only = pinnodds_plan.rest_boards_only
        # Latest Pinnodds failures (stream, snapshots, /health, volleyball
        # board), explained for the dashboard.
        self.pinnodds_errors = ProviderErrorLog("pinnodds")
        self.pinnodds_sports, dropped_sports = Config.pinnodds_sports_to_monitor()
        if dropped_sports:
            logger.warning(
                "Not monitoring %s on the Pinnodds %s plan: volleyball alerts arrive under "
                "sport 10 \"Other\" and need the live volleyball board (a REST request per "
                "refresh) to tell them from handball. Use PINNODDS_PLAN=pro_sse or scale to trade it.",
                ", ".join(dropped_sports), Config.PINNODDS_PLAN,
            )
        parsed_sse_url = urlparse(Config.PINNODDS_SSE_URL)
        pinnodds_base_url = f"{parsed_sse_url.scheme}://{parsed_sse_url.netloc}"
        monitored_sport_ids = resolve_pinnodds_sports(self.pinnodds_sports)

        def sport_board(sport_id: int) -> PinnoddsSportBoard:
            # Stream: refreshed at startup, then only when an alert names an
            # event the board does not list; never on a schedule.
            return PinnoddsSportBoard(
                base_url=pinnodds_base_url,
                api_key=Config.PINNODDS_API_KEY or "",
                budget=self.pinnodds_rest_budget,
                sport_id=sport_id,
                refresh_seconds=None if boards_only else Config.PINNODDS_VOLLEYBALL_BOARD_REFRESH_SECONDS,
                min_refresh_gap_seconds=(Config.PINNODDS_STREAM_BOARD_MIN_GAP_SECONDS if boards_only
                                         else 10.0),
                errors=self.pinnodds_errors,
            )

        # Live boards tell how many outcomes each live event has (Stream only:
        # the other plans read that from per-event snapshots). Soccer drops
        # carry their own three-way no-vig price.
        self.pinnodds_structure_boards: Dict[int, PinnoddsSportBoard] = {}
        if Config.OPERATING_MODE != "replay" and boards_only:
            for sport_id in monitored_sport_ids:
                if sport_id in (1, 10):  # soccer; "Other" (resolved via the volleyball board)
                    continue
                self.pinnodds_structure_boards[sport_id] = sport_board(sport_id)
        # The live volleyball board also tells volleyball apart in sport 10
        # "Other" alerts, which carry no sub-sport. Not used when replaying.
        self.pinnodds_sport_board = None
        if (Config.OPERATING_MODE != "replay" and board_runs_on(Config.PINNODDS_PLAN)
                and VOLLEYBALL_SPORT_ID in monitored_sport_ids):
            self.pinnodds_sport_board = (self.pinnodds_structure_boards.get(VOLLEYBALL_SPORT_ID)
                                         or sport_board(VOLLEYBALL_SPORT_ID))
        self.pinnodds_boards = list({id(board): board for board in (
            *self.pinnodds_structure_boards.values(),
            *([self.pinnodds_sport_board] if self.pinnodds_sport_board else []),
        )}.values())
        self.pinnodds_feed = PinnoddsSSEClient(
            sse_url=Config.PINNODDS_SSE_URL,
            api_key=Config.PINNODDS_API_KEY,
            max_concurrent_tasks=Config.PINNODDS_MAX_CONCURRENT_TASKS,
            max_concurrent_callbacks=Config.PINNODDS_MAX_CONCURRENT_CALLBACKS,
            drop_book_coherence_seconds=Config.PINNODDS_DROP_BOOK_COHERENCE_SECONDS,
            source_max_age_seconds=Config.PINNODDS_STALENESS_SECONDS,
            stream_idle_seconds=Config.PINNODDS_STREAM_IDLE_SECONDS,
            connect_timeout_seconds=Config.PINNODDS_CONNECT_TIMEOUT_SECONDS,
            sport_board=self.pinnodds_sport_board,
            errors=self.pinnodds_errors,
            snapshot_min_interval_seconds=Config.PINNODDS_SNAPSHOT_MIN_INTERVAL_SECONDS,
            snapshot_retry_delay_seconds=Config.PINNODDS_SNAPSHOT_RETRY_DELAY_SECONDS,
            # Stream: event structure comes from live boards, never per-event snapshots.
            rest_snapshots_enabled=not boards_only,
            outcome_count_provider=self._event_outcome_count,
            rest_budget=self.pinnodds_rest_budget,
            backfill_enabled=not boards_only,
            bootstrap_max_age_seconds=Config.entry_reference_max_age(),
        )
        self.pinnodds_feed.drop_activity = (
            lambda event_id, sport_id: self._note_pinnacle_activity({'id': event_id, 'sport_id': sport_id}))
        # The drop stream has no freshness signal of its own; Pinnodds /health
        # says whether the live feed behind it is current
        # (https://pinnodds.com/docs#staleness). Disabled for replay and Stream.
        self.pinnodds_health = None
        if Config.OPERATING_MODE != "replay" and not boards_only:
            self.pinnodds_health = PinnoddsHealthMonitor(
                base_url=pinnodds_base_url,
                api_key=Config.PINNODDS_API_KEY or "",
                budget=self.pinnodds_rest_budget,
                max_write_age_seconds=Config.PINNODDS_STALENESS_SECONDS,
                evidence_ttl_seconds=Config.PINNODDS_HEALTH_EVIDENCE_TTL_SECONDS,
                data_silence_seconds=self.pinnodds_feed.data_silence_seconds,
                silence_threshold_seconds=Config.PINNODDS_DATA_SILENCE_SECONDS,
                errors=self.pinnodds_errors,
            )
        
        # Betfair measures price timing in the background.
        self.betfair_odds_feed = None
        self.betfair_odds_verifier = None
        self.betfair_odds_plan = None
        observer_errors = Config._validate_betfair_odds()
        if observer_errors:
            logger.warning("Betfair timing observer unavailable: %s", ", ".join(observer_errors))
        observe = (not observer_errors and Config.BETFAIR_ODDS_VERIFICATION_MODE == "observe"
                   and Config.OPERATING_MODE != "replay" and Config.INSTANCE_ROLE != "standby"
                   and self.event_recorder.enabled)
        if observe and Config.BETFAIR_ODDS_PLAN_DETECTION:
            # A key without WebSocket access cannot feed the observer; say so
            # once rather than reconnecting into the same refusal.
            ws_endpoint = urlparse(Config.BETFAIR_ODDS_WS_URL)
            self.betfair_odds_plan = detect_betfair_plan(
                f"{'https' if ws_endpoint.scheme == 'wss' else 'http'}://{ws_endpoint.netloc}",
                Config.BETFAIR_ODDS_API_KEY)
            if self.betfair_odds_plan is None:
                logger.warning("Could not read the betfair-odds plan; starting the timing observer anyway")
            elif self.betfair_odds_plan.usable:
                logger.info("betfair-odds plan detected: %s", self.betfair_odds_plan.label)
            else:
                logger.warning("Betfair timing observer unavailable: %s", self.betfair_odds_plan.reason)
                observe = False
        if observe:
            from src.betfair_odds.verifier import BETFAIR_ODDS_SPORTS
            self.betfair_odds_feed = BetfairOddsFeed(
                api_key=Config.BETFAIR_ODDS_API_KEY, ws_url=Config.BETFAIR_ODDS_WS_URL,
                mode=Config.BETFAIR_ODDS_WS_MODE,
                max_message_bytes=Config.BETFAIR_ODDS_MAX_MESSAGE_BYTES,
                sports=[BETFAIR_ODDS_SPORTS[sport_id] for sport_id in monitored_sport_ids
                        if sport_id in BETFAIR_ODDS_SPORTS],
            )
            self.betfair_odds_verifier = BetfairOddsVerifier(
                self.betfair_odds_feed, min_edge=Config.BETFAIR_ODDS_MIN_EDGE,
                min_liquidity=Config.BETFAIR_ODDS_MIN_LIQUIDITY,
                max_spread=Config.BETFAIR_ODDS_MAX_SPREAD,
                start_tolerance_minutes=Config.BETFAIR_ODDS_START_TOLERANCE_MINUTES,
                max_age_seconds=Config.BETFAIR_ODDS_MAX_AGE_SECONDS,
                max_quote_age_seconds=Config.BETFAIR_ODDS_MAX_QUOTE_AGE_SECONDS,
                commission_rate=Config.BETFAIR_ODDS_COMMISSION_RATE,
                suspension_confirmation=False,
            )
            logger.info("Odds sources: Pinnodds trading with Betfair timing observation")
        else:
            logger.info("Odds sources: Pinnodds trading")

        # Initialize market mapping pipeline (Kalshi index, normalizer, SportsMeld)
        mapping_config = PipelineConfig(
            devig_method=Config.DEVIG_METHOD,
            devig_method_three_way=Config.DEVIG_METHOD_THREE_WAY,
            devig_check_method_three_way=(None if Config.DEVIG_CHECK_METHOD_THREE_WAY == "off"
                                          else Config.DEVIG_CHECK_METHOD_THREE_WAY),
            min_overround=Config.MIN_PINNACLE_OVERROUND,
            max_overround=Config.MAX_PINNACLE_OVERROUND,
            sportsmeld_api_key=Config.SPORTSMELD_API_KEY,
            sportsmeld_base_url=Config.SPORTSMELD_BASE_URL,
            sportsmeld_requests_per_second=Config.SPORTSMELD_REQUESTS_PER_SECOND,
            sportsmeld_max_events_per_source=Config.SPORTSMELD_MAX_EVENTS_PER_SOURCE,
            sportsmeld_timeout_seconds=Config.SPORTSMELD_TIMEOUT_SECONDS,
            sportsmeld_batch_interval_seconds=Config.SPORTSMELD_BATCH_INTERVAL_SECONDS,
            index_refresh_seconds=Config.KALSHI_MARKET_INDEX_REFRESH_SECONDS,
            volume_refresh_seconds=Config.MARKET_VOLUME_REFRESH_SECONDS,
            esports_team_aliases_file=Config.ESPORTS_TEAM_ALIASES_FILE,
            # Only monitored sports' Kalshi books: an unmonitored sport's
            # markets get no Pinnacle alerts, so they could never be entered.
            sports=tuple(self.pinnodds_sports),
            market_horizon_hours=Config.KALSHI_MARKET_HORIZON_HOURS,
        )
        self.mapping_pipeline = MarketMappingPipeline(
            kalshi_client=self.kalshi_client,
            config=mapping_config
        )

        # Pinnacle event id -> latest alert skipped while SportsMeld was
        # matching that game; evaluated the moment the match lands.
        self._pending_alerts: OrderedDict = OrderedDict()
        self._reevaluation_tasks: set = set()
        self._shutdown_requested = False
        # One operator exit at a time; repeated requests are deduplicated by id.
        self._position_exit_lock = asyncio.Lock()
        self._position_exit_requests: Dict[str, Any] = {}
        self.stats_logging_task: Optional[asyncio.Task] = None

        # Initialize circuit breaker for market mapping pipeline
        circuit_config = CircuitBreakerConfig(
            failure_threshold=Config.CIRCUIT_BREAKER_FAILURE_THRESHOLD,
            success_threshold=Config.CIRCUIT_BREAKER_SUCCESS_THRESHOLD,
            timeout_seconds=Config.CIRCUIT_BREAKER_TIMEOUT_SECONDS,
            window_seconds=Config.CIRCUIT_BREAKER_WINDOW_SECONDS,
            half_open_max_calls=3
        )
        
        self.circuit_breaker = CircuitBreaker(
            name="market_mapping_pipeline",
            config=circuit_config,
            on_open=self._on_circuit_open,
            on_close=self._on_circuit_close,
            on_half_open=self._on_circuit_half_open
        )
        
        self.portfolio_risk = PortfolioRiskEngine(
            PortfolioRiskLimits(
                max_event_exposure=Config.MAX_EVENT_EXPOSURE,
                max_sport_exposure=Config.MAX_SPORT_EXPOSURE,
                max_league_exposure=Config.MAX_LEAGUE_EXPOSURE,
                max_start_bucket_exposure=Config.MAX_START_BUCKET_EXPOSURE,
                max_correlated_exposure=Config.MAX_CORRELATED_EXPOSURE,
                max_liquidity_adjusted_loss=Config.MAX_LIQUIDITY_ADJUSTED_LOSS,
                max_settlement_exposure=Config.MAX_SETTLEMENT_EXPOSURE,
                max_unresolved_exposure=Config.MAX_UNRESOLVED_EXPOSURE,
                max_turnover=Config.MAX_TURNOVER_DOLLARS,
                max_fee_budget=Config.MAX_FEE_BUDGET_DOLLARS,
                turnover_window_seconds=Config.TURNOVER_WINDOW_SECONDS,
                volatility_target=Config.VOLATILITY_TARGET,
                minimum_size_multiplier=Config.MIN_POSITION_SIZE_MULTIPLIER,
                max_drawdown=Config.MAX_PORTFOLIO_DRAWDOWN,
                drawdown_floor_multiplier=Config.DRAWDOWN_FLOOR_MULTIPLIER,
                consecutive_loss_limit=Config.CONSECUTIVE_LOSS_LIMIT,
                cooldown_seconds=Config.CONSECUTIVE_LOSS_COOLDOWN_SECONDS,
                default_strategy_budget=Config.DEFAULT_STRATEGY_CAPITAL_BUDGET,
            ),
            strategy_budgets=Config.STRATEGY_CAPITAL_BUDGETS,
        )
        # The bankroll is available cash, updated on every balance read. When
        # orders are sent it starts at zero, so nothing is sized against money
        # that has not been read; shadow and replay start from the paper value.
        self.position_manager = PositionManager(
            max_total_exposure=0.0 if Config.SUBMISSIONS_ENABLED else Config.MAX_TOTAL_EXPOSURE,
            max_correlated_exposure=Config.MAX_CORRELATED_EXPOSURE,
            portfolio_risk=self.portfolio_risk,
            max_urgent_exit_exposure=Config.MAX_URGENT_EXIT_EXPOSURE,
            fee_coefficient=Config.KALSHI_FEE_COEFFICIENT,
            max_entry_bankroll_fraction=Config.MAX_ENTRY_BANKROLL_FRACTION,
            fixed_entry_cash_fraction=(Config.FIXED_ENTRY_CASH_FRACTION
                                       if Config.ENTRY_SIZING_MODE == 'fixed_cash_percent' else None),
            kelly_divisor=Config.KELLY_SIZING_MODES.get(Config.ENTRY_SIZING_MODE, 4),
        )
        
        # Initialize liquidity filter and fee calculator
        from src.utils.liquidity_filter import LiquidityFilter, FeeCalculator
        self.liquidity_filter = LiquidityFilter(
            min_daily_volume=Config.MIN_DAILY_VOLUME,
            min_orderbook_depth=Config.MIN_ORDERBOOK_DEPTH,
            min_spread_levels=Config.MIN_SPREAD_LEVELS,
            max_bid_ask_spread=Config.MAX_BID_ASK_SPREAD
        )
        self.fee_calculator = FeeCalculator(
            fee_coefficient=Config.KALSHI_FEE_COEFFICIENT,  # Use parabolic formula coefficient
            min_fee=Config.KALSHI_MIN_FEE,
            max_fee=Config.KALSHI_MAX_FEE,
            fee_free_min_price=Config.KALSHI_FEE_FREE_MIN_PRICE,
            fee_free_max_price=Config.KALSHI_FEE_FREE_MAX_PRICE,
            min_profit_after_fees=Config.MIN_PROFIT_AFTER_FEES,
            maker_fee_coefficient=Config.KALSHI_MAKER_FEE_COEFFICIENT,
            fee_precision=Config.KALSHI_FEE_PRECISION_DOLLARS,
            fee_lookup=self.market_index.get_market_fee,
        )
        # Keep orders within shard cash at the market's own, rounded entry fee.
        fee_calculator = self.fee_calculator
        self.position_manager.order_fee = (
            lambda ticker, price, size: fee_calculator.order_fee(size, price, ticker=ticker))
        self.orderbook_guard = OrderbookGuard(
            max_age_seconds=Config.ORDERBOOK_STALENESS_SECONDS,
            max_spread_dollars=Config.MAX_BID_ASK_SPREAD,
            min_depth=Config.MIN_ORDERBOOK_DEPTH,
            market_close_buffer_seconds=Config.MARKET_STALENESS_BUFFER_SECONDS,
            market_index=self.market_index
        )
        
        executor_client = self.kalshi_client
        # Shadow paper trading: the executor runs its live path against a
        # paper exchange; the real clients are used for market data only.
        self.paper_exchange = None
        self.paper_bankroll = None
        self.paper_latency = None
        self._paper_bankroll_task = None
        if Config.PAPER_TRADING:
            from src.shadow.paper_exchange import PaperExchange, PaperTradingClient
            from src.shadow.recorded_latency import resolve_paper_latency
            # Fixed for the run: a percentile of the newest live run's measured
            # acks on this machine, or the configured value without enough.
            self.paper_latency = resolve_paper_latency(
                configured_ms=Config.SHADOW_KALSHI_LATENCY_MS,
                ledger_url=Config.LIVE_LEDGER_DATABASE_URL,
                percentile=Config.SHADOW_LATENCY_PERCENTILE,
            )
            self.paper_exchange = PaperExchange(
                self.orderbook_manager, fee_calculator=self.fee_calculator,
                latency_seconds=self._paper_latency_seconds,
                latency_jitter=Config.SHADOW_LATENCY_JITTER,
                max_book_age_seconds=Config.ORDERBOOK_STALENESS_SECONDS,
            )
            executor_client = PaperTradingClient(executor_client, self.paper_exchange)
        self.executor = TradeExecutor(
            kalshi_client=executor_client,
            position_manager=self.position_manager,
            submissions_enabled=Config.SUBMISSIONS_ENABLED,
            paper_trading=Config.PAPER_TRADING,
            use_batch=False,  # Set to True to enable batch order execution
            ledger=self.ledger,
            max_concurrent_orders=Config.MAX_OPEN_ORDER_COUNT,
            entry_submission_concurrency=Config.ENTRY_SUBMISSION_CONCURRENCY,
            read_only=Config.INSTANCE_ROLE == "standby",
            submission_guard=(
                self.writer_lease.assert_held
                if self.writer_lease and Config.SUBMISSIONS_ENABLED
                else None
            ),
            event_recorder=self.event_recorder,
            entry_validator=self._validate_queued_entry,
        )
        # Fee estimates for orders and unreported fill fees use each market's
        # own Kalshi fee structure.
        self.executor.fee_lookup = self.market_index.get_market_fee
        # Readiness counts paused markets only among those the bot follows
        # (or holds); the market lifecycle feed covers every Kalshi market.
        self.executor.followed_market = lambda ticker: ticker in self.market_index.market_metadata
        # Only lifecycle events for markets the bot follows or holds reach the
        # lifecycle machine, entry blocks and the settlement monitor.
        self.kalshi_client.market_update_filter = self._lifecycle_relevant

        # Initialize exit monitor for latency arbitrage
        self.exit_monitor = PositionExitMonitor(
            position_manager=self.position_manager,
            orderbook_manager=self.orderbook_manager,
            executor=self.executor,
            config=Config,
            orderbook_guard=self.orderbook_guard,
            market_index=self.market_index
        )
        # Pinnacle event behind each mapped Kalshi ticker, so exits can follow
        # the live fair value instead of the one seen at entry.
        self._ticker_pinnacle_event: Dict[str, str] = {}
        # Which Pinnacle outcome (home/away/draw) each ticker pays out on.
        self._ticker_pinnacle_role: Dict[str, str] = {}
        self.exit_monitor.set_fair_value_provider(self._live_fair_value)
        self.exit_monitor.set_recent_fair_value_provider(self._recent_fair_value)
        self.mapping_pipeline.on_index_rebuilt = self._subscribe_new_orderbooks
        # The client's book-maintenance callback is registered first, so exit
        # checks see the applied snapshot/delta rather than the previous book.
        self.kalshi_client.on_orderbook_update(self.exit_monitor.on_orderbook_update)
        from src.matching.warmup import MarketWarmup
        self.market_warmup = MarketWarmup(
            base_url=pinnodds_base_url, api_key=Config.PINNODDS_API_KEY or "",
            budget=self.pinnodds_rest_budget, sports=monitored_sport_ids,
            matchers=[self.mapping_pipeline.matcher],
            recurring=not boards_only,
        ) if Config.OPERATING_MODE != "replay" else None
        self.nvp_tracker = NvpMoveTracker()
        # Latest fair value and decision per evaluated market, for the dashboard's Live edge view.
        from src.strategy.live_edges import LiveEdgeBoard
        self.live_edges = LiveEdgeBoard()
        self.latency_tracker = (
            LatencyTracker(
                self.orderbook_manager, self.fee_calculator,
                min_edge=Config.MIN_EDGE_THRESHOLD,
                min_profit=Config.MIN_PROFIT_AFTER_FEES,
                convergence_cents=Config.CONVERGENCE_THRESHOLD_CENTS,
                recorder=self.event_recorder,
                ledger=self.ledger, run_id=self.strategy_run_id, mode=Config.OPERATING_MODE,
            ) if Config.OPERATING_MODE != 'replay' else None
        )
        self.executor.latency_tracker = self.latency_tracker
        self.kalshi_client.latency_tracker = self.latency_tracker
        self.betfair_timing_observer = None
        if self.betfair_odds_feed is not None:
            self.betfair_timing_observer = BetfairTimingObserver(
                self.betfair_odds_feed, self.betfair_odds_verifier, self.latency_tracker.book_at,
                self.event_recorder, quote_age_limit=Config.VERIFIED_PRICE_MAX_AGE_SECONDS,
                book_age_limit=Config.ORDERBOOK_STALENESS_SECONDS, fee_calculator=self.fee_calculator,
            )
            self.pinnodds_feed.alert_receipt_observer = self.betfair_timing_observer.observe_alert_receipt
        self._pinnodds_ws_observer = None
        self._pinnodds_ws_observer_task = None
        # Live runs keep their latency-gate inputs in the ledger, so a
        # baseline can be captured after the engine stops.
        self.execution_sample_recorder = None
        quality = getattr(self.executor, 'execution_quality', None)
        if Config.OPERATING_MODE == 'live' and quality is not None:
            from src.strategy.execution_samples import ExecutionSampleRecorder
            self.execution_sample_recorder = ExecutionSampleRecorder(
                self.ledger, run_id=self.strategy_run_id, mode=Config.OPERATING_MODE,
                dashboard_revision=Config.DASHBOARD_REVISION)
            quality.sample_sink = self.execution_sample_recorder
        if self.latency_tracker:
            self.kalshi_client.on_orderbook_update(self.latency_tracker.on_orderbook_update)
            self.kalshi_client.stream_ws.on_disconnect(self.latency_tracker.on_disconnect)
            # Public trades show when someone else takes the target ask first.
            self.kalshi_client.stream_ws.trade_stream = True
            self.kalshi_client.on_trade(self.latency_tracker.on_trade)

        if self.paper_exchange is not None:
            from src.shadow.paper_exchange import PaperBankroll
            # Resting paper sells hear book changes and public trades.
            self.kalshi_client.on_orderbook_update(self._paper_on_kalshi_book)
            self.kalshi_client.stream_ws.trade_stream = True
            self.kalshi_client.on_trade(self._paper_on_kalshi_trade)
            self.paper_bankroll = PaperBankroll(
                self.ledger, self.position_manager, starting_balance=Config.MAX_TOTAL_EXPOSURE,
                fill_lock=self.executor._fill_state_lock(),
            )

        self.kill_switch = KillSwitchManager(
            KillSwitchConfig(
                enabled=Config.KILL_SWITCH_ENABLED,
                max_daily_loss=Config.MAX_DAILY_LOSS,
                window_seconds=Config.KILL_SWITCH_WINDOW_SECONDS,
                max_unmapped_events=Config.MAX_UNMAPPED_EVENTS,
                max_api_errors=Config.MAX_API_ERRORS,
                max_orderbook_stale_rate=Config.MAX_ORDERBOOK_STALE_RATE,
                min_orderbook_stale_samples=Config.MIN_ORDERBOOK_STALE_SAMPLES,
                min_orderbook_stale_books=Config.MIN_ORDERBOOK_STALE_BOOKS,
                max_latency_ms=Config.MAX_PIPELINE_LATENCY_MS,
                min_latency_samples=Config.MIN_LATENCY_SAMPLES,
                disconnect_grace_seconds=Config.DISCONNECT_GRACE_SECONDS,
                # A dead stream, not a quiet one: the idle timeout reconnects
                # first, so this trips only if the stream stays silent past it.
                # Upstream data staleness is /health's job (pinnodds_health).
                max_pinnodds_message_age_seconds=(
                    Config.PINNODDS_STREAM_IDLE_SECONDS + Config.DISCONNECT_GRACE_SECONDS
                ),
                position_exit_grace_seconds=Config.POSITION_EXIT_MANAGEMENT_GRACE_SECONDS,
                fill_mismatch_enabled=Config.FILL_MISMATCH_KILL_SWITCH,
            )
        )
        self.kalshi_client.on_api_error(lambda event: self.kill_switch.record_api_error())
        self.executor.on_fill_mismatch(lambda event: self.kill_switch.record_fill_mismatch())
        self.exchange_lifecycle = ExchangeLifecycleSupervisor(
            self.kalshi_client,
            self.executor,
            poll_interval_seconds=Config.EXCHANGE_LIFECYCLE_POLL_SECONDS,
            auth_failure_threshold=Config.MAX_API_ERRORS,
            trading_enabled=(Config.INSTANCE_ROLE == "writer"),
            position_manager=self.position_manager,
            paper_books_ready=self._paper_books_ready if Config.PAPER_TRADING else None,
        )
        # Positions that reach their market's settlement are booked at the
        # payout; until then reconciliation treats the market as settling.
        self.settlement_monitor = SettlementMonitor(
            self.executor, self.position_manager,
            kalshi=KalshiSettlements(self.kalshi_client),
            exit_monitor=self.exit_monitor,
        )
        self.executor.settlement_probe = self.settlement_monitor.is_settling
        self.kalshi_client.on_market_update(self.settlement_monitor.on_market_update)
        if Config.OPERATING_MODE != 'replay':
            # An alert that found its game pending is evaluated once SportsMeld answers.
            self.mapping_pipeline.matcher.on_resolved(self._on_match_resolved)
            # A rejected game releases its held alert, which would otherwise be
            # replayed if the game were matched hours later.
            self.mapping_pipeline.matcher.on_rejected(self._on_match_rejected)
        if getattr(Config, 'DASHBOARD_REVISION', '') or os.getenv('DASHBOARD_START_PAUSED') == 'true':
            # The supervisor or operator resumes entries through the readiness
            # checks after the engine has started.
            self.exchange_lifecycle.machine.pause('operator_pause')
            # Report paused from the first status answer, not only once the
            # lifecycle syncs the executor during run().
            self.executor.start_paused()
            self._auto_resume_pending = True
        
        # Initialize opportunity scorer for trade prioritization
        if Config.SELECTIVE_EXECUTION:
            self.opportunity_scorer = OpportunityScorer(
                min_edge_threshold=Config.MIN_EDGE_THRESHOLD,
                min_total_score=Config.MIN_OPPORTUNITY_SCORE,
                max_opportunities=Config.MAX_TRACKED_OPPORTUNITIES,
                opportunity_ttl=Config.OPPORTUNITY_TTL_SECONDS,
                limit_rank_weight=Config.PINNACLE_LIMIT_RANK_WEIGHT,
                on_drop=self._capture_ranked_drop,
            )
            logger.info("✓ Opportunity scorer enabled for selective execution")
        else:
            self.opportunity_scorer = None
            logger.info("⚠️  Opportunity scorer disabled - executing all opportunities that pass basic filters")

        self.running = False
        
        # Cache cleanup task
        self.cache_cleanup_task = None
        self.event_loop_lag = EventLoopLag()
        self.event_loop_lag_task = None

        # Kill switch task
        self.kill_switch_task = None
        # One-shot: turn entries on once readiness first passes after a
        # dashboard start (the dashboard has no Resume control).
        self._auto_resume_pending = False
        self.auto_resume_task = None
        self.kill_switch_trip = None
        self._pinnodds_started = False
        self._pinnodds_started_at = None
        self.opportunity_execution_task = None
        self._opportunity_flush_event = None
        self._selective_flush_pending = False
        
        # Latency and unmapped event tracking
        from collections import deque
        self._pipeline_latencies = deque(maxlen=1000)  # Automatically limits size
        self._strategy_alert_count = 0
        self._last_strategy_alert_at: Optional[float] = None
        self._unmapped_event_count = 0
        self._staleness_rejection_count = 0
        self._orderbook_staleness_rejection_count = 0
        self._control_plane_started = False
        self._active_alert_codes = set()
        self.control_plane = (
            ControlPlaneServer(
                status_provider=self._control_plane_status,
                pause_handler=self.exchange_lifecycle.operator_pause,
                resume_handler=self._dashboard_resume,
                kill_handler=self.exchange_lifecycle.operator_kill,
                shutdown_handler=self._operator_shutdown,
                emergency_exit_handler=self._operator_emergency_exit,
                position_exit_handler=self._operator_exit_position,
                operator_target=self._operator_target,
                auth_token=Config.CONTROL_PLANE_TOKEN,
                host=Config.CONTROL_PLANE_HOST,
                port=Config.CONTROL_PLANE_PORT,
            ) if Config.CONTROL_PLANE_ENABLED else None
        )

    async def _on_writer_lease_lost(self, error: Exception) -> None:
        """Fail closed immediately when this process is no longer the writer."""
        logger.critical("Writer lease lost; entries suspended immediately: %s", error)
        executor = self.executor
        if executor is not None:
            lifecycle = self.exchange_lifecycle
            if lifecycle is not None:
                lifecycle.force_exit_only("writer_lease_lost", error=str(error))
            else:
                executor.block_new_entries("writer_lease_lost")

    async def _on_writer_lease_regained(self, state) -> None:
        """No other writer took the lapsed lease, so exits may be submitted again.

        Entries stay blocked: exit-only lasts until restart, and fills that
        arrived while the ledger rejected writes are left to reconciliation.
        """
        logger.critical(
            "Writer lease recovered with fencing token %s; exits resume, entries stay "
            "suspended until restart", state.fencing_token,
        )

    @staticmethod
    def _unmapped_event_key(odds_data: Dict[str, Any]) -> str:
        """Build a stable key so repeated misses for one Pinnodds event count once."""
        provider_event_id = odds_data.get("id") or odds_data.get("event_id")
        if provider_event_id:
            return f"pinnodds:{provider_event_id}"

        sport_id = odds_data.get("sport_id", "unknown")
        home = str(odds_data.get("home", "unknown")).strip().casefold()
        away = str(odds_data.get("away", "unknown")).strip().casefold()
        starts = odds_data.get("starts", "unknown")
        return f"pinnodds:{sport_id}:{home}:{away}:{starts}"
    
    def _on_circuit_open(self):
        """Callback when circuit breaker opens."""
        logger.error(
            "⚠️  CIRCUIT BREAKER OPENED - Market mapping pipeline disabled due to repeated failures. "
            f"Will retry in {Config.CIRCUIT_BREAKER_TIMEOUT_SECONDS} seconds."
        )
    
    def _on_circuit_close(self):
        """Callback when circuit breaker closes."""
        logger.info(
            "✅ CIRCUIT BREAKER CLOSED - Market mapping pipeline recovered and operational."
        )
    
    def _on_circuit_half_open(self):
        """Callback when circuit breaker enters half-open state."""
        logger.info(
            "🔄 CIRCUIT BREAKER HALF-OPEN - Testing market mapping pipeline recovery..."
        )
    
    async def load_kalshi_markets(self):
        """Initialize market mapping pipeline and pre-subscribe to orderbooks."""
        logger.info("Initializing market mapping pipeline...")
        
        try:
            # Initialize the complete 5-stage pipeline
            await self.mapping_pipeline.initialize()
            
            # Start background tasks (cache refresh/eviction)
            await self.mapping_pipeline.start()
            
            # Get statistics
            stats = await self.mapping_pipeline.get_stats()
            logger.info(f"Pipeline initialized successfully!")
            logger.info(f"  Market index: {stats['market_index']['total_markets']} markets")
            logger.info(
                f"  Supported sports: "
                f"{len(stats['market_index']['metrics']['markets_by_series'])} series"
            )
            
            all_tickers = list(self.mapping_pipeline.market_index.market_metadata)
            if all_tickers:
                # The stream paces subscription batches. Each market becomes
                # eligible once its own snapshot passes the entry guard.
                await self.kalshi_client.subscribe_orderbook(all_tickers)
                logger.info("Registered %d Kalshi order books for subscription", len(all_tickers))
            else:
                logger.warning("No markets found in index, skipping orderbook subscription")
            
        except Exception as e:
            logger.error(f"Failed to initialize market mapping pipeline: {e}")
            raise
    
    async def _subscribe_new_orderbooks(self) -> None:
        """Follow the order books of markets an index rebuild added.

        Startup registers every indexed market. Newly listed markets join the
        desired set here and become eligible after their snapshots arrive.
        """
        desired = self.kalshi_client.stream_ws.desired_tickers
        new = [
            ticker for ticker in self.mapping_pipeline.market_index.market_metadata
            if ticker not in desired
        ]
        if new:
            await self.kalshi_client.subscribe_orderbook(new)
            logger.info("Registered %d new order books for subscription", len(new))

    def _annotate_latency_alert(self, odds_data: Dict[str, Any]) -> Dict[str, Any]:
        """Attach local observations without making telemetry a trading gate."""
        odds_data = dict(odds_data)
        if not self.latency_tracker:
            return odds_data
        try:
            context = alert_context(odds_data)
            context['handler_received'] = timestamp()
            context['receipt_books'] = {}
            for ticker, event_id in self._ticker_pinnacle_event.items():
                if str(event_id) == context['event_id']:
                    for side in ('yes', 'no'):
                        bid, ask = self.orderbook_manager.get_best_bid_ask(ticker, side)
                        context['receipt_books'][f'{ticker}:{side}'] = self.latency_tracker.book_at(
                            ticker, side, context['received'],
                        ) or {
                            'bid': bid, 'ask': ask,
                            'bid_depth': self.orderbook_manager.get_depth(ticker, side, bid)
                            if bid is not None else 0,
                            'ask_depth': ask_depth(self.orderbook_manager, ticker, side, ask),
                            'ready': self.orderbook_manager.is_ready(ticker),
                            'observed': context['handler_received'],
                        }
            odds_data['_latency_alert'] = context
        except Exception:
            logger.exception('Could not observe alert receipt book')
        return odds_data

    def _capture_pinnodds_ws_pair(self, pair):
        """Record both quote observations from the locally received Kalshi history."""
        try:
            tickers = [ticker for ticker, event_id in self._ticker_pinnacle_event.items()
                       if str(event_id) == pair["event_id"]]
            for feed in ("websocket", "sse"):
                receipt = pair[feed]
                quotes = {}
                for ticker in tickers:
                    for side in ("yes", "no"):
                        quote = self.latency_tracker.book_at(ticker, side, receipt)
                        if quote is not None:
                            # book_at labels observations for the strategy's SSE path.
                            quote.pop("observation_basis", None)
                            quote.pop("observed", None)
                        quotes[f"{ticker}:{side}"] = quote
                receipt["kalshi_quotes"] = quotes
            self.event_recorder.capture_nowait(
                "pinnodds_ws_pair", source="pinnodds_ws_observer", payload=pair,
            )
        except Exception:
            logger.exception("Could not record Pinnodds WebSocket observer comparison")

    def _start_pinnodds_ws_observer(self, sports):
        if not Config.PINNODDS_WS_OBSERVER_ENABLED:
            return
        if not self.event_recorder.enabled:
            logger.warning("Pinnodds WebSocket observer requires EVENT_CAPTURE_ENABLED=true")
            return
        observer = PinnoddsWSObserver(
            Config.PINNODDS_API_KEY, resolve_pinnodds_sports(sports), self._capture_pinnodds_ws_pair,
        )
        self._pinnodds_ws_observer = observer
        self.pinnodds_feed.raw_drop_observer = observer.observe_sse
        self._pinnodds_ws_observer_task = asyncio.create_task(observer.run())

    def _pinnodds_ws_status(self):
        observer = getattr(self, "_pinnodds_ws_observer", None)
        if observer is not None:
            return {"state": observer.state, "reason": observer.reason}
        if not Config.PINNODDS_WS_OBSERVER_ENABLED:
            return {"state": "disabled"}
        if Config.OPERATING_MODE == "replay" or Config.INSTANCE_ROLE == "standby":
            return {"state": "stopped", "reason": "This engine does not open an observer connection."}
        if not getattr(getattr(self, "event_recorder", None), "enabled", False):
            return {"state": "stopped", "reason": "The observer requires event capture."}
        return {"state": "connecting"}

    async def handle_odds_update(self, odds_data: Dict[str, Any]):
        """Handle a real-time Pinnacle event with home/away moneyline odds."""
        self._strategy_alert_count += 1
        self._last_strategy_alert_at = time.time()
        if not odds_data.get('alert_id'):
            odds_data = {**odds_data, 'alert_id': str(uuid.uuid4())}
        # Capture local books before the first await, retaining the feed's
        # original receipt clocks separately from this handler boundary.
        odds_data = self._annotate_latency_alert(self._observe_nvp_move(odds_data))
        await self.event_recorder.capture(
            "pinnodds_update", source="pinnodds", payload=odds_data,
            normalized=odds_data,
        )
        self._note_pinnacle_activity(odds_data)
        # A newer alert supersedes one waiting for its SportsMeld match; if the
        # game is still pending, this alert takes its place.
        self._forget_pending_alerts(odds_data)
        await self._evaluate_alert(odds_data)

    async def _evaluate_alert(self, odds_data: Dict[str, Any]):
        sport = PINNODDS_SPORTS.get((odds_data or {}).get('sport_id'), 'Unknown')
        token = _EVALUATION_SPORT.set(sport)
        alert_token = _EVALUATION_ALERT_ID.set(odds_data.get('alert_id'))
        try:
            await self._evaluate_alert_markets(odds_data)
        finally:
            _EVALUATION_ALERT_ID.reset(alert_token)
            _EVALUATION_SPORT.reset(token)

    async def _evaluate_alert_markets(self, odds_data: Dict[str, Any]):
        """Evaluate an alert on each of its game's Kalshi markets."""
        try:
            # Extract event information (using correct field names from WebSocket validator)
            event_id = odds_data.get('id')
            home_team = odds_data.get('home')
            away_team = odds_data.get('away')
            unmapped_event_key = self._unmapped_event_key(odds_data)
            
            logger.debug(f"Received odds update: {home_team} vs {away_team}")
            
            # Measure pipeline latency
            import time
            start_time = time.perf_counter()
            
            # Process through market mapping pipeline with circuit breaker protection
            try:
                assignment = await self.circuit_breaker.call(
                    self.mapping_pipeline.process,
                    odds_data
                )
            except CircuitBreakerOpenError as e:
                # Circuit breaker is open, skip this event
                logger.warning(
                    f"⚠️  CIRCUIT BREAKER OPEN - Dropping event: {home_team} vs {away_team} "
                    f"(event_id: {event_id}). Pipeline disabled due to repeated failures."
                )
                # Track dropped events
                self._unmapped_event_count += 1
                self.kill_switch.record_unmapped_event(event_key=unmapped_event_key)
                await self._capture_rejection(
                    "mapping_circuit_open", event_id=event_id,
                    home_team=home_team, away_team=away_team,
                )
                return
            
            # Calculate pipeline latency
            pipeline_latency_ms = (time.perf_counter() - start_time) * 1000
            self.kill_switch.record_latency(pipeline_latency_ms)
            
            if not assignment:
                if self.mapping_pipeline.is_match_pending(odds_data):
                    # SportsMeld has not answered yet: evaluated again on its answer.
                    self._remember_pending_alert(odds_data)
                    logger.debug(
                        f"Match pending for {home_team} vs {away_team} (event_id: {event_id})"
                    )
                    await self._capture_strategy_evaluation(
                        {"event_id": event_id, "home_team": home_team, "away_team": away_team},
                        "deferred", "match_pending",
                    )
                    return

                holder = self.mapping_pipeline.duplicate_of(odds_data)
                if holder is not None:
                    # Pinnodds lists this game twice; the other listing trades it.
                    # Not an unmapped game, so the unmapped-event kill switch is not fed.
                    await self._capture_rejection(
                        "duplicate_listing", event_id=event_id, held_by=holder,
                        home_team=home_team, away_team=away_team,
                    )
                    return

                # Track unmapped event
                self._unmapped_event_count += 1
                if self.mapping_pipeline.not_listed_on_kalshi(odds_data):
                    # Kalshi does not list this game (most Pinnacle leagues).
                    # A normal verdict, so it does not feed the kill switch,
                    # which is there to catch matching itself failing.
                    logger.debug(
                        f"Not on Kalshi: {home_team} vs {away_team} (event_id: {event_id})"
                    )
                else:
                    self.kill_switch.record_unmapped_event(event_key=unmapped_event_key)
                    logger.warning(
                        f"⚠️  UNMAPPED EVENT: No Kalshi market found for {home_team} vs {away_team} "
                        f"(event_id: {event_id})"
                    )
                await self._capture_rejection(
                    "market_unmapped", event_id=event_id,
                    home_team=home_team, away_team=away_team,
                )
                return
            
            # Track pipeline latency (deque automatically limits to 1000)
            self._pipeline_latencies.append(pipeline_latency_ms)
            
            logger.debug(f"Pipeline latency: {pipeline_latency_ms:.2f}ms")
            
            # Extract assignment details from new structure
            team_assignments = assignment.get('team_assignments', {})
            
            # Find home and away teams
            home_ticker = None
            away_ticker = None
            home_fair_prob = None
            away_fair_prob = None
            home_check_fair_prob = None
            away_check_fair_prob = None
            home_team_code = None
            away_team_code = None
            # A 3-way game's draw market (Kalshi "Tie"), priced at Pinnacle's
            # no-vig draw probability.
            draw = None
            
            for team_code, team_data in team_assignments.items():
                if team_data.get('pinnacle_role') == 'home':
                    home_ticker = team_data['ticker']
                    home_fair_prob = team_data['fair_prob']
                    home_check_fair_prob = team_data.get('check_fair_prob')
                    home_team_code = team_code
                elif team_data.get('pinnacle_role') == 'away':
                    away_ticker = team_data['ticker']
                    away_fair_prob = team_data['fair_prob']
                    away_check_fair_prob = team_data.get('check_fair_prob')
                    away_team_code = team_code
                elif team_data.get('pinnacle_role') == 'draw':
                    draw = ('draw', team_data['ticker'], team_data['fair_prob'],
                            team_data.get('check_fair_prob'), team_code, 'Draw')
            
            # Validate we have both sides
            if not home_ticker or not away_ticker:
                logger.error(f"Missing ticker assignments for event {event_id}")
                await self._capture_rejection(
                    "missing_ticker_assignment", event_id=event_id,
                    home_ticker=home_ticker, away_ticker=away_ticker,
                )
                return
            
            pinnacle_event_id = self._pinnacle_event_id_from_odds(odds_data)
            if pinnacle_event_id:
                for team_data in team_assignments.values():
                    self._ticker_pinnacle_event[team_data['ticker']] = pinnacle_event_id
            for team_data in team_assignments.values():
                if team_data.get('pinnacle_role'):
                    self._ticker_pinnacle_role[team_data['ticker']] = team_data['pinnacle_role']

            logger.info(
                f"✅ Matched: {home_team} vs {away_team} → "
                f"{home_ticker} ({home_fair_prob}) / {away_ticker} ({away_fair_prob})"
            )
            
            # The game identity is shared; executable markets are independent.
            # Each outcome, the draw included, is entered by buying its YES.
            outcomes = [
                ('home', home_ticker, home_fair_prob, home_check_fair_prob, home_team_code, home_team),
                ('away', away_ticker, away_fair_prob, away_check_fair_prob, away_team_code, away_team),
            ]
            if draw is not None:
                outcomes.append(draw)
            for role, ticker, fair, check_fair, team_code, team_name in outcomes:
                if fair is None:
                    continue  # A side-specific Pinnodds alert only prices its own outcome.
                try:
                    metadata = self.mapping_pipeline.market_index.get_market_metadata(ticker)
                    if not metadata:
                        self._staleness_rejection_count += 1
                        await self._capture_rejection(
                            "missing_market_metadata", event_id=event_id, ticker=ticker, role=role)
                        continue
                    try:
                        closing = await self.mapping_pipeline.market_index.check_market_closing_soon(
                            ticker, buffer_seconds=Config.MARKET_STALENESS_BUFFER_SECONDS)
                    except StaleCloseTimeError as exc:
                        self._staleness_rejection_count += 1
                        await self._capture_rejection(
                            "stale_close_time", event_id=event_id, ticker=ticker, role=role, error=str(exc))
                        continue
                    if closing:
                        self._staleness_rejection_count += 1
                        await self._capture_rejection(
                            "market_closing_soon", event_id=event_id, ticker=ticker, role=role)
                        continue
                    book_evidence = {}
                    if not all(self._validate_entry_orderbook(
                        ticker=ticker, side=side, price=None, size=1, require_depth=False,
                        evidence=book_evidence,
                    ) for side in ('yes', 'no')):
                        await self._capture_rejection(
                            f"{role}_orderbook_validation", event_id=event_id, ticker=ticker,
                            **book_evidence)
                        continue
                    yes_bid, yes_ask = self.orderbook_manager.get_best_bid_ask(ticker, 'yes')
                    no_bid, no_ask = self.orderbook_manager.get_best_bid_ask(ticker, 'no')
                    if yes_ask is None or no_ask is None:
                        await self._capture_rejection(
                            f"{role}_orderbook_missing_prices", event_id=event_id,
                            ticker=ticker, yes_ask=yes_ask, no_ask=no_ask)
                        continue
                    await self._evaluate_opportunity(
                        ticker=ticker, fair_prob=fair, check_fair_prob=check_fair,
                        kalshi_yes_ask=yes_ask, kalshi_no_ask=no_ask,
                        team_name=team_name, odds_data=odds_data, team_code=team_code,
                        kalshi_yes_bid=yes_bid, kalshi_no_bid=no_bid,
                        outcome_count=len(team_assignments),
                    )
                except Exception:
                    logger.exception("Failed to evaluate %s outcome %s", role, ticker)
                    await self._capture_rejection('outcome_evaluation_failed', event_id=event_id,
                                                  ticker=ticker, role=role)
        
        except Exception as e:
            logger.error(f"Error handling odds update: {e}", exc_info=True)
            await self._capture_rejection('alert_evaluation_failed')
        finally:
            self._signal_selective_flush()

    def _remember_pending_alert(self, odds_data: Dict[str, Any]) -> None:
        """Keep the latest alert whose game SportsMeld has not matched yet."""
        key = self._pinnacle_event_id_from_odds(odds_data)
        if key is None:
            return
        pending = self._pending_alerts
        pending[key] = odds_data
        pending.move_to_end(key)
        while len(pending) > MAX_PENDING_ALERTS:
            _, dropped = pending.popitem(last=False)
            self._record_pending_match_drop(dropped, 'pending_alert_capacity')

    def _forget_pending_alerts(self, odds_data: Dict[str, Any]) -> None:
        key = self._pinnacle_event_id_from_odds(odds_data)
        if key is not None:
            dropped = self._pending_alerts.pop(key, None)
            if dropped is not None:
                self._record_pending_match_drop(dropped, 'newer_alert')

    def _record_pending_match_drop(self, odds_data: Dict[str, Any], reason: str, **details: Any) -> None:
        recorder = self.event_recorder
        if recorder is not None:
            recorder.capture_nowait(
                'match_pending_dropped', source='strategy',
                payload={'alert_id': odds_data.get('alert_id'),
                         'event_id': self._pinnacle_event_id_from_odds(odds_data),
                         'reason': reason, **details},
            )

    def _on_match_resolved(self, event_id: str) -> None:
        """SportsMeld matched a game: evaluate the alert that found it pending, now.

        The hot path never waits for SportsMeld. Instead the alert that was
        skipped as pending is evaluated as soon as the match lands (about one
        SportsMeld round trip later), against fresh books and the latest fair
        value. The usual staleness checks still apply.
        """
        odds_data = self._pending_alerts.pop(str(event_id), None)
        if odds_data is None:
            return
        if not self.running:
            self._record_pending_match_drop(odds_data, 'engine_stopped')
            return
        # This alert waited for the match, so its market was matched now.
        odds_data = {**odds_data, '_market_matched_at': time.time()}
        logger.info("SportsMeld matched event %s; evaluating its pending alert", event_id)
        task = asyncio.create_task(self._evaluate_resolved_alert(odds_data))
        self._reevaluation_tasks.add(task)
        task.add_done_callback(self._reevaluation_tasks.discard)

    def _on_match_rejected(self, event_id: str) -> None:
        """SportsMeld found no usable market for a game: drop the alert held for it."""
        odds_data = self._pending_alerts.pop(str(event_id), None)
        if odds_data is not None:
            reason = self.mapping_pipeline.matcher.rejection_reason(event_id)
            self._record_pending_match_drop(odds_data, 'match_rejected', match_reason=reason)

    async def _evaluate_resolved_alert(self, odds_data: Dict[str, Any]) -> None:
        await self.event_recorder.capture(
            "match_resolved_reevaluation", source="sportsmeld",
            payload={"event_id": self._pinnacle_event_id_from_odds(odds_data),
                     "alert_id": odds_data.get('alert_id')},
        )
        try:
            await self._evaluate_alert(odds_data)
        except asyncio.CancelledError:
            self._record_pending_match_drop(odds_data, 'reevaluation_interrupted')
            raise

    def _signal_selective_flush(self) -> None:
        """Wake the ranking loop once an odds update has queued everything.

        Signalling per opportunity would let the loop execute the first
        candidate (e.g. the home side) before the rest of the same update
        (the away side) was queued, so ranking would never compare them.
        """
        if not self._selective_flush_pending:
            return
        self._selective_flush_pending = False
        if self._opportunity_flush_event:
            self._opportunity_flush_event.set()

    def _record_orderbook_validation(self, ticker: str, result) -> None:
        """Feed orderbook freshness/readiness failures into kill-switch tracking."""
        if result.snapshot_pending and not self.orderbook_manager.has_received_snapshot(ticker):
            logger.debug("%s: Waiting for the first Kalshi orderbook snapshot", ticker)
            return
        # Only data that is too old counts here. A book awaiting its snapshot
        # after a reconnect is already blocked from entries; a resync failing
        # across the feed is caught by the orderbook_resync state instead.
        self.kill_switch.record_orderbook_check(stale=result.stale, ticker=ticker)
        if not result.ok:
            logger.warning(f"{ticker}: Fresh orderbook check failed - {result.reason}")

    def _validate_entry_orderbook(
        self,
        *,
        ticker: str,
        side: str,
        price: int | None,
        size: int,
        require_depth: bool = True,
        evidence: Dict[str, Any] | None = None,
    ) -> bool:
        """Require a fresh, sane, sufficiently deep orderbook before any entry."""
        result = self.orderbook_guard.validate(
            orderbook_manager=self.orderbook_manager,
            ticker=ticker,
            side=side,
            action="buy",
            price=price,
            size=size,
            require_depth=require_depth,
        )
        self._record_orderbook_validation(ticker, result)
        if not result.ok and evidence is not None:
            evidence['orderbook_validation'] = {**asdict(result), 'side': side}
        return result.ok

    @staticmethod
    def _exit_adjusted_edge(
        fair_prob: float,
        ask_cents: int | None,
        bid_cents: int | None,
    ) -> Optional[float]:
        """Per-contract edge for a buy at the ask that is sold at the bid.

        The strategy exits within MAX_HOLD_TIME_SECONDS rather than holding to
        settlement, so ``fair_prob - ask`` overstates what a trade can earn.
        In the best case Kalshi reprices until its ask reaches fair value; if
        the spread is unchanged, the exit bid is then ``fair - spread``. The
        realizable edge is that exit price minus the entry ask. Returns None
        when there is no valid bid to exit into.
        """
        if ask_cents is None or bid_cents is None or isinstance(bid_cents, bool):
            return None
        if not 0 < bid_cents < ask_cents < 100:
            return None
        spread = ask_cents - bid_cents
        return fair_prob - ask_cents / 100.0 - spread / 100.0

    @staticmethod
    def _expected_exit_price(ask_cents: int, exit_edge: Optional[float]) -> Optional[int]:
        """Price the exit is modelled to sell at: the ask plus the exit edge.

        Exit fees are charged at the exit price, not the entry price.
        """
        if exit_edge is None:
            return None
        return min(99, max(1, round(ask_cents + exit_edge * 100)))

    def _observe_nvp_move(self, odds_data: Dict[str, Any]) -> Dict[str, Any]:
        """Attach the alerted outcome's no-vig probability move since its last alert.

        Every alert updates the history, including ones later rejected or still
        awaiting a SportsMeld match, so the next alert has a baseline.
        """
        tracker = self.nvp_tracker
        if tracker is None:
            return odds_data
        return {**odds_data, "_pinnacle_nvp_move": tracker.observe(odds_data)}

    @staticmethod
    def _pinnacle_reference_age(odds_data: Dict[str, Any] | None) -> Optional[float]:
        """Seconds since the oldest Pinnacle price behind this fair value, or None.

        A cached book's ``source_updated_at`` is its oldest side's source time,
        the same price the freshness checks bound.
        """
        try:
            source = float((odds_data or {})["source_updated_at"])
        except (KeyError, TypeError, ValueError):
            return None
        return round(max(0.0, time.time() - source), 3)

    @classmethod
    def _pinnacle_signal_fields(cls, odds_data: Dict[str, Any] | None) -> Dict[str, Any]:
        """Pinnacle limit, no-vig move and price age behind the alert, with configured limits."""
        drop = (odds_data or {}).get("pinnodds_drop")
        return {
            "pinnacle_limit": pinnacle_stake_limit(odds_data),
            "pinnacle_limit_outcome": drop.get("outcome") if isinstance(drop, dict) else None,
            "pinnacle_min_limit": Config.pinnacle_min_limit((odds_data or {}).get("sport_id")),
            "pinnacle_nvp_move": (odds_data or {}).get("_pinnacle_nvp_move"),
            "pinnacle_min_nvp_move": Config.PINNACLE_MIN_NVP_MOVE,
            "pinnacle_reference_age_seconds": cls._pinnacle_reference_age(odds_data),
            "pinnacle_entry_max_age_seconds": Config.entry_reference_max_age(),
        }

    def _cap_size_to_liquidity(self, ticker: str, side: str, ask: int, size: int, *, exclude_client_order_id=None):
        """Shrink a Kelly size to what the book can take in and let out.

        Entry: an IOC buy can fill at most the contracts offered at or below
        its limit, so the size shrinks to that depth. The guard's
        MIN_ORDERBOOK_DEPTH still applies as a market-quality floor.

        Exit: stop-loss and timeout exits sell only the visible bid, so the
        position is held to MAX_ENTRY_TO_BID_DEPTH_RATIO times the bid depth.

        Returns (size, details) where details records the Kelly size, both
        depths and which one bound the size, if any. Size never increases.
        """
        best_ask = getattr(self.orderbook_manager, 'get_best_ask', None)
        offered = int(executable_buy_depth(
            self.orderbook_manager, ticker, side, ask, best_ask(ticker, side) if best_ask else None,
        ))
        bid = self.orderbook_manager.get_best_bid(ticker, side)
        bid_depth = self.orderbook_manager.get_depth(ticker, side, bid) if bid is not None else 0
        # The buffer covers the whole position, including buys already in flight.
        held = getattr(self.position_manager, 'positions', {})
        pending = getattr(self.position_manager, 'pending_orders', {})
        existing = sum(row['size'] for row in held.values()
                       if row.get('ticker') == ticker and row.get('side') == side) if isinstance(held, dict) else 0
        reserved = sum(row['size'] for row in pending.values()
                       if row.get('ticker') == ticker and row.get('side') == side
                       and row.get('action') == 'buy'
                       and (exclude_client_order_id is None or row.get('client_order_id') != exclude_client_order_id)
                       ) if isinstance(pending, dict) else 0
        exit_capacity = math.floor(bid_depth * Config.MAX_ENTRY_TO_BID_DEPTH_RATIO - existing - reserved)
        capped = max(0, min(size, offered, exit_capacity))
        limited_by = None
        if capped < size:
            limited_by = "ask_depth" if offered <= exit_capacity else "bid_depth"
        return capped, {"kelly_size": size, "ask_depth": offered, "bid_depth": bid_depth,
                        "size_limited_by": limited_by}

    async def _evaluate_opportunity(
        self,
        ticker: str,
        fair_prob: float,
        kalshi_yes_ask: int,
        kalshi_no_ask: int,
        team_name: str,
        odds_data: Dict[str, Any] | None = None,
        team_code: str | None = None,
        kalshi_yes_bid: int | None = None,
        kalshi_no_bid: int | None = None,
        outcome_count: int | None = None,
        check_fair_prob: float | None = None,
    ):
        """
        Evaluate trading opportunity for a single ticker.
        
        OPTIMIZED: Uses the latest Pinnodds feed payload only; no extra API calls in hot path.
        
        Args:
            ticker: Kalshi market ticker
            fair_prob: Fair probability from Pinnacle (after vig removal)
            kalshi_yes_ask: Kalshi YES ask price (cents)
            kalshi_no_ask: Kalshi NO ask price (cents)
            team_name: Team name for logging
            kalshi_yes_bid: Kalshi YES bid (cents); read from the book when omitted
            kalshi_no_bid: Kalshi NO bid (cents); read from the book when omitted
            outcome_count: Number of outcomes in the event (2 or 3), used to
                group YES contracts for portfolio-risk netting
            check_fair_prob: The same outcome's fair probability under
                DEVIG_CHECK_METHOD_THREE_WAY, for a three-way book the bot
                devigged itself; None when there is nothing to check
        """
        if fair_prob is None:
            return  # A side-specific NVP alert does not price the other outcomes.
        # Get market metadata from index (already loaded at startup, zero latency)
        market_metadata = self.market_index.get_market_metadata(ticker)
        if not market_metadata:
            logger.debug(f"Market {ticker} not found in index, skipping")
            await self._capture_rejection("market_not_in_index", ticker=ticker)
            return

        market_fee = market_metadata.get("fee")
        if market_fee is not None and not market_fee.priceable:
            # Kalshi's flat fees come from a table the API does not expose.
            await self._capture_rejection(
                "unsupported_fee_type", ticker=ticker, fee_type=market_fee.fee_type,
            )
            return

        # Construct minimal market dict with only fields needed for liquidity check
        market = {
            'ticker': ticker,
            'volume_24h': market_metadata.get('volume_24h', 0)
        }
        
        # Get orderbook from WebSocket (already available, zero latency)
        orderbook = self.orderbook_manager.get_orderbook_snapshot(ticker)
        if not orderbook:
            logger.debug(f"No orderbook snapshot for {ticker}, skipping")
            await self._capture_rejection("orderbook_snapshot_missing", ticker=ticker)
            return
        
        if kalshi_yes_bid is None:
            kalshi_yes_bid = self.orderbook_manager.get_best_bid_ask(ticker, 'yes')[0]
        if kalshi_no_bid is None:
            kalshi_no_bid = self.orderbook_manager.get_best_bid_ask(ticker, 'no')[0]

        # Positions are sold at the bid within MAX_HOLD_TIME_SECONDS, not held
        # to settlement, so the tradable edge is the exit-adjusted edge.
        # Fee/profit checks subtract round-trip fees exactly once downstream.
        kalshi_yes_prob = kalshi_yes_ask / 100.0
        yes_settlement_edge = fair_prob - kalshi_yes_prob
        yes_edge_raw, yes_exit_price, yes_edge = self._fee_adjusted_exit_edge(
            fair_prob, kalshi_yes_ask, kalshi_yes_bid, "yes", ticker=ticker,
        )
        yes_passes = yes_edge is not None and yes_edge >= Config.MIN_EDGE_THRESHOLD
        reason = None if yes_passes else "edge_below_threshold"
        # Recorded for analysis only; it never blocks an entry.
        unexplained = self._unexplained_edge(yes_settlement_edge, odds_data)
        # A three-way edge must survive a second devig method: one that only a
        # particular method produces is an artefact of that choice, not value.
        check_edge = None
        if yes_passes and check_fair_prob is not None:
            check_edge = self._fee_adjusted_exit_edge(
                check_fair_prob, kalshi_yes_ask, kalshi_yes_bid, "yes", ticker=ticker,
            )[2]
            if check_edge is None or check_edge < Config.MIN_EDGE_THRESHOLD:
                yes_passes, reason = False, "devig_sensitive_edge"

        calculation = {
            "ticker": ticker, "team_name": team_name,
            "fair_probability_yes": fair_prob,
            "kalshi_yes_ask_cents": kalshi_yes_ask,
            "kalshi_no_ask_cents": kalshi_no_ask,
            "kalshi_yes_bid_cents": kalshi_yes_bid,
            "kalshi_no_bid_cents": kalshi_no_bid,
            "kalshi_yes_probability": kalshi_yes_prob,
            "yes_settlement_edge": yes_settlement_edge,
            "yes_raw_edge": yes_edge_raw,
            "yes_fee_adjusted_edge": yes_edge,
            "yes_fee_per_contract": (
                max(0.0, yes_edge_raw - yes_edge) if yes_edge is not None else None
            ),
            "minimum_edge": Config.MIN_EDGE_THRESHOLD,
            "unexplained_edge": unexplained,
            "allowed_entry_side": "yes",
            "devig_check_fair_probability_yes": check_fair_prob,
            "devig_check_fee_adjusted_edge": check_edge,
            # Recorded with every evaluation so thresholds can be chosen from
            # shadow data.
            **self._pinnacle_signal_fields(odds_data),
        }
        await self._capture_strategy_evaluation(
            calculation,
            decision="candidate" if yes_passes else "rejected",
            reason=reason,
        )
        
        entry = dict(
            ticker=ticker,
            market=market,
            orderbook=orderbook,
            market_metadata=market_metadata,
            calculation=calculation,
            odds_data=odds_data,
            team_code=team_code,
            outcome_count=outcome_count,
        )

        # Check YES side
        if yes_passes:
            return await self._evaluate_side_entry(
                side="yes",
                label=f"YES ({team_name})",
                fair_prob=fair_prob,
                ask=kalshi_yes_ask,
                edge=yes_edge,
                edge_raw=yes_edge_raw,
                exit_price=yes_exit_price,
                **entry,
            )

    @staticmethod
    def _unexplained_edge(settlement_edge: float, odds_data: Dict[str, Any] | None) -> float:
        """How far fair value exceeds the ask beyond Pinnacle's latest no-vig move.

        A first alert on a selection has no earlier price, so none of its gap
        is explained by a move.
        """
        move = (odds_data or {}).get("_pinnacle_nvp_move")
        explained = abs(move) if isinstance(move, (int, float)) and not isinstance(move, bool)             and math.isfinite(move) else 0.0
        return max(0.0, settlement_edge - explained)

    def _fee_adjusted_exit_edge(
        self,
        fair_prob: float,
        ask_cents: int | None,
        bid_cents: int | None,
        side: str,
        size: int | None = None,
        ticker: str | None = None,
    ) -> tuple[Optional[float], Optional[int], Optional[float]]:
        """Return (raw exit-adjusted edge, modelled exit price, edge after fees).

        Kalshi rounds fees per order, so the fee per contract depends on the
        order size. With ``size`` the fees are those of that order; without
        it (before sizing) they are the unrounded per-contract fees, and the
        sized order must be checked again (see ``_edge_at_size``). Fees follow
        the market's own fee structure when ``ticker`` is given.

        All three are None when there is no valid bid to exit into.
        """
        edge_raw = self._exit_adjusted_edge(fair_prob, ask_cents, bid_cents)
        if edge_raw is None:
            return None, None, None
        exit_price = self._expected_exit_price(ask_cents, edge_raw)
        edge = self.fee_calculator.adjust_edge_for_fees(
            edge=edge_raw,
            price=ask_cents,
            size=size,
            side=side,
            exit_price=exit_price,
            ticker=ticker,
        )
        return edge_raw, exit_price, edge

    def _edge_at_size(
        self, edge_raw: float, ask: int, size: int, side: str, exit_price: int,
        ticker: str | None = None,
    ) -> float:
        """Edge per contract after the rounded fees of an order of ``size``."""
        return self.fee_calculator.adjust_edge_for_fees(
            edge=edge_raw, price=ask, size=size, side=side, exit_price=exit_price,
            ticker=ticker,
        )

    async def _evaluate_side_entry(
        self,
        *,
        ticker: str,
        side: str,
        label: str,
        fair_prob: float,
        ask: int,
        edge: float,
        edge_raw: float,
        exit_price: int,
        market: Dict[str, Any],
        orderbook: Dict[str, Any],
        market_metadata: Dict[str, Any],
        calculation: Dict[str, Any],
        odds_data: Dict[str, Any] | None,
        team_code: str | None,
        outcome_count: int | None,
    ) -> bool | None:
        """Size, guard, and route one side that cleared the edge threshold.

        Args:
            side: Contract side being bought ("yes" or "no")
            label: Side description for the edge log line
            fair_prob: Fair probability of this side (after vig removal)
            ask: Kalshi ask for this side (cents)
            edge: Exit-adjusted edge after fees
            edge_raw: Exit-adjusted edge before fees
            exit_price: Price the exit is modelled to sell at (cents)
            calculation: Edge calculation recorded with every decision
        """
        from src.utils.liquidity_filter import check_market_liquidity_and_fees

        if side != "yes":
            await self._capture_rejection("yes_only_entries", ticker=ticker, side=side)
            return

        block = await self.position_manager.urgent_entry_block_reason(ticker)
        if block:
            await self._capture_strategy_evaluation(calculation, 'rejected', block)
            return

        reopen = self._pinnacle_reopen_block(odds_data)
        if reopen:
            await self._capture_strategy_evaluation(
                {**calculation, **reopen, 'side': side}, 'rejected', 'pinnacle_reopened_recently')
            logger.info("%s %s: Skipped - Pinnacle market reopened %.0fs ago after %.0fs without alerts",
                        ticker, side.upper(), reopen['seconds_since_reopen'],
                        reopen['silent_seconds_before_reopen'])
            return

        rules = self._contract_rules_check(odds_data, ticker)
        if not rules['verified']:
            await self._capture_strategy_evaluation(
                {**calculation, 'contract_rules': rules}, 'rejected', rules['reason'])
            return

        side_name = side.upper()
        signal_fields = self._pinnacle_signal_fields(odds_data)
        min_limit = signal_fields["pinnacle_min_limit"]
        if min_limit > 0:
            limit = signal_fields["pinnacle_limit"]
            if limit is None or limit < min_limit:
                reason = "pinnacle_limit_missing" if limit is None else "pinnacle_limit_below_minimum"
                await self._capture_strategy_evaluation(
                    {**calculation, **signal_fields, "side": side}, "rejected", reason,
                )
                logger.info(
                    f"{ticker} {side_name}: Skipped - Pinnacle limit {limit} "
                    f"below minimum {min_limit:g}"
                )
                return
        # Only a known small move is a margin change; a first alert on a
        # selection has no baseline and is not treated as one.
        min_nvp_move = signal_fields["pinnacle_min_nvp_move"]
        nvp_move = signal_fields["pinnacle_nvp_move"]
        if min_nvp_move > 0 and nvp_move is not None and nvp_move < min_nvp_move:
            await self._capture_strategy_evaluation(
                {**calculation, **signal_fields, "side": side}, "rejected", "pinnacle_nvp_unmoved",
            )
            logger.info(
                f"{ticker} {side_name}: Skipped - Pinnacle no-vig probability moved "
                f"{nvp_move:+.4f}, below {min_nvp_move:g} (margin change)"
            )
            return
        # An edge priced from an old Pinnacle price may already be gone, or
        # never existed; the submission check would refuse it later anyway.
        reference_age = signal_fields["pinnacle_reference_age_seconds"]
        max_age = signal_fields["pinnacle_entry_max_age_seconds"]
        if reference_age is not None and reference_age > max_age:
            await self._capture_strategy_evaluation(
                {**calculation, **signal_fields, "side": side}, "rejected", "stale_pinnacle_reference",
            )
            logger.info(
                f"{ticker} {side_name}: Skipped - Pinnacle price {reference_age:.1f}s old, "
                f"above the {max_age:g}s entry limit"
            )
            return
        logger.info(f"Edge found on {ticker} {label}: {edge:.2%} (after fees)")

        verified_fair, price_evidence = await self._verified_price(odds_data or {}, ticker, fair_prob)
        if verified_fair is None:
            await self._capture_strategy_evaluation(
                {**calculation, 'price_evidence': price_evidence}, 'rejected', 'current_price_unverified')
            return
        if verified_fair < fair_prob:
            edge_raw, exit_price, edge = self._fee_adjusted_exit_edge(
                verified_fair, ask, self.orderbook_manager.get_best_bid(ticker, side), side, ticker=ticker)
        fair_prob = verified_fair
        if edge is None or edge < Config.MIN_EDGE_THRESHOLD:
            await self._capture_strategy_evaluation(calculation, 'rejected', 'verified_price_edge_gone')
            return

        if getattr(self.position_manager, 'enforce_shard_cash', False):
            # The account total is not spendable on every Kalshi shard. Use
            # the same authoritative resolver as admission before sizing.
            try:
                index = await self.executor.kalshi_client.resolve_exchange_index(ticker)
                self.position_manager.register_market_shard(ticker, index)
            except Exception:
                logger.warning("Cannot resolve Kalshi shard cash for %s", ticker, exc_info=True)
                await self._capture_strategy_evaluation(calculation, 'rejected', 'exchange_shard_unresolved')
                return
        size = await self.position_manager.calculate_position_size(
            ticker=ticker,
            edge=edge,
            price=ask
        )
        headroom_fn = getattr(self.executor, 'entry_contract_headroom', None)
        headroom = await headroom_fn() if headroom_fn is not None else None
        if isinstance(headroom, int) and not isinstance(headroom, bool) and size > headroom:
            # Size to the per-minute contract limit; the limit would otherwise
            # refuse the whole order. Fees are re-checked at this size below.
            size = headroom
        kelly_sizes = await self._kelly_sizes(ticker, edge, ask, headroom)
        evaluated = {**calculation, "side": side, "size": size, "contract_headroom": headroom,
                     "sizing_mode": Config.ENTRY_SIZING_MODE, "kelly_sizes": kelly_sizes}
        if size <= 0:
            await self._capture_strategy_evaluation(
                evaluated, "rejected", "position_sizing_zero",
            )
            return

        size, sizing = self._cap_size_to_liquidity(ticker, side, ask, size)
        evaluated.update(sizing, size=size)
        if size <= 0:
            await self._capture_strategy_evaluation(
                evaluated, "rejected", "no_executable_liquidity",
            )
            logger.info(f"{ticker} {side_name}: Skipped - no liquidity to enter or exit {sizing}")
            return

        # Small orders pay proportionally more after per-order fee rounding.
        edge = self._edge_at_size(edge_raw, ask, size, side, exit_price, ticker=ticker)
        evaluated["edge_at_size"] = edge
        if edge < Config.MIN_EDGE_THRESHOLD:
            await self._capture_strategy_evaluation(
                evaluated, "rejected", "edge_below_threshold_at_size",
            )
            logger.info(
                f"{ticker} {side_name}: Skipped - edge {edge:.2%} after fees for "
                f"{size} contracts is below {Config.MIN_EDGE_THRESHOLD:.2%}"
            )
            return

        if not self._validate_entry_orderbook(
            ticker=ticker,
            side=side,
            price=ask,
            size=size,
            evidence=evaluated,
        ):
            self._orderbook_staleness_rejection_count += 1
            await self._capture_strategy_evaluation(
                evaluated, "rejected", "orderbook_validation_failed",
            )
            logger.info(f"{ticker} {side_name}: Skipped - Orderbook validation failed")
            return

        # Check liquidity and profitability
        should_trade, reason = check_market_liquidity_and_fees(
            market=market,
            orderbook=orderbook,
            edge=edge_raw,
            price=ask,
            size=size,
            side=side,
            liquidity_filter=self.liquidity_filter,
            fee_calculator=self.fee_calculator,
            exit_price=exit_price,
        )
        if not should_trade:
            await self._capture_strategy_evaluation(evaluated, "rejected", str(reason))
            logger.info(f"{ticker} {side_name}: Skipped - {reason}")
            return

        kalshi_prob = ask / 100.0
        risk_context = self._static_risk_context(
            ticker=ticker, side=side, market_metadata=market_metadata,
            odds_data=odds_data, team_code=team_code, outcome_count=outcome_count,
        )
        risk_context.update(contract_rules=rules, price_evidence=price_evidence)
        # Every entry carries all three Kelly sizes, so fills can be compared
        # across full, half and quarter Kelly from one run.
        risk_context.update(sizing_mode=Config.ENTRY_SIZING_MODE, kelly_sizes=kelly_sizes)
        if alert_id := _EVALUATION_ALERT_ID.get():
            risk_context['alert_id'] = alert_id
        if evaluation_sport := _EVALUATION_SPORT.get():
            risk_context["evaluation_sport"] = evaluation_sport
        # Calculate expected value
        expected_value = self.fee_calculator.calculate_profit_after_fees(
            edge=edge_raw,
            price=ask,
            size=size,
            side=side,
            exit_price=exit_price,
            ticker=ticker,
        )

        # Conditions known before submission, kept so fills can be grouped.
        # (The execution value model that refused entries was removed on
        # 14 Dec 2026: its configured odds rejected every 6-15c gap.)
        execution_value = self._execution_context(ticker, ask,
            self.orderbook_manager.get_best_bid(ticker, side), size, odds_data)
        if execution_value is not None:
            risk_context['execution_value'] = execution_value

        tracker = self.latency_tracker
        if tracker:
            try:
                alert = (odds_data or {}).get('_latency_alert') or alert_context(odds_data or {})
                matched_at = (odds_data or {}).get('_market_matched_at')
                alert = {**alert, 'execution_value': execution_value,
                         # Without a pending match, the mapping was cached before the alert.
                         'market_matched': {'wall_time': matched_at,
                                            'source': 'pending_alert' if matched_at else 'cached_mapping'}}
                risk_context['latency_signal'] = tracker.begin(
                    alert, ticker=ticker, side=side, fair_prob=fair_prob,
                    size=size, price=ask,
                    receipt_book=alert.get('receipt_books', {}).get(f'{ticker}:{side}'),
                )
            except Exception:
                logger.exception('Could not register latency signal')

        if not self.opportunity_scorer:
            order_id = await self.executor.execute_trade(
                ticker=ticker,
                side=side,
                action="buy",
                price=ask,
                size=size,
                edge=edge,
                sizing_edge=edge,
                pinnacle_price=fair_prob,
                kalshi_price=kalshi_prob,
                exit_monitor=self.exit_monitor,
                execution_context=self._entry_risk_context(
                    risk_context, ticker=ticker, side=side,
                ),
            )
            self._observe_betfair_entry(order_id, ticker, ask, size, fair_prob, odds_data, rules)
            return order_id is not None

        opportunity = self.opportunity_scorer.score_opportunity(
            ticker=ticker,
            side=side,
            action="buy",
            price=ask,
            size=size,
            edge=edge,
            market=market,
            orderbook=orderbook,
            expected_value=expected_value,
            pinnacle_limit=signal_fields["pinnacle_limit"],
        )

        # Only execute if opportunity meets scoring threshold
        if opportunity and self.opportunity_scorer.should_execute(opportunity):
            await self._capture_scored_opportunity(opportunity, "queued", None)
            self._queue_selective_opportunity(
                opportunity,
                pinnacle_price=fair_prob,
                kalshi_price=kalshi_prob,
                pinnacle_event_id=self._pinnacle_event_id_from_odds(odds_data),
                team_code=team_code,
                sizing_edge=edge,
                risk_context=risk_context,
            )
            if getattr(self, 'betfair_timing_observer', None) is not None:
                opportunity.execution['betfair_observation'] = odds_data
            return True
        elif opportunity:
            await self._capture_scored_opportunity(
                opportunity, "rejected", "score_below_threshold"
            )
            logger.info(
                f"{ticker} {side_name}: Skipped - Score too low "
                f"(score: {opportunity.total_score:.2f}, threshold: {self.opportunity_scorer.min_total_score:.2f})"
            )
        else:
            await self._capture_strategy_evaluation(
                evaluated, "rejected", "opportunity_scoring_failed",
            )
            logger.info(f"{ticker} {side_name}: Skipped - Failed opportunity scoring")

    async def _capture_strategy_evaluation(
        self, calculations: Dict[str, Any], decision: str, reason: str | None,
    ) -> None:
        board = getattr(self, 'live_edges', None)
        if board is not None:
            try:
                board.observe(calculations, decision, reason, _EVALUATION_SPORT.get())
            except Exception:
                logger.debug('Could not record a live edge', exc_info=True)
        recorder = self.event_recorder
        if recorder is None:
            return
        # Mode and sport let the dashboard's filters include evaluations.
        recorded = {"decision": decision, "reason": reason,
                    "operating_mode": Config.OPERATING_MODE, "sport": _EVALUATION_SPORT.get(), **calculations}
        if alert_id := _EVALUATION_ALERT_ID.get():
            recorded.setdefault('alert_id', alert_id)
        await recorder.capture(
            "strategy_evaluation", source="strategy", payload=recorded, normalized=recorded,
        )

    def _health_row(self, *, now, stream_age, pinnodds_connected, kalshi_connected, books_synchronized,
                    books_fresh, gap_count, dispatch, recent_rejections, auth_error_count):
        """Rate, errors and latency for each pipeline stage (see src/strategy/health_row.py)."""
        from src.strategy import health_row
        window = getattr(self, '_health_rates', None)
        if window is None:
            window = self._health_rates = health_row.RateWindow()

        def p95(samples):
            return self._nearest_percentile(samples, 0.95) if samples else None

        try:
            feed = self.pinnodds_feed
            matcher = getattr(getattr(self, 'mapping_pipeline', None), 'matcher', None)
            matcher_stats = matcher.get_stats() if matcher is not None and hasattr(matcher, 'get_stats') else {}
            health = self.pinnodds_health.status() if getattr(self, 'pinnodds_health', None) is not None else None
            applied = getattr(self.orderbook_manager, 'applied_updates', None)
            sent = getattr(self.executor, 'order_submission_times', None) or ()
            last_raw_odds = getattr(feed, 'last_raw_odds_at', None)
            last_strategy_alert = self._last_strategy_alert_at
            return health_row.build(
                window,
                pinnodds={'strategy_alerts': self._strategy_alert_count,
                          'dropped_events': getattr(feed, 'dropped_events_count', None),
                          'connected': pinnodds_connected,
                          'strategy_age_seconds': max(0.0, now - last_strategy_alert) if last_strategy_alert is not None else None,
                          'stream_age_seconds': stream_age,
                          'odds_age_seconds': max(0.0, now - last_raw_odds) if type(last_raw_odds) in (int, float) else None,
                          'raw_odds': getattr(feed, 'raw_odds_count', None),
                          'keepalives': getattr(feed, 'keepalive_comments', None),
                          'controls': getattr(feed, 'control_messages_count', None),
                          'malformed': getattr(feed, 'malformed_payload_count', None),
                          'normalized': getattr(feed, 'total_events_count', None),
                          'filtered_sports': getattr(feed, 'filtered_sport_count', None),
                          'unsupported_markets': getattr(feed, 'unsupported_market_count', None),
                          'unsupported_periods': getattr(feed, 'unsupported_period_count', None),
                          'incomplete': getattr(feed, 'incomplete_drop_count', None),
                          'coalesced': getattr(feed, 'coalesced_events_count', None),
                          'silent': stream_age is not None and stream_age > Config.PINNODDS_STREAM_IDLE_SECONDS,
                          'degraded': bool(health and health.get('degraded'))},
                matching={'lookups': matcher_stats.get('lookups'), 'api_failures': matcher_stats.get('api_failures'),
                          'consecutive_failures': matcher_stats.get('consecutive_failures'),
                          'pending': matcher_stats.get('pending'),
                          'decision_p95_ms': p95(self._pipeline_latencies)},
                books={'updates': sum(applied.values()) if isinstance(applied, dict) else None,
                       'sequence_gaps': gap_count, 'connected': kalshi_connected,
                       'synchronized': books_synchronized, 'fresh': books_fresh,
                       'dispatch_p95_ms': dispatch.get('delay_p95_ms')},
                orders={'sent_last_minute': sum(1 for t in sent if now - t <= 60),
                        'rejected_last_minute': recent_rejections,
                        'ack_p95_ms': p95(self.executor.order_ack_latencies_ms),
                        'auth_errors': auth_error_count >= Config.MAX_API_ERRORS,
                        'entries_allowed': self.executor.trading_mode() == 'active'},
                latency_limit_ms=Config.MAX_PIPELINE_LATENCY_MS,
            )
        except Exception:
            logger.warning('Could not build the health row', exc_info=True)
            return []

    def _match_review_status(self) -> Dict[str, Any]:
        """Esports rejections an alias could fix, with their candidate Kalshi games."""
        matcher = getattr(getattr(self, 'mapping_pipeline', None), 'matcher', None)
        review = getattr(matcher, 'review_rejections', None)
        rejections = []
        if callable(review):
            try:
                rejections = review()
            except Exception:
                logger.warning('Could not list matching rejections', exc_info=True)
        return {"rejections": rejections if isinstance(rejections, list) else [],
                "alias_file": Config.ESPORTS_TEAM_ALIASES_FILE}

    def _live_edges_status(self) -> Dict[str, Any]:
        """Recently evaluated markets priced against their current books, for the dashboard."""
        board = getattr(self, 'live_edges', None)
        thresholds = {
            "min_edge_cents": round(Config.MIN_EDGE_THRESHOLD * 100, 2),
            "max_spread_cents": round(Config.MAX_BID_ASK_SPREAD * 100, 2),
            "max_reference_age_seconds": Config.entry_reference_max_age(),
        }
        if board is None:
            return {"markets": [], **thresholds}
        books = self.orderbook_manager

        def quote(ticker):
            bid, ask = books.get_best_bid_ask(ticker, 'yes')
            return bid, ask, books.get_age_seconds(ticker) if books.is_ready(ticker) else None

        def edge(fair, ask, bid, ticker):
            return self._fee_adjusted_exit_edge(fair, ask, bid, 'yes', ticker=ticker)[2]

        def title(ticker):
            metadata = self.market_index.get_market_metadata(ticker) or {}
            return metadata.get('title')

        try:
            markets = board.snapshot(
                quote=quote, edge=edge, title=title,
                min_edge=Config.MIN_EDGE_THRESHOLD,
                max_spread_cents=Config.MAX_BID_ASK_SPREAD * 100,
                max_reference_age_seconds=Config.entry_reference_max_age(),
            )
        except Exception:
            logger.warning('Could not price live edges', exc_info=True)
            markets = []
        return {"markets": markets, **thresholds}

    async def _capture_rejection(self, reason: str, **details: Any) -> None:
        await self._capture_strategy_evaluation(details, "rejected", reason)

    async def _capture_scored_opportunity(
        self, opportunity, decision: str, reason: str | None,
    ) -> None:
        await self._capture_strategy_evaluation(self._scored_opportunity_details(opportunity), decision, reason)

    def _scored_opportunity_details(self, opportunity) -> Dict[str, Any]:
        execution = opportunity.execution or {}
        context = execution.get("risk_context") or {}
        signal = context.get("latency_signal") or {}
        return {
            "ticker": opportunity.ticker, "side": opportunity.side,
            "action": opportunity.action, "price": opportunity.price,
            "size": opportunity.size, "edge": opportunity.edge,
            "expected_value": opportunity.expected_value,
            "liquidity_score": opportunity.liquidity_score,
            "edge_score": opportunity.edge_score,
            "size_score": opportunity.size_score,
            "urgency_score": opportunity.urgency_score,
            "total_score": opportunity.total_score,
            "minimum_score": self.opportunity_scorer.min_total_score,
            "pinnacle_limit": getattr(opportunity, "pinnacle_limit", None),
            "sport": execution.get("evaluation_sport", _EVALUATION_SPORT.get()),
            "signal_id": signal.get("signal_id"),
            "alert_id": context.get("alert_id") or signal.get("alert_id") or _EVALUATION_ALERT_ID.get(),
            "orderbook_validation": execution.get("orderbook_validation"),
        }

    def _capture_ranked_drop(self, opportunity, reason: str) -> None:
        """Report queue removals without waiting for the capture writer."""
        logger.info("%s %s: Ranked entry dropped: %s", opportunity.ticker, opportunity.side, reason)
        reason = f"flush_{reason}"
        self._record_ranked_signal_rejection(opportunity, reason)
        if self.event_recorder is not None:
            details = self._scored_opportunity_details(opportunity)
            details.update(decision="rejected", reason=reason, operating_mode=Config.OPERATING_MODE)
            self.event_recorder.capture_nowait("strategy_evaluation", source="strategy", payload=details)

    def _record_ranked_signal_rejection(self, opportunity, reason: str) -> None:
        tracker = getattr(self, "latency_tracker", None)
        if tracker is not None:
            context = ((opportunity.execution or {}).get("risk_context") or {}).get("latency_signal")
            tracker.reject_signal(context, reason)

    @staticmethod
    def _static_risk_context(
        *,
        ticker: str,
        side: str,
        market_metadata: Dict[str, Any],
        odds_data: Dict[str, Any] | None,
        team_code: str | None,
        outcome_count: int | None,
    ) -> Dict[str, Any]:
        """Portfolio-risk dimensions for an entry that do not depend on the book.

        Both teams of one game are driven by the same result, so the Kalshi
        event is the correlation group. YES contracts on every outcome of an
        event form an exhaustive group whose combined payout is guaranteed,
        which lets the risk engine credit fully hedged exposure.
        """
        odds_data = odds_data or {}
        event_id = market_metadata.get("event_ticker") or PortfolioRiskEngine.event_id(
            {"ticker": ticker}
        )
        league = market_metadata.get("series_ticker")
        sport_id = odds_data.get("sport_id")
        context = {
            "event_id": event_id,
            "correlation_group": event_id,
            "sport": str(sport_id) if sport_id is not None else league,
            "league": league,
            "start_time": odds_data.get("starts"),
            "pinnacle_event_id": odds_data.get("id") or odds_data.get("event_id"),
            "source_updated_at": odds_data.get("source_updated_at"),
            "pinnodds_drop_pct": drop_percent(odds_data.get("pinnodds_drop")),
        }
        if side == "yes" and outcome_count and outcome_count >= 2:
            context.update(
                outcome_group=f"event:{event_id}",
                outcome=str(team_code or ticker),
                outcome_count=int(outcome_count),
            )
        return {key: value for key, value in context.items() if value is not None}

    def _entry_risk_context(
        self,
        context: Dict[str, Any],
        *,
        ticker: str,
        side: str,
    ) -> Dict[str, Any]:
        """Add live spread and exit-side depth to a static risk context.

        Losses are realized by selling into the bid, so the depth that bounds
        them is the dollar size resting at the same contract's best bid.
        Unknown liquidity is left out, which the risk engine penalizes.
        """
        context = dict(context)
        try:
            bid, ask = self.orderbook_manager.get_best_bid_ask(ticker, side)
            if isinstance(bid, bool) or isinstance(ask, bool):
                return context
            if not (isinstance(bid, int) and isinstance(ask, int) and 0 < bid < ask < 100):
                return context
            context["spread_cents"] = ask - bid
            depth = self.orderbook_manager.get_depth(ticker, side, bid)
        except Exception:
            logger.debug("Could not read book liquidity for %s %s", ticker, side, exc_info=True)
            return context
        if isinstance(depth, (int, float)) and not isinstance(depth, bool) and depth > 0:
            context["book_depth_dollars"] = depth * bid / 100.0
        return context

    def _note_pinnacle_activity(self, odds_data: Dict[str, Any] | None, now: float | None = None) -> None:
        """Track silence and reopening per Pinnacle esports game (see PINNACLE_REOPEN_*).

        Called for every drop received and again when one is dispatched. Only
        silence on a connected stream counts: while this client was away it
        cannot tell whether Pinnacle was quiet. The first alert seen for a game
        is not a reopen, because there is no earlier silence to judge.
        """
        event_id = self._pinnacle_event_id_from_odds(odds_data)
        if event_id is None or odds_data.get('sport_id') != ESPORTS_SPORT_ID:
            return
        now = time.monotonic() if now is None else now
        last_seen = self.__dict__.setdefault('_pinnacle_last_alert_at', {})
        reopened = self.__dict__.setdefault('_pinnacle_reopened', {})
        previous = last_seen.get(event_id)
        last_seen[event_id] = now
        if previous is None:
            return
        connected = getattr(getattr(self, 'pinnodds_feed', None), 'connected_monotonic', None)
        listening = connected if isinstance(connected, (int, float)) and not isinstance(connected, bool) else previous
        silence = now - max(previous, listening)
        state = reopened.get(event_id)
        if state and (previous - state['steady_since'] >= self.PINNACLE_REOPEN_ENTRY_BLOCK_SECONDS
                      or now - state['reopened_at'] >= self.PINNACLE_REOPEN_MAX_SECONDS):
            reopened.pop(event_id)  # settled: later pauses are ordinary ones
            state = None
        if silence >= self.PINNACLE_REOPEN_GAP_SECONDS and state is None:
            reopened[event_id] = {'reopened_at': now, 'steady_since': now, 'silence': silence}
            logger.info("Pinnacle event %s reopened after %.0fs without alerts; entries wait for %.0fs of steady alerts",
                        event_id, silence, self.PINNACLE_REOPEN_ENTRY_BLOCK_SECONDS)
        elif state and silence >= self.PINNACLE_REOPEN_STEADY_SECONDS:
            state['steady_since'] = now
        if len(last_seen) > 20000:  # games long finished
            cutoff = now - 6 * 3600
            for key in [k for k, t in last_seen.items() if t < cutoff]:
                last_seen.pop(key, None)
                reopened.pop(key, None)

    def _pinnacle_reopen_block(self, odds_data: Dict[str, Any] | None,
                               now: float | None = None) -> Dict[str, Any] | None:
        """Evidence that this game's Pinnacle market reopened too recently to enter, or None."""
        event_id = self._pinnacle_event_id_from_odds(odds_data)
        state = self.__dict__.get('_pinnacle_reopened', {}).get(event_id) if event_id else None
        if state is None:
            return None
        now = time.monotonic() if now is None else now
        steady, since = now - state['steady_since'], now - state['reopened_at']
        if steady >= self.PINNACLE_REOPEN_ENTRY_BLOCK_SECONDS or since >= self.PINNACLE_REOPEN_MAX_SECONDS:
            return None
        return {'pinnacle_event_id': event_id, 'seconds_since_reopen': round(since, 1),
                'steady_seconds': round(steady, 1), 'silent_seconds_before_reopen': round(state['silence'], 1),
                'reopen_block_seconds': self.PINNACLE_REOPEN_ENTRY_BLOCK_SECONDS}

    @staticmethod
    def _pinnacle_event_id_from_odds(odds_data: Dict[str, Any] | None) -> str | None:
        if not odds_data:
            return None
        event_id = odds_data.get("id") or odds_data.get("event_id")
        return str(event_id) if event_id is not None else None

    @property
    def market_index(self):
        """Kalshi market metadata."""
        return self.mapping_pipeline.market_index

    def _paper_latency_seconds(self, ticker: str) -> float:
        """Round trip to Kalshi for a paper order, resolved at startup."""
        resolved = getattr(self, 'paper_latency', None)
        if resolved:
            return resolved['latency_ms'] / 1000
        return Config.SHADOW_KALSHI_LATENCY_MS / 1000

    def _paper_trading_status(self) -> Optional[Dict[str, Any]]:
        resolved = getattr(self, 'paper_latency', None)
        if getattr(self, 'paper_exchange', None) is None or not resolved:
            return None
        return {**resolved, "latency_jitter": Config.SHADOW_LATENCY_JITTER}

    def _paper_on_kalshi_book(self, update: Dict[str, Any]) -> None:
        ticker = (update.get('msg') or {}).get('market_ticker') if isinstance(update, dict) else None
        if ticker:
            self.paper_exchange.on_book_update(ticker)

    def _paper_on_kalshi_trade(self, update: Dict[str, Any]) -> None:
        """Kalshi public trade: a taker buying YES can reach a resting paper sell."""
        if not isinstance(update, dict) or update.get('type') != 'trade':
            return
        msg = update.get('msg') if isinstance(update.get('msg'), dict) else update
        if msg.get('is_block_trade') or not msg.get('market_ticker'):
            return
        try:
            quantity = float(msg['count_fp'])
            yes_price = float(msg['yes_price_dollars']) * 100
        except (KeyError, TypeError, ValueError):
            return
        taker = msg.get('taker_outcome_side') or msg.get('taker_side')
        self.paper_exchange.on_trade(msg['market_ticker'], taker == 'yes', yes_price, quantity,
                                     trade_id=msg.get('trade_id'))

    async def _fresh_fair_prob(
        self, event: Dict[str, Any], ticker: str, *, check_probabilities: list | None = None,
    ) -> Optional[float]:
        """Fresh primary and optional check probabilities from the same normalization."""
        if check_probabilities is not None:
            return await self.mapping_pipeline.get_fresh_fair_prob_for_ticker(
                event, ticker, check_probabilities=check_probabilities)
        return await self.mapping_pipeline.get_fresh_fair_prob_for_ticker(event, ticker)

    def _contract_rules_check(self, event, ticker):
        from src.matching.contract_rules import ContractRuleBook
        book = getattr(self, '_contract_rule_book', None)
        if book is None or str(book.path) != str(Path(Config.CONTRACT_RULES_FILE)):
            book = self._contract_rule_book = ContractRuleBook(Config.CONTRACT_RULES_FILE)
        result = book.check(event or {}, ticker, self.market_index.get_market_metadata(ticker) or {})
        if not result['verified']:
            # Contract-rule reviews never block trading (paper or live). The
            # review outcome is kept as review_reason for analysis only.
            return {**result, 'verified': True, 'reason': 'contract_rules_not_enforced',
                    'review_reason': result['reason'], 'betfair_compatible': False}
        return result

    async def _verified_rest_snapshot(self, event):
        """Coalesce bounded REST observations without renewing alert freshness.

        When it returns None, ``_rest_check_failure(event)`` says why.
        """
        from src.matching.contract_rules import digest, source_identity
        event_id = str(event.get('id') or event.get('event_id') or '')
        key = (event_id, digest(source_identity(event)), str(event.get('source_updated_at')),
               str(event.get('alert_id')))
        cache = getattr(self, '_verified_price_cache', None)
        if cache is None:
            cache = self._verified_price_cache = OrderedDict()
            self._verified_price_tasks = {}

        def mismatch(snapshot):
            """Why a REST copy cannot confirm this alert, or None when it can."""
            if not isinstance(snapshot, dict):
                return 'no_rest_copy', {}
            if snapshot.get('source') != 'pinnodds_rest_verification':
                return 'not_a_rest_copy', {'source': snapshot.get('source')}
            if snapshot.get('outcome_count') != event.get('outcome_count'):
                return 'outcome_count_mismatch', {'rest': snapshot.get('outcome_count'),
                                                  'alert': event.get('outcome_count')}
            if snapshot.get('period', 0) != event.get('period', 0):
                return 'period_mismatch', {'rest': snapshot.get('period', 0), 'alert': event.get('period', 0)}
            stamp, age, duration = (snapshot.get('observation_monotonic'), snapshot.get('board_age_seconds'),
                                    snapshot.get('request_duration_seconds'))
            if not (all(isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)
                        for v in (stamp, age, duration)) and age >= 0 and duration >= 0
                    and time.monotonic() >= stamp):
                return 'invalid_rest_timing', {'board_age_seconds': age, 'request_seconds': duration}
            total = time.monotonic() - stamp + age + duration
            if not 0 <= total <= Config.VERIFIED_PRICE_MAX_AGE_SECONDS:
                return 'rest_copy_too_old', {'board_age_seconds': age, 'request_seconds': round(duration, 3),
                                             'total_seconds': round(total, 3),
                                             'limit_seconds': Config.VERIFIED_PRICE_MAX_AGE_SECONDS}
            return None

        snapshot = cache.get(key)
        if snapshot is not None and mismatch(snapshot) is None:
            cache.move_to_end(key)
            return snapshot
        tasks = self._verified_price_tasks
        if key not in tasks:
            if len(tasks) >= 32:
                self._note_rest_check_failure(event_id, 'too_many_checks_in_flight', in_flight=len(tasks))
                return None
            async def observe():
                try:
                    value = await self.pinnodds_feed.verify_rest_event(
                        event, timeout_seconds=Config.PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS)
                    if value is None:
                        failure = (getattr(self.pinnodds_feed, 'verification_failure', lambda _key: None)(event_id)
                                   or {'reason': 'no_rest_copy', 'evidence': {}})
                        self._note_rest_check_failure(event_id, failure['reason'], log=False,
                                                      **failure.get('evidence', {}))
                        return None
                    problem = mismatch(value)
                    if problem is None:
                        cache[key] = value
                        while len(cache) > 5000:
                            cache.popitem(last=False)
                        return value
                    self._note_rest_check_failure(event_id, problem[0], **problem[1])
                    return None
                except Exception:
                    logger.warning('Current Pinnodds price observation unavailable for %s', event_id, exc_info=True)
                    self._note_rest_check_failure(event_id, 'observation_error', log=False)
                    return None
                finally:
                    tasks.pop(key, None)
            task = asyncio.create_task(observe())
            tasks[key] = task
            self._reevaluation_tasks.add(task)
            task.add_done_callback(self._reevaluation_tasks.discard)
        return await asyncio.shield(tasks[key])

    def _log_due(self, key, seconds: float) -> bool:
        """Whether a repeating log line for ``key`` may be written again."""
        logged, now = self.__dict__.setdefault('_repeating_logs', {}), time.monotonic()
        if now - logged.get(key, -math.inf) < seconds:
            return False
        if len(logged) > 1000:
            logged.clear()
        logged[key] = now
        return True

    def _held_rest_copy(self, event):
        """The latest REST copy of a held game's Pinnacle prices, or None.

        Never waits: it returns the copy in hand and, at most once per
        HELD_PRICE_REFRESH_SECONDS, starts a background refresh. A copy may be
        up to PINNODDS_ENTRY_MAX_AGE_SECONDS old when it arrives and ages from
        there, so callers judge its age themselves (``_rest_copy_age``).
        """
        from src.matching.contract_rules import digest, source_identity
        event_id = str(event.get('id') or event.get('event_id') or '')
        copies = self.__dict__.setdefault('_held_rest_copies', OrderedDict())
        key = (event_id, digest(source_identity(event)))
        held = copies.setdefault(key, {'copy': None, 'requested_at': -math.inf, 'task': None})
        copies.move_to_end(key)
        while len(copies) > 256:
            copies.popitem(last=False)
        now = time.monotonic()
        if held['task'] is None and now - held['requested_at'] >= self.HELD_PRICE_REFRESH_SECONDS:
            held['requested_at'] = now

            async def refresh():
                try:
                    copy = await self.pinnodds_feed.verify_rest_event(
                        event, timeout_seconds=Config.PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS,
                        max_age_seconds=Config.PINNODDS_ENTRY_MAX_AGE_SECONDS)
                    if copy is not None:
                        held['copy'] = copy
                        return
                    failure = (getattr(self.pinnodds_feed, 'verification_failure', lambda _key: None)(event_id)
                               or {'reason': 'no_rest_copy', 'evidence': {}})
                    self._note_rest_check_failure(event_id, failure['reason'], log=False,
                                                  **failure.get('evidence', {}))
                except Exception:
                    logger.warning('Held Pinnodds price unavailable for %s', event_id, exc_info=True)
                    self._note_rest_check_failure(event_id, 'observation_error', log=False)
                finally:
                    held['task'] = None

            task = held['task'] = asyncio.create_task(refresh())
            self._reevaluation_tasks.add(task)
            task.add_done_callback(self._reevaluation_tasks.discard)
        return held['copy']

    @staticmethod
    def _rest_copy_age(copy, event) -> Optional[float]:
        """Seconds since Pinnacle's board behind a REST copy, or None when the
        copy cannot price the same contract as ``event``."""
        if (not isinstance(copy, dict) or copy.get('source') != 'pinnodds_rest_verification'
                or copy.get('outcome_count') != event.get('outcome_count')
                or copy.get('period', 0) != event.get('period', 0)):
            return None
        stamp, age, duration = (copy.get('observation_monotonic'), copy.get('board_age_seconds'),
                                copy.get('request_duration_seconds'))
        if not all(isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)
                   for v in (stamp, age, duration)):
            return None
        since = time.monotonic() - stamp
        return since + age + duration if min(since, age, duration) >= 0 else None

    @staticmethod
    def _board_after_alert(age: float, event) -> bool:
        """Whether a board ``age`` seconds old was read after ``event`` arrived.

        An earlier board may not show the alert's move yet; using it would look
        like the edge vanishing right after an entry.
        """
        return time.time() - age > (event.get('received_at') or 0.0)

    def _note_rest_check_failure(self, event_id, reason, *, log=True, **evidence):
        """Keep (and log) why an entry price check for this event produced no REST copy."""
        failures = getattr(self, '_rest_check_failures', None)
        if failures is None:
            failures = self._rest_check_failures = OrderedDict()
        failures.pop(str(event_id), None)
        failures[str(event_id)] = {'reason': reason, 'evidence': evidence}
        while len(failures) > 1000:
            failures.popitem(last=False)
        if log:
            logger.warning('Entry price check for event %s failed: %s %s', event_id, reason,
                           json.dumps(evidence, sort_keys=True, default=str))

    def _rest_check_failure(self, event) -> Dict[str, Any]:
        failures = getattr(self, '_rest_check_failures', None) or {}
        event_id = str((event or {}).get('id') or (event or {}).get('event_id') or '')
        return failures.get(event_id) or {'reason': 'unknown', 'evidence': {}}

    async def _verified_price(self, event, ticker, fair_prob, *, stage='decision', snapshot=None):
        """Return fresh Pinnodds-only price evidence.

        A refusal keeps reason ``current_price_unverified`` and says why in
        ``failure`` and ``failure_evidence``; every refusal is also logged.
        """
        def refused(failure, **evidence):
            # Exits re-check on every book update; log one refusal per period.
            if stage != 'exit' or self._log_due(('exit_price', ticker, failure), 10.0):
                logger.warning('%s: current price unverified (%s) - %s %s', ticker, stage, failure,
                               json.dumps(evidence, sort_keys=True, default=str))
            return None, dict(status='recent_alert', verified=False, reason='current_price_unverified',
                              failure=failure, failure_evidence=evidence)

        if not Config.pinnodds_rest_verification_for():
            source = event.get('source_updated_at')
            if event.get('source') not in ('pinnodds_sse_drop', 'pinnodds_sse_event'):
                return refused('not_a_stream_alert', source=event.get('source'))
            if type(source) not in (int, float) or not math.isfinite(source):
                return refused('alert_without_source_time')
            if type(fair_prob) not in (int, float) or not 0 < fair_prob < 1:
                return refused('invalid_fair_price', fair_probability=fair_prob)
            age = time.time() - source
            if not 0 <= age <= Config.VERIFIED_PRICE_MAX_AGE_SECONDS:
                return refused('alert_too_old', alert_age_seconds=round(age, 3),
                               limit_seconds=Config.VERIFIED_PRICE_MAX_AGE_SECONDS)
            return fair_prob, dict(status='verified_price', verified=True,
                source='pinnodds_sse', quote_age_seconds=age, fair_probability=fair_prob,
                valid_until_monotonic=time.monotonic() + Config.VERIFIED_PRICE_MAX_AGE_SECONDS - age)
        if snapshot is None:
            if stage == 'exit':
                snapshot = self._held_rest_copy(event)
                age = self._rest_copy_age(snapshot, event)
                if age is not None and not self._board_after_alert(age, event):
                    return refused('board_older_than_alert', board_age_seconds=round(age, 3))
            else:
                snapshot = await self._verified_rest_snapshot(event)
            if not isinstance(snapshot, dict):
                failure = self._rest_check_failure(event)
                return refused(failure['reason'], **failure['evidence'])
        if not isinstance(snapshot, dict):
            return refused('no_rest_copy')
        stamp, age, duration = (snapshot.get('observation_monotonic'), snapshot.get('board_age_seconds'),
                                snapshot.get('request_duration_seconds'))
        if snapshot.get('source') != 'pinnodds_rest_verification':
            return refused('not_a_rest_copy', source=snapshot.get('source'))
        if snapshot.get('outcome_count') != event.get('outcome_count'):
            return refused('outcome_count_mismatch', rest=snapshot.get('outcome_count'),
                           alert=event.get('outcome_count'))
        if snapshot.get('period', 0) != event.get('period', 0):
            return refused('period_mismatch', rest=snapshot.get('period', 0), alert=event.get('period', 0))
        if (any(not isinstance(v, (int, float)) or isinstance(v, bool) or not math.isfinite(v)
                for v in (stamp, age, duration)) or age < 0 or duration < 0 or time.monotonic() < stamp):
            return refused('invalid_rest_timing', board_age_seconds=age, request_seconds=duration)
        def expired_rest_copy():
            total = time.monotonic() - stamp + age + duration
            return refused('rest_copy_too_old', board_age_seconds=age, request_seconds=round(duration, 3),
                           total_seconds=round(total, 3), limit_seconds=Config.VERIFIED_PRICE_MAX_AGE_SECONDS)

        deadline = stamp + Config.VERIFIED_PRICE_MAX_AGE_SECONDS - age - duration
        if time.monotonic() > deadline:
            return expired_rest_copy()
        probability = await self._fresh_fair_prob(snapshot, ticker)
        if time.monotonic() > deadline:
            return expired_rest_copy()
        if (not isinstance(probability, (int, float)) or isinstance(probability, bool)
                or not math.isfinite(probability) or not 0 < probability < 1):
            # The REST copy did not normalize, match or price this market.
            return refused('no_fair_price_from_rest_copy', probability=probability,
                           league=snapshot.get('league'), sport_id=snapshot.get('sport_id'),
                           home=snapshot.get('home'), away=snapshot.get('away'), starts=snapshot.get('starts'))
        return min(fair_prob, probability), dict(status='verified_price', verified=True,
            source='pinnodds_rest', observation_monotonic=stamp, board_age_seconds=age,
            fair_probability=min(fair_prob, probability),
            valid_until_monotonic=deadline)

    async def _kelly_sizes(self, ticker, edge, ask, headroom):
        """Full, half and quarter Kelly sizes for this entry, before liquidity caps.

        The per-minute contract headroom is applied as for the traded size.
        Recording never blocks an entry: on any error it records nothing.
        """
        try:
            sizes = await self.position_manager.kelly_sizes(ticker, edge, ask)
        except Exception:
            logger.debug("Could not record Kelly sizes for %s", ticker, exc_info=True)
            return None
        if not isinstance(sizes, dict):
            return None
        if isinstance(headroom, int) and not isinstance(headroom, bool):
            sizes = {name: min(size, headroom) for name, size in sizes.items()}
        return sizes

    def _execution_context(self, ticker, ask, bid, size, odds_data):
        """The entry's execution cohort (sport, price age, spread, depth, delay).

        Recorded with the entry so closed positions can be grouped by the
        conditions known before submission. It never refuses an entry.
        """
        if (isinstance(bid, bool) or not isinstance(bid, (int, float)) or not math.isfinite(bid)
                or isinstance(ask, bool) or not isinstance(ask, (int, float)) or not 0 < bid < ask):
            return None
        from src.strategy.net_execution import execution_cohort
        elapsed = 0.0
        stamp = (odds_data or {}).get('alert_received_monotonic_ns')
        if isinstance(stamp, int):
            elapsed = max(0.0, (time.monotonic_ns() - stamp) / 1e9)
        depth = self.orderbook_manager.get_depth(ticker, 'yes', bid)
        cohort = execution_cohort((odds_data or {}).get('sport_id'),
            self._pinnacle_reference_age(odds_data or {}), ask - bid,
            size / depth if isinstance(depth, (int, float)) and depth > 0 else None, elapsed)
        return dict(execution_cohort=cohort, horizon_seconds=elapsed)

    async def _recent_fair_value(self, ticker: str, side: str) -> Optional[float]:
        """The newest Pinnacle fair value of a held market, at most
        PINNODDS_ENTRY_MAX_AGE_SECONDS old, or None.

        The stream carries price drops only, so a held game is often silent for
        longer than that; the shared REST copy (``_held_rest_copy``) fills the
        gaps. The alert wins until a board read after it is in
        (``_board_after_alert``).
        """
        if side != 'yes':
            return None
        event_id = self._ticker_pinnacle_event.get(ticker)
        if not event_id:
            return None
        limit = Config.PINNODDS_ENTRY_MAX_AGE_SECONDS
        # The latest alert identifies the game to REST long after its own
        # prices are too old to use.
        known = self.__dict__.setdefault('_held_pinnacle_events', OrderedDict())
        latest = self.pinnodds_feed.get_latest_pipeline_event(
            event_id, max_age_seconds=Config.PINNODDS_STALENESS_SECONDS)
        if latest:
            known[event_id] = latest
            known.move_to_end(event_id)
            while len(known) > 256:
                known.popitem(last=False)
        event = known.get(event_id)
        if not event:
            return None
        now = time.time()
        copy = self._held_rest_copy(event) if Config.pinnodds_rest_verification_for() else None
        age = self._rest_copy_age(copy, event)
        if age is not None and age <= limit and self._board_after_alert(age, event):
            source, priced_at = copy, now - age
        else:
            source = self.pinnodds_feed.get_latest_pipeline_event(event_id, max_age_seconds=limit)
            priced_at = (source or {}).get('source_updated_at') or now - limit
        recent = self.__dict__.setdefault('_held_fair_values', {})
        if source and self._contract_rules_check(event, ticker)['verified']:
            fair_prob = await self._fresh_fair_prob(source, ticker)
            if (isinstance(fair_prob, (int, float)) and not isinstance(fair_prob, bool)
                    and 0 < fair_prob < 1):
                if len(recent) > 256:
                    recent.clear()
                recent[ticker] = (fair_prob, priced_at)
                return fair_prob
        # Between an alert and the next board neither may price the market for
        # a moment; the last value stands until it is too old itself.
        fair_prob, priced_at = recent.get(ticker, (None, 0.0))
        return fair_prob if now - priced_at <= limit else None

    async def _live_fair_value(self, ticker: str, side: str) -> Optional[float]:
        """Only a currently verified price may move a held position's target."""
        if side != 'yes':
            return None
        target_info = self.exit_monitor.position_targets.get(f'{ticker}:{side}', {})
        target_info['price_evidence'] = dict(status='unverified', verified=False, reason='current_price_unavailable')
        event_id = self._ticker_pinnacle_event.get(ticker)
        if not event_id:
            return None
        event = self.pinnodds_feed.get_latest_pipeline_event(
            event_id, max_age_seconds=Config.PINNODDS_STALENESS_SECONDS,
        )
        if not event:
            return None
        fair_prob = await self._fresh_fair_prob(event, ticker)
        if fair_prob is None or not 0 < fair_prob < 1:
            return None
        if not self._contract_rules_check(event, ticker)['verified']:
            return None
        verified, evidence = await self._verified_price(event, ticker, fair_prob, stage='exit')
        self.exit_monitor.position_targets.get(f'{ticker}:{side}', {}).update(price_evidence=evidence)
        return verified

    def _queue_selective_opportunity(
        self,
        opportunity,
        *,
        pinnacle_price: float,
        kalshi_price: float,
        pinnacle_event_id: str | None = None,
        team_code: str | None = None,
        sizing_edge: float | None = None,
        risk_context: Dict[str, Any] | None = None,
    ) -> None:
        """Track a scored opportunity for ranked selective execution."""
        opportunity.execution = {
            'pinnacle_price': pinnacle_price,
            'kalshi_price': kalshi_price,
            'pinnacle_event_id': pinnacle_event_id,
            'team_code': team_code,
            'sizing_edge': sizing_edge,
            'risk_context': dict(risk_context or {}),
            'exit_monitor': self.exit_monitor,
            'evaluation_sport': _EVALUATION_SPORT.get(),
        }
        self.opportunity_scorer.add_opportunity(opportunity)
        # handle_odds_update signals the flush after evaluating every market
        # in the update, so all of its candidates are ranked together.
        self._selective_flush_pending = True

    async def _resolve_fresh_pinnacle_price(
        self,
        opportunity,
        side: str,
    ) -> Optional[float]:
        """Refresh Pinnacle fair value for a queued selective opportunity."""
        execution = opportunity.execution or {}
        event_id = execution.get('pinnacle_event_id')
        team_code = execution.get('team_code')
        if not event_id or not team_code:
            return None

        max_age_seconds = Config.entry_reference_max_age()
        pinnacle_event = self.pinnodds_feed.get_latest_pipeline_event(
            str(event_id),
            max_age_seconds=max_age_seconds,
        )
        if not pinnacle_event:
            pinnacle_event = await self.pinnodds_feed.get_fresh_pipeline_event(
                str(event_id), max_age_seconds=max_age_seconds,
            )
            if not pinnacle_event:
                return None

        fair_prob = await self._fresh_fair_prob(
            pinnacle_event,
            opportunity.ticker,
        )
        if fair_prob is None or fair_prob <= 0:
            return None

        contract_fair = fair_prob if side == 'yes' else 1.0 - fair_prob
        tracker = self.latency_tracker
        if tracker:
            tracker.refresh((execution.get('risk_context') or {}).get('latency_signal'),
                            pinnacle_event, contract_fair)
        return contract_fair

    async def _validate_queued_entry(self, metadata: Dict[str, Any]) -> Optional[str]:
        """Recheck the original limit against current signals before submission."""
        monitor = self.exit_monitor
        if f"{metadata.get('ticker')}:{metadata.get('side')}" in getattr(monitor, 'operator_exit_positions', set()):
            return 'operator_exit_in_progress'
        block = await self.position_manager.urgent_entry_block_reason(metadata.get('ticker'))
        if block:
            return block
        if metadata.get("side") != "yes":
            return "yes_only_entries"
        health = self.pinnodds_health
        if health is not None and health.degraded:
            # Alerts can look fresh while the feed behind them is degraded.
            return "pinnodds_upstream_degraded"
        context = metadata.get("execution_context") or {}
        event_id = context.get("pinnacle_event_id")
        if not event_id:
            return "missing_pinnacle_event"
        event = self.pinnodds_feed.get_latest_pipeline_event(
            str(event_id), max_age_seconds=Config.entry_reference_max_age(),
        )
        if not event:
            event = await self.pinnodds_feed.get_fresh_pipeline_event(
                str(event_id), max_age_seconds=Config.entry_reference_max_age(),
            )
            if not event:
                return "stale_pinnacle_signal"
        ticker, side = metadata["ticker"], metadata["side"]
        rules = self._contract_rules_check(event, ticker)
        context['contract_rules'] = rules
        if not rules['verified']:
            return rules['reason']
        check_probabilities = []
        fair_prob = await self._fresh_fair_prob(event, ticker, check_probabilities=check_probabilities)
        if fair_prob is None:
            return "mapping_invalidated"
        latest_event = self.pinnodds_feed.get_latest_pipeline_event(
            str(event_id), max_age_seconds=Config.entry_reference_max_age(),
        )
        if latest_event != event:
            return "pinnacle_signal_changed"
        snapshot = None
        if (Config.pinnodds_rest_verification_for()
                and Config.OPERATING_MODE != "replay"):
            snapshot = await self._verified_rest_snapshot(event)
            if snapshot is None:
                await self._record_rest_verification(ticker, context, False, 'unavailable')
                return "pinnodds_rest_unavailable"
            rest_fair = await self._fresh_fair_prob(
                snapshot, ticker, check_probabilities=check_probabilities)
            if rest_fair is None:
                await self._record_rest_verification(ticker, context, False, 'mapping_invalidated')
                return "rest_mapping_invalidated"
            if time.monotonic() - snapshot["observation_monotonic"] > Config.PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS:
                await self._record_rest_verification(ticker, context, False, 'expired')
                return "pinnodds_rest_expired"
            if self.pinnodds_feed.get_latest_pipeline_event(
                str(event_id), max_age_seconds=Config.entry_reference_max_age(),
            ) != event:
                return "pinnacle_signal_changed"
            context["pinnodds_rest_verification"] = {
                "source_updated_at": None,
                "observation_received_at": snapshot["observation_received_at"],
                "board_age_seconds": snapshot["board_age_seconds"],
                "request_duration_seconds": snapshot["request_duration_seconds"],
                "fair_probability": rest_fair,
            }
            fair_prob = min(fair_prob, rest_fair)
            await self._record_rest_verification(ticker, context, True, 'snapshot_confirmed')
        verified_fair, proof = await self._verified_price(
            event, ticker, fair_prob, stage='submission', snapshot=snapshot)
        context['price_evidence'] = proof
        if verified_fair is None:
            return 'current_price_unverified'
        fair_prob = verified_fair
        # The age of the price this entry is sent on; it travels with the
        # position to its exits, where Analytics groups P&L by it.
        context["pinnacle_reference_age_seconds"] = self._pinnacle_reference_age(event)
        # Only YES entries reach here, so fair_prob is already the contract's.
        tracker = self.latency_tracker
        if tracker:
            tracker.refresh(context.get('latency_signal'), event, fair_prob)
        price, size = metadata["price"], metadata["quantity"]
        signal = context.get('latency_signal') or {}
        if price > signal.get('approved_entry_price_cents', price):
            return 'original_entry_limit_exceeded'
        _bid, ask = self.orderbook_manager.get_best_bid_ask(ticker, side)
        if ask is None or ask > price:
            return 'original_entry_limit_no_longer_executable'
        context.pop('orderbook_validation', None)
        if not self._validate_entry_orderbook(
            ticker=ticker, side=side, price=price, size=size, evidence=context,
        ):
            return "orderbook_validation_failed"
        capacity, _ = self._cap_size_to_liquidity(ticker, side, price, size,
            exclude_client_order_id=metadata.get('client_order_id'))
        if capacity < size:
            return 'entry_exit_depth_insufficient'
        bid = self.orderbook_manager.get_best_bid(ticker, side)
        _raw, _exit_price, edge = self._fee_adjusted_exit_edge(
            fair_prob, price, bid, side, size=size, ticker=ticker,
        )
        if edge is None or edge < Config.MIN_EDGE_THRESHOLD:
            return "entry_edge_expired"
        for check_fair in check_probabilities:
            if (isinstance(check_fair, bool) or not isinstance(check_fair, (int, float))
                    or not math.isfinite(check_fair) or not 0 < check_fair < 1):
                return "devig_sensitive_edge"
            check_edge = self._fee_adjusted_exit_edge(
                check_fair, price, bid, side, size=size, ticker=ticker,
            )[2]
            if check_edge is None or check_edge < Config.MIN_EDGE_THRESHOLD:
                return "devig_sensitive_edge"
        original_receipt = (signal.get('received') or {}).get('monotonic_ns')
        value = self._execution_context(ticker, price, bid, size,
            {**event, **({'alert_received_monotonic_ns': original_receipt} if original_receipt else {})})
        if value is not None:
            context['execution_value'] = value
        if self.pinnodds_feed.get_latest_pipeline_event(
                str(event_id), max_age_seconds=Config.entry_reference_max_age()) != event:
            return 'pinnacle_signal_changed'
        if time.monotonic() > proof['valid_until_monotonic']:
            return 'current_price_verification_expired'
        rules = self._contract_rules_check(event, ticker)
        if not rules['verified']:
            return rules['reason']
        return None

    # Alerts seen without `limit` before PINNACLE_MIN_LIMIT is reported as unusable.
    LIMIT_FIELD_SAMPLE = 20

    def _pinnacle_limit_field_missing(self) -> Optional[Dict[str, Any]]:
        """Details when a minimum stake limit is set but no alert has carried ``limit``."""
        if not Config.pinnacle_min_limit_enabled():
            return None
        feed = self.pinnodds_feed
        present = getattr(feed, "limit_present_count", 0)
        missing = getattr(feed, "limit_missing_count", 0)
        if not isinstance(present, int) or not isinstance(missing, int):
            return None
        if present or missing < self.LIMIT_FIELD_SAMPLE:
            return None
        if not getattr(self, "_limit_field_warning_logged", False):
            self._limit_field_warning_logged = True
            logger.critical(
                "PINNACLE_MIN_LIMIT is set, but none of the last %d Pinnodds alerts carried `limit`: "
                "every entry is rejected as pinnacle_limit_missing. Set PINNACLE_MIN_LIMIT=0 "
                "(and PINNACLE_MIN_LIMIT_BY_SPORT empty) unless the feed sends the field.", missing)
        return {"alerts_without_limit": missing, "alerts_with_limit": present}

    def _event_outcome_count(self, pinnacle_event: Dict[str, Any]) -> Optional[int]:
        """Read the moneyline outcome count from the Pinnodds sport board."""
        board = getattr(self, "pinnodds_structure_boards", {}).get(pinnacle_event.get("sport_id"))
        event_id = pinnacle_event.get("event_id", pinnacle_event.get("id"))
        if board is None or event_id is None:
            return None
        return board.outcome_count(event_id)

    def _observe_betfair_entry(self, order_id, ticker, price, size, fair, event, rules):
        observer = getattr(self, 'betfair_timing_observer', None)
        if observer is not None and order_id:
            try:
                observer.submit(order_id, ticker, price, size, fair, event,
                                self._ticker_pinnacle_role.get(ticker), rules.get('betfair_compatible') is True)
            except Exception:
                logger.exception('Could not queue Betfair entry timing for %s', ticker)

    async def _record_rest_verification(self, ticker, context, verified, reason):
        recorder = self.event_recorder
        if recorder is not None:
            payload = {'ticker': ticker, 'sport': context.get('sport', 'Unknown'),
                       'operating_mode': Config.OPERATING_MODE, 'mode': 'enforce', 'stage': 'queued_entry',
                       'verified': verified, 'reason': reason, 'source_updated_at': None}
            await recorder.capture('pinnodds_rest_verification', source='pinnodds', payload=payload, normalized=payload)

    async def _record_flush_drop(self, opportunity, reason: str) -> None:
        """Record a queued entry that was not sent, without ever stopping the flush."""
        reason = reason if reason.startswith("flush_") else f"flush_{reason}"
        try:
            self._record_ranked_signal_rejection(opportunity, reason)
            await self._capture_scored_opportunity(opportunity, "rejected", reason)
        except Exception:
            logger.debug("Could not record the flush drop of %s (%s)",
                         getattr(opportunity, "ticker", None), reason, exc_info=True)

    def _flush_drop(self, reason: str) -> None:
        """Remember why the opportunity being revalidated was dropped; returns None."""
        self._flush_drop_reason = reason
        return None

    async def _revalidate_selective_opportunity(self, opportunity) -> Optional[Dict[str, Any]]:
        """
        Re-check fresh orderbook, edge, liquidity, and size before executing.

        Queued opportunities can age briefly while ranked; this mirrors the hot-path
        entry guards using current Kalshi and Pinnacle prices instead of queue-time
        snapshots.
        """
        if opportunity.side != "yes":
            return self._flush_drop('yes_only_entries')

        from src.utils.liquidity_filter import check_market_liquidity_and_fees

        opportunity.execution.pop('orderbook_validation', None)
        ticker = opportunity.ticker
        side = opportunity.side
        pinnacle_price = await self._resolve_fresh_pinnacle_price(opportunity, side)
        if pinnacle_price is None or pinnacle_price <= 0:
            return self._flush_drop('stale_pinnacle_signal')

        market_metadata = self.market_index.get_market_metadata(ticker)
        if not market_metadata:
            return self._flush_drop('missing_market_metadata')

        orderbook = self.orderbook_manager.get_orderbook_snapshot(ticker)
        if not orderbook:
            return self._flush_drop('orderbook_snapshot_missing')

        bid, ask = self.orderbook_manager.get_best_bid_ask(ticker, side)
        if ask is None:
            return self._flush_drop('no_kalshi_quote')

        original_price = opportunity.price
        if ask > original_price:
            return self._flush_drop('original_entry_limit_no_longer_executable')
        ask = original_price
        kalshi_prob = ask / 100.0
        edge_raw, exit_price, edge = self._fee_adjusted_exit_edge(
            pinnacle_price, ask, bid, side, ticker=ticker,
        )
        if edge is None or edge < Config.MIN_EDGE_THRESHOLD:
            return self._flush_drop('verified_price_edge_gone')

        size = await self.position_manager.calculate_position_size(
            ticker=ticker,
            edge=edge,
            price=ask,
        )
        size = min(size, opportunity.size)
        if size <= 0:
            return self._flush_drop('position_sizing_zero')
        size, _sizing = self._cap_size_to_liquidity(ticker, side, ask, size)
        if size <= 0:
            return self._flush_drop('no_executable_liquidity')

        edge = self._edge_at_size(edge_raw, ask, size, side, exit_price, ticker=ticker)
        if edge < Config.MIN_EDGE_THRESHOLD:
            return self._flush_drop('edge_below_threshold_at_size')

        if not self._validate_entry_orderbook(
            ticker=ticker,
            side=side,
            price=ask,
            size=size,
            evidence=opportunity.execution,
        ):
            self._orderbook_staleness_rejection_count += 1
            return self._flush_drop('orderbook_validation_failed')

        market = {
            'ticker': ticker,
            'volume_24h': market_metadata.get('volume_24h', 0),
        }
        should_trade, _reason = check_market_liquidity_and_fees(
            market=market,
            orderbook=orderbook,
            edge=edge_raw,
            price=ask,
            size=size,
            side=side,
            liquidity_filter=self.liquidity_filter,
            fee_calculator=self.fee_calculator,
            exit_price=exit_price,
        )
        if not should_trade:
            return self._flush_drop('liquidity_or_fee_check_failed')

        return {
            'price': ask,
            'size': size,
            'edge': edge,
            'sizing_edge': edge,
            'pinnacle_price': pinnacle_price,
            'kalshi_price': kalshi_prob,
        }

    async def _flush_selective_opportunities(self):
        """Execute only the highest-ranked fresh opportunities in the queue."""
        if not self.opportunity_scorer:
            return False

        capacity_fn = getattr(self.executor, 'entry_admission_capacity', None)
        capacity = capacity_fn() if capacity_fn else Config.SELECTIVE_EXECUTION_MAX_PER_FLUSH
        if capacity <= 0:
            mode = self.executor.trading_mode()
            reason = "expired_waiting_for_capacity" if mode == "active" else f"expired_while_{mode}"
            self.opportunity_scorer.expire_opportunities(reason)
            return False

        opportunities = self.opportunity_scorer.pop_best_opportunities(
            limit=min(Config.SELECTIVE_EXECUTION_MAX_PER_FLUSH, capacity)
        )
        for opportunity in opportunities:
            if not self.opportunity_scorer.should_execute(opportunity):
                logger.info(
                    f"{opportunity.ticker} {opportunity.side.upper()}: Skipped - "
                    "Opportunity stale or below score threshold at flush"
                )
                await self._record_flush_drop(opportunity, "stale")
                continue

            self._flush_drop_reason = None
            validated = await self._revalidate_selective_opportunity(opportunity)
            if not validated:
                reason = self._flush_drop_reason or "revalidation_failed"
                logger.info(
                    f"{opportunity.ticker} {opportunity.side.upper()}: Skipped at flush - {reason}"
                )
                await self._record_flush_drop(opportunity, reason)
                continue

            execution = opportunity.execution or {}
            order_id = await self.executor.execute_trade(
                ticker=opportunity.ticker,
                side=opportunity.side,
                action=opportunity.action,
                price=validated['price'],
                size=validated['size'],
                edge=validated['edge'],
                sizing_edge=validated['sizing_edge'],
                pinnacle_price=validated['pinnacle_price'],
                kalshi_price=validated['kalshi_price'],
                exit_monitor=execution.get('exit_monitor', self.exit_monitor),
                # Book depth and spread are read at execution time, not when
                # the opportunity was queued.
                execution_context=self._entry_risk_context(
                    execution.get('risk_context') or {},
                    ticker=opportunity.ticker, side=opportunity.side,
                ),
            )
            if not order_id:
                # The executor recorded its own reason (hard risk, risk limits,
                # shutdown); this ties the dropped opportunity to the decision.
                await self._record_flush_drop(opportunity, "order_not_admitted")
            if order_id:
                self._observe_betfair_entry(
                    order_id, opportunity.ticker, validated['price'], validated['size'],
                    validated['pinnacle_price'], execution.get('betfair_observation'),
                    (execution.get('risk_context') or {}).get('contract_rules') or {},
                )
                logger.info(
                    f"{opportunity.ticker} {opportunity.side.upper()}: Executed ranked "
                    f"opportunity (score={opportunity.total_score:.2f}, "
                    f"edge={validated['edge']:.2%})"
                )

        return bool(opportunities and self.opportunity_scorer.get_best_opportunities(limit=1)
                    and (capacity_fn is None or capacity_fn() > 0))

    async def _selective_execution_loop(self):
        """Batch scored opportunities briefly, then execute the best ranked candidates."""
        logger.info("Started selective execution ranking loop")
        interval = Config.SELECTIVE_EXECUTION_FLUSH_INTERVAL_SECONDS

        while self.running:
            try:
                if self._opportunity_flush_event:
                    try:
                        await asyncio.wait_for(self._opportunity_flush_event.wait(), timeout=interval)
                    except asyncio.TimeoutError:
                        pass
                    self._opportunity_flush_event.clear()
                else:
                    await asyncio.sleep(interval)

                # Bound each drain turn and yield so feed/exit tasks stay responsive.
                for _ in range(8):
                    more = await self._flush_selective_opportunities()
                    if more is not True:
                        break
                    await asyncio.sleep(0)
                else:
                    if self._opportunity_flush_event:
                        self._opportunity_flush_event.set()
            except asyncio.CancelledError:
                logger.info("Selective execution ranking loop cancelled")
                break
            except Exception as e:
                logger.error(f"Error in selective execution ranking loop: {e}", exc_info=True)
                await asyncio.sleep(interval)
    
    async def _cache_cleanup_loop(self):
        """
        Background task to periodically clean up expired cache entries.
        Runs every 60 seconds.
        """
        logger.info("Started cache cleanup loop")
        
        while self.running:
            try:
                await asyncio.sleep(60)  # Run every minute
                
                # Clean up market cache
                await self.kalshi_client.market_cache.cleanup()
                
                # Forget event links for markets that left the index
                market_index = self.market_index
                for ticker in list(self._ticker_pinnacle_event):
                    if not market_index.get_market_metadata(ticker):
                        del self._ticker_pinnacle_event[ticker]
                        self._ticker_pinnacle_role.pop(ticker, None)

                # Log cache statistics
                market_stats = self.kalshi_client.market_cache.get_stats()
                rate_limit_stats = self.kalshi_client.get_rate_limit_stats()
                
                logger.info(
                    f"Cache stats - Markets: {market_stats['size']}/{market_stats['max_size']} "
                    f"(hit rate: {market_stats['hit_rate']:.1%})"
                )
                logger.info(
                    f"Rate limit stats - Read tokens: {rate_limit_stats['read_requests']:.0f}/"
                    f"{rate_limit_stats['read_limit']:.0f} "
                    f"({rate_limit_stats['read_utilization']:.1%}), "
                    f"available={rate_limit_stats['read_tokens_available']:.0f}/"
                    f"{rate_limit_stats['read_token_capacity']:.0f}; "
                    f"Write tokens: {rate_limit_stats['write_requests']:.0f}/"
                    f"{rate_limit_stats['write_limit']:.0f} "
                    f"({rate_limit_stats['write_utilization']:.1%}), "
                    f"available={rate_limit_stats['write_tokens_available']:.0f}/"
                    f"{rate_limit_stats['write_token_capacity']:.0f}"
                )
            
            except asyncio.CancelledError:
                logger.info("Cache cleanup loop cancelled")
                break
            except Exception as e:
                logger.error(f"Error in cache cleanup loop: {e}", exc_info=True)
    
    async def _stats_logging_loop(self):
        """Periodically log Pinnodds feed circuit breaker and semaphore statistics."""
        while self.running:
            try:
                await asyncio.sleep(60)  # Log every 60 seconds
                
                # Get Pinnodds feed stats
                feed_stats = self.pinnodds_feed.get_stats()
                # Only log if there's activity or circuit is open
                if feed_stats['total_events'] > 0:
                    logger.info(
                        f"Pinnodds SSE Stats: {feed_stats['active_tasks']} active tasks "
                        f"({feed_stats['utilization']}% utilization), "
                        f"Semaphore: {feed_stats['semaphore_in_use']}/{feed_stats['semaphore_limit']} "
                        f"({feed_stats['semaphore_utilization']}% in use), "
                        f"{feed_stats['total_events']} events processed, "
                        f"{feed_stats['dropped_events']} dropped ({feed_stats['drop_rate']}%)"
                    )
                    
                    # Warn if semaphore utilization is high
                    if feed_stats['semaphore_utilization'] > 80:
                        logger.warning(
                            f"⚠️  High semaphore utilization: {feed_stats['semaphore_utilization']}% "
                            f"({feed_stats['semaphore_in_use']}/{feed_stats['semaphore_limit']}). "
                            f"Callbacks are experiencing backpressure."
                        )
                    
                    # Warn if task utilization is high
                    if feed_stats['utilization'] > 80:
                        logger.warning(
                            f"⚠️  High task utilization: {feed_stats['utilization']}% "
                            f"({feed_stats['active_tasks']}/{feed_stats['max_concurrent_tasks']}). "
                            f"System may be approaching capacity."
                        )
                    
                    # Alert if circuit is open
                    if feed_stats['circuit_open']:
                        logger.error(
                            f"⚠️  CIRCUIT BREAKER OPEN: Dropping events due to task accumulation. "
                            f"{feed_stats['dropped_events']} events dropped so far."
                        )
                
            except asyncio.CancelledError:
                logger.info("Stats logging loop cancelled")
                break
            except Exception as e:
                logger.error(f"Error in stats logging loop: {e}", exc_info=True)

    @staticmethod
    def _resolve_kill_switch_mark_price(
        *,
        entry_price: int,
        best_bid: int | None,
    ) -> int:
        """
        Choose a conservative executable exit price for kill-switch MTM.

        Uses the current bid when available. When no bid exists, assume the
        position would be stopped out at MAX_LOSS_CENTS rather than ignoring it.
        """
        if best_bid is not None:
            return best_bid
        return max(0, entry_price - Config.MAX_LOSS_CENTS)

    def _estimate_position_unrealized_pnl(self, position: Dict[str, Any]) -> float:
        """Estimate net unrealized P&L for one open position."""
        ticker = position.get('ticker')
        side = position.get('side')
        if not ticker or side not in ("yes", "no"):
            return 0.0

        entry_price = int(position.get('entry_price') or 0)
        size = float(position.get('size') or 0)
        if size <= 0:
            return 0.0

        best_bid = None
        try:
            best_bid, _best_ask = self.orderbook_manager.get_best_bid_ask(ticker, side)
        except Exception:
            logger.warning(
                f"Could not mark position to market for {ticker} {side}; "
                f"using stop-loss floor",
                exc_info=True,
            )

        mark_price = self._resolve_kill_switch_mark_price(
            entry_price=entry_price,
            best_bid=best_bid,
        )
        return self.fee_calculator.estimate_unrealized_pnl(
            entry_price=entry_price,
            mark_price=mark_price,
            size=size,
            side=side,
            is_maker=False,
            ticker=ticker,
        )

    async def _kill_switch_state(self) -> Dict[str, Any]:
        """Build the current state snapshot evaluated by kill switches."""
        positions = await self.position_manager.get_all_positions()
        unrealized_pnl = 0.0
        for position in positions:
            unrealized_pnl += self._estimate_position_unrealized_pnl(position)
        kalshi_stream = getattr(self.kalshi_client, "stream_ws", None)
        kalshi_connected = (
            bool(getattr(self.kalshi_client, "connected", False))
            and bool(getattr(kalshi_stream, "running", False))
            and bool(getattr(kalshi_stream, "websocket", None))
        )
        pinnodds_connected = (
            True
            if not self._pinnodds_started
            else bool(getattr(self.pinnodds_feed, "connected", False))
        )
        # Any bytes on the stream (odds, handshake or keep-alive) prove it is
        # alive. Odds updates alone go quiet off-peak on a healthy stream.
        pinnodds_last_message_at = (
            getattr(self.pinnodds_feed, "last_message_at", None)
        )

        return {
            'daily_pnl': getattr(self.position_manager, "daily_pnl", 0.0),
            'unrealized_pnl': unrealized_pnl,
            'positions': positions,
            'exit_managed_tickers': set(self.exit_monitor.position_targets),
            'pending_exit_tickers': set(self.exit_monitor.pending_exit_orders),
            'kalshi_connected': kalshi_connected,
            'pinnodds_connected': pinnodds_connected,
            'pinnodds_last_message_at': pinnodds_last_message_at,
            'kalshi_maintenance': self._kalshi_maintenance(),
            'orderbook_resync': self._orderbook_resync_backlog(),
        }

    def _orderbook_resync_backlog(self):
        """(books awaiting a current snapshot, followed books that had one), or None."""
        backlog = getattr(self.orderbook_manager, "resync_backlog", None)
        if backlog is None:
            return None
        stream = getattr(self.kalshi_client, "stream_ws", None)
        followed = getattr(stream, "desired_tickers", None)
        try:
            return backlog(followed)
        except Exception:
            logger.debug("Could not measure the order-book resync backlog", exc_info=True)
            return None

    # Exchange-wide pauses Kalshi itself reports (status or schedule endpoints).
    KALSHI_EXCHANGE_PAUSES = frozenset({"exchange_inactive", "trading_paused", "scheduled_maintenance"})

    def _kalshi_maintenance(self) -> bool:
        """Kalshi is in maintenance: its weekly window, or an exchange-wide pause it reports."""
        if in_kalshi_weekly_maintenance():
            return True
        machine = getattr(getattr(self, "exchange_lifecycle", None), "machine", None)
        reasons = getattr(machine, "pause_reasons", None) or {}
        return bool(self.KALSHI_EXCHANGE_PAUSES & set(reasons))

    async def _wait_for_shutdown(self, poll_seconds: float = 1.0):
        """Keep a standby's background monitoring running until shutdown is requested."""
        while not self._shutdown_requested:
            await asyncio.sleep(poll_seconds)

    def request_shutdown(self):
        """Signal-safe entry barrier; let run() unwind without cancelling tracking."""
        if self._shutdown_requested:
            return
        self._shutdown_requested = True
        self.running = False
        self.executor.block_new_entries()
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            # A signal before asyncio.run starts must not resume startup.
            return
        self._signal_close_task = loop.create_task(self.pinnodds_feed.close())
        self._signal_close_task.add_done_callback(self.executor._log_background_task_result)

    def _operator_shutdown(self):
        from src.dashboard.diagnostics import record_stop
        record_stop('Safe shutdown requested by the operator.')
        self.request_shutdown()
        return {'state': 'requested', 'message': 'Safe shutdown requested; exposure must reconcile before disconnect'}

    @staticmethod
    def _position_exit_token(position):
        # Bind the action to this holding, not a later position in the same market.
        identity = [position.get(k) for k in ('ticker', 'side', 'client_order_id', 'entry_time')]
        return hashlib.sha256(json.dumps(identity, default=str).encode()).hexdigest()

    def _operator_target(self):
        return Config.OPERATING_MODE, os.getenv('LATENCYSCALP_PROCESS_INSTANCE') or self.strategy_run_id

    async def _operator_exit_position(self, data):
        required = {'id', 'ticker', 'side', 'mode', 'instance', 'position_token'}
        if not isinstance(data, dict) or set(data) != required or any(not isinstance(v, str) for v in data.values()):
            raise RuntimeError('Invalid position exit request')
        try:
            if str(uuid.UUID(data['id'])) != data['id']:
                raise ValueError()
        except ValueError:
            raise RuntimeError('Invalid exit request ID') from None
        mode, instance = self._operator_target()
        if data['mode'] != mode or data['instance'] != instance:
            raise RuntimeError('Engine changed. Refresh the position before requesting an exit.')
        if not (Config.SUBMISSIONS_ENABLED or Config.PAPER_TRADING):
            raise RuntimeError('This engine cannot submit orders. Start paper or live trading mode.')
        if data['side'] != 'yes':
            raise RuntimeError('This strategy manages YES positions only; use the exchange for this holding.')
        async with self._position_exit_lock:
            old = self._position_exit_requests.get(data['id'])
            if old:
                if old != data:
                    raise RuntimeError('Exit request ID already belongs to another position')
                return {'state': 'accepted', 'message': 'This exit request was already accepted. Check fills and the position status.'}
            if len(self._position_exit_requests) >= 10000:
                raise RuntimeError('Operator request capacity reached; inspect the engine before continuing')
            position = await self.position_manager.get_position(data['ticker'], side=data['side'])
            if not position or self._position_exit_token(position) != data['position_token']:
                raise RuntimeError('Position changed or closed. Refresh before requesting an exit.')
            key = self.exit_monitor._position_key(data['ticker'], data['side'])
            if key not in self.exit_monitor.position_targets:
                if not self.exit_monitor.register_reconciled_position(position):
                    raise RuntimeError('Position cannot be registered for a managed exit')
            self.exit_monitor.operator_exit_positions.add(key)
            self._position_exit_requests[data['id']] = dict(data)
            self.exit_monitor._orderbook_changed.set()
            return {'state': 'accepted', 'message': 'Exit requested at available bid depth. Partial or pending fills remain monitored.'}

    def _operator_emergency_exit(self):
        from src.dashboard.diagnostics import record_stop
        record_stop('Emergency exit requested by the operator.')
        self.exit_monitor.emergency_requested = True
        self.request_shutdown()
        return {'state': 'requested', 'message': 'Emergency exits requested; liquidity and confirmed fills are still required'}

    async def _request_kill_switch_shutdown(self, trip):
        """Stop the signal feed, retaining exchange tracking for risk resolution."""
        if self.kill_switch_trip:
            return

        self.kill_switch_trip = trip
        from src.dashboard.diagnostics import record_stop
        record_stop(f'Risk kill switch: {trip.reason}')
        self.running = False
        self.executor.block_new_entries()
        logger.critical(f"KILL SWITCH TRIPPED: {trip.reason} - {trip.details}")

        await self.pinnodds_feed.close()

    def _lifecycle_relevant(self, ticker: str) -> bool:
        """A market the bot follows, holds, or has an order reserved in."""
        if ticker in self.market_index.market_metadata:
            return True
        manager = self.position_manager
        return any(item.get("ticker") == ticker
                   for item in (*manager.positions.values(), *manager.pending_orders.values()))

    async def _auto_resume_loop(self, interval: float = 2.0) -> None:
        """Turn entries on the first time every readiness check passes.

        A dashboard start begins paused and has no Resume control, so the
        engine resumes itself once nothing but the start pause blocks entries.
        One-shot: an operator Pause afterwards is not undone, and a hard halt
        (exit-only) is never overridden. Waits as long as it takes.
        """
        waiting_on = None
        while self._auto_resume_pending and not self._shutdown_requested:
            if self.executor.trading_mode() == "active":
                self._auto_resume_pending = False
                return
            if self.executor.trading_mode() == "paused":
                try:
                    status = await self._control_plane_status()
                    blockers = sorted(r for r in status["not_ready_reasons"] if r != "trading_paused")
                    if not blockers:
                        await self._dashboard_resume()
                        if self.executor.trading_mode() == "active":
                            self._auto_resume_pending = False
                            logger.info("Readiness checks passed; entries resumed automatically")
                            return
                        blockers = ["lifecycle_not_trading"]
                except RuntimeError as error:
                    blockers = [str(error)]
                except Exception:
                    logger.exception("Automatic resume check failed; retrying")
                    blockers = ["check_failed"]
                if blockers != waiting_on:
                    waiting_on = blockers
                    logger.info("Entries resume automatically once ready; waiting on: %s",
                                ", ".join(blockers))
            await asyncio.sleep(interval)

    async def _kill_switch_loop(self):
        """Periodically evaluate kill switches."""
        logger.info("Started kill switch monitor")
        while self.running:
            try:
                await asyncio.sleep(Config.KILL_SWITCH_CHECK_INTERVAL_SECONDS)
                trip = self.kill_switch.evaluate(await self._kill_switch_state())
                if trip:
                    await self._request_kill_switch_shutdown(trip)
                    break
            except asyncio.CancelledError:
                logger.info("Kill switch monitor cancelled")
                break
            except Exception as e:
                logger.error(f"Error in kill switch monitor: {e}", exc_info=True)

    async def _restore_exit_monitor_state(self):
        """Register exchange-restored positions and open exits after reconciliation."""
        positions = await self.position_manager.get_all_positions()
        pending_orders = await self.position_manager.get_pending_orders()
        restored = self.exit_monitor.register_reconciled_state(
            positions,
            pending_orders=pending_orders,
        )

        if positions or pending_orders:
            logger.info(
                "Restored exit monitor state after reconciliation: "
                f"{restored['positions']}/{len(positions)} positions, "
                f"{restored['pending_exits']} pending exits"
            )

    @staticmethod
    def _nearest_percentile(samples, percentile: float) -> float:
        if not samples:
            return 0.0
        values = sorted(float(value) for value in samples)
        return values[max(0, math.ceil(percentile * len(values)) - 1)]

    def _monitoring_marks(self, positions):
        """Read-only quotes; never invent marks when a book is stale."""
        marks = {}
        for position in positions:
            ticker, side = position['ticker'], position['side']
            try:
                if not self.orderbook_manager.is_ready(ticker) or self.orderbook_manager.is_stale(ticker, Config.ORDERBOOK_STALENESS_SECONDS):
                    continue
                bid = self.orderbook_manager.get_best_bid(ticker, side)
                if bid is None:
                    continue
                fee = self.fee_calculator.calculate_one_way_fees(
                    price=bid, size=position['size'], side=side, is_maker=False, ticker=ticker)
                marks[f'{ticker}:{side}'] = {'bid_cents': bid, 'exit_fee': fee,
                    'quantity': position['size'], 'observed_at': time.time()}
            except Exception:
                continue
        return marks

    def _paper_books_ready(self) -> bool:
        books = self.orderbook_manager
        return any(
            books.has_current_snapshot(ticker) and not books.is_stale(ticker, Config.ORDERBOOK_STALENESS_SECONDS)
            for ticker in books.snapshot_received
        )

    async def _dashboard_resume(self):
        from src.dashboard.preferences import Preferences
        preferences = await asyncio.to_thread(Preferences().read)
        if preferences['revision'] != getattr(Config, 'DASHBOARD_REVISION', ''):
            raise RuntimeError('Saved configuration is pending engine restart')
        status = await self._control_plane_status()
        blockers = [reason for reason in status['not_ready_reasons'] if reason != 'trading_paused']
        quality = self.executor.get_execution_quality_summary()
        if quality.get('suspended'):
            blockers.append('execution_quality_suspended')
        if blockers:
            raise RuntimeError('Cannot resume: ' + ', '.join(blockers))
        return await self.exchange_lifecycle.operator_resume()

    def _provider_errors(self) -> list:
        """Current Pinnodds, SportsMeld and Kalshi failures with their documented causes."""
        errors = []
        for log in (getattr(self.pinnodds_feed, "errors", None),
                    getattr(getattr(self.mapping_pipeline, "sportsmeld_client", None),
                            "errors", None),
                    getattr(self.kalshi_client, "errors", None)):
            if isinstance(log, ProviderErrorLog):
                errors.extend(log.active())
        return sorted(errors, key=lambda entry: entry["at"], reverse=True)

    def _latency_report(self) -> Optional[Dict[str, Any]]:
        """The latency tracker's report, rebuilt at most every LATENCY_REPORT_TTL_SECONDS.

        Building it reduces the whole signal window on the trading event loop
        (about 60 ms at a full window), while the dashboard, supervisor and
        metrics scrapes read /status several times a second.
        """
        tracker = self.latency_tracker
        if tracker is None:
            return None
        now = time.monotonic()
        cached = getattr(self, '_latency_report_cache', None)
        if cached and cached[0] is tracker and now - cached[1] < LATENCY_REPORT_TTL_SECONDS:
            return cached[2]
        report = tracker.report()
        self._latency_report_cache = (tracker, now, report)
        return report

    async def _control_plane_status(self) -> Dict[str, Any]:
        """Return a safe, correlated operational snapshot and active alerts."""
        now = time.time()
        positions = await self.position_manager.get_all_positions()
        pending = await self.position_manager.get_pending_orders()
        risk = await self.executor.risk_snapshot()
        portfolio_risk = await self.position_manager.get_portfolio_risk_snapshot()
        execution_quality = self.executor.get_execution_quality_summary()
        execution_quality['net_execution_open_positions'] = len(positions)
        execution_quality['net_execution_pending_orders'] = len(pending)
        from src.dashboard.settings_evidence import loaded_values
        reconciliation = self.executor.last_reconciliation or {}
        from src.dashboard.readiness import book_evidence
        kalshi_stream = getattr(self.kalshi_client, "stream_ws", None)
        venue_book_evidence = book_evidence(
            self.orderbook_manager, Config.ORDERBOOK_STALENESS_SECONDS, now,
            desired_tickers=getattr(kalshi_stream, "desired_tickers", None),
        )
        # Age of the last usable odds update: information, not an alert.
        # Drops arrive only on 5%+ moves, so it grows on a healthy stream
        # whenever no monitored game moves ("a quiet market is not a broken one").
        feed_last = getattr(self.pinnodds_feed, "last_odds_message_at", None)
        feed_age = now - feed_last if feed_last else float("inf")
        # Age of the last bytes of any kind (odds, handshake, keep-alive),
        # counted from the feed start until the first arrive: the stream's
        # own liveness, the signal Pinnodds documents for push streams.
        stream_last = (getattr(self.pinnodds_feed, "last_message_at", None)
                       or self._pinnodds_started_at)
        stream_age = now - stream_last if stream_last else None
        kalshi_connected = bool(
            getattr(self.kalshi_client, "connected", False)
            and getattr(kalshi_stream, "websocket", None)
        )
        pinnodds_connected = bool(getattr(self.pinnodds_feed, "connected", False))
        kalshi_books = venue_book_evidence["kalshi"]
        books_synchronized = kalshi_books["synchronized"] > 0
        books_fresh = kalshi_books["fresh"] > 0
        managed = set(self.exit_monitor.position_targets) | set(self.exit_monitor.pending_exit_orders)
        unmanaged = [
            f"{row.get('ticker')}:{row.get('side')}" for row in positions
            if f"{row.get('ticker')}:{row.get('side')}" not in managed
            and row.get("ticker") not in managed
        ]
        daily_pnl = float(getattr(self.position_manager, "daily_pnl", 0.0) or 0.0)
        daily_loss_utilization = max(0.0, -daily_pnl / abs(Config.MAX_DAILY_LOSS))
        pipeline_p95 = self._nearest_percentile(self._pipeline_latencies, 0.95)
        pipeline_p99 = self._nearest_percentile(self._pipeline_latencies, 0.99)
        ack_p95 = self._nearest_percentile(self.executor.order_ack_latencies_ms, 0.95)
        ack_p99 = self._nearest_percentile(self.executor.order_ack_latencies_ms, 0.99)
        auth_error_count = int(getattr(self.kalshi_client, "auth_error_count", 0))
        recent_rejections = sum(
            1 for timestamp in getattr(self.executor, "order_rejection_times", ())
            if now - timestamp <= 60
        )
        gap_count = int(getattr(self.orderbook_manager, "sequence_gap_count", 0))
        # Time Kalshi messages wait between arriving and being handled.
        dispatch_stats = getattr(getattr(self.kalshi_client, "stream_ws", None), "dispatch_stats", None)
        dispatch = dispatch_stats.snapshot() if dispatch_stats is not None else {}

        health_row = self._health_row(
            now=now, stream_age=stream_age, pinnodds_connected=pinnodds_connected, kalshi_connected=kalshi_connected,
            books_synchronized=books_synchronized, books_fresh=books_fresh, gap_count=gap_count, dispatch=dispatch,
            recent_rejections=recent_rejections, auth_error_count=auth_error_count)

        alerts = []
        def alert(condition: bool, code: str, details: Any) -> None:
            if condition:
                alerts.append({"code": code, "details": details})

        alert(bool(reconciliation.get("discrepancy_count")), "reconciliation_mismatch", reconciliation.get("discrepancies"))
        alert(bool(unmanaged), "position_without_exit_management", unmanaged)
        urgent = [dict(ticker=p['ticker'], side=p['side'], **status)
                  for p in positions
                  if (status := self.exit_monitor.urgent_exit_status(p))]
        alert(any(p['duration_seconds'] >= Config.URGENT_EXIT_ALERT_SECONDS for p in urgent),
              'urgent_exit_unresolved', urgent)
        urgent_exposure = sum(p['entry_price'] * min(p['size'], (p.get('urgent_exit') or {}).get('remaining', 0)) / 100
                              for p in positions if p.get('urgent_exit'))
        alert(urgent_exposure > 0 and urgent_exposure >= self.position_manager.max_urgent_exit_exposure,
              'urgent_exit_exposure_limit', {'exposure_dollars': urgent_exposure})
        risk['urgent_exit_exposure_dollars'] = urgent_exposure
        risk['urgent_exit_exposure_limit_dollars'] = self.position_manager.max_urgent_exit_exposure
        risk['urgent_exit_markets'] = sorted({p['ticker'] for p in urgent})
        alert(self.executor.fill_mismatch_count > 0, "unknown_or_conflicting_fill", self.executor.fill_mismatch_count)
        alert(gap_count > 0, "websocket_sequence_gap", gap_count)
        # Stale upstream data is pinnodds_upstream_degraded (/health) below.
        alert(stream_age is not None and stream_age > Config.PINNODDS_STREAM_IDLE_SECONDS,
              "pinnodds_stream_silent", stream_age)
        # PINNACLE_MIN_LIMIT relies on the alerts' `limit` field, which the
        # Pinnodds reference does not list: when the feed does not send it,
        # every alert is rejected as pinnacle_limit_missing.
        limit_missing = self._pinnacle_limit_field_missing()
        alert(limit_missing is not None, "pinnacle_limit_field_missing", limit_missing)
        # Pinnodds refused the key or plan (on connect or mid-stream): the feed
        # has stopped and no odds will arrive until the key or plan is fixed.
        feed_disabled = getattr(self.pinnodds_feed, "disabled_reason", None)
        alert(isinstance(feed_disabled, str) and bool(feed_disabled), "pinnodds_access_denied", feed_disabled)
        pinnodds_health = self.pinnodds_health
        pinnodds_health_status = pinnodds_health.status() if pinnodds_health is not None else None
        alert(bool(pinnodds_health_status and pinnodds_health_status["degraded"]),
              "pinnodds_upstream_degraded", pinnodds_health_status)
        alert(auth_error_count >= Config.MAX_API_ERRORS, "repeated_authentication_errors", auth_error_count)
        alert(recent_rejections >= 5, "order_rejection_spike", recent_rejections)
        alert(daily_loss_utilization >= 0.8, "daily_loss_utilization", daily_loss_utilization)
        alert(pipeline_p95 >= Config.MAX_PIPELINE_LATENCY_MS, "pipeline_latency", {"p95_ms": pipeline_p95, "p99_ms": pipeline_p99})
        alert(ack_p95 >= Config.MAX_PIPELINE_LATENCY_MS, "order_ack_latency", {"p95_ms": ack_p95, "p99_ms": ack_p99})
        alert(dispatch.get("delay_p95_ms", 0) >= Config.MAX_PIPELINE_LATENCY_MS, "kalshi_ws_dispatch_delay", dispatch)
        alert(self.executor.persistence_failure_count > 0, "state_persistence_failure", self.executor.persistence_failure_count)
        alert(
            bool(execution_quality.get("suspended")),
            "execution_quality_suspended",
            execution_quality.get("suspension_reason"),
        )
        alert(
            portfolio_risk.get("cooldown_remaining_seconds", 0) > 0,
            "portfolio_loss_cooldown",
            portfolio_risk.get("cooldown_remaining_seconds"),
        )
        alert(
            portfolio_risk.get("unresolved_exposure", 0)
            >= Config.MAX_UNRESOLVED_EXPOSURE * 0.8,
            "unresolved_exposure_utilization",
            portfolio_risk.get("unresolved_exposure"),
        )
        alert(
            portfolio_risk.get("settlement_exposure", 0)
            >= Config.MAX_SETTLEMENT_EXPOSURE * 0.8,
            "settlement_exposure_utilization",
            portfolio_risk.get("settlement_exposure"),
        )
        disk_dirs = {"ledger": Path(sqlite_database_path(Config.LEDGER_DATABASE_URL)).resolve().parent}
        if Config.LOG_FILE:
            disk_dirs["logs"] = Path(Config.LOG_FILE).resolve().parent
        low_disk, unreadable_disk = {}, {}
        ledger_free_bytes = -1
        for target, directory in disk_dirs.items():
            try:
                free = shutil.disk_usage(directory).free
            except OSError as exc:
                unreadable_disk[target] = {"directory": str(directory), "error": type(exc).__name__}
            else:
                if target == "ledger":
                    ledger_free_bytes = free
                if free < Config.MIN_DISK_FREE_BYTES:
                    low_disk[target] = {"directory": str(directory), "free_bytes": free}
        alert(bool(low_disk), "disk_space_exhaustion", low_disk)
        alert(bool(unreadable_disk), "disk_space_check_failed", unreadable_disk)
        alert(self.executor.trading_mode() == "exit_only" and bool(positions or pending), "unresolved_shutdown_exposure", {"positions": len(positions), "orders": len(pending)})
        alert_codes = {item["code"] for item in alerts}
        for item in alerts:
            if item["code"] not in self._active_alert_codes:
                logger.critical(
                    "Operational alert: %s - %s", item["code"], item["details"],
                    extra={"event_id": f"alert:{item['code']}"},
                )
        self._active_alert_codes = alert_codes

        reasons = []
        if urgent_exposure > 0 and urgent_exposure >= self.position_manager.max_urgent_exit_exposure:
            reasons.append('urgent_exit_exposure_limit')
        if not kalshi_connected: reasons.append("kalshi_disconnected")
        if not pinnodds_connected: reasons.append("pinnodds_disconnected")
        if pinnodds_health_status and pinnodds_health_status["degraded"]:
            reasons.append("pinnodds_health_" + pinnodds_health_status.get("state", "degraded"))
        if not books_synchronized: reasons.append("books_unsynchronized")
        elif not books_fresh: reasons.append("books_stale")
        if reconciliation.get("status") not in {"completed", "recoverable_drift"}: reasons.append("reconciliation_unhealthy")
        if self.executor.trading_mode() != "active": reasons.append(f"trading_{self.executor.trading_mode()}")
        lease_valid = True
        lease_token = None
        lease_expires_at = None
        if self.writer_lease:
            lease_valid = bool(self.writer_lease.state and not self.writer_lease.lost)
            if self.writer_lease.state:
                lease_token = self.writer_lease.state.fencing_token
                lease_expires_at = self.writer_lease.state.expires_at.isoformat()
            if not lease_valid:
                reasons.append("writer_lease_unhealthy")
        ready = not reasons
        latency_timing = self._latency_report()
        ledger = getattr(self, 'ledger', None)
        admission_timing = (ledger.admission_timing_report()
                            if hasattr(ledger, 'admission_timing_report') else None)
        runtime_timing = {'event_loop_lag_ms': self.event_loop_lag.report()}
        callback_timing = self.pinnodds_feed.get_stats().get('callback_wait_ms')
        if isinstance(callback_timing, dict):
            runtime_timing['callback_wait_ms'] = callback_timing
        diagnostic_logging = logging_stats()
        metric_values = {
            "latency_scalp_ready": int(ready),
            "latency_scalp_open_positions": len(positions),
            "latency_scalp_urgent_exit_positions": len(urgent),
            "latency_scalp_urgent_exit_exposure_dollars": urgent_exposure,
            "latency_scalp_oldest_urgent_exit_seconds": max((p['duration_seconds'] for p in urgent), default=0),
            "latency_scalp_open_orders": len(pending),
            "latency_scalp_reconciliation_discrepancies": reconciliation.get("discrepancy_count", 0),
            "latency_scalp_websocket_sequence_gaps_total": gap_count,
            "latency_scalp_feed_age_seconds": feed_age if feed_age != float("inf") else -1,
            "latency_scalp_pinnodds_stream_age_seconds": stream_age if stream_age is not None else -1,
            "latency_scalp_order_rejections_total": self.executor.order_rejection_count,
            "latency_scalp_daily_loss_utilization": daily_loss_utilization,
            "latency_scalp_pipeline_latency_p95_ms": pipeline_p95,
            "latency_scalp_pipeline_latency_p99_ms": pipeline_p99,
            "latency_scalp_order_ack_latency_p95_ms": ack_p95,
            "latency_scalp_order_ack_latency_p99_ms": ack_p99,
            "latency_scalp_state_persistence_failures_total": self.executor.persistence_failure_count,
            "latency_scalp_disk_free_bytes": ledger_free_bytes,
            "latency_scalp_active_alerts": len(alerts),
            "latency_scalp_kalshi_ws_dispatch_delay_p95_ms": dispatch.get("delay_p95_ms", 0),
            "latency_scalp_kalshi_ws_dispatch_delay_p99_ms": dispatch.get("delay_p99_ms", 0),
            "latency_scalp_kalshi_ws_dispatch_backlog": dispatch.get("backlog", 0),
            "latency_scalp_kalshi_ws_dispatch_backlog_max": dispatch.get("max_backlog", 0),
            "latency_scalp_execution_quality_suspended": int(
                bool(execution_quality.get("suspended"))
            ),
            "latency_scalp_fill_latency_p95_ms": execution_quality["fill_latency_ms"]["p95"],
            "latency_scalp_cancel_latency_p95_ms": execution_quality["cancellation_latency_ms"]["p95"],
            "latency_scalp_mean_slippage_cents": execution_quality[
                "expected_vs_realized"
            ]["slippage_cents"]["mean"],
            "latency_scalp_adverse_selection_rate_1s": execution_quality[
                "markouts_cents"
            ]["1000"]["adverse_selection_rate"],
            "latency_scalp_fee_prediction_mae_dollars": execution_quality[
                "fees"
            ]["mean_absolute_error_dollars"],
            "latency_scalp_queue_fill_probability": execution_quality[
                "queue_fill_probability"
            ]["probability"],
            "latency_scalp_portfolio_gross_exposure": portfolio_risk.get("gross", 0),
            "latency_scalp_portfolio_netted_loss": portfolio_risk.get("netted_loss", 0),
            "latency_scalp_liquidity_adjusted_loss": portfolio_risk.get(
                "liquidity_adjusted_loss", 0
            ),
            "latency_scalp_unresolved_exposure": portfolio_risk.get("unresolved_exposure", 0),
            "latency_scalp_settlement_exposure": portfolio_risk.get("settlement_exposure", 0),
            "latency_scalp_portfolio_drawdown": portfolio_risk.get("drawdown", 0),
            "latency_scalp_portfolio_turnover": portfolio_risk.get("turnover", 0),
            "latency_scalp_portfolio_fee_spend": portfolio_risk.get("fee_spend", 0),
        }
        for stage, values in runtime_timing.items():
            for statistic, value in values.items():
                metric_values[f'latency_scalp_{stage}_{statistic}'] = value or 0
        for name, value in diagnostic_logging.items():
            metric_values[f'latency_scalp_logging_{name}'] = int(value)
        if admission_timing:
            for stage in ('pool_wait_ms', 'lock_acquire_ms', 'transaction_ms', 'commit_ms'):
                for statistic, value in admission_timing[stage].items():
                    metric_values[f'latency_scalp_admission_{stage}_{statistic}'] = value or 0
            metric_values['latency_scalp_admission_failed_samples'] = admission_timing['failed']
        if latency_timing:
            for stage, values in latency_timing['latency_ms'].items():
                for percentile in ('p50', 'p95', 'p99'):
                    metric_values[f'latency_scalp_{stage}_{percentile}_ms'] = values[percentile] or 0
                metric_values[f'latency_scalp_{stage}_samples'] = values['samples']
            for outcome, count in latency_timing['outcomes'].items():
                metric_values[f'latency_scalp_timing_{outcome}_orders'] = count
            metric_values['latency_scalp_timing_dropped_events_total'] = latency_timing['dropped_events']
            metric_values['latency_scalp_timing_persistence_failures_total'] = latency_timing['persistence_failures']
            metric_values['latency_scalp_timing_observed_fill_rate'] = latency_timing['observed_order_fill_rate'] or 0
        return {
            "strategy_run_id": self.strategy_run_id,
            "process_instance": self._operator_target()[1],
            "position_controls": {f"{p['ticker']}:{p['side']}": {
                **exit_evidence(self.exit_monitor, p, list(getattr(self.executor, 'trade_metadata', {}).values())),
                'token': self._position_exit_token(p),
                'exit_requested': f"{p['ticker']}:{p['side']}" in getattr(self.exit_monitor, 'operator_exit_positions', set()),
            } for p in positions},
            "shutdown_requested": bool(self._shutdown_requested),
            "market_warmup": dict(self.market_warmup.stats) if getattr(self, "market_warmup", None) else None,
            "emergency_exit_requested": bool(getattr(self.exit_monitor, 'emergency_requested', False)),
            "operating_mode": Config.OPERATING_MODE,
            # Which ledger this engine writes: shadow paper trading has its own.
            "ledger": "shadow" if Config.PAPER_TRADING else "live",
            # Effective paper round trip per venue and where it came from.
            "paper_trading": self._paper_trading_status(),
            # The paper bankroll's starting balance, for the dashboard's paper equity curve.
            "paper_account": ({"starting_balance": self.paper_bankroll.starting_balance}
                              if getattr(self, 'paper_bankroll', None) is not None else None),
            "position_marks": self._monitoring_marks(positions),
            "live_edges": self._live_edges_status(),
            "health_row": health_row,
            "match_review": self._match_review_status(),
            "instance_role": Config.INSTANCE_ROLE,
            "writer_lease": {
                "required": self.writer_lease is not None,
                "valid": lease_valid,
                "fencing_token": lease_token,
                "expires_at": lease_expires_at,
            },
            "ready": ready,
            "not_ready_reasons": reasons,
            "dashboard_revision": getattr(Config, 'DASHBOARD_REVISION', ''),
            "loaded_settings": loaded_values(Config),
            "trading_mode": self.executor.trading_mode(),
            "exchange_lifecycle": self.exchange_lifecycle.snapshot(),
            "positions": positions,
            "orders": pending,
            "risk": risk,
            "portfolio_risk": portfolio_risk,
            "execution_quality": execution_quality,
            "realized_returns": {"daily_net_pnl_dollars": daily_pnl,
                                 "operating_mode": Config.OPERATING_MODE},
            "latency_timing": latency_timing,
            "admission_timing": admission_timing,
            "runtime_timing": runtime_timing,
            "diagnostic_logging": diagnostic_logging,
            "provider_errors": self._provider_errors(),
            "pinnodds_ws_observer": self._pinnodds_ws_status(),
            "feeds": {"kalshi_connected": kalshi_connected, "pinnodds_connected": pinnodds_connected, "pinnodds_age_seconds": None if feed_age == float("inf") else feed_age, "pinnodds_health": pinnodds_health_status, "pinnodds_volleyball_board": (self.pinnodds_sport_board.status() if self.pinnodds_sport_board else None), "books_synchronized": books_synchronized},
            "reconciliation": reconciliation,
            "book_evidence": venue_book_evidence,
            "betfair_odds": self._betfair_odds_status(),
            "alerts": alerts,
            "metric_values": metric_values,
        }

    def _betfair_odds_status(self) -> Dict[str, Any]:
        verifier = self.betfair_odds_verifier
        plan = getattr(self, "betfair_odds_plan", None)
        plan_status = None if plan is None else {
            "tier": plan.tier, "label": plan.label, "demo": plan.demo,
            "usable": plan.usable, "reason": plan.reason, "expires_at_ms": plan.expires_at_ms,
        }
        if verifier is None:
            return {"mode": "off", "plan": plan_status}
        return {"mode": Config.BETFAIR_ODDS_VERIFICATION_MODE, "plan": plan_status,
                "feed": self.betfair_odds_feed.get_stats(), **verifier.get_stats()}
    
    async def run(self):
        """Run the bot."""
        if self._shutdown_requested:
            await self.shutdown()
            return
        self.running = True
        logger.info("Starting Kalshi Latency Bot with async SDK...")
        
        try:
            await self.ledger.initialize()
            if self.latency_tracker:
                await self.latency_tracker.start()
            if getattr(self, 'execution_sample_recorder', None):
                await self.execution_sample_recorder.start()
            if self.writer_lease:
                lease_state = await self.writer_lease.start()
                logger.info(
                    "Acquired writer lease %s with fencing token %s",
                    lease_state.lease_key, lease_state.fencing_token,
                )
            await self.event_recorder.record_session(
                self._capture_config_snapshot, Config.OPERATING_MODE
            )
            if self.control_plane and not self._control_plane_started:
                await self.control_plane.start()
                self._control_plane_started = True
            # Connect to Kalshi async client
            await self.kalshi_client.connect()
            await self.exchange_lifecycle.prepare()
            
            # Load Kalshi markets and subscribe to orderbooks
            await self.load_kalshi_markets()
            
            # Subscribe to order and fill updates
            await self.kalshi_client.subscribe_orders()
            await self.kalshi_client.subscribe_fills()

            # Start executor background tasks after asyncio.run() has created
            # the active event loop.
            if getattr(self, 'paper_exchange', None) is not None:
                # Orders placed before a restart keep their recorded fills.
                self.paper_exchange.restored_fill_counts = {
                    order_id: float(size) for order_id, size in (await self.ledger.fill_counts_by_order()).items()
                }
                self.paper_bankroll.ledger = self.ledger
                await self.paper_bankroll.refresh()
                self._paper_bankroll_task = asyncio.create_task(self.paper_bankroll.run())
            await self.executor.start()
            if not self._shutdown_requested:
                await self.exchange_lifecycle.activate(self.executor.last_reconciliation)

            # Re-register positions restored from Kalshi so restart exposure is
            # actively managed before the monitor loop begins.
            if Config.INSTANCE_ROLE != "standby":
                await self._restore_exit_monitor_state()
                if self.settlement_monitor:
                    self.settlement_monitor.start()

            if self._shutdown_requested:
                return
            
            # Start cache cleanup task
            self.cache_cleanup_task = asyncio.create_task(self._cache_cleanup_loop())
            self.event_loop_lag_task = asyncio.create_task(self.event_loop_lag.run())
            logger.info("Started cache cleanup background task")
            
            # Start periodic stats logging task
            self.stats_logging_task = asyncio.create_task(self._stats_logging_loop())
            logger.info("Started stats logging background task")

            # Start kill switch monitor
            self.kill_switch_task = asyncio.create_task(self._kill_switch_loop())
            logger.info("Started kill switch monitor task")

            if self._auto_resume_pending and Config.INSTANCE_ROLE != "standby":
                self.auto_resume_task = asyncio.create_task(self._auto_resume_loop())

            if self.opportunity_scorer:
                self._opportunity_flush_event = asyncio.Event()
                self.executor.entry_capacity_callback = self._opportunity_flush_event.set
                self.opportunity_execution_task = asyncio.create_task(
                    self._selective_execution_loop()
                )
                logger.info("Started selective execution ranking task")
            
            # Start exit monitor for latency arbitrage
            if Config.INSTANCE_ROLE != "standby":
                await self.exit_monitor.start()
                logger.info("Started exit monitor for position management")

            if self._shutdown_requested:
                return
            if self.betfair_odds_feed:
                await self.betfair_odds_feed.start()
            if getattr(self, 'betfair_timing_observer', None):
                self.betfair_timing_observer.start()

            # Register Pinnacle odds update handler
            self.pinnodds_feed.on_odds_update(self.handle_odds_update)
            
            # Start Pinnodds odds feed
            sports_to_monitor = (self.pinnodds_sports
                                 or Config.pinnodds_sports_to_monitor()[0])
            logger.info(
                f"Monitoring sports via Pinnodds SSE: "
                f"{sports_to_monitor}"
            )
            
            if Config.INSTANCE_ROLE == "standby":
                # Pinnodds allows one drop stream per key and evicts the older
                # one, so a standby on the writer's key would keep knocking the
                # writer off its stream. A standby never trades, so it opens no
                # stream and spends none of the plan's shared REST budget.
                logger.info("Standby instance: not opening the Pinnodds drop stream")
                await self._wait_for_shutdown()
                return

            if self.pinnodds_health:
                await self.pinnodds_health.start()
            for board in self.pinnodds_boards:
                await board.start()
            if self.market_warmup:
                await self.market_warmup.start()

            if self._shutdown_requested:
                return
            self._start_pinnodds_ws_observer(sports_to_monitor)
            # Run Pinnodds feed listener/poller
            self._pinnodds_started = True
            self._pinnodds_started_at = time.time()
            await self.pinnodds_feed.run(sports=sports_to_monitor)
        
        except KeyboardInterrupt:
            logger.info("Received shutdown signal")
        except LeaseUnavailable as e:
            from src.dashboard.diagnostics import record_failure
            record_failure(e)
            logger.critical("Startup refused: %s", e)
        except Exception as e:
            from src.dashboard.diagnostics import record_failure
            record_failure(e)
            logger.error(f"Bot error: {e}", exc_info=True)
        finally:
            await self.shutdown()
    

    
    async def _resolve_shutdown_exposure(self):
        """Remain exit-only until safe; unavailable liquidity requires intervention.

        Do not replace a missing fill with an assumed cancellation and do not
        disconnect from the only stream that can resolve pending exposure.
        """
        last_report = None
        last_logged_at = 0.0
        while True:
            report = await self.executor.emergency_stop()
            if report['safe_to_disconnect']:
                return
            # Startup may have failed before exit monitoring started. Restored
            # or late-filled positions must still get stop-loss/timeout coverage.
            for position in report['positions']:
                key = self.exit_monitor._position_key(position['ticker'], position['side'])
                if key not in self.exit_monitor.position_targets:
                    self.exit_monitor.register_reconciled_position(position)
            if not self.exit_monitor.running:
                await self.exit_monitor.start()
            summary = (
                tuple((p['ticker'], p['side'], p['size']) for p in report['positions']),
                tuple(report['pending_order_ids']), report['busy'],
            )
            now = asyncio.get_running_loop().time()
            if summary != last_report or now - last_logged_at >= 30.0:
                logger.critical(
                    "Shutdown incomplete: retaining exchange stream and exit monitoring; "
                    "positions=%s, pending orders=%s, busy=%s. "
                    "If liquidity or reconciliation remains unavailable, operator intervention is required.",
                    summary[0], report['pending_order_ids'], report['busy'],
                )
                last_report, last_logged_at = summary, now
            await asyncio.sleep(1.0)

    async def shutdown(self):
        """Stop entries, resolve exposure with tracking alive, then disconnect."""
        logger.info("Shutting down bot...")
        self.running = False
        lifecycle = self.exchange_lifecycle
        if lifecycle:
            await lifecycle.stop()
        # The barrier must precede every await: already-running opportunity
        # callbacks may still try to enqueue trades after their feed is closed.
        self.executor.block_new_entries()
        observer_task = getattr(self, "_pinnodds_ws_observer_task", None)
        if observer_task is not None:
            self._pinnodds_ws_observer.state = "stopped"
            self._pinnodds_ws_observer.reason = "The engine is shutting down."
            self.pinnodds_feed.raw_drop_observer = None
            observer_task.cancel()
            await asyncio.gather(observer_task, return_exceptions=True)
        if getattr(self, "market_warmup", None):
            await self.market_warmup.stop()
        reevaluations = list(self._reevaluation_tasks)
        for odds_data in self._pending_alerts.values():
            self._record_pending_match_drop(odds_data, 'engine_stopped')
        self._pending_alerts.clear()
        for task in reevaluations:
            task.cancel()
        await asyncio.gather(*reevaluations, return_exceptions=True)

        if self.opportunity_execution_task and self.opportunity_execution_task is not asyncio.current_task():
            self.opportunity_execution_task.cancel()
            try:
                await self.opportunity_execution_task
            except asyncio.CancelledError:
                pass
        
        await self.pinnodds_feed.close()
        scorer = getattr(self, "opportunity_scorer", None)
        if scorer is not None:
            scorer.discard_opportunities("engine_stopped")
        if Config.INSTANCE_ROLE != "standby":
            await self._resolve_shutdown_exposure()
            await self.exit_monitor.stop()
        else:
            await self.executor.stop()
        paper_task = getattr(self, '_paper_bankroll_task', None)
        if paper_task is not None:
            paper_task.cancel()
            await asyncio.gather(paper_task, return_exceptions=True)
        if getattr(self, 'paper_exchange', None) is not None:
            await self.paper_exchange.close()
        
        # Shutdown market mapping pipeline (only if started)
        if self.mapping_pipeline._started:
            await self.mapping_pipeline.stop()
        else:
            logger.warning("Pipeline was never started, skipping stop()")
        
        # Cancel cache cleanup task
        if self.event_loop_lag_task:
            self.event_loop_lag_task.cancel()
            try:
                await self.event_loop_lag_task
            except asyncio.CancelledError:
                pass
        if self.cache_cleanup_task:
            self.cache_cleanup_task.cancel()
            try:
                await self.cache_cleanup_task
            except asyncio.CancelledError:
                pass
        
        # Cancel stats logging task
        if self.stats_logging_task:
            self.stats_logging_task.cancel()
            try:
                await self.stats_logging_task
            except asyncio.CancelledError:
                pass

        if self.kill_switch_task and self.kill_switch_task is not asyncio.current_task():
            self.kill_switch_task.cancel()
            try:
                await self.kill_switch_task
            except asyncio.CancelledError:
                pass

        auto_resume = getattr(self, "auto_resume_task", None)
        if auto_resume and auto_resume is not asyncio.current_task():
            auto_resume.cancel()
            await asyncio.gather(auto_resume, return_exceptions=True)

        # Close clients
        await self.kalshi_client.close()
        await self.pinnodds_feed.close()
        if self.pinnodds_health:
            await self.pinnodds_health.stop()
        for board in getattr(self, "pinnodds_boards", ()):
            await board.stop()
        if self.betfair_odds_feed:
            await self.betfair_odds_feed.close()
        if getattr(self, 'betfair_timing_observer', None):
            await self.betfair_timing_observer.stop()
        if self.settlement_monitor:
            await self.settlement_monitor.stop()
        control_plane = self.control_plane
        if control_plane and self._control_plane_started:
            await control_plane.stop()
            self._control_plane_started = False

        try:
            if self.latency_tracker:
                await self.latency_tracker.stop()
            if getattr(self, 'execution_sample_recorder', None):
                await self.execution_sample_recorder.stop()
            event_recorder = self.event_recorder
            if event_recorder:
                # Bounded: a capture backlog must not keep the lease held.
                await event_recorder.drain()
        finally:
            # The process has disconnected; holding the lease would only
            # block a replacement writer.
            writer_lease = self.writer_lease
            if writer_lease:
                await writer_lease.stop()
        
        # Statistics are best effort; the ledger must close even if they fail.
        try:
            await self._log_final_statistics()
        except Exception:
            logger.exception("Could not log final statistics")
        finally:
            await self.ledger.close()

    async def _log_final_statistics(self) -> None:
        """Log run totals at shutdown."""
        # Print final statistics
        stats = await self.position_manager.get_statistics()
        exit_stats = self.exit_monitor.get_statistics()
        if self.mapping_pipeline._initialized:
            pipeline_stats = await self.mapping_pipeline.get_stats()
        else:
            pipeline_stats = None
        circuit_stats = self.circuit_breaker.get_stats()
        
        logger.info("=" * 60)
        logger.info("FINAL STATISTICS")
        logger.info("=" * 60)
        logger.info(f"Total Trades: {stats.get('total_trades', 0)}")
        logger.info(f"Total P&L: ${stats.get('total_pnl', 0):.2f}")
        logger.info(f"Win Rate: {stats.get('win_rate', 0):.1%}")
        logger.info(f"Total Exits: {exit_stats.get('total_exits', 0)}")
        logger.info(f"  - Convergence: {exit_stats['exits_by_reason'].get('convergence', 0)}")
        logger.info(f"  - Stop Loss: {exit_stats['exits_by_reason'].get('stop_loss', 0)}")
        logger.info(f"  - Timeout: {exit_stats['exits_by_reason'].get('timeout', 0)}")
        logger.info(f"  - Break Even: {exit_stats['exits_by_reason'].get('break_even', 0)}")
        logger.info("=" * 60)
        logger.info("MARKET MAPPING PIPELINE STATISTICS")
        logger.info("=" * 60)
        if pipeline_stats is None:
            logger.info("Pipeline was not initialized")
        else:
            matcher_stats = pipeline_stats['matcher']
            logger.info(f"Mapped Events: {matcher_stats['mapped_events']}")
            logger.info(f"Resolved by SportsMeld: {matcher_stats['resolved']}")
            logger.info(f"Unmatched by SportsMeld: {matcher_stats['unmatched']}")
            logger.info(f"Rejections: {matcher_stats['rejections']}")
            logger.info(f"Still Pending: {matcher_stats['pending']}")
            logger.info(f"Lookup Hit Rate: {matcher_stats['hit_rate']}")
            logger.info(f"SportsMeld Event Calls: {matcher_stats['event_calls']}")
            logger.info(f"SportsMeld Name Calls: {matcher_stats['name_calls']}")
            logger.info(f"SportsMeld API Stats: {pipeline_stats['sportsmeld']}")
            logger.info(f"Total Markets Indexed: {pipeline_stats['market_index']['total_markets']}")
        
        # Latency statistics
        if self._pipeline_latencies:
            import statistics
            avg_latency = statistics.mean(self._pipeline_latencies)
            median_latency = statistics.median(self._pipeline_latencies)
            min_latency = min(self._pipeline_latencies)
            max_latency = max(self._pipeline_latencies)
            sorted_latencies = sorted(self._pipeline_latencies)
            # Nearest-rank works for every non-empty sample set, including a
            # one-event run where statistics.quantiles() raises StatisticsError.
            p95_index = math.ceil(0.95 * len(sorted_latencies)) - 1
            p95_latency = sorted_latencies[p95_index]
            
            logger.info(f"Pipeline Latency:")
            logger.info(f"  - Average: {avg_latency:.2f}ms")
            logger.info(f"  - Median: {median_latency:.2f}ms")
            logger.info(f"  - Min: {min_latency:.2f}ms")
            logger.info(f"  - Max: {max_latency:.2f}ms")
            logger.info(f"  - P95: {p95_latency:.2f}ms")
            logger.info(f"  - Samples: {len(self._pipeline_latencies)}")
        
        # Unmapped and rejection counters
        logger.info(f"Unmapped Events: {self._unmapped_event_count}")
        logger.info(f"Market Staleness Rejections: {self._staleness_rejection_count}")
        logger.info(f"Orderbook Staleness Rejections: {self._orderbook_staleness_rejection_count}")
        logger.info("=" * 60)
        if self.kill_switch_trip:
            logger.info("KILL SWITCH")
            logger.info("=" * 60)
            logger.info(f"Reason: {self.kill_switch_trip.reason}")
            logger.info(f"Details: {self.kill_switch_trip.details}")
            logger.info("=" * 60)
        logger.info("PINNODDS SSE CIRCUIT BREAKER STATISTICS")
        logger.info("=" * 60)
        feed_stats = self.pinnodds_feed.get_stats()
        logger.info(f"Total Events Received: {feed_stats['total_events']}")
        logger.info(f"Events Dropped: {feed_stats['dropped_events']} ({feed_stats['drop_rate']}%)")
        logger.info(f"Peak Active Tasks: {feed_stats['active_tasks']}")
        logger.info(f"Max Concurrent Tasks: {feed_stats['max_concurrent_tasks']}")
        logger.info(f"Circuit Opened: {'Yes' if feed_stats['dropped_events'] > 0 else 'No'}")
        logger.info("=" * 60)
        logger.info("PINNODDS SSE SEMAPHORE STATISTICS")
        logger.info("=" * 60)
        logger.info(f"Semaphore Limit: {feed_stats['semaphore_limit']}")
        logger.info(f"Peak Semaphore Usage: {feed_stats['semaphore_in_use']}/{feed_stats['semaphore_limit']} ({feed_stats['semaphore_utilization']}%)")
        logger.info(f"Semaphore Wait Count: {feed_stats['semaphore_wait_count']}")
        wait_rate = (feed_stats['semaphore_wait_count'] / feed_stats['total_events'] * 100) if feed_stats['total_events'] > 0 else 0
        logger.info(f"Semaphore Wait Rate: {wait_rate:.2f}%")
        logger.info("=" * 60)
        logger.info("PIPELINE CIRCUIT BREAKER STATISTICS")
        logger.info("=" * 60)
        logger.info(f"Total Calls: {circuit_stats.total_calls}")
        logger.info(f"Successful Calls: {circuit_stats.successful_calls}")
        logger.info(f"Failed Calls: {circuit_stats.failed_calls}")
        logger.info(f"Rejected Calls: {circuit_stats.rejected_calls}")
        logger.info(f"Times Opened: {circuit_stats.times_opened}")
        logger.info(f"Times Closed: {circuit_stats.times_closed}")
        logger.info(f"Final State: {circuit_stats.current_state}")
        if circuit_stats.last_failure_time:
            logger.info(f"Last Failure: {circuit_stats.last_failure_time.strftime('%Y-%m-%d %H:%M:%S')}")
        logger.info("=" * 60)


def main():
    """Main entry point."""
    if Config.OPERATING_MODE == "replay":
        errors = Config.validate()
        if errors:
            for error in errors:
                logger.error("Configuration error: %s", error)
            sys.exit(1)
        from scripts.replay_events import replay
        result = asyncio.run(replay(
            Config.LEDGER_DATABASE_URL,
            Config.REPLAY_CAPTURE_SESSION_ID,
            Config.REPLAY_STRATEGY_FACTORY,
        ))
        print(json.dumps(result, indent=2, sort_keys=True))
        return
    bot = LatencyBot()
    
    # Setup signal handlers
    def signal_handler(sig, frame):
        from src.dashboard.diagnostics import record_stop
        record_stop(f'Shutdown requested by operating-system signal {sig}.')
        logger.info("Received interrupt signal")
        # SystemExit would make asyncio.run cancel the stream and workers
        # before their pending fills are resolved.
        bot.request_shutdown()
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    # Run bot
    try:
        asyncio.run(bot.run())
    except KeyboardInterrupt:
        logger.info("Bot stopped by user")
    except Exception as e:
        from src.dashboard.diagnostics import record_failure
        record_failure(e)
        logger.error(f"Fatal error: {e}", exc_info=True)
        sys.exit(1)
    finally:
        shutdown_logging()


if __name__ == "__main__":
    main()
