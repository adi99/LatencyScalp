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
from pathlib import Path
from typing import Dict, Any, Optional
from urllib.parse import urlparse

from config import Config
from src.dashboard.exposure import exit_evidence
from src.kalshi.async_client import KalshiAsyncClient
from src.polymarket_venue import build_lag_observer, build_polymarket_venue
from src.venues import KalshiVenue
from src.venues.disabled import DisabledKalshiClient
from src.venues.tickers import is_polymarket_ticker, polymarket_ticker
from src.kalshi.websocket import KalshiOrderbookManager
from src.pinnacle.limits import pinnacle_stake_limit
from src.pinnacle.nvp import NvpMoveTracker
from src.pinnacle.health import PLANS as PINNODDS_PLANS, PinnoddsHealthMonitor, PinnoddsRestBudget
from src.pinnacle.account import detect_plan
from src.utils.provider_errors import ProviderErrorLog
from src.pinnacle.sport_board import PinnoddsSportBoard, VOLLEYBALL_SPORT_ID, board_runs_on
from src.pinnacle.sports import resolve_pinnodds_sports
from src.pinnacle.sse import PinnoddsSSEClient
from src.betfair_odds import BetfairOddsFeed, BetfairOddsVerifier, VerificationResult, covers_sport
from src.matching.sports import PINNODDS_SPORTSMELD_SPORTS
from src.matching.joint_resolver import JointEventResolver
from src.matching.pipeline import MarketMappingPipeline, PipelineConfig
from src.matching.market_index import StaleCloseTimeError
from src.strategy.position_manager import PositionManager
from src.strategy.executor import TradeExecutor
from src.strategy.exit_monitor import PositionExitMonitor
from src.strategy.opportunity_scorer import OpportunityScorer
from src.strategy.latency_tracker import LatencyTracker, alert_context, ask_depth, timestamp
from src.strategy.lifecycle import ExchangeLifecycleSupervisor
from src.strategy.settlement import KalshiSettlements, PolymarketSettlements, SettlementMonitor
from src.strategy.portfolio_risk import PortfolioRiskEngine, PortfolioRiskLimits
from src.storage import DatabaseLeaderLease, LeaseUnavailable, TransactionalLedger
from src.replay import DeterministicEventRecorder, configuration_fingerprint, git_commit_sha
from src.utils.logger import get_logger, register_secrets, set_log_context, logging_stats, shutdown_logging
from src.utils.runtime_timing import EventLoopLag
from src.utils.circuit_breaker import CircuitBreaker, CircuitBreakerConfig, CircuitBreakerOpenError
from src.utils.kill_switch import KillSwitchConfig, KillSwitchManager
from src.utils.orderbook_guard import OrderbookGuard
from src.utils.health_check import ControlPlaneServer

logger = get_logger(__name__, log_file=Config.LOG_FILE, level=Config.LOG_LEVEL)

# Alerts kept while their game's SportsMeld match is pending (one per game and venue).
MAX_PENDING_ALERTS = 5000


# Telemetry only: entries and exits never read the cached latency report.
LATENCY_REPORT_TTL_SECONDS = 5.0

# Sport of the alert being evaluated, so every strategy evaluation captured
# while evaluating it can be filtered by sport in the dashboard.
_EVALUATION_SPORT: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar('evaluation_sport', default=None)


class LatencyBot:
    """Main bot orchestrator."""
    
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
            Config.POLYMARKET_PRIVATE_KEY,
            Config.POLYMARKET_SESSION_KEY,
            Config.POLYMARKET_API_KEY,
            Config.POLYMARKET_API_SECRET,
            Config.POLYMARKET_API_PASSPHRASE,
            Config.POLYMARKET_RELAYER_API_KEY,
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
            )
            if Config.INSTANCE_ROLE == "writer" and Config.OPERATING_MODE != "replay"
            else None
        )
        
        # Orderbook manager for maintaining local orderbook state
        self.orderbook_manager = KalshiOrderbookManager()
        
        if Config.KALSHI_TRADING_ENABLED:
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
            )
        else:
            # Polymarket only: an idle Kalshi stand-in with no credentials or connection.
            self.kalshi_client = DisabledKalshiClient(self.orderbook_manager)
        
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
        # carry their own three-way no-vig price, and sports betfair-odds
        # covers take their structure from it, so neither needs a board.
        self.pinnodds_structure_boards: Dict[int, PinnoddsSportBoard] = {}
        if Config.OPERATING_MODE != "replay" and boards_only:
            for sport_id in monitored_sport_ids:
                if sport_id in (1, 10):  # soccer; "Other" (resolved via the volleyball board)
                    continue
                if Config.BETFAIR_ODDS_API_KEY and covers_sport(sport_id):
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
            rest_snapshots_enabled=not boards_only and not bool(Config.BETFAIR_ODDS_API_KEY),
            outcome_count_provider=self._event_outcome_count,
            # betfair-odds has no data for these sports, so their event
            # structure keeps coming from Pinnodds REST snapshots.
            rest_snapshot_sport_ids=[] if boards_only else [
                sport_id for sport_id in PINNODDS_SPORTSMELD_SPORTS if not covers_sport(sport_id)
            ],
            rest_budget=self.pinnodds_rest_budget,
            backfill_enabled=not boards_only,
            bootstrap_max_age_seconds=Config.entry_reference_max_age(),
        )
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
        
        # betfair-odds (Betfair exchange) prices cross-check Pinnacle before entries.
        self.betfair_odds_feed = None
        self.betfair_odds_verifier = None
        if Config.BETFAIR_ODDS_VERIFICATION_MODE != "off" and Config.OPERATING_MODE != "replay":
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
                suspension_confirmation=Config.BETFAIR_ODDS_SUSPENSION_CONFIRMATION,
                suspension_window_seconds=Config.BETFAIR_ODDS_SUSPENSION_WINDOW_SECONDS,
            )
            self.betfair_odds_feed.on_suspension(self._on_betfair_suspension)
            logger.info("Odds sources: Pinnodds + betfair-odds (%s)", Config.BETFAIR_ODDS_VERIFICATION_MODE)
        else:
            logger.info("Odds sources: Pinnodds only (betfair-odds verification off)")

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
        )
        self.mapping_pipeline = MarketMappingPipeline(
            kalshi_client=self.kalshi_client,
            config=mapping_config
        )

        # Polymarket as a second venue. When enabled, books, market metadata and
        # orders for PM- tickers route to Polymarket; Kalshi tickers are unchanged.
        self.polymarket = None
        self._venue_market_index = None
        # Normalized Pinnacle alerts by event, for routing and Polymarket fair values.
        self._normalized_events: OrderedDict = OrderedDict()
        # (venue, Pinnacle event id) -> latest alert skipped while SportsMeld was
        # matching that game; evaluated the moment the match lands.
        self._pending_alerts: OrderedDict = OrderedDict()
        self._reevaluation_tasks: set = set()
        # Pinnacle event id -> venues matched together, awaiting one re-evaluation.
        self._resolved_venues: Dict[str, set] = {}
        # Alerts awaiting a Betfair confirmation (enforce mode), by event.
        self._pending_betfair_alerts: Dict[str, Any] = {}
        self._shutdown_requested = False
        # One operator exit at a time; repeated requests are deduplicated by id.
        self._position_exit_lock = asyncio.Lock()
        self._position_exit_requests: Dict[str, Any] = {}
        self.stats_logging_task: Optional[asyncio.Task] = None
        if Config.POLYMARKET_TRADING_ENABLED and Config.OPERATING_MODE != 'replay':
            # Games are matched by SportsMeld, sharing the Kalshi pipeline's client.
            self.polymarket = build_polymarket_venue(
                Config, kalshi_index=self.mapping_pipeline.market_index,
                kalshi_books=self.orderbook_manager,
                sportsmeld_client=self.mapping_pipeline.sportsmeld_client,
            )
            self._venue_market_index = self.polymarket.market_index
            self.orderbook_manager = self.polymarket.orderbook_manager
            # Finished games are unsubscribed, but never one still held.
            self.polymarket.held_tickers = self._held_polymarket_tickers
        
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
        
        allocation = Config.DEPLOYMENT_ALLOCATION_MULTIPLIER
        self.portfolio_risk = PortfolioRiskEngine(
            PortfolioRiskLimits(
                max_event_exposure=Config.MAX_EVENT_EXPOSURE * allocation,
                max_sport_exposure=Config.MAX_SPORT_EXPOSURE * allocation,
                max_league_exposure=Config.MAX_LEAGUE_EXPOSURE * allocation,
                max_start_bucket_exposure=Config.MAX_START_BUCKET_EXPOSURE * allocation,
                max_correlated_exposure=Config.EFFECTIVE_MAX_CORRELATED_EXPOSURE,
                max_liquidity_adjusted_loss=Config.MAX_LIQUIDITY_ADJUSTED_LOSS * allocation,
                max_settlement_exposure=Config.MAX_SETTLEMENT_EXPOSURE * allocation,
                max_unresolved_exposure=Config.MAX_UNRESOLVED_EXPOSURE * allocation,
                max_turnover=Config.EFFECTIVE_MAX_TURNOVER_DOLLARS,
                max_fee_budget=Config.MAX_FEE_BUDGET_DOLLARS * allocation,
                turnover_window_seconds=Config.TURNOVER_WINDOW_SECONDS,
                volatility_target=Config.VOLATILITY_TARGET,
                minimum_size_multiplier=Config.MIN_POSITION_SIZE_MULTIPLIER,
                max_drawdown=Config.MAX_PORTFOLIO_DRAWDOWN * allocation,
                drawdown_floor_multiplier=Config.DRAWDOWN_FLOOR_MULTIPLIER,
                consecutive_loss_limit=Config.CONSECUTIVE_LOSS_LIMIT,
                cooldown_seconds=Config.CONSECUTIVE_LOSS_COOLDOWN_SECONDS,
                default_strategy_budget=Config.DEFAULT_STRATEGY_CAPITAL_BUDGET * allocation,
            ),
            strategy_budgets={
                name: budget * allocation
                for name, budget in Config.STRATEGY_CAPITAL_BUDGETS.items()
            },
        )
        # The bankroll is the accounts' equity, set on every balance read. When
        # orders are sent it starts at zero, so nothing is sized against money
        # that has not been read; shadow and replay start from the paper value.
        self.position_manager = PositionManager(
            # Quarter Kelly alone sizes each trade; no contract or per-trade
            # dollar limit. Venue cash and the exposure limits still apply.
            max_total_exposure=0.0 if Config.SUBMISSIONS_ENABLED else Config.EFFECTIVE_MAX_TOTAL_EXPOSURE,
            max_correlated_exposure=Config.EFFECTIVE_MAX_CORRELATED_EXPOSURE,
            portfolio_risk=self.portfolio_risk,
            kelly_fraction=Config.KELLY_FRACTION,
            max_polymarket_dust_exposure=Config.MAX_POLYMARKET_DUST_EXPOSURE,
            max_urgent_exit_exposure=Config.MAX_URGENT_EXIT_EXPOSURE * allocation,
            fee_coefficient=Config.KALSHI_FEE_COEFFICIENT,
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
        self.orderbook_guard = OrderbookGuard(
            max_age_seconds=Config.ORDERBOOK_STALENESS_SECONDS,
            max_spread_dollars=Config.MAX_BID_ASK_SPREAD,
            min_depth=Config.MIN_ORDERBOOK_DEPTH,
            market_close_buffer_seconds=Config.MARKET_STALENESS_BUFFER_SECONDS,
            market_index=self.market_index
        )
        
        executor_client = (
            self.polymarket.routing_client(self.kalshi_client) if self.polymarket else self.kalshi_client
        )
        # Shadow paper trading: the executor runs its live path against a
        # paper exchange; the real clients are used for market data only.
        self.paper_exchange = None
        self.paper_bankroll = None
        self._paper_bankroll_task = None
        if Config.PAPER_TRADING:
            from src.shadow.paper_exchange import PaperExchange, PaperTradingClient
            self.paper_exchange = PaperExchange(
                self.orderbook_manager, fee_calculator=self.fee_calculator,
                latency_seconds=self._paper_latency_seconds, sports_delay=self._paper_sports_delay,
                latency_jitter=Config.SHADOW_LATENCY_JITTER,
                max_book_age_seconds=Config.ORDERBOOK_STALENESS_SECONDS,
                confirmation_seconds=Config.SHADOW_POLYMARKET_CONFIRMATION_SECONDS,
                confirmation_failure_probability=Config.SHADOW_POLYMARKET_FAILURE_PROBABILITY,
            )
            if self.polymarket:
                # Admission, the execution-value horizon and the paper fill all
                # assume the same minimum sports delay.
                self.polymarket.trading.delay_budget.delay_floor = Config.SHADOW_POLYMARKET_SECONDS_DELAY
            executor_client = PaperTradingClient(
                executor_client, self.paper_exchange,
                polymarket_trading=self.polymarket.trading if self.polymarket else None,
            )
        self.executor = TradeExecutor(
            kalshi_client=executor_client,
            position_manager=self.position_manager,
            submissions_enabled=Config.SUBMISSIONS_ENABLED,
            paper_trading=Config.PAPER_TRADING,
            use_batch=False,  # Set to True to enable batch order execution
            ledger=self.ledger,
            max_concurrent_orders=Config.EFFECTIVE_MAX_OPEN_ORDER_COUNT,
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
        # Exchange-neutral view of Kalshi books and fees (venue layer).
        self.kalshi_venue = KalshiVenue(self.orderbook_manager, self.fee_calculator)
        # Read-only Polymarket lag measurement; it never places orders.
        self.polymarket_observer = None
        if Config.POLYMARKET_OBSERVER_ENABLED and Config.OPERATING_MODE != 'replay':
            shared = (
                (self.polymarket.catalog, self.polymarket.stream, self.polymarket.matcher)
                if self.polymarket else None
            )
            self.polymarket_observer = build_lag_observer(
                Config, kalshi_quote=self._kalshi_quote, market_data=shared,
                sportsmeld_client=self.mapping_pipeline.sportsmeld_client,
            )
            if self.polymarket:
                self.polymarket_observer.delay_budget = self.polymarket.trading.delay_budget
        if self.polymarket_observer or self.polymarket:
            self.mapping_pipeline.on_normalized = self._on_normalized
        self.mapping_pipeline.on_index_rebuilt = self._subscribe_new_orderbooks
        if self.polymarket:
            # Exits on Polymarket positions react to their book changes too.
            self.polymarket.stream.books.on_update(self._on_polymarket_book_update)
        # With Kalshi and Polymarket both matched, one SportsMeld loop drives both
        # venues (one two-source request per venue), so they stay consistent.
        self.sportsmeld_resolver = None
        polymarket_market_data = self.polymarket or self.polymarket_observer
        if Config.KALSHI_TRADING_ENABLED and polymarket_market_data is not None:
            self.sportsmeld_resolver = JointEventResolver(
                [self.mapping_pipeline.matcher, polymarket_market_data.matcher.sportsmeld],
                batch_interval_seconds=Config.SPORTSMELD_BATCH_INTERVAL_SECONDS,
            )
        # The client's book-maintenance callback is registered first, so exit
        # checks see the applied snapshot/delta rather than the previous book.
        self.kalshi_client.on_orderbook_update(self.exit_monitor.on_orderbook_update)
        from src.matching.warmup import MarketWarmup
        warm_matchers = ([self.mapping_pipeline.matcher] if Config.KALSHI_TRADING_ENABLED else [])
        if polymarket_market_data is not None:
            warm_matchers.append(polymarket_market_data.matcher.sportsmeld)
        self.market_warmup = MarketWarmup(
            base_url=pinnodds_base_url, api_key=Config.PINNODDS_API_KEY or "",
            budget=self.pinnodds_rest_budget, sports=monitored_sport_ids,
            matchers=warm_matchers, polymarket=polymarket_market_data,
            recurring=not boards_only,
        ) if warm_matchers and Config.OPERATING_MODE != "replay" else None
        self.nvp_tracker = NvpMoveTracker()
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
        # Live runs keep their latency-gate inputs in the ledger, so a
        # baseline can be captured after the engine stops.
        self.execution_sample_recorder = None
        quality = getattr(self.executor, 'execution_quality', None)
        if Config.OPERATING_MODE == 'live' and quality is not None:
            from src.strategy.execution_samples import ExecutionSampleRecorder
            self.execution_sample_recorder = ExecutionSampleRecorder(
                self.ledger, run_id=self.strategy_run_id, mode=Config.OPERATING_MODE,
                dashboard_revision=Config.DASHBOARD_REVISION, trading_venues=Config.TRADING_VENUES)
            quality.sample_sink = self.execution_sample_recorder
        if self.polymarket:
            self.polymarket.trading.latency_tracker = self.latency_tracker
        if self.latency_tracker:
            self.kalshi_client.on_orderbook_update(self.latency_tracker.on_orderbook_update)
            self.kalshi_client.stream_ws.on_disconnect(self.latency_tracker.on_disconnect)
            # Public trades show when someone else takes the target ask first.
            self.kalshi_client.stream_ws.trade_stream = True
            self.kalshi_client.on_trade(self.latency_tracker.on_trade)
            if self.polymarket:
                # Polymarket book milestones and competing trades, from its market channel.
                self.polymarket.stream.books.on_update(self.latency_tracker.on_polymarket_book_update)
                self.polymarket.stream.books.on_trade(self.latency_tracker.on_polymarket_trade)

        if self.paper_exchange is not None:
            from src.shadow.paper_exchange import PaperBankroll
            # Resting paper sells hear book changes and public trades on both venues.
            self.kalshi_client.on_orderbook_update(self._paper_on_kalshi_book)
            self.kalshi_client.stream_ws.trade_stream = True
            self.kalshi_client.on_trade(self._paper_on_kalshi_trade)
            if self.polymarket:
                self.polymarket.stream.books.on_update(
                    lambda asset_id: self.paper_exchange.on_book_update(polymarket_ticker(asset_id)))
                self.polymarket.stream.books.on_trade(self._paper_on_polymarket_trade)
            self.paper_bankroll = PaperBankroll(
                self.ledger, self.position_manager, starting_balance=Config.EFFECTIVE_MAX_TOTAL_EXPOSURE,
                venues=[venue for venue, enabled in (("kalshi", Config.KALSHI_TRADING_ENABLED),
                                                     ("polymarket", Config.POLYMARKET_TRADING_ENABLED)) if enabled],
            )

        self.kill_switch = KillSwitchManager(
            KillSwitchConfig(
                enabled=Config.KILL_SWITCH_ENABLED,
                max_daily_loss=Config.EFFECTIVE_MAX_DAILY_LOSS,
                window_seconds=Config.KILL_SWITCH_WINDOW_SECONDS,
                max_unmapped_events=Config.MAX_UNMAPPED_EVENTS,
                max_api_errors=Config.MAX_API_ERRORS,
                max_orderbook_stale_rate=Config.MAX_ORDERBOOK_STALE_RATE,
                min_orderbook_stale_samples=Config.MIN_ORDERBOOK_STALE_SAMPLES,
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
        if self.polymarket:
            self.polymarket.trading.on_api_error(lambda event: self.kill_switch.record_api_error())
        self.executor.on_fill_mismatch(lambda event: self.kill_switch.record_fill_mismatch())
        self.exchange_lifecycle = ExchangeLifecycleSupervisor(
            self.kalshi_client,
            self.executor,
            poll_interval_seconds=Config.EXCHANGE_LIFECYCLE_POLL_SECONDS,
            auth_failure_threshold=Config.MAX_API_ERRORS,
            trading_enabled=(Config.INSTANCE_ROLE == "writer"),
            position_manager=self.position_manager,
        )
        # Positions that reach their market's settlement are booked at the
        # payout; until then reconciliation treats the market as settling.
        polymarket_live = bool(self.polymarket and self.polymarket.live)
        self.settlement_monitor = SettlementMonitor(
            self.executor, self.position_manager,
            kalshi=KalshiSettlements(self.kalshi_client) if Config.KALSHI_TRADING_ENABLED else None,
            polymarket=(PolymarketSettlements(self.polymarket.trading.gateway, self.polymarket.index)
                        if polymarket_live else None),
            exit_monitor=self.exit_monitor,
        )
        self.executor.settlement_probe = self.settlement_monitor.is_settling
        self.kalshi_client.on_market_update(self.settlement_monitor.on_market_update)
        if self.polymarket:
            self.polymarket.resolution_listeners.append(self.settlement_monitor.on_polymarket_resolved)
        if Config.OPERATING_MODE != 'replay':
            # An alert that found its game pending is evaluated once SportsMeld answers.
            self.mapping_pipeline.matcher.on_resolved(
                lambda event_id: self._on_match_resolved("kalshi", event_id))
            if self.polymarket:
                self.polymarket.matcher.on_resolved(
                    lambda event_id: self._on_match_resolved("polymarket", event_id))
        if getattr(Config, 'DASHBOARD_REVISION', '') or os.getenv('DASHBOARD_START_PAUSED') == 'true':
            # New local-product configurations always need an explicit resume after
            # startup reconciliation. Restarting must not silently enable entries.
            self.exchange_lifecycle.machine.pause('operator_pause')
        
        # Initialize opportunity scorer for trade prioritization
        if Config.SELECTIVE_EXECUTION:
            self.opportunity_scorer = OpportunityScorer(
                min_edge_threshold=Config.MIN_EDGE_THRESHOLD,
                min_total_score=Config.MIN_OPPORTUNITY_SCORE,
                max_opportunities=Config.MAX_TRACKED_OPPORTUNITIES,
                opportunity_ttl=Config.OPPORTUNITY_TTL_SECONDS,
                limit_rank_weight=Config.PINNACLE_LIMIT_RANK_WEIGHT,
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
        self.kill_switch_trip = None
        self._pinnodds_started = False
        self._pinnodds_started_at = None
        self.opportunity_execution_task = None
        self._opportunity_flush_event = None
        self._selective_flush_pending = False
        
        # Latency and unmapped event tracking
        from collections import deque
        self._pipeline_latencies = deque(maxlen=1000)  # Automatically limits size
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
            
            # PRE-SUBSCRIBE to orderbooks for all indexed markets
            # This prevents race condition where we try to trade before snapshot arrives
            logger.info("Pre-subscribing to orderbooks for all markets...")
            all_tickers = list(self.mapping_pipeline.market_index.market_metadata.keys())
            
            if all_tickers:
                # Subscribe in batches to avoid overwhelming WebSocket
                batch_size = 100
                for i in range(0, len(all_tickers), batch_size):
                    batch = all_tickers[i:i + batch_size]
                    await self.kalshi_client.subscribe_orderbook(batch)
                    logger.info(f"Subscribed to {len(batch)} orderbooks (batch {i//batch_size + 1})")
                    
                    # Small delay between batches to avoid rate limiting
                    if i + batch_size < len(all_tickers):
                        await asyncio.sleep(0.5)
                
                # Wait for snapshots to arrive (2 seconds should be enough)
                logger.info("Waiting for orderbook snapshots to arrive...")
                await asyncio.sleep(2.0)
                
                # Check how many orderbooks are ready
                ready_count = sum(
                    1 for ticker in all_tickers 
                    if self.orderbook_manager.is_ready(ticker)
                )
                logger.info(
                    f"Orderbook snapshots received: {ready_count}/{len(all_tickers)} "
                    f"({ready_count/len(all_tickers)*100:.1f}%)"
                )
                
                if ready_count < len(all_tickers) * 0.5:
                    logger.warning(
                        f"Only {ready_count}/{len(all_tickers)} orderbooks ready. "
                        f"Some markets may not be tradeable immediately."
                    )
            else:
                logger.warning("No markets found in index, skipping orderbook subscription")
            
        except Exception as e:
            logger.error(f"Failed to initialize market mapping pipeline: {e}")
            raise
    
    async def _subscribe_new_orderbooks(self) -> None:
        """Follow the order books of markets an index rebuild added.

        Startup subscribes every indexed market; a market listed later has no
        book, and so cannot be entered, until it is subscribed here. Tickers
        whose subscription failed stay unsubscribed and are retried after the
        next rebuild.
        """
        subscribed = self.kalshi_client.stream_ws.subscribed_tickers
        new = [
            ticker for ticker in self.mapping_pipeline.market_index.market_metadata
            if ticker not in subscribed
        ]
        for start in range(0, len(new), 100):
            await self.kalshi_client.subscribe_orderbook(new[start:start + 100])
        if new:
            logger.info("Subscribed to %d order books listed since the last index build", len(new))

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

    async def handle_odds_update(self, odds_data: Dict[str, Any]):
        """Handle a real-time Pinnacle event with home/away moneyline odds."""
        # Capture local books before the first await, retaining the feed's
        # original receipt clocks separately from this handler boundary.
        odds_data = self._annotate_latency_alert(self._observe_nvp_move(odds_data))
        await self.event_recorder.capture(
            "pinnodds_update", source="pinnodds", payload=odds_data,
            normalized=odds_data,
        )
        # A newer alert supersedes one waiting for its SportsMeld match; if the
        # game is still pending, this alert takes its place.
        self._forget_pending_alerts(odds_data)
        await self._evaluate_alert(odds_data)

    async def _evaluate_alert(self, odds_data: Dict[str, Any], *, only_venue: Optional[str] = None):
        sport = PINNODDS_SPORTSMELD_SPORTS.get((odds_data or {}).get('sport_id'), 'Unknown')
        token = _EVALUATION_SPORT.set(sport)
        try:
            await self._evaluate_alert_venues(odds_data, only_venue=only_venue)
        finally:
            _EVALUATION_SPORT.reset(token)

    async def _evaluate_alert_venues(self, odds_data: Dict[str, Any], *, only_venue: Optional[str] = None):
        """Evaluate an alert on every venue, or only ``only_venue`` when re-evaluating.

        A re-evaluation (``_on_match_resolved``) covers just the venue whose
        SportsMeld match was pending, so the other venue's decision on the
        same alert is not repeated.
        """
        # Outcomes already evaluated on some venue during this alert.
        routed: set = set()
        try:
            if only_venue == "polymarket":
                return  # Only the Polymarket pass below.
            if not Config.KALSHI_TRADING_ENABLED:
                # Polymarket only: no Kalshi mapping (an unmapped game is not an
                # error here). Normalize for fair values; the Polymarket pass in
                # ``finally`` evaluates every outcome.
                normalized = await self.mapping_pipeline.normalizer.normalize(odds_data)
                if normalized:
                    self._on_normalized(odds_data, normalized)
                return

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
                    self._remember_pending_alert("kalshi", odds_data)
                    logger.debug(
                        f"Match pending for {home_team} vs {away_team} (event_id: {event_id})"
                    )
                    await self._capture_rejection(
                        "match_pending", event_id=event_id,
                        home_team=home_team, away_team=away_team,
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
                self.kill_switch.record_unmapped_event(event_key=unmapped_event_key)
                
                # Log unmapped event as warning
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
            for role, ticker, fair, check_fair, team_code, team_name in (
                ('home', home_ticker, home_fair_prob, home_check_fair_prob, home_team_code, home_team),
                ('away', away_ticker, away_fair_prob, away_check_fair_prob, away_team_code, away_team),
            ):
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
                    if not all(self._validate_entry_orderbook(
                        ticker=ticker, side=side, price=None, size=1, require_depth=False,
                    ) for side in ('yes', 'no')):
                        await self._capture_rejection(
                            f"{role}_orderbook_validation", event_id=event_id, ticker=ticker)
                        continue
                    yes_bid, yes_ask = self.orderbook_manager.get_best_bid_ask(ticker, 'yes')
                    no_bid, no_ask = self.orderbook_manager.get_best_bid_ask(ticker, 'no')
                    if yes_ask is None or no_ask is None:
                        await self._capture_rejection(
                            f"{role}_orderbook_missing_prices", event_id=event_id,
                            ticker=ticker, yes_ask=yes_ask, no_ask=no_ask)
                        continue
                    await self._evaluate_routed(role, routed, odds_data, dict(
                        ticker=ticker, fair_prob=fair, check_fair_prob=check_fair,
                        kalshi_yes_ask=yes_ask, kalshi_no_ask=no_ask,
                        team_name=team_name, odds_data=odds_data, team_code=team_code,
                        kalshi_yes_bid=yes_bid, kalshi_no_bid=no_bid,
                        outcome_count=len(team_assignments),
                    ))
                except Exception:
                    logger.exception("Failed to evaluate %s outcome %s", role, ticker)
        
        except Exception as e:
            logger.error(f"Error handling odds update: {e}", exc_info=True)
        finally:
            if self.polymarket and only_venue != "kalshi":
                try:
                    await self._evaluate_polymarket_only(odds_data, routed)
                except Exception:
                    logger.exception("Polymarket evaluation failed")
            self._signal_selective_flush()

    def _pending_alert_key(self, venue: str, odds_data: Dict[str, Any]) -> Optional[tuple]:
        event_id = self._pinnacle_event_id_from_odds(odds_data)
        return (venue, event_id) if event_id else None

    def _remember_pending_alert(self, venue: str, odds_data: Dict[str, Any]) -> None:
        """Keep the latest alert whose game SportsMeld has not matched yet on ``venue``."""
        key = self._pending_alert_key(venue, odds_data)
        if key is None:
            return
        pending = self._pending_alerts
        pending[key] = odds_data
        pending.move_to_end(key)
        while len(pending) > MAX_PENDING_ALERTS:
            pending.popitem(last=False)

    def _forget_pending_alerts(self, odds_data: Dict[str, Any]) -> None:
        for venue in ("kalshi", "polymarket"):
            key = self._pending_alert_key(venue, odds_data)
            if key is not None:
                self._pending_alerts.pop(key, None)

    def _on_match_resolved(self, venue: str, event_id: str) -> None:
        """SportsMeld matched a game: evaluate the alert that found it pending, now.

        The hot path never waits for SportsMeld. Instead the alert that was
        skipped as pending is evaluated as soon as the match lands (about one
        SportsMeld round trip later), on that venue only, against fresh books
        and the latest fair value. The usual staleness checks still apply.

        The joint resolver reports a game matched on both venues in the same
        pass back to back. Both answers then join one evaluation across both
        venues, which routes each outcome to a single venue.
        """
        odds_data = self._pending_alerts.pop((venue, str(event_id)), None)
        if odds_data is None or not self.running:
            return
        # This alert waited for the match, so its market was matched now.
        odds_data = {**odds_data, '_market_matched_at': time.time()}
        batch = self._resolved_venues.get(str(event_id))
        if batch is not None:
            batch.add(venue)  # Its evaluation has not started yet: evaluate both.
            return
        self._resolved_venues[str(event_id)] = {venue}
        logger.info("SportsMeld matched event %s on %s; evaluating its pending alert", event_id, venue)
        task = asyncio.create_task(self._evaluate_resolved_alert(str(event_id), odds_data))
        self._reevaluation_tasks.add(task)
        task.add_done_callback(self._reevaluation_tasks.discard)

    async def _evaluate_resolved_alert(self, event_id: str, odds_data: Dict[str, Any]) -> None:
        venues = self._resolved_venues.pop(event_id)
        only_venue = next(iter(venues)) if len(venues) == 1 else None
        label = only_venue or "all"
        await self.event_recorder.capture(
            "match_resolved_reevaluation", source="sportsmeld",
            payload={"venue": label, "venues": sorted(venues),
                     "event_id": self._pinnacle_event_id_from_odds(odds_data)},
            normalized={"venue": label},
        )
        await self._evaluate_alert(odds_data, only_venue=only_venue)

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
        stale_failure = (
            not result.ok and
            (
                "stale" in result.reason.lower()
                or "snapshot" in result.reason.lower()
                or "resync" in result.reason.lower()
            )
        )
        self.kill_switch.record_orderbook_check(stale=stale_failure)
        if not result.ok:
            logger.warning(f"{ticker}: Fresh orderbook check failed - {result.reason}")

    def _validate_entry_orderbook(
        self,
        *,
        ticker: str,
        side: str,
        price: int | None,
        size: int,
        require_depth: bool = True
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

        Entry: an IOC buy at the ask can fill at most the contracts offered
        there, and the entry guard would reject the whole trade for asking
        more, so the size shrinks to the offered depth instead. The guard's
        MIN_ORDERBOOK_DEPTH still applies as a market-quality floor.

        Exit: stop-loss and timeout exits sell only the visible bid, so the
        position is held to MAX_ENTRY_TO_BID_DEPTH_RATIO times the bid depth.

        Returns (size, details) where details records the Kelly size, both
        depths and which one bound the size, if any. Size never increases.
        """
        offered = int(ask_depth(self.orderbook_manager, ticker, side, ask))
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

        verified_fair, price_evidence = await self._verified_price(
            odds_data or {}, ticker, fair_prob, ask=ask)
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

        size = await self.position_manager.calculate_position_size(
            ticker=ticker,
            edge=edge,
            price=ask
        )
        evaluated = {**calculation, "side": side, "size": size}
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
        if is_polymarket_ticker(ticker) and self._ticker_pinnacle_role.get(ticker):
            # Kept with the position so a restart can restore its live fair value.
            risk_context["pinnacle_role"] = self._ticker_pinnacle_role[ticker]
        if self.polymarket:
            await self._share_game_risk_key(risk_context, ticker)
        betfair_odds = await self._betfair_odds_check(
            odds_data, ticker=ticker, fair_prob=fair_prob, ask=ask, stage="decision", size=size,
        )
        if betfair_odds is not None:
            risk_context["betfair_odds_verification"] = betfair_odds.as_dict()
            # Enforce requires affirmative verification, including fresh quotes.
            if not betfair_odds.verified and self._betfair_enforced((odds_data or {}).get("sport_id")):
                await self._capture_strategy_evaluation(
                    {**evaluated, "betfair_odds": betfair_odds.as_dict()},
                    "rejected", betfair_odds.reason,
                )
                logger.info(f"{ticker} {side_name}: Skipped - betfair-odds {betfair_odds.reason}")
                return
        # Calculate expected value
        expected_value = self.fee_calculator.calculate_profit_after_fees(
            edge=edge_raw,
            price=ask,
            size=size,
            side=side,
            exit_price=exit_price,
            ticker=ticker,
        )

        execution_value = self._execution_value(ticker, fair_prob, ask,
            self.orderbook_manager.get_best_bid(ticker, side), size, odds_data)
        if execution_value is None or execution_value['net_per_share'] < Config.MIN_PROFIT_AFTER_FEES:
            await self._capture_strategy_evaluation(
                {**evaluated, 'execution_value': execution_value}, 'rejected', 'execution_value_insufficient')
            return
        expected_value = execution_value['expected_net_dollars']
        risk_context['execution_value'] = execution_value

        tracker = self.latency_tracker
        if tracker:
            try:
                alert = (odds_data or {}).get('_latency_alert') or alert_context(odds_data or {})
                matched_at = (odds_data or {}).get('_market_matched_at')
                alert = {**alert, 'execution_value': execution_value,
                         'routing': (odds_data or {}).get('_routing_evidence'),
                         # Without a pending match, the mapping was cached before the alert.
                         'market_matched': {'wall_time': matched_at,
                                            'source': 'pending_alert' if matched_at else 'cached_mapping'}}
                if betfair_odds is not None:
                    alert = {**alert, 'betfair_odds_verification': betfair_odds.as_dict()}
                risk_context['latency_signal'] = tracker.begin(
                    alert, ticker=ticker, side=side, fair_prob=fair_prob,
                    size=size, price=ask,
                    receipt_book=alert.get('receipt_books', {}).get(f'{ticker}:{side}'),
                )
            except Exception:
                logger.exception('Could not register latency signal')

        if (not self.opportunity_scorer or
                (betfair_odds is not None and betfair_odds.incident_supported)):
            # Incident-confirmed latency entries submit without ranking delay.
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
        recorder = self.event_recorder
        if recorder is None:
            return
        # Mode and sport let the dashboard's filters include evaluations.
        recorded = {"decision": decision, "reason": reason,
                    "operating_mode": Config.OPERATING_MODE, "sport": _EVALUATION_SPORT.get(), **calculations}
        await recorder.capture(
            "strategy_evaluation", source="strategy", payload=recorded, normalized=recorded,
        )

    async def _capture_rejection(self, reason: str, **details: Any) -> None:
        await self._capture_strategy_evaluation(details, "rejected", reason)

    async def _capture_scored_opportunity(
        self, opportunity, decision: str, reason: str | None,
    ) -> None:
        await self._capture_strategy_evaluation({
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
        }, decision, reason)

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
        }
        if is_polymarket_ticker(ticker):
            context["venue"] = "polymarket"
            context['min_order_size'] = market_metadata.get('min_order_size')
            context["market_label"] = (
                f"{market_metadata.get('outcome_name')} — {market_metadata.get('title')}"
            )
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
            if is_polymarket_ticker(ticker):
                context['entry_bid_cents'] = bid
            depth = self.orderbook_manager.get_depth(ticker, side, bid)
        except Exception:
            logger.debug("Could not read book liquidity for %s %s", ticker, side, exc_info=True)
            return context
        if isinstance(depth, (int, float)) and not isinstance(depth, bool) and depth > 0:
            context["book_depth_dollars"] = depth * bid / 100.0
        return context

    @staticmethod
    def _pinnacle_event_id_from_odds(odds_data: Dict[str, Any] | None) -> str | None:
        if not odds_data:
            return None
        event_id = odds_data.get("id") or odds_data.get("event_id")
        return str(event_id) if event_id is not None else None

    def _kalshi_quote(self, event_id: str, role: str):
        """Kalshi YES top and per-contract fee for a Pinnacle outcome, once mapped."""
        size = Config.POLYMARKET_OBSERVER_REFERENCE_SIZE
        for ticker, mapped_event in self._ticker_pinnacle_event.items():
            if mapped_event == event_id and self._ticker_pinnacle_role.get(ticker) == role:
                def fee(price: float, ticker: str = ticker) -> float:
                    return self.kalshi_venue.order_fee(ticker, price, size) / size
                return ticker, self.kalshi_venue.book_top(ticker, 'yes'), fee
        return None

    @property
    def market_index(self):
        """Market metadata for every venue: Kalshi's index, plus PM- tickers when enabled."""
        return self._venue_market_index or self.mapping_pipeline.market_index

    def _on_normalized(self, pinnacle_event: Dict[str, Any], normalized: Dict[str, Any]) -> None:
        """Keep each event's latest normalized odds and feed the lag observer."""
        event_id = str(normalized.get('event_id') or '')
        if event_id:
            self._normalized_events[event_id] = normalized
            self._normalized_events.move_to_end(event_id)
            while len(self._normalized_events) > 5000:
                self._normalized_events.popitem(last=False)
        if self.polymarket_observer:
            self.polymarket_observer.on_normalized(pinnacle_event, normalized)

    def _paper_latency_seconds(self, ticker: str) -> float:
        """Configured round trip to the venue for a paper order."""
        milliseconds = (Config.SHADOW_POLYMARKET_LATENCY_MS if is_polymarket_ticker(ticker)
                        else Config.SHADOW_KALSHI_LATENCY_MS)
        return milliseconds / 1000

    def _paper_sports_delay(self, ticker: str) -> Optional[float]:
        """The Polymarket market's own matching delay, at least SHADOW_POLYMARKET_SECONDS_DELAY."""
        from src.polymarket_venue.delay import seconds_delay
        metadata = self.market_index.get_market_metadata(ticker) or {}
        delay = seconds_delay(metadata.get('seconds_delay'))
        return max(delay or 0.0, Config.SHADOW_POLYMARKET_SECONDS_DELAY)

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

    def _paper_on_polymarket_trade(self, message) -> None:
        """Polymarket ``last_trade_price``: a taker BUY of the token buys its YES contract."""
        if message.get('event_type') != 'last_trade_price' or not message.get('asset_id'):
            return
        try:
            quantity = float(message['size'])
            yes_price = float(message['price']) * 100
        except (KeyError, TypeError, ValueError):
            return
        self.paper_exchange.on_trade(polymarket_ticker(str(message['asset_id'])),
                                     str(message.get('side') or '').upper() == 'BUY', yes_price, quantity,
                                     trade_id=message.get('transaction_hash'))

    def _on_polymarket_book_update(self, asset_id: str) -> None:
        ticker = polymarket_ticker(asset_id)
        if self.market_index.get_market_metadata(ticker):
            self.exit_monitor.on_orderbook_update({'type': 'orderbook_delta', 'msg': {'market_ticker': ticker}})

    async def _fresh_fair_prob(
        self, event: Dict[str, Any], ticker: str, *, check_probabilities: list | None = None,
    ) -> Optional[float]:
        """Fresh primary and optional check probabilities from the same normalization."""
        if not is_polymarket_ticker(ticker):
            if check_probabilities is not None:
                return await self.mapping_pipeline.get_fresh_fair_prob_for_ticker(
                    event, ticker, check_probabilities=check_probabilities)
            return await self.mapping_pipeline.get_fresh_fair_prob_for_ticker(event, ticker)
        role = self._ticker_pinnacle_role.get(ticker)
        if not role:
            return None
        try:
            normalized = await self.mapping_pipeline.normalizer.normalize(event)
        except Exception:
            logger.warning("Failed to refresh fair probability for %s", ticker, exc_info=True)
            return None
        fair_prob = (normalized or {}).get(f'fair_{role}_prob')
        check_fair = (normalized or {}).get(f'check_fair_{role}_prob')
        if check_probabilities is not None and check_fair is not None:
            check_probabilities.append(check_fair)
        if isinstance(fair_prob, (int, float)) and not isinstance(fair_prob, bool) and 0 < fair_prob < 1:
            return float(fair_prob)
        return None

    def _contract_rules_check(self, event, ticker):
        from src.matching.contract_rules import ContractRuleBook
        book = getattr(self, '_contract_rule_book', None)
        if book is None or str(book.path) != str(Path(Config.CONTRACT_RULES_FILE)):
            book = self._contract_rule_book = ContractRuleBook(Config.CONTRACT_RULES_FILE)
        return book.check(event or {}, ticker, self.market_index.get_market_metadata(ticker) or {})

    async def _verified_rest_snapshot(self, event, *, wait=True):
        """Coalesce bounded REST observations without renewing alert freshness."""
        from src.matching.contract_rules import digest, source_identity
        event_id = str(event.get('id') or event.get('event_id') or '')
        key = (event_id, digest(source_identity(event)), str(event.get('source_updated_at')),
               str(event.get('alert_id')))
        cache = getattr(self, '_verified_price_cache', None)
        if cache is None:
            cache = self._verified_price_cache = OrderedDict()
            self._verified_price_tasks = {}
        def fresh(snapshot):
            if not isinstance(snapshot, dict):
                return False
            if (snapshot.get('source') != 'pinnodds_rest_verification'
                    or snapshot.get('outcome_count') != event.get('outcome_count')
                    or snapshot.get('period', 0) != event.get('period', 0)):
                return False
            stamp, age, duration = (snapshot.get('observation_monotonic'), snapshot.get('board_age_seconds'),
                                    snapshot.get('request_duration_seconds'))
            return (all(isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)
                        for v in (stamp, age, duration)) and age >= 0 and duration >= 0
                    and time.monotonic() >= stamp
                    and 0 <= time.monotonic() - stamp + age + duration <= Config.VERIFIED_PRICE_MAX_AGE_SECONDS)
        snapshot = cache.get(key)
        if fresh(snapshot):
            cache.move_to_end(key)
            return snapshot
        tasks = self._verified_price_tasks
        if key not in tasks:
            if len(tasks) >= 32:
                return None
            async def observe():
                try:
                    value = await self.pinnodds_feed.verify_rest_event(
                        event, timeout_seconds=Config.PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS)
                    if fresh(value):
                        cache[key] = value
                        while len(cache) > 5000:
                            cache.popitem(last=False)
                        return value
                    return None
                except Exception:
                    logger.warning('Current Pinnodds price observation unavailable for %s', event_id, exc_info=True)
                    return None
                finally:
                    tasks.pop(key, None)
            task = asyncio.create_task(observe())
            tasks[key] = task
            self._reevaluation_tasks.add(task)
            task.add_done_callback(self._reevaluation_tasks.discard)
        return await asyncio.shield(tasks[key]) if wait else None

    async def _verified_price(self, event, ticker, fair_prob, *, ask, size=None,
                              stage='decision', betfair=None, snapshot=None):
        """Return an evidenced probability, never promote an alert/incident to a price."""
        details = dict(status='recent_alert', verified=False, reason='current_price_unverified')
        if betfair is None:
            betfair = await self._betfair_odds_check(
                event, ticker=ticker, fair_prob=fair_prob, ask=ask, stage=stage, size=size)
        if (betfair is not None and betfair.price_verified
                and self._contract_rules_check(event, ticker).get('betfair_compatible') is True):
            probability = betfair.betfair_odds_prob
            age = betfair.quote_age_seconds
            if (isinstance(probability, (int, float)) and not isinstance(probability, bool)
                    and math.isfinite(probability) and 0 < probability < 1
                    and isinstance(age, (int, float)) and not isinstance(age, bool)
                    and math.isfinite(age) and 0 <= age <= Config.VERIFIED_PRICE_MAX_AGE_SECONDS):
                return min(fair_prob, probability), dict(status='verified_price', verified=True,
                    source='betfair_price', quote_age_seconds=age, fair_probability=min(fair_prob, probability),
                    valid_until_monotonic=time.monotonic() + Config.VERIFIED_PRICE_MAX_AGE_SECONDS - age)
        if not Config.pinnodds_rest_verification_for(not self._betfair_uncovered_sport(event.get('sport_id'))):
            return None, details
        snapshot = snapshot or await self._verified_rest_snapshot(event, wait=stage != 'exit')
        if not isinstance(snapshot, dict):
            return None, details
        probability = await self._fresh_fair_prob(snapshot, ticker)
        stamp, age, duration = (snapshot.get('observation_monotonic'), snapshot.get('board_age_seconds'),
                                snapshot.get('request_duration_seconds'))
        if (not isinstance(probability, (int, float)) or isinstance(probability, bool)
                or not math.isfinite(probability) or not 0 < probability < 1
                or snapshot.get('source') != 'pinnodds_rest_verification'
                or snapshot.get('outcome_count') != event.get('outcome_count')
                or snapshot.get('period', 0) != event.get('period', 0)
                or any(not isinstance(v, (int, float)) or isinstance(v, bool) or not math.isfinite(v)
                       for v in (stamp, age, duration)) or age < 0 or duration < 0 or time.monotonic() < stamp
                or not 0 <= time.monotonic() - stamp + age + duration <= Config.VERIFIED_PRICE_MAX_AGE_SECONDS):
            return None, details
        return min(fair_prob, probability), dict(status='verified_price', verified=True,
            source='pinnodds_rest', observation_monotonic=stamp, board_age_seconds=age,
            fair_probability=min(fair_prob, probability),
            valid_until_monotonic=stamp + Config.VERIFIED_PRICE_MAX_AGE_SECONDS - age - duration)

    def _cross_venue_event_key(self, pinnacle_event_id: str) -> str:
        """Portfolio-risk event id: the game's Kalshi event when mapped there."""
        index = self.mapping_pipeline.market_index
        for ticker, event_id in self._ticker_pinnacle_event.items():
            if event_id == pinnacle_event_id and not is_polymarket_ticker(ticker):
                event_ticker = (index.get_market_metadata(ticker) or {}).get('event_ticker')
                if event_ticker:
                    return event_ticker
        return f"PIN-{pinnacle_event_id}"

    async def _share_game_risk_key(self, risk_context: Dict[str, Any], ticker: str) -> None:
        """Keep every position on one game under one portfolio-risk event.

        A game is keyed by its Kalshi event, or by ``PIN-<id>`` when it reached
        Polymarket before any Kalshi mapping. A new entry joins the key its
        game's open positions and orders already use, so per-event limits see
        all of them. Hedge credit is not claimed across keys: the venues name
        outcomes differently, so they could not be told apart.
        """
        pinnacle_event_id = self._ticker_pinnacle_event.get(ticker)
        if not pinnacle_event_id:
            return
        positions = await self.position_manager.get_all_positions()
        pending = await self.position_manager.get_pending_orders()
        for row in [*positions, *pending]:
            other = row.get('ticker')
            if other == ticker or self._ticker_pinnacle_event.get(other) != pinnacle_event_id:
                continue
            key = (row.get('risk_context') or row.get('execution_context') or {}).get('event_id')
            if not key:
                continue
            if key != risk_context.get('event_id'):
                logger.info("%s joins risk event %s held by %s", ticker, key, other)
                risk_context.update(event_id=key, correlation_group=key)
                for field in ('outcome_group', 'outcome', 'outcome_count'):
                    risk_context.pop(field, None)
            return

    async def _polymarket_candidate(self, odds_data: Dict[str, Any], role: str) -> Optional[Dict[str, Any]]:
        """``_evaluate_opportunity`` arguments for this role on Polymarket, if tradeable."""
        if not self.polymarket:
            return None
        event_id = self._pinnacle_event_id_from_odds(odds_data)
        normalized = self._normalized_events.get(event_id or '')
        fair_prob = (normalized or {}).get(f'fair_{role}_prob')
        if fair_prob is None:
            return None
        match, reason = self.polymarket.matcher.match(normalized)
        outcome = match.outcomes.get(role) if match else None
        if outcome is None:
            if reason == "pending":
                # Evaluated again on SportsMeld's answer.
                self._remember_pending_alert("polymarket", odds_data)
            await self._capture_rejection(f"polymarket_{reason}", event_id=event_id, role=role)
            return None
        ticker = await self.polymarket.register(
            match.game, outcome, event_ticker=self._cross_venue_event_key(event_id),
        )
        self._ticker_pinnacle_event[ticker] = event_id
        self._ticker_pinnacle_role[ticker] = role
        if not self._validate_entry_orderbook(ticker=ticker, side='yes', price=None, size=1, require_depth=False):
            await self._capture_rejection("polymarket_orderbook_validation", event_id=event_id, ticker=ticker)
            return None
        yes_bid, yes_ask = self.orderbook_manager.get_best_bid_ask(ticker, 'yes')
        no_bid, no_ask = self.orderbook_manager.get_best_bid_ask(ticker, 'no')
        if yes_ask is None or no_ask is None:
            await self._capture_rejection("polymarket_orderbook_missing_prices", event_id=event_id, ticker=ticker)
            return None
        return dict(
            ticker=ticker, fair_prob=fair_prob, check_fair_prob=normalized.get(f'check_fair_{role}_prob'),
            kalshi_yes_ask=yes_ask, kalshi_no_ask=no_ask,
            team_name=outcome.name, odds_data=odds_data, team_code=outcome.name,
            kalshi_yes_bid=yes_bid, kalshi_no_bid=no_bid, outcome_count=len(match.outcomes),
        )

    async def _evaluate_routed(
        self, role: str, routed: set, odds_data: Dict[str, Any], kalshi: Dict[str, Any],
    ) -> None:
        """Choose one directional venue; never construct complementary legs."""
        routed.add(role)
        candidate = await self._polymarket_candidate(odds_data, role)
        await self._select_directional_venue(odds_data, role, [kalshi, candidate])

    def _execution_value(self, ticker, fair, ask, bid, size, odds_data):
        from src.strategy.execution_value import estimate
        elapsed = 0.0
        stamp = (odds_data or {}).get('alert_received_monotonic_ns')
        if isinstance(stamp, int):
            elapsed = max(0.0, (time.monotonic_ns() - stamp) / 1e9)
        horizon = elapsed + Config.EXECUTION_REQUEST_TAIL_SECONDS
        if is_polymarket_ticker(ticker):
            metadata = self.market_index.get_market_metadata(ticker) or {}
            from src.polymarket_venue.delay import seconds_delay
            delay = seconds_delay(metadata.get('seconds_delay'))
            if delay is None:
                return None
            horizon = self.polymarket.trading.delay_budget.horizon(delay, elapsed=elapsed)
        quality = getattr(self.executor, 'execution_quality', None)
        summary = quality.net_execution_summary() if quality is not None else {}
        venue = 'polymarket' if is_polymarket_ticker(ticker) else 'kalshi'
        observed = summary.get(venue, {}) if isinstance(summary, dict) else {}
        from src.strategy.net_execution import observed_cap, execution_cohort, cohort_evidence, summarize_exits
        bound = observed_cap(observed) if isinstance(observed, dict) else None
        depth = self.orderbook_manager.get_depth(ticker, 'yes', bid)
        cohort = execution_cohort((odds_data or {}).get('sport_id'),
            self._pinnacle_reference_age(odds_data or {}), ask - bid,
            size / depth if isinstance(depth, (int, float)) and depth > 0 else None, horizon)
        rows = getattr(quality, 'realized_exits', ()) if quality is not None else ()
        evidence_provider = getattr(quality, 'admission_execution_evidence', None)
        if callable(evidence_provider):
            rows = evidence_provider()
            historical_bound = observed_cap(summarize_exits(rows)[venue])
            if historical_bound is not None:
                bound = historical_bound if bound is None else min(bound, historical_bound)
        evidence = cohort_evidence(rows, venue, cohort)
        cohort_bound = observed_cap(evidence)
        if cohort_bound is not None:
            bound = cohort_bound if bound is None else min(bound, cohort_bound)
        if Config.DEPLOYMENT_STAGE == 'production' and not evidence['qualified']:
            return None
        result = estimate(ask=ask, bid=bid, fair=fair, size=size, horizon=horizon,
            fill_probability=(Config.POLYMARKET_EXECUTION_FILL_PROBABILITY if is_polymarket_ticker(ticker)
                              else Config.KALSHI_EXECUTION_FILL_PROBABILITY),
            convergence_probability=Config.EXECUTION_CONVERGENCE_PROBABILITY,
            decay_per_second=Config.EXECUTION_DECAY_PER_SECOND,
            reversal_probability=Config.EXECUTION_REVERSAL_PROBABILITY,
            reversal_loss_cents=Config.EXECUTION_REVERSAL_LOSS_CENTS,
            failed_exit_probability=Config.EXECUTION_FAILED_EXIT_PROBABILITY,
            observed_net_per_share=bound,
            buffer_cents=Config.EXECUTION_RISK_BUFFER_CENTS,
            fee_calculator=self.fee_calculator, ticker=ticker)
        if result is not None:
            result.update(execution_cohort=cohort, cohort_samples=evidence['closed_positions'],
                          cohort_qualified=evidence['qualified'])
        return result

    async def _routing_candidate_value(self, candidate, odds_data):
        """Preview executable size and admission without reserving or submitting."""
        from src.utils.liquidity_filter import check_market_liquidity_and_fees

        ticker, ask = candidate['ticker'], candidate['kalshi_yes_ask']
        rule_check = self._contract_rules_check(odds_data, ticker)
        if not rule_check['verified']:
            await self._capture_rejection(rule_check['reason'], ticker=ticker, contract_rules=rule_check)
            return None
        if not isinstance(ask, (int, float)) or isinstance(ask, bool) or not 0 < ask < 100:
            return None
        if candidate['fair_prob'] is None:
            return None
        metadata = self.market_index.get_market_metadata(ticker)
        book = self.orderbook_manager.get_orderbook_snapshot(ticker)
        if not metadata or not book:
            return None
        fee = metadata.get('fee')
        if fee is not None and not fee.priceable:
            return None
        if (not is_polymarket_ticker(ticker)
                and getattr(self.position_manager, 'enforce_shard_cash', False)):
            # The account total is not spendable on every Kalshi shard. Use
            # the same authoritative resolver as admission before sizing.
            try:
                index = await self.executor.kalshi_client.resolve_exchange_index(ticker)
                self.position_manager.register_market_shard(ticker, index)
            except Exception:
                logger.warning("Cannot preview Kalshi shard cash for %s", ticker, exc_info=True)
                return None
        bid = self.orderbook_manager.get_best_bid(ticker, 'yes')
        raw, exit_price, edge = self._fee_adjusted_exit_edge(
            candidate['fair_prob'], ask, bid, 'yes', ticker=ticker)
        if edge is None or edge < Config.MIN_EDGE_THRESHOLD:
            return None
        check_fair = candidate.get('check_fair_prob')
        if check_fair is not None:
            check_edge = self._fee_adjusted_exit_edge(check_fair, ask, bid, 'yes', ticker=ticker)[2]
            if check_edge is None or check_edge < Config.MIN_EDGE_THRESHOLD:
                return None
        risk_context = self._static_risk_context(
            ticker=ticker, side='yes', market_metadata=metadata,
            odds_data=odds_data, team_code=candidate.get('team_code'),
            outcome_count=candidate.get('outcome_count'))
        if self.polymarket:
            await self._share_game_risk_key(risk_context, ticker)
        risk_context = self._entry_risk_context(risk_context, ticker=ticker, side='yes')
        size = await self.position_manager.calculate_position_size(
            ticker=ticker, edge=edge, price=ask, risk_context=risk_context)
        size, depth = self._cap_size_to_liquidity(ticker, 'yes', ask, size)
        if size <= 0:
            return None
        if is_polymarket_ticker(ticker):
            minimum = metadata.get('min_order_size')
            if (isinstance(minimum, bool) or not isinstance(minimum, (int, float))
                    or not math.isfinite(minimum) or minimum <= 0 or size < minimum):
                return None
        if self._edge_at_size(raw, ask, size, 'yes', exit_price, ticker=ticker) < Config.MIN_EDGE_THRESHOLD:
            return None
        if not self._validate_entry_orderbook(ticker=ticker, side='yes', price=ask, size=size):
            return None
        allowed, _ = check_market_liquidity_and_fees(
            market={'ticker': ticker, 'volume_24h': metadata.get('volume_24h', 0)},
            orderbook=book, edge=raw, price=ask, size=size, side='yes',
            liquidity_filter=self.liquidity_filter, fee_calculator=self.fee_calculator,
            exit_price=exit_price)
        if not allowed:
            return None
        value = self._execution_value(ticker, candidate['fair_prob'], ask, bid, size, odds_data)
        if value is None or value['net_per_share'] < Config.MIN_PROFIT_AFTER_FEES:
            return None
        return dict(ticker=ticker, depth=depth, size=size, execution_value=value)

    async def _select_directional_venue(self, odds_data, role, candidates):
        key = (self._pinnacle_event_id_from_odds(odds_data), role,
               str((odds_data or {}).get('alert_id') or (odds_data or {}).get('source_updated_at')))
        selections = getattr(self, '_venue_selections', None)
        if selections is None:
            selections = self._venue_selections = OrderedDict()
        selection = selections.get(key)
        if selection is not None and selection['state'] != 'retryable':
            return
        if selection is None:
            selection = selections[key] = {'ticker': None, 'state': 'retryable'}
        # Claim before the first await: concurrent retries cannot both admit.
        selection['state'] = 'evaluating'
        try:
            ranked, evidence = [], []
            for candidate in candidates:
                if candidate is None or (selection['ticker'] is not None
                                         and candidate['ticker'] != selection['ticker']):
                    continue
                preview = await self._routing_candidate_value(candidate, odds_data)
                evidence.append(preview or dict(ticker=candidate['ticker'], rejection='routing_ineligible'))
                if preview:
                    ranked.append((preview['execution_value']['expected_net_dollars'], candidate))
            ranked.sort(key=lambda item: item[0], reverse=True)
            if not ranked:
                await self._capture_strategy_evaluation({'venues': evidence}, 'rejected', 'no_executable_venue')
                return
            chosen = ranked[0][1]
            selection['ticker'] = chosen['ticker']
            await self._capture_strategy_evaluation(
                {'venues': evidence, 'selected_ticker': chosen['ticker'], 'role': role},
                'routed', 'expected_net_execution_value')
            # Once evaluation crosses into queue admission, an exception or
            # cancellation must not reopen an order with an unknown outcome.
            selection['state'] = 'admitting'
            admitted = await self._evaluate_opportunity(**{**chosen, 'odds_data': {
                **(chosen.get('odds_data') or odds_data or {}),
                '_routing_evidence': {'selected_ticker': chosen['ticker'], 'venues': evidence, 'selected_at': time.time()},
            }})
            selection['state'] = 'committed' if admitted else 'retryable'
        finally:
            if selection['state'] == 'admitting':
                selection['state'] = 'committed'
            if selection['state'] == 'evaluating':
                selection['state'] = 'retryable'
            if selection['ticker'] is None:
                selections.pop(key, None)
            # Never evict an in-flight evaluation while it can still submit.
            for old_key in list(selections):
                if len(selections) <= 5000:
                    break
                if old_key != key and selections[old_key]['state'] not in ('evaluating', 'admitting'):
                    selections.pop(old_key)

    async def _evaluate_polymarket_only(self, odds_data: Dict[str, Any], routed: set) -> None:
        """Outcomes Kalshi could not evaluate (unmapped, closing, bad book) on Polymarket."""
        if not self.polymarket:
            return
        for role in ('home', 'away'):
            if role in routed:
                continue
            candidate = await self._polymarket_candidate(odds_data, role)
            if candidate is not None:
                await self._select_directional_venue(odds_data, role, [candidate])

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
        bid = self.orderbook_manager.get_best_bid(ticker, side)
        verified, evidence = await self._verified_price(event, ticker, fair_prob,
            ask=bid if isinstance(bid, (int, float)) else 50, stage='exit')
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
            if not self._pinnodds_refresh_allowed((execution.get('risk_context') or {}).get('sport')):
                return None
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
            if not self._pinnodds_refresh_allowed(context.get("sport")):
                return "stale_pinnacle_signal"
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
        if (Config.pinnodds_rest_verification_for(not self._betfair_uncovered_sport(event.get("sport_id")))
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
        verified_fair, proof = await self._verified_price(event, ticker, fair_prob,
            ask=metadata['price'], size=metadata['quantity'], stage='submission', snapshot=snapshot)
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
        if not self._validate_entry_orderbook(ticker=ticker, side=side, price=price, size=size):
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
        value = self._execution_value(ticker, fair_prob, price, bid, size,
            {**event, **({'alert_received_monotonic_ns': original_receipt} if original_receipt else {})})
        if value is None or value['net_per_share'] < Config.MIN_PROFIT_AFTER_FEES:
            return 'execution_value_expired'
        context['execution_value'] = value
        if self._betfair_enforced(event.get("sport_id")):
            betfair_odds = await self._betfair_odds_check(
                event, ticker=ticker, fair_prob=fair_prob, ask=price, stage="submission", size=size,
            )
            if betfair_odds is None or not betfair_odds.verified:
                return betfair_odds.reason if betfair_odds is not None else "betfair_odds_unavailable"
        if self.pinnodds_feed.get_latest_pipeline_event(
                str(event_id), max_age_seconds=Config.entry_reference_max_age()) != event:
            return 'pinnacle_signal_changed'
        if time.monotonic() > proof['valid_until_monotonic']:
            return 'current_price_verification_expired'
        rules = self._contract_rules_check(event, ticker)
        if not rules['verified']:
            return rules['reason']
        if is_polymarket_ticker(ticker):
            minimum = (self.market_index.get_market_metadata(ticker) or {}).get('min_order_size')
            self.position_manager.set_market_minimum(ticker, minimum)
            if not await self.position_manager.polymarket_dust_within_limit():
                return 'polymarket_dust_exposure_limit'
        return None

    @staticmethod
    def _betfair_uncovered_sport(sport: Any) -> bool:
        """True only for a known Pinnodds sport id that betfair-odds does not carry.

        An unknown or non-numeric sport is never treated as uncovered, so it
        keeps betfair-odds enforcement.
        """
        if isinstance(sport, bool):
            return False
        try:
            sport_id = int(sport)
        except (TypeError, ValueError):
            return False
        return not covers_sport(sport_id)

    @classmethod
    def _betfair_enforced(cls, sport: Any) -> bool:
        """Whether betfair-odds must confirm an entry in this sport.

        Enforce mode applies only to sports betfair-odds carries. For the rest
        (rugby, volleyball) there is nothing to confirm against; their checks
        are still recorded but never block, and Pinnodds SSE plus REST
        verification guard the entry instead.
        """
        return (Config.BETFAIR_ODDS_VERIFICATION_MODE == "enforce"
                and not cls._betfair_uncovered_sport(sport))

    @classmethod
    def _pinnodds_refresh_allowed(cls, sport: Any) -> bool:
        """Stale-signal REST refresh: always without betfair-odds, and with it
        only for sports it does not carry (Pinnodds REST supplies their structure)."""
        return not Config.BETFAIR_ODDS_API_KEY or cls._betfair_uncovered_sport(sport)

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
        """Moneyline outcome count: betfair-odds first, then the sport's live Pinnodds board."""
        count = self._betfair_outcome_count(pinnacle_event)
        if count is not None:
            return count
        board = getattr(self, "pinnodds_structure_boards", {}).get(pinnacle_event.get("sport_id"))
        event_id = pinnacle_event.get("event_id", pinnacle_event.get("id"))
        if board is None or event_id is None:
            return None
        return board.outcome_count(event_id)

    def _betfair_outcome_count(self, pinnacle_event: Dict[str, Any]) -> Optional[int]:
        """Read winner-market structure from the complete Betfair WS cache."""
        verifier = self.betfair_odds_verifier
        if verifier is None:
            return None
        match, _ = verifier.match_event(pinnacle_event)
        if match is None:
            return None
        feed, event_id, _ = match
        if self.betfair_odds_feed.feed_age_seconds(feed) is None or self.betfair_odds_feed.is_stale(feed):
            return None
        event = self.betfair_odds_feed.events(feed).get(event_id, {})
        counts = [count for count in (2, 3) if verifier._comparable_market(event, count) is not None]
        return counts[0] if len(counts) == 1 else None

    async def _on_betfair_suspension(self, feed: str, event_id: str, market_id: str):
        """Retry a blocked fresh drop when Betfair is the second feed to arrive."""
        if not self.running or Config.BETFAIR_ODDS_VERIFICATION_MODE != "enforce":
            return
        pending = self._pending_betfair_alerts
        for pinnacle_id in list(pending):
            event = self.pinnodds_feed.get_latest_pipeline_event(
                pinnacle_id, max_age_seconds=Config.BETFAIR_ODDS_SUSPENSION_WINDOW_SECONDS)
            if not event:
                pending.pop(pinnacle_id, None)
                continue
            match, _ = self.betfair_odds_verifier.match_event(event)
            comparable = self.betfair_odds_verifier._comparable_market(
                self.betfair_odds_feed.events(feed).get(event_id, {}),
                int(event.get("outcome_count") or 2))
            if (match is not None and match[:2] == (feed, event_id)
                    and comparable is not None and comparable[0] == market_id):
                pending.pop(pinnacle_id, None)
                await self.handle_odds_update(event)

    async def _record_rest_verification(self, ticker, context, verified, reason):
        recorder = self.event_recorder
        if recorder is not None:
            payload = {'ticker': ticker, 'sport': context.get('sport', 'Unknown'),
                       'operating_mode': Config.OPERATING_MODE, 'mode': 'enforce', 'stage': 'queued_entry',
                       'verified': verified, 'reason': reason, 'source_updated_at': None}
            await recorder.capture('pinnodds_rest_verification', source='pinnodds', payload=payload, normalized=payload)

    async def _betfair_odds_check(
        self, pinnacle_event: Dict[str, Any] | None, *, ticker: str,
        fair_prob: float, ask: int, stage: str, size: int | None = None,
    ):
        """Verify a YES entry against betfair-odds' price and record the result.

        Reads only the local betfair-odds cache, so it adds no network wait.
        Returns None when verification is off.
        """
        verifier = self.betfair_odds_verifier
        if verifier is None or not pinnacle_event:
            if Config.BETFAIR_ODDS_VERIFICATION_MODE == "enforce":
                return VerificationResult(False, "betfair_odds_unavailable")
            return None
        result = verifier.verify(
            pinnacle_event, role=self._ticker_pinnacle_role.get(ticker),
            pinnacle_prob=fair_prob, ask_cents=ask,
            bid_cents=self.orderbook_manager.get_best_bid(ticker, "yes"),
            size=size, ticker=ticker, fee_calculator=self.fee_calculator,
            **({'price_only': True} if stage == 'exit' else {}),
        )
        if stage == "decision" and Config.BETFAIR_ODDS_VERIFICATION_MODE == "enforce":
            pending = self._pending_betfair_alerts
            event_id = str(pinnacle_event.get("id") or pinnacle_event.get("event_id"))
            if result.verified:
                pending.pop(event_id, None)
            elif (result.reason in {"stale_quote", "suspended", "suspension_unpaired",
                                     "betfair_odds_disagrees", "thin_book", "wide_book", "incomplete_book"}
                  and str((pinnacle_event.get("pinnodds_drop") or {}).get("outcome", "")).lower()
                  == self._ticker_pinnacle_role.get(ticker)):
                pending[event_id] = True
                if len(pending) > 1024:
                    pending.pop(next(iter(pending)))
        recorder = self.event_recorder
        if recorder is not None:
            payload = {"stage": stage, "ticker": ticker,
                       "operating_mode": Config.OPERATING_MODE,
                       "sport": PINNODDS_SPORTSMELD_SPORTS.get(pinnacle_event.get('sport_id'), 'Unknown'),
                       "mode": Config.BETFAIR_ODDS_VERIFICATION_MODE,
                       "verified": result.verified, **result.as_dict()}
            await recorder.capture("betfair_odds_verification", source="betfair_odds",
                                   payload=payload, normalized=payload)
        return result

    async def _revalidate_selective_opportunity(self, opportunity) -> Optional[Dict[str, Any]]:
        """
        Re-check fresh orderbook, edge, liquidity, and size before executing.

        Queued opportunities can age briefly while ranked; this mirrors the hot-path
        entry guards using current Kalshi and Pinnacle prices instead of queue-time
        snapshots.
        """
        if opportunity.side != "yes":
            return None

        from src.utils.liquidity_filter import check_market_liquidity_and_fees

        ticker = opportunity.ticker
        side = opportunity.side
        pinnacle_price = await self._resolve_fresh_pinnacle_price(opportunity, side)
        if pinnacle_price is None or pinnacle_price <= 0:
            return None

        market_metadata = self.market_index.get_market_metadata(ticker)
        if not market_metadata:
            return None

        orderbook = self.orderbook_manager.get_orderbook_snapshot(ticker)
        if not orderbook:
            return None

        bid, ask = self.orderbook_manager.get_best_bid_ask(ticker, side)
        if ask is None:
            return None

        original_price = opportunity.price
        if ask > original_price:
            return None
        ask = original_price
        kalshi_prob = ask / 100.0
        edge_raw, exit_price, edge = self._fee_adjusted_exit_edge(
            pinnacle_price, ask, bid, side, ticker=ticker,
        )
        if edge is None or edge < Config.MIN_EDGE_THRESHOLD:
            return None

        size = await self.position_manager.calculate_position_size(
            ticker=ticker,
            edge=edge,
            price=ask,
        )
        size = min(size, opportunity.size)
        size, _sizing = self._cap_size_to_liquidity(ticker, side, ask, size)
        if size <= 0:
            return None

        edge = self._edge_at_size(edge_raw, ask, size, side, exit_price, ticker=ticker)
        if edge < Config.MIN_EDGE_THRESHOLD:
            return None

        if not self._validate_entry_orderbook(
            ticker=ticker,
            side=side,
            price=ask,
            size=size,
        ):
            self._orderbook_staleness_rejection_count += 1
            return None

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
            return None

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
                continue

            validated = await self._revalidate_selective_opportunity(opportunity)
            if not validated:
                logger.info(
                    f"{opportunity.ticker} {opportunity.side.upper()}: Skipped - "
                    "Failed fresh orderbook/edge/liquidity check at flush"
                )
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
            if order_id:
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
        }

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

    async def _operator_exit_position(self, data):
        required = {'id', 'ticker', 'side', 'mode', 'instance', 'position_token'}
        if not isinstance(data, dict) or set(data) != required or any(not isinstance(v, str) for v in data.values()):
            raise RuntimeError('Invalid position exit request')
        try:
            if str(uuid.UUID(data['id'])) != data['id']:
                raise ValueError()
        except ValueError:
            raise RuntimeError('Invalid exit request ID') from None
        instance = os.getenv('LATENCYSCALP_PROCESS_INSTANCE') or self.strategy_run_id
        if data['mode'] != Config.OPERATING_MODE or data['instance'] != instance:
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

    async def _held_polymarket_tickers(self) -> set:
        """PM- tickers with a position or pending order in the ledger."""
        positions = await self.position_manager.get_all_positions()
        pending_orders = await self.position_manager.get_pending_orders()
        return {row.get('ticker') for row in [*positions, *pending_orders]
                if is_polymarket_ticker(row.get('ticker'))}

    async def _restore_polymarket_markets(self):
        """Re-index Polymarket outcomes held across a restart, before exits resume.

        Polymarket outcomes are otherwise indexed only when an alert matches
        their game, so restored positions would have no metadata, book or
        Pinnacle link until the next alert for that game.
        """
        if not self.polymarket:
            return
        positions = await self.position_manager.get_all_positions()
        pending_orders = await self.position_manager.get_pending_orders()
        held: Dict[str, Dict[str, Any]] = {}
        for row in [*positions, *pending_orders]:
            ticker = row.get('ticker')
            if is_polymarket_ticker(ticker) and not held.get(ticker):
                held[ticker] = dict(row.get('risk_context') or row.get('execution_context') or {})
        if not held:
            return
        try:
            await self.polymarket.restore(held)
        except Exception:
            # Exits still go out: Polymarket sells do not require indexed metadata.
            logger.exception("Could not re-index held Polymarket outcomes")
        for ticker, context in held.items():
            if context.get('pinnacle_event_id'):
                self._ticker_pinnacle_event.setdefault(ticker, str(context['pinnacle_event_id']))
            if context.get('pinnacle_role'):
                self._ticker_pinnacle_role.setdefault(ticker, context['pinnacle_role'])
        logger.info("Restored %d held Polymarket outcome(s)", len(held))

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
        """Current Pinnodds, SportsMeld, Kalshi and Polymarket failures with their documented causes."""
        errors = []
        for log in (getattr(self.pinnodds_feed, "errors", None),
                    getattr(getattr(self.mapping_pipeline, "sportsmeld_client", None),
                            "errors", None),
                    getattr(self.kalshi_client, "errors", None),
                    getattr(getattr(self.polymarket, "trading", None), "errors", None)):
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
        venue_book_evidence = book_evidence(self.orderbook_manager, Config.ORDERBOOK_STALENESS_SECONDS, now)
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
        kalshi_stream = getattr(self.kalshi_client, "stream_ws", None)
        kalshi_connected = bool(
            getattr(self.kalshi_client, "connected", False)
            and getattr(kalshi_stream, "websocket", None)
        )
        pinnodds_connected = bool(getattr(self.pinnodds_feed, "connected", False))
        pending_resync = getattr(self.orderbook_manager, "pending_resync", {})
        books_synchronized = bool(getattr(self.orderbook_manager, "snapshot_received", {})) and not any(
            pending_resync.values()
        )
        managed = set(self.exit_monitor.position_targets) | set(self.exit_monitor.pending_exit_orders)
        unmanaged = [
            f"{row.get('ticker')}:{row.get('side')}" for row in positions
            if f"{row.get('ticker')}:{row.get('side')}" not in managed
            and row.get("ticker") not in managed
        ]
        daily_pnl = float(getattr(self.position_manager, "daily_pnl", 0.0) or 0.0)
        daily_loss_utilization = max(0.0, -daily_pnl / abs(Config.EFFECTIVE_MAX_DAILY_LOSS))
        pipeline_p95 = self._nearest_percentile(self._pipeline_latencies, 0.95)
        pipeline_p99 = self._nearest_percentile(self._pipeline_latencies, 0.99)
        ack_p95 = self._nearest_percentile(self.executor.order_ack_latencies_ms, 0.95)
        ack_p99 = self._nearest_percentile(self.executor.order_ack_latencies_ms, 0.99)
        disk_free = shutil.disk_usage(Path(Config.LOG_FILE).resolve().anchor or ".").free
        auth_error_count = int(getattr(self.kalshi_client, "auth_error_count", 0))
        recent_rejections = sum(
            1 for timestamp in getattr(self.executor, "order_rejection_times", ())
            if now - timestamp <= 60
        )
        gap_count = int(getattr(self.orderbook_manager, "sequence_gap_count", 0))
        # Time Kalshi messages wait between arriving and being handled.
        dispatch_stats = getattr(getattr(self.kalshi_client, "stream_ws", None), "dispatch_stats", None)
        dispatch = dispatch_stats.snapshot() if dispatch_stats is not None else {}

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
            >= Config.MAX_UNRESOLVED_EXPOSURE * Config.DEPLOYMENT_ALLOCATION_MULTIPLIER * 0.8,
            "unresolved_exposure_utilization",
            portfolio_risk.get("unresolved_exposure"),
        )
        alert(
            portfolio_risk.get("settlement_exposure", 0)
            >= Config.MAX_SETTLEMENT_EXPOSURE * Config.DEPLOYMENT_ALLOCATION_MULTIPLIER * 0.8,
            "settlement_exposure_utilization",
            portfolio_risk.get("settlement_exposure"),
        )
        alert(disk_free < Config.MIN_DISK_FREE_BYTES, "disk_space_exhaustion", disk_free)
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
            "latency_scalp_disk_free_bytes": disk_free,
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
        exposure_source = (self.paper_exchange if self.paper_exchange is not None else
                           self.polymarket.trading if self.polymarket else None)
        exposure_reader = getattr(exposure_source, 'pending_matched_exposure', None)
        pending_matches = exposure_reader() if callable(exposure_reader) else []
        return {
            "strategy_run_id": self.strategy_run_id,
            "process_instance": os.getenv('LATENCYSCALP_PROCESS_INSTANCE') or self.strategy_run_id,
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
            "position_marks": self._monitoring_marks(positions),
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
            "trading_venues": Config.TRADING_VENUES,
            "pending_matched_exposure": pending_matches if isinstance(pending_matches, list) else [],
            "provider_errors": self._provider_errors(),
            "polymarket_feed_connected": getattr(getattr(getattr(self, 'polymarket', None), 'stream', None), 'connected', None),
            "feeds": {"kalshi_connected": kalshi_connected, "pinnodds_connected": pinnodds_connected, "pinnodds_age_seconds": None if feed_age == float("inf") else feed_age, "pinnodds_health": pinnodds_health_status, "pinnodds_volleyball_board": (self.pinnodds_sport_board.status() if self.pinnodds_sport_board else None), "books_synchronized": books_synchronized},
            "reconciliation": reconciliation,
            "book_evidence": venue_book_evidence,
            "betfair_odds": self._betfair_odds_status(),
            "alerts": alerts,
            "metric_values": metric_values,
        }

    def _betfair_odds_status(self) -> Dict[str, Any]:
        verifier = self.betfair_odds_verifier
        if verifier is None:
            return {"mode": "off"}
        return {"mode": Config.BETFAIR_ODDS_VERIFICATION_MODE,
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
            if Config.KALSHI_TRADING_ENABLED:
                await self.load_kalshi_markets()
            
            # Subscribe to order and fill updates
            await self.kalshi_client.subscribe_orders()
            await self.kalshi_client.subscribe_fills()
            # Polymarket must be connected before startup reconciliation reads it.
            if self.polymarket:
                await self.polymarket.start()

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
            await self.exchange_lifecycle.activate(self.executor.last_reconciliation)

            # Re-register positions restored from Kalshi so restart exposure is
            # actively managed before the monitor loop begins.
            if Config.INSTANCE_ROLE != "standby":
                await self._restore_polymarket_markets()
                await self._restore_exit_monitor_state()
                if self.settlement_monitor:
                    self.settlement_monitor.start()
            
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
            
            if self.betfair_odds_feed:
                await self.betfair_odds_feed.start()
            if self.polymarket_observer:
                await self.polymarket_observer.start()
            if self.sportsmeld_resolver:
                await self.sportsmeld_resolver.start()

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
        if getattr(self, "market_warmup", None):
            await self.market_warmup.stop()
        reevaluations = list(self._reevaluation_tasks)
        for task in reevaluations:
            task.cancel()
        await asyncio.gather(*reevaluations, return_exceptions=True)
        if self.sportsmeld_resolver:
            # Before the pipeline closes the SportsMeld client it shares.
            await self.sportsmeld_resolver.stop()

        if self.opportunity_execution_task and self.opportunity_execution_task is not asyncio.current_task():
            self.opportunity_execution_task.cancel()
            try:
                await self.opportunity_execution_task
            except asyncio.CancelledError:
                pass
        
        await self.pinnodds_feed.close()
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

        # Close clients
        await self.kalshi_client.close()
        await self.pinnodds_feed.close()
        if self.pinnodds_health:
            await self.pinnodds_health.stop()
        for board in getattr(self, "pinnodds_boards", ()):
            await board.stop()
        if self.betfair_odds_feed:
            await self.betfair_odds_feed.close()
        if self.polymarket_observer:
            await self.polymarket_observer.stop()
        if self.settlement_monitor:
            await self.settlement_monitor.stop()
        if self.polymarket:
            await self.polymarket.stop()
            # Its matcher shares the pipeline's SportsMeld client, which the
            # pipeline closes only if it ever started (not when Polymarket-only).
            await self.mapping_pipeline.sportsmeld_client.close()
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
        await self.ledger.close()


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
