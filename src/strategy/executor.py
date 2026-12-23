"""Trade execution logic using official Kalshi async SDK with batch operations."""

import asyncio
import uuid
import time
import logging
from datetime import datetime, timezone, timedelta
from decimal import Decimal
from typing import Any, Callable, Dict, List, Optional, Tuple
from ..kalshi.async_client import KalshiAsyncClient
from .position_manager import PositionManager
from ..utils.logger import get_logger
from ..utils.metrics_tracker import MetricsTracker
from .hard_risk import HardRiskController, HardRiskLimits
from .execution_quality import ExecutionQualityConfig, ExecutionQualityEngine
from .executor_fills import FillProcessingMixin
from .executor_payloads import ExchangePayloadMixin
from .executor_reconciliation import ReconciliationMixin

logger = get_logger(__name__)


def entry_game(ticker: str) -> str:
    """The Kalshi event (game) a market belongs to: the ticker without its
    outcome, so both teams' contracts in one match share it."""
    series, _, rest = str(ticker).partition('-')
    event, dash, _outcome = rest.rpartition('-')
    return f"{series}-{event}" if dash and event else str(ticker)


class _WakeableOrderQueue(asyncio.Queue):
    """Wake the dispatcher even when callers enqueue directly."""

    def __init__(self, wake, **kwargs):
        super().__init__(**kwargs)
        self.wake = wake

    def put_nowait(self, item):
        super().put_nowait(item)
        self.wake.set()

    def pending_markets(self):
        """Snapshot queued markets without yielding to another producer."""
        return {request.get('ticker', '') for request in self._queue}


class _TaskReentrantLock:
    """asyncio lock that the owning task may re-acquire without deadlocking.

    Runtime-state writes must serialize with fill application, but some writes
    (terminal-order cleanup) already run inside the fill transaction.
    """

    def __init__(self):
        self._lock = asyncio.Lock()
        self._owner: Optional[asyncio.Task] = None
        self._depth = 0

    def locked(self) -> bool:
        return self._lock.locked()

    async def __aenter__(self):
        task = asyncio.current_task()
        if self._owner is task and task is not None:
            self._depth += 1
            return self
        await self._lock.acquire()
        self._owner = task
        self._depth = 1
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self._depth -= 1
        if self._depth == 0:
            self._owner = None
            self._lock.release()
        return False


# Lifecycle block reasons for markets that finished trading for good.
FINISHED_MARKET_REASONS = frozenset(
    f"market_{event}" for event in ("closed", "determined", "settled", "finalized")
)


class TradeExecutor(FillProcessingMixin, ReconciliationMixin, ExchangePayloadMixin):
    """
    Execute trades on Kalshi using official async SDK with batch operations.
    
    Uses asyncio.Queue as a buffer to prevent WebSocket blocking:
    - WebSocket handler puts orders in queue (non-blocking)
    - Background worker processes queue and makes HTTP calls
    - Ensures WebSocket never waits for HTTP latency
    
    Duplicate Prevention:
    - Uses UUID4 client_order_ids to prevent duplicate fills
    - Tracks pending orders with timestamps
    - Automatic cleanup after 60s timeout
    - Retries use same client_order_id (idempotent)
    """
    
    # Timeout for pending client_order_ids (60 seconds)
    PENDING_ORDER_TIMEOUT_SECONDS = 60
    ORDER_FILL_TIMEOUT_SECONDS = 60
    # One entry per game: after a buy fills, no further buy on either side of
    # the same game for this long, and none while a position or buy in it is
    # open. A buy that ends with nothing filled leaves the game free.
    # Repeated Pinnacle alerts on one move otherwise stacked several entries
    # (one CS2 game took four buys in 21 seconds). Fixed, not a setting.
    ENTRY_COOLDOWN_SECONDS = 120.0
    LATENCY_TIME_IN_FORCE = "immediate_or_cancel"
    TERMINAL_ORDER_STATUSES = frozenset({"canceled", "cancelled", "rejected", "expired", "executed", "filled"})
    
    def __init__(
        self,
        kalshi_client: KalshiAsyncClient,
        position_manager: PositionManager,
        ledger,
        submissions_enabled: bool = False,
        use_batch: bool = False,
        metrics_file: str = "logs/metrics.json",
        max_queue_size: int = 1000,
        max_concurrent_orders: Optional[int] = None,
        read_only: bool = False,
        paper_trading: bool = False,
        submission_guard=None,
        event_recorder=None,
        execution_quality: Optional[ExecutionQualityEngine] = None,
        entry_validator=None,
        entry_submission_concurrency: int = 2,
    ):
        """
        Initialize trade executor.
        
        Args:
            kalshi_client: Kalshi async client
            position_manager: Position manager
            ledger: Required transactional ledger
            submissions_enabled: Whether orders may be sent to Kalshi
            use_batch: If True, queue orders for batch execution
            metrics_file: Path to metrics tracking file
            max_queue_size: Maximum order queue size (prevents memory overflow)
            max_concurrent_orders: Maximum outstanding buy orders before fills
            execution_quality: Optional execution-quality engine override
        """
        self.kalshi_client = kalshi_client
        self.position_manager = position_manager
        self.submissions_enabled = submissions_enabled
        # Paper mode retains its synthetic bankroll; live requires local
        # collateral on the actual matching engine before admission.
        self.position_manager.enforce_shard_cash = submissions_enabled
        self.use_batch = use_batch
        self.read_only = read_only
        # Shadow mode with a paper exchange as the client: orders take the
        # live submission path and fill against simulated matching.
        self.paper_trading = paper_trading and not submissions_enabled
        self.submission_guard = submission_guard
        self.event_recorder = event_recorder
        self.entry_validator = entry_validator
        self.entry_max_age_seconds = float(self._config_value("OPPORTUNITY_TTL_SECONDS", 5.0))
        self.kalshi_client.order_submission_validator = self._validate_entry_submission
        self.kalshi_client.order_submission_deadline = self._entry_submission_deadline
        self._replay_context: Optional[Tuple[str, int]] = None
        self._replay_order_counter = 0
        self.deterministic_orders: List[Dict[str, Any]] = []
        self.max_concurrent_orders = (
            max_concurrent_orders
            if max_concurrent_orders is not None
            else self._config_value("MAX_CONCURRENT_ORDERS", 10)
        )
        self.ledger = ledger
        
        # Metrics tracking
        self.metrics_tracker = MetricsTracker(metrics_file=metrics_file)
        
        # Order queue buffer (prevents WebSocket blocking). Exits have their
        # own queue and worker so a stop-loss never waits behind entry
        # validation (which can include a REST verification) or entry HTTP.
        if entry_submission_concurrency not in (1, 2):
            raise ValueError('entry_submission_concurrency must be 1 or 2')
        # Batch submission has its own scheduling; keep that path serial.
        self.entry_submission_concurrency = 1 if use_batch else entry_submission_concurrency
        self._entry_work_available = asyncio.Event()
        self._entry_submissions: Dict[str, asyncio.Task] = {}
        self.entry_capacity_callback = None
        self.order_queue = _WakeableOrderQueue(self._entry_work_available, maxsize=max_queue_size)
        self.exit_queue = asyncio.Queue(maxsize=max_queue_size)
        self.order_worker_task = None
        self.exit_worker_task = None
        self.cleanup_task = None
        self.reconciliation_task = None
        self.quality_monitor_task = None
        self.retention_task = None
        
        # Batch processing
        self.batch_flush_interval = 1.0  # Flush every second
        self.batch_task = None
        self.running = False
        self._entries_blocked = False
        self._operator_paused = False
        self._entry_block_reason: Optional[str] = None
        # Markets closed, settled, or paused by Kalshi: no new entries there.
        self._blocked_markets: Dict[str, str] = {}
        # Game -> monotonic time of its last buy fill; games being admitted.
        self._game_entry_times: Dict[str, float] = {}
        self._games_in_admission: set = set()
        # Whether the strategy follows a market (set by the engine from its
        # Kalshi market index). None counts every blocked market.
        self.followed_market: Optional[Callable[[str], bool]] = None
        self._order_group_triggered = False
        self._stopped = False
        self._active_batch_flush = None
        self._background_tasks = set()
        # Serializes fill side effects, reservation cleanup and state writes.
        self._fill_transaction_lock = _TaskReentrantLock()
        
        # Track client_order_ids to prevent duplicates
        # Format: {client_order_id: (timestamp, retry_count)}
        self.pending_client_order_ids: Dict[str, Tuple[float, int]] = {}
        
        # Lock for thread-safe access to pending_client_order_ids
        self.pending_lock = asyncio.Lock()
        
        # Track order metadata so live fills can update positions.
        # Positions are never created from order placement responses.
        self.trade_metadata: Dict[str, Dict[str, Any]] = {}
        self.order_metadata_by_order_id: Dict[str, Dict[str, Any]] = {}
        self.unmatched_fills_by_order_id: Dict[str, List[Dict[str, Any]]] = {}
        self.unmatched_fill_ids = set()
        self.processed_fill_ids = set()
        # Per-fill checkpoints make WebSocket replays resume after the last
        # completed side effect instead of either duplicating it or discarding
        # the fill after a later effect fails.
        self._fill_effect_states: Dict[str, Dict[str, Any]] = {}
        self.fill_mismatch_count = 0
        self.fill_mismatch_callbacks = []
        self._trade_metadata_max_size = 10000  # Prevent unbounded growth
        self.account_balance: Optional[Dict[str, Any]] = None
        self.last_reconciliation: Dict[str, Any] = {}
        self.reconciliation_alert_callbacks = []
        self._latest_user_event_ts = 0.0
        self._reconciliation_failures = 0
        self.order_rejection_count = 0
        self.persistence_failure_count = 0
        # Wired in by the bot after construction; None until then.
        self.latency_tracker = None
        self.fee_lookup = None
        self.settlement_probe = None
        self._execution_quality_suspension_reason = None
        # Fill work committed to the ledger whose follow-up steps are pending.
        self._committed_fill_work: Dict[str, Dict[str, Any]] = {}
        from collections import deque
        self.order_ack_latencies_ms = deque(maxlen=1000)
        self.order_rejection_times = deque(maxlen=1000)
        # When orders were sent, for the dashboard's per-minute order rate.
        self.order_submission_times = deque(maxlen=1000)
        self.hard_risk = HardRiskController(HardRiskLimits(
            max_open_order_notional=Decimal(str(self._config_value("MAX_OPEN_ORDER_NOTIONAL", 500))),
            max_open_order_count=int(self._config_value("MAX_OPEN_ORDER_COUNT", 10)),
            max_contracts_per_minute=int(self._config_value("MAX_CONTRACTS_PER_MINUTE", 250)),
            max_turnover=Decimal(str(self._config_value("MAX_TURNOVER_DOLLARS", 5000))),
            turnover_window_seconds=float(self._config_value("TURNOVER_WINDOW_SECONDS", 86400)),
        ))
        self.reconciliation_interval_seconds = float(self._config_value(
            "RECONCILIATION_INTERVAL_SECONDS", 5.0
        ))
        self.reconciliation_lag_timeout_seconds = float(self._config_value(
            "RECONCILIATION_LAG_TIMEOUT_SECONDS", 5.0
        ))
        self.reconciliation_lag_poll_seconds = float(self._config_value(
            "RECONCILIATION_LAG_POLL_SECONDS", 0.25
        ))
        self.reconciliation_max_failures = int(self._config_value(
            "RECONCILIATION_MAX_FAILURES", 3
        ))
        self.reconciliation_fill_limit = int(self._config_value(
            "RECONCILIATION_FILL_LIMIT", 1000
        ))
        self.order_fill_timeout_seconds = self._config_value(
            "ORDER_FILL_TIMEOUT_SECONDS",
            self.ORDER_FILL_TIMEOUT_SECONDS
        )
        self.execution_quality = execution_quality or ExecutionQualityEngine(
            ExecutionQualityConfig(
                enabled=bool(self._config_value("EXECUTION_QUALITY_ENABLED", True)),
                window_size=int(self._config_value("EXECUTION_QUALITY_WINDOW_SIZE", 500)),
                minimum_fills=int(self._config_value("EXECUTION_QUALITY_MIN_FILLS", 20)),
                max_ack_p95_ms=float(self._config_value("EXECUTION_QUALITY_MAX_ACK_P95_MS", 1000.0)),
                max_cancel_p95_ms=float(self._config_value("EXECUTION_QUALITY_MAX_CANCEL_P95_MS", 1500.0)),
                max_mean_slippage_cents=float(self._config_value("EXECUTION_QUALITY_MAX_MEAN_SLIPPAGE_CENTS", 1.0)),
                max_adverse_selection_rate=float(self._config_value("EXECUTION_QUALITY_MAX_ADVERSE_SELECTION_RATE", 0.60)),
                max_mean_fee_error_dollars=float(self._config_value("EXECUTION_QUALITY_MAX_MEAN_FEE_ERROR_DOLLARS", 0.01)),
                minimum_queue_samples=int(self._config_value("EXECUTION_QUALITY_MIN_QUEUE_SAMPLES", 20)),
                min_fill_probability=float(self._config_value("EXECUTION_QUALITY_MIN_FILL_PROBABILITY", 0.20)),
                queue_poll_interval_seconds=float(self._config_value("EXECUTION_QUALITY_QUEUE_POLL_INTERVAL_SECONDS", 1.0)),
            ),
            mark_provider=self._execution_mark_price,
            suspend_callback=self._suspend_for_execution_quality,
        )

        # Fill and order WebSocket updates are the source of truth for position
        # changes. The callbacks schedule async work so the WebSocket reader stays
        # lightweight.
        if hasattr(self.kalshi_client, "on_fill"):
            self.kalshi_client.on_fill(self._schedule_fill_update)
        if hasattr(self.kalshi_client, "on_order_update"):
            self.kalshi_client.on_order_update(self._handle_order_update)

    def on_fill_mismatch(self, callback):
        """Register callback for canonical fill/order direction mismatches."""
        self.fill_mismatch_callbacks.append(callback)

    def on_reconciliation_alert(self, callback):
        """Register an operator-facing callback for unsafe divergence."""
        self.reconciliation_alert_callbacks.append(callback)

    def _record_order_rejection(self) -> None:
        self.order_rejection_count = self.order_rejection_count + 1
        rejection_times = self.order_rejection_times
        if rejection_times is not None:
            rejection_times.append(time.time())

    def _notify_fill_mismatch(self, payload: Dict[str, Any], metadata: Dict[str, Any]):
        """Notify kill switches/monitors that a fill did not match order intent."""
        self.fill_mismatch_count += 1
        for callback in self.fill_mismatch_callbacks:
            try:
                callback({
                    'payload': payload,
                    'metadata': metadata,
                    'count': self.fill_mismatch_count,
                })
            except Exception as e:
                logger.error(f"Error in fill mismatch callback: {e}", exc_info=True)

    @staticmethod
    def _config_value(name: str, default: Any) -> Any:
        """Read optional runtime config without making tests import config."""
        try:
            from config import Config
            return getattr(Config, name, default)
        except Exception:
            return default

    def _execution_mark_price(self, ticker: str, side: str) -> Optional[float]:
        """Return a local midpoint mark without adding a REST round trip."""
        manager = getattr(self.kalshi_client, "orderbook_manager", None)
        if manager is None or not hasattr(manager, "get_best_bid_ask"):
            return None
        bid, ask = manager.get_best_bid_ask(ticker, side)
        if bid is not None and ask is not None:
            return (float(bid) + float(ask)) / 2.0
        if bid is not None:
            return float(bid)
        if ask is not None:
            return float(ask)
        return None

    def _quality_engine(self) -> ExecutionQualityEngine:
        """Provide a disabled engine for narrowly constructed test/recovery objects."""
        engine = self.execution_quality
        if engine is None:
            engine = ExecutionQualityEngine(ExecutionQualityConfig(enabled=False))
            self.execution_quality = engine
        return engine

    async def _suspend_for_execution_quality(self, reason: str) -> None:
        """Pause entries on degraded execution while preserving all exit paths."""
        self._operator_paused = True
        self._execution_quality_suspension_reason = reason
        await self._discard_queued_entries()

    async def _execution_quality_monitor_loop(self) -> None:
        """Sample Kalshi price-time queue positions for all tracked resting orders."""
        interval = self._quality_engine().config.queue_poll_interval_seconds
        while self.running:
            try:
                # Maker exits are optional and expire by design; their queue
                # outcomes must not read as degraded entry execution.
                active = [
                    metadata for metadata in self.trade_metadata.values()
                    if metadata.get("order_id") and not metadata.get("terminal_status")
                    and not metadata.get("post_only")
                ]
                if active:
                    tickers = sorted({str(row["ticker"]) for row in active})
                    response = await self.kalshi_client.get_queue_positions(
                        market_tickers=tickers
                    )
                    manager = getattr(self.kalshi_client, "orderbook_manager", None)
                    for row in response.get("queue_positions", []):
                        order_id = row.get("order_id") or row.get("id")
                        if not order_id:
                            continue
                        metadata = self.order_metadata_by_order_id.get(str(order_id))
                        if metadata is None:
                            continue
                        try:
                            position = float(row.get("queue_position_fp"))
                        except (TypeError, ValueError):
                            continue
                        depth = None
                        if manager is not None and hasattr(manager, "get_depth"):
                            depth = manager.get_depth(
                                metadata["ticker"], metadata["side"], metadata["price"]
                            )
                        self._quality_engine().record_queue_position(
                            str(order_id), position, depth
                        )
                await asyncio.sleep(interval)
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Execution-quality queue-position sampling failed")
                await asyncio.sleep(interval)
        
    async def start(self):
        """Start executor background tasks from inside a running event loop."""
        if self._entries_blocked:
            raise RuntimeError("Cannot restart an executor after emergency shutdown; reconcile a new instance")
        if self.running:
            logger.warning("Trade executor already running")
            return

        if self.read_only:
            self._entries_blocked = True
            self._entry_block_reason = "read_only_standby"
            if hasattr(self.kalshi_client, "block_new_entries"):
                self.kalshi_client.block_new_entries()
            positions_response = await self.kalshi_client.get_positions()
            orders_response = await self.kalshi_client.get_orders(status="resting")
            normalized_positions = self._normalize_exchange_positions(positions_response)
            position_sides = {row["ticker"]: row["side"] for row in normalized_positions}
            normalized_orders = self._normalize_resting_orders(orders_response, position_sides)
            await self.position_manager.replace_positions(normalized_positions)
            await self.position_manager.replace_pending_orders(normalized_orders)
            self.last_reconciliation = {
                "timestamp": datetime.now(timezone.utc), "status": "standby_read_only",
                "positions": len(normalized_positions), "open_orders": len(normalized_orders),
            }
            self.running = True
            self.reconciliation_task = asyncio.create_task(
                self._standby_monitor_loop()
            )
            logger.info("Read-only standby initialized; order submission is disabled")
            return

        await self.ledger.initialize()
        restored = await self.ledger.load_runtime_state()
        if self._config_value('OPERATING_MODE', 'shadow') == 'live' and hasattr(self.ledger, 'recent_live_execution_exits'):
            quality = self._quality_engine()
            rows = await self.ledger.recent_live_execution_exits(
                datetime.now(timezone.utc) - timedelta(hours=24), limit=quality.config.window_size)
            for row in rows:
                quality.execution_history.append(dict(row))
        activity_since = datetime.now(timezone.utc) - timedelta(
            seconds=max(60.0, self.hard_risk.limits.turnover_window_seconds)
        )
        if hasattr(self.ledger, "recent_fill_activity"):
            self.hard_risk.restore(await self.ledger.recent_fill_activity(activity_since))
        await self.position_manager.restore_durable_state(restored)
        self.processed_fill_ids = set(restored.get('processed_fill_ids', set()))
        self.pending_client_order_ids.clear()
        self.trade_metadata.clear()
        self.order_metadata_by_order_id.clear()
        self.unmatched_fills_by_order_id.clear()
        self.unmatched_fill_ids.clear()
        self._fill_effect_states.clear()
        for order in restored.get('orders', []):
            client_order_id = order.get('client_order_id')
            if not client_order_id or order.get('discarded'):
                continue
            self._store_order_metadata(client_order_id, order)
            if order.get('order_id'):
                self.order_metadata_by_order_id[str(order['order_id'])] = self.trade_metadata[client_order_id]
        now = time.time()
        for reservation in restored.get('reservations', []):
            client_order_id = reservation.get('client_order_id')
            if client_order_id:
                self.pending_client_order_ids[client_order_id] = (now, 0)

        await self.reconcile_state()
        if self.submissions_enabled and getattr(self.kalshi_client, "order_group_id", None):
            group_state = await self.kalshi_client.get_order_group()
            configured_limit = Decimal(str(self._config_value(
                "KALSHI_ORDER_GROUP_CONTRACT_LIMIT", 100
            )))
            actual_limit = Decimal(str(group_state.get("contracts_limit_fp") or 0))
            if not group_state.get("is_auto_cancel_enabled"):
                self._order_group_triggered = True
                self.block_new_entries("order_group_triggered")
                raise RuntimeError("Kalshi order group is triggered; entries remain halted")
            if actual_limit != configured_limit:
                self.block_new_entries("order_group_limit_mismatch")
                raise RuntimeError(
                    f"Kalshi order-group limit is {actual_limit}, expected {configured_limit}"
                )
        await self._drain_ledger_outbox()

        self.running = True
        self.order_worker_task = asyncio.create_task(self._order_worker_loop())
        if self.exit_queue is not None:
            self.exit_worker_task = asyncio.create_task(self._order_worker_loop(self.exit_queue))
        self.cleanup_task = asyncio.create_task(self._cleanup_expired_orders_loop())
        self.retention_task = self._start_ledger_retention()

        if self.submissions_enabled:
            self.reconciliation_task = asyncio.create_task(
                self._continuous_reconciliation_loop()
            )
            if hasattr(self.kalshi_client, "get_queue_positions"):
                self.quality_monitor_task = asyncio.create_task(
                    self._execution_quality_monitor_loop()
                )

        if self.use_batch:
            self.batch_task = asyncio.create_task(self._batch_flush_loop())

        logger.info("Trade executor started")

    def _entry_cooldown_reason(self, game: str) -> Optional[str]:
        """Why a new buy in this game must wait, or None."""
        if game in self._games_in_admission:
            return 'entry_cooldown'
        last = self._game_entry_times.get(game)
        if last is not None and time.monotonic() - last < self.ENTRY_COOLDOWN_SECONDS:
            return 'entry_cooldown'
        manager = self.position_manager
        held = list(getattr(manager, 'positions', {}).values())
        pending = [order for order in getattr(manager, 'pending_orders', {}).values()
                   if order.get('action', 'buy') == 'buy']
        if any(entry_game(item.get('ticker', '')) == game and (item.get('size') or 0) > 0
               for item in held + pending):
            return 'game_position_open'
        return None

    async def execute_trade(self, ticker: str, side: str, action: str, *args: Any, **kwargs: Any) -> Optional[str]:
        """Admit an order; buys are held to one entry per game (ENTRY_COOLDOWN_SECONDS)."""
        if action != 'buy' or self.ENTRY_COOLDOWN_SECONDS <= 0:
            return await self._admit_trade(ticker, side, action, *args, **kwargs)
        game = entry_game(ticker)
        reason = self._entry_cooldown_reason(game)
        if reason:
            # A policy skip, not an exchange rejection: kept out of the
            # rejection rate the kill switch watches.
            context = kwargs.get('execution_context') or {}
            client_order_id = kwargs.get('client_order_id') or self._new_client_order_id()
            await self.ledger.record_decision(
                f'{client_order_id}:entry-cooldown', 'rejected', reason,
                self._admission_details(context, ticker=ticker, side=side, action=action, game=game,
                                        cooldown_seconds=self.ENTRY_COOLDOWN_SECONDS),
            )
            logger.info('Entry on %s refused: %s (game %s)', ticker, reason, game)
            return None
        # Reserved before the first await, so a concurrent buy in the same game waits.
        self._games_in_admission.add(game)
        try:
            # Once admitted, the order's own reservation blocks the game until
            # it fills (which starts the cooldown) or ends unfilled.
            return await self._admit_trade(ticker, side, action, *args, **kwargs)
        finally:
            self._games_in_admission.discard(game)

    def _note_entry_fill(self, ticker: str) -> None:
        """Start the game's entry cooldown: a buy in it has filled."""
        self.__dict__.setdefault('_game_entry_times', {})[entry_game(ticker)] = time.monotonic()

    async def _admit_trade(
        self,
        ticker: str,
        side: str,
        action: str,
        price: int,
        size: int,
        edge: float,
        pinnacle_price: float = 0.0,
        kalshi_price: float = 0.0,
        client_order_id: Optional[str] = None,
        exit_monitor = None,
        close_reason: Optional[str] = None,
        sizing_edge: Optional[float] = None,
        execution_context: Optional[Dict[str, Any]] = None,
        post_only: bool = False,
        expiration_ts: Optional[int] = None,
    ) -> Optional[str]:
        """
        Execute a trade with UUID4 client_order_id to prevent duplicate fills.
        
        CRITICAL: This method is NON-BLOCKING. It puts the order in a queue
        and returns immediately. The actual HTTP call happens in a background
        worker, ensuring the WebSocket handler is never blocked by HTTP latency.
        
        Duplicate Prevention:
        - Generates UUID4 client_order_id if not provided
        - Checks if client_order_id is already pending
        - Allows retries with same client_order_id (idempotent)
        - Auto-expires pending orders after 60s
        
        Args:
            ticker: Market ticker
            side: "yes" or "no"
            action: "buy" or "sell"
            price: Limit price in cents
            size: Number of contracts
            edge: Edge for this trade
            pinnacle_price: Pinnacle probability (for metrics and exit target)
            kalshi_price: Kalshi probability (for metrics)
            client_order_id: Optional client order ID (UUID4 generated if not provided)
            exit_monitor: Optional PositionExitMonitor for registering exits
            close_reason: Optional reason for exit orders
            sizing_edge: Fee-adjusted edge used for Kelly sizing. Required
                for buy orders.
            execution_context: Optional sport and event start-time metadata
            post_only: Maker exit: rest a post-only sell instead of taking
                liquidity immediately. Sells only.
            expiration_ts: Unix seconds at which Kalshi expires a post-only
                order; required with post_only.
            
        Returns:
            client_order_id if queued successfully, None if duplicate or queue full
        """
        # Generate UUID4 client_order_id if not provided. It also serves as the
        # stable strategy-decision ID for accepted and rejected attempts.
        if client_order_id is None:
            client_order_id = self._new_client_order_id()

        risk_context = dict(execution_context or {})
        if side != "yes":
            self._record_order_rejection()
            await self.ledger.record_decision(
                f'{client_order_id}:yes-only', 'rejected',
                'yes_only_entries' if action == 'buy' else 'yes_only_orders',
                self._admission_details(risk_context, ticker=ticker, side=side, action=action),
            )
            return None
        if action == "buy" and sizing_edge is None:
            raise ValueError("sizing_edge is required for buy orders")
        if post_only and (action != "sell" or expiration_ts is None):
            raise ValueError("post_only orders must be expiring sells")

        # Portfolio admission uses the same immutable context that is persisted
        # with the order and later copied onto fills/positions. The entry fee
        # is passed per contract so the fee budget sizes the order it actually
        # approves, not the requested size that other limits may reduce.
        resolver = getattr(self.kalshi_client, 'resolve_exchange_index', None)
        if resolver is not None:
            try:
                index = await resolver(ticker)
                self.position_manager.register_market_shard(ticker, index)
                risk_context['exchange_index'] = index
            except Exception as exc:
                await self.ledger.record_decision(
                    f'{client_order_id}:routing-rejected', 'rejected', 'unknown_exchange_shard',
                    self._admission_details(risk_context, ticker=ticker, error=str(exc)),
                )
                return None
        original_signal = risk_context.get('latency_signal') or {}
        if action == 'buy' and price > original_signal.get('approved_entry_price_cents', price):
            self._record_order_rejection()
            await self.ledger.record_decision(
                f'{client_order_id}:limit-rejected', 'rejected', 'original_entry_limit_exceeded',
                self._admission_details(risk_context, ticker=ticker, price=price, size=size,
                                        approved_price=original_signal.get('approved_entry_price_cents')),
            )
            return None
        if action == "buy" and size > 0:
            risk_context.setdefault(
                "estimated_fee_per_contract",
                self._calculate_estimated_fill_fee(price, size, False, ticker=ticker) / size,
            )

        if self.read_only:
            logger.info("Read-only standby observed order candidate %s; submission denied", client_order_id)
            return None

        if action == "buy" and self.submission_guard is not None:
            try:
                await self.submission_guard()
            except Exception as exc:
                self.block_new_entries("writer_lease_lost")
                logger.critical("Writer lease check failed; entries suspended: %s", exc)
                return None

        if self._stopped or (
            action == 'buy' and (self._entries_blocked or self._operator_paused)
        ):
            logger.warning("Order rejected during shutdown: %s %s", action, ticker)
            self._record_order_rejection()
            await self.ledger.record_decision(
                f"{client_order_id}:shutdown-rejected", "rejected", "shutdown_barrier",
                self._admission_details(risk_context, ticker=ticker, side=side, action=action,
                                        price=price, size=size),
            )
            return None

        market_block = self.market_block_reason(ticker) if action == "buy" else None
        if market_block:
            logger.info("Entry rejected on %s: %s", ticker, market_block)
            self._record_order_rejection()
            await self.ledger.record_decision(
                f"{client_order_id}:market-blocked", "rejected", market_block,
                self._admission_details(risk_context, ticker=ticker, side=side, action=action,
                                        price=price, size=size),
            )
            return None

        if action == "buy":
            pending_orders = await self.position_manager.get_pending_orders()
            risk_reason = self.hard_risk.reject_reason(
                size=size, price_cents=price, pending_orders=pending_orders
            )
            if risk_reason:
                self._record_order_rejection()
                await self.ledger.record_decision(
                    f"{client_order_id}:hard-risk-rejected", "rejected", risk_reason,
                    self._admission_details(risk_context, ticker=ticker, side=side, action=action,
                                            price=price, size=size),
                )
                logger.warning("Hard risk rejected %s: %s", client_order_id, risk_reason)
                return None

        expired_existing_order = False

        # Check for duplicate client_order_id (thread-safe)
        async with self.pending_lock:
            if client_order_id in self.pending_client_order_ids:
                tracked = self.trade_metadata.get(client_order_id, {})
                if tracked.get('terminal_status') and not tracked.get('terminal_reconciled'):
                    logger.warning("Cannot reuse unreconciled terminal order ID %s", client_order_id)
                    await self.ledger.record_decision(
                        f"{client_order_id}:terminal-rejected", "rejected", "unreconciled_terminal_order",
                        {**tracked, 'alert_id': self._original_alert_id(risk_context)}
                    )
                    return None
                timestamp, retry_count = self.pending_client_order_ids[client_order_id]
                age_seconds = time.time() - timestamp
                
                # If order is recent (<60s), reject as duplicate
                if age_seconds < self.PENDING_ORDER_TIMEOUT_SECONDS:
                    logger.warning(
                        f"Duplicate client_order_id detected: {client_order_id} "
                        f"(age: {age_seconds:.1f}s, retries: {retry_count}). "
                        f"Skipping order to prevent duplicate fill."
                    )
                    await self.ledger.record_decision(
                        f"{client_order_id}:duplicate-rejected", "rejected", "duplicate_client_order_id",
                        {**tracked, 'alert_id': self._original_alert_id(risk_context)}
                    )
                    return None
                else:
                    # Order expired, allow retry with same ID
                    logger.info(
                        f"Expired client_order_id reused: {client_order_id} "
                        f"(age: {age_seconds:.1f}s). Allowing retry."
                    )
                    # Update timestamp and increment retry count
                    self.pending_client_order_ids[client_order_id] = (time.time(), retry_count + 1)
                    expired_existing_order = True
            else:
                # New order, track with timestamp
                self.pending_client_order_ids[client_order_id] = (time.time(), 0)

        if expired_existing_order:
            await self.position_manager.release_pending_order(client_order_id)

        # A fill releases its pending quantity before recording rolling activity.
        # Serialize admission with that whole transaction so no capacity is
        # temporarily available between those two operations (or on rollback).
        async with self._fill_state_lock():
            approved_size = await self.position_manager.reserve_pending_order(
                client_order_id=client_order_id,
                ticker=ticker,
                side=side,
                action=action,
                size=size,
                price=price,
                edge=sizing_edge if action == "buy" else edge,
                max_pending_orders=self.max_concurrent_orders,
                max_pending_notional=float(self.hard_risk.limits.max_open_order_notional),
                risk_context=risk_context,
                hard_risk=self.hard_risk,
            )
        # Admission may have been suspended while waiting on the risk lock.
        if self._stopped or (
            action == 'buy' and (
                self._entries_blocked or self._operator_paused
                or self.market_block_reason(ticker)
            )
        ):
            await self._clear_pending_client_order_id(client_order_id)
            await self.position_manager.release_pending_order(client_order_id)
            return None
        if approved_size <= 0:
            self._record_order_rejection()
            async with self.pending_lock:
                self.pending_client_order_ids.pop(client_order_id, None)
            logger.warning(
                f"Risk limits rejected order: {ticker} {side} {action} "
                f"{size}@{price} (client_order_id: {client_order_id})"
            )
            await self.ledger.record_decision(
                f"{client_order_id}:risk-rejected", "rejected", "risk_limits",
                self._admission_details(risk_context, ticker=ticker, side=side, action=action,
                                        requested_size=size, price=price, edge=edge),
            )
            return None

        if approved_size < size:
            logger.info(
                f"Risk limits reduced order size: {ticker} {side} {action} "
                f"{size} -> {approved_size} @ {price} "
                f"(client_order_id: {client_order_id})"
            )
            size = approved_size
        if action == "buy":
            risk_context["estimated_fee_dollars"] = self._calculate_estimated_fill_fee(
                price, size, False, ticker=ticker
            )
        
        # Reject before anything is persisted when the order cannot be queued.
        order_queue = self._queue_for(action)
        if order_queue is not None and order_queue.full():
            self._record_order_rejection()
            logger.error(
                f"Order queue full ({order_queue.maxsize} orders)! "
                f"Cannot queue order {client_order_id}."
            )
            await self._abandon_admitted_order(
                client_order_id, "queue-rejected", "order_queue_full",
                {"ticker": ticker, "side": side, "action": action, "price": price, "size": size},
            )
            return None

        logger.info(
            f"{'[PAPER] ' if self.paper_trading else '[SHADOW] ' if not self.submissions_enabled else ''}Queueing trade: "
            f"{action.upper()} {size} {ticker} {side.upper()} @ {price} "
            f"(edge: {edge:.2%}, client_order_id: {client_order_id})"
        )
        
        try:
            self._store_order_metadata(
                client_order_id=client_order_id,
                metadata={
                    'client_order_id': client_order_id,
                    'order_id': None,
                    'ticker': ticker,
                    'side': side,
                    'action': action,
                    'price': price,
                    'quantity': size,
                    'edge': edge,
                    'sizing_edge': sizing_edge,
                    'pinnacle_price': pinnacle_price,
                    'kalshi_price': kalshi_price,
                    'exit_monitor': exit_monitor,
                    'close_reason': close_reason,
                    'execution_context': risk_context,
                    'exchange_index': risk_context.get('exchange_index'),
                    'post_only': post_only,
                    'expiration_ts': expiration_ts,
                    'filled_size': 0,
                    'fees_paid': 0.0
                }
            )
            # Keep the snapshot and commit serialized with fill/cleanup writes.
            # Queue admission happens only after this durable intent commits.
            async with self._fill_state_lock():
                await self.ledger.admit_order(
                    self.trade_metadata[client_order_id],
                    await self.position_manager.export_reservation(client_order_id),
                )
        except Exception as exc:
            # Capacity, fencing, and database errors all leave an order that
            # will never be submitted; undo its reservation and any saved row.
            logger.error(f"Cannot track new order safely: {exc}")
            await self._abandon_admitted_order(
                client_order_id, "metadata-rejected", "order_tracking_failed",
                {"error": str(exc), "alert_id": self._original_alert_id(risk_context)},
            )
            return None
        
        # Create order request
        order_request = {
            'ticker': ticker,
            'side': side,
            'action': action,
            'price': price,
            'size': size,
            'edge': edge,
            'sizing_edge': sizing_edge,
            'pinnacle_price': pinnacle_price,
            'kalshi_price': kalshi_price,
            'client_order_id': client_order_id,
            'exit_monitor': exit_monitor,
            'close_reason': close_reason,
            'execution_context': risk_context,
            'post_only': post_only,
            'expiration_ts': expiration_ts,
        }
        
        # Put order in queue (non-blocking for WebSocket handler)
        try:
            order_queue.put_nowait(order_request)
            tracker = self.latency_tracker
            if tracker and action == 'buy':
                tracker.bind_order(risk_context.get('latency_signal'), client_order_id,
                                   quantity=size, price=price)
            # Only log queue size if it's getting full (>50% capacity)
            if logger.isEnabledFor(logging.DEBUG) and order_queue.qsize() > order_queue.maxsize // 2:
                logger.debug(f"Order queued: {client_order_id} (queue size: {order_queue.qsize()})")
            return client_order_id
        except asyncio.QueueFull:
            # Another task filled the queue while this order was being saved.
            self._record_order_rejection()
            logger.error(
                f"Order queue full ({order_queue.maxsize} orders)! "
                f"Cannot queue order {client_order_id}. "
                f"This indicates the bot is overwhelmed with opportunities."
            )
            await self._abandon_admitted_order(
                client_order_id, "queue-rejected", "order_queue_full",
                {**order_request, 'alert_id': self._original_alert_id(risk_context)},
            )
            return None

    async def cancel_resting_order(self, client_order_id: str) -> bool:
        """Request cancellation of a resting (maker) order; True once requested.

        The exchange's terminal update then releases the order through the
        normal path, which also clears the exit monitor's pending exit. An
        order without an exchange ID cannot be cancelled yet; an uncertain
        submission is looked up so a rejected one stops blocking the position.
        """
        metadata = self.trade_metadata.get(client_order_id)
        if not metadata or metadata.get('terminal_status'):
            return False
        if metadata.get('cancel_requested'):
            return True
        if not metadata.get('order_id'):
            if metadata.get('submission_uncertain'):
                await self._resolve_unknown_submission(client_order_id, metadata)
            return False
        await self._cancel_timed_out_order(client_order_id, metadata)
        return bool(metadata.get('cancel_requested'))

    async def _abandon_admitted_order(
        self,
        client_order_id: str,
        decision_suffix: str,
        reason: str,
        details: Dict[str, Any],
    ) -> None:
        """Undo an admitted order that will never be submitted.

        Releases the risk reservation and duplicate tracking, removes the
        order metadata, and marks any already-saved order row as discarded so
        a restart does not restore it. In-memory state is released before the
        database write, so a database failure here cannot leak reservations.
        """
        try:
            await self._drop_order_state(client_order_id)
        except Exception:
            logger.exception(
                "Could not persist discard of unsent order %s; in-memory state was released",
                client_order_id,
            )
        try:
            await self.ledger.record_decision(
                f"{client_order_id}:{decision_suffix}", "rejected", reason, details,
            )
        except Exception:
            logger.exception("Could not record rejection of order %s", client_order_id)

    def _store_order_metadata(self, client_order_id: str, metadata: Dict[str, Any]):
        """Store order intent until real fill events arrive."""
        metadata.setdefault('operating_mode', self._config_value('OPERATING_MODE', 'unknown'))
        if metadata.get('execution_context') is None:
            metadata['execution_context'] = {}
        metadata['execution_context'].setdefault('operating_mode', metadata['operating_mode'])
        if client_order_id not in self.trade_metadata and len(self.trade_metadata) >= self._trade_metadata_max_size:
            raise RuntimeError("Trade metadata capacity reached; refusing to evict unreconciled order intent")

        self.trade_metadata[client_order_id] = metadata
        index = metadata.get('exchange_index')
        if index is not None:
            self.position_manager.register_market_shard(metadata['ticker'], index)
            restore = getattr(self.kalshi_client, 'restore_order_route', None)
            if restore is not None:
                restore(metadata)
        tracker = self.latency_tracker
        context = (metadata.get('execution_context') or {}).get('latency_signal')
        if tracker and context:
            tracker.register_order(context, client_order_id)
            if not metadata.get('latency_events'):
                event = tracker.event_for_context(context, client_order_id, 'order_intent',
                    approved_quantity=metadata['quantity'], limit_price_cents=metadata['price'])
                metadata['latency_events'] = [event]

    def set_replay_event(self, capture_session_id: str, sequence: int) -> None:
        self._replay_context = (capture_session_id, sequence)
        self._replay_order_counter = 0

    def _new_client_order_id(self) -> str:
        if self._replay_context:
            self._replay_order_counter += 1
            session_id, sequence = self._replay_context
            return str(uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"latencyscalp:{session_id}:{sequence}:{self._replay_order_counter}",
            ))
        return str(uuid.uuid4())

    def _remove_order_metadata(self, client_order_id: str):
        """Remove order intent metadata and its order_id lookup."""
        existing = self.trade_metadata.get(client_order_id)
        if existing and existing.get('terminal_status') and not existing.get('terminal_reconciled'):
            return
        metadata = self.trade_metadata.pop(client_order_id, None)
        if metadata and metadata.get('order_id'):
            self.order_metadata_by_order_id.pop(metadata['order_id'], None)

    async def _drop_order_state(self, client_order_id: str):
        """Remove duplicate tracking, risk reservation, and metadata for an order."""
        metadata = self.trade_metadata.get(client_order_id)
        if metadata and metadata.get('terminal_status') and not metadata.get('terminal_reconciled'):
            # A cancellation describes the remainder, not whether fills exist.
            return
        await self._clear_pending_client_order_id(client_order_id)
        await self.position_manager.release_pending_order(client_order_id)

        if metadata and metadata.get('action') == "sell":
                exit_monitor = metadata.get('exit_monitor')
                if exit_monitor and hasattr(exit_monitor, "clear_pending_exit"):
                    exit_monitor.clear_pending_exit(
                        metadata.get('ticker'),
                        client_order_id,
                        side=metadata.get('side')
                    )

        if not metadata or metadata.get('filled_size', 0) <= 0:
            if metadata:
                # The durable row is kept for audit but never restored.
                metadata['discarded'] = True
            self._remove_order_metadata(client_order_id)
        await self._persist_runtime_state([metadata] if metadata else [])

    async def _clear_pending_client_order_id(self, client_order_id: str):
        """Clear duplicate/pending tracking for an order."""
        async with self.pending_lock:
            self.pending_client_order_ids.pop(client_order_id, None)

    async def _mark_order_fully_filled(
        self,
        metadata: Dict[str, Any],
        *,
        keep_trade_metadata: bool
    ):
        """Clear timeout tracking after an order's requested quantity has filled."""
        client_order_id = metadata.get('client_order_id')
        if not client_order_id:
            return
        if metadata.get('terminal_status'):
            # The enclosing fill transaction finalizes only after all effects
            # have been applied. A full requested quantity also proves no
            # canceled remainder is still awaiting fills.
            if metadata.get('terminal_fill_count') is None:
                metadata['terminal_fill_count'] = metadata.get('quantity')
            return

        await self._clear_pending_client_order_id(client_order_id)

        order_id = metadata.get('order_id')
        if order_id:
            self.order_metadata_by_order_id.pop(order_id, None)

        metadata['status'] = 'filled'
        metadata['filled_at'] = time.time()

        if not keep_trade_metadata:
            self._remove_order_metadata(client_order_id)

    def _link_order_id(self, client_order_id: str, order_id: Optional[str]) -> List[Dict[str, Any]]:
        """Link a Kalshi order_id to the original client_order_id metadata."""
        if not order_id:
            return []

        metadata = self.trade_metadata.get(client_order_id)
        if not metadata:
            logger.warning(
                f"Order id {order_id} received for unknown client_order_id {client_order_id}"
            )
            return []

        metadata['order_id'] = order_id
        metadata.setdefault('accepted_at', time.time())
        if not metadata.get('terminal_status'):
            metadata['status'] = 'accepted'
        self.order_metadata_by_order_id[order_id] = metadata
        return self.unmatched_fills_by_order_id.pop(order_id, [])

    @staticmethod
    def _log_background_task_result(task: asyncio.Task):
        """Log exceptions raised by background callback tasks."""
        try:
            task.result()
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.error(f"Background fill handler failed: {e}", exc_info=True)

    def _track_background_task(self, task: asyncio.Task):
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)
        task.add_done_callback(self._log_background_task_result)

    def _fill_state_lock(self) -> _TaskReentrantLock:
        """Serialize fill side effects, reservation cleanup, and state writes."""
        return self._fill_transaction_lock

    async def _persist_runtime_state(self, order_rows: List[Dict[str, Any]]) -> None:
        """Snapshot and persist runtime state without racing a fill commit.

        The snapshot is taken only after acquiring the fill lock, so it can
        neither predate a concurrently committed fill (overwriting it) nor
        capture a half-applied fill whose own commit may still fail.
        """
        async with self._fill_state_lock():
            await self.ledger.sync_runtime_state(
                await self.position_manager.export_durable_state(),
                order_rows,
            )

    async def persist_exit_requirement(self, ticker, side, reason, size, *, timeout_seconds=None):
        """Commit liquidation intent before a sell, serialized with fill accounting.

        Keep failed writes dirty and block submission until a retry commits.
        Never roll back the in-memory requirement on a persistence failure.
        """
        async with self._fill_state_lock():
            previous = await self.position_manager.get_position(ticker, side)
            if previous is not None:
                if reason == 'timeout' and timeout_seconds is not None:
                    # A sell may have committed while the monitor waited for
                    # this lock. Re-evaluate expired lots on the current state.
                    now = datetime.now(timezone.utc)
                    lots = previous.get('lots') or [previous]
                    size = sum(lot['size'] for lot in lots
                               if (now - lot['entry_time']).total_seconds() >= timeout_seconds)
                elif reason in ('stop_loss', 'operator_exit', 'operator_emergency'):
                    size = previous['size']
            state = self.position_manager.require_urgent_exit(ticker, side, reason, size)
            dirty = getattr(self, '_urgent_exit_dirty', set())
            self._urgent_exit_dirty = dirty
            key = (ticker, side)
            if state != (previous or {}).get('urgent_exit') or key in dirty:
                dirty.add(key)
                try:
                    await self._persist_runtime_state([])
                except Exception:
                    self.persistence_failure_count += 1
                    raise
                dirty.discard(key)
            return state

    def _queue_for(self, action: str) -> Optional[asyncio.Queue]:
        """Exits use the dedicated exit queue when the executor has one."""
        if action == 'sell' and self.exit_queue is not None:
            return self.exit_queue
        return self.order_queue

    def _order_queues(self) -> List[asyncio.Queue]:
        return [q for q in (self.order_queue, self.exit_queue)
                if q is not None]

    async def _order_worker_loop(self, queue: Optional[asyncio.Queue] = None):
        """
        Background worker that processes orders from one queue.
        
        This runs in a separate task and makes HTTP calls without blocking
        the WebSocket message handler. Ensures low-latency WebSocket processing.
        One worker serves entries and another serves exits.
        
        Handles cleanup of pending orders on crash to prevent stale IDs.
        """
        queue = self.order_queue if queue is None else queue
        if queue is self.order_queue:
            try:
                await self._entry_dispatch_loop()
            except asyncio.CancelledError:
                # Dispatcher cancellation cannot prove an in-flight HTTP
                # request failed. Its tracked submissions continue to settle.
                logger.info('Entry dispatcher stopped; retaining in-flight submission tasks')
            return
        logger.info("Started order worker loop")
        
        while self.running or not queue.empty():
            order_request = None
            order_done = False
            try:
                # Get order from queue (blocks until available)
                if self.running:
                    order_request = await queue.get()
                else:
                    order_request = queue.get_nowait()
                
                try:
                    # Recheck here as well as at admission: shutdown can begin
                    # after enqueueing but before this worker takes the item.
                    if self._entries_blocked and order_request.get('action') != 'sell':
                        await self._discard_unsent_order(order_request['client_order_id'], reason="entries_blocked")
                    else:
                        await self._process_order(order_request)
                except Exception as e:
                    logger.error(f"Error in order worker loop: {e}", exc_info=True)
                    # Continue processing despite errors
                finally:
                    # Always acknowledge a consumed queue item so shutdown join()
                    # cannot hang behind a failed HTTP/order-processing path.
                    queue.task_done()
                    order_done = True
            
            except asyncio.QueueEmpty:
                break
            except asyncio.CancelledError:
                if order_request is not None and not order_done:
                    queue.task_done()
                logger.info("Order worker loop cancelled")
                # Clean up any pending orders that were in flight
                async with self.pending_lock:
                    pending_count = len(self.pending_client_order_ids)
                    if pending_count > 0:
                        logger.warning(
                            f"Order worker cancelled with {pending_count} pending orders. "
                            f"These orders may not have been processed."
                        )
                        # Cancellation cannot prove that an HTTP request did
                        # not execute. Retain identifiers and reservations.
                break
    
    def entry_admission_capacity(self) -> int:
        """Free submission slots, accounting for already admitted queued work."""
        if self._entries_blocked or self._operator_paused or self._stopped:
            return 0
        if isinstance(self.order_queue, _WakeableOrderQueue):
            occupied = len(set(self._entry_submissions) | self.order_queue.pending_markets())
        else:
            occupied = len(self._entry_submissions) + self.order_queue.qsize()
        slots = self.entry_submission_concurrency - occupied
        if self.order_queue.full():
            return 0
        outstanding = self.max_concurrent_orders - len(self.pending_client_order_ids)
        return max(0, min(slots, outstanding))

    async def _entry_dispatch_loop(self):
        """Dispatch at most two independent markets without same-market HOL waits."""
        queue = self.order_queue
        while self.running or not queue.empty() or self._entry_submissions:
            # Scan once without yielding, retaining FIFO within each market.
            # Queue accounting remains outstanding until processing completes.
            deferred = []
            for _ in range(queue.qsize()):
                request = queue.get_nowait()
                market = request.get('ticker', '')
                if (market in self._entry_submissions
                        or len(self._entry_submissions) >= self.entry_submission_concurrency):
                    deferred.append(request)
                    continue
                task = asyncio.create_task(self._run_entry_submission(request))
                self._entry_submissions[market] = task
            for request in deferred:
                queue.put_nowait(request)
                queue.task_done()
            # No producer or completion can interleave between scan and clear.
            self._entry_work_available.clear()
            if not self.running and queue.empty() and not self._entry_submissions:
                break
            await self._entry_work_available.wait()

    async def _run_entry_submission(self, request):
        try:
            if self._entries_blocked and request.get('action') != 'sell':
                await self._discard_unsent_order(request['client_order_id'], reason="entries_blocked")
            else:
                # Includes current deadline/risk validation and the final
                # pre-HTTP guard; admission is not permission to send stale work.
                await self._process_order(request)
        except Exception:
            logger.exception('Error processing entry submission')
        finally:
            self._entry_submissions.pop(request.get('ticker', ''), None)
            self.order_queue.task_done()
            self._entry_work_available.set()
            if self.entry_capacity_callback is not None:
                try:
                    self.entry_capacity_callback()
                except Exception:
                    logger.exception('Could not signal entry capacity')

    async def _validate_entry_submission(self, order_request: Dict[str, Any], *, submitting: bool = True) -> Optional[str]:
        """Require current intent and reserved capital; record why an entry was refused.

        The reason is kept once per order in the ledger's strategy decisions,
        so Analytics can count skips (e.g. ``stale_pinnacle_signal``) next to
        the trades that were sent.
        """
        reason = await self._entry_submission_reason(order_request, submitting=submitting)
        if order_request.get("action") == "buy":
            if reason:
                await self._record_entry_skip(order_request, reason)
            elif submitting and self.event_recorder is not None:
                client_order_id = order_request["client_order_id"]
                metadata = self.trade_metadata[client_order_id]
                context = metadata.get("execution_context") or {}
                self.event_recorder.capture_nowait(
                    "entry_final_check_passed", source="executor",
                    event_id=f"entry-final-check:{client_order_id}",
                    payload={"client_order_id": client_order_id, "ticker": order_request["ticker"],
                             "alert_id": self._original_alert_id(context),
                             "sport": context.get("evaluation_sport") or context.get("sport"),
                             "operating_mode": metadata.get("operating_mode", "unknown")},
                )
        return reason

    async def entry_contract_headroom(self) -> Optional[int]:
        """Contracts the hard per-minute limit still admits, or None without one."""
        hard_risk = getattr(self, 'hard_risk', None)
        if hard_risk is None:
            return None
        return hard_risk.contract_headroom(await self.position_manager.get_pending_orders())

    @staticmethod
    def _original_alert_id(context: Dict[str, Any]) -> Optional[str]:
        return context.get('alert_id') or (context.get('latency_signal') or {}).get('alert_id')

    def _admission_details(self, risk_context: Dict[str, Any], **details: Any) -> Dict[str, Any]:
        """Details of an order refused before it was queued, in the shape of
        submission skips, so Analytics counts them with the entries not sent."""
        return {"stage": "submission", "sport": (risk_context or {}).get("sport"),
                "alert_id": self._original_alert_id(risk_context),
                "operating_mode": self._config_value("OPERATING_MODE", "unknown"), **details}

    async def _record_entry_skip(
        self, order_request: Dict[str, Any], reason: str, *, metadata: Optional[Dict[str, Any]] = None,
    ) -> None:
        client_order_id = order_request.get("client_order_id")
        ledger = self.ledger
        if not client_order_id or ledger is None:
            return
        if metadata is None:
            metadata = self.trade_metadata.get(client_order_id) or {}
        context = metadata.get("execution_context") or order_request.get("execution_context") or {}
        try:
            await ledger.record_decision(f"{client_order_id}:entry-skipped", "rejected", reason, {
                "stage": "submission", "ticker": order_request.get("ticker"),
                "alert_id": self._original_alert_id(context),
                "sport": context.get("evaluation_sport") or context.get("sport"),
                "operating_mode": metadata.get("operating_mode", "unknown"),
                "pinnacle_reference_age_seconds": context.get("pinnacle_reference_age_seconds"),
                **({'orderbook_validation': context['orderbook_validation']}
                   if reason == 'orderbook_validation_failed' and 'orderbook_validation' in context else {}),
            })
        except Exception:
            # Bookkeeping only: never let it change the order's outcome.
            logger.exception("Could not record skipped entry %s (%s)", client_order_id, reason)

    def _entry_submission_deadline(self, client_order_id: str) -> float:
        """Freeze remaining intent/signal lifetime onto a monotonic deadline."""
        now = time.monotonic()
        pending = self.pending_client_order_ids.get(client_order_id)
        if not pending:
            return now
        remaining = self.entry_max_age_seconds - max(0.0, time.time() - pending[0])
        metadata = self.trade_metadata.get(client_order_id) or {}
        signal = (metadata.get('execution_context') or {}).get('latency_signal') or {}
        received = signal.get('received') or {}
        received_ns = received.get('monotonic_ns')
        if isinstance(received_ns, (int, float)) and received_ns > 0:
            remaining = min(remaining, self.entry_max_age_seconds - (now - received_ns / 1e9))
        # Source age can predate local receipt. The usual entry validator still
        # enforces the stricter provider-specific age/health checks.
        source_time = signal.get('source_updated_at')
        if isinstance(source_time, (int, float)) and source_time > 0:
            remaining = min(remaining, self.entry_max_age_seconds - max(0.0, time.time() - source_time))
        return now + max(0.0, remaining)

    async def _entry_submission_reason(self, order_request: Dict[str, Any], *, submitting: bool = True) -> Optional[str]:
        """Require current intent and reserved capital, including after token waits."""
        if order_request.get('side') == 'no':
            return 'yes_only_entries' if order_request.get('action') == 'buy' else 'yes_only_orders'
        if order_request.get("action") != "buy":
            return None
        if order_request.get('side') != 'yes':
            return 'yes_only_entries'
        reason = await self.position_manager.urgent_entry_block_reason(order_request.get('ticker'))
        if reason:
            return reason
        client_order_id = order_request.get("client_order_id")
        metadata = self.trade_metadata.get(client_order_id)
        if not metadata or metadata.get("discarded") or metadata.get("terminal_status"):
            return "entry_intent_missing"
        if self._entries_blocked or self._operator_paused or self._stopped:
            return "entries_blocked"
        if self.market_block_reason(order_request.get("ticker")):
            return "market_blocked"
        try:
            guard = self.submission_guard
            if guard:
                await guard()
            validator = self.entry_validator
            if validator:
                reason = await validator(metadata)
                if reason:
                    return reason
            reservations = await self.position_manager.get_pending_orders()
        except Exception:
            logger.exception("Entry submission validation failed for %s", client_order_id)
            return "entry_validation_failed"
        # Recheck after every await: cleanup or a fill may have changed intent.
        metadata = self.trade_metadata.get(client_order_id)
        pending = self.pending_client_order_ids.get(client_order_id)
        if not metadata or metadata.get("discarded") or metadata.get("terminal_status") or not pending:
            return "entry_intent_missing"
        if self._entries_blocked or self._operator_paused or self._stopped:
            return "entries_blocked"
        if self.market_block_reason(order_request.get("ticker")):
            return "market_blocked"
        if time.time() - pending[0] > self.entry_max_age_seconds:
            return "entry_expired"
        if metadata.get("order_id") or metadata.get("filled_size", 0):
            return "entry_already_accepted"
        size = order_request.get("size", order_request.get("count", metadata["quantity"]))
        reservation = next((row for row in reservations if row.get("client_order_id") == client_order_id), None)
        if not reservation or any(reservation.get(key) != metadata.get(key) for key in ("ticker", "side", "action", "price")) or reservation.get("size", 0) < size:
            return "entry_reservation_missing"
        if metadata.get('exchange_index') is not None:
            if reservation.get('exchange_index') != metadata['exchange_index']:
                return 'entry_reservation_shard_mismatch'
        if any(order_request.get(key) != metadata.get(key) for key in ("ticker", "side", "action")):
            return "entry_intent_mismatch"
        if size != metadata["quantity"] or order_request.get("price") != metadata["price"]:
            return "entry_intent_mismatch"
        async with self._fill_state_lock():
            if (metadata.get('exchange_index') is not None
                    and not await self.position_manager.shard_reservations_funded(metadata['ticker'])):
                return 'exchange_shard_unfunded'
            if not await self.position_manager.entry_cash_budget_covers(client_order_id):
                return 'entry_cash_budget_exceeded'
            current_pending = await self.position_manager.get_pending_orders()
            reason = self.hard_risk.reject_reason(
                size=size, price_cents=metadata['price'],
                pending_orders=[row for row in current_pending
                                if row.get('client_order_id') != client_order_id],
            )
            if reason:
                return reason
        if submitting:
            metadata["submission_started"] = True
        return None

    async def _process_order(self, order_request: Dict[str, Any]):
        """
        Process a single order from the queue.
        
        This is where the actual HTTP call to Kalshi happens.
        Runs in background worker, not in WebSocket handler.
        
        Args:
            order_request: Order parameters from queue
        """
        if (
            self._entries_blocked or self._operator_paused
        ) and order_request.get('action') != 'sell':
            reason = "entries_blocked" if self._entries_blocked else "entries_paused"
            await self._discard_unsent_order(order_request['client_order_id'], reason=reason)
            return
        if self.read_only:
            await self._discard_unsent_order(order_request['client_order_id'], reason="read_only")
            return
        reason = await self._validate_entry_submission(order_request, submitting=False)
        if reason:
            logger.info("Discarding unsent entry %s: %s", order_request["client_order_id"], reason)
            await self._discard_unsent_order(order_request["client_order_id"])
            return
        ticker = order_request['ticker']
        side = order_request['side']
        action = order_request['action']
        price = order_request['price']
        size = order_request['size']
        edge = order_request['edge']
        pinnacle_price = order_request['pinnacle_price']
        client_order_id = order_request['client_order_id']
        exit_monitor = order_request.get('exit_monitor')
        post_only = bool(order_request.get('post_only'))
        
        logger.info(
            f"{'[PAPER] ' if self.paper_trading else '[SHADOW] ' if not self.submissions_enabled else ''}Processing order: "
            f"{action.upper()} {size} {ticker} {side.upper()} @ {price} "
            f"(client_order_id: {client_order_id})"
        )
        
        if not self.submissions_enabled and not self.paper_trading:
            # Record-only shadow and replay: the order is recorded, never filled.
            tracker = self.latency_tracker
            if tracker:
                event = tracker.stage(client_order_id, 'shadow_order')
                if event:
                    self.trade_metadata[client_order_id].setdefault('latency_events', []).append(event)
            shadow_order = {
                key: value for key, value in order_request.items()
                if key != "exit_monitor"
            }
            self.deterministic_orders.append(shadow_order)
            if self.event_recorder:
                await self.event_recorder.capture(
                    "deterministic_order", source="strategy",
                    payload=shadow_order, normalized=shadow_order,
                    event_id=f"order:{client_order_id}",
                )
            await self._discard_unsent_order(client_order_id)
            logger.info("Shadow/replay order recorded without submission: %s", client_order_id)
            return

        # If using batch mode, queue the order. Resting maker exits need their
        # own time-in-force and expiry, so they are always submitted directly.
        if (
            self.use_batch and not post_only
            and not self._entries_blocked and not self._operator_paused
        ):
            order_params = {
                'ticker': ticker,
                'side': side,
                'action': action,
                'count': size,
                'order_type': 'limit',
                'yes_price': price if side == "yes" else None,
                'no_price': price if side == "no" else None,
                'client_order_id': client_order_id,
                'time_in_force': self.LATENCY_TIME_IN_FORCE
            }
            
            try:
                if self.submission_guard is not None:
                    try:
                        await self.submission_guard()
                    except Exception as exc:
                        self.block_new_entries("writer_lease_lost")
                        logger.critical("Batch order fenced because writer lease is invalid: %s", exc)
                        await self._discard_unsent_order(client_order_id, reason="writer_lease_lost")
                        return
                result = await self.kalshi_client.queue_order(order_params)
                if isinstance(result, dict) and result.get('not_submitted'):
                    await self._discard_refused_order(client_order_id, result)
                else:
                    metadata = self.trade_metadata.get(client_order_id)
                    if metadata:
                        metadata['batch_queued'] = True
            except Exception:
                await self._drop_order_state(client_order_id)
                raise
            
            logger.info(
                f"Batch order queued; waiting for fill before updating position "
                f"(client_order_id: {client_order_id})"
            )
            return
        
        # Otherwise, execute immediately (HTTP call here)
        if self.submission_guard is not None:
            try:
                await self.submission_guard()
            except Exception as exc:
                self.block_new_entries("writer_lease_lost")
                await self._discard_unsent_order(client_order_id, reason="writer_lease_lost")
                logger.critical("Submission fenced because writer lease is invalid: %s", exc)
                return
        try:
            metadata = self.trade_metadata.get(client_order_id)
            if metadata:
                metadata['submission_started'] = True
                metadata['submission_started_at'] = time.perf_counter()
                context = metadata.get('execution_context') or {}
                manager = getattr(self.kalshi_client, "orderbook_manager", None)
                book_depth = None
                if manager is not None and hasattr(manager, "get_depth"):
                    book_depth = manager.get_depth(ticker, side, price)
                submissions = getattr(self, 'order_submission_times', None)
                if submissions is not None:
                    submissions.append(time.time())
                self._quality_engine().record_submission(
                    client_order_id,
                    ticker=ticker,
                    side=side,
                    action=action,
                    expected_price_cents=price,
                    quantity=size,
                    sport=context.get("sport"),
                    start_time=context.get("start_time"),
                    book_depth=book_depth,
                    reference_age_seconds=context.get("pinnacle_reference_age_seconds"),
                )
            # Place order on Kalshi via async SDK with UUID4 client_order_id
            # Uses V2 API with bid/ask sides
            order_response = await self.kalshi_client.create_order(
                ticker=ticker,
                side=side,
                action=action,
                count=size,
                order_type="limit",
                yes_price=price if side == "yes" else None,
                no_price=price if side == "no" else None,
                client_order_id=client_order_id,
                # Maker exits rest until Kalshi expires them at expiration_ts.
                **({'exchange_index': order_request['execution_context']['exchange_index']}
                   if order_request.get('execution_context', {}).get('exchange_index') is not None else {}),
                time_in_force="good_till_canceled" if post_only else self.LATENCY_TIME_IN_FORCE,
                **({'post_only': True, 'expiration_ts': order_request['expiration_ts']} if post_only else {}),
            )
            
            order_payload = self._order_response_payload(order_response)
            order_id = order_payload.get('order_id') or order_payload.get('id')
            tracker = self.latency_tracker
            if tracker:
                tracker.stage(client_order_id, 'order_result', exchange_order_id=order_id,
                              status=order_payload.get('status'))
            
            if order_id:
                if metadata and metadata.get('submission_started_at'):
                    latencies = self.order_ack_latencies_ms
                    if latencies is not None:
                        ack_latency_ms = (
                            time.perf_counter() - metadata['submission_started_at']
                        ) * 1000
                        latencies.append(ack_latency_ms)
                        self._quality_engine().record_ack(
                            client_order_id, str(order_id), latency_ms=ack_latency_ms
                        )
                self._latest_user_event_ts = max(
                    self._latest_user_event_ts,
                    self._event_timestamp_seconds(order_payload) or time.time(),
                )
                logger.info(
                    "Order placed: %s (client_order_id: %s)", order_id, client_order_id,
                    extra={"order_id": order_id, "client_order_id": client_order_id, "market_ticker": ticker},
                )
                
                async with self._fill_state_lock():
                    if (metadata and metadata.get('terminal_reconciled')
                            and str(metadata.get('order_id')) == str(order_id)):
                        # The stream may durably finalize an IOC before HTTP.
                        # Never resurrect that order on the slower response.
                        count = self._terminal_fill_count(order_payload)
                        if count is not None and count != metadata.get('applied_fill_size', metadata.get('filled_size', 0)):
                            self.fill_mismatch_count += 1
                            self.block_new_entries('terminal_response_fill_mismatch')
                            logger.error('HTTP fill count conflicts with finalized order %s', client_order_id)
                        return
                    unmatched_fills = self._link_order_id(client_order_id, order_id)
                    if metadata:
                        await self.ledger.record_order(metadata)
                    if unmatched_fills:
                        await self._drain_unmatched_fills(client_order_id, unmatched_fills)
                    if (str(order_payload.get('status') or '').lower() in self.TERMINAL_ORDER_STATUSES
                            and not (metadata or {}).get('terminal_reconciled')):
                        self._handle_order_update({**order_payload, 'client_order_id': client_order_id})
                logger.info(
                    f"Order accepted; waiting for fill before updating position "
                    f"(order_id: {order_id}, client_order_id: {client_order_id})"
                )
            elif isinstance(order_response, dict) and order_response.get('not_submitted'):
                await self._discard_refused_order(client_order_id, order_response)
            else:
                logger.error(f"Failed to place order: {order_response}")
                if metadata:
                    metadata['submission_uncertain'] = True
        
        except Exception as e:
            logger.error(f"Error executing trade (client_order_id: {client_order_id}): {e}", exc_info=True)
            if metadata:
                metadata['submission_uncertain'] = True
                from ..kalshi.rest_policy import SubmissionUncertain
                if isinstance(e, SubmissionUncertain):
                    await self._persist_uncertain_submission(client_order_id, metadata)

    async def _persist_uncertain_submission(self, client_order_id, metadata):
        metadata['submission_uncertain'] = True
        await self.ledger.record_order(metadata)
        # Keep the reservation and ID, and leave the worker free for other
        # orders. Normal reconciliation continues if the first lookup misses.
        self._track_background_task(asyncio.create_task(
            self._resolve_unknown_submission(client_order_id, metadata)
        ))
    
    async def _batch_flush_loop(self):
        """
        Background task to periodically flush order queue.
        Runs continuously while executor is active.
        """
        logger.info(f"Started batch flush loop (interval: {self.batch_flush_interval}s)")
        
        while self.running:
            try:
                await asyncio.sleep(self.batch_flush_interval)

                if self._entries_blocked:
                    break
                
                # Flush pending orders
                if self.submission_guard is not None:
                    try:
                        await self.submission_guard()
                    except Exception as exc:
                        self.block_new_entries("writer_lease_lost")
                        logger.critical("Batch flush fenced because writer lease is invalid: %s", exc)
                        break
                self._active_batch_flush = asyncio.create_task(self.kalshi_client.flush_order_queue())
                results = await asyncio.shield(self._active_batch_flush)
                
                if results:
                    logger.info(f"Batch flush: {len(results)} orders executed")
                    
                    # Link accepted batch orders; positions still wait for fills.
                    for result in results:
                        if 'error' not in result:
                            order_payload = self._order_response_payload(result)
                            order_id = order_payload.get('order_id') or order_payload.get('id')
                            result_client_order_id = (
                                result.get('_request_client_order_id')
                                or order_payload.get('client_order_id')
                            )
                            if order_id and result_client_order_id:
                                unmatched_fills = self._link_order_id(
                                    result_client_order_id,
                                    order_id
                                )
                                if unmatched_fills:
                                    await self._drain_unmatched_fills(
                                        result_client_order_id,
                                        unmatched_fills
                                    )
                                if str(order_payload.get('status') or '').lower() in self.TERMINAL_ORDER_STATUSES:
                                    self._handle_order_update({**order_payload, 'client_order_id': result_client_order_id})
                                logger.debug(f"Batch order accepted: {order_id}")
                        else:
                            logger.error(f"Batch order failed: {result.get('error')}")
                            params = result.get('params') or {}
                            result_client_order_id = result.get('_request_client_order_id') or params.get('client_order_id')
                            if result_client_order_id:
                                if result.get('not_submitted'):
                                    await self._discard_refused_order(result_client_order_id, result)
                                else:
                                    metadata = self.trade_metadata.get(result_client_order_id)
                                    if metadata:
                                        metadata['submission_uncertain'] = True
                                        if result.get('submission_uncertain'):
                                            await self._persist_uncertain_submission(result_client_order_id, metadata)
                self._active_batch_flush = None
                if self._entries_blocked:
                    break
            
            except asyncio.CancelledError:
                logger.info("Batch flush loop cancelled")
                break
            except Exception as e:
                logger.error(f"Error in batch flush loop: {e}", exc_info=True)
    
    # First retention pass this long after start, so startup work comes first.
    LEDGER_RETENTION_FIRST_DELAY_SECONDS = 60.0

    def _start_ledger_retention(self) -> Optional[asyncio.Task]:
        """Bound the ledger's growth while this process is its writer.

        Only the lease-holding writer starts it (standby returns before this),
        and every delete re-checks the writer fence.
        """
        from src.storage.ledger import TransactionalLedger
        if not isinstance(self.ledger, TransactionalLedger) or not self._config_value('LEDGER_RETENTION_ENABLED', True):
            return None
        from src.storage.retention import LedgerRetention
        retention = LedgerRetention(
            self.ledger,
            reconciliation_days=int(self._config_value('RECONCILIATION_RETENTION_DAYS', 7)),
            capture_days=int(self._config_value('CAPTURE_RETENTION_DAYS', 14)),
            analytics_days=int(self._config_value('CAPTURE_ANALYTICS_RETENTION_DAYS', 400)),
        )
        interval = float(self._config_value('LEDGER_RETENTION_INTERVAL_SECONDS', 3600))
        return asyncio.create_task(self._ledger_retention_loop(retention, interval))

    async def _ledger_retention_loop(self, retention, interval: float) -> None:
        delay = self.LEDGER_RETENTION_FIRST_DELAY_SECONDS
        try:
            while self.running:
                await asyncio.sleep(delay)
                delay = interval
                try:
                    await retention.apply()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    # A lost lease or a busy ledger: try again next interval.
                    logger.warning("Ledger retention pass failed", exc_info=True)
        finally:
            await retention.close()

    async def _cleanup_expired_orders_loop(self):
        """
        Background task to clean up expired pending orders.
        
        Runs every 10 seconds and removes orders that have been pending
        for more than PENDING_ORDER_TIMEOUT_SECONDS (60s).
        
        This prevents memory leaks and allows retries with same client_order_id
        after timeout. Reduced interval ensures faster cleanup of stale orders.
        """
        cleanup_interval = 10  # Check every 10 seconds (reduced from 30)
        logger.info(
            f"Started pending order cleanup loop "
            f"(interval: {cleanup_interval}s, timeout: {self.PENDING_ORDER_TIMEOUT_SECONDS}s)"
        )
        
        while self.running:
            try:
                await asyncio.sleep(cleanup_interval)
                
                # Find expired queued/accepted orders (thread-safe)
                current_time = time.time()
                expired_orders = []
                
                async with self.pending_lock:
                    for client_order_id, (timestamp, retry_count) in list(self.pending_client_order_ids.items()):
                        metadata = self.trade_metadata.get(client_order_id)
                        accepted_at = metadata.get('accepted_at') if metadata else None
                        effective_timestamp = accepted_at or timestamp
                        age_seconds = current_time - effective_timestamp
                        
                        if age_seconds > self.order_fill_timeout_seconds:
                            expired_orders.append((client_order_id, age_seconds, retry_count, metadata))
                
                # Log cleanup results
                if expired_orders:
                    logger.info(
                        f"Found {len(expired_orders)} timed-out pending orders "
                        f"(timeout: {self.order_fill_timeout_seconds}s)"
                    )
                    for client_order_id, age, retries, metadata in expired_orders:
                        logger.debug(
                            f"Timed-out order: {client_order_id} "
                            f"(age: {age:.1f}s, retries: {retries})"
                        )
                        if metadata and metadata.get('terminal_status'):
                            await self._reconcile_terminal_order(client_order_id)
                        elif metadata and metadata.get('order_id'):
                            await self._cancel_timed_out_order(client_order_id, metadata)
                        elif metadata and (
                            metadata.get('submission_started') or metadata.get('submission_uncertain')
                            or metadata.get('batch_queued')
                        ):
                            await self._resolve_unknown_submission(client_order_id, metadata)
                        else:
                            await self._drop_order_state(client_order_id)
                else:
                    # Log pending count for monitoring
                    async with self.pending_lock:
                        pending_count = len(self.pending_client_order_ids)
                    if pending_count > 0:
                        logger.debug(f"Pending orders: {pending_count}")
            
            except asyncio.CancelledError:
                logger.info("Pending order cleanup loop cancelled")
                break
            except Exception as e:
                logger.error(f"Error in cleanup loop: {e}", exc_info=True)
    
    def block_new_entries(self, reason: str = "exit_only"):
        """Synchronous admission barrier, before shutdown's first await."""
        self._entries_blocked = True
        self._entry_block_reason = reason
        client = self.kalshi_client
        if client is not None and hasattr(client, 'block_new_entries'):
            client.block_new_entries()

    def block_market(self, ticker: str, reason: str) -> None:
        """Block new entries on one market; exits there stay allowed."""
        if self._blocked_markets.get(ticker) != reason:
            logger.info("Entries blocked on %s: %s", ticker, reason)
        self._blocked_markets[ticker] = reason

    def unblock_market(self, ticker: str) -> None:
        if self._blocked_markets.pop(ticker, None) is not None:
            logger.info("Entries unblocked on %s", ticker)

    def market_block_reason(self, ticker: Optional[str]) -> Optional[str]:
        return self._blocked_markets.get(ticker) if ticker else None

    def start_paused(self) -> None:
        """Begin paused, before any entry can be queued.

        The control plane answers status before the exchange lifecycle first
        syncs the executor; without this it would report "active" for those
        seconds, and a supervisor waiting for readiness would take that as
        entries already enabled and never send Resume.
        """
        self._operator_paused = True

    async def pause_entries(self) -> Dict[str, Any]:
        """Reversibly pause new entries without disrupting exit management."""
        self._operator_paused = True
        await self._discard_queued_entries()
        return {"mode": self.trading_mode(), "reason": "operator_pause"}

    def resume_entries(self) -> Dict[str, Any]:
        """Resume a reversible pause, refusing to override a hard halt."""
        if self.read_only:
            raise RuntimeError("Read-only standby cannot be resumed for trading")
        if self._entries_blocked or self._order_group_triggered:
            raise RuntimeError(
                f"Cannot resume while exit-only: {self._entry_block_reason or 'hard_halt'}"
            )
        self._operator_paused = False
        self._execution_quality_suspension_reason = None
        self._quality_engine().clear_suspension()
        return {"mode": self.trading_mode()}

    def trading_mode(self) -> str:
        if self.read_only:
            return "standby_read_only"
        if self._entries_blocked or self._order_group_triggered:
            return "exit_only"
        if self._operator_paused:
            return "paused"
        return "active"

    async def operator_kill(self) -> Dict[str, Any]:
        """Trigger exchange-native cancellation and remain in exit-only mode."""
        self.block_new_entries("operator_kill")
        await self._discard_queued_entries()
        errors = []
        if (self.submissions_enabled or self.paper_trading) and not self.read_only:
            if getattr(self.kalshi_client, "order_group_id", None):
                try:
                    await self.kalshi_client.trigger_order_group()
                    self._order_group_triggered = True
                except Exception as exc:
                    errors.append(f"order_group_trigger: {exc}")
            try:
                cancellation = await self.kalshi_client.cancel_all_resting_orders()
                if cancellation.get("failed"):
                    errors.append(f"order_cancellations: {cancellation['failed']}")
            except Exception as exc:
                errors.append(f"cancel_all: {exc}")
        if errors:
            logger.critical("Operator kill entered exit-only with errors: %s", errors)
        return {"mode": self.trading_mode(), "errors": errors}

    async def risk_snapshot(self) -> Dict[str, Any]:
        pending = await self.position_manager.get_pending_orders()
        snapshot = self.hard_risk.snapshot(pending)
        # The lifecycle feed covers every Kalshi market. Only markets the bot
        # follows, or holds or has orders in, are its concern.
        held = {str(item.get("ticker")) for item in pending}
        held.update(str(pos.get("ticker")) for pos in self.position_manager.positions.values())
        followed = self.followed_market

        def relevant(ticker: str) -> bool:
            return followed is None or ticker in held or followed(ticker)

        open_blocks = [t for t, reason in self._blocked_markets.items()
                       if reason not in FINISHED_MARKET_REASONS and relevant(t)]
        snapshot.update({
            "mode": self.trading_mode(),
            "venue_cash": await self.position_manager.cash_evidence(),
            "observed_at": datetime.now().timestamp(),
            "uncertain_orders": sum(bool(item.get('submission_uncertain')) for item in self.trade_metadata.values()),
            "block_reason": self._entry_block_reason,
            # Paused or halted markets that may reopen. Finished markets stay
            # blocked for entries but are counted apart: the lifecycle feed
            # covers every Kalshi market, so settlements anywhere on the
            # exchange would otherwise read as an unresolved account problem.
            "blocked_markets": len(open_blocks),
            "closed_markets": sum(reason in FINISHED_MARKET_REASONS
                                  for reason in self._blocked_markets.values()),
            "order_group_triggered": self._order_group_triggered,
            "execution_quality_suspension_reason": self._execution_quality_suspension_reason,
        })
        return snapshot

    async def _discard_refused_order(self, client_order_id: str, result: Dict[str, Any]) -> None:
        metadata = self.trade_metadata.get(client_order_id)
        if metadata:
            metadata['submission_started'] = False
        error = result.get('error')
        reason = error if isinstance(error, str) and error.isidentifier() else 'submission_refused'
        await self._discard_unsent_order(client_order_id, reason=reason)

    async def _discard_unsent_order(self, client_order_id: str, *, reason: Optional[str] = None):
        metadata = self.trade_metadata.get(client_order_id)
        if metadata and (
            metadata.get('order_id') or metadata.get('submission_started')
            or metadata.get('submission_uncertain') or metadata.get('filled_size', 0)
        ):
            return
        tracker = self.latency_tracker
        if tracker and metadata:
            event = tracker.stage(client_order_id, 'entry_rejected', reason=reason or 'unsent_order_discarded')
            if event:
                metadata.setdefault('latency_events', []).append(event)
        try:
            await self._drop_order_state(client_order_id)
        finally:
            if reason and metadata and metadata.get('action') == 'buy':
                await self._record_entry_skip(metadata, reason, metadata=metadata)

    async def _discard_queued_entries(self):
        discarded, exits = [], []
        # Drain/requeue without yielding, so an unsent buy cannot slip to the
        # worker while reservations are being released.
        while True:
            try:
                order = self.order_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            self.order_queue.task_done()
            (exits if order.get('action') == 'sell' else discarded).append(order)
        for order in exits:
            self.order_queue.put_nowait(order)
        client = self.kalshi_client
        if client is not None and hasattr(client, 'discard_queued_entries'):
            discarded.extend(await client.discard_queued_entries())
        reason = self._entry_block_reason or ("entries_paused" if self._operator_paused else "entries_blocked")
        for order in discarded:
            await self._discard_unsent_order(order['client_order_id'], reason=reason)
        if discarded:
            logger.warning("Shutdown discarded %d unsent entry orders", len(discarded))

    async def _resolve_unknown_submission(self, client_order_id: str, metadata: Dict[str, Any]):
        """Look up an uncertain submission; a missing page/result is NOT zero risk."""
        client = self.kalshi_client
        if client is None or not hasattr(client, 'get_orders'):
            return
        try:
            response = await client.get_orders(ticker=metadata['ticker'], limit=100)
            for order in response.get('orders', []):
                if order.get('client_order_id') == client_order_id:
                    self._handle_order_update(order)
                    return
        except Exception:
            logger.exception("Could not resolve submitted order %s; retaining tracking", client_order_id)

    async def _shutdown_risk_report(self, *, busy: bool = False) -> Dict[str, Any]:
        positions = await self.position_manager.get_all_positions()
        reservations = await self.position_manager.get_pending_orders()
        pending = list(self.pending_client_order_ids)
        busy = busy or bool(self._background_tasks) or bool(self._entry_submissions)
        return {
            'safe_to_disconnect': not (busy or positions or reservations or pending),
            'busy': busy,
            'positions': positions,
            'pending_order_ids': pending,
            'reserved_orders': len(reservations),
        }

    async def emergency_stop(self, timeout: float = 10.0) -> Dict[str, Any]:
        """Enter exit-only mode and stop only when exposure is fully resolved.

        Never flush fresh entries, cancel an in-flight HTTP task, or erase
        uncertain order state. If risk remains, callers MUST keep the exit
        monitor, event loop and exchange stream alive and retry this method.
        """
        self.block_new_entries()
        await self._discard_queued_entries()
        for queue, name in ((self.order_queue, 'order_worker_task'),
                            (self.exit_queue, 'exit_worker_task')):
            worker = getattr(self, name, None)
            if queue is not None and not queue.empty() and (worker is None or worker.done()):
                # A stopped/missing worker must still be able to execute queued exits.
                self.running = True
                setattr(self, name, asyncio.create_task(self._order_worker_loop(queue)))
        try:
            # Timeout cancels only the join waiter, never the submitting worker.
            await asyncio.wait_for(
                asyncio.gather(*(queue.join() for queue in self._order_queues())), timeout=timeout,
            )
        except asyncio.TimeoutError:
            return await self._shutdown_risk_report(busy=True)

        if self._active_batch_flush is not None:
            batch_task = self.batch_task
            if batch_task is not None:
                _, pending = await asyncio.wait({batch_task}, timeout=timeout)
                if pending:
                    return await self._shutdown_risk_report(busy=True)

        # Client-queued exits predate the barrier; process them via the existing
        # batch result handler, not an untracked final flush.
        client = self.kalshi_client
        if self.use_batch and client is not None and getattr(client, 'order_queue', []):
            # Entries have been discarded. Let one tracked flush handle exits.
            await self._flush_shutdown_exits()

        for client_order_id in list(self.pending_client_order_ids):
            metadata = self.trade_metadata.get(client_order_id)
            if not metadata:
                # Unknown intent cannot be declared safe by dropping its ID.
                continue
            if not metadata.get('order_id'):
                await self._resolve_unknown_submission(client_order_id, metadata)
            if metadata.get('terminal_status'):
                await self._reconcile_terminal_order(client_order_id)
            elif metadata.get('order_id'):
                await self._cancel_timed_out_order(client_order_id, metadata)

        tasks = set(self._background_tasks)
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=timeout)
            if pending:
                return await self._shutdown_risk_report(busy=True)
            # Let done callbacks remove completed tasks from the tracking set.
            await asyncio.sleep(0)
        report = await self._shutdown_risk_report()
        if not report['safe_to_disconnect']:
            logger.warning("Shutdown remains exit-only: %d positions, %d pending orders",
                           len(report['positions']), len(report['pending_order_ids']))
            return report

        self._stopped = True
        self.running = False
        for name in (
            'order_worker_task', 'exit_worker_task', 'cleanup_task', 'batch_task',
            'reconciliation_task', 'quality_monitor_task', 'retention_task',
        ):
            task = getattr(self, name, None)
            if task and task is not asyncio.current_task():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        await self._quality_engine().close()
        logger.info("Trade executor stopped with no unresolved exposure")
        return report

    async def _flush_shutdown_exits(self):
        """Move definitely unsent client-batch exits to the tracked worker queue."""
        client = self.kalshi_client
        async with client.order_queue_lock:
            queued = client.order_queue[:]
            client.order_queue.clear()
        for params in queued:
            client_order_id = params['client_order_id']
            metadata = self.trade_metadata.get(client_order_id)
            if params.get('action') != 'sell':
                await self._discard_unsent_order(client_order_id, reason="engine_stopped")
            elif metadata:
                # Exit-only _process_order bypasses client batching.
                await self._process_order({**metadata, 'size': params['count']})

    def get_execution_quality_summary(self) -> Dict[str, Any]:
        """Return the rolling execution-quality diagnostic snapshot."""
        return self._quality_engine().snapshot()
    
    async def stop(self):
        """Stop safely; a false safe_to_disconnect result requires continued tracking."""
        if self.read_only:
            self.running = False
            if self.reconciliation_task:
                self.reconciliation_task.cancel()
                try:
                    await self.reconciliation_task
                except asyncio.CancelledError:
                    pass
            self._stopped = True
            return {"safe_to_disconnect": True, "positions": [], "pending_order_ids": [], "busy": False}
        return await self.emergency_stop()
