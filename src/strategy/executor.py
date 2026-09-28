"""Trade execution logic using official Kalshi async SDK with batch operations."""

import asyncio
import uuid
import time
import logging
from datetime import datetime, timezone, timedelta
from decimal import Decimal, InvalidOperation
from typing import Optional, List, Dict, Any, Tuple
from ..kalshi.async_client import KalshiAsyncClient
from .position_manager import PositionManager
from ..utils.logger import get_logger
from ..utils.metrics_tracker import MetricsTracker
from .hard_risk import HardRiskController, HardRiskLimits
from .execution_quality import ExecutionQualityConfig, ExecutionQualityEngine

logger = get_logger(__name__)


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


class TradeExecutor:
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
        simulate_fills: Optional[bool] = None,
        submission_guard=None,
        event_recorder=None,
        execution_quality: Optional[ExecutionQualityEngine] = None,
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
        self.use_batch = use_batch
        self.read_only = read_only
        self.simulate_fills = not submissions_enabled if simulate_fills is None else simulate_fills
        self.submission_guard = submission_guard
        self.event_recorder = event_recorder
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
        
        # Order queue buffer (prevents WebSocket blocking)
        self.order_queue = asyncio.Queue(maxsize=max_queue_size)
        self.order_worker_task = None
        self.cleanup_task = None
        self.reconciliation_task = None
        self.quality_monitor_task = None
        
        # Batch processing
        self.batch_flush_interval = 1.0  # Flush every second
        self.batch_task = None
        self.running = False
        self._entries_blocked = False
        self._operator_paused = False
        self._entry_block_reason: Optional[str] = None
        self._order_group_triggered = False
        self._stopped = False
        self._active_batch_flush = None
        self._background_tasks = set()
        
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
        from collections import deque
        self.order_ack_latencies_ms = deque(maxlen=1000)
        self.order_rejection_times = deque(maxlen=1000)
        self.hard_risk = HardRiskController(HardRiskLimits(
            max_open_order_notional=Decimal(str(self._config_value("EFFECTIVE_MAX_OPEN_ORDER_NOTIONAL", 500))),
            max_open_order_count=int(self._config_value("EFFECTIVE_MAX_OPEN_ORDER_COUNT", 10)),
            max_contracts_per_minute=int(self._config_value("EFFECTIVE_MAX_CONTRACTS_PER_MINUTE", 250)),
            max_turnover=Decimal(str(self._config_value("EFFECTIVE_MAX_TURNOVER_DOLLARS", 5000))),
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
        self.order_rejection_count = getattr(self, 'order_rejection_count', 0) + 1
        rejection_times = getattr(self, 'order_rejection_times', None)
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
        engine = getattr(self, "execution_quality", None)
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
                active = [
                    metadata for metadata in self.trade_metadata.values()
                    if metadata.get("order_id") and not metadata.get("terminal_status")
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
        
    def _order_group_is_triggered(self, state: Dict[str, Any]) -> bool:
        """Interpret order-group state while containing a Kalshi demo mismatch.

        Production follows the documented fail-closed meaning of
        ``is_auto_cancel_enabled``. Kalshi demo currently returns ``false`` for
        a freshly created group and still returns it after a successful reset,
        so that field cannot distinguish active from triggered there.
        """
        if state.get("is_auto_cancel_enabled"):
            return False
        base_url = str(getattr(self.kalshi_client, "base_url", "")).lower()
        if "demo" not in base_url:
            return True
        if not getattr(self, "_demo_order_group_status_warned", False):
            logger.warning(
                "Kalshi demo reports is_auto_cancel_enabled=false for an active "
                "order group; retaining the configured limit but relying on "
                "exchange rejection if the demo group is triggered"
            )
            self._demo_order_group_status_warned = True
        return False

    async def start(self):
        """Start executor background tasks from inside a running event loop."""
        if getattr(self, '_stopped', False):
            raise RuntimeError("Cannot restart an executor after emergency shutdown; reconcile a new instance")
        if self.running:
            logger.warning("Trade executor already running")
            return

        if getattr(self, "read_only", False):
            self._entries_blocked = True
            self._entry_block_reason = "read_only_standby"
            if hasattr(self.kalshi_client, "block_new_entries"):
                self.kalshi_client.block_new_entries()
            positions_response = await self.kalshi_client.get_positions()
            orders_response = await self.kalshi_client.get_orders(status="open")
            normalized_positions = self._normalize_exchange_positions(positions_response)
            position_sides = {row["ticker"]: row["side"] for row in normalized_positions}
            normalized_orders = [
                parsed for raw in orders_response.get("orders", [])
                if (parsed := self._extract_open_exchange_order(raw, position_sides))
            ]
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
        if not hasattr(self, "hard_risk"):
            self.hard_risk = HardRiskController(HardRiskLimits(
                max_open_order_notional=Decimal(str(self._config_value("EFFECTIVE_MAX_OPEN_ORDER_NOTIONAL", 500))),
                max_open_order_count=int(self._config_value("EFFECTIVE_MAX_OPEN_ORDER_COUNT", 10)),
                max_contracts_per_minute=int(self._config_value("EFFECTIVE_MAX_CONTRACTS_PER_MINUTE", 250)),
                max_turnover=Decimal(str(self._config_value("EFFECTIVE_MAX_TURNOVER_DOLLARS", 5000))),
                turnover_window_seconds=float(self._config_value("TURNOVER_WINDOW_SECONDS", 86400)),
            ))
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
        if self.submissions_enabled and hasattr(self.kalshi_client, "get_order_group"):
            group_state = await self.kalshi_client.get_order_group()
            configured_limit = Decimal(str(self._config_value(
                "KALSHI_ORDER_GROUP_CONTRACT_LIMIT", 100
            )))
            actual_limit = Decimal(str(group_state.get("contracts_limit_fp") or 0))
            if self._order_group_is_triggered(group_state):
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
        self.cleanup_task = asyncio.create_task(self._cleanup_expired_orders_loop())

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

    @staticmethod
    def _extract_exchange_position(position: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Normalize held exposure, rejecting rows we cannot manage safely.

        Current SDK positions use signed ``position_fp`` and the held cost in
        ``market_exposure_dollars``. Only a verified flat row may be skipped;
        malformed or fractional holdings must stop startup, not disappear.
        """
        legacy_fields = {'position', 'yes_position', 'no_position', 'avg_entry_price', 'market_ticker'}
        present_legacy_fields = sorted(legacy_fields.intersection(position))
        if present_legacy_fields:
            raise RuntimeError(
                "Cannot reconcile position: unsupported legacy field(s): "
                + ", ".join(present_legacy_fields)
            )
        ticker = position.get('ticker')

        def number(value: Any, field: str) -> Decimal:
            try:
                parsed = Decimal(str(value))
            except (InvalidOperation, ValueError):
                raise RuntimeError(f"Cannot reconcile position {ticker!r}: invalid {field}") from None
            if not parsed.is_finite():
                raise RuntimeError(f"Cannot reconcile position {ticker!r}: non-finite {field}")
            return parsed

        if 'position_fp' not in position:
            raise RuntimeError(f"Cannot reconcile position {ticker!r}: missing quantity")
        signed = number(position['position_fp'], 'position_fp')

        if 'market_exposure_dollars' not in position:
            raise RuntimeError(f"Cannot reconcile position {ticker!r}: missing market_exposure_dollars")
        exposure = number(position['market_exposure_dollars'], 'market_exposure_dollars')
        if exposure < 0:
            raise RuntimeError(f"Cannot reconcile position {ticker!r}: negative exposure")
        if signed == 0:
            if exposure:
                raise RuntimeError(f"Cannot reconcile position {ticker!r}: flat quantity with nonzero exposure")
            return None
        if not isinstance(ticker, str) or not ticker.strip():
            raise RuntimeError("Cannot reconcile nonzero position: missing ticker")
        if signed != signed.to_integral_value():
            raise RuntimeError(f"Cannot reconcile position {ticker!r}: fractional contracts are unsupported")

        side = "yes" if signed > 0 else "no"
        size = int(abs(signed))
        # Both YES and NO exposure is the cost of the held contract, not the
        # complementary YES-book price. Preserve fractional cents.
        entry_price_decimal = exposure * 100 / size
        if not 0 < entry_price_decimal <= 100:
            raise RuntimeError(f"Cannot reconcile position {ticker!r}: entry price must be in (0, 100] cents")
        entry_price = float(entry_price_decimal)

        # Portfolio rows generally expose only the last update, not the true
        # opening time. Use it as the latest possible entry time when present;
        # if no timestamp exists, recover conservatively as already aged so a
        # restart cannot grant the position a fresh maximum-hold window.
        entry_timestamp = TradeExecutor._order_timestamp_seconds(
            position,
            fallback=0.0,
        )
        entry_time = datetime.fromtimestamp(entry_timestamp, timezone.utc)

        return {
            'ticker': ticker,
            'side': side,
            'size': size,
            'entry_price': entry_price,
            # Carry held cost losslessly into PositionManager; a repeating
            # average converted to float is only a display value.
            'total_cost_cents': str(exposure * 100),
            'entry_edge': 0.0,
            'entry_time': entry_time,
            'realized_pnl': 0.0,
            'client_order_id': None
        }

    @classmethod
    def _normalize_exchange_positions(cls, response: Any) -> List[Dict[str, Any]]:
        """Validate the complete snapshot before replacing any local state."""
        if not isinstance(response, dict) or not isinstance(response.get('positions'), list):
            raise RuntimeError("Cannot reconcile positions: missing or invalid positions list")
        normalized = []
        seen_tickers = set()
        for raw in response['positions']:
            if not isinstance(raw, dict):
                raise RuntimeError("Cannot reconcile positions: invalid position row")
            parsed = cls._extract_exchange_position(raw)
            if parsed:
                if parsed['ticker'] in seen_tickers:
                    raise RuntimeError(f"Cannot reconcile duplicate position for {parsed['ticker']}")
                seen_tickers.add(parsed['ticker'])
                normalized.append(parsed)
        return normalized

    @staticmethod
    def _first_present(payload: Dict[str, Any], keys: List[str]) -> Any:
        """Return the first non-empty value from a payload."""
        for key in keys:
            if key in payload and payload.get(key) not in (None, ""):
                return payload.get(key)
        return None

    @staticmethod
    def _order_timestamp_seconds(
        order: Dict[str, Any],
        *,
        fallback: Optional[float] = None,
    ) -> float:
        """Best-effort conversion of exchange order timestamps to epoch seconds."""
        raw = TradeExecutor._first_present(
            order,
            [
                "created_time", "created_at", "opened_at", "entry_time",
                "last_updated_ts", "updated_time", "updated_at", "ts_ms", "ts",
            ]
        )
        if raw is None:
            return time.time() if fallback is None else fallback

        try:
            numeric = float(raw)
            if numeric > 1_000_000_000_000:
                return numeric / 1000
            return numeric
        except (TypeError, ValueError):
            pass

        if isinstance(raw, str):
            try:
                return datetime.fromisoformat(raw.replace("Z", "+00:00")).timestamp()
            except ValueError:
                return time.time() if fallback is None else fallback

        return time.time() if fallback is None else fallback

    @staticmethod
    def _is_open_order_status(status: Any) -> bool:
        """Return whether an exchange order status represents live risk."""
        if status is None:
            return True

        normalized = str(status).strip().lower().replace("-", "_")
        if not normalized:
            return True

        return normalized in {
            "open",
            "resting",
            "pending",
            "accepted",
            "partially_filled",
            "partially_executed",
            "working",
            "unfilled",
        }

    def _extract_order_price(self, order: Dict[str, Any], side: str) -> Optional[int]:
        """Extract a limit price in cents for a reconciled open order."""
        side_keys = (
            [f"{side}_price_dollars", f"{side}_price_dollars_fp", f"{side}_price"]
            if side in ("yes", "no")
            else []
        )
        fallback_keys = [
            "price_dollars",
            "price_dollars_fp",
            "limit_price_dollars",
            "limit_price_dollars_fp",
            "limit_price",
            "price",
            "yes_price_dollars",
            "yes_price_dollars_fp",
            "no_price_dollars",
            "no_price_dollars_fp",
            "yes_price",
            "no_price",
        ]

        for key in side_keys + fallback_keys:
            if key in order and order.get(key) is not None:
                price = self._price_to_cents(order.get(key))
                if price is not None:
                    return self._contract_price_from_reported_key(price, key, side)
        return None

    def _extract_order_remaining_size(self, order: Dict[str, Any]) -> int:
        """Extract remaining open size for a reconciled order."""
        remaining = self._first_present(
            order,
            [
                "remaining_count",
                "remaining_count_fp",
                "unfilled_count",
                "unfilled_count_fp",
                "open_count",
                "open_count_fp",
            ]
        )
        if remaining is not None:
            return self._contracts_from_fp(remaining)

        total = self._first_present(order, ["count", "count_fp", "quantity", "quantity_fp"])
        filled = self._first_present(
            order,
            ["filled_count", "filled_count_fp", "executed_count", "executed_count_fp"]
        )
        total_size = self._contracts_from_fp(total)
        filled_size = self._contracts_from_fp(filled) if filled is not None else 0
        return max(total_size - filled_size, 0)

    def _infer_reconciled_order_intent(
        self,
        order: Dict[str, Any],
        position_sides: Dict[str, str]
    ) -> Tuple[Optional[str], Optional[str]]:
        """
        Infer local side/action for an open order from canonical Kalshi fields.

        Canonical order direction collapses entry and exit pairs. Current
        exchange positions disambiguate exits after restart: an order whose
        canonical direction is opposite an existing position is treated as a
        pending close. Otherwise the order is tracked as a conservative entry.
        """
        ticker = order.get('ticker') or order.get('market_ticker')
        held_side = position_sides.get(str(ticker)) if ticker else None
        outcome_side = self._canonical_outcome_side(order.get('outcome_side'))
        book_side = self._canonical_book_side(order.get('book_side'))

        # YES + BID = buying YES (or selling NO position)
        if outcome_side == "yes" and book_side == "bid":
            if held_side == "no":
                return "no", "sell"
            return "yes", "buy"

        # YES + ASK = selling YES (or buying NO)
        if outcome_side == "yes" and book_side == "ask":
            if held_side == "yes":
                return "yes", "sell"
            return "no", "buy"

        # NO + BID is accepted defensively for feeds that report the inverse
        # book side. Prefer closing an existing YES position over opening NO.
        if outcome_side == "no" and book_side == "bid":
            if held_side == "yes":
                return "yes", "sell"
            return "no", "buy"

        # NO + ASK = buying NO (or selling YES position)
        if outcome_side == "no" and book_side == "ask":
            if held_side == "yes":
                return "yes", "sell"
            return "no", "buy"

        return None, None

    def _extract_open_exchange_order(
        self,
        order: Dict[str, Any],
        position_sides: Dict[str, str]
    ) -> Optional[Dict[str, Any]]:
        """Normalize an open Kalshi order into local pending-order metadata."""
        ticker = order.get('ticker') or order.get('market_ticker')
        order_id = order.get('order_id') or order.get('id')
        status = order.get('status') or order.get('state')

        if not ticker or not self._is_open_order_status(status):
            return None

        side, action = self._infer_reconciled_order_intent(order, position_sides)
        if side not in ("yes", "no") or action not in ("buy", "sell"):
            logger.warning(f"Skipping open order with ambiguous direction during reconciliation: {order}")
            return None

        price = self._extract_order_price(order, side)
        size = self._extract_order_remaining_size(order)
        if price is None or size <= 0:
            logger.warning(f"Skipping open order with unusable price/size during reconciliation: {order}")
            return None

        client_order_id = order.get('client_order_id') or (
            f"reconciled-{order_id}" if order_id else f"reconciled-{uuid.uuid4()}"
        )
        accepted_at = self._order_timestamp_seconds(order)

        return {
            'client_order_id': str(client_order_id),
            'order_id': str(order_id) if order_id else None,
            'ticker': str(ticker),
            'side': side,
            'action': action,
            'price': price,
            'quantity': size,
            'edge': 0.0,
            'pinnacle_price': 0.0,
            'kalshi_price': price / 100,
            'filled_size': 0,
            'fees_paid': 0.0,
            'exit_monitor': None,
            'close_reason': 'reconciled_exit' if action == "sell" else None,
            'accepted_at': accepted_at,
            'status': str(status or "open").lower(),
            'reconciled_from_exchange': True,
            # Portfolio reconciliation already includes these historical fills.
            'reconciled_fill_count': self._terminal_fill_count(order) or 0,
        }

    async def reconcile_state(self) -> Dict[str, Any]:
        """
        Verify ledger-restored state against Kalshi before workers start.

        Uncommitted recent fills are replayed into SQL first. Kalshi positions
        must then match the ledger exactly; discrepancies stop startup.
        """
        if not self.submissions_enabled:
            self.last_reconciliation = {
                'timestamp': datetime.now(),
                'positions': 0,
                'open_orders': 0,
                'recent_fills': 0,
                'balance': None,
                'submissions_enabled': False,
            }
            return self.last_reconciliation

        required_methods = ("get_orders", "get_positions", "get_fills", "get_balance")
        missing = [
            name for name in required_methods
            if not hasattr(self.kalshi_client, name)
        ]
        if missing:
            raise RuntimeError(
                "Kalshi client is missing reconciliation method(s): "
                + ", ".join(missing)
            )

        try:
            orders_task = asyncio.create_task(self.kalshi_client.get_orders(status="open"))
            positions_task = asyncio.create_task(self.kalshi_client.get_positions())
            fills_task = asyncio.create_task(self.kalshi_client.get_fills(limit=100))
            balance_task = asyncio.create_task(self.kalshi_client.get_balance())
            orders_response, positions_response, fills_response, balance_response = await asyncio.gather(
                orders_task,
                positions_task,
                fills_task,
                balance_task,
            )
        except Exception as e:
            logger.error(f"Failed to fetch Kalshi startup reconciliation snapshot: {e}", exc_info=True)
            raise

        normalized_positions = self._normalize_exchange_positions(positions_response)

        position_sides = {
            position['ticker']: position['side']
            for position in normalized_positions
        }

        raw_orders = (
            orders_response.get('orders', [])
            if isinstance(orders_response, dict)
            else []
        )
        reconciled_orders = []
        for raw in raw_orders:
            if not isinstance(raw, dict):
                continue
            parsed = self._extract_open_exchange_order(raw, position_sides)
            if parsed:
                reconciled_orders.append(parsed)

        raw_fills = (
            fills_response.get('fills', [])
            if isinstance(fills_response, dict)
            else []
        )

        # Complete fills that reached Kalshi but crashed before the local SQL
        # commit. Replay against the ledger-restored state *before* adopting
        # the exchange position snapshot, otherwise the fill would be applied
        # twice locally.
        def fill_timestamp(raw):
            payload = self._message_payload(raw) if isinstance(raw, dict) else {}
            return payload.get('ts_ms') or payload.get('ts') or payload.get('created_time') or 0

        for raw_fill in sorted(
            (raw for raw in raw_fills if isinstance(raw, dict)), key=fill_timestamp
        ):
            payload = self._message_payload(raw_fill)
            fill_key = self._extract_fill_key(payload)
            if fill_key in self.processed_fill_ids:
                continue
            fill_metadata = self._find_fill_metadata(payload)
            if fill_metadata:
                await self._apply_fill_update(raw_fill, fill_metadata)

        local_positions = await self.position_manager.get_all_positions(
            include_cost_basis=True
        )
        local_by_key = {
            (row['ticker'], row['side']): int(row['size'])
            for row in local_positions
        }
        exchange_by_key = {
            (row['ticker'], row['side']): int(row['size'])
            for row in normalized_positions
        }
        if local_by_key != exchange_by_key:
            discrepancies = [{
                'kind': 'position_quantity_mismatch',
                'entity_key': f"{ticker}:{side}",
                'ledger_size': local_by_key.get((ticker, side), 0),
                'exchange_size': exchange_by_key.get((ticker, side), 0),
            } for ticker, side in sorted(set(local_by_key) | set(exchange_by_key))
            if local_by_key.get((ticker, side), 0) != exchange_by_key.get((ticker, side), 0)]
            summary = {
                'timestamp': datetime.now(), 'status': 'discrepancy',
                'positions': len(normalized_positions), 'open_orders': len(reconciled_orders),
                'recent_fills': len(raw_fills), 'submissions_enabled': True,
            }
            await self.ledger.record_reconciliation(summary, discrepancies)
            raise RuntimeError(
                "Ledger/exchange position mismatch remains after recent-fill replay; "
                "startup stopped before trading"
            )

        self.account_balance = balance_response if isinstance(balance_response, dict) else None

        if hasattr(self.position_manager, "replace_positions"):
            await self.position_manager.replace_positions(normalized_positions)
        if hasattr(self.position_manager, "replace_pending_orders"):
            await self.position_manager.replace_pending_orders(reconciled_orders)

        # Notify exit monitor of reconciled state
        if hasattr(self.position_manager, 'exit_monitor') and self.position_manager.exit_monitor:
            exit_monitor = self.position_manager.exit_monitor
            if hasattr(exit_monitor, 'register_reconciled_state'):
                exit_monitor.register_reconciled_state(
                    positions=normalized_positions,
                    pending_orders=reconciled_orders
                )

        async with self.pending_lock:
            self.pending_client_order_ids.clear()
            for order in reconciled_orders:
                self.pending_client_order_ids[order['client_order_id']] = (
                    order.get('accepted_at') or time.time(),
                    0
                )

        self.trade_metadata.clear()
        self.order_metadata_by_order_id.clear()
        self.unmatched_fills_by_order_id.clear()
        self.unmatched_fill_ids.clear()
        self._fill_effect_states.clear()

        for order in reconciled_orders:
            client_order_id = order['client_order_id']
            metadata = order.copy()
            # Restore exit_monitor reference for reconciled exit orders so terminal
            # order cleanup can properly clear pending_exit_orders tracking
            if order.get('action') == "sell" and hasattr(self.position_manager, 'exit_monitor'):
                metadata['exit_monitor'] = self.position_manager.exit_monitor
            self._store_order_metadata(client_order_id, metadata)
            order_id = order.get('order_id')
            if order_id:
                self.order_metadata_by_order_id[order_id] = self.trade_metadata[client_order_id]

        # With a ledger, only committed fills are duplicates. Merely appearing
        # in a recent-fills response does not prove local effects committed.
        seeded_fills = 0
        self.last_reconciliation = {
            'timestamp': datetime.now(),
            'positions': len(normalized_positions),
            'open_orders': len(reconciled_orders),
            'recent_fills': seeded_fills,
            'balance': self.account_balance,
            'submissions_enabled': True,
        }
        await self._persist_runtime_state(
            [self.trade_metadata[order['client_order_id']] for order in reconciled_orders],
        )
        await self.ledger.record_reconciliation(self.last_reconciliation)

        logger.info(
            "Startup reconciliation complete: "
            f"{len(normalized_positions)} positions, "
            f"{len(reconciled_orders)} open orders, "
            f"{seeded_fills} recent fills, "
            f"balance={'available' if self.account_balance is not None else 'missing'}"
        )
        return self.last_reconciliation

    @classmethod
    def _event_timestamp_seconds(cls, update: Dict[str, Any]) -> float:
        """Extract a user-event time without substituting the current time."""
        payload = cls._message_payload(update) if isinstance(update, dict) else {}
        raw = cls._first_present(payload, [
            "ts_ms", "ts", "created_time", "updated_time", "updated_at",
            "last_updated_ts",
        ])
        if raw is None:
            return 0.0
        try:
            numeric = float(raw)
            return numeric / 1000 if numeric > 1_000_000_000_000 else numeric
        except (TypeError, ValueError):
            pass
        if isinstance(raw, str):
            try:
                return datetime.fromisoformat(raw.replace("Z", "+00:00")).timestamp()
            except ValueError:
                return 0.0
        return 0.0

    def _observe_user_event(self, update: Dict[str, Any]) -> None:
        """Advance the watermark that REST reconciliation must catch up to."""
        event_ts = self._event_timestamp_seconds(update) or time.time()
        self._latest_user_event_ts = max(
            getattr(self, '_latest_user_event_ts', 0.0), event_ts
        )

    @staticmethod
    def _parse_user_data_timestamp(response: Any) -> float:
        if not isinstance(response, dict):
            raise RuntimeError("Invalid user-data timestamp response")
        raw = response.get("as_of_time")
        if not isinstance(raw, str) or not raw.strip():
            raise RuntimeError("User-data timestamp response has no as_of_time")
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError as exc:
            raise RuntimeError("User-data timestamp response is malformed") from exc
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.timestamp()

    async def _await_user_data_catchup(self, required_timestamp: float) -> Tuple[float, bool]:
        """Poll Kalshi's REST watermark until it includes known user events."""
        deadline = time.monotonic() + max(self.reconciliation_lag_timeout_seconds, 0.0)
        latest_as_of = 0.0
        while True:
            response = await self.kalshi_client.get_user_data_timestamp()
            latest_as_of = self._parse_user_data_timestamp(response)
            if required_timestamp <= 0 or latest_as_of >= required_timestamp:
                return latest_as_of, True
            if time.monotonic() >= deadline:
                return latest_as_of, False
            await asyncio.sleep(max(self.reconciliation_lag_poll_seconds, 0.01))

    async def _fetch_reconciliation_snapshot(self) -> Dict[str, Any]:
        """Fetch one lag-qualified view of every user-data endpoint."""
        required = self._latest_user_event_ts
        as_of, caught_up = await self._await_user_data_catchup(required)
        orders_task = asyncio.create_task(self.kalshi_client.get_orders(status="open"))
        positions_task = asyncio.create_task(self.kalshi_client.get_positions())
        fills_task = asyncio.create_task(
            self.kalshi_client.get_fills(limit=self.reconciliation_fill_limit)
        )
        balance_task = asyncio.create_task(self.kalshi_client.get_balance())
        orders, positions, fills, balance = await asyncio.gather(
            orders_task, positions_task, fills_task, balance_task
        )
        # A WebSocket event arriving during the REST reads makes this snapshot
        # non-authoritative even if the earlier watermark was caught up.
        caught_up = caught_up and self._latest_user_event_ts <= as_of
        return {
            "orders": orders,
            "positions": positions,
            "fills": fills,
            "balance": balance,
            "required_timestamp": required,
            "as_of_timestamp": as_of,
            "caught_up": caught_up,
        }

    def _alert_unsafe_reconciliation(self, summary: Dict[str, Any]) -> None:
        """Enter exit-only mode and notify registered operator integrations."""
        self.block_new_entries()
        logger.critical(
            "Unsafe ledger/exchange divergence; new entries blocked: %s",
            summary.get("discrepancies"),
        )
        for callback in self.reconciliation_alert_callbacks:
            try:
                result = callback(summary)
                if asyncio.iscoroutine(result):
                    task = asyncio.create_task(result)
                    self._track_background_task(task)
            except Exception:
                logger.exception("Reconciliation operator alert callback failed")

    def _account_equity_summary(
        self, balance: Any, local_positions: List[Dict[str, Any]]
    ) -> Tuple[Dict[str, Any], Optional[Dict[str, Any]]]:
        """Reconcile cash plus marked holdings to the account equity fields."""
        if not isinstance(balance, dict):
            return {}, {
                "kind": "invalid_account_equity", "entity_key": "account",
                "reason": "balance response is not an object",
            }
        try:
            cash = Decimal(str(balance["balance"]))
            portfolio_value = Decimal(str(balance["portfolio_value"]))
        except (KeyError, InvalidOperation, ValueError):
            return {}, {
                "kind": "invalid_account_equity", "entity_key": "account",
                "reason": "balance or portfolio_value is missing or invalid",
            }
        if not cash.is_finite() or not portfolio_value.is_finite() or cash < 0 or portfolio_value < 0:
            return {}, {
                "kind": "invalid_account_equity", "entity_key": "account",
                "reason": "account values must be finite and non-negative",
            }

        max_contract_value = Decimal(sum(int(row["size"]) for row in local_positions) * 100)
        equity = cash + portfolio_value
        summary = {
            "cash_cents": str(cash),
            "marked_exposure_cents": str(portfolio_value),
            "account_equity_cents": str(equity),
            "max_contract_value_cents": str(max_contract_value),
        }
        if portfolio_value > max_contract_value:
            return summary, {
                "kind": "account_equity_out_of_bounds", "entity_key": "account",
                "portfolio_value_cents": str(portfolio_value),
                "max_contract_value_cents": str(max_contract_value),
            }
        return summary, None

    async def run_continuous_reconciliation_once(self) -> Dict[str, Any]:
        """Run one live reconciliation cycle and durably classify its result."""
        required_methods = (
            "get_orders", "get_positions", "get_fills", "get_balance",
            "get_user_data_timestamp",
        )
        missing = [name for name in required_methods if not hasattr(self.kalshi_client, name)]
        if missing:
            raise RuntimeError(
                "Kalshi client is missing continuous reconciliation method(s): "
                + ", ".join(missing)
            )

        snapshot = await self._fetch_reconciliation_snapshot()
        normalized_positions = self._normalize_exchange_positions(snapshot["positions"])
        position_sides = {row["ticker"]: row["side"] for row in normalized_positions}
        raw_orders = snapshot["orders"].get("orders", []) if isinstance(snapshot["orders"], dict) else []
        raw_fills = snapshot["fills"].get("fills", []) if isinstance(snapshot["fills"], dict) else []
        discrepancies: List[Dict[str, Any]] = []
        repaired_fill_ids = []

        if self.submissions_enabled and hasattr(self.kalshi_client, "get_order_group"):
            group_state = await self.kalshi_client.get_order_group()
            if self._order_group_is_triggered(group_state):
                self._order_group_triggered = True
                discrepancies.append({
                    "kind": "order_group_triggered",
                    "entity_key": group_state.get("order_group_id"),
                    "classification": "unsafe_divergence",
                })

        reconciled_orders = []
        malformed_open_orders = 0
        for raw in raw_orders:
            parsed = self._extract_open_exchange_order(raw, position_sides) if isinstance(raw, dict) else None
            if parsed:
                reconciled_orders.append(parsed)
            else:
                malformed_open_orders += 1

        ledger_state = await self.ledger.load_runtime_state()
        ledger_orders = {
            str(row["client_order_id"]): row
            for row in ledger_state.get("orders", [])
            if row.get("client_order_id")
        }
        ledger_orders_by_exchange = {
            str(row["order_id"]): row
            for row in ledger_orders.values()
            if row.get("order_id")
        }

        def fill_sort_key(raw: Dict[str, Any]) -> float:
            return self._event_timestamp_seconds(raw)

        # REST fills that are absent locally are recoverable only when their
        # original durable order intent still exists.
        for raw_fill in sorted(
            (row for row in raw_fills if isinstance(row, dict)), key=fill_sort_key
        ):
            payload = self._message_payload(raw_fill)
            fill_id = self._extract_fill_key(payload)
            if fill_id in ledger_state.get("processed_fill_ids", set()):
                continue
            metadata = self._find_fill_metadata(payload)
            if metadata is None:
                client_order_id = payload.get("client_order_id")
                if client_order_id:
                    metadata = ledger_orders.get(str(client_order_id))
                if metadata is None and payload.get("order_id"):
                    metadata = ledger_orders_by_exchange.get(str(payload["order_id"]))
            if metadata is None:
                discrepancies.append({
                    "kind": "unrecoverable_missing_fill",
                    "entity_key": fill_id,
                    "classification": "unsafe_divergence",
                    "order_id": payload.get("order_id"),
                })
                continue
            client_order_id = str(metadata["client_order_id"])
            if client_order_id not in self.trade_metadata:
                self._store_order_metadata(client_order_id, metadata.copy())
            active_metadata = self.trade_metadata[client_order_id]
            order_id = payload.get("order_id") or active_metadata.get("order_id")
            if order_id:
                self.order_metadata_by_order_id[str(order_id)] = active_metadata
            try:
                await self._apply_fill_update(raw_fill, active_metadata)
            except Exception as exc:
                discrepancies.append({
                    "kind": "fill_repair_failed", "entity_key": fill_id,
                    "classification": "unsafe_divergence", "error": str(exc),
                })
            else:
                if fill_id in self.processed_fill_ids:
                    repaired_fill_ids.append(fill_id)
                    discrepancies.append({
                        "kind": "missing_fill_replayed", "entity_key": fill_id,
                        "classification": "recoverable_drift",
                    })

        ledger_state = await self.ledger.load_runtime_state()
        local_positions = await self.position_manager.get_all_positions(include_cost_basis=True)
        local_by_key = {
            (row["ticker"], row["side"]): int(row["size"])
            for row in local_positions
        }
        exchange_by_key = {
            (row["ticker"], row["side"]): int(row["size"])
            for row in normalized_positions
        }
        snapshot["caught_up"] = (
            snapshot["caught_up"]
            and getattr(self, '_latest_user_event_ts', 0.0) <= snapshot["as_of_timestamp"]
        )
        snapshot_classification = (
            "unsafe_divergence" if snapshot["caught_up"] else "expected_lag"
        )
        for ticker, side in sorted(set(local_by_key) | set(exchange_by_key)):
            local_size = local_by_key.get((ticker, side), 0)
            exchange_size = exchange_by_key.get((ticker, side), 0)
            if local_size != exchange_size:
                discrepancies.append({
                    "kind": "position_quantity_mismatch",
                    "entity_key": f"{ticker}:{side}",
                    "classification": snapshot_classification,
                    "ledger_size": local_size, "exchange_size": exchange_size,
                })

        if malformed_open_orders:
            discrepancies.append({
                "kind": "malformed_open_orders", "entity_key": "orders",
                "classification": snapshot_classification,
                "count": malformed_open_orders,
            })

        local_reservations = {
            str(row["client_order_id"]): row
            for row in ledger_state.get("reservations", [])
            if row.get("client_order_id")
        }
        durable_orders = {
            str(row["client_order_id"]): row
            for row in ledger_state.get("orders", [])
            if row.get("client_order_id")
        }
        exchange_orders = {
            str(row["client_order_id"]): row for row in reconciled_orders
        }
        for client_order_id, reservation in local_reservations.items():
            durable_order = durable_orders.get(client_order_id)
            if durable_order is None:
                discrepancies.append({
                    "kind": "orphan_capital_reservation", "entity_key": client_order_id,
                    "classification": "unsafe_divergence",
                })
                continue
            exchange_order = exchange_orders.get(client_order_id)
            unresolved_submission = not durable_order.get("order_id") and not durable_order.get("terminal_status")
            if exchange_order is None:
                submitted_at = self._order_timestamp_seconds(
                    durable_order,
                    fallback=self._order_timestamp_seconds(reservation, fallback=0.0),
                )
                unresolved_is_recent = (
                    unresolved_submission
                    and submitted_at > 0
                    and time.time() - submitted_at <= self.PENDING_ORDER_TIMEOUT_SECONDS
                )
                discrepancies.append({
                    "kind": "unresolved_submission" if unresolved_submission else "missing_exchange_order",
                    "entity_key": client_order_id,
                    "classification": (
                        "expected_lag"
                        if unresolved_is_recent or not snapshot["caught_up"]
                        else "unsafe_divergence"
                    ),
                    "ledger_quantity": int(reservation.get("size", 0)),
                })
                continue
            ledger_quantity = int(reservation.get("size", 0))
            exchange_quantity = int(exchange_order.get("quantity", 0))
            if ledger_quantity != exchange_quantity:
                discrepancies.append({
                    "kind": "pending_quantity_mismatch", "entity_key": client_order_id,
                    "classification": snapshot_classification,
                    "ledger_quantity": ledger_quantity,
                    "exchange_quantity": exchange_quantity,
                })
        for client_order_id, exchange_order in exchange_orders.items():
            if client_order_id not in local_reservations:
                discrepancies.append({
                    "kind": "exchange_order_without_reservation",
                    "entity_key": client_order_id,
                    "classification": snapshot_classification,
                    "exchange_quantity": int(exchange_order.get("quantity", 0)),
                })

        equity, equity_error = self._account_equity_summary(
            snapshot["balance"], local_positions
        )
        if equity_error:
            equity_error["classification"] = snapshot_classification
            discrepancies.append(equity_error)

        classifications = {row["classification"] for row in discrepancies}
        if "unsafe_divergence" in classifications:
            status = "unsafe_divergence"
        elif "recoverable_drift" in classifications:
            status = "recoverable_drift"
        elif "expected_lag" in classifications:
            status = "expected_lag"
        else:
            status = "completed"
        summary = {
            "timestamp": datetime.now(timezone.utc),
            "status": status,
            "positions": len(normalized_positions),
            "open_orders": len(reconciled_orders),
            "fills_checked": len(raw_fills),
            "fills_repaired": len(repaired_fill_ids),
            "user_data_as_of": datetime.fromtimestamp(
                snapshot["as_of_timestamp"], timezone.utc
            ).isoformat(),
            "required_user_data_time": (
                datetime.fromtimestamp(snapshot["required_timestamp"], timezone.utc).isoformat()
                if snapshot["required_timestamp"] > 0 else None
            ),
            "user_data_caught_up": snapshot["caught_up"],
            "equity": equity,
            "discrepancy_count": len(discrepancies),
            "discrepancies": discrepancies,
            "submissions_enabled": True,
        }
        self.account_balance = snapshot["balance"]
        self.last_reconciliation = summary
        await self.ledger.record_reconciliation(summary, discrepancies)
        if status == "unsafe_divergence":
            self._alert_unsafe_reconciliation(summary)
        return summary

    async def _continuous_reconciliation_loop(self) -> None:
        logger.info(
            "Started continuous reconciliation daemon (interval %.2fs)",
            self.reconciliation_interval_seconds,
        )
        while self.running:
            try:
                await asyncio.sleep(max(self.reconciliation_interval_seconds, 0.05))
                if not self.running:
                    break
                await self.run_continuous_reconciliation_once()
                self._reconciliation_failures = 0
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self._reconciliation_failures += 1
                logger.exception("Continuous reconciliation cycle failed")
                summary = {
                    "timestamp": datetime.now(timezone.utc),
                    "status": "reconciliation_error",
                    "consecutive_failures": self._reconciliation_failures,
                    "error": str(exc),
                    "submissions_enabled": True,
                }
                self.last_reconciliation = summary
                try:
                    await self.ledger.record_reconciliation(summary, [{
                        "kind": "reconciliation_cycle_error",
                        "entity_key": "daemon",
                        "classification": "unsafe_divergence" if (
                            self._reconciliation_failures >= self.reconciliation_max_failures
                        ) else "recoverable_drift",
                        "error": str(exc),
                    }])
                except Exception:
                    logger.exception("Could not persist reconciliation cycle failure")
                if self._reconciliation_failures >= self.reconciliation_max_failures:
                    self._alert_unsafe_reconciliation(summary)

    async def _standby_monitor_loop(self) -> None:
        """Refresh exchange state without writing or repairing the durable ledger."""
        while self.running and self.read_only:
            try:
                await asyncio.sleep(max(self.reconciliation_interval_seconds, 0.05))
                positions_response, orders_response, balance = await asyncio.gather(
                    self.kalshi_client.get_positions(),
                    self.kalshi_client.get_orders(status="open"),
                    self.kalshi_client.get_balance(),
                )
                positions = self._normalize_exchange_positions(positions_response)
                position_sides = {row["ticker"]: row["side"] for row in positions}
                orders = [
                    parsed for raw in orders_response.get("orders", [])
                    if (parsed := self._extract_open_exchange_order(raw, position_sides))
                ]
                await self.position_manager.replace_positions(positions)
                await self.position_manager.replace_pending_orders(orders)
                self.account_balance = balance
                self.last_reconciliation = {
                    "timestamp": datetime.now(timezone.utc),
                    "status": "standby_read_only", "positions": len(positions),
                    "open_orders": len(orders), "submissions_enabled": False,
                }
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.last_reconciliation = {
                    "timestamp": datetime.now(timezone.utc),
                    "status": "standby_error", "error": str(exc), "submissions_enabled": False,
                }
                logger.exception("Read-only standby refresh failed")
    
    async def execute_trade(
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
            sizing_edge: Raw fair-probability minus market-probability edge used
                exclusively for Kelly sizing. Required for buy orders.
            execution_context: Optional sport and event start-time metadata
            
        Returns:
            client_order_id if queued successfully, None if duplicate or queue full
        """
        # Generate UUID4 client_order_id if not provided. It also serves as the
        # stable strategy-decision ID for accepted and rejected attempts.
        if client_order_id is None:
            client_order_id = self._new_client_order_id()

        if action == "buy" and sizing_edge is None:
            raise ValueError("sizing_edge is required for buy orders")

        # Portfolio admission uses the same immutable context that is persisted
        # with the order and later copied onto fills/positions. The entry fee
        # is passed per contract so the fee budget sizes the order it actually
        # approves, not the requested size that other limits may reduce.
        risk_context = dict(execution_context or {})
        if action == "buy" and size > 0:
            risk_context.setdefault(
                "estimated_fee_per_contract",
                self._calculate_estimated_fill_fee(price, size, False) / size,
            )

        if getattr(self, "read_only", False):
            logger.info("Read-only standby observed order candidate %s; submission denied", client_order_id)
            return None

        if action == "buy" and getattr(self, "submission_guard", None) is not None:
            try:
                await self.submission_guard()
            except Exception as exc:
                self.block_new_entries("writer_lease_lost")
                logger.critical("Writer lease check failed; entries suspended: %s", exc)
                return None

        if getattr(self, '_stopped', False) or (
            action == 'buy' and (getattr(self, '_entries_blocked', False) or getattr(self, '_operator_paused', False))
        ):
            logger.warning("Order rejected during shutdown: %s %s", action, ticker)
            self._record_order_rejection()
            await self.ledger.record_decision(
                f"{client_order_id}:shutdown-rejected", "rejected", "shutdown_barrier",
                {"ticker": ticker, "side": side, "action": action, "price": price, "size": size},
            )
            return None

        if action == "buy" and hasattr(self, "hard_risk"):
            pending_orders = await self.position_manager.get_pending_orders()
            risk_reason = self.hard_risk.reject_reason(
                size=size, price_cents=price, pending_orders=pending_orders
            )
            if risk_reason:
                self._record_order_rejection()
                await self.ledger.record_decision(
                    f"{client_order_id}:hard-risk-rejected", "rejected", risk_reason,
                    {"ticker": ticker, "side": side, "action": action, "price": price, "size": size},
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
                        f"{client_order_id}:terminal-rejected", "rejected", "unreconciled_terminal_order", tracked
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
                        f"{client_order_id}:duplicate-rejected", "rejected", "duplicate_client_order_id", tracked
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

        approved_size = await self.position_manager.reserve_pending_order(
            client_order_id=client_order_id,
            ticker=ticker,
            side=side,
            action=action,
            size=size,
            price=price,
            edge=sizing_edge if action == "buy" else edge,
            max_pending_orders=self.max_concurrent_orders,
            max_pending_notional=float(self.hard_risk.limits.max_open_order_notional)
            if hasattr(self, "hard_risk") else None,
            risk_context=risk_context,
        )
        # Admission may have been suspended while waiting on the risk lock.
        if getattr(self, '_stopped', False) or (
            action == 'buy' and (getattr(self, '_entries_blocked', False) or getattr(self, '_operator_paused', False))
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
                f"{client_order_id}:risk-rejected", "rejected", "risk_limits", {
                    "ticker": ticker, "side": side, "action": action,
                    "requested_size": size, "price": price, "edge": edge,
                }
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
                price, size, False
            )
        
        # Reject before anything is persisted when the order cannot be queued.
        order_queue = getattr(self, 'order_queue', None)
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
            f"{'[SIMULATED] ' if not self.submissions_enabled else ''}Queueing trade: "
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
                    'filled_size': 0,
                    'fees_paid': 0.0
                }
            )
            await self._persist_runtime_state([self.trade_metadata[client_order_id]])
            await self.ledger.record_decision(
                f"{client_order_id}:accepted", "accepted", None, self.trade_metadata[client_order_id]
            )
        except Exception as exc:
            # Capacity, fencing, and database errors all leave an order that
            # will never be submitted; undo its reservation and any saved row.
            logger.error(f"Cannot track new order safely: {exc}")
            await self._abandon_admitted_order(
                client_order_id, "metadata-rejected", "order_tracking_failed", {"error": str(exc)},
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
        }
        
        # Put order in queue (non-blocking for WebSocket handler)
        try:
            self.order_queue.put_nowait(order_request)
            # Only log queue size if it's getting full (>50% capacity)
            if logger.isEnabledFor(logging.DEBUG) and self.order_queue.qsize() > self.order_queue.maxsize // 2:
                logger.debug(f"Order queued: {client_order_id} (queue size: {self.order_queue.qsize()})")
            return client_order_id
        except asyncio.QueueFull:
            # Another task filled the queue while this order was being saved.
            self._record_order_rejection()
            logger.error(
                f"Order queue full ({self.order_queue.maxsize} orders)! "
                f"Cannot queue order {client_order_id}. "
                f"This indicates the bot is overwhelmed with opportunities."
            )
            await self._abandon_admitted_order(
                client_order_id, "queue-rejected", "order_queue_full", order_request,
            )
            return None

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
        if client_order_id not in self.trade_metadata and len(self.trade_metadata) >= self._trade_metadata_max_size:
            raise RuntimeError("Trade metadata capacity reached; refusing to evict unreconciled order intent")

        self.trade_metadata[client_order_id] = metadata

    def set_replay_event(self, capture_session_id: str, sequence: int) -> None:
        self._replay_context = (capture_session_id, sequence)
        self._replay_order_counter = 0

    def _new_client_order_id(self) -> str:
        if getattr(self, "_replay_context", None):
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
        """Clear duplicate/pending tracking when available."""
        if not hasattr(self, 'pending_client_order_ids'):
            return
        if hasattr(self, 'pending_lock'):
            async with self.pending_lock:
                self.pending_client_order_ids.pop(client_order_id, None)
        else:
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
    def _message_payload(update: Dict[str, Any]) -> Dict[str, Any]:
        """Return nested Kalshi msg payload when present."""
        msg = update.get('msg')
        if isinstance(msg, dict):
            return msg
        order = update.get('order')
        if isinstance(order, dict):
            return order
        return update

    @staticmethod
    def _order_response_payload(response: Dict[str, Any]) -> Dict[str, Any]:
        """Return the order object from either nested or flat SDK responses."""
        if not isinstance(response, dict):
            return {}

        order = response.get('order')
        if isinstance(order, dict):
            return order

        return response

    @staticmethod
    def _contracts_from_fp(value: Any) -> int:
        """Convert Kalshi count_fp values like '278.00' to contract count."""
        try:
            return int(float(value))
        except (TypeError, ValueError):
            logger.warning(f"Invalid fill count value: {value!r}")
            return 0

    @staticmethod
    def _price_to_cents(value: Any) -> Optional[int]:
        """Convert dollar fixed-point strings or cent integers to cents."""
        if value is None:
            return None

        try:
            numeric = float(value)
        except (TypeError, ValueError):
            logger.warning(f"Invalid fill price value: {value!r}")
            return None

        if numeric <= 1:
            return int(round(numeric * 100))
        return int(round(numeric))

    @staticmethod
    def _contract_price_from_reported_key(price: int, key: str, side: str) -> int:
        """
        Convert exchange-reported prices into local YES/NO contract space.

        Kalshi V2 generic order/fill prices are quoted on the YES book. Explicit
        yes_price* and no_price* fields are already side-specific.
        """
        key = key.lower()
        is_no_price = key.startswith("no_price")

        if side == "no" and not is_no_price:
            return 100 - price
        if side == "yes" and is_no_price:
            return 100 - price
        return price

    @staticmethod
    def _dollars_to_float(value: Any) -> float:
        """Convert optional dollar strings to float dollars."""
        if value is None:
            return 0.0
        try:
            return float(value)
        except (TypeError, ValueError):
            logger.warning(f"Invalid fill fee value: {value!r}")
            return 0.0

    @staticmethod
    def _optional_dollars_to_float(value: Any) -> Optional[float]:
        """Convert optional dollar strings to float dollars, preserving missing values."""
        if value is None:
            return None
        try:
            return float(value)
        except (TypeError, ValueError):
            logger.warning(f"Invalid fill fee value: {value!r}")
            return None

    @staticmethod
    def _fill_is_maker(payload: Dict[str, Any]) -> bool:
        """Return True only when Kalshi explicitly says this fill was not taker."""
        is_taker = payload.get('is_taker')
        if isinstance(is_taker, bool):
            return is_taker is False
        if isinstance(is_taker, str):
            return is_taker.strip().lower() in ("false", "0", "no")
        return False

    def _extract_reported_fill_fee(self, payload: Dict[str, Any]) -> Optional[float]:
        """Use exchange-reported fill fees when present."""
        for key in ("fee_cost", "fee_cost_dollars", "fee_cost_dollars_fp"):
            if key in payload:
                fee = self._optional_dollars_to_float(payload.get(key))
                if fee is not None:
                    return fee
        return None

    @staticmethod
    def _fee_config_value(name: str, default: Any) -> Any:
        """Read fee config when available without coupling tests to config import."""
        try:
            from config import Config
            return getattr(Config, name, default)
        except Exception:
            return default

    def _calculate_estimated_fill_fee(self, price: int, size: int, is_maker: bool) -> float:
        """
        Estimate fill fee when Kalshi does not send a fee amount.

        Maker is used only when the fill confirms is_taker=false; otherwise the
        conservative taker coefficient is used.
        """
        from ..utils.liquidity_filter import kalshi_order_fee

        coefficient = (
            self._fee_config_value("KALSHI_MAKER_FEE_COEFFICIENT", 0.0175)
            if is_maker
            else self._fee_config_value("KALSHI_FEE_COEFFICIENT", 0.07)
        )
        # Conservative default is no fee-free zone. Custom product overrides can
        # still narrow this range through config.
        return kalshi_order_fee(
            price, size, coefficient,
            fee_free_min_price=self._fee_config_value("KALSHI_FEE_FREE_MIN_PRICE", 0),
            fee_free_max_price=self._fee_config_value("KALSHI_FEE_FREE_MAX_PRICE", 100),
            min_fee=self._fee_config_value("KALSHI_MIN_FEE", 0.0),
            max_fee=self._fee_config_value("KALSHI_MAX_FEE", None),
        )

    def _extract_fill_price(self, payload: Dict[str, Any], side: str) -> Optional[int]:
        """Extract side-specific fill price in cents."""
        side_price_keys = (
            [f"{side}_price_dollars", f"{side}_price_dollars_fp", f"{side}_price"]
            if side in ("yes", "no")
            else []
        )
        fallback_keys = [
            "price_dollars",
            "price_dollars_fp",
            "price",
            "yes_price_dollars",
            "no_price_dollars",
            "yes_price",
            "no_price",
        ]

        for key in side_price_keys + fallback_keys:
            if key in payload and payload.get(key) is not None:
                price = self._price_to_cents(payload.get(key))
                if price is not None:
                    return self._contract_price_from_reported_key(price, key, side)
        return None

    @staticmethod
    def _canonical_outcome_side(value: Any) -> Optional[str]:
        """Normalize Kalshi canonical outcome_side values to local yes/no."""
        if value is None:
            return None

        normalized = str(value).strip().lower()
        if normalized in ("yes", "no"):
            return normalized
        return None

    @staticmethod
    def _canonical_book_side(value: Any) -> Optional[str]:
        """Normalize Kalshi canonical book_side values."""
        if value is None:
            return None

        normalized = str(value).strip().lower()
        if normalized in ("bid", "ask"):
            return normalized
        return None

    @staticmethod
    def _canonical_order_action(value: Any) -> Optional[str]:
        """Normalize local order intent actions."""
        if value is None:
            return None

        normalized = str(value).strip().lower()
        if normalized in ("buy", "sell"):
            return normalized
        return None

    @staticmethod
    def _expected_canonical_direction(side: str, action: str) -> Tuple[Optional[str], Optional[str]]:
        """
        Return Kalshi canonical direction for the local order intent.

        Kalshi collapses local buy/sell + yes/no intent into directional exposure:
        buy-yes and sell-no both produce long yes (book bid); buy-no and
        sell-yes both produce long no (book ask).
        """
        if (action, side) in (("buy", "yes"), ("sell", "no")):
            return "yes", "bid"
        if (action, side) in (("buy", "no"), ("sell", "yes")):
            return "no", "ask"
        return None, None

    def _extract_fill_direction(
        self,
        payload: Dict[str, Any],
        metadata: Dict[str, Any]
    ) -> Tuple[Optional[str], Optional[str]]:
        """
        Validate canonical Kalshi direction fields against local order intent.

        ``outcome_side``/``book_side`` no longer identify whether this bot was
        opening or closing a position because buy-yes and sell-no collapse to
        the same canonical direction. The executor therefore uses the stored
        order intent for local side/action and rejects fills whose canonical
        direction does not match that intent.
        """
        local_side = self._canonical_outcome_side(metadata.get('side'))
        local_action = self._canonical_order_action(metadata.get('action'))
        expected_outcome_side, expected_book_side = self._expected_canonical_direction(
            local_side,
            local_action
        )

        fill_outcome_side = self._canonical_outcome_side(payload.get('outcome_side'))
        fill_book_side = self._canonical_book_side(payload.get('book_side'))

        if (
            not fill_outcome_side or
            not fill_book_side or
            fill_outcome_side != expected_outcome_side or
            fill_book_side != expected_book_side
        ):
            return None, None

        return local_side, local_action

    def _extract_fill_key(self, payload: Dict[str, Any]) -> str:
        """Build a stable idempotency key for a fill event."""
        trade_id = payload.get('trade_id') or payload.get('fill_id')
        if trade_id:
            return str(trade_id)

        return ":".join(
            str(payload.get(key, ""))
            for key in (
                "order_id",
                "ts_ms",
                "ts",
                "outcome_side",
                "book_side",
                "count_fp",
            )
        )

    def _find_fill_metadata(self, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Find stored order intent metadata for a fill payload."""
        client_order_id = payload.get('client_order_id')
        if client_order_id and client_order_id in self.trade_metadata:
            return self.trade_metadata[client_order_id]

        order_id = payload.get('order_id')
        if order_id and order_id in self.order_metadata_by_order_id:
            return self.order_metadata_by_order_id[order_id]

        return None

    def _schedule_fill_update(self, update: Dict[str, Any]):
        """Schedule async fill handling from a synchronous WebSocket callback."""
        self._observe_user_event(update)
        try:
            task = asyncio.create_task(self.handle_fill_update(update))
            self._track_background_task(task)
        except RuntimeError as e:
            logger.error(f"Could not schedule fill handling: {e}")

    @staticmethod
    def _log_background_task_result(task: asyncio.Task):
        """Log exceptions raised by background callback tasks."""
        try:
            task.result()
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.error(f"Background fill handler failed: {e}", exc_info=True)

    def _handle_order_update(self, update: Dict[str, Any]):
        """Capture order_id/client_order_id links from user order updates."""
        self._observe_user_event(update)
        payload = self._message_payload(update)
        nested_order = payload.get('order')
        if isinstance(nested_order, dict):
            payload = nested_order
        client_order_id = payload.get('client_order_id')
        order_id = payload.get('order_id') or payload.get('id')

        if order_id:
            status_key = payload.get('status') or payload.get('state') or 'unknown'
            version_key = (
                payload.get('ts_ms') or payload.get('ts') or payload.get('updated_time')
                or payload.get('fill_count_fp') or payload.get('filled_count_fp') or 'snapshot'
            )
            try:
                task = asyncio.create_task(self._persist_order_websocket_event(
                    f"order:{order_id}:{status_key}:{version_key}", update,
                    str(client_order_id) if client_order_id else None,
                ))
                self._track_background_task(task)
            except RuntimeError as exc:
                logger.error("Could not persist raw order update: %s", exc)

        # For reconciled orders that may only have order_id, try to find metadata
        if not client_order_id and order_id:
            metadata = self.order_metadata_by_order_id.get(str(order_id))
            if metadata:
                client_order_id = metadata.get('client_order_id')

        if not client_order_id or not order_id:
            return

        fills = self._link_order_id(str(client_order_id), str(order_id))
        self._quality_engine().record_ack(str(client_order_id), str(order_id))
        status = str(payload.get('status') or payload.get('state') or "").lower()
        if status == "rejected":
            self._record_order_rejection()
        if status in self.TERMINAL_ORDER_STATUSES:
            metadata = self.trade_metadata.get(str(client_order_id))
            if metadata:
                self._note_terminal_order(metadata, payload, status)
                self._quality_engine().record_terminal(
                    str(order_id),
                    filled=bool(
                        metadata.get('filled_size', 0)
                        or metadata.get('terminal_fill_count', 0)
                    ),
                )
            try:
                task = asyncio.create_task(self._handle_terminal_order(str(client_order_id), fills))
                self._track_background_task(task)
            except RuntimeError as e:
                logger.error(f"Could not schedule terminal order cleanup: {e}")
            return
        elif status:
            metadata = self.trade_metadata.get(str(client_order_id))
            if metadata and not metadata.get('terminal_status'):
                metadata['status'] = status

        if fills:
            try:
                task = asyncio.create_task(
                    self._drain_unmatched_fills(str(client_order_id), fills)
                )
                self._track_background_task(task)
            except RuntimeError as e:
                logger.error(f"Could not schedule unmatched fill drain: {e}")

    async def _persist_order_websocket_event(
        self, event_id: str, update: Dict[str, Any], client_order_id: Optional[str]
    ) -> None:
        await self.ledger.record_raw_message(event_id, "order", update)
        if client_order_id:
            order = self.trade_metadata.get(client_order_id)
            if order:
                await self.ledger.record_order(order)

    @staticmethod
    def _terminal_fill_count(payload: Dict[str, Any]) -> Optional[int]:
        """Read an explicit cumulative fill count; absence is not zero."""
        raw = TradeExecutor._first_present(payload, [
            'fill_count_fp', 'filled_count_fp', 'fill_count', 'filled_count',
        ])
        if raw is None:
            return None
        try:
            count = Decimal(str(raw))
            if count.is_finite() and count >= 0 and count == count.to_integral_value():
                return int(count)
        except InvalidOperation:
            pass
        logger.warning("Ignoring unusable terminal fill count: %r", raw)
        return None

    def _track_background_task(self, task: asyncio.Task):
        if not hasattr(self, '_background_tasks'):
            self._background_tasks = set()
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)
        task.add_done_callback(self._log_background_task_result)

    def _fill_state_lock(self) -> _TaskReentrantLock:
        """Serialize fill side effects, reservation cleanup, and state writes."""
        if not hasattr(self, '_fill_transaction_lock'):
            self._fill_transaction_lock = _TaskReentrantLock()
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

    def _note_terminal_order(self, metadata: Dict[str, Any], payload: Dict[str, Any], status: str):
        metadata['terminal_status'] = status
        metadata['status'] = status
        metadata.setdefault('terminal_seen_at', time.time())
        count = self._terminal_fill_count(payload)
        if count is not None:
            count -= metadata.get('reconciled_fill_count', 0)
            if count < 0:
                logger.warning("Terminal count predates reconciled fills for %s", metadata['client_order_id'])
                return
            metadata['terminal_fill_count'] = max(count, metadata.get('terminal_fill_count') or 0)

    async def _finalize_terminal_order(self, metadata: Dict[str, Any]) -> bool:
        """Release only after the exchange's final fills are locally applied.

        Called under the fill transaction lock. Unknown counts retain both
        order identity and risk reservations until a subsequent reconciliation.
        """
        if metadata.get('terminal_reconciled'):
            return True
        expected = metadata.get('terminal_fill_count')
        if expected is None or metadata.get('applied_fill_size', metadata.get('filled_size', 0)) != expected:
            return False
        metadata['terminal_reconciled'] = True
        await self._drop_order_state(metadata['client_order_id'])
        if metadata.get('action') == 'sell':
            self._remove_order_metadata(metadata['client_order_id'])
        return True

    async def _handle_terminal_order(self, client_order_id: str, fills: List[Dict[str, Any]]):
        # Apply buffered fills before considering cancellation cleanup.
        await self._drain_unmatched_fills(client_order_id, fills)
        metadata = self.trade_metadata.get(client_order_id)
        if not metadata:
            return
        async with self._fill_state_lock():
            if await self._finalize_terminal_order(metadata):
                return
        await self._reconcile_terminal_order(client_order_id)

    async def _reconcile_terminal_order(self, client_order_id: str):
        """Read missing terminal counts/fills without discarding uncertain risk."""
        metadata = self.trade_metadata.get(client_order_id)
        client = getattr(self, 'kalshi_client', None)
        if not metadata or metadata.get('terminal_reconciled') or not client:
            return
        if metadata.get('terminal_reconciling'):
            return
        metadata['terminal_reconciling'] = True
        order_id = metadata.get('order_id')
        try:
            if metadata.get('terminal_fill_count') is None and hasattr(client, 'get_order'):
                response = await client.get_order(order_id)
                order = self._order_response_payload(response)
                status = str(order.get('status') or order.get('state') or '').lower()
                if (order.get('order_id') or order.get('id')) == order_id and status in self.TERMINAL_ORDER_STATUSES:
                    self._note_terminal_order(metadata, order, status)
            async with self._fill_state_lock():
                if await self._finalize_terminal_order(metadata):
                    return
            # Startup snapshots already account for historical fills. Do not
            # replay unseeded historical trades for a restored open order.
            if not metadata.get('reconciled_from_exchange') and hasattr(client, 'get_fills'):
                response = await client.get_fills(order_id=order_id, limit=100)
                for fill in response.get('fills', []) if isinstance(response, dict) else []:
                    if isinstance(fill, dict) and fill.get('order_id') == order_id:
                        await self._apply_fill_update(fill, metadata)
            async with self._fill_state_lock():
                await self._finalize_terminal_order(metadata)
        except Exception:
            logger.exception("Terminal order %s remains unreconciled; retaining risk and metadata", client_order_id)
        finally:
            metadata['terminal_reconciling'] = False

    async def _drain_unmatched_fills(self, client_order_id: str, fills: List[Dict[str, Any]]):
        """Apply fills that arrived before their order placement response."""
        metadata = self.trade_metadata.get(client_order_id)
        if not metadata:
            return

        for fill in fills:
            await self._apply_fill_update(fill, metadata)

    async def _cancel_timed_out_order(self, client_order_id: str, metadata: Dict[str, Any]):
        """
        Cancel an accepted order that has not fully filled within the timeout.

        Positions are left untouched; any already received partial fills remain
        recorded by the fill path, and only the unfilled reservation is released
        after the cancel request succeeds.
        """
        if metadata.get('cancel_requested'):
            return

        order_id = metadata.get('order_id')
        if not order_id:
            await self._drop_order_state(client_order_id)
            return

        metadata['cancel_requested'] = True
        self._quality_engine().record_cancel_requested(str(order_id))
        try:
            response = await self.kalshi_client.cancel_order(order_id)
            self._quality_engine().record_cancel_ack(str(order_id))
            logger.warning(
                f"Canceled timed-out unfilled order: order_id={order_id}, "
                f"client_order_id={client_order_id}, "
                f"filled={metadata.get('filled_size', 0)}/{metadata.get('quantity', 0)}"
            )
            payload = self._order_response_payload(response)
            self._note_terminal_order(metadata, payload, 'canceled')
            await self._handle_terminal_order(client_order_id, [])
        except Exception as e:
            metadata['cancel_requested'] = False
            logger.error(
                f"Failed to cancel timed-out order {order_id} "
                f"(client_order_id={client_order_id}): {e}",
                exc_info=True
            )

    async def handle_fill_update(self, update: Dict[str, Any]):
        """Public fill callback entry point used by the Kalshi WebSocket client."""
        await self._apply_fill_update(update)

    async def _record_entry_metrics_fill(
        self,
        client_order_id: str,
        metadata: Dict[str, Any],
        fill_size: int,
        fill_price: int
    ):
        """Record entry metrics from actual fill size and price."""
        existing = self.metrics_tracker.open_trades.get(client_order_id)
        if existing:
            total_quantity = existing.quantity + fill_size
            if total_quantity <= 0:
                return

            existing.entry_price = (
                ((existing.entry_price * existing.quantity) + (fill_price * fill_size))
                / total_quantity
            )
            existing.quantity = total_quantity
            existing.edge_at_entry = metadata.get('edge', existing.edge_at_entry)
            existing.pinnacle_price = metadata.get('pinnacle_price', existing.pinnacle_price)
            existing.kalshi_price = metadata.get('kalshi_price', existing.kalshi_price)
            self.metrics_tracker.pending_writes += 1
            await self.metrics_tracker._maybe_write()
            return

        await self.metrics_tracker.record_trade_entry(
            trade_id=client_order_id,
            market_ticker=metadata['ticker'],
            side=metadata['side'],
            entry_price=fill_price,
            quantity=fill_size,
            edge=metadata.get('edge', 0.0),
            pinnacle_price=metadata.get('pinnacle_price', 0.0),
            kalshi_price=metadata.get('kalshi_price', 0.0)
        )

    async def _apply_fill_update(
        self,
        update: Dict[str, Any],
        metadata: Optional[Dict[str, Any]] = None
    ):
        async with self._fill_state_lock():
            metadata = metadata or self._find_fill_metadata(self._message_payload(update))
            if metadata:
                metadata.setdefault('applied_fill_size', metadata.get('filled_size', 0))
            payload = self._message_payload(update)
            fill_key = self._extract_fill_key(payload)
            if fill_key in self.processed_fill_ids:
                return
            checkpoint = await self._checkpoint_fill_effects(fill_key, payload, metadata)
            try:
                applied_size = await self._apply_fill_update_unlocked(update, metadata)
                if metadata is None or applied_size is None:
                    return
                metadata['applied_fill_size'] += applied_size

                state = self._fill_effect_states.get(fill_key, {})
                side, action = self._extract_fill_direction(payload, metadata)
                fill_price = self._extract_fill_price(payload, side)
                reported_fee = self._extract_reported_fill_fee(payload)
                fee = reported_fee if reported_fee is not None else self._calculate_estimated_fill_fee(
                    fill_price, applied_size, self._fill_is_maker(payload)
                )
                runtime_state = await self.position_manager.export_durable_state()
                committed = await self.ledger.commit_fill(
                    fill={
                        'exchange_fill_id': fill_key,
                        'event_id': f'fill:{fill_key}',
                        'client_order_id': metadata.get('client_order_id'),
                        'exchange_order_id': payload.get('order_id'),
                        'ticker': payload.get('market_ticker') or payload.get('ticker') or metadata['ticker'],
                        'side': side, 'action': action, 'size': applied_size,
                        'price_cents': fill_price, 'fee': fee,
                        'trade': runtime_state.get('trades', [])[-1] if runtime_state.get('trades') else {},
                    },
                    raw_payload=update,
                    checkpoints=[key for key, value in state.items() if value is True],
                    runtime_state=runtime_state,
                    order=metadata,
                    outbox_events=[{
                        'topic': 'fill_committed',
                        'payload': {'fill_id': fill_key, 'client_order_id': metadata.get('client_order_id')},
                    }],
                )
                if not committed:
                    await self._rollback_fill_effects(checkpoint)
                    self.processed_fill_ids.add(fill_key)
                    return
                self.processed_fill_ids.add(fill_key)
                # Terminal cleanup persists runtime state and releases the
                # reservation, so it must only run once the fill is durable.
                if metadata.get('terminal_status'):
                    await self._finalize_terminal_order(metadata)
                if hasattr(self, "hard_risk"):
                    self.hard_risk.record_fill(
                        fill_key, applied_size, Decimal(str(fill_price)),
                        self._event_timestamp_seconds(payload) or time.time(),
                    )
                predicted_fee = self._calculate_estimated_fill_fee(
                    fill_price, applied_size, self._fill_is_maker(payload)
                )
                self._quality_engine().record_fill(
                    fill_id=fill_key,
                    client_order_id=str(metadata.get('client_order_id')),
                    order_id=payload.get('order_id'),
                    realized_price_cents=fill_price,
                    quantity=applied_size,
                    predicted_fee_dollars=predicted_fee,
                    actual_fee_dollars=reported_fee,
                    filled_at=self._event_timestamp_seconds(payload) or time.time(),
                )
                self.unmatched_fill_ids.discard(fill_key)
                self._fill_effect_states.pop(fill_key, None)
                await self._drain_ledger_outbox()
            except Exception:
                self.persistence_failure_count = getattr(self, 'persistence_failure_count', 0) + 1
                await self._rollback_fill_effects(checkpoint)
                raise

    @staticmethod
    def _clone_fill_state(value):
        """Copy containers while preserving runtime object references."""
        if isinstance(value, dict):
            return {key: TradeExecutor._clone_fill_state(item) for key, item in value.items()}
        if isinstance(value, list):
            return [TradeExecutor._clone_fill_state(item) for item in value]
        if isinstance(value, set):
            return set(value)
        if isinstance(value, tuple):
            return tuple(TradeExecutor._clone_fill_state(item) for item in value)
        return value

    async def _checkpoint_fill_effects(
        self,
        fill_key: str,
        payload: Dict[str, Any],
        metadata: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """Capture exactly the state one fill may change, for rollback.

        Only the fill's own order, the entry order an exit closes, and the
        fill's position are captured. Orders admitted, released, or cleaned up
        by other tasks while this fill awaits its commit are left untouched by
        a rollback instead of being reverted to their pre-fill state.
        """
        client_order_ids: List[str] = []
        position_keys: List[str] = []
        if metadata:
            client_order_ids.append(str(metadata.get('client_order_id')))
            ticker = payload.get('market_ticker') or payload.get('ticker') or metadata.get('ticker')
            side, _action = self._extract_fill_direction(payload, metadata)
            if ticker and side in ("yes", "no"):
                position_keys.append(f"{ticker}:{side}")
                position = await self.position_manager.get_position(ticker, side=side)
                entry_client_order_id = position.get('client_order_id') if position else None
                if entry_client_order_id and entry_client_order_id not in client_order_ids:
                    client_order_ids.append(entry_client_order_id)

        orders = {}
        for client_order_id in client_order_ids:
            order = self.trade_metadata.get(client_order_id)
            orders[client_order_id] = {
                'object': order,
                'contents': self._clone_fill_state(order) if order is not None else None,
                'pending': self.pending_client_order_ids.get(client_order_id),
                'order_ids': [
                    order_id for order_id, linked in self.order_metadata_by_order_id.items()
                    if order is not None and linked is order
                ],
            }
        return {
            'fill_key': fill_key,
            'orders': orders,
            'effect_state': self._clone_fill_state(self._fill_effect_states.get(fill_key)),
            'processed': fill_key in self.processed_fill_ids,
            'unmatched': fill_key in self.unmatched_fill_ids,
            'position_manager': await self.position_manager.checkpoint_fill_effects(
                position_keys=position_keys,
                client_order_ids=client_order_ids,
            ),
        }

    async def _rollback_fill_effects(self, checkpoint: Dict[str, Any]) -> None:
        """Undo one uncommitted fill without reverting concurrent order state."""
        await self.position_manager.rollback_fill_effects(checkpoint['position_manager'])

        for client_order_id, saved in checkpoint['orders'].items():
            order = saved['object']
            current = self.trade_metadata.get(client_order_id)
            for order_id, linked in list(self.order_metadata_by_order_id.items()):
                if linked is not None and (linked is current or linked is order):
                    self.order_metadata_by_order_id.pop(order_id, None)
            if order is None:
                self.trade_metadata.pop(client_order_id, None)
            else:
                # Restore in place: queued requests, the order worker, and the
                # exit monitor hold references to this same dict.
                order.clear()
                order.update(saved['contents'])
                self.trade_metadata[client_order_id] = order
                for order_id in saved['order_ids']:
                    self.order_metadata_by_order_id[order_id] = order
            if saved['pending'] is None:
                self.pending_client_order_ids.pop(client_order_id, None)
            else:
                self.pending_client_order_ids[client_order_id] = saved['pending']

        fill_key = checkpoint['fill_key']
        if checkpoint['effect_state'] is None:
            self._fill_effect_states.pop(fill_key, None)
        else:
            self._fill_effect_states[fill_key] = checkpoint['effect_state']
        for collection, was_present in (
            (self.processed_fill_ids, checkpoint['processed']),
            (self.unmatched_fill_ids, checkpoint['unmatched']),
        ):
            if was_present:
                collection.add(fill_key)
            else:
                collection.discard(fill_key)

    async def _drain_ledger_outbox(self) -> None:
        """Deliver committed side effects; retries remain pending after failure."""
        for event in await self.ledger.pending_outbox():
            try:
                if event['topic'] == 'fill_committed':
                    logger.info(
                        "Durable fill committed: %s",
                        event['payload'].get('fill_id'),
                        extra={
                            "fill_id": event['payload'].get('fill_id'),
                            "client_order_id": event['payload'].get('client_order_id'),
                        },
                    )
                else:
                    logger.warning("Unknown ledger outbox topic remains pending: %s", event['topic'])
                    continue
                await self.ledger.mark_outbox_delivered(event['id'])
            except Exception:
                logger.exception("Could not deliver ledger outbox event %s", event['id'])

    async def _apply_fill_update_unlocked(
        self,
        update: Dict[str, Any],
        metadata: Optional[Dict[str, Any]] = None
    ):
        """
        Apply a real Kalshi fill to local trading state.

        This is the only live path that mutates positions. Order placement only
        records intent and exchange identifiers.
        """
        payload = self._message_payload(update)
        fill_key = self._extract_fill_key(payload)
        if fill_key in self.processed_fill_ids:
            logger.debug(f"Ignoring duplicate fill event: {fill_key}")
            return

        metadata = metadata or self._find_fill_metadata(payload)
        order_id = payload.get('order_id')
        if not metadata:
            if order_id and fill_key not in self.unmatched_fill_ids:
                self.unmatched_fills_by_order_id.setdefault(str(order_id), []).append(update)
                self.unmatched_fill_ids.add(fill_key)
                logger.warning(
                    f"Fill arrived before order metadata was available; queued for order_id={order_id}"
                )
            else:
                logger.warning(f"Ignoring fill for unknown bot order: {payload}")
            return

        ticker = payload.get('market_ticker') or payload.get('ticker') or metadata['ticker']
        side, action = self._extract_fill_direction(payload, metadata)
        fill_size = self._contracts_from_fp(payload.get('count_fp') or payload.get('count'))
        fill_price = self._extract_fill_price(payload, side)

        if side not in ("yes", "no") or action not in ("buy", "sell"):
            self._notify_fill_mismatch(payload, metadata)
            logger.warning(f"Fill has invalid outcome/book direction: {payload}")
            return
        if fill_size <= 0:
            logger.warning(f"Fill has non-positive size: {payload}")
            return
        if fill_price is None:
            logger.warning(f"Fill has no usable price: {payload}")
            return

        fill_trade_id = payload.get('trade_id') or fill_key
        is_maker_fill = self._fill_is_maker(payload)
        reported_fee = self._extract_reported_fill_fee(payload)
        fill_fee = (
            reported_fee
            if reported_fee is not None
            else self._calculate_estimated_fill_fee(fill_price, fill_size, is_maker_fill)
        )

        identity = (ticker, side, action, fill_size, fill_price, fill_trade_id)
        state = self._fill_effect_states.setdefault(fill_key, {'identity': identity})
        if state.get('identity') != identity:
            raise RuntimeError(f"Conflicting payloads received for fill {fill_key}")

        if not state.get('metadata_accounted'):
            metadata['filled_size'] = metadata.get('filled_size', 0) + fill_size
            metadata['fees_paid'] = metadata.get('fees_paid', 0.0) + fill_fee
            metadata.setdefault('fill_fee_details', []).append({
                'fill_id': fill_trade_id,
                'is_maker': is_maker_fill,
                'reported_fee': reported_fee is not None,
                'fee_paid': fill_fee
            })
            state['metadata_accounted'] = True

        # Deduct fees from daily P&L to ensure it's net of fees
        if fill_fee > 0 and not state.get('fee_accounted'):
            await self.position_manager.deduct_fees_from_daily_pnl(fill_fee)
            state['fee_accounted'] = True

        if not state.get('trade_recorded'):
            await self.position_manager.record_trade(
                ticker=ticker,
                side=side,
                action=action,
                size=fill_size,
                price=fill_price,
                edge=metadata.get('edge', 0.0),
                order_id=fill_trade_id
            )
            state['trade_recorded'] = True

        if action == "buy":
            if not state.get('position_applied'):
                await self.position_manager.add_position(
                    ticker=ticker,
                    side=side,
                    size=fill_size,
                    price=fill_price,
                    edge=metadata.get('edge', 0.0),
                    pinnacle_target_price=(
                        round(metadata['pinnacle_price'] * 100)
                        if metadata.get('pinnacle_price', 0.0) > 0
                        else None
                    ),
                    client_order_id=metadata.get('client_order_id'),
                    risk_context=metadata.get('execution_context'),
                )
                state['position_applied'] = True
            if not state.get('reservation_released'):
                await self.position_manager.release_pending_order(
                    metadata['client_order_id'],
                    filled_size=fill_size
                )
                state['reservation_released'] = True

            if not state.get('metrics_recorded'):
                await self._record_entry_metrics_fill(
                    metadata['client_order_id'],
                    metadata,
                    fill_size,
                    fill_price
                )
                state['metrics_recorded'] = True

            exit_monitor = metadata.get('exit_monitor')
            pinnacle_price = metadata.get('pinnacle_price', 0.0)
            if exit_monitor and pinnacle_price > 0 and not state.get('exit_registered'):
                position = await self.position_manager.get_position(ticker, side=side)
                entry_price = position['entry_price'] if position else fill_price
                exit_monitor.register_position(
                    ticker=ticker,
                    side=side,
                    entry_price=entry_price,
                    # Round, not truncate: 0.58 * 100 is 57.99999999999999.
                    pinnacle_fair_price=round(pinnacle_price * 100),
                    client_order_id=metadata['client_order_id']
                )
                state['exit_registered'] = True

            logger.info(
                f"Fill opened/added position: {ticker} {side} {fill_size}@{fill_price} "
                f"(order_id={order_id}, fill_id={fill_trade_id})"
            )
            requested_quantity = metadata.get('quantity')
            if (
                requested_quantity
                and metadata.get('filled_size', 0) >= requested_quantity
                and not state.get('order_finalized')
            ):
                await self._mark_order_fully_filled(
                    metadata,
                    keep_trade_metadata=True
                )
                state['order_finalized'] = True
            return fill_size

        if 'position_before' not in state:
            state['position_before'] = await self.position_manager.get_position(ticker, side=side)
        position_before = state['position_before']
        if not state.get('position_applied'):
            state['pnl'] = await self.position_manager.close_position(
                ticker=ticker,
                exit_price=fill_price,
                size=fill_size,
                side=side
            )
            state['position_applied'] = True
        pnl = state['pnl']
        if not state.get('reservation_released'):
            await self.position_manager.release_pending_order(
                metadata['client_order_id'],
                filled_size=fill_size
            )
            state['reservation_released'] = True
        position_after = await self.position_manager.get_position(ticker, side=side)

        # Record metrics for this partial or full exit
        entry_client_order_id = position_before.get('client_order_id') if position_before else None
        if entry_client_order_id and not state.get('metrics_recorded'):
            entry_metadata = self.trade_metadata.get(entry_client_order_id, {})
            
            # Calculate fees for this partial exit proportionally
            entry_size = position_before.get('size', fill_size)
            exit_proportion = fill_size / entry_size if entry_size > 0 else 1.0
            
            # Allocate entry fees proportionally to this exit
            entry_fees = entry_metadata.get('fees_paid', 0.0) * exit_proportion
            exit_fees = fill_fee
            total_fees = entry_fees + exit_fees
            
            # Record partial exit metrics
            await self.metrics_tracker.record_partial_exit(
                trade_id=entry_client_order_id,
                exit_price=fill_price,
                exit_size=fill_size,
                total_size=entry_size,
                fees_paid=total_fees,
                pnl=pnl,
                close_reason=metadata.get('close_reason') or 'fill'
            )
            
            # Update remaining entry fees in metadata
            if position_after:
                remaining_proportion = 1.0 - exit_proportion
                entry_metadata['fees_paid'] = entry_metadata.get('fees_paid', 0.0) * remaining_proportion
            state['metrics_recorded'] = True

        # Only do final cleanup when position is fully closed
        if position_before and not position_after and not state.get('close_cleanup_done'):
            if entry_client_order_id:
                # Final trade closure (metadata cleanup)
                await self.close_trade(
                    trade_id=entry_client_order_id,
                    exit_price=fill_price,
                    fees_paid=0.0,  # Fees already recorded in partial exits
                    close_reason=metadata.get('close_reason') or 'fill'
                )

            exit_monitor = metadata.get('exit_monitor')
            if exit_monitor and hasattr(exit_monitor, "mark_position_closed"):
                exit_monitor.mark_position_closed(
                    ticker=ticker,
                    side=side,
                    reason=metadata.get('close_reason') or 'fill'
                )
            state['close_cleanup_done'] = True

        logger.info(
            f"Fill reduced/closed position: {ticker} {side} {fill_size}@{fill_price} "
            f"P&L=${pnl:.2f} (order_id={order_id}, fill_id={fill_trade_id})"
        )

        requested_quantity = metadata.get('quantity')
        if (
            requested_quantity
            and metadata.get('filled_size', 0) >= requested_quantity
            and not state.get('order_finalized')
        ):
            await self._mark_order_fully_filled(
                metadata,
                keep_trade_metadata=False
            )
            state['order_finalized'] = True
        return fill_size
    
    async def _order_worker_loop(self):
        """
        Background worker that processes orders from the queue.
        
        This runs in a separate task and makes HTTP calls without blocking
        the WebSocket message handler. Ensures low-latency WebSocket processing.
        
        Handles cleanup of pending orders on crash to prevent stale IDs.
        """
        logger.info("Started order worker loop")
        
        while self.running or not self.order_queue.empty():
            order_request = None
            order_done = False
            try:
                # Get order from queue (blocks until available)
                if self.running:
                    order_request = await self.order_queue.get()
                else:
                    order_request = self.order_queue.get_nowait()
                
                try:
                    # Recheck here as well as at admission: shutdown can begin
                    # after enqueueing but before this worker takes the item.
                    if getattr(self, '_entries_blocked', False) and order_request.get('action') != 'sell':
                        await self._discard_unsent_order(order_request['client_order_id'])
                    else:
                        await self._process_order(order_request)
                except Exception as e:
                    logger.error(f"Error in order worker loop: {e}", exc_info=True)
                    # Continue processing despite errors
                finally:
                    # Always acknowledge a consumed queue item so shutdown join()
                    # cannot hang behind a failed HTTP/order-processing path.
                    self.order_queue.task_done()
                    order_done = True
            
            except asyncio.QueueEmpty:
                break
            except asyncio.CancelledError:
                if order_request is not None and not order_done:
                    self.order_queue.task_done()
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
    
    async def _process_order(self, order_request: Dict[str, Any]):
        """
        Process a single order from the queue.
        
        This is where the actual HTTP call to Kalshi happens.
        Runs in background worker, not in WebSocket handler.
        
        Args:
            order_request: Order parameters from queue
        """
        if (
            getattr(self, '_entries_blocked', False) or getattr(self, '_operator_paused', False)
        ) and order_request.get('action') != 'sell':
            await self._discard_unsent_order(order_request['client_order_id'])
            return
        if getattr(self, "read_only", False):
            await self._discard_unsent_order(order_request['client_order_id'])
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
        
        logger.info(
            f"{'[SIMULATED] ' if not self.submissions_enabled else ''}Processing order: "
            f"{action.upper()} {size} {ticker} {side.upper()} @ {price} "
            f"(client_order_id: {client_order_id})"
        )
        
        if not self.submissions_enabled and not getattr(self, "simulate_fills", True):
            shadow_order = {
                key: value for key, value in order_request.items()
                if key != "exit_monitor"
            }
            if hasattr(self, "deterministic_orders"):
                self.deterministic_orders.append(shadow_order)
            if getattr(self, "event_recorder", None):
                await self.event_recorder.capture(
                    "deterministic_order", source="strategy",
                    payload=shadow_order, normalized=shadow_order,
                    event_id=f"order:{client_order_id}",
                )
            await self._discard_unsent_order(client_order_id)
            logger.info("Shadow/replay order recorded without submission: %s", client_order_id)
            return

        if not self.submissions_enabled:
            # Simulate a fill so dry-run exercises the same position path as live.
            simulated_order_id = f"simulated_{client_order_id}"
            self._link_order_id(client_order_id, simulated_order_id)
            metadata = self.trade_metadata.get(client_order_id)
            simulated_fill = {
                'type': 'fill',
                'msg': {
                    'trade_id': f"simulated_fill_{client_order_id}",
                    'order_id': simulated_order_id,
                    'market_ticker': ticker,
                    'outcome_side': self._expected_canonical_direction(side, action)[0],
                    'book_side': self._expected_canonical_direction(side, action)[1],
                    'count_fp': f"{size:.2f}",
                    'is_taker': True,
                    'fee_cost': "0.00",
                    f"{side}_price_dollars": f"{price / 100:.4f}",
                    'ts_ms': int(time.time() * 1000)
                }
            }
            await self._apply_fill_update(simulated_fill, metadata)
            
            # Remove from pending after "execution" (thread-safe)
            async with self.pending_lock:
                self.pending_client_order_ids.pop(client_order_id, None)
            return
        
        # If using batch mode, queue the order
        if self.use_batch and not getattr(self, '_entries_blocked', False) and not getattr(self, '_operator_paused', False):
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
                if getattr(self, "submission_guard", None) is not None:
                    try:
                        await self.submission_guard()
                    except Exception as exc:
                        self.block_new_entries("writer_lease_lost")
                        logger.critical("Batch order fenced because writer lease is invalid: %s", exc)
                        await self._discard_unsent_order(client_order_id)
                        return
                result = await self.kalshi_client.queue_order(order_params)
                if isinstance(result, dict) and result.get('not_submitted'):
                    await self._discard_unsent_order(client_order_id)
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
        if getattr(self, "submission_guard", None) is not None:
            try:
                await self.submission_guard()
            except Exception as exc:
                self.block_new_entries("writer_lease_lost")
                await self._discard_unsent_order(client_order_id)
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
                time_in_force=self.LATENCY_TIME_IN_FORCE
            )
            
            order_payload = self._order_response_payload(order_response)
            order_id = order_payload.get('order_id') or order_payload.get('id')
            
            if order_id:
                if metadata and metadata.get('submission_started_at'):
                    latencies = getattr(self, 'order_ack_latencies_ms', None)
                    if latencies is not None:
                        ack_latency_ms = (
                            time.perf_counter() - metadata['submission_started_at']
                        ) * 1000
                        latencies.append(ack_latency_ms)
                        self._quality_engine().record_ack(
                            client_order_id, str(order_id), latency_ms=ack_latency_ms
                        )
                self._latest_user_event_ts = max(
                    getattr(self, '_latest_user_event_ts', 0.0),
                    self._event_timestamp_seconds(order_payload) or time.time(),
                )
                logger.info(
                    "Order placed: %s (client_order_id: %s)", order_id, client_order_id,
                    extra={"order_id": order_id, "client_order_id": client_order_id, "market_ticker": ticker},
                )
                
                unmatched_fills = self._link_order_id(client_order_id, order_id)
                if metadata:
                    await self.ledger.record_order(metadata)
                if unmatched_fills:
                    await self._drain_unmatched_fills(client_order_id, unmatched_fills)
                if str(order_payload.get('status') or '').lower() in self.TERMINAL_ORDER_STATUSES:
                    self._handle_order_update({**order_payload, 'client_order_id': client_order_id})
                logger.info(
                    f"Order accepted; waiting for fill before updating position "
                    f"(order_id: {order_id}, client_order_id: {client_order_id})"
                )
            elif isinstance(order_response, dict) and order_response.get('not_submitted'):
                if metadata:
                    metadata['submission_started'] = False
                await self._discard_unsent_order(client_order_id)
            else:
                logger.error(f"Failed to place order: {order_response}")
                if metadata:
                    metadata['submission_uncertain'] = True
        
        except Exception as e:
            logger.error(f"Error executing trade (client_order_id: {client_order_id}): {e}", exc_info=True)
            if metadata:
                metadata['submission_uncertain'] = True
    
    async def _batch_flush_loop(self):
        """
        Background task to periodically flush order queue.
        Runs continuously while executor is active.
        """
        logger.info(f"Started batch flush loop (interval: {self.batch_flush_interval}s)")
        
        while self.running:
            try:
                await asyncio.sleep(self.batch_flush_interval)

                if getattr(self, '_entries_blocked', False):
                    break
                
                # Flush pending orders
                if getattr(self, "submission_guard", None) is not None:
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
                                    await self._discard_unsent_order(result_client_order_id)
                                else:
                                    metadata = self.trade_metadata.get(result_client_order_id)
                                    if metadata:
                                        metadata['submission_uncertain'] = True
                self._active_batch_flush = None
                if getattr(self, '_entries_blocked', False):
                    break
            
            except asyncio.CancelledError:
                logger.info("Batch flush loop cancelled")
                break
            except Exception as e:
                logger.error(f"Error in batch flush loop: {e}", exc_info=True)
    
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
    
    async def get_pending_orders_stats(self) -> Dict[str, Any]:
        """
        Get statistics about pending orders.
        
        Returns:
            Dict with pending order statistics
        """
        risk_reservations = await self.position_manager.get_pending_orders()
        async with self.pending_lock:
            current_time = time.time()
            pending_orders = []
            
            for client_order_id, (timestamp, retry_count) in self.pending_client_order_ids.items():
                age_seconds = current_time - timestamp
                pending_orders.append({
                    'client_order_id': client_order_id,
                    'age_seconds': age_seconds,
                    'retry_count': retry_count
                })
            
            # Sort by age (oldest first)
            pending_orders.sort(key=lambda x: x['age_seconds'], reverse=True)
            
            return {
                'total_pending': len(pending_orders),
                'oldest_age_seconds': pending_orders[0]['age_seconds'] if pending_orders else 0,
                'total_retries': sum(o['retry_count'] for o in pending_orders),
                'risk_reserved_orders': len(risk_reservations),
                'risk_reserved_exposure': sum(
                    order.get('exposure', 0.0)
                    for order in risk_reservations
                ),
                'pending_orders': pending_orders[:10]  # Return top 10 oldest
            }
    
    def block_new_entries(self, reason: str = "exit_only"):
        """Synchronous admission barrier, before shutdown's first await."""
        self._entries_blocked = True
        self._entry_block_reason = reason
        client = getattr(self, 'kalshi_client', None)
        if client is not None and hasattr(client, 'block_new_entries'):
            client.block_new_entries()

    async def pause_entries(self) -> Dict[str, Any]:
        """Reversibly pause new entries without disrupting exit management."""
        self._operator_paused = True
        await self._discard_queued_entries()
        return {"mode": self.trading_mode(), "reason": "operator_pause"}

    def resume_entries(self) -> Dict[str, Any]:
        """Resume a reversible pause, refusing to override a hard halt."""
        if getattr(self, "read_only", False):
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
        if getattr(self, "read_only", False):
            return "standby_read_only"
        if self._entries_blocked or self._order_group_triggered:
            return "exit_only"
        if getattr(self, '_operator_paused', False):
            return "paused"
        return "active"

    async def operator_kill(self) -> Dict[str, Any]:
        """Trigger exchange-native cancellation and remain in exit-only mode."""
        self.block_new_entries("operator_kill")
        await self._discard_queued_entries()
        errors = []
        if self.submissions_enabled and not getattr(self, "read_only", False):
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
        snapshot = self.hard_risk.snapshot(await self.position_manager.get_pending_orders())
        snapshot.update({
            "mode": self.trading_mode(),
            "block_reason": self._entry_block_reason,
            "order_group_triggered": self._order_group_triggered,
            "execution_quality_suspension_reason": getattr(
                self, "_execution_quality_suspension_reason", None
            ),
        })
        return snapshot

    async def _discard_unsent_order(self, client_order_id: str):
        metadata = self.trade_metadata.get(client_order_id)
        if metadata and (
            metadata.get('order_id') or metadata.get('submission_started')
            or metadata.get('submission_uncertain') or metadata.get('filled_size', 0)
        ):
            return
        await self._drop_order_state(client_order_id)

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
        client = getattr(self, 'kalshi_client', None)
        if client is not None and hasattr(client, 'discard_queued_entries'):
            discarded.extend(await client.discard_queued_entries())
        for order in discarded:
            await self._discard_unsent_order(order['client_order_id'])
        if discarded:
            logger.warning("Shutdown discarded %d unsent entry orders", len(discarded))

    async def _resolve_unknown_submission(self, client_order_id: str, metadata: Dict[str, Any]):
        """Look up an uncertain submission; a missing page/result is NOT zero risk."""
        client = getattr(self, 'kalshi_client', None)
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
        busy = busy or bool(getattr(self, '_background_tasks', set()))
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
        worker = getattr(self, 'order_worker_task', None)
        if not self.order_queue.empty() and (worker is None or worker.done()):
            # A stopped/missing worker must still be able to execute queued exits.
            self.running = True
            self.order_worker_task = asyncio.create_task(self._order_worker_loop())
        try:
            # Timeout cancels only the join waiter, never the submitting worker.
            await asyncio.wait_for(self.order_queue.join(), timeout=timeout)
        except asyncio.TimeoutError:
            return await self._shutdown_risk_report(busy=True)

        if getattr(self, '_active_batch_flush', None) is not None:
            batch_task = getattr(self, 'batch_task', None)
            if batch_task is not None:
                _, pending = await asyncio.wait({batch_task}, timeout=timeout)
                if pending:
                    return await self._shutdown_risk_report(busy=True)

        # Client-queued exits predate the barrier; process them via the existing
        # batch result handler, not an untracked final flush.
        client = getattr(self, 'kalshi_client', None)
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

        tasks = set(getattr(self, '_background_tasks', set()))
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
            'order_worker_task', 'cleanup_task', 'batch_task',
            'reconciliation_task', 'quality_monitor_task',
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
                await self._discard_unsent_order(client_order_id)
            elif metadata:
                # Exit-only _process_order bypasses client batching.
                await self._process_order({**metadata, 'size': params['count']})

    async def close_trade(
        self,
        trade_id: str,
        exit_price: int,
        fees_paid: float,
        close_reason: str = 'manual'
    ):
        """
        Record a trade exit for metrics tracking.
        
        Args:
            trade_id: Client order ID from entry
            exit_price: Exit price in cents
            fees_paid: Total fees paid in dollars
            close_reason: Reason for closing ('profit', 'loss', 'timeout', 'manual')
        """
        await self.metrics_tracker.record_trade_exit(
            trade_id=trade_id,
            exit_price=exit_price,
            fees_paid=fees_paid,
            close_reason=close_reason
        )
        
        # Clean up metadata and exchange order lookup.
        self._remove_order_metadata(trade_id)
        
        logger.info(f"Trade {trade_id} closed at {exit_price} (reason: {close_reason})")
    
    def get_metrics_summary(self, hours: Optional[int] = None) -> Dict:
        """Get performance metrics summary."""
        return self.metrics_tracker.get_overall_stats(hours=hours)

    def get_execution_quality_summary(self) -> Dict[str, Any]:
        """Return the rolling execution-quality diagnostic snapshot."""
        return self._quality_engine().snapshot()
    
    def print_metrics(self, hours: Optional[int] = None):
        """Print formatted metrics summary."""
        self.metrics_tracker.print_summary(hours=hours)
    
    async def stop(self):
        """Stop safely; a false safe_to_disconnect result requires continued tracking."""
        if getattr(self, "read_only", False):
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
    
    def get_queue_stats(self) -> Dict[str, Any]:
        """
        Get order queue statistics.
        
        Returns:
            Dict with queue stats
        """
        return {
            'queue_size': self.order_queue.qsize(),
            'max_queue_size': self.order_queue.maxsize,
            'pending_orders': len(self.pending_client_order_ids),
            'risk_reserved_orders': len(self.position_manager.pending_orders),
            'queue_utilization': self.order_queue.qsize() / self.order_queue.maxsize
        }
