"""Exchange lifecycle state machine and runtime supervisor.

The lifecycle is deliberately separate from strategy qualification.  A valid
opportunity is not executable unless the exchange, market-data feed, and local
account state are all safe for new risk.
"""

from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, Optional

from ..utils.logger import get_logger

logger = get_logger(__name__)


class ExchangeLifecycleState(str, Enum):
    STARTING = "STARTING"
    RECONCILING = "RECONCILING"
    READY = "READY"
    TRADING = "TRADING"
    PAUSED = "PAUSED"
    EXIT_ONLY = "EXIT_ONLY"
    SHUTTING_DOWN = "SHUTTING_DOWN"


@dataclass(frozen=True)
class LifecycleTransition:
    previous: str
    current: str
    reason: str
    timestamp: str
    details: Dict[str, Any]


class InvalidLifecycleTransition(RuntimeError):
    """Raised when code attempts to bypass a required lifecycle phase."""


class ExchangeLifecycle:
    """Deterministic state machine for exchange-wide trading permission."""

    _ALLOWED = {
        ExchangeLifecycleState.STARTING: {
            ExchangeLifecycleState.RECONCILING,
            ExchangeLifecycleState.EXIT_ONLY,
            ExchangeLifecycleState.SHUTTING_DOWN,
        },
        ExchangeLifecycleState.RECONCILING: {
            ExchangeLifecycleState.READY,
            ExchangeLifecycleState.PAUSED,
            ExchangeLifecycleState.EXIT_ONLY,
            ExchangeLifecycleState.SHUTTING_DOWN,
        },
        ExchangeLifecycleState.READY: {
            ExchangeLifecycleState.TRADING,
            ExchangeLifecycleState.PAUSED,
            ExchangeLifecycleState.EXIT_ONLY,
            ExchangeLifecycleState.SHUTTING_DOWN,
        },
        ExchangeLifecycleState.TRADING: {
            ExchangeLifecycleState.PAUSED,
            ExchangeLifecycleState.EXIT_ONLY,
            ExchangeLifecycleState.SHUTTING_DOWN,
        },
        ExchangeLifecycleState.PAUSED: {
            ExchangeLifecycleState.RECONCILING,
            ExchangeLifecycleState.EXIT_ONLY,
            ExchangeLifecycleState.SHUTTING_DOWN,
        },
        ExchangeLifecycleState.EXIT_ONLY: {ExchangeLifecycleState.SHUTTING_DOWN},
        ExchangeLifecycleState.SHUTTING_DOWN: set(),
    }

    _PAUSE_WORDS = ("maintenance", "pause", "halt", "suspend")
    _CLOSED_EVENTS = {"closed", "determined", "settled", "finalized"}

    def __init__(self) -> None:
        self.state = ExchangeLifecycleState.STARTING
        self.pause_reasons: Dict[str, Dict[str, Any]] = {}
        self.market_states: Dict[str, Dict[str, Any]] = {}
        self.last_exchange_status: Dict[str, Any] = {}
        self.last_schedule: Dict[str, Any] = {}
        self.last_announcements: list[Dict[str, Any]] = []
        self.history: list[LifecycleTransition] = []
        self.reason = "process_start"

    @staticmethod
    def _dict(value: Any) -> Dict[str, Any]:
        if isinstance(value, dict):
            return dict(value)
        if hasattr(value, "to_dict"):
            result = value.to_dict()
            return result if isinstance(result, dict) else {}
        return {}

    @staticmethod
    def _time(value: Any) -> Optional[datetime]:
        if isinstance(value, datetime):
            parsed = value
        elif isinstance(value, str) and value:
            try:
                parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            except ValueError:
                return None
        else:
            return None
        return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed

    def transition(
        self, target: ExchangeLifecycleState, reason: str, **details: Any
    ) -> bool:
        if target == self.state:
            self.reason = reason
            return False
        if target not in self._ALLOWED[self.state]:
            raise InvalidLifecycleTransition(
                f"Cannot transition {self.state.value} -> {target.value}: {reason}"
            )
        previous = self.state
        self.state = target
        self.reason = reason
        event = LifecycleTransition(
            previous=previous.value,
            current=target.value,
            reason=reason,
            timestamp=datetime.now(timezone.utc).isoformat(),
            details=details,
        )
        self.history.append(event)
        logger.warning(
            "Exchange lifecycle %s -> %s: %s", previous.value, target.value, reason
        )
        return True

    def begin_reconciliation(self, reason: str = "startup_reconciliation") -> bool:
        return self.transition(ExchangeLifecycleState.RECONCILING, reason)

    def reconciliation_complete(self, summary: Dict[str, Any]) -> bool:
        status = str(summary.get("status", "")).lower()
        if status not in {"completed", "recoverable_drift", "standby_read_only"}:
            return self.exit_only("reconciliation_divergence", summary=summary)
        if self.pause_reasons:
            if self.state == ExchangeLifecycleState.RECONCILING:
                return self.transition(
                    ExchangeLifecycleState.PAUSED,
                    "exchange_controls_paused",
                    blockers=sorted(self.pause_reasons),
                )
            self.reason = "exchange_controls_paused"
            return False
        changed = self.transition(
            ExchangeLifecycleState.READY, "reconciliation_complete", summary=summary
        )
        return changed

    def enable_trading(self) -> bool:
        if self.pause_reasons:
            raise InvalidLifecycleTransition("Cannot trade while pause reasons are active")
        return self.transition(ExchangeLifecycleState.TRADING, "entry_trading_enabled")

    def pause(self, reason: str, **details: Any) -> bool:
        self.pause_reasons[reason] = details
        if self.state in {
            ExchangeLifecycleState.READY,
            ExchangeLifecycleState.TRADING,
            ExchangeLifecycleState.RECONCILING,
        }:
            return self.transition(ExchangeLifecycleState.PAUSED, reason, **details)
        return False

    def clear_pause(self, reason: str) -> bool:
        self.pause_reasons.pop(reason, None)
        if self.state == ExchangeLifecycleState.PAUSED and not self.pause_reasons:
            return self.transition(
                ExchangeLifecycleState.RECONCILING, "pause_cleared_reconciliation_required"
            )
        return False

    def exit_only(self, reason: str, **details: Any) -> bool:
        if self.state in {
            ExchangeLifecycleState.EXIT_ONLY,
            ExchangeLifecycleState.SHUTTING_DOWN,
        }:
            return False
        return self.transition(ExchangeLifecycleState.EXIT_ONLY, reason, **details)

    def record_exchange_status(self, value: Any) -> bool:
        status = self._dict(value)
        self.last_exchange_status = status
        exchange_active = bool(status.get("exchange_active", False))
        trading_active = bool(status.get("trading_active", False))
        changed = False
        if not exchange_active:
            changed = self.pause("exchange_inactive", status=status)
        else:
            changed = self.clear_pause("exchange_inactive")
        if not trading_active:
            changed = self.pause("trading_paused", status=status) or changed
        else:
            changed = self.clear_pause("trading_paused") or changed
        return changed

    def record_schedule(self, value: Any, now: Optional[datetime] = None) -> bool:
        schedule = self._dict(value)
        self.last_schedule = schedule
        payload = self._dict(schedule.get("schedule")) or schedule
        current = now or datetime.now(timezone.utc)
        if current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        active = None
        for raw in payload.get("maintenance_windows", []) or []:
            window = self._dict(raw)
            start = self._time(window.get("start_datetime") or window.get("start_time"))
            end = self._time(window.get("end_datetime") or window.get("end_time"))
            if start and end and start <= current <= end:
                active = window
                break
        if active is not None:
            return self.pause("scheduled_maintenance", window=active)
        return self.clear_pause("scheduled_maintenance")

    def record_announcements(self, value: Any) -> bool:
        payload = self._dict(value)
        raw_items = payload.get("announcements", value if isinstance(value, list) else [])
        items = [self._dict(item) for item in (raw_items or [])]
        self.last_announcements = items
        active = [
            item for item in items
            if str(item.get("status", "active")).lower() == "active"
            and any(
                word in f"{item.get('type', '')} {item.get('message', '')}".lower()
                for word in self._PAUSE_WORDS
            )
        ]
        if active:
            return self.pause("exchange_announcement", announcements=active)
        return self.clear_pause("exchange_announcement")

    def record_market_event(self, value: Any, now: Optional[datetime] = None) -> bool:
        envelope = self._dict(value)
        message = self._dict(envelope.get("msg")) or envelope
        ticker = str(message.get("market_ticker") or message.get("ticker") or "")
        event = str(message.get("event_type") or message.get("type") or "").lower()
        if ticker:
            self.market_states[ticker] = dict(message)
        market_pause = f"market_deactivated:{ticker or 'unknown'}"
        if event in {"deactivated", "inactive"}:
            return self.pause(market_pause, ticker=ticker, event=event)
        if event in {"activated", "active"}:
            return self.clear_pause(market_pause)
        if event == "close_date_updated":
            close_time = self._time(
                message.get("close_time") or message.get("close_date")
                or message.get("new_close_time")
            )
            current = now or datetime.now(timezone.utc)
            if current.tzinfo is None:
                current = current.replace(tzinfo=timezone.utc)
            if close_time and close_time <= current:
                return self.exit_only("market_early_close", ticker=ticker, close_time=str(close_time))
            return False
        if event in self._CLOSED_EVENTS:
            return self.exit_only(f"market_{event}", ticker=ticker)
        return False

    def record_authentication_failure(self, count: int, threshold: int) -> bool:
        if count >= threshold:
            return self.exit_only(
                "authentication_failures", count=count, threshold=threshold
            )
        return False

    def record_feed_state(self, connected: bool) -> bool:
        return False if connected else self.exit_only("exchange_feed_lost")

    def shutdown(self) -> bool:
        if self.state == ExchangeLifecycleState.SHUTTING_DOWN:
            return False
        return self.transition(ExchangeLifecycleState.SHUTTING_DOWN, "shutdown_requested")

    def snapshot(self) -> Dict[str, Any]:
        return {
            "state": self.state.value,
            "reason": self.reason,
            "pause_reasons": dict(self.pause_reasons),
            "exchange_status": dict(self.last_exchange_status),
            "announcements": list(self.last_announcements),
            "market_states": dict(self.market_states),
            "recent_transitions": [asdict(item) for item in self.history[-20:]],
        }


class ExchangeLifecycleSupervisor:
    """Connect lifecycle signals to exchange APIs and executor admission controls."""

    def __init__(
        self,
        client: Any,
        executor: Any,
        *,
        poll_interval_seconds: float = 15.0,
        auth_failure_threshold: int = 3,
        trading_enabled: bool = True,
        position_manager: Any = None,
    ) -> None:
        self.client = client
        self.executor = executor
        self.machine = ExchangeLifecycle()
        self.poll_interval_seconds = poll_interval_seconds
        self.auth_failure_threshold = auth_failure_threshold
        self.trading_enabled = trading_enabled
        self.position_manager = position_manager
        self.task: Optional[asyncio.Task] = None
        self._startup_reconciled = False
        if hasattr(client, "on_api_error"):
            client.on_api_error(self.on_api_error)
        if hasattr(client, "on_market_update"):
            client.on_market_update(self.on_market_update)
        if hasattr(executor, "on_reconciliation_alert"):
            executor.on_reconciliation_alert(self.on_reconciliation_divergence)

    def _schedule_sync(self) -> None:
        try:
            task = asyncio.create_task(self._sync_executor())
        except RuntimeError:
            return
        if hasattr(self.executor, "_log_background_task_result"):
            task.add_done_callback(self.executor._log_background_task_result)

    async def _sync_executor(self) -> None:
        state = self.machine.state
        if state in {
            ExchangeLifecycleState.STARTING,
            ExchangeLifecycleState.RECONCILING,
            ExchangeLifecycleState.PAUSED,
        }:
            await self.executor.pause_entries()
        elif state == ExchangeLifecycleState.TRADING:
            self.executor.resume_entries()
        elif state in {
            ExchangeLifecycleState.EXIT_ONLY,
            ExchangeLifecycleState.SHUTTING_DOWN,
        }:
            self.executor.block_new_entries(self.machine.reason)

    async def prepare(self) -> None:
        self.machine.begin_reconciliation()
        await self._sync_executor()
        await self.client.subscribe_market_lifecycle()
        await self.refresh_exchange_controls()

    async def activate(self, reconciliation: Dict[str, Any]) -> None:
        self._startup_reconciled = True
        self.machine.reconciliation_complete(reconciliation)
        if self.machine.state == ExchangeLifecycleState.READY and self.trading_enabled:
            self.machine.enable_trading()
        await self._sync_executor()
        if self.task is None:
            self.task = asyncio.create_task(self._monitor())

    async def refresh_exchange_controls(self) -> None:
        status, schedule, announcements = await asyncio.gather(
            self.client.get_exchange_status(),
            self.client.get_exchange_schedule(),
            self.client.get_exchange_announcements(),
        )
        self.machine.record_exchange_status(status)
        self.machine.record_schedule(schedule)
        self.machine.record_announcements(announcements)

    async def _recover_after_pause(self) -> None:
        if not self._startup_reconciled or self.machine.state != ExchangeLifecycleState.RECONCILING:
            return
        summary = await self.executor.run_continuous_reconciliation_once()
        self.machine.reconciliation_complete(summary)
        if self.machine.state == ExchangeLifecycleState.READY and self.trading_enabled:
            self.machine.enable_trading()

    async def poll_once(self) -> None:
        stream = getattr(self.client, "stream_ws", None)
        connected = bool(
            getattr(self.client, "connected", False)
            and getattr(stream, "websocket", None)
        )
        self.machine.record_feed_state(connected)
        if self.machine.state != ExchangeLifecycleState.EXIT_ONLY:
            await self.refresh_exchange_controls()
            await self._recover_after_pause()
        await self._sync_executor()

    async def _monitor(self) -> None:
        while self.machine.state != ExchangeLifecycleState.SHUTTING_DOWN:
            try:
                await asyncio.sleep(self.poll_interval_seconds)
                await self.poll_once()
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Exchange lifecycle refresh failed")

    def on_api_error(self, _event: Dict[str, Any]) -> None:
        changed = self.machine.record_authentication_failure(
            int(getattr(self.client, "auth_error_count", 0)),
            self.auth_failure_threshold,
        )
        if changed:
            self.executor.block_new_entries(self.machine.reason)

    def on_market_update(self, event: Dict[str, Any]) -> None:
        envelope = self.machine._dict(event)
        message = self.machine._dict(envelope.get("msg")) or envelope
        ticker = str(message.get("market_ticker") or message.get("ticker") or "")
        event_type = str(message.get("event_type") or message.get("type") or "").lower()
        if self.position_manager is not None and ticker:
            flags = None
            if event_type in {"closed", "determined"}:
                flags = {"settlement_pending": True, "unresolved": False}
            elif event_type in {"settled", "finalized", "activated", "active"}:
                flags = {"settlement_pending": False, "unresolved": False}
            elif event_type in {"deactivated", "inactive"}:
                flags = {"unresolved": True}
            if flags is not None:
                try:
                    task = asyncio.create_task(
                        self.position_manager.mark_market_risk_state(ticker, **flags)
                    )
                except RuntimeError:
                    task = None
                if task is not None and hasattr(self.executor, "_log_background_task_result"):
                    task.add_done_callback(self.executor._log_background_task_result)
        # The lifecycle stream is exchange-wide and often replays ordinary
        # closes while startup is still reconciling thousands of markets. Do
        # not let an unrelated historical market close hard-stop an executor
        # before its account state has even been restored.
        if not self._startup_reconciled:
            if ticker:
                self.machine.market_states[ticker] = dict(message)
            return
        if ticker and self.position_manager is not None and hasattr(
            self.position_manager, "get_position"
        ):
            try:
                task = asyncio.create_task(
                    self._apply_market_event_if_exposed(event, ticker)
                )
            except RuntimeError:
                task = None
            if task is not None and hasattr(self.executor, "_log_background_task_result"):
                task.add_done_callback(self.executor._log_background_task_result)
            return
        if self.machine.record_market_event(event):
            if self.machine.state == ExchangeLifecycleState.EXIT_ONLY:
                self.executor.block_new_entries(self.machine.reason)
            else:
                self._schedule_sync()

    async def _apply_market_event_if_exposed(
        self, event: Dict[str, Any], ticker: str
    ) -> None:
        """Apply a market-wide hard stop only when this account has exposure."""
        position = await self.position_manager.get_position(ticker)
        pending = []
        if hasattr(self.position_manager, "get_pending_orders"):
            pending = await self.position_manager.get_pending_orders()
        has_pending = any(
            str(order.get("ticker") or "") == ticker for order in (pending or [])
        )
        if position is None and not has_pending:
            return
        if self.machine.record_market_event(event):
            if self.machine.state == ExchangeLifecycleState.EXIT_ONLY:
                self.executor.block_new_entries(self.machine.reason)
            else:
                await self._sync_executor()

    def on_reconciliation_divergence(self, summary: Dict[str, Any]) -> None:
        self.force_exit_only("reconciliation_divergence", summary=summary)

    def force_exit_only(self, reason: str, **details: Any) -> None:
        self.machine.exit_only(reason, **details)
        self.executor.block_new_entries(self.machine.reason)

    async def operator_pause(self) -> Dict[str, Any]:
        self.machine.pause("operator_pause")
        await self._sync_executor()
        return self.machine.snapshot()

    async def operator_resume(self) -> Dict[str, Any]:
        self.machine.clear_pause("operator_pause")
        await self._recover_after_pause()
        await self._sync_executor()
        return self.machine.snapshot()

    async def operator_kill(self) -> Dict[str, Any]:
        self.force_exit_only("operator_kill")
        result = await self.executor.operator_kill()
        return {**result, "exchange_lifecycle": self.machine.snapshot()}

    async def stop(self) -> None:
        self.machine.shutdown()
        await self._sync_executor()
        if self.task and self.task is not asyncio.current_task():
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass
        self.task = None

    def snapshot(self) -> Dict[str, Any]:
        return self.machine.snapshot()
