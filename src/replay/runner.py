"""Replay captured inputs through the same live strategy callbacks."""

from __future__ import annotations

import asyncio
import inspect
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterable, Optional

from src.utils.logger import get_logger

logger = get_logger(__name__)


class SimulatedClock:
    def __init__(self):
        self._wall_time = datetime.fromtimestamp(0, timezone.utc)
        self._monotonic_ns = 0

    @property
    def wall_time(self) -> datetime:
        return self._wall_time

    def time(self) -> float:
        return self._wall_time.timestamp()

    def monotonic(self) -> float:
        return self._monotonic_ns / 1_000_000_000

    def monotonic_ns(self) -> int:
        return self._monotonic_ns

    def perf_counter(self) -> float:
        return self.monotonic()

    def advance(self, wall_time: datetime, monotonic_ns: int) -> None:
        self._wall_time = (
            wall_time.replace(tzinfo=timezone.utc) if wall_time.tzinfo is None else wall_time
        )
        self._monotonic_ns = int(monotonic_ns)


class ReplayRunner:
    """Orders events by durable sequence and invokes registered live handlers."""

    def __init__(
        self, handlers: Dict[str, Callable[[Dict[str, Any]], Any]],
        *, clock: Optional[SimulatedClock] = None, before_event: Optional[Callable[[Dict[str, Any]], Any]] = None,
    ):
        self.handlers = handlers
        self.clock = clock or SimulatedClock()
        self.before_event = before_event
        self.processed = 0
        # Set when the capture recorded dropped or unwritten events.
        self.capture_incomplete: Optional[Dict[str, Any]] = None

    @classmethod
    def from_bot(cls, bot: Any, *, clock: Optional[SimulatedClock] = None) -> "ReplayRunner":
        clock = clock or SimulatedClock()
        # Components may opt into an injected clock.  Live instances retain
        # the standard time module; replay replaces it with this clock.
        for component in (
            bot, getattr(bot, "executor", None),
            getattr(bot, "orderbook_manager", None),
            getattr(bot, "opportunity_scorer", None),
        ):
            if component is not None:
                component.clock = clock
        async def orderbook(payload: Dict[str, Any]) -> None:
            bot.kalshi_client._handle_orderbook_update(payload)

        async def order(payload: Dict[str, Any]) -> None:
            bot.kalshi_client._handle_order_update(payload)

        async def fill(payload: Dict[str, Any]) -> None:
            await bot.executor.handle_fill_update(payload)

        def before(event: Dict[str, Any]) -> None:
            setter = getattr(bot.executor, "set_replay_event", None)
            if setter:
                setter(str(event.get("capture_session_id")), int(event["sequence"]))

        return cls({
            "pinnodds_update": bot.handle_odds_update,
            "kalshi_orderbook_snapshot": orderbook,
            "kalshi_orderbook_delta": orderbook,
            "kalshi_order_update": order,
            "kalshi_fill_update": fill,
        }, clock=clock, before_event=before)

    async def run(self, events: Iterable[Dict[str, Any]]) -> int:
        ordered = sorted(events, key=lambda event: int(event["sequence"]))
        previous_monotonic = -1
        for event in ordered:
            if event["event_type"] in ("pinnodds_ws_pair", "betfair_entry_timing"):
                continue
            monotonic_ns = int(event["monotonic_ns"])
            if monotonic_ns < previous_monotonic:
                raise ValueError("Captured monotonic clock moved backwards")
            previous_monotonic = monotonic_ns
            wall_time = event["wall_time"]
            if isinstance(wall_time, str):
                wall_time = datetime.fromisoformat(wall_time.replace("Z", "+00:00"))
            self.clock.advance(wall_time, monotonic_ns)
            if self.before_event:
                result = self.before_event(event)
                if inspect.isawaitable(result):
                    await result
            if event["event_type"] == "capture_incomplete":
                self.capture_incomplete = event.get("payload") or {}
                logger.warning("Replaying an incomplete capture: %s", self.capture_incomplete)
            handler = self.handlers.get(event["event_type"])
            if handler:
                result = handler(event.get("normalized") or event.get("payload") or {})
                if inspect.isawaitable(result):
                    await result
            self.processed += 1
            await asyncio.sleep(0)
        return self.processed
