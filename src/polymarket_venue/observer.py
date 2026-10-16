"""Phase 0: measure whether Polymarket lags Pinnacle enough to trade. No orders.

For every Pinnodds alert that matches a Polymarket game, the observer records
each outcome's Polymarket book at alert receipt and how it moves over the next
``window_seconds``:

- ``tradeable_at_receipt``: the strategy's entry rule (net edge after spread and
  round-trip taker fees >= min edge, spread <= max spread) held at receipt.
- ``survived_delay``: Polymarket holds marketable sports orders for the
  market's ``secondsDelay`` before matching
  (https://docs.polymarket.com/concepts/order-lifecycle). True when the receipt
  ask was still offered once that delay had passed, i.e. an order sent at
  receipt could still have filled at its limit.
- ``first_ask_change_ms`` / ``gap_closed_ms`` / ``converged_ms``: when the ask
  first moved, when the edge fell below the threshold, and when the mid
  reached fair value.
- ``survived_execution_horizon``: the fee-adjusted edge and reference-size
  liquidity remained at the full queue + request-tail + exchange-delay horizon.
  Missing delay or a horizon outside the observation window remains unknown.
  This is a quote observation, never a claimed fill or realized profit.

When the same event's Kalshi market is known, Kalshi is sampled at the same
checkpoints for a side-by-side comparison. Records are appended as JSON lines;
``scripts/polymarket_lag_report.py`` summarizes them. Observation never
touches trading: every failure is logged and swallowed.
"""

from __future__ import annotations

import asyncio
import json
import time
from collections import Counter, OrderedDict
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple

from src.utils.logger import get_logger
from src.venues.base import BookTop, net_scalp_edge

from .catalog import PolymarketCatalog
from .delay import DelayBudget
from .market_stream import PolymarketMarketStream
from .matcher import PolymarketMatch, PolymarketMatcher

logger = get_logger(__name__)

CHECKPOINTS = (0.5, 1, 2, 3, 5, 10, 20, 30)
STATS_INTERVAL_SECONDS = 300
# Alerts already observed, remembered so a re-processed alert is not observed twice.
MAX_REMEMBERED_ALERTS = 10000
# (ticker, current top, per-contract fee at a price) for one Pinnacle outcome.
KalshiQuote = Callable[[str, str], Optional[Tuple[str, BookTop, Callable[[float], float]]]]


def _round(value: Optional[float], digits: int = 6) -> Optional[float]:
    return None if value is None else round(value, digits)


class PolymarketLagObserver:
    def __init__(
        self,
        catalog: PolymarketCatalog,
        stream: PolymarketMarketStream,
        matcher: PolymarketMatcher,
        *,
        output_path: Path,
        min_edge: float,
        max_spread: float,
        convergence: float,
        window_seconds: float = 30,
        reference_size: float = 10,
        max_active: int = 200,
        kalshi_quote: Optional[KalshiQuote] = None,
    ):
        self.catalog, self.stream, self.matcher = catalog, stream, matcher
        self.output_path = Path(output_path)
        self.min_edge, self.max_spread, self.convergence = min_edge, max_spread, convergence
        self.window_seconds = window_seconds
        self.reference_size = reference_size
        self.max_active = max_active
        self.kalshi_quote = kalshi_quote
        self.delay_budget = DelayBudget()
        self.stats: Counter = Counter()
        self._active: set[asyncio.Task] = set()
        self._watchers: Dict[str, List[Callable[[], None]]] = {}
        self._observed_alerts: OrderedDict = OrderedDict()
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=1000)
        self._writer: Optional[asyncio.Task] = None
        self._stats_task: Optional[asyncio.Task] = None
        stream.books.on_update(self._on_book_update)

    # ------------------------------------------------------------------ lifecycle
    async def start(self) -> None:
        self.output_path.parent.mkdir(parents=True, exist_ok=True)
        await self.catalog.start()
        await self.stream.start()
        await self.matcher.start()
        self._writer = asyncio.create_task(self._write_loop(), name="polymarket-observer-writer")
        self._stats_task = asyncio.create_task(self._stats_loop(), name="polymarket-observer-stats")
        logger.info("Polymarket lag observer writing to %s", self.output_path)

    async def stop(self) -> None:
        for task in list(self._active):
            task.cancel()
        await asyncio.gather(*self._active, return_exceptions=True)
        if self._stats_task is not None:
            self._stats_task.cancel()
            await asyncio.gather(self._stats_task, return_exceptions=True)
        self._enqueue({"type": "stats", "observed_at": time.time(), **self.stats})
        if self._writer is not None:
            try:
                await asyncio.wait_for(self._queue.join(), timeout=2)
            except asyncio.TimeoutError:
                pass
            self._writer.cancel()
            await asyncio.gather(self._writer, return_exceptions=True)
        await self.matcher.stop()
        await self.stream.stop()
        await self.catalog.stop()

    # ------------------------------------------------------------------ intake
    def on_normalized(self, pinnacle_event: Mapping[str, Any], normalized: Mapping[str, Any]) -> None:
        """Pipeline hook: called with every normalized Pinnacle alert."""
        try:
            self.stats["alerts"] += 1
            match, reason = self.matcher.match(normalized)
            self.stats[reason] += 1
            if match is None:
                return
            alert_key = self._alert_key(pinnacle_event, normalized)
            if alert_key is not None and alert_key in self._observed_alerts:
                # The same alert again (e.g. re-evaluated once its match landed).
                self.stats["duplicate_alert"] += 1
                return
            if len(self._active) >= self.max_active:
                self.stats["dropped_capacity"] += 1
                return
            task = asyncio.create_task(self._observe(pinnacle_event, normalized, match))
            self._active.add(task)
            task.add_done_callback(self._active.discard)
            if alert_key is not None:
                self._observed_alerts[alert_key] = None
                while len(self._observed_alerts) > MAX_REMEMBERED_ALERTS:
                    self._observed_alerts.popitem(last=False)
        except Exception:
            self.stats["observer_errors"] += 1
            logger.exception("Polymarket observation failed to start")

    @staticmethod
    def _alert_key(pinnacle_event: Mapping[str, Any], normalized: Mapping[str, Any]) -> Optional[Tuple[str, str]]:
        """(alert id, event id) identifying one Pinnodds alert, or None without an alert id."""
        alert_id = (pinnacle_event.get("_latency_alert") or {}).get("alert_id")
        if not alert_id:
            return None
        return str(alert_id), str(normalized.get("event_id"))

    # ------------------------------------------------------------------ observation
    def _poly_fee(self, outcome) -> Optional[Callable[[float], float]]:
        if outcome.fee is None:
            return None
        size = self.reference_size
        return lambda price: outcome.fee.order_fee(price, size) / size

    def _sample(self, top: BookTop, fair: float, fee, offset: float) -> Dict[str, Any]:
        edge = net_scalp_edge(fair, top, fee=fee) if fee is not None and top.ready else None
        return {
            "t": round(offset, 3), "bid": top.bid, "ask": top.ask, "bid_size": top.bid_size,
            "ask_size": top.ask_size, "ready": top.ready, "age_s": _round(top.age_seconds, 3),
            "edge": _round(edge),
        }

    def _tradeable(self, sample: Mapping[str, Any]) -> bool:
        return (
            sample["edge"] is not None and sample["edge"] >= self.min_edge
            and sample["ask"] - sample["bid"] <= self.max_spread + 1e-9
        )

    async def _observe(self, pinnacle_event, normalized, match: PolymarketMatch) -> None:
        try:
            await self._observe_unsafe(pinnacle_event, normalized, match)
        except asyncio.CancelledError:
            raise
        except Exception:
            self.stats["observer_errors"] += 1
            logger.exception("Polymarket observation failed")

    async def _observe_unsafe(self, pinnacle_event, normalized, match: PolymarketMatch) -> None:
        alert = pinnacle_event.get("_latency_alert") or {}
        receipt_ns = pinnacle_event.get("alert_received_monotonic_ns") or time.monotonic_ns()
        elapsed = lambda: (time.monotonic_ns() - receipt_ns) / 1e9  # noqa: E731
        await self.stream.subscribe([outcome.asset_id for outcome in match.game.outcomes],
                                    game_start=match.game.start)

        tracks: Dict[str, Dict[str, Any]] = {}
        watchers: List[Tuple[str, Callable[[], None]]] = []
        for role, outcome in match.outcomes.items():
            fair = normalized.get(f"fair_{role}_prob")
            if fair is None:
                continue
            fee = self._poly_fee(outcome)
            baseline = self._sample(self.stream.books.top(outcome.asset_id), fair, fee, elapsed())
            track = {
                "name": outcome.name, "asset_id": outcome.asset_id, "fair": fair,
                "seconds_delay": outcome.seconds_delay, "tick_size": outcome.tick_size,
                "fee_rate": outcome.fee.rate if outcome.fee else None,
                "samples": [baseline],
                "tradeable_at_receipt": self._tradeable(baseline),
                "first_ask_change_ms": None, "gap_closed_ms": None, "converged_ms": None,
                "survived_delay": None, "ask_at_delay": None, "edge_after_delay": None,
                "execution_horizon_seconds": self.delay_budget.horizon(outcome.seconds_delay, elapsed()),
                "request_tail_seconds": self.delay_budget.tail(self.delay_budget.requests, self.delay_budget.request_floor),
                "queue_tail_seconds": self.delay_budget.tail(self.delay_budget.queues, self.delay_budget.queue_floor),
                "survived_execution_horizon": None, "edge_at_execution_horizon": None,
                "execution_horizon_sample_seconds": None,
            }
            if not baseline["ready"]:
                self.stats["book_not_ready"] += 1
            kalshi = self._kalshi_sample(str(normalized.get("event_id")), role, fair, elapsed())
            if kalshi is not None:
                track["kalshi"] = kalshi
            tracks[role] = track
        if not tracks:
            return
        try:
            for role, track in tracks.items():
                asset_id = track["asset_id"]
                fee = self._poly_fee(match.outcomes[role])
                watchers.append((asset_id, self._watch(asset_id, self._watcher(track, track["fair"], fee, elapsed))))
            delays = {track["seconds_delay"] for track in tracks.values() if track["seconds_delay"]}
            horizons = {track['execution_horizon_seconds'] for track in tracks.values()
                        if track['execution_horizon_seconds'] is not None}
            for checkpoint in sorted({*CHECKPOINTS, *delays, *horizons}):
                if checkpoint > self.window_seconds:
                    break
                await asyncio.sleep(max(0.0, checkpoint - elapsed()))
                for role, track in tracks.items():
                    outcome = match.outcomes[role]
                    sample = self._sample(
                        self.stream.books.top(outcome.asset_id), track["fair"],
                        self._poly_fee(outcome), elapsed(),
                    )
                    track["samples"].append(sample)
                    if checkpoint == track["seconds_delay"]:
                        self._record_delay(track, sample)
                    if checkpoint == track['execution_horizon_seconds']:
                        track['execution_horizon_sample_seconds'] = sample['t']
                        track['edge_at_execution_horizon'] = sample['edge']
                        if track['tradeable_at_receipt']:
                            track['survived_execution_horizon'] = bool(
                                not track.get('stream_interrupted') and sample['ready']
                                and self._tradeable(sample)
                                and sample['ask'] <= track['samples'][0]['ask'] + 1e-9
                                and sample['ask_size'] >= self.reference_size
                                and (track['gap_closed_ms'] is None
                                     or track['gap_closed_ms'] > checkpoint * 1000))
                    if "kalshi" in track:
                        later = self._kalshi_sample(
                            str(normalized.get("event_id")), role, track["fair"], elapsed())
                        if later is not None:
                            track["kalshi"]["samples"].extend(later["samples"])
            for track in tracks.values():
                if track["seconds_delay"] == 0:
                    self._record_delay(track, track["samples"][0])
        finally:
            for asset_id, callback in watchers:
                self._unwatch(asset_id, callback)
        if any(track["tradeable_at_receipt"] for track in tracks.values()):
            self.stats["tradeable_at_receipt"] += 1
        self._enqueue({
            "type": "observation", "observed_at": time.time(),
            "alert_id": alert.get("alert_id"), "pinnacle_event_id": normalized.get("event_id"),
            "sport": normalized.get("sport"),
            "home": normalized.get("home_name_original"), "away": normalized.get("away_name_original"),
            "alert_side": pinnacle_event.get("pinnodds_nvp_side"),
            "received_wall_time": pinnacle_event.get("received_at"),
            "polymarket": {
                "event_id": match.game.event_id, "title": match.game.title,
                "game_id": match.game.game_id, "neg_risk": match.game.neg_risk,
            },
            "stream_reconnects": self.stream.reconnects,
            "outcomes": tracks,
        })

    @staticmethod
    def _record_delay(track: Dict[str, Any], sample: Mapping[str, Any]) -> None:
        receipt = track["samples"][0]
        track["ask_at_delay"] = sample["ask"]
        track["edge_after_delay"] = sample["edge"]
        if track["tradeable_at_receipt"] and sample["ready"]:
            track["survived_delay"] = (
                sample["ask"] is not None and sample["ask"] <= receipt["ask"] + 1e-9
                and sample["ask_size"] > 0
            )

    def _watcher(self, track, fair, fee, elapsed) -> Callable[[], None]:
        receipt = track["samples"][0]

        def on_update() -> None:
            top = self.stream.books.top(track["asset_id"])
            if not top.ready:
                track["stream_interrupted"] = True
                return
            ms = round(elapsed() * 1000)
            if track["first_ask_change_ms"] is None and top.ask != receipt["ask"]:
                track["first_ask_change_ms"] = ms
            if track["tradeable_at_receipt"] and track["gap_closed_ms"] is None and fee is not None:
                edge = net_scalp_edge(fair, top, fee=fee)
                if edge is None or edge < self.min_edge:
                    track["gap_closed_ms"] = ms
            if (track["converged_ms"] is None and top.bid is not None and top.ask is not None
                    and fair - (top.bid + top.ask) / 2 <= self.convergence):
                track["converged_ms"] = ms

        return on_update

    def _kalshi_sample(self, event_id: str, role: str, fair: float, offset: float) -> Optional[Dict[str, Any]]:
        if self.kalshi_quote is None:
            return None
        try:
            quote = self.kalshi_quote(event_id, role)
        except Exception:
            logger.exception("Kalshi comparison quote failed")
            return None
        if quote is None:
            return None
        ticker, top, fee = quote
        sample = self._sample(top, fair, fee, offset)
        return {"ticker": ticker, "tradeable_at_receipt": self._tradeable(sample), "samples": [sample]}

    # ------------------------------------------------------------------ book fan-out
    def _watch(self, asset_id: str, callback: Callable[[], None]) -> Callable[[], None]:
        self._watchers.setdefault(asset_id, []).append(callback)
        return callback

    def _unwatch(self, asset_id: str, callback: Callable[[], None]) -> None:
        watchers = self._watchers.get(asset_id, [])
        if callback in watchers:
            watchers.remove(callback)
        if not watchers:
            self._watchers.pop(asset_id, None)

    def _on_book_update(self, asset_id: str) -> None:
        for callback in tuple(self._watchers.get(asset_id, ())):
            try:
                callback()
            except Exception:
                logger.exception("Polymarket book watcher failed")

    # ------------------------------------------------------------------ output
    def _enqueue(self, record: Dict[str, Any]) -> None:
        try:
            self._queue.put_nowait(record)
        except asyncio.QueueFull:
            self.stats["dropped_records"] += 1

    async def _write_loop(self) -> None:
        while True:
            record = await self._queue.get()
            try:
                line = json.dumps(record, default=str) + "\n"
                await asyncio.to_thread(self._append, line)
            except Exception:
                self.stats["write_failures"] += 1
                logger.exception("Could not write Polymarket observation")
            finally:
                self._queue.task_done()

    def _append(self, line: str) -> None:
        with self.output_path.open("a", encoding="utf-8") as handle:
            handle.write(line)

    async def _stats_loop(self) -> None:
        while True:
            await asyncio.sleep(STATS_INTERVAL_SECONDS)
            self._enqueue({"type": "stats", "observed_at": time.time(), **self.stats})
            logger.info("Polymarket observer: %s", dict(self.stats))
