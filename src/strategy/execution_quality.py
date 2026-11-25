"""Execution-quality measurement, diagnostics, and entry suspension.

The engine deliberately keeps execution analytics separate from strategy edge.
All price measurements are in contract cents and all latencies are milliseconds.
Positive markout is favorable to the fill; positive slippage is unfavorable.
"""

from __future__ import annotations

import asyncio
import math
import time
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Deque, Dict, Iterable, Optional

from ..utils.logger import get_logger

logger = get_logger(__name__)


@dataclass(frozen=True)
class ExecutionQualityConfig:
    enabled: bool = True
    window_size: int = 500
    minimum_fills: int = 20
    max_ack_p95_ms: float = 1000.0
    max_cancel_p95_ms: float = 1500.0
    max_mean_slippage_cents: float = 1.0
    max_adverse_selection_rate: float = 0.60
    max_mean_fee_error_dollars: float = 0.01
    minimum_queue_samples: int = 20
    min_fill_probability: float = 0.20
    adverse_markout_horizon_ms: int = 1000
    adverse_markout_threshold_cents: float = 0.0
    queue_poll_interval_seconds: float = 1.0


def _percentile(values: Iterable[float], percentile: float) -> float:
    samples = sorted(float(value) for value in values)
    if not samples:
        return 0.0
    index = max(0, math.ceil(percentile * len(samples)) - 1)
    return samples[index]


def _distribution(values: Iterable[float]) -> Dict[str, float | int]:
    samples = [float(value) for value in values]
    if not samples:
        return {"count": 0, "mean": 0.0, "p50": 0.0, "p95": 0.0, "p99": 0.0}
    return {
        "count": len(samples),
        "mean": sum(samples) / len(samples),
        "p50": _percentile(samples, 0.50),
        "p95": _percentile(samples, 0.95),
        "p99": _percentile(samples, 0.99),
    }


def _parse_epoch(value: Any) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, (int, float)):
        raw = float(value)
        return raw / 1000.0 if raw > 10_000_000_000 else raw
    else:
        text = str(value).strip()
        if not text:
            return None
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            try:
                raw = float(text)
                return raw / 1000.0 if raw > 10_000_000_000 else raw
            except ValueError:
                return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def _finite_or_none(value: Any) -> Optional[float]:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        return None
    return float(value)


class ExecutionQualityEngine:
    """Collect rolling execution telemetry and pause entries on degradation."""

    MARKOUT_HORIZONS_MS = (100, 1000, 5000, 30000)

    def __init__(
        self,
        config: Optional[ExecutionQualityConfig] = None,
        *,
        mark_provider: Optional[Callable[[str, str], Optional[float]]] = None,
        suspend_callback: Optional[Callable[[str], Any]] = None,
    ) -> None:
        self.config = config or ExecutionQualityConfig()
        maxlen = self.config.window_size
        self.mark_provider = mark_provider
        self.suspend_callback = suspend_callback
        self.orders: Dict[str, Dict[str, Any]] = {}
        self.order_ids: Dict[str, str] = {}
        self.ack_latencies_ms: Deque[float] = deque(maxlen=maxlen)
        self.fill_latencies_ms: Deque[float] = deque(maxlen=maxlen)
        self.cancel_latencies_ms: Deque[float] = deque(maxlen=maxlen)
        self.fills: Deque[Dict[str, Any]] = deque(maxlen=maxlen)
        self.realized_exits: Deque[Dict[str, Any]] = deque(maxlen=maxlen)
        # Prior live runs may constrain admission, but must never count as
        # evidence collected by this run's deployment baseline.
        self.execution_history: Deque[Dict[str, Any]] = deque(maxlen=maxlen)
        self._net_execution_cache = None
        self.queue_outcomes: Deque[Dict[str, Any]] = deque(maxlen=maxlen)
        self.markouts: Dict[int, Deque[Dict[str, Any]]] = {
            horizon: deque(maxlen=maxlen) for horizon in self.MARKOUT_HORIZONS_MS
        }
        self._markout_tasks: set[asyncio.Task] = set()
        # Receives (kind, sample_id, details) for every latency-gate input, so
        # the evidence outlives the process. It must not block or raise.
        self.sample_sink: Optional[Callable[[str, str, Dict[str, Any]], Any]] = None
        self.suspended = False
        self.suspension_reason: Optional[str] = None
        self.suspended_at: Optional[float] = None

    def _publish_sample(self, kind: str, sample_id: str, details: Dict[str, Any]) -> None:
        if self.sample_sink is None:
            return
        try:
            self.sample_sink(kind, sample_id, details)
        except Exception:
            logger.exception("Could not record %s execution sample %s", kind, sample_id)

    def _prune_orders(self) -> None:
        limit = max(self.config.window_size * 2, 100)
        if len(self.orders) <= limit:
            return
        for client_order_id, order in list(self.orders.items()):
            if not order.get("terminal"):
                continue
            self.orders.pop(client_order_id, None)
            order_id = order.get("order_id")
            if order_id:
                self.order_ids.pop(str(order_id), None)
            if len(self.orders) <= limit:
                break

    @staticmethod
    def sport_from_ticker(ticker: str) -> str:
        return str(ticker or "unknown").split("-", 1)[0].upper() or "unknown"

    @staticmethod
    def time_to_start_bucket(start_time: Any, observed_at: Optional[float] = None) -> str:
        start = _parse_epoch(start_time)
        if start is None:
            return "unknown"
        seconds = start - (observed_at or time.time())
        if seconds <= 0:
            return "started"
        if seconds < 300:
            return "under_5m"
        if seconds < 1800:
            return "5m_to_30m"
        if seconds < 7200:
            return "30m_to_2h"
        if seconds < 43200:
            return "2h_to_12h"
        return "over_12h"

    def record_submission(
        self,
        client_order_id: str,
        *,
        ticker: str,
        side: str,
        action: str,
        expected_price_cents: float,
        quantity: int,
        sport: Optional[str] = None,
        start_time: Any = None,
        book_depth: Optional[float] = None,
        submitted_at: Optional[float] = None,
        reference_age_seconds: Optional[float] = None,
    ) -> None:
        self._prune_orders()
        now = submitted_at or time.time()
        self.orders[client_order_id] = {
            "client_order_id": client_order_id,
            "ticker": ticker,
            "sport": sport or self.sport_from_ticker(ticker),
            "side": side,
            "action": action,
            "expected_price_cents": float(expected_price_cents),
            "quantity": float(quantity),
            "submitted_at": now,
            "submitted_monotonic": time.perf_counter(),
            "time_to_start": self.time_to_start_bucket(start_time, now),
            "book_depth": float(book_depth) if book_depth is not None else None,
            # Age of the oldest Pinnacle price behind an entry, for markout analysis.
            "reference_age_seconds": _finite_or_none(reference_age_seconds),
            "filled_quantity": 0,
        }

    def record_ack(
        self,
        client_order_id: str,
        order_id: str,
        *,
        latency_ms: Optional[float] = None,
    ) -> None:
        order = self.orders.get(client_order_id)
        if order is None:
            return
        if order.get("ack_latency_ms") is not None:
            if order_id:
                self.order_ids[str(order_id)] = client_order_id
            return
        measured = latency_ms
        if measured is None:
            measured = (time.perf_counter() - order["submitted_monotonic"]) * 1000.0
        order["order_id"] = str(order_id)
        order["ack_latency_ms"] = float(measured)
        self.order_ids[str(order_id)] = client_order_id
        self.ack_latencies_ms.append(float(measured))
        self._publish_sample("ack", f"ack:{client_order_id}",
                             {"ticker": order["ticker"], "latency_ms": float(measured)})
        self._evaluate_suspension()

    def record_queue_position(
        self,
        order_id: str,
        queue_position: float,
        book_depth: Optional[float],
        *,
        observed_at: Optional[float] = None,
    ) -> None:
        client_order_id = self.order_ids.get(str(order_id))
        order = self.orders.get(client_order_id or "")
        if order is None:
            return
        order["queue_observation"] = {
            "queue_position": max(float(queue_position), 0.0),
            "book_depth": max(float(book_depth), 0.0) if book_depth is not None else None,
            "observed_at": observed_at or time.time(),
        }

    def record_cancel_requested(self, order_id: str) -> None:
        client_order_id = self.order_ids.get(str(order_id))
        order = self.orders.get(client_order_id or "")
        if order is not None:
            order["cancel_started_monotonic"] = time.perf_counter()

    def record_cancel_ack(self, order_id: str, latency_ms: Optional[float] = None) -> None:
        client_order_id = self.order_ids.get(str(order_id))
        order = self.orders.get(client_order_id or "")
        if order is None:
            return
        measured = latency_ms
        if measured is None and order.get("cancel_started_monotonic") is not None:
            measured = (time.perf_counter() - order["cancel_started_monotonic"]) * 1000.0
        if measured is not None:
            order["cancel_latency_ms"] = float(measured)
            self.cancel_latencies_ms.append(float(measured))
            self._publish_sample("cancel", f"cancel:{client_order_id}",
                                 {"ticker": order["ticker"], "latency_ms": float(measured)})
            self._evaluate_suspension()
        self.record_terminal(order_id, filled=bool(order.get("filled_quantity")))

    def record_terminal(self, order_id: str, *, filled: bool) -> None:
        client_order_id = self.order_ids.get(str(order_id))
        order = self.orders.get(client_order_id or "")
        if order is None:
            return
        if order.get("queue_outcome_recorded"):
            if filled and order.get("queue_outcome") is not None:
                order["queue_outcome"]["filled"] = True
                self._evaluate_suspension()
            return
        order["terminal"] = True
        observation = order.get("queue_observation")
        if observation:
            outcome = {
                **observation,
                "ticker": order["ticker"],
                "sport": order["sport"],
                "filled": bool(filled),
            }
            self.queue_outcomes.append(outcome)
            order["queue_outcome"] = outcome
            order["queue_outcome_recorded"] = True
            self._evaluate_suspension()

    def record_fill(
        self,
        *,
        fill_id: str,
        client_order_id: str,
        order_id: Optional[str],
        realized_price_cents: float,
        quantity: int,
        predicted_fee_dollars: float,
        actual_fee_dollars: Optional[float],
        filled_at: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        order = self.orders.get(client_order_id)
        if order is None:
            return None
        if any(row["fill_id"] == str(fill_id) for row in self.fills):
            return None
        now = filled_at or time.time()
        expected = order["expected_price_cents"]
        realized = float(realized_price_cents)
        direction = 1.0 if order["action"] == "buy" else -1.0
        slippage = direction * (realized - expected)
        latency_ms = max(0.0, (now - order["submitted_at"]) * 1000.0)
        fill = {
            "fill_id": str(fill_id),
            "client_order_id": client_order_id,
            "order_id": str(order_id) if order_id else order.get("order_id"),
            "ticker": order["ticker"],
            "sport": order["sport"],
            "side": order["side"],
            "action": order["action"],
            "time_to_start": order["time_to_start"],
            "reference_age_seconds": order.get("reference_age_seconds"),
            "expected_price_cents": expected,
            "realized_price_cents": realized,
            "slippage_cents": slippage,
            "quantity": float(quantity),
            "fill_latency_ms": latency_ms,
            "predicted_fee_dollars": float(predicted_fee_dollars),
            "actual_fee_dollars": (
                float(actual_fee_dollars) if actual_fee_dollars is not None else None
            ),
            "fee_error_dollars": (
                float(actual_fee_dollars) - float(predicted_fee_dollars)
                if actual_fee_dollars is not None else None
            ),
            "filled_at": now,
        }
        self.fills.append(fill)
        self.fill_latencies_ms.append(latency_ms)
        order["filled_quantity"] = round(order.get("filled_quantity", 0) + float(quantity), 2)
        if order_id:
            self.record_terminal(str(order_id), filled=True)
        self._schedule_markouts(fill)
        self._evaluate_suspension()
        return fill

    def _schedule_markouts(self, fill: Dict[str, Any]) -> None:
        if self.mark_provider is None:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        for horizon in self.MARKOUT_HORIZONS_MS:
            task = loop.create_task(self._capture_markout(fill, horizon))
            self._markout_tasks.add(task)
            task.add_done_callback(self._markout_tasks.discard)

    def record_realized_exit(self, sample):
        """Observe a durable sell once, including losses and settlement exits."""
        if any(row['fill_id'] == sample['fill_id'] for row in self.realized_exits):
            return
        self.realized_exits.append({'observed_at': time.time(), **sample})
        self._net_execution_cache = None
        self._publish_sample('realized_exit', f"realized_exit:{sample['fill_id']}", dict(sample))

    def net_execution_summary(self):
        if self._net_execution_cache is None:
            from .net_execution import summarize_exits
            self._net_execution_cache = summarize_exits(self.realized_exits)
        return self._net_execution_cache

    def admission_execution_evidence(self):
        """Only recent completed-fill evidence may qualify a production cohort."""
        now = time.time()
        return [row for row in [*self.execution_history, *self.realized_exits]
                if isinstance(row.get('observed_at'), (int, float))
                and not isinstance(row['observed_at'], bool)
                and 0 <= now - row['observed_at'] <= 86400]

    async def _capture_markout(self, fill: Dict[str, Any], horizon_ms: int) -> None:
        await asyncio.sleep(horizon_ms / 1000.0)
        try:
            mark = self.mark_provider(fill["ticker"], fill["side"])
            if asyncio.iscoroutine(mark):
                mark = await mark
            if mark is None:
                return
            direction = 1.0 if fill["action"] == "buy" else -1.0
            value = direction * (float(mark) - fill["realized_price_cents"])
            self.markouts[horizon_ms].append({
                "fill_id": fill["fill_id"],
                "ticker": fill["ticker"],
                "sport": fill["sport"],
                "mark_price_cents": float(mark),
                "markout_cents": value,
                "action": fill['action'],
                "quantity": fill['quantity'],
                "after_entry_fee_cents": (
                    value - fill['actual_fee_dollars'] * 100 / fill['quantity']
                    if fill['action'] == 'buy' and fill['actual_fee_dollars'] is not None and fill['quantity'] > 0
                    else None),
                "adverse": value < -self.config.adverse_markout_threshold_cents,
            })
            sample = self.markouts[horizon_ms][-1]
            # Sport, side and price age let the dashboard split markout curves.
            self._publish_sample("markout", f"markout:{fill['fill_id']}:{horizon_ms}", {
                "ticker": fill["ticker"], "horizon_ms": horizon_ms, "markout_cents": value,
                "adverse": sample["adverse"], "fill_id": fill["fill_id"], "sport": fill["sport"],
                "action": fill["action"], "quantity": fill["quantity"],
                "realized_price_cents": fill["realized_price_cents"],
                "after_entry_fee_cents": sample["after_entry_fee_cents"],
                "reference_age_seconds": fill.get("reference_age_seconds"),
            })
            if horizon_ms == self.config.adverse_markout_horizon_ms:
                self._evaluate_suspension()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Could not capture %d ms markout for %s", horizon_ms, fill["fill_id"])

    @staticmethod
    def _queue_bucket(position: float) -> str:
        if position <= 0:
            return "front"
        if position <= 10:
            return "1_to_10"
        if position <= 50:
            return "11_to_50"
        if position <= 200:
            return "51_to_200"
        return "over_200"

    @staticmethod
    def _depth_bucket(depth: Optional[float]) -> str:
        if depth is None:
            return "unknown"
        if depth <= 10:
            return "under_10"
        if depth <= 50:
            return "10_to_50"
        if depth <= 200:
            return "50_to_200"
        return "over_200"

    @staticmethod
    def _grouped_slippage(fills: Iterable[Dict[str, Any]], field: str) -> Dict[str, Dict[str, float | int]]:
        grouped: Dict[str, list[float]] = defaultdict(list)
        for fill in fills:
            grouped[str(fill.get(field) or "unknown")].append(fill["slippage_cents"])
        return {key: _distribution(values) for key, values in sorted(grouped.items())}

    def fill_probability(self) -> Dict[str, Dict[str, float | int]]:
        grouped: Dict[str, list[bool]] = defaultdict(list)
        for row in self.queue_outcomes:
            key = f"queue={self._queue_bucket(row['queue_position'])}|depth={self._depth_bucket(row.get('book_depth'))}"
            grouped[key].append(row["filled"])
        return {
            key: {"samples": len(values), "fills": sum(values), "probability": sum(values) / len(values)}
            for key, values in sorted(grouped.items())
        }

    def _degradation_reason(self) -> Optional[str]:
        if not self.config.enabled:
            return None
        if len(self.queue_outcomes) >= self.config.minimum_queue_samples:
            fill_probability = (
                sum(bool(row["filled"]) for row in self.queue_outcomes)
                / len(self.queue_outcomes)
            )
            if fill_probability < self.config.min_fill_probability:
                return f"queue_fill_probability={fill_probability:.1%}"
        if len(self.fills) < self.config.minimum_fills:
            return None
        entry_fills = [fill for fill in self.fills if fill["action"] == "buy"]
        if len(entry_fills) < self.config.minimum_fills:
            return None
        mean_slippage = sum(fill["slippage_cents"] for fill in entry_fills) / len(entry_fills)
        if mean_slippage > self.config.max_mean_slippage_cents:
            return f"mean_slippage={mean_slippage:.3f}c"
        if len(self.ack_latencies_ms) >= self.config.minimum_fills:
            ack_p95 = _percentile(self.ack_latencies_ms, 0.95)
            if ack_p95 > self.config.max_ack_p95_ms:
                return f"ack_p95={ack_p95:.1f}ms"
        if len(self.cancel_latencies_ms) >= self.config.minimum_fills:
            cancel_p95 = _percentile(self.cancel_latencies_ms, 0.95)
            if cancel_p95 > self.config.max_cancel_p95_ms:
                return f"cancel_p95={cancel_p95:.1f}ms"
        reported_fee_errors = [
            abs(fill["fee_error_dollars"])
            for fill in entry_fills if fill["fee_error_dollars"] is not None
        ]
        fee_error = (
            sum(reported_fee_errors) / len(reported_fee_errors)
            if reported_fee_errors else 0.0
        )
        if reported_fee_errors and fee_error > self.config.max_mean_fee_error_dollars:
            return f"mean_fee_error=${fee_error:.4f}"
        adverse = self.markouts.get(self.config.adverse_markout_horizon_ms, ())
        if len(adverse) >= self.config.minimum_fills:
            rate = sum(bool(row["adverse"]) for row in adverse) / len(adverse)
            if rate > self.config.max_adverse_selection_rate:
                return f"adverse_selection_rate={rate:.1%}"
        return None

    def _evaluate_suspension(self) -> None:
        reason = self._degradation_reason()
        if reason is None or self.suspended:
            return
        self.suspended = True
        self.suspension_reason = reason
        self.suspended_at = time.time()
        logger.critical("Execution quality suspended new entries: %s", reason)
        if self.suspend_callback:
            try:
                result = self.suspend_callback(reason)
                if asyncio.iscoroutine(result):
                    try:
                        loop = asyncio.get_running_loop()
                    except RuntimeError:
                        result.close()
                        return
                    task = loop.create_task(result)
                    self._markout_tasks.add(task)
                    task.add_done_callback(self._markout_tasks.discard)
            except Exception:
                logger.exception("Execution-quality suspension callback failed")

    def clear_suspension(self) -> None:
        self.suspended = False
        self.suspension_reason = None
        self.suspended_at = None

    def snapshot(self) -> Dict[str, Any]:
        fills = list(self.fills)
        fee_errors = [
            fill["fee_error_dollars"] for fill in fills
            if fill["fee_error_dollars"] is not None
        ]
        overall_queue_probability = (
            sum(bool(row["filled"]) for row in self.queue_outcomes)
            / len(self.queue_outcomes)
            if self.queue_outcomes else 0.0
        )
        markout_summary = {}
        for horizon, rows in self.markouts.items():
            values = [row["markout_cents"] for row in rows]
            adverse_rate = (
                sum(bool(row["adverse"]) for row in rows) / len(rows) if rows else 0.0
            )
            markout_summary[str(horizon)] = {
                **_distribution(values),
                "adverse_selection_rate": adverse_rate,
            }
        filled_entry_markouts = {}
        for venue in ('kalshi',):
            filled_entry_markouts[venue] = {}
            for horizon, rows in self.markouts.items():
                cohort = [row for row in rows if row.get('action') == 'buy']
                net = [row for row in cohort if row.get('after_entry_fee_cents') is not None]
                quantity = sum(row['quantity'] for row in net)
                filled_entry_markouts[venue][horizon] = {
                    'samples': len(cohort), 'known_fee_samples': len(net),
                    'midpoint_markout_cents': _distribution(row['markout_cents'] for row in cohort),
                    'after_entry_fee_cents': _distribution(row['after_entry_fee_cents'] for row in net),
                    'quantity_weighted_after_entry_fee_cents': (
                        sum(row['after_entry_fee_cents'] * row['quantity'] for row in net) / quantity if quantity else None),
                }
        return {
            'net_execution_by_venue': self.net_execution_summary(),
            'actual_filled_entry_markouts_by_venue': filled_entry_markouts,
            "enabled": self.config.enabled,
            "suspended": self.suspended,
            "suspension_reason": self.suspension_reason,
            "suspended_at": self.suspended_at,
            "ack_latency_ms": _distribution(self.ack_latencies_ms),
            "fill_latency_ms": _distribution(self.fill_latencies_ms),
            "cancellation_latency_ms": _distribution(self.cancel_latencies_ms),
            "expected_vs_realized": {
                "samples": len(fee_errors),
                "mean_expected_price_cents": (
                    sum(row["expected_price_cents"] for row in fills) / len(fills) if fills else 0.0
                ),
                "mean_realized_price_cents": (
                    sum(row["realized_price_cents"] for row in fills) / len(fills) if fills else 0.0
                ),
                "slippage_cents": _distribution(row["slippage_cents"] for row in fills),
            },
            "slippage_by_market": self._grouped_slippage(fills, "ticker"),
            "slippage_by_sport": self._grouped_slippage(fills, "sport"),
            "slippage_by_time_to_start": self._grouped_slippage(fills, "time_to_start"),
            "markouts_cents": markout_summary,
            "fill_probability_by_queue_and_depth": self.fill_probability(),
            "queue_fill_probability": {
                "samples": len(self.queue_outcomes),
                "probability": overall_queue_probability,
            },
            "fees": {
                "samples": len(fills),
                "prediction_error_dollars": _distribution(fee_errors),
                "mean_absolute_error_dollars": (
                    sum(abs(value) for value in fee_errors) / len(fee_errors) if fee_errors else 0.0
                ),
            },
        }

    async def close(self) -> None:
        tasks = list(self._markout_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
