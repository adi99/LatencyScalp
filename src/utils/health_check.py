"""Authenticated local control plane and Prometheus observability."""

from __future__ import annotations

import hmac
import inspect
import json
import time
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Callable, Dict, Optional

from aiohttp import web
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Gauge, generate_latest

from .logger import get_logger

logger = get_logger(__name__)


def _json_default(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, set):
        return sorted(value)
    raise TypeError(f"Not JSON serializable: {type(value).__name__}")


class ControlPlaneServer:
    """Local HTTP service for health, status, metrics and operator actions."""

    def __init__(
        self, *, status_provider: Callable[[], Any], pause_handler: Callable[[], Any],
        resume_handler: Callable[[], Any], kill_handler: Callable[[], Any],
        auth_token: str, host: str = "127.0.0.1", port: int = 9090,
        shutdown_handler=None, emergency_exit_handler=None, position_exit_handler=None,
        operator_target: Optional[Callable[[], tuple[str, str]]] = None,
    ):
        if not auth_token:
            raise ValueError("Control-plane auth token cannot be empty")
        self.status_provider = status_provider
        self.pause_handler = pause_handler
        self.resume_handler = resume_handler
        self.kill_handler = kill_handler
        self.shutdown_handler = shutdown_handler
        self.emergency_exit_handler = emergency_exit_handler
        self.operator_target = operator_target
        self.position_exit_handler = position_exit_handler
        self.auth_token = auth_token
        self.host, self.port = host, port
        self.started_at = time.time()
        self.runner: Optional[web.AppRunner] = None
        self.site: Optional[web.TCPSite] = None
        self.registry = CollectorRegistry(auto_describe=True)
        self._gauges = {
            name: Gauge(name, description, registry=self.registry)
            for name, description in {
                "latency_scalp_ready": "Whether the strategy is ready for entries",
                "latency_scalp_open_positions": "Current locally held positions",
                "latency_scalp_open_orders": "Current pending or resting orders",
                "latency_scalp_reconciliation_discrepancies": "Latest reconciliation mismatches",
                "latency_scalp_websocket_sequence_gaps_total": "Orderbook sequence gaps",
                "latency_scalp_feed_age_seconds": "Age of the last usable Pinnodds odds update",
                "latency_scalp_pinnodds_stream_age_seconds": "Seconds since any bytes on the Pinnodds stream",
                "latency_scalp_order_rejections_total": "Rejected strategy orders",
                "latency_scalp_daily_loss_utilization": "Fraction of daily loss budget consumed",
                "latency_scalp_pipeline_latency_p95_ms": "Pipeline latency p95",
                "latency_scalp_pipeline_latency_p99_ms": "Pipeline latency p99",
                "latency_scalp_order_ack_latency_p95_ms": "Order acknowledgement latency p95",
                "latency_scalp_order_ack_latency_p99_ms": "Order acknowledgement latency p99",
                "latency_scalp_state_persistence_failures_total": "Ledger persistence failures",
                "latency_scalp_disk_free_bytes": "Free bytes on the ledger volume (-1 if unavailable)",
                "latency_scalp_active_alerts": "Number of active production alerts",
                "latency_scalp_kalshi_ws_dispatch_delay_p95_ms": "Kalshi WebSocket receive-to-dispatch delay p95",
                "latency_scalp_kalshi_ws_dispatch_delay_p99_ms": "Kalshi WebSocket receive-to-dispatch delay p99",
                "latency_scalp_kalshi_ws_dispatch_backlog": "Kalshi WebSocket messages waiting for dispatch",
                "latency_scalp_kalshi_ws_dispatch_backlog_max": "Largest Kalshi WebSocket dispatch backlog",
                "latency_scalp_execution_quality_suspended": "Whether execution quality paused entries",
                "latency_scalp_fill_latency_p95_ms": "Order-to-fill latency p95",
                "latency_scalp_cancel_latency_p95_ms": "Cancellation acknowledgement latency p95",
                "latency_scalp_mean_slippage_cents": "Mean unfavorable execution slippage",
                "latency_scalp_adverse_selection_rate_1s": "Share of adverse one-second markouts",
                "latency_scalp_fee_prediction_mae_dollars": "Mean absolute fee prediction error",
                "latency_scalp_queue_fill_probability": "Observed fill probability for queue-position samples",
            }.items()
        }
        self.app = web.Application()
        from src.strategy.latency_report import CROSS_CLOCK, LATENCIES, OUTCOMES
        timing_metrics = {
            f'latency_scalp_{stage}_{percentile}_ms': f'{stage} {percentile} in milliseconds ({"cross-clock" if stage in CROSS_CLOCK else "local"})'
            for stage in LATENCIES for percentile in ('p50', 'p95', 'p99')}
        timing_metrics.update({f'latency_scalp_{stage}_samples': f'{stage} sample count'
                               for stage in LATENCIES})
        timing_metrics.update({f'latency_scalp_timing_{outcome}_orders': f'Observed {outcome} orders'
                               for outcome in OUTCOMES})
        timing_metrics.update({
            'latency_scalp_timing_dropped_events_total': 'Dropped timing publications',
            'latency_scalp_timing_persistence_failures_total': 'Failed timing publications',
            'latency_scalp_timing_observed_fill_rate': 'Observed submitted orders with fills',
        })
        self._gauges.update({name: Gauge(name, description, registry=self.registry)
                             for name, description in timing_metrics.items()})
        self.app.router.add_get("/healthz", self._health)
        self.app.router.add_get("/readyz", self._ready)
        self.app.router.add_get("/metrics", self._metrics)
        self.app.router.add_get("/status", self._status)
        self.app.router.add_post("/pause", self._pause)
        self.app.router.add_post("/resume", self._resume)
        self.app.router.add_post("/kill", self._kill)
        if shutdown_handler:
            self.app.router.add_post('/shutdown', self._shutdown)
        if emergency_exit_handler:
            self.app.router.add_post('/operator/emergency_exit', self._emergency_exit)
        self.app.router.add_post('/exit_position', self._exit_position)

    async def _call(self, callback: Callable[[], Any]) -> Any:
        result = callback()
        return await result if inspect.isawaitable(result) else result

    async def _snapshot(self) -> Dict[str, Any]:
        snapshot = await self._call(self.status_provider)
        if not isinstance(snapshot, dict):
            raise RuntimeError("Status provider did not return an object")
        return snapshot

    def _authorized(self, request: web.Request) -> bool:
        supplied = request.headers.get("Authorization", "")
        expected = f"Bearer {self.auth_token}"
        return hmac.compare_digest(supplied.encode(), expected.encode())

    async def _health(self, _request: web.Request) -> web.Response:
        return web.json_response({"status": "alive", "uptime_seconds": time.time() - self.started_at})

    async def _ready(self, _request: web.Request) -> web.Response:
        try:
            snapshot = await self._snapshot()
            ready = bool(snapshot.get("ready"))
            return web.json_response(
                {"ready": ready, "reasons": snapshot.get("not_ready_reasons", [])},
                status=200 if ready else 503,
            )
        except Exception as exc:
            logger.exception("Readiness snapshot failed")
            return web.json_response({"ready": False, "error": str(exc)}, status=503)

    async def _status(self, _request: web.Request) -> web.Response:
        try:
            return web.Response(
                text=json.dumps(await self._snapshot(), default=_json_default),
                content_type="application/json",
            )
        except Exception as exc:
            return web.json_response({"error": str(exc)}, status=503)

    async def _metrics(self, _request: web.Request) -> web.Response:
        try:
            values = (await self._snapshot()).get("metric_values", {})
            for name, gauge in self._gauges.items():
                gauge.set(float(values.get(name, 0)))
            return web.Response(
                body=generate_latest(self.registry),
                headers={"Content-Type": CONTENT_TYPE_LATEST},
            )
        except Exception as exc:
            logger.exception("Metrics snapshot failed")
            return web.json_response({"error": str(exc)}, status=503)

    async def _operator_action(self, request: web.Request, handler: Callable[[], Any]) -> web.Response:
        if not self._authorized(request):
            return web.json_response({"error": "unauthorized"}, status=401)
        try:
            return web.json_response(text=json.dumps(await self._call(handler), default=_json_default))
        except RuntimeError as exc:
            return web.json_response({"error": str(exc)}, status=409)
        except Exception as exc:
            logger.exception("Operator action failed")
            return web.json_response({"error": str(exc)}, status=500)

    async def _pause(self, request: web.Request) -> web.Response:
        return await self._operator_action(request, self.pause_handler)

    async def _resume(self, request: web.Request) -> web.Response:
        return await self._operator_action(request, self.resume_handler)

    async def _kill(self, request: web.Request) -> web.Response:
        return await self._operator_action(request, self.kill_handler)

    async def _shutdown(self, request):
        return await self._operator_action(request, self.shutdown_handler)

    async def _emergency_exit(self, request):
        if not self._authorized(request):
            return web.json_response({'error': 'unauthorized'}, status=401)
        try:
            data = await request.json()
        except (ValueError, TypeError):
            return web.json_response({'error': 'Invalid emergency exit target'}, status=400)
        if self.operator_target is None:
            return web.json_response({'error': 'Engine identity is unavailable'}, status=409)
        mode, instance = self.operator_target()
        if not instance or data != {'mode': mode, 'instance': instance}:
            return web.json_response({'error': 'Emergency exit target changed. Review the current engine and confirm again.'}, status=409)
        return await self._operator_action(request, self.emergency_exit_handler)

    async def _exit_position(self, request):
        if not self._authorized(request):
            return web.json_response({'error': 'unauthorized'}, status=401)
        if self.position_exit_handler is None:
            return web.json_response({'error': 'Position exit is unavailable in this engine'}, status=409)
        try:
            data = await request.json()
        except (ValueError, TypeError):
            return web.json_response({'error': 'Invalid exit request'}, status=400)
        return await self._operator_action(request, lambda: self.position_exit_handler(data))

    async def start(self) -> None:
        self.runner = web.AppRunner(self.app, access_log=None)
        await self.runner.setup()
        self.site = web.TCPSite(self.runner, self.host, self.port)
        await self.site.start()
        logger.info("Control plane listening on http://%s:%d", self.host, self.port)

    async def stop(self) -> None:
        if self.site:
            await self.site.stop()
        if self.runner:
            await self.runner.cleanup()
        self.site = None
        self.runner = None
