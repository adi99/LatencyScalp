"""
Health check HTTP endpoint for monitoring bot status.

Provides a simple HTTP server that returns bot health metrics:
- WebSocket connection status (Kalshi, Pinnacle)
- Last successful trade timestamp
- Circuit breaker state
- Queue sizes
- Uptime

Usage:
    from src.utils.health_check import HealthCheckServer
    
    health_server = HealthCheckServer(port=8080)
    await health_server.start()
    
    # Update status
    health_server.update_websocket_status("kalshi", True)
    health_server.update_last_trade_time()
    
    # Shutdown
    await health_server.stop()

Endpoint:
    GET /health
    
    Returns JSON:
    {
        "status": "healthy" | "degraded" | "unhealthy",
        "uptime_seconds": 12345,
        "websockets": {
            "kalshi": {"connected": true, "last_message": 1234567890.0},
            "pinnacle": {"connected": true, "last_message": 1234567890.0}
        },
        "trading": {
            "last_trade_time": 1234567890.0,
            "seconds_since_last_trade": 123
        },
        "circuit_breaker": {
            "state": "closed" | "open" | "half_open",
            "failure_count": 0
        },
        "queues": {
            "order_queue_size": 5,
            "order_queue_max": 100
        },
        "timestamp": 1234567890.0
    }
"""

import asyncio
import time
import json
from typing import Dict, Any, Optional
from aiohttp import web
from datetime import datetime

from .logger import get_logger

logger = get_logger(__name__)


class HealthCheckServer:
    """
    Simple HTTP server for health check endpoint.
    
    Provides /health endpoint that returns bot status in JSON format.
    """
    
    def __init__(self, port: int = 8080, host: str = "0.0.0.0"):
        """
        Initialize health check server.
        
        Args:
            port: HTTP port (default: 8080)
            host: Bind address (default: 0.0.0.0 for all interfaces)
        """
        self.port = port
        self.host = host
        self.app = web.Application()
        self.runner: Optional[web.AppRunner] = None
        self.site: Optional[web.TCPSite] = None
        
        # Health status
        self.start_time = time.time()
        self.websocket_status: Dict[str, Dict[str, Any]] = {
            "kalshi": {"connected": False, "last_message": None},
            "pinnacle": {"connected": False, "last_message": None}
        }
        self.last_trade_time: Optional[float] = None
        self.circuit_breaker_state = "closed"
        self.circuit_breaker_failures = 0
        self.order_queue_size = 0
        self.order_queue_max = 100
        
        # Setup routes
        self.app.router.add_get('/health', self.health_handler)
        self.app.router.add_get('/', self.health_handler)  # Root also returns health
    
    async def health_handler(self, request: web.Request) -> web.Response:
        """
        Handle /health endpoint requests.
        
        Returns JSON with bot health status.
        """
        uptime = time.time() - self.start_time
        
        # Determine overall health status
        status = self._determine_health_status()
        
        # Build response
        health_data = {
            "status": status,
            "uptime_seconds": round(uptime, 2),
            "websockets": {
                name: {
                    "connected": ws["connected"],
                    "last_message": ws["last_message"],
                    "seconds_since_last_message": (
                        round(time.time() - ws["last_message"], 2)
                        if ws["last_message"] else None
                    )
                }
                for name, ws in self.websocket_status.items()
            },
            "trading": {
                "last_trade_time": self.last_trade_time,
                "seconds_since_last_trade": (
                    round(time.time() - self.last_trade_time, 2)
                    if self.last_trade_time else None
                )
            },
            "circuit_breaker": {
                "state": self.circuit_breaker_state,
                "failure_count": self.circuit_breaker_failures
            },
            "queues": {
                "order_queue_size": self.order_queue_size,
                "order_queue_max": self.order_queue_max
            },
            "timestamp": time.time()
        }
        
        # Return appropriate HTTP status code
        http_status = 200 if status == "healthy" else 503
        
        return web.Response(
            text=json.dumps(health_data, indent=2),
            content_type='application/json',
            status=http_status
        )
    
    def _determine_health_status(self) -> str:
        """
        Determine overall health status based on component states.
        
        Returns:
            "healthy" - All systems operational
            "degraded" - Some issues but still functional
            "unhealthy" - Critical issues, not operational
        """
        # Check WebSocket connections
        kalshi_connected = self.websocket_status["kalshi"]["connected"]
        pinnacle_connected = self.websocket_status["pinnacle"]["connected"]
        
        # Check if WebSocket messages are recent (< 60 seconds)
        kalshi_recent = (
            self.websocket_status["kalshi"]["last_message"] and
            (time.time() - self.websocket_status["kalshi"]["last_message"]) < 60
        )
        pinnacle_recent = (
            self.websocket_status["pinnacle"]["last_message"] and
            (time.time() - self.websocket_status["pinnacle"]["last_message"]) < 60
        )
        
        # Check circuit breaker
        circuit_breaker_open = self.circuit_breaker_state == "open"
        
        # Check order queue
        queue_full = self.order_queue_size >= self.order_queue_max * 0.9
        
        # Determine status
        if not kalshi_connected or not pinnacle_connected:
            return "unhealthy"
        
        if circuit_breaker_open:
            return "unhealthy"
        
        if not kalshi_recent or not pinnacle_recent:
            return "degraded"
        
        if queue_full:
            return "degraded"
        
        return "healthy"
    
    async def start(self):
        """Start the health check HTTP server."""
        try:
            self.runner = web.AppRunner(self.app)
            await self.runner.setup()
            
            self.site = web.TCPSite(self.runner, self.host, self.port)
            await self.site.start()
            
            logger.info(f"Health check server started on http://{self.host}:{self.port}/health")
        
        except Exception as e:
            logger.error(f"Failed to start health check server: {e}")
            raise
    
    async def stop(self):
        """Stop the health check HTTP server."""
        if self.site:
            await self.site.stop()
        
        if self.runner:
            await self.runner.cleanup()
        
        logger.info("Health check server stopped")
    
    # Update methods for bot components to call
    
    def update_websocket_status(self, name: str, connected: bool):
        """
        Update WebSocket connection status.
        
        Args:
            name: "kalshi" or "pinnacle"
            connected: True if connected, False otherwise
        """
        if name in self.websocket_status:
            self.websocket_status[name]["connected"] = connected
            if connected:
                self.websocket_status[name]["last_message"] = time.time()
    
    def update_websocket_message_time(self, name: str):
        """
        Update last message timestamp for a WebSocket.
        
        Args:
            name: "kalshi" or "pinnacle"
        """
        if name in self.websocket_status:
            self.websocket_status[name]["last_message"] = time.time()
    
    def update_last_trade_time(self):
        """Update last successful trade timestamp."""
        self.last_trade_time = time.time()
    
    def update_circuit_breaker(self, state: str, failure_count: int = 0):
        """
        Update circuit breaker status.
        
        Args:
            state: "closed", "open", or "half_open"
            failure_count: Number of failures
        """
        self.circuit_breaker_state = state
        self.circuit_breaker_failures = failure_count
    
    def update_order_queue(self, size: int, max_size: int = 100):
        """
        Update order queue status.
        
        Args:
            size: Current queue size
            max_size: Maximum queue size
        """
        self.order_queue_size = size
        self.order_queue_max = max_size
    
    def get_status_summary(self) -> Dict[str, Any]:
        """Get current health status as dictionary."""
        return {
            "status": self._determine_health_status(),
            "uptime_seconds": round(time.time() - self.start_time, 2),
            "websockets_connected": all(
                ws["connected"] for ws in self.websocket_status.values()
            ),
            "circuit_breaker_state": self.circuit_breaker_state,
            "order_queue_size": self.order_queue_size
        }
