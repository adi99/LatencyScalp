"""Kalshi switched off: the bot trades Polymarket only (``TRADING_VENUES=polymarket``).

The engine is built around one exchange client. This stand-in answers every
call the engine, lifecycle supervisor and reconciliation make with an empty,
always-open Kalshi account, needs no credentials and opens no connection, and
refuses every order. Orders reach it only through a bug, so a refusal is
reported as not submitted rather than raised.
"""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Dict


class _Cache:
    async def cleanup(self) -> None:
        return None

    async def cleanup_expired(self) -> None:
        return None

    def get_stats(self) -> Dict[str, Any]:
        return {}


class DisabledKalshiClient:
    disabled = True
    connected = True  # nothing to connect; never reported as a dropped feed
    order_group_id = None
    auth_error_count = 0

    def __init__(self, orderbook_manager: Any = None):
        self.orderbook_manager = orderbook_manager
        self.latency_tracker = None
        self.order_submission_validator = None
        self.stream_ws = SimpleNamespace(websocket=True, trade_stream=False, on_disconnect=lambda callback: None)
        self.market_cache = _Cache()
        self.orderbook_cache = SimpleNamespace(cache=_Cache())

    # Callbacks and subscriptions: nothing will ever be delivered.
    def __getattr__(self, name: str):
        if name.startswith("on_"):
            return lambda callback: None
        if name.startswith("subscribe_"):
            async def subscribe(*args: Any, **kwargs: Any) -> None:
                return None
            return subscribe
        raise AttributeError(name)

    async def connect(self) -> None:
        return None

    async def close(self) -> None:
        return None

    def block_new_entries(self) -> None:
        return None

    def get_rate_limit_stats(self) -> Dict[str, Any]:
        return {}

    async def get_markets(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        return {"markets": [], "cursor": None}

    async def get_exchange_status(self) -> Dict[str, Any]:
        return {"exchange_active": True, "trading_active": True, "venue": "kalshi_disabled"}

    async def get_exchange_schedule(self) -> Dict[str, Any]:
        return {"schedule": {"maintenance_windows": []}}

    async def get_positions(self, ticker: Any = None) -> Dict[str, Any]:
        return {"positions": []}

    async def get_orders(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        return {"orders": []}

    async def get_fills(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        return {"fills": []}

    async def get_balance(self) -> Dict[str, Any]:
        return {"balance": 0, "portfolio_value": 0}

    async def get_user_data_timestamp(self) -> Dict[str, Any]:
        return {"as_of_time": datetime.now(timezone.utc).isoformat()}

    async def get_queue_positions(self, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        return {"queue_positions": []}

    async def cancel_all_resting_orders(self) -> Dict[str, Any]:
        return {"cancelled": [], "failed": []}

    async def create_order(self, ticker: str, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        return {"error": "kalshi_trading_disabled", "not_submitted": True}

    async def queue_order(self, order_params: Dict[str, Any]) -> Dict[str, Any]:
        return {"error": "kalshi_trading_disabled", "not_submitted": True}

    async def cancel_order(self, order_id: str) -> Dict[str, Any]:
        raise RuntimeError(f"Kalshi is disabled; order {order_id} is not a Kalshi order")

    async def get_order(self, order_id: str) -> Dict[str, Any]:
        return {"order": {"order_id": order_id, "status": "unknown"}}
