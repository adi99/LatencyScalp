"""Thin wrapper over the official Polymarket SDK (``polymarket-client``).

Everything above this module works with plain dicts so it can be tested
without the SDK, and so SDK model changes stay contained here. The SDK is
imported lazily: the bot only needs it when Polymarket trading is live.

https://docs.polymarket.com/getting-started/python
"""

from __future__ import annotations

import dataclasses
from datetime import datetime
from decimal import Decimal
from typing import Any, AsyncIterator, Dict, List, Optional

import aiohttp

from src.utils.logger import get_logger

logger = get_logger(__name__)

GEOBLOCK_URL = "https://polymarket.com/api/geoblock"
COLLATERAL_DECIMALS = Decimal("1000000")


def _dump(model: Any) -> Dict[str, Any]:
    if isinstance(model, dict):
        return model
    if dataclasses.is_dataclass(model):
        return dataclasses.asdict(model)
    return model.model_dump(mode="python")


def order_response(response: Any) -> Dict[str, Any]:
    """Normalize ``AcceptedOrder`` / ``RejectedOrder`` into one dict."""
    data = _dump(response)
    if data.get("ok"):
        return {
            "ok": True, "order_id": str(data["order_id"]), "status": str(data["status"]),
            "making_amount": Decimal(str(data.get("making_amount") or 0)),
            "taking_amount": Decimal(str(data.get("taking_amount") or 0)),
            "trade_ids": list(data.get("trade_ids") or ()),
        }
    return {"ok": False, "code": str(data.get("code") or "unknown"), "message": str(data.get("message") or "")}


async def check_geoblock(session: Optional[aiohttp.ClientSession] = None) -> Dict[str, Any]:
    """Polymarket's own check of this machine's IP (blocked / close-only regions).

    https://docs.polymarket.com/api-reference/geoblock
    """
    owned = session is None
    session = session or aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10))
    try:
        async with session.get(GEOBLOCK_URL, headers={"User-Agent": "LatencyScalp/1.0"}) as response:
            response.raise_for_status()
            return await response.json()
    finally:
        if owned:
            await session.close()


class SdkPolymarketGateway:
    """Trading and account calls for one Polymarket wallet."""

    def __init__(self, *, private_key: str, wallet: Optional[str] = None, client: Any = None,
                 api_credentials: Optional[Dict[str, str]] = None):
        self._private_key = private_key
        self._wallet = wallet
        self._client = client
        # Existing CLOB API key/secret/passphrase; derived from the key when None.
        self._api_credentials = api_credentials

    async def start(self) -> None:
        if self._client is None:
            from polymarket import AsyncSecureClient

            options: Dict[str, Any] = {}
            if self._api_credentials:
                from polymarket import ApiKeyCreds

                options["credentials"] = ApiKeyCreds(**self._api_credentials)
            self._client = await AsyncSecureClient.create(
                private_key=self._private_key, wallet=self._wallet, **options,
            )
        self._private_key = ""
        self._api_credentials = None

    @property
    def wallet(self) -> str:
        return str(self._client.wallet)

    async def close(self) -> None:
        if self._client is not None:
            await self._client.close()

    async def closed_only(self) -> bool:
        return bool(await self._client.get_closed_only_mode())

    async def place_order(self, *, asset_id: str, side: str, price: Decimal, size: Decimal,
                          order_type: str = "FAK") -> Dict[str, Any]:
        """Sign a share-sized limit order and post it as ``order_type``.

        A FAK limit order fills at most ``size`` shares at ``price`` or better
        and kills the rest; unlike a BUY market order (sized in dollars) it can
        never buy more shares than were reserved.
        """
        signed = await self._client.create_limit_order(asset_id=asset_id, price=price, size=size, side=side)
        if order_type != signed.order_type:
            signed = dataclasses.replace(signed, order_type=order_type)
        return order_response(await self._client.post_order(signed))

    async def cancel_order(self, order_id: str) -> Dict[str, Any]:
        result = _dump(await self._client.cancel_order(order_id=order_id))
        return {"canceled": list(result.get("canceled") or ()), "not_canceled": dict(result.get("not_canceled") or {})}

    async def cancel_all(self) -> Dict[str, Any]:
        result = _dump(await self._client.cancel_all())
        return {"canceled": list(result.get("canceled") or ()), "not_canceled": dict(result.get("not_canceled") or {})}

    async def get_order(self, order_id: str) -> Optional[Dict[str, Any]]:
        try:
            return _dump(await self._client.get_order(order_id=order_id))
        except Exception as error:  # the CLOB answers 404 once an order is gone
            if "404" in str(error) or "not found" in str(error).lower():
                return None
            raise

    async def open_orders(self) -> List[Dict[str, Any]]:
        return [_dump(order) async for order in self._client.list_open_orders().iter_items()]

    async def trades(self, *, after: Optional[datetime] = None, asset_id: Optional[str] = None) -> List[Dict[str, Any]]:
        paginator = self._client.list_account_trades(
            asset_id=asset_id, after=str(int(after.timestamp())) if after else None,
        )
        return [_dump(trade) async for trade in paginator.iter_items()]

    async def positions(self) -> List[Dict[str, Any]]:
        return [_dump(position) async for position in self._client.list_positions().iter_items()]

    async def collateral_balance(self) -> Decimal:
        result = await self._client.get_balance_allowance(asset_type="COLLATERAL")
        return Decimal(int(_dump(result)["balance"])) / COLLATERAL_DECIMALS

    async def user_events(self) -> AsyncIterator[Dict[str, Any]]:
        """Order and trade events for this account, as ``{"type", "payload"}``."""
        from polymarket.streams import UserSpec

        handle = await self._client.subscribe(UserSpec())
        try:
            async for event in handle:
                data = _dump(event)
                yield {"type": data.get("type"), "payload": data.get("payload") or {}}
        finally:
            await handle.close()
