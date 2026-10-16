"""Thin wrapper over the official Polymarket SDK (``polymarket-client``).

Everything above this module works with plain dicts so it can be tested
without the SDK, and so SDK model changes stay contained here. The SDK is
imported lazily: the bot only needs it when Polymarket trading is live.

https://docs.polymarket.com/getting-started/python
"""

from __future__ import annotations

import dataclasses
import json
import time
from datetime import datetime
from decimal import Decimal
from typing import Any, AsyncIterator, Dict, List, Optional

import aiohttp

from src.utils.logger import get_logger

logger = get_logger(__name__)

GEOBLOCK_URL = "https://polymarket.com/api/geoblock"
HEARTBEAT_PATH = "/v1/heartbeats"
# At most one log line per this many seconds while rate-limit warnings continue.
RATE_LIMIT_WARNING_LOG_SECONDS = 60.0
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
                 api_credentials: Optional[Dict[str, str]] = None,
                 relayer_key: Optional[Dict[str, str]] = None):
        self._private_key = private_key
        self._wallet = wallet
        self._client = client
        # Existing CLOB API key/secret/passphrase; derived from the key when None.
        self._api_credentials = api_credentials
        # Relayer API key (key, address): gasless wallet transactions such as
        # redeeming resolved positions. Without it the gateway cannot redeem.
        self._relayer_key = relayer_key
        self.can_redeem = bool(relayer_key)
        # Latest per-signer rate-limit state from order and cancel responses.
        self.rate_limit: Dict[str, Any] = {}
        self.rate_limit_warnings = 0
        self._rate_limit_logged_at: Optional[float] = None

    async def start(self) -> None:
        if self._client is None:
            from polymarket import AsyncSecureClient

            options: Dict[str, Any] = {}
            if self._api_credentials:
                from polymarket import ApiKeyCreds

                options["credentials"] = ApiKeyCreds(**self._api_credentials)
            if self._relayer_key:
                from polymarket import RelayerApiKey

                options["api_key"] = RelayerApiKey(**self._relayer_key)
            self._client = await AsyncSecureClient.create(
                private_key=self._private_key, wallet=self._wallet,
                on_rate_limit_update=self._on_rate_limit_update, **options,
            )
        # An EOA pays its own gas; smart wallets redeem through the relayer.
        self.can_redeem = bool(self._relayer_key) or str(getattr(self._client, "wallet_type", "")) == "EOA"
        self._private_key = ""
        self._api_credentials = None
        self._relayer_key = None

    def _on_rate_limit_update(self, update: Any) -> None:
        """Record Polymarket's per-signer rate-limit headers.

        ``warning`` marks a request that live enforcement would reject (the
        limiter has run in warning mode since July 24, 2026); logged so the
        bot's order pattern can be adjusted before enforcement starts.
        https://docs.polymarket.com/api-reference/trading-rate-limits
        """
        self.rate_limit = {"remaining": getattr(update, "remaining", None), "reset": getattr(update, "reset", None),
                           "tier": getattr(update, "tier", None), "warning": bool(getattr(update, "warning", False))}
        if not self.rate_limit["warning"]:
            return
        self.rate_limit_warnings += 1
        now = time.monotonic()
        if self._rate_limit_logged_at is None or now - self._rate_limit_logged_at >= RATE_LIMIT_WARNING_LOG_SECONDS:
            self._rate_limit_logged_at = now
            logger.warning(
                "Polymarket rate-limit warning: this request would be rejected under live enforcement "
                "(tier %s, %s tokens left; %d warnings so far)",
                self.rate_limit["tier"], self.rate_limit["remaining"], self.rate_limit_warnings,
            )

    @property
    def wallet(self) -> str:
        return str(self._client.wallet)

    async def close(self) -> None:
        if self._client is not None:
            await self._client.close()

    async def closed_only(self) -> bool:
        return bool(await self._client.get_closed_only_mode())

    async def place_order(self, *, asset_id: str, side: str, price: Decimal, size: Decimal,
                          order_type: str = "FAK", expiration: Optional[int] = None,
                          post_only: bool = False) -> Dict[str, Any]:
        """Sign a share-sized limit order and post it as ``order_type``.

        Sizing depends on the order type: GTC/GTD BUYs target shares, while
        FAK/FOK BUYs target collateral (``price × size``) and can fill more
        than ``size`` shares at better prices. Entries therefore post GTD
        (``expiration`` set) and cancel the remainder; SELLs target shares
        either way and post FAK, or GTD when ``post_only`` (a maker exit,
        which the CLOB rejects with ``post_only_would_cross`` if it would take).
        https://docs.polymarket.com/migrate/polymarket-v2/api-integrations
        https://docs.polymarket.com/trading/place-orders#post-only-orders
        """
        signed = await self._client.create_limit_order(
            asset_id=asset_id, price=price, size=size, side=side, expiration=expiration,
            post_only=post_only,
        )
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

    async def resolutions(self, condition_ids: List[str]) -> List[Dict[str, Any]]:
        """Resolution state per condition; ``payouts`` is USDC per share by outcome index."""
        if not condition_ids:
            return []
        return [_dump(row) for row in await self._client.get_resolutions(condition_ids=list(condition_ids))]

    async def redeem(self, condition_id: str) -> Dict[str, Any]:
        """Redeem this wallet's resolved positions in one condition (CTF or V2) and wait."""
        handle = await self._client.redeem_positions(condition_id=condition_id)
        outcome = await handle.wait()
        return _dump(outcome) if outcome is not None else {}

    async def heartbeat(self, heartbeat_id: str) -> Dict[str, Any]:
        """Send one order heartbeat; ``{"status", "heartbeat_id", "error"}``.

        Once the first heartbeat is accepted, the CLOB cancels this account's
        open orders if none arrives for 10 seconds. Each answer names the ID
        for the next one; a stale ID gets 400 with the expected ID.
        The SDK has no heartbeat call yet (its docs say "coming soon") and its
        transport hides the body of a 400, so this signs the request with the
        SDK's own L2 header resolver and sends it on its CLOB HTTP client.
        https://docs.polymarket.com/trading/manage-orders#order-heartbeats
        """
        transport = self._client._ctx.secure_clob
        body = json.dumps({"heartbeat_id": heartbeat_id}, separators=(",", ":"))
        headers = {"Content-Type": "application/json",
                   **(await transport._header_resolver("POST", HEARTBEAT_PATH, body))}
        response = await transport._client.request("POST", HEARTBEAT_PATH, content=body.encode(), headers=headers)
        try:
            data = response.json()
        except ValueError:
            data = {}
        if not isinstance(data, dict):
            data = {}
        return {"status": response.status_code, "heartbeat_id": data.get("heartbeat_id"),
                "error": data.get("error_msg") or data.get("error") or (None if response.is_success else response.text)}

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
