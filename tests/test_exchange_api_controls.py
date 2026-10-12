import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from src.kalshi.async_client import KalshiAsyncClient
from src.kalshi.websocket import KalshiWebSocket
from tests.factories import make_kalshi_client, make_kalshi_websocket


@pytest.mark.asyncio
async def test_websocket_subscribes_to_market_lifecycle_channel():
    websocket = make_kalshi_websocket()
    websocket.websocket = SimpleNamespace(send=AsyncMock())
    websocket.request_id = 1000

    await websocket.subscribe_market_lifecycle()

    message = json.loads(websocket.websocket.send.await_args.args[0])
    assert message["cmd"] == "subscribe"
    assert message["params"] == {"channels": ["market_lifecycle_v2"]}


@pytest.mark.asyncio
async def test_exchange_control_rest_methods_use_rate_limited_paths():
    client = make_kalshi_client()
    client.exchange_api = SimpleNamespace(
        get_exchange_status=AsyncMock(return_value=SimpleNamespace(
            to_dict=lambda: {"exchange_active": True, "trading_active": True}
        )),
        get_exchange_schedule=AsyncMock(return_value=SimpleNamespace(
            to_dict=lambda: {"maintenance_windows": []}
        )),
    )

    async def execute(operation, **_kwargs):
        return await operation()

    client._execute_with_rate_limit = AsyncMock(side_effect=execute)
    assert (await client.get_exchange_status())["trading_active"] is True
    assert await client.get_exchange_schedule() == {"maintenance_windows": []}
    assert client._execute_with_rate_limit.await_args_list[0].kwargs["path"] == "/exchange/status"
    assert client._execute_with_rate_limit.await_args_list[1].kwargs["path"] == "/exchange/schedule"


def test_market_lifecycle_callbacks_are_separate_from_tickers():
    client = make_kalshi_client()
    callback = Mock()
    client.market_callbacks = [callback]
    client._handle_market_update({"type": "ticker", "msg": {}})
    callback.assert_not_called()
    event = {"type": "market_lifecycle_v2", "msg": {"event_type": "settled"}}
    client._handle_market_update(event)
    callback.assert_called_once_with(event)


@pytest.mark.asyncio
async def test_client_market_lifecycle_subscription_requires_connection():
    client = make_kalshi_client()
    client.stream_ws = SimpleNamespace(websocket=None, subscribe_market_lifecycle=AsyncMock())
    with pytest.raises(RuntimeError, match="not connected"):
        await client.subscribe_market_lifecycle()
    client.stream_ws.websocket = object()
    await client.subscribe_market_lifecycle()
    assert client._market_lifecycle_subscribed is True
