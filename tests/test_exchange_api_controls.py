import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from src.kalshi.async_client import KalshiAsyncClient
from src.kalshi.websocket import KalshiWebSocket


@pytest.mark.asyncio
async def test_websocket_subscribes_to_market_lifecycle_channel():
    websocket = object.__new__(KalshiWebSocket)
    websocket.websocket = SimpleNamespace(send=AsyncMock())
    websocket.request_id = 1000

    await websocket.subscribe_market_lifecycle()

    message = json.loads(websocket.websocket.send.await_args.args[0])
    assert message["cmd"] == "subscribe"
    assert message["params"] == {"channels": ["market_lifecycle_v2"]}


@pytest.mark.asyncio
async def test_exchange_control_rest_methods_use_rate_limited_paths():
    client = object.__new__(KalshiAsyncClient)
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


@pytest.mark.asyncio
async def test_user_data_timestamp_is_strict_in_production_but_demo_safe():
    async def execute(operation, **_kwargs):
        return await operation()

    client = object.__new__(KalshiAsyncClient)
    client._update_activity = Mock()
    client._execute_with_rate_limit = AsyncMock(side_effect=execute)
    client.client = SimpleNamespace(
        get_user_data_timestamp=AsyncMock(return_value=SimpleNamespace(to_dict=lambda: {}))
    )
    client.base_url = "https://external-api.kalshi.com/trade-api/v2"
    with pytest.raises(RuntimeError, match="missing as_of_time"):
        await client.get_user_data_timestamp()

    client.base_url = "https://external-api.demo.kalshi.co/trade-api/v2"
    result = await client.get_user_data_timestamp()
    assert result["as_of_time"]


@pytest.mark.asyncio
async def test_announcements_endpoint_decodes_json_and_rejects_http_errors():
    client = object.__new__(KalshiAsyncClient)
    client.base_url = "https://demo.example.test/trade-api/v2/"
    response = SimpleNamespace(
        status=200,
        read=AsyncMock(return_value=b'{"announcements":[{"status":"active"}]}'),
    )
    client.client = SimpleNamespace(call_api=AsyncMock(return_value=response))

    async def execute(operation, **_kwargs):
        return await operation()

    client._execute_with_rate_limit = AsyncMock(side_effect=execute)
    result = await client.get_exchange_announcements()
    assert result["announcements"][0]["status"] == "active"
    client.client.call_api.assert_awaited_with(
        "GET",
        "https://demo.example.test/trade-api/v2/exchange/announcements",
        header_params={"Accept": "application/json"},
    )

    response.status = 404
    assert await client.get_exchange_announcements() == {"announcements": []}

    response.status = 503
    with pytest.raises(RuntimeError, match="HTTP 503"):
        await client.get_exchange_announcements()


def test_market_lifecycle_callbacks_are_separate_from_tickers():
    client = object.__new__(KalshiAsyncClient)
    callback = Mock()
    client.market_callbacks = [callback]
    client._handle_market_update({"type": "ticker", "msg": {}})
    callback.assert_not_called()
    event = {"type": "market_lifecycle_v2", "msg": {"event_type": "settled"}}
    client._handle_market_update(event)
    callback.assert_called_once_with(event)


@pytest.mark.asyncio
async def test_client_market_lifecycle_subscription_requires_connection():
    client = object.__new__(KalshiAsyncClient)
    client.stream_ws = SimpleNamespace(websocket=None, subscribe_market_lifecycle=AsyncMock())
    with pytest.raises(RuntimeError, match="not connected"):
        await client.subscribe_market_lifecycle()
    client.stream_ws.websocket = object()
    await client.subscribe_market_lifecycle()
    assert client._market_lifecycle_subscribed is True
