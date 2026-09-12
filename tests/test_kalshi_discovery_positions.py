"""Offline regression tests for SDK market discovery and portfolio reads."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, call

import pytest

from src.kalshi.async_client import KalshiAsyncClient
from src.utils.cache import MarketMetadataCache


class SDKModel:
    """SDK-like model whose public serialization API is to_dict()."""

    def __init__(self, payload):
        self.payload = payload

    def to_dict(self):
        return self.payload


class BrokenSDKModel:
    def to_dict(self):
        raise ValueError("Cannot serialize response")


@pytest.fixture
def client():
    # Bypass construction: no credentials, HTTP session, or WebSocket exists.
    wrapper = object.__new__(KalshiAsyncClient)
    wrapper.client = SimpleNamespace(get_markets=AsyncMock(), get_positions=AsyncMock())
    wrapper.market_cache = MarketMetadataCache()
    wrapper.rate_limiter = SimpleNamespace(acquire_read=AsyncMock())
    wrapper.api_error_callbacks = []
    return wrapper


@pytest.mark.asyncio
@pytest.mark.parametrize("series_field", [{}, {"series_ticker": None}, {"series_ticker": ""}])
async def test_markets_without_series_survive_and_populate_series_cache(client, series_field):
    raw = {"ticker": "SERIES-EVENT-YES", "event_ticker": "SERIES-EVENT", **series_field}
    client.client.get_markets.return_value = SDKModel({"markets": [SDKModel(raw)], "cursor": ""})

    result = await client.get_markets(series_ticker="SERIES", limit=25)

    expected = {**raw, "series_ticker": "SERIES"}
    assert result == {"markets": [expected]}
    assert raw == {"ticker": "SERIES-EVENT-YES", "event_ticker": "SERIES-EVENT", **series_field}
    assert await client.market_cache.get_markets_by_series("SERIES") == [expected]
    assert await client.market_cache.get_market(raw["ticker"]) == expected
    assert await client.get_markets(series_ticker="SERIES", limit=25) == result
    client.client.get_markets.assert_awaited_once_with(
        limit=25, status="open", series_ticker="SERIES", cursor=None,
    )


@pytest.mark.asyncio
async def test_market_discovery_relies_on_server_filter_and_preserves_cursor(client):
    rows = [
        {"ticker": "A", "event_ticker": "SERIES-EVENT"},
        {"ticker": "B", "series_ticker": "SERVER-METADATA"},
    ]
    client.client.get_markets.return_value = SDKModel({"markets": rows, "cursor": "next-page"})

    result = await client.get_markets(series_ticker="SERIES", cursor="previous-page", use_cache=False)

    assert result == {
        "markets": [{**rows[0], "series_ticker": "SERIES"}, rows[1]],
        "cursor": "next-page",
    }
    client.client.get_markets.assert_awaited_once_with(
        limit=1000, status="open", series_ticker="SERIES", cursor="previous-page",
    )


@pytest.mark.asyncio
async def test_unfiltered_markets_do_not_invent_series_metadata(client):
    market = {"ticker": "A", "event_ticker": "EVENT"}
    client.client.get_markets.return_value = SDKModel({"markets": [market]})

    assert await client.get_markets() == {"markets": [market]}
    assert await client.market_cache.get_market("A") == market
    assert client.market_cache.series_index == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("ticker", [None, "TARGET", "ABSENT"])
async def test_positions_fetch_all_sdk_pages_before_filtering(client, ticker):
    rows = [
        {"ticker": "OTHER", "position_fp": "3.00"},
        {"ticker": "TARGET", "position_fp": "-2.50", "market_exposure_dollars": "1.234567"},
        {"ticker": "TARGET", "position_fp": "0.00", "resting_orders_count": 1},
    ]
    client.client.get_positions.side_effect = [
        SDKModel({"market_positions": [SDKModel(rows[0])], "event_positions": [], "cursor": "page-2"}),
        SDKModel({"market_positions": [], "event_positions": [], "cursor": "page-3"}),
        SDKModel({"market_positions": [SDKModel(rows[1])], "cursor": "page-4"}),
        SDKModel({"market_positions": [SDKModel(rows[2])], "cursor": ""}),
    ]

    result = await client.get_positions(ticker=ticker)

    assert result == {"positions": [row for row in rows if ticker is None or row["ticker"] == ticker]}
    assert client.client.get_positions.await_args_list == [
        call(cursor=None), call(cursor="page-2"), call(cursor="page-3"), call(cursor="page-4"),
    ]
    assert client.rate_limiter.acquire_read.await_args_list == [
        call(endpoint="get_positions", method="GET", path="/portfolio/positions"),
    ] * 4


@pytest.mark.asyncio
async def test_legacy_positions_and_market_ticker_are_supported(client):
    rows = [{"market_ticker": "TARGET", "position": -2}, {"ticker": "OTHER", "position": 0}]
    client.client.get_positions.side_effect = [
        {"positions": [SDKModel(rows[0])], "cursor": "legacy-next"},
        SDKModel({"positions": [rows[1]]}),
    ]

    assert await client.get_positions(ticker="TARGET") == {"positions": rows[:1]}
    assert client.client.get_positions.await_args_list == [call(cursor=None), call(cursor="legacy-next")]


@pytest.mark.asyncio
@pytest.mark.parametrize("cursor", [None, ""])
async def test_explicit_empty_current_positions_are_authoritative(client, cursor):
    client.client.get_positions.return_value = SDKModel({
        "market_positions": [], "positions": [{"ticker": "OLD", "position": 1}], "cursor": cursor,
    })

    assert await client.get_positions() == {"positions": []}
    client.client.get_positions.assert_awaited_once_with(cursor=None)


@pytest.mark.asyncio
@pytest.mark.parametrize("page", [
    None, [], "invalid", {}, {"event_positions": []},
    {"market_positions": None}, {"market_positions": {}}, {"market_positions": "invalid"},
    {"positions": None}, {"positions": {}},
    {"market_positions": None, "positions": []},
    {"market_positions": [], "cursor": 0}, {"market_positions": [], "cursor": False},
    {"market_positions": [], "cursor": []}, {"market_positions": [], "cursor": {}},
    SDKModel(None), SDKModel([]), BrokenSDKModel(),
])
async def test_malformed_page_never_returns_empty_or_partial_positions(client, page):
    client.client.get_positions.side_effect = [
        {"market_positions": [{"ticker": "TARGET", "position_fp": "1.00"}], "cursor": "next"},
        page,
    ]

    with pytest.raises(RuntimeError, match="Malformed positions response"):
        await client.get_positions(ticker="TARGET")
    assert client.client.get_positions.await_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("row", [
    None, [], "invalid", {}, SDKModel({}), SDKModel([]), BrokenSDKModel(),
    {"position_fp": "1.00"}, {"ticker": 123, "position": 1},
    {"ticker": " ", "position": 1}, {"ticker": "OTHER"},
    {"ticker": "OTHER", "position_fp": None}, {"ticker": "OTHER", "position_fp": "garbage"},
    {"ticker": "OTHER", "position_fp": "NaN"}, {"ticker": "OTHER", "position_fp": "Infinity"},
    {"ticker": "OTHER", "position": float("nan")}, {"ticker": "OTHER", "position": False},
    {"ticker": "OTHER", "position": []}, {"ticker": "OTHER", "position": {}},
])
async def test_malformed_row_is_not_silently_discarded_even_when_filtered_out(client, row):
    client.client.get_positions.return_value = SDKModel({
        "market_positions": [{"ticker": "TARGET", "position_fp": "1.00"}, row],
    })

    with pytest.raises(RuntimeError, match="Malformed positions response: row 1"):
        await client.get_positions(ticker="TARGET")


@pytest.mark.asyncio
@pytest.mark.parametrize("cursors", [["same", "same"], ["a", "b", "a"]])
async def test_repeated_cursor_fails_closed_instead_of_looping(client, cursors):
    client.client.get_positions.side_effect = [
        SDKModel({"market_positions": [], "cursor": cursor}) for cursor in cursors
    ]

    with pytest.raises(RuntimeError, match="repeated cursor"):
        await client.get_positions()
    assert client.client.get_positions.await_count == len(cursors)


@pytest.mark.asyncio
async def test_later_page_transport_failure_propagates_without_partial_result(client, monkeypatch):
    async def no_retry(operation, **kwargs):
        return await operation()

    monkeypatch.setattr(client, "_execute_with_rate_limit", no_retry)
    client.client.get_positions.side_effect = [
        {"market_positions": [{"ticker": "TARGET", "position_fp": "1.00"}], "cursor": "next"},
        OSError("offline transport failure"),
    ]

    with pytest.raises(OSError, match="offline transport failure"):
        await client.get_positions()
    assert client.client.get_positions.await_args_list == [call(cursor=None), call(cursor="next")]
