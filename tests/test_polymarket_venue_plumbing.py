"""Order-book view, composites, router merges, market index and venue lifecycle."""

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from src.polymarket_venue import venue as venue_module
from src.polymarket_venue.catalog import PolymarketCatalog, parse_games
from src.polymarket_venue.market_index import PolymarketMarketIndex, market_fee_for
from src.polymarket_venue.market_stream import PolymarketBooks
from src.polymarket_venue.orderbook_view import PolymarketOrderbookView, to_cents
from src.polymarket_venue.trading import PolymarketTradingClient
from src.venues.composite import VenueMarketIndex, VenueOrderbookManager
from src.venues.fees import QuadraticFeeModel
from src.venues.router import VenueRoutingClient
from src.venues.tickers import asset_id_for, is_polymarket_ticker, polymarket_ticker, venue_for_ticker
from tests.test_polymarket_trading_e2e import market

PM = "PM-t-mav"


def test_tickers():
    assert polymarket_ticker(" a ") == "PM-a" and asset_id_for("PM-a") == "a"
    assert is_polymarket_ticker("PM-a") and not is_polymarket_ticker("PM-") and not is_polymarket_ticker(5)
    assert venue_for_ticker("PM-a") == "polymarket" and venue_for_ticker("KX") == "kalshi"
    with pytest.raises(ValueError):
        polymarket_ticker("")
    with pytest.raises(ValueError):
        asset_id_for("KX")


def books_view():
    now = [100.0]
    books = PolymarketBooks(clock=lambda: now[0])
    books.apply({"event_type": "book", "asset_id": "t-mav",
                 "bids": [{"price": "0.47", "size": "20"}, {"price": "0.455", "size": "5"}],
                 "asks": [{"price": "0.48", "size": "30"}]})
    return PolymarketOrderbookView(books), books, now


def test_orderbook_view_speaks_kalshi_cents():
    view, books, now = books_view()
    assert to_cents(None) is None and to_cents(.485) == 48.5 and to_cents(.48) == 48
    assert view.is_ready(PM) and not view.is_ready("KX") and not view.is_ready("PM-other")
    assert view.get_best_bid_ask(PM, "yes") == (47, 48)
    assert view.get_best_bid_ask(PM, "no") == (52, 53)
    assert view.get_spread(PM) == 1 and view.get_spread("PM-other") is None
    assert view.get_depth(PM, "yes", 47) == 20 and view.get_depth(PM, "no", 52) == 30
    assert view.get_depth(PM, "yes") == 25 and view.get_depth(PM, "maybe") == 0
    assert view.get_depth("KX", "yes") == 0
    now[0] = 103.0
    assert view.get_age_seconds(PM) == 3 and view.get_quiet_seconds(PM) == 3
    books.note_alive()
    assert view.get_age_seconds(PM) == 0 and view.get_quiet_seconds(PM) == 3
    assert not view.is_stale(PM, 1) and view.is_stale("PM-other")
    assert view.get_age_seconds("KX") is None and view.get_quiet_seconds("KX") is None
    assert view.get_quiet_seconds("PM-other") is None
    snapshot = view.get_orderbook_snapshot(PM)
    assert {"price": 48, "type": "ask", "size": 30} in snapshot["yes"]
    assert {"price": 53, "type": "ask", "size": 20} in snapshot["no"]
    assert view.get_orderbook_snapshot("PM-other") is None
    books.mark_unready()
    assert view.get_age_seconds(PM) is None


def test_composites_route_pm_tickers_and_delegate_the_rest():
    kalshi_books = SimpleNamespace(is_ready=Mock(return_value="kalshi"), applied_updates={"KX": 3})
    polymarket_books = SimpleNamespace(is_ready=Mock(return_value="poly"))
    books = VenueOrderbookManager(kalshi_books, polymarket_books)
    assert books.is_ready("KX") == "kalshi" and books.is_ready(PM) == "poly"
    assert books.is_ready(ticker=PM) == "poly"
    assert books.applied_updates == {"KX": 3}
    books.flag = True
    assert kalshi_books.flag is True
    index = VenueMarketIndex(SimpleNamespace(get_market_metadata=lambda t: "k", market_metadata={"KX": 1}),
                             SimpleNamespace(get_market_metadata=lambda t: "p"))
    assert index.get_market_metadata(PM) == "p" and index.get_market_metadata("KX") == "k"
    assert index.market_metadata == {"KX": 1}


@pytest.mark.asyncio
async def test_market_index_closing_and_fees():
    start = datetime(2026, 10, 11, 23, tzinfo=timezone.utc)
    clock = [start + timedelta(hours=4, minutes=59)]
    index = PolymarketMarketIndex(max_game_hours=5, min_daily_volume_usd=100000, kalshi_min_daily_volume=10,
                                  clock=lambda: clock[0])
    game = parse_games([market(gameStartTime=start.isoformat())])[0]
    ticker = index.register(game, game.outcomes[0], event_ticker="PIN-1")
    metadata = index.get_market_metadata(ticker)
    assert metadata["volume_24h"] == 0 and metadata["series_ticker"] == "nba-2026"
    assert index.get_market_fee(ticker).multiplier == pytest.approx(.05 / .07)
    assert index.get_market_fee("PM-x") is None and index.get_market_metadata("PM-x") is None
    assert not index.is_market_closing_soon(ticker, buffer_seconds=30)
    assert await index.check_market_closing_soon(ticker, buffer_seconds=120)
    assert index.is_market_closing_soon("PM-x")  # unindexed: never open for entries
    unpriced = SimpleNamespace(fee=None)
    assert not market_fee_for(unpriced).priceable
    assert not market_fee_for(SimpleNamespace(fee=QuadraticFeeModel(rate=.05, exponent=2))).priceable


class Venue:
    def __init__(self, name, *, positions=(), orders=(), fills=(), as_of="2026-10-06T12:00:00+00:00", owns=False):
        self.name, self.owns = name, owns
        self.get_positions = AsyncMock(return_value={"positions": list(positions), "cursor": None})
        self.get_orders = AsyncMock(return_value={"orders": list(orders)})
        self.get_fills = AsyncMock(return_value={"fills": list(fills)})
        self.get_balance = AsyncMock(return_value={"balance": 100, "portfolio_value": 50})
        self.get_user_data_timestamp = AsyncMock(return_value={"as_of_time": as_of, "venue": name})
        self.create_order = AsyncMock(return_value={"venue": name})
        self.queue_order = AsyncMock(return_value={"queued": name})
        self.cancel_order = AsyncMock(return_value={"cancelled": name})
        self.get_order = AsyncMock(return_value={"order": name})
        self.cancel_all_resting_orders = AsyncMock(return_value={"cancelled": [name], "failed": []})
        self.get_queue_positions = AsyncMock(return_value={"queue_positions": [name]})
        for hook in ("on_fill", "on_order_update", "on_api_error", "block_new_entries"):
            setattr(self, hook, Mock())
        self.order_group_id = "group" if name == "kalshi" else None

    def owns_order(self, order_id):
        return self.owns


@pytest.mark.asyncio
async def test_router_routes_orders_and_merges_account_reads():
    kalshi = Venue("kalshi", positions=[{"ticker": "KX"}], orders=[{"order_id": "k"}], fills=[{"trade_id": "k"}])
    poly = Venue("polymarket", positions=[{"ticker": PM}], orders=[{"order_id": "p"}], fills=[{"trade_id": "p"}],
                 as_of="2026-10-06T11:59:00+00:00")
    router = VenueRoutingClient(kalshi, poly)
    assert router.order_group_id == "group"
    router.order_submission_validator = "validator"
    router.latency_tracker = "tracker"
    assert poly.order_submission_validator == "validator" and kalshi.latency_tracker == "tracker"
    for hook in ("on_fill", "on_order_update", "on_api_error"):
        getattr(router, hook)("cb")
        getattr(kalshi, hook).assert_called_once_with("cb")
        getattr(poly, hook).assert_called_once_with("cb")
    router.block_new_entries()
    assert (await router.create_order(PM, "yes"))["venue"] == "polymarket"
    assert (await router.create_order("KX", "yes"))["venue"] == "kalshi"
    assert (await router.queue_order({"ticker": "KX"}))["queued"] == "kalshi"
    assert (await router.queue_order({"ticker": PM, "side": "yes"}))["venue"] == "polymarket"
    poly.create_order.assert_awaited_with(PM, side="yes")
    assert (await router.cancel_order("o"))["cancelled"] == "kalshi"
    poly.owns = True
    assert (await router.cancel_order("o"))["cancelled"] == "polymarket"
    assert (await router.get_order("o"))["order"] == "polymarket"
    assert [p["ticker"] for p in (await router.get_positions())["positions"]] == ["KX", PM]
    assert (await router.get_positions(PM))["positions"] == [{"ticker": PM}]
    assert len((await router.get_orders(status="open"))["orders"]) == 2
    assert len((await router.get_fills(limit=5))["fills"]) == 2
    assert (await router.get_fills(order_id="o"))["fills"] == [{"trade_id": "p"}]
    balance = await router.get_balance()
    assert balance["balance"] == 200 and balance["portfolio_value"] == 100
    assert (await router.get_user_data_timestamp())["venue"] == "polymarket"
    poly.get_user_data_timestamp.return_value = {"as_of_time": "2026-10-06T13:00:00Z"}
    assert (await router.get_user_data_timestamp())["venue"] == "kalshi"
    assert await router.get_queue_positions(market_tickers=[PM]) == {"queue_positions": []}
    assert (await router.get_queue_positions(market_tickers=["KX", PM]))["queue_positions"] == ["kalshi"]
    kalshi.get_queue_positions.assert_awaited_with(market_tickers=["KX"])
    merged = await router.cancel_all_resting_orders()
    assert merged["cancelled"] == ["kalshi", "polymarket"]
    poly.cancel_all_resting_orders.side_effect = RuntimeError("down")
    assert (await router.cancel_all_resting_orders())["failed"] == [{"venue": "polymarket", "error": "down"}]


def built_venue(monkeypatch, live=False):
    config = SimpleNamespace(
        POLYMARKET_GAMMA_URL="https://gamma.example", POLYMARKET_CATALOG_REFRESH_SECONDS=900,
        POLYMARKET_MARKET_WS_URL="wss://ws.example", SPORTSMELD_API_KEY="sm-key", SPORTSMELD_BASE_URL="https://sportsmeld.example", SPORTSMELD_REQUESTS_PER_SECOND=3, SPORTSMELD_TIMEOUT_SECONDS=10, SPORTSMELD_MAX_EVENTS_PER_SOURCE=50, SPORTSMELD_BATCH_INTERVAL_SECONDS=1,
        POLYMARKET_MAX_GAME_HOURS=5, POLYMARKET_MIN_DAILY_VOLUME_USD=1000, MIN_DAILY_VOLUME=10,
        SUBMISSIONS_ENABLED=live, POLYMARKET_PRIVATE_KEY="0x" + "1" * 64, POLYMARKET_WALLET_ADDRESS=None,
        POLYMARKET_API_KEY=None, POLYMARKET_API_SECRET=None, POLYMARKET_API_PASSPHRASE=None,
        POLYMARKET_FILL_CONFIRMATION="CONFIRMED", POLYMARKET_SETTLE_GRACE_SECONDS=30,
        POLYMARKET_SETTLEMENT_ALERT_SECONDS=120,
    )
    return venue_module.build_polymarket_venue(config, kalshi_index=SimpleNamespace(), kalshi_books=SimpleNamespace())


@pytest.mark.asyncio
async def test_shadow_venue_refuses_exchange_calls(monkeypatch):
    venue = built_venue(monkeypatch)
    assert isinstance(venue.trading.gateway, venue_module.ShadowGateway) and not venue.live
    # Order checks see the market stream's tick_size_change updates.
    assert venue.trading.tick_sizes is venue.stream.books.tick_size
    with pytest.raises(RuntimeError, match="shadow mode"):
        await venue.trading.gateway.place_order()
    assert isinstance(venue.routing_client(SimpleNamespace()), VenueRoutingClient)


@pytest.mark.asyncio
@pytest.mark.parametrize("geoblock,blocked", [({"blocked": False}, False), ({"blocked": True, "country": "US"}, True),
                                              (RuntimeError("offline"), True)])
async def test_live_venue_start_checks_region_then_connects(monkeypatch, geoblock, blocked):
    venue = built_venue(monkeypatch, live=True)
    assert venue.live
    monkeypatch.setattr(venue_module, "check_geoblock",
                        AsyncMock(side_effect=geoblock) if isinstance(geoblock, Exception) else AsyncMock(return_value=geoblock))
    for part in (venue.catalog, venue.stream):
        part.start, part.stop = AsyncMock(), AsyncMock()
    venue.trading.connect, venue.trading.close = AsyncMock(), AsyncMock()
    monkeypatch.setattr(venue, "_prefetch_loop", AsyncMock())
    await venue.start()
    assert venue.trading._entries_blocked is blocked
    venue.trading.connect.assert_awaited_once()
    await venue.stop()
    venue.trading.close.assert_awaited_once()
    venue.stream.stop.assert_awaited_once()


@pytest.mark.asyncio
async def test_register_and_prefetch_subscribe_books(monkeypatch):
    venue = built_venue(monkeypatch)
    now = datetime.now(timezone.utc)
    soon, later = parse_games([market(gameStartTime=(now + timedelta(minutes=30)).isoformat()),
                               {**market(gameStartTime=(now + timedelta(hours=9)).isoformat()),
                                "clobTokenIds": '["x1", "x2"]', "events": [{"id": "e2"}]}])
    venue.catalog.load([soon, later])
    venue.stream.subscribe = AsyncMock(side_effect=lambda assets: list(assets))
    assert await venue.prefetch_once(now) == 2
    assert await venue.register(soon, soon.outcomes[0], event_ticker="PIN-1") == PM
    assert venue.index.get_market_metadata(PM)["event_ticker"] == "PIN-1"
    calls = []

    async def failing_prefetch(now=None):
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("down")
        raise asyncio.CancelledError

    monkeypatch.setattr(venue, "prefetch_once", failing_prefetch)
    monkeypatch.setattr(venue_module, "PREFETCH_INTERVAL_SECONDS", 0)
    with pytest.raises(asyncio.CancelledError):
        await venue._prefetch_loop()
    assert len(calls) == 2


def test_build_market_data_from_config(monkeypatch):
    venue = built_venue(monkeypatch)
    assert isinstance(venue.catalog, PolymarketCatalog) and venue.catalog.base_url == "https://gamma.example"
    assert venue.stream.url == "wss://ws.example"
    assert venue.trading.orderbook_manager is venue.orderbook_manager


@pytest.mark.asyncio
async def test_trading_client_lifecycle_closed_only_and_stream(monkeypatch):
    events = [{"type": "order", "payload": {"id": "missing"}}, {"type": "other"},
              {"type": "trade", "payload": None}]

    class Gateway:
        wallet = "0xme"
        start, close = AsyncMock(), AsyncMock()
        closed_only = AsyncMock(return_value=True)

        async def user_events(self):
            for event in events:
                yield event
            raise RuntimeError("stream dropped")

    index = PolymarketMarketIndex()
    trading = PolymarketTradingClient(Gateway(), index, poll_interval_seconds=0)
    trading.poll_once = AsyncMock(side_effect=[RuntimeError("poll"), None, None, None, None])
    await trading.connect()
    await trading.connect()  # idempotent
    assert trading._entries_blocked
    await asyncio.sleep(0.05)
    await trading.close()
    Gateway.close.assert_awaited_once()
    assert (await trading.create_order(PM, "yes", "sell", 1, yes_price=50))["not_submitted"]  # closing
    with pytest.raises(ValueError):
        PolymarketTradingClient(Gateway(), index, fill_status="SOON")
