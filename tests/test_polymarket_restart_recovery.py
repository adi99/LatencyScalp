"""Polymarket positions and orders that outlive the process that opened them."""

import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from src.polymarket_venue.catalog import PolymarketCatalog, parse_games
from src.polymarket_venue.market_index import PolymarketMarketIndex
from src.polymarket_venue.trading import PolymarketTradingClient
from src.polymarket_venue.venue import PolymarketVenue
from src.venues.router import VenueRoutingClient
from src.venues.tickers import is_polymarket_order_id
from tests.test_main_orchestration import _bot
from tests.test_polymarket_trading_e2e import FakeGateway, market, trade

PM = "PM-t-mav"
ORDER = "0x" + "ab" * 32
KALSHI_ORDER = "5f0c8a3e-1d2b-4c6f-9a7e-2b8d4e6f1a3c"


def test_order_id_format_identifies_the_venue():
    assert is_polymarket_order_id(ORDER)
    assert not is_polymarket_order_id(KALSHI_ORDER)
    assert not is_polymarket_order_id("0x" + "ab" * 31)
    assert not is_polymarket_order_id(None)


@pytest.mark.asyncio
async def test_orders_from_before_a_restart_route_to_polymarket():
    trading = PolymarketTradingClient(FakeGateway(), PolymarketMarketIndex())
    kalshi = SimpleNamespace(get_order=AsyncMock(return_value={"order": {}}), cancel_order=AsyncMock())
    polymarket = SimpleNamespace(
        owns_order=trading.owns_order, get_order=AsyncMock(return_value={"order": {"order_id": ORDER}}),
        cancel_order=AsyncMock(return_value={"order": {}}),
    )
    router = VenueRoutingClient(kalshi, polymarket)
    await router.get_order(ORDER)
    await router.cancel_order(ORDER)
    polymarket.get_order.assert_awaited_once_with(ORDER)
    polymarket.cancel_order.assert_awaited_once_with(ORDER)
    await router.get_order(KALSHI_ORDER)
    kalshi.get_order.assert_awaited_once_with(KALSHI_ORDER)


def _restarted_client(**kwargs):
    gateway = FakeGateway()
    return PolymarketTradingClient(gateway, PolymarketMarketIndex(), **kwargs), gateway


def _remote(**values):
    return {"id": ORDER, "asset_id": "t-mav", "side": "BUY", "original_size": "10", "price": "0.48",
            "created_at": datetime.now(timezone.utc).isoformat(), **values}


@pytest.mark.asyncio
async def test_recovered_order_reports_its_settled_fill_count():
    trading, gateway = _restarted_client()
    gateway.get_order = AsyncMock(return_value=_remote(status="MATCHED", size_matched="10"))
    gateway.trades_list = [trade("t1", ORDER, size="6"), trade("t2", ORDER, size="4")]
    order = (await trading.get_order(ORDER))["order"]
    assert order["status"] == "executed" and order["fill_count_fp"] == "10.00"
    assert order["ticker"] == PM and order["ts_ms"] > 0

    gateway.trades_list = [trade("t1", ORDER, size="6"), trade("t2", ORDER, size="4", status="FAILED")]
    order = (await trading.get_order(ORDER))["order"]
    assert order["status"] == "canceled" and order["fill_count_fp"] == "6.00"


@pytest.mark.asyncio
async def test_recovered_order_stays_pending_until_its_trades_settle():
    trading, gateway = _restarted_client()
    gateway.get_order = AsyncMock(return_value=_remote(status="MATCHED", size_matched="10"))
    gateway.trades_list = [trade("t1", ORDER, status="MINED")]
    assert (await trading.get_order(ORDER))["order"]["status"] == "pending"
    gateway.trades_list = [trade("t1", ORDER, size="4")]  # trades API behind the CLOB
    pending = (await trading.get_order(ORDER))["order"]
    assert pending["status"] == "pending" and "fill_count_fp" not in pending


@pytest.mark.asyncio
async def test_recovered_order_without_any_record_is_unknown_and_open_orders_rest():
    trading, gateway = _restarted_client()
    assert (await trading.get_order(ORDER))["order"]["status"] == "unknown"
    gateway.trades_list = [trade("t1", ORDER, size="3")]
    gone = (await trading.get_order(ORDER))["order"]  # CLOB forgot it; trades remain
    assert gone["status"] == "canceled" and gone["fill_count_fp"] == "3.00"
    gateway.get_order = AsyncMock(return_value=_remote(status="DELAYED", size_matched="0"))
    assert (await trading.get_order(ORDER))["order"]["status"] == "resting"
    gateway.get_order = AsyncMock(return_value=_remote(status="SOMETHING_NEW", size_matched="0"))
    assert (await trading.get_order(ORDER))["order"]["status"] == "resting"  # unrecognised: may still fill
    gateway.get_order = AsyncMock(return_value=_remote(status="ORDER_STATUS_CANCELED", size_matched="3"))
    assert (await trading.get_order(ORDER))["order"]["fill_count_fp"] == "3.00"


@pytest.mark.asyncio
async def test_exits_are_sent_for_unindexed_outcomes_but_entries_are_not():
    trading, gateway = _restarted_client()
    gateway.responses.append({"ok": False, "code": "fak_not_filled", "message": ""})
    sell = await trading.create_order(PM, "yes", "sell", 10, yes_price=48)
    assert gateway.posted and sell["error"].startswith("polymarket_fak_not_filled")
    buy = await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
    assert buy["error"] == "polymarket_market_not_indexed"


def test_held_only_outcomes_never_pass_the_closing_check():
    index = PolymarketMarketIndex()
    index.register_held(PM, event_ticker="PIN-1", label="Mavericks")
    metadata = index.get_market_metadata(PM)
    assert metadata["held_only"] and metadata["title"] == "Mavericks" and metadata["asset_id"] == "t-mav"
    assert index.held_only_tickers() == [PM]
    assert index.is_market_closing_soon(PM) and index.is_market_closing_soon("PM-unknown")


def _venue(*, ready=True):
    catalog = PolymarketCatalog()
    if ready:
        catalog.load(parse_games([market()]))
    index = PolymarketMarketIndex()
    stream = SimpleNamespace(subscribe=AsyncMock(return_value=[]), max_game_hours=5.0,
                             books=SimpleNamespace(on_market_event=lambda callback: None),
                             clock=lambda: datetime.now(timezone.utc))
    return PolymarketVenue(
        catalog=catalog, stream=stream, matcher=None, index=index, books=None,
        market_index=None, orderbook_manager=None, trading=None, live=False,
    )


@pytest.mark.asyncio
async def test_restore_registers_catalog_outcomes_and_indexes_the_rest_exit_only():
    venue = _venue()
    await venue.restore({PM: {"event_id": "KXNBA-1"}, "PM-gone": {"market_label": "Old game"}})
    assert venue.index.get_market_metadata(PM)["event_ticker"] == "KXNBA-1"
    assert not venue.index.get_market_metadata(PM).get("held_only")
    gone = venue.index.get_market_metadata("PM-gone")
    assert gone["held_only"] and gone["title"] == "Old game" and gone["event_ticker"] == "PM-gone"
    held_call = next(call for call in venue.stream.subscribe.await_args_list if call.args == (["gone"],))
    # Exit-only outcomes are already expired: kept only while held.
    assert held_call.kwargs["game_start"] + timedelta(hours=5) <= datetime.now(timezone.utc)
    venue.stream.subscribe.reset_mock()
    await venue.restore({PM: {}})  # already indexed
    venue.stream.subscribe.assert_not_awaited()


@pytest.mark.asyncio
async def test_restore_without_a_catalog_upgrades_once_the_game_is_listed():
    venue = _venue(ready=False)
    await venue.restore({PM: {"event_id": "KXNBA-1"}}, catalog_wait_seconds=0.01)
    assert venue.index.get_market_metadata(PM)["held_only"]
    venue.catalog.load(parse_games([market()]))
    await venue._upgrade_held()
    metadata = venue.index.get_market_metadata(PM)
    assert not metadata.get("held_only") and metadata["event_ticker"] == "KXNBA-1"
    assert metadata["tick_size"] == 0.01


@pytest.mark.asyncio
async def test_prefetch_loop_upgrades_held_outcomes():
    venue = _venue()
    venue.index.register_held(PM, event_ticker="PIN-1")
    task = asyncio.create_task(venue._prefetch_loop())
    for _ in range(20):
        await asyncio.sleep(0)
        if not venue.index.held_only_tickers():
            break
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    assert venue.index.held_only_tickers() == []


@pytest.mark.asyncio
async def test_bot_restores_held_polymarket_outcomes_and_their_pinnacle_links():
    bot = _bot()
    bot.polymarket = None
    await bot._restore_polymarket_markets()  # Polymarket disabled

    bot.polymarket = SimpleNamespace(restore=AsyncMock())
    bot.position_manager = SimpleNamespace(
        get_all_positions=AsyncMock(return_value=[
            {"ticker": "KXNBA-HOME", "risk_context": {}},
            {"ticker": PM, "risk_context": {"pinnacle_event_id": 77, "pinnacle_role": "away", "event_id": "E"}},
        ]),
        get_pending_orders=AsyncMock(return_value=[{"ticker": "PM-x", "execution_context": {"event_id": "E2"}}]),
    )
    await bot._restore_polymarket_markets()
    held = bot.polymarket.restore.await_args.args[0]
    assert set(held) == {PM, "PM-x"} and held["PM-x"] == {"event_id": "E2"}
    assert bot._ticker_pinnacle_event == {PM: "77"} and bot._ticker_pinnacle_role == {PM: "away"}

    bot.polymarket.restore = AsyncMock(side_effect=RuntimeError("catalog down"))
    bot._ticker_pinnacle_event, bot._ticker_pinnacle_role = {}, {}
    await bot._restore_polymarket_markets()  # logged; links still restored
    assert bot._ticker_pinnacle_role == {PM: "away"}

    bot.position_manager.get_all_positions = AsyncMock(return_value=[])
    bot.position_manager.get_pending_orders = AsyncMock(return_value=[])
    bot.polymarket.restore = AsyncMock()
    await bot._restore_polymarket_markets()
    bot.polymarket.restore.assert_not_awaited()


@pytest.mark.asyncio
async def test_polymarket_entries_record_their_pinnacle_role(monkeypatch):
    from tests.test_liquidity_sizing import ASK, _book
    import main

    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
    monkeypatch.setattr(main.Config, "MAX_ENTRY_TO_BID_DEPTH_RATIO", 1.0)
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees", lambda **_: (True, None))
    bot = _bot()
    _book(bot)
    bot._ticker_pinnacle_role[PM] = "home"
    bot.polymarket = object()
    bot._share_game_risk_key = AsyncMock()
    bot.position_manager.calculate_position_size.return_value = 10
    bot._edge_at_size = Mock(return_value=.2)
    # The execution-value gate (and its Polymarket delay requirement) has its
    # own tests; this one is about what an admitted entry records.
    bot._execution_value = Mock(return_value={"net_per_share": 1.0, "expected_net_dollars": 1.0})
    await bot._evaluate_side_entry(
        ticker=PM, side="yes", label="YES", fair_prob=.7, ask=ASK, edge=.2, edge_raw=.2,
        exit_price=60, market={"ticker": PM, "volume_24h": 1}, orderbook={},
        market_metadata={"event_ticker": "EVT", "venue": "polymarket"}, calculation={},
        odds_data={"id": "event", "sport_id": 6}, team_code="H", outcome_count=2,
    )
    assert "'pinnacle_role': 'home'" in str(bot.executor.execute_trade.await_args)
    bot._share_game_risk_key.assert_awaited_once()
