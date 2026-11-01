"""Polymarket orders and fills through the real executor, ledger and reconciliation."""

import asyncio
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
import pytest_asyncio

from src.polymarket_venue.catalog import parse_games
from src.polymarket_venue.market_index import PolymarketMarketIndex
from src.polymarket_venue.trading import PolymarketTradingClient
from src.storage.ledger import TransactionalLedger
from src.strategy.executor import TradeExecutor
from src.strategy.position_manager import PositionManager
from src.venues.router import VenueRoutingClient

TICKER = "PM-t-mav"
NOW = datetime.now(timezone.utc)


def market(**extra):
    return {
        "question": "Mavericks vs. Rockets", "conditionId": "c1", "slug": "mav-hou",
        "outcomes": '["Mavericks", "Rockets"]', "clobTokenIds": json.dumps(["t-mav", "t-hou"]),
        "gameStartTime": NOW.isoformat(), "secondsDelay": 1, "orderPriceMinTickSize": 0.01,
        "orderMinSize": 5, "negRisk": False, "volume24hr": 50000,
        "feesEnabled": True, "feeSchedule": {"exponent": 1, "rate": 0.05, "takerOnly": True},
        "events": [{"id": "e1", "title": "Mavericks vs. Rockets", "seriesSlug": "nba-2026"}], **extra,
    }


class FakeGateway:
    wallet = "0xME"

    def __init__(self):
        self.posted, self.responses = [], []
        self.trades_list, self.positions_list, self.open = [], [], []
        self.cash = Decimal("100")
        self.cancelled = []

    async def start(self):
        pass

    async def close(self):
        pass

    async def closed_only(self):
        return False

    async def place_order(self, **order):
        self.posted.append(order)
        return self.responses.pop(0)

    async def cancel_order(self, order_id):
        self.cancelled.append(order_id)
        return {"canceled": [order_id], "not_canceled": {}}

    async def cancel_all(self):
        return {"canceled": ["x"], "not_canceled": {"y": "gone"}}

    async def get_order(self, order_id):
        return None

    async def open_orders(self):
        return list(self.open)

    async def trades(self, *, after=None, asset_id=None):
        return [trade for trade in self.trades_list if asset_id in (None, trade["asset_id"])]

    async def positions(self):
        return list(self.positions_list)

    async def collateral_balance(self):
        return self.cash


def trade(trade_id, order_id, *, side="BUY", size="10", price="0.48", status="CONFIRMED", **extra):
    return {"id": trade_id, "taker_order_id": order_id, "asset_id": "t-mav", "side": side,
            "size": Decimal(size), "price": Decimal(price), "status": status, "trader_side": "TAKER",
            "matched_at": datetime.now(timezone.utc), "maker_orders": [], **extra}


def accepted(order_id, status="matched", making="4.80", taking="10", trade_ids=("t1",)):
    return {"ok": True, "order_id": order_id, "status": status, "making_amount": Decimal(making),
            "taking_amount": Decimal(taking), "trade_ids": list(trade_ids)}


def kalshi_client():
    as_of = {"as_of_time": (datetime.now(timezone.utc) + timedelta(seconds=5)).isoformat()}
    return SimpleNamespace(
        get_user_data_timestamp=AsyncMock(return_value=as_of),
        get_positions=AsyncMock(return_value={"positions": []}),
        get_orders=AsyncMock(return_value={"orders": []}),
        get_fills=AsyncMock(return_value={"fills": []}),
        get_balance=AsyncMock(return_value={"balance": 10_000, "portfolio_value": 0}),
        get_queue_positions=AsyncMock(return_value={"queue_positions": []}),
        cancel_all_resting_orders=AsyncMock(return_value={"cancelled": [], "failed": []}),
        block_new_entries=Mock(), on_fill=Mock(), on_order_update=Mock(), on_api_error=Mock(),
    )


async def until(predicate, timeout=3.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not reached")
        await asyncio.sleep(0.01)


@pytest_asyncio.fixture
async def stack(tmp_path):
    index = PolymarketMarketIndex(min_daily_volume_usd=1000, kalshi_min_daily_volume=10)
    game = parse_games([market()])[0]
    assert index.register(game, game.outcomes[0], event_ticker="PIN-1") == TICKER
    gateway = FakeGateway()
    trading = PolymarketTradingClient(gateway, index, settle_grace_seconds=0)
    router = VenueRoutingClient(kalshi_client(), trading)
    ledger = TransactionalLedger("sqlite+aiosqlite:///:memory:")
    await ledger.initialize()
    manager = PositionManager(1000, 300)
    executor = TradeExecutor(router, manager, ledger, submissions_enabled=True,
                             metrics_file=str(tmp_path / "metrics.json"))
    executor.reconciliation_lag_timeout_seconds = 0
    await executor.start()
    yield SimpleNamespace(executor=executor, trading=trading, gateway=gateway, manager=manager, router=router)
    await executor.stop()
    await ledger.close()


async def buy(stack, size=10, price=48):
    return await stack.executor.execute_trade(
        ticker=TICKER, side="yes", action="buy", price=price, size=size, edge=0.08, sizing_edge=0.08,
        pinnacle_price=0.6, kalshi_price=price / 100,
    )


@pytest.mark.asyncio
async def test_dust_cap_uses_venue_minimum_and_blocks_before_submission(stack):
    stack.manager.max_polymarket_dust_exposure = 1
    result = await stack.executor.execute_trade(ticker=TICKER, side='yes', action='buy', price=48,
        size=10, edge=.2, sizing_edge=.2, execution_context={'min_order_size': .01})
    assert result is None
    assert not stack.gateway.posted
    assert await stack.manager.get_pending_orders() == []


@pytest.mark.asyncio
async def test_fill_is_booked_only_after_on_chain_confirmation_then_reconciles(stack):
    stack.gateway.responses.append(accepted("o1"))
    client_order_id = await buy(stack)
    await until(lambda: stack.gateway.posted)
    posted = dict(stack.gateway.posted[0])
    expiration = posted.pop("expiration")
    # Entries are share-sized GTD orders: a FAK BUY would target collateral.
    assert posted == {"asset_id": "t-mav", "side": "BUY", "price": Decimal("0.48"),
                      "size": Decimal("10"), "order_type": "GTD"}
    assert 180 < expiration - stack.trading.clock() <= 300

    for status in ("MATCHED", "MINED"):
        stack.trading.handle_user_event({"type": "trade", "payload": trade(
            "t1", "o1", status=status, matched_at=NOW - timedelta(seconds=70))})
        await asyncio.sleep(0.05)
        assert await stack.manager.get_position(TICKER, "yes") is None
        exposure = stack.trading.pending_matched_exposure()
        assert exposure[0]['quantity'] == 10
        assert exposure[0]['notional_dollars'] == pytest.approx(4.8)
        # Unsettled trades hold the reconciliation watermark back.
        as_of = (await stack.trading.get_user_data_timestamp())["as_of_time"]
        assert datetime.fromisoformat(as_of) < datetime.now(timezone.utc)

    stack.trading.handle_user_event({"type": "trade", "payload": trade("t1", "o1")})
    await until(lambda: stack.executor.processed_fill_ids)
    position = await stack.manager.get_position(TICKER, "yes")
    assert position["size"] == 10 and position["entry_price"] == 48
    assert stack.trading.pending_matched_exposure() == []
    assert position['entry_time'].timestamp() == pytest.approx((NOW - timedelta(seconds=70)).timestamp(), abs=.001)
    await until(lambda: client_order_id not in stack.executor.pending_client_order_ids)
    assert await stack.manager.get_pending_orders() == []

    stack.gateway.trades_list = [trade("t1", "o1")]
    stack.gateway.positions_list = [{"asset_id": "t-mav", "current_size": Decimal("10"),
                                     "entry_cost_usdc": Decimal("4.8"), "avg_price": Decimal("0.48"),
                                     "current_value": Decimal("5"), "last_event_at": NOW}]
    summary = await stack.executor.run_continuous_reconciliation_once()
    assert summary["status"] == "completed", summary["discrepancies"]
    assert summary["equity"]["cash_cents"] == str(10_000 + 10_000.0)

    # Exit: a FAK sell at the bid closes the position once it settles.
    stack.gateway.responses.append(accepted("o2", making="10", taking="5.50", trade_ids=("t2",)))
    await stack.executor.execute_trade(ticker=TICKER, side="yes", action="sell", price=55, size=10,
                                       edge=0.0, close_reason="convergence")
    await until(lambda: len(stack.gateway.posted) == 2)
    assert stack.gateway.posted[1]["side"] == "SELL" and stack.gateway.posted[1]["price"] == Decimal("0.55")
    stack.trading.handle_user_event({"type": "trade", "payload": trade("t2", "o2", side="SELL", price="0.55")})
    await until(lambda: "t2" in stack.executor.processed_fill_ids)
    await until(lambda: True)
    assert await stack.manager.get_position(TICKER, "yes") is None


@pytest.mark.asyncio
async def test_missing_matched_trades_keep_executor_reservation_after_timeout(stack):
    stack.gateway.responses.append(accepted("missing-order", trade_ids=("late-trade",)))
    client_order_id = await buy(stack)
    await until(lambda: "missing-order" in stack.trading.orders)
    order = stack.trading.orders["missing-order"]
    stack.trading.clock = lambda: order["created"] + stack.trading.settlement_alert_seconds + 1
    await stack.trading.poll_once()
    assert not order["finished"]
    assert client_order_id in stack.executor.pending_client_order_ids
    assert any(row["client_order_id"] == client_order_id
               for row in await stack.manager.get_pending_orders())
    assert await stack.manager.get_position(TICKER, "yes") is None

    stack.gateway.trades_list = [trade("late-trade", "missing-order")]
    await stack.trading.poll_once()
    await until(lambda: "late-trade" in stack.executor.processed_fill_ids)
    await until(lambda: client_order_id not in stack.executor.pending_client_order_ids)
    assert (await stack.manager.get_position(TICKER, "yes"))["size"] == 10
    assert await stack.manager.get_pending_orders() == []


@pytest.mark.asyncio
async def test_fak_rejection_releases_the_reservation_without_a_position(stack):
    stack.gateway.responses.append({"ok": False, "code": "fak_not_filled", "message": "no match"})
    client_order_id = await buy(stack)
    await until(lambda: client_order_id not in stack.executor.pending_client_order_ids)
    assert await stack.manager.get_pending_orders() == []
    assert await stack.manager.get_position(TICKER, "yes") is None
    assert stack.trading.stats["rejected_fak_not_filled"] == 1


@pytest.mark.asyncio
async def test_delayed_order_partially_fills_and_failed_trade_is_never_booked(stack):
    stack.gateway.responses.append(accepted("o3", status="delayed", making="0", taking="0", trade_ids=()))
    client_order_id = await buy(stack)
    await until(lambda: stack.gateway.posted)
    stack.trading.handle_user_event({"type": "trade", "payload": trade("t3", "o3", size="6")})
    stack.trading.handle_user_event({"type": "trade", "payload": trade("t4", "o3", size="2", status="FAILED")})
    await until(lambda: "t3" in stack.executor.processed_fill_ids)
    assert client_order_id in stack.executor.pending_client_order_ids  # still matching
    stack.trading.handle_user_event({"type": "order", "payload": {
        "id": "o3", "size_matched": "8", "status": "CANCELED", "order_event_type": "CANCELLATION"}})
    await until(lambda: client_order_id not in stack.executor.pending_client_order_ids)
    position = await stack.manager.get_position(TICKER, "yes")
    assert position["size"] == 6
    assert "t4" not in stack.executor.processed_fill_ids


@pytest.mark.asyncio
async def test_entries_respect_blocks_and_every_order_respects_the_minimum_size(stack):
    client_order_id = await buy(stack, size=3)  # below the 5-share minimum
    await until(lambda: client_order_id not in stack.executor.pending_client_order_ids)
    assert stack.gateway.posted == []
    stack.router.block_new_entries()
    assert (await stack.trading.create_order(TICKER, "yes", "buy", 10, yes_price=48))["not_submitted"]
    stack.router.kalshi.block_new_entries.assert_called_once()
    # The CLOB rejects any order below the minimum, so a 3-share sell is never sent.
    sent = len(stack.gateway.posted)
    result = await stack.trading.create_order(TICKER, "yes", "sell", 3, yes_price=48)
    assert result["not_submitted"] and result["error"].startswith("polymarket_below_min_order_size")
    assert len(stack.gateway.posted) == sent
    stack.gateway.responses.append({"ok": False, "code": "unknown", "message": "x"})
    result = await stack.trading.create_order(TICKER, "yes", "sell", 5, yes_price=48)
    assert result["rejected"] and stack.gateway.posted[-1]["size"] == Decimal("5")
