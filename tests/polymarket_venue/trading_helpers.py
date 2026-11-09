"""Shared builders for test_trading.py (polymarket trading: orders, exits, rejections and recovery); other test modules use them too."""
import asyncio
import json
import pytest_asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from src.polymarket_venue.catalog import parse_games
from src.polymarket_venue.market_index import PolymarketMarketIndex
from src.polymarket_venue.trading import PolymarketTradingClient
from src.storage.ledger import TransactionalLedger
from src.strategy.executor import TradeExecutor
from src.strategy.position_manager import PositionManager
from src.venues.router import VenueRoutingClient


PM = "PM-t-mav"


async def _drain(trading):
    while trading._tasks:
        await asyncio.gather(*list(trading._tasks))


async def _buy(trading, gateway, response, client_order_id="c1"):
    gateway.responses.append(response)
    return await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id=client_order_id)


def client(**kwargs):
    index = PolymarketMarketIndex()
    game = parse_games([market()])[0]
    index.register(game, game.outcomes[0], event_ticker="PIN-1")
    now = [1_000_000.0]
    gateway = FakeGateway()
    trading = PolymarketTradingClient(gateway, index, clock=lambda: now[0], **kwargs)
    fills, updates, errors = [], [], []
    trading.on_fill(fills.append)
    trading.on_order_update(updates.append)
    trading.on_api_error(errors.append)
    return trading, gateway, now, fills, updates, errors


def _client(**kwargs):
    index = PolymarketMarketIndex()
    game = parse_games([market()])[0]
    index.register(game, game.outcomes[0], event_ticker="PIN-1")
    now = [1_000_000.0]
    gateway = FakeGateway()
    trading = PolymarketTradingClient(gateway, index, clock=lambda: now[0], **kwargs)
    fills, updates, errors = [], [], []
    trading.on_fill(fills.append)
    trading.on_order_update(updates.append)
    trading.on_api_error(errors.append)
    return trading, gateway, now, fills, updates, errors


def _stamped(row, epoch):
    return {**row, "matched_at": datetime.fromtimestamp(epoch, timezone.utc)}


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
