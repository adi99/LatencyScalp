import importlib.machinery
import importlib.util
import sys
import types
from types import SimpleNamespace

import pytest

if importlib.util.find_spec("kalshi_python_async") is None:
    kalshi_sdk = types.ModuleType("kalshi_python_async")
    kalshi_sdk.__spec__ = importlib.machinery.ModuleSpec("kalshi_python_async", None)

    class _Configuration:
        pass

    class _KalshiClient:
        pass

    kalshi_sdk.Configuration = _Configuration
    kalshi_sdk.KalshiClient = _KalshiClient

    kalshi_models = types.ModuleType("kalshi_python_async.models")
    kalshi_models.__spec__ = importlib.machinery.ModuleSpec("kalshi_python_async.models", None)
    sys.modules["kalshi_python_async"] = kalshi_sdk
    sys.modules["kalshi_python_async.models"] = kalshi_models

from main import LatencyBot


class _MarketIndex:
    def get_market_metadata(self, ticker):
        return {"volume_24h": 100000}


class _OrderbookManager:
    def get_orderbook_snapshot(self, ticker):
        return {
            "yes": [
                {"price": 89, "type": "bid", "size": 100},
                {"price": 90, "type": "ask", "size": 100},
            ],
            "no": [
                {"price": 49, "type": "bid", "size": 100},
                {"price": 50, "type": "ask", "size": 100},
            ],
        }


class _FeeCalculator:
    def adjust_edge_for_fees(self, edge, price, size, side, exit_price=None, ticker=None):
        return edge


class _Executor:
    def __init__(self):
        self.orders = []

    async def execute_trade(self, **kwargs):
        self.orders.append(kwargs)
        return "order-1"


@pytest.mark.asyncio
async def test_two_outcome_events_skip_mirrored_no_opportunities():
    bot = object.__new__(LatencyBot)
    bot.mapping_pipeline = SimpleNamespace(market_index=_MarketIndex())
    bot.orderbook_manager = _OrderbookManager()
    bot.fee_calculator = _FeeCalculator()
    bot.opportunity_scorer = None
    bot.executor = _Executor()

    await bot._evaluate_opportunity(
        ticker="KXTEST-GAME-HOME",
        fair_prob=0.20,
        kalshi_yes_ask=90,
        kalshi_no_ask=50,
        team_name="Home",
        is_home=True,
        allow_no_side=False,
        kalshi_yes_bid=89,
        kalshi_no_bid=49,
    )

    assert bot.executor.orders == []


def test_two_outcome_assignment_detects_home_away_only():
    assert LatencyBot._is_two_outcome_assignment({
        "HOME": {"pinnacle_role": "home"},
        "AWAY": {"pinnacle_role": "away"},
    })

    assert not LatencyBot._is_two_outcome_assignment({
        "HOME": {"pinnacle_role": "home"},
        "AWAY": {"pinnacle_role": "away"},
        "TIE": {"pinnacle_role": "draw"},
    })
