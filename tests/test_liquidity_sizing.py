"""Entry sizes shrink to the book's entry and exit liquidity."""

from unittest.mock import Mock

import pytest

import config
import main
from tests.test_main_orchestration import _bot

ASK, BID = 45, 40


def _book(bot, *, ask_depth=1000, bid_depth=1000, bid=BID):
    """YES 40/45: ask depth is the NO bids at 55c, bid depth the YES bids at 40c."""
    def depth(ticker, side, price):
        if (side, price) == ("no", 100 - ASK):
            return ask_depth
        if (side, price) == ("yes", bid):
            return bid_depth
        return 0
    bot.orderbook_manager.get_depth = Mock(side_effect=depth)
    bot.orderbook_manager.get_best_bid = Mock(return_value=bid)


@pytest.mark.parametrize("ask_depth,bid_depth,ratio,expected,limited_by", [
    (1000, 1000, 1.0, 86, None),          # deep book: Kelly size stands
    (60, 1000, 1.0, 60, "ask_depth"),      # only 60 offered at the ask
    (60.9, 1000, 1.0, 60, "ask_depth"),    # fractional contracts round down
    (1000, 30, 1.0, 30, "bid_depth"),      # exits could only sell 30
    (1000, 30, 2.0, 60, "bid_depth"),      # ratio allows twice the bid depth
    (40, 40, 1.0, 40, "ask_depth"),        # both bind equally: reported as the ask
    (1000, 0, 1.0, 0, "bid_depth"),        # nothing to exit into
])
def test_size_is_capped_by_entry_and_exit_depth(monkeypatch, ask_depth, bid_depth, ratio, expected, limited_by):
    monkeypatch.setattr(main.Config, "MAX_ENTRY_TO_BID_DEPTH_RATIO", ratio)
    bot = _bot()
    _book(bot, ask_depth=ask_depth, bid_depth=bid_depth)
    size, details = bot._cap_size_to_liquidity("HOME", "yes", ASK, 86)
    assert size == expected
    assert details == {"kelly_size": 86, "ask_depth": int(ask_depth), "bid_depth": bid_depth,
                       "size_limited_by": limited_by}


def test_missing_bid_means_no_exit_capacity():
    bot = _bot()
    _book(bot, bid=None)
    assert bot._cap_size_to_liquidity("HOME", "yes", ASK, 10)[0] == 0


def test_size_never_increases():
    bot = _bot()
    _book(bot, ask_depth=5000, bid_depth=5000)
    assert bot._cap_size_to_liquidity("HOME", "yes", ASK, 7)[0] == 7


async def _enter(bot, monkeypatch, kelly_size=86):
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
    monkeypatch.setattr(main.Config, "MAX_ENTRY_TO_BID_DEPTH_RATIO", 1.0)
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees",
                        lambda **_: (True, None))
    bot.position_manager.calculate_position_size.return_value = kelly_size
    bot._edge_at_size = Mock(return_value=.2)
    await bot._evaluate_side_entry(
        ticker="HOME", side="yes", label="YES", fair_prob=.7, ask=ASK, edge=.2, edge_raw=.2,
        exit_price=60, market={"ticker": "HOME", "volume_24h": 1}, orderbook={},
        market_metadata={"event_ticker": "EVT"}, calculation={}, odds_data={"id": "event", "sport_id": 6},
        team_code="H", outcome_count=2,
    )
    return [call.kwargs["payload"] for call in bot.event_recorder.capture.await_args_list]


@pytest.mark.asyncio
async def test_thin_ask_shrinks_the_trade_instead_of_rejecting_it(monkeypatch):
    bot = _bot()
    _book(bot, ask_depth=60)
    await _enter(bot, monkeypatch)
    assert bot.executor.execute_trade.await_args.kwargs["size"] == 60
    # The edge is re-checked at the smaller size, where fee rounding is worse.
    assert bot._edge_at_size.call_args.args[2] == 60
    validated = bot.orderbook_guard.validate.call_args.kwargs
    assert validated["size"] == 60


@pytest.mark.asyncio
async def test_entry_without_exit_liquidity_is_rejected(monkeypatch):
    bot = _bot()
    _book(bot, bid_depth=0)
    payloads = await _enter(bot, monkeypatch)
    bot.executor.execute_trade.assert_not_awaited()
    rejected = [p for p in payloads if p.get("reason") == "no_executable_liquidity"]
    assert len(rejected) == 1
    assert rejected[0]["kelly_size"] == 86 and rejected[0]["size_limited_by"] == "bid_depth"


@pytest.mark.parametrize("name,value,message", [
    ("MAX_ENTRY_TO_BID_DEPTH_RATIO", 0.0,
     "MAX_ENTRY_TO_BID_DEPTH_RATIO must be finite and positive, got 0.0"),
    ("MAX_ENTRY_TO_BID_DEPTH_RATIO", float("inf"),
     "MAX_ENTRY_TO_BID_DEPTH_RATIO must be finite and positive, got inf"),
])
def test_depth_ratio_is_validated(name, value, message):
    assert message in type("TestConfig", (config.Config,), {name: value}).validate()
    assert config.Config.MAX_ENTRY_TO_BID_DEPTH_RATIO == 1.0
