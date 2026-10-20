"""Entry edge must reflect selling at the bid within the hold window."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import main
from main import LatencyBot
from tests.test_main_orchestration import _bot


@pytest.mark.parametrize("fair,ask,bid,expected", [
    (.60, 52, 51, .07),   # 1c spread: 8c to settlement, 7c realizable
    (.60, 52, 47, .03),   # 5c spread eats most of the settlement edge
    (.55, 52, 45, -.04),  # Wider spread than settlement edge: a losing scalp
])
def test_exit_adjusted_edge_subtracts_the_spread_paid_to_exit(fair, ask, bid, expected):
    assert LatencyBot._exit_adjusted_edge(fair, ask, bid) == pytest.approx(expected)


@pytest.mark.parametrize("ask,bid", [
    (52, None), (None, 51), (52, 52), (52, 60), (52, 0), (100, 99), (52, True),
])
def test_exit_adjusted_edge_requires_a_valid_uncrossed_exit_bid(ask, bid):
    assert LatencyBot._exit_adjusted_edge(.6, ask, bid) is None


def _evaluating_bot(monkeypatch):
    bot = _bot()
    bot.opportunity_scorer = None
    bot._capture_strategy_evaluation = AsyncMock()
    bot._validate_entry_orderbook = Mock(return_value=True)
    liquidity = Mock(return_value=(True, "ok"))
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees", liquidity)
    monkeypatch.setattr(main.Config, "MIN_EDGE_THRESHOLD", .05)
    return bot, liquidity


@pytest.mark.asyncio
async def test_settlement_edge_alone_does_not_trigger_entry(monkeypatch):
    bot, liquidity = _evaluating_bot(monkeypatch)
    # Fair 60%, ask 52c: an 8c edge to settlement clears the 5c threshold,
    # but a 5c spread leaves only 3c when the position is sold at the bid.
    await bot._evaluate_opportunity(
        "HOME", .60, 52, 49, "Home",
        kalshi_yes_bid=47, kalshi_no_bid=44,
    )

    bot.executor.execute_trade.assert_not_awaited()
    bot.position_manager.calculate_position_size.assert_not_awaited()
    liquidity.assert_not_called()
    calculation = bot._capture_strategy_evaluation.await_args_list[0].args[0]
    assert calculation["yes_settlement_edge"] == pytest.approx(.08)
    assert calculation["yes_raw_edge"] == pytest.approx(.03)
    assert bot._capture_strategy_evaluation.await_args_list[0].kwargs["reason"] == "edge_below_threshold"


@pytest.mark.asyncio
async def test_sizing_profit_and_execution_use_exit_adjusted_edge(monkeypatch):
    bot, liquidity = _evaluating_bot(monkeypatch)
    await bot._evaluate_opportunity(
        "HOME", .60, 52, 49, "Home",
        kalshi_yes_bid=51, kalshi_no_bid=44,
    )

    bot.executor.execute_trade.assert_awaited_once()
    trade = bot.executor.execute_trade.await_args.kwargs
    assert trade["side"] == "yes"
    assert trade["sizing_edge"] == pytest.approx(.07)
    assert trade["edge"] == pytest.approx(.07)
    assert bot.position_manager.calculate_position_size.await_args.kwargs["edge"] == pytest.approx(.07)
    assert liquidity.call_args.kwargs["edge"] == pytest.approx(.07)
    # The first profit check is the strategy's own; the execution-value
    # estimate then prices its modelled exit bid separately.
    profit_edge = bot.fee_calculator.calculate_profit_after_fees.call_args_list[0].kwargs["edge"]
    assert profit_edge == pytest.approx(.07)


@pytest.mark.asyncio
async def test_missing_exit_bid_rejects_without_error(monkeypatch):
    bot, _liquidity = _evaluating_bot(monkeypatch)
    bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(None, 52))
    await bot._evaluate_opportunity("HOME", .90, 52, 20, "Home")

    bot.executor.execute_trade.assert_not_awaited()
    calculation = bot._capture_strategy_evaluation.await_args_list[0].args[0]
    assert calculation["yes_raw_edge"] is None
    assert calculation["yes_fee_adjusted_edge"] is None
    assert calculation["yes_fee_per_contract"] is None
    assert bot.orderbook_manager.get_best_bid_ask.call_count == 2


@pytest.mark.asyncio
async def test_handle_odds_update_passes_live_bids_to_evaluation():
    bot = _bot()
    bot._evaluate_opportunity = AsyncMock()
    bot._validate_entry_orderbook = Mock(return_value=True)
    bot.mapping_pipeline.process = AsyncMock(return_value={
        "team_assignments": {
            "H": {"pinnacle_role": "home", "ticker": "HOME", "fair_prob": .6},
            "A": {"pinnacle_role": "away", "ticker": "AWAY", "fair_prob": .4},
        },
    })
    async def call(func, *args):
        return await func(*args)

    bot.circuit_breaker = SimpleNamespace(call=call)
    books = {("HOME", "yes"): (51, 52), ("HOME", "no"): (47, 49),
             ("AWAY", "yes"): (46, 48), ("AWAY", "no"): (50, 53)}
    bot.orderbook_manager.get_best_bid_ask = Mock(side_effect=lambda t, s: books[(t, s)])
    bot.orderbook_manager.get_best_bid = Mock(side_effect=lambda t, s: books[(t, s)][0])
    # Venue routing's execution-value gate is covered by its own tests; here
    # every outcome passes it so the bids handed to evaluation can be checked.
    bot._execution_value = Mock(return_value={"net_per_share": 1.0, "expected_net_dollars": 1.0})

    await bot.handle_odds_update({"id": "e", "home": "H", "away": "A"})

    calls = {call.kwargs["ticker"]: call.kwargs for call in bot._evaluate_opportunity.await_args_list}
    assert (calls["HOME"]["kalshi_yes_bid"], calls["HOME"]["kalshi_no_bid"]) == (51, 47)
    assert (calls["AWAY"]["kalshi_yes_bid"], calls["AWAY"]["kalshi_no_bid"]) == (46, 50)


@pytest.mark.asyncio
@pytest.mark.parametrize("bid,passes", [(79, True), (70, False), (None, False)])
async def test_selective_revalidation_uses_exit_adjusted_edge(monkeypatch, bid, passes):
    bot, _liquidity = _evaluating_bot(monkeypatch)
    opportunity = SimpleNamespace(ticker="HOME", side="yes", execution={}, price=80, size=10)
    bot._resolve_fresh_pinnacle_price = AsyncMock(return_value=.87)
    bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(bid, 80))

    result = await bot._revalidate_selective_opportunity(opportunity)

    # Settlement edge is 7c in every case; only the exit-adjusted edge differs.
    assert (result is not None) is passes
    if passes:
        assert result["sizing_edge"] == pytest.approx(.06)
