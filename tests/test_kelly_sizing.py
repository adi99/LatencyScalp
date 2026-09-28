"""Kelly sizing uses a fixed bankroll and the fee-adjusted edge."""

from unittest.mock import AsyncMock, Mock

import pytest

import main
from src.strategy.position_manager import PositionManager
from tests.test_main_orchestration import _bot

# Fair 59%, ask 52c: Kelly = 0.07 / 0.48 * 0.25 = 3.65% of bankroll.
EDGE, PRICE = .07, 52


def _manager(**kwargs):
    return PositionManager(10_000, 1000, 300, **kwargs)


@pytest.mark.asyncio
async def test_size_is_a_fraction_of_bankroll_not_remaining_capacity():
    pm = _manager()
    # $1000 bankroll * 3.65% = $36.46 -> 70 contracts at 52c. Sizing against
    # the $300 correlated cap instead would give 21.
    assert await pm.calculate_position_size("KXNBA-26SEP28-LALBOS-LAL", EDGE, PRICE) == 70


@pytest.mark.asyncio
async def test_unrelated_exposure_does_not_shrink_new_trades():
    pm = _manager()
    await pm.add_position("KXNFL-26SEP28-KCBUF-KC", "yes", 900, 50, .1)  # $450 elsewhere

    assert await pm.calculate_position_size("KXNBA-26SEP28-LALBOS-LAL", EDGE, PRICE) == 70


@pytest.mark.asyncio
async def test_remaining_capacity_still_caps_size():
    pm = _manager()
    await pm.add_position("KXNBA-26SEP28-LALBOS-BOS", "yes", 580, 50, .1)  # $290 same game

    # Only $10 of correlated capacity remains: 19 contracts at 52c.
    assert await pm.calculate_position_size("KXNBA-26SEP28-LALBOS-LAL", EDGE, PRICE) == 19


@pytest.mark.asyncio
async def test_explicit_bankroll_overrides_total_exposure():
    pm = _manager(kelly_bankroll=500)
    assert await pm.calculate_position_size("KXNBA-26SEP28-LALBOS-LAL", EDGE, PRICE) == 35


@pytest.mark.asyncio
async def test_reservations_size_against_bankroll_too():
    pm = _manager()
    approved = await pm.reserve_pending_order(
        client_order_id="c1", ticker="KXNBA-26SEP28-LALBOS-LAL", side="yes",
        action="buy", size=1000, price=PRICE, edge=EDGE,
    )
    assert approved == 70


def _fee_bot(monkeypatch, fee=.02):
    bot = _bot()
    bot.opportunity_scorer = None
    bot._capture_strategy_evaluation = AsyncMock()
    bot._validate_entry_orderbook = Mock(return_value=True)
    bot.fee_calculator.adjust_edge_for_fees = Mock(side_effect=lambda edge, **_: edge - fee)
    monkeypatch.setattr(
        "src.utils.liquidity_filter.check_market_liquidity_and_fees",
        Mock(return_value=(True, "ok")),
    )
    monkeypatch.setattr(main.Config, "MIN_EDGE_THRESHOLD", .03)
    return bot


@pytest.mark.asyncio
async def test_entry_sizes_on_fee_adjusted_edge(monkeypatch):
    bot = _fee_bot(monkeypatch)
    await bot._evaluate_opportunity(
        "HOME", .60, 52, 49, "Home", True,
        allow_no_side=False, kalshi_yes_bid=51, kalshi_no_bid=44,
    )

    # Exit-adjusted edge 7c, minus 2c round-trip fees.
    sized_edge = bot.position_manager.calculate_position_size.await_args.kwargs["edge"]
    assert sized_edge == pytest.approx(.05)
    assert bot.executor.execute_trade.await_args.kwargs["sizing_edge"] == pytest.approx(.05)


@pytest.mark.asyncio
async def test_selective_revalidation_sizes_on_fee_adjusted_edge(monkeypatch):
    bot = _fee_bot(monkeypatch)
    opportunity = Mock(ticker="HOME", side="yes", execution={})
    bot._resolve_fresh_pinnacle_price = AsyncMock(return_value=.60)
    bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(51, 52))

    result = await bot._revalidate_selective_opportunity(opportunity)

    assert result["sizing_edge"] == pytest.approx(.05)
    sized_edge = bot.position_manager.calculate_position_size.await_args.kwargs["edge"]
    assert sized_edge == pytest.approx(.05)
