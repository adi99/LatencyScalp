"""Routing must respect feasible capital and distinguish rejection from admission."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from main import LatencyBot
from src.strategy.position_manager import PositionManager
from tests.test_main_orchestration import _bot


EVENT = {"id": "event", "alert_id": "alert"}
KALSHI = dict(ticker="KX", fair_prob=.8, kalshi_yes_ask=50)
POLY = dict(ticker="PM-asset", fair_prob=.8, kalshi_yes_ask=50)


def routing_bot():
    bot = _bot()
    bot._routing_candidate_value = AsyncMock(side_effect=lambda candidate, odds: {
        "ticker": candidate["ticker"],
        "execution_value": {"expected_net_dollars": 2 if candidate["ticker"] == "KX" else 1},
    })
    bot._capture_strategy_evaluation = AsyncMock()
    return bot


@pytest.mark.asyncio
async def test_rejected_alert_retries_only_selected_venue_then_stops_after_admission():
    bot = routing_bot()
    bot._evaluate_opportunity = AsyncMock(side_effect=[None, True])
    await bot._select_directional_venue(EVENT, "home", [KALSHI, POLY])
    # Late resolution of another venue cannot move the retry there.
    await bot._select_directional_venue(EVENT, "home", [POLY])
    assert bot._evaluate_opportunity.await_count == 1
    await bot._select_directional_venue(EVENT, "home", [KALSHI, POLY])
    await bot._select_directional_venue(EVENT, "home", [KALSHI, POLY])
    assert [call.kwargs["ticker"] for call in bot._evaluate_opportunity.await_args_list] == ["KX", "KX"]


@pytest.mark.asyncio
async def test_concurrent_retries_cannot_both_enter():
    bot = routing_bot()
    started, release = asyncio.Event(), asyncio.Event()

    async def evaluate(**kwargs):
        started.set()
        await release.wait()
        return True

    bot._evaluate_opportunity = AsyncMock(side_effect=evaluate)
    first = asyncio.create_task(bot._select_directional_venue(EVENT, "home", [KALSHI]))
    await started.wait()
    await bot._select_directional_venue(EVENT, "home", [KALSHI])
    release.set()
    await first
    assert bot._evaluate_opportunity.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [RuntimeError("unknown admission"), asyncio.CancelledError()])
async def test_uncertain_admission_never_retries(error):
    bot = routing_bot()
    bot._evaluate_opportunity = AsyncMock(side_effect=error)
    with pytest.raises(type(error)):
        await bot._select_directional_venue(EVENT, "home", [KALSHI])
    await bot._select_directional_venue(EVENT, "home", [KALSHI, POLY])
    assert bot._evaluate_opportunity.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("ineligible", ["cash", "shard_cash", "edge", "fee", "minimum", "liquidity"])
async def test_known_ineligible_venue_does_not_win_routing(monkeypatch, ineligible):
    bot = routing_bot()
    bot._routing_candidate_value = LatencyBot._routing_candidate_value.__get__(bot)
    bot.position_manager = PositionManager(bankroll=1000, max_total_exposure=1, max_correlated_exposure=1)
    bot.position_manager.set_bankroll(1000)
    bot.position_manager.set_venue_cash({"kalshi": 0 if ineligible == "cash" else 100,
                                       "polymarket": 100})
    bot.position_manager.set_shard_cash({0: 0 if ineligible == "cash" else 100, 1: 0})
    bot.executor.kalshi_client = SimpleNamespace(resolve_exchange_index=AsyncMock(return_value=0))
    if ineligible == "shard_cash":
        bot.executor.kalshi_client = SimpleNamespace(resolve_exchange_index=AsyncMock(return_value=1))
    metadata = {
        "KX": {"volume_24h": 100000},
        "PM-asset": {"volume_24h": 100000, "min_order_size": 1},
    }
    bad = "PM-asset" if ineligible == "minimum" else "KX"
    if ineligible == "fee":
        metadata["KX"]["fee"] = SimpleNamespace(priceable=False)
    if ineligible == "minimum":
        metadata[bad]["min_order_size"] = 10000
    bot.mapping_pipeline.market_index.get_market_metadata = lambda ticker: metadata[ticker]
    bot._fee_adjusted_exit_edge = Mock(side_effect=lambda fair, ask, bid, side, **kw:
        (.01, 51, .01) if ineligible == "edge" and kw["ticker"] == bad else (.2, 70, .2))
    bot._edge_at_size = Mock(return_value=.2)
    bot._validate_entry_orderbook = Mock(return_value=True)
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees",
        lambda **kw: (not (ineligible == "liquidity" and kw["market"]["ticker"] == bad), "test"))
    bot._execution_value = Mock(side_effect=lambda ticker, fair, ask, bid, size, odds:
        {"net_per_share": .1, "expected_net_dollars": size * (.3 if ticker == bad else .1)})
    bot._evaluate_opportunity = AsyncMock(return_value=True)
    await bot._select_directional_venue(EVENT, "home", [KALSHI, POLY])
    assert bot._evaluate_opportunity.await_args.kwargs["ticker"] != bad


@pytest.mark.asyncio
async def test_routing_ranks_actual_feasible_quantity(monkeypatch):
    bot = routing_bot()
    bot._routing_candidate_value = LatencyBot._routing_candidate_value.__get__(bot)
    bot.mapping_pipeline.market_index.get_market_metadata = lambda ticker: {"min_order_size": 1}
    bot.position_manager.calculate_position_size = AsyncMock(
        side_effect=lambda **kw: 2 if kw["ticker"] == "KX" else 20)
    bot._fee_adjusted_exit_edge = Mock(return_value=(.2, 70, .2))
    bot._edge_at_size = Mock(return_value=.2)
    bot._validate_entry_orderbook = Mock(return_value=True)
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees",
                        lambda **kw: (True, "ok"))
    bot._execution_value = lambda ticker, fair, ask, bid, size, odds: {
        "net_per_share": .1, "expected_net_dollars": size * (.2 if ticker == "KX" else .1)}
    bot._evaluate_opportunity = AsyncMock(return_value=True)
    await bot._select_directional_venue(EVENT, "home", [KALSHI, POLY])
    assert bot._evaluate_opportunity.await_args.kwargs["ticker"] == "PM-asset"


@pytest.mark.asyncio
async def test_betfair_rejection_can_retry_through_real_entry_evaluation(monkeypatch):
    from tests.test_exit_adjusted_edge import _evaluating_bot
    bot, _ = _evaluating_bot(monkeypatch)
    bot._betfair_enforced = lambda sport: True
    bot._betfair_odds_check = AsyncMock(side_effect=[
        SimpleNamespace(verified=False, reason="suspension_unpaired", as_dict=lambda: {}),
        SimpleNamespace(verified=True, incident_supported=True, as_dict=lambda: {}),
    ])
    candidate = {**KALSHI, "kalshi_no_ask": 51, "team_name": "Home"}
    await bot._select_directional_venue(EVENT, "home", [candidate])
    bot.executor.execute_trade.assert_not_awaited()
    await bot._select_directional_venue(EVENT, "home", [candidate])
    await bot._select_directional_venue(EVENT, "home", [candidate])
    bot.executor.execute_trade.assert_awaited_once()


@pytest.mark.asyncio
async def test_definite_executor_rejection_reopens_same_venue(monkeypatch):
    from tests.test_exit_adjusted_edge import _evaluating_bot
    bot, _ = _evaluating_bot(monkeypatch)
    bot.executor.execute_trade.side_effect = [None, "accepted-order"]
    candidate = {**KALSHI, "kalshi_no_ask": 51, "team_name": "Home"}
    for _ in range(3):
        await bot._select_directional_venue(EVENT, "home", [candidate])
    assert bot.executor.execute_trade.await_count == 2


@pytest.mark.asyncio
async def test_size_preview_observes_portfolio_caps_without_reserving():
    from src.strategy.portfolio_risk import PortfolioRiskEngine
    from tests.test_portfolio_risk import limits
    manager = PositionManager(bankroll=1000, max_total_exposure=1, max_correlated_exposure=1,
                              portfolio_risk=PortfolioRiskEngine(limits(max_event_exposure=0)))
    assert await manager.calculate_position_size("KX", .2, 50) > 0
    assert await manager.calculate_position_size("KX", .2, 50, risk_context={"event_id": "game"}) == 0
    assert await manager.get_pending_orders() == []
