"""Entries carry the metadata the portfolio risk engine needs."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import main
from main import LatencyBot
from src.strategy.opportunity_scorer import Opportunity
from src.strategy.portfolio_risk import PortfolioRiskEngine
from tests.test_main_orchestration import _bot
from tests.test_portfolio_risk import limits
from tests.test_unsent_order_cleanup import _executor as _real_executor

METADATA = {"event_ticker": "KXNBA-26SEP28LALBOS", "series_ticker": "KXNBA"}
ODDS = {"id": "p1", "sport_id": 3, "starts": "2026-09-28T23:00:00Z"}


def _static(side="yes", **overrides):
    kwargs = dict(
        ticker="KXNBA-26SEP28LALBOS-LAL", side=side, market_metadata=METADATA,
        odds_data=ODDS, team_code="LAL", outcome_count=2,
    )
    kwargs.update(overrides)
    return LatencyBot._static_risk_context(**kwargs)


def test_yes_entry_context_identifies_event_league_and_outcome_group():
    assert _static() == {
        "event_id": "KXNBA-26SEP28LALBOS",
        "correlation_group": "KXNBA-26SEP28LALBOS",
        "sport": "3",
        "league": "KXNBA",
        "start_time": "2026-09-28T23:00:00Z",
        "outcome_group": "event:KXNBA-26SEP28LALBOS",
        "outcome": "LAL",
        "outcome_count": 2,
    }


def test_no_entries_are_correlated_but_not_part_of_the_exhaustive_group():
    context = _static(side="no")
    assert context["correlation_group"] == "KXNBA-26SEP28LALBOS"
    assert "outcome_group" not in context


def test_missing_metadata_falls_back_to_ticker_event_and_league():
    context = _static(market_metadata={}, odds_data=None, outcome_count=None, team_code=None)
    assert context == {
        "event_id": "KXNBA-26SEP28LALBOS",
        "correlation_group": "KXNBA-26SEP28LALBOS",
    }
    assert _static(odds_data={})["sport"] == "KXNBA"


def _book(bid=51, ask=53, depth=200):
    return SimpleNamespace(
        get_best_bid_ask=Mock(return_value=(bid, ask)),
        get_depth=Mock(return_value=depth),
    )


def test_entry_context_adds_spread_and_exit_side_depth_dollars():
    bot = _bot()
    bot.orderbook_manager = _book()
    context = bot._entry_risk_context({"event_id": "E"}, ticker="T", side="no")
    assert context == {"event_id": "E", "spread_cents": 2, "book_depth_dollars": pytest.approx(102.0)}
    bot.orderbook_manager.get_best_bid_ask.assert_called_once_with("T", "no")
    bot.orderbook_manager.get_depth.assert_called_once_with("T", "no", 51)


@pytest.mark.parametrize("bid,ask,depth,expected", [
    (None, 53, 200, {}),
    (53, 53, 200, {}),
    (True, 53, 200, {}),
    (51, 53, 0, {"spread_cents": 2}),
    (51, 53, None, {"spread_cents": 2}),
])
def test_unknown_liquidity_is_left_out(bid, ask, depth, expected):
    bot = _bot()
    bot.orderbook_manager = _book(bid, ask, depth)
    assert bot._entry_risk_context({}, ticker="T", side="yes") == expected


def test_book_errors_leave_context_unchanged():
    bot = _bot()
    bot.orderbook_manager = SimpleNamespace(get_best_bid_ask=Mock(side_effect=RuntimeError("book")))
    assert bot._entry_risk_context({"event_id": "E"}, ticker="T", side="yes") == {"event_id": "E"}


def test_complete_context_lets_engine_net_hedged_yes_outcomes_and_skip_depth_penalty():
    engine = PortfolioRiskEngine(limits())
    positions = [
        {"ticker": "KXNBA-26SEP28LALBOS-LAL", "side": "yes", "size": 10, "price": 50,
         "risk_context": {**_static(), "book_depth_dollars": 500, "spread_cents": 1}},
        {"ticker": "KXNBA-26SEP28LALBOS-BOS", "side": "yes", "size": 10, "price": 50,
         "risk_context": {**_static(ticker="KXNBA-26SEP28LALBOS-BOS", team_code="BOS"),
                          "book_depth_dollars": 500, "spread_cents": 1}},
    ]
    snapshot = engine.snapshot(positions, [])
    # Holding both teams guarantees $10 back on $10 of premium.
    assert snapshot["guaranteed_payout"] == 10
    assert snapshot["netted_loss"] == 0
    # Deep books: each $5 leg gets only the 1c spread penalty (x1.01), not
    # the x2 applied when depth is unknown.
    assert snapshot["liquidity_adjusted_loss"] == pytest.approx(10.1)


@pytest.mark.asyncio
async def test_direct_entry_passes_complete_context(monkeypatch):
    bot = _bot()
    bot.opportunity_scorer = None
    bot._capture_strategy_evaluation = AsyncMock()
    bot._validate_entry_orderbook = Mock(return_value=True)
    bot.mapping_pipeline.market_index.get_market_metadata = Mock(return_value={**METADATA, "volume_24h": 1})
    bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(51, 52))
    bot.orderbook_manager.get_depth = Mock(return_value=100)
    monkeypatch.setattr(
        "src.utils.liquidity_filter.check_market_liquidity_and_fees", Mock(return_value=(True, "ok")),
    )
    monkeypatch.setattr(main.Config, "MIN_EDGE_THRESHOLD", .05)

    await bot._evaluate_opportunity(
        "KXNBA-26SEP28LALBOS-LAL", .60, 52, 49, "Lakers", True, ODDS, "LAL",
        allow_no_side=False, kalshi_yes_bid=51, kalshi_no_bid=44, outcome_count=2,
    )

    context = bot.executor.execute_trade.await_args.kwargs["execution_context"]
    assert context == {**_static(), "spread_cents": 1, "book_depth_dollars": pytest.approx(51.0)}


@pytest.mark.asyncio
async def test_selective_entry_reads_book_liquidity_at_execution_time():
    bot = _bot()
    static = _static()
    opportunity = Opportunity(
        ticker="KXNBA-26SEP28LALBOS-LAL", side="yes", action="buy", price=52, size=2, edge=.1,
    )
    bot.opportunity_scorer = SimpleNamespace(add_opportunity=Mock())
    bot._queue_selective_opportunity(
        opportunity, pinnacle_price=.6, kalshi_price=.52, risk_context=static,
    )
    bot.opportunity_scorer = SimpleNamespace(
        pop_best_opportunities=Mock(return_value=[opportunity]),
        should_execute=Mock(return_value=True),
    )
    bot._revalidate_selective_opportunity = AsyncMock(return_value={
        "price": 52, "size": 2, "edge": .05, "sizing_edge": .05,
        "pinnacle_price": .6, "kalshi_price": .52,
    })
    bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(50, 52))
    bot.orderbook_manager.get_depth = Mock(return_value=40)

    await bot._flush_selective_opportunities()

    context = bot.executor.execute_trade.await_args.kwargs["execution_context"]
    assert context == {**static, "spread_cents": 2, "book_depth_dollars": pytest.approx(20.0)}


@pytest.mark.asyncio
async def test_handle_odds_update_passes_outcome_count():
    bot = _bot()
    bot._evaluate_opportunity = AsyncMock()
    bot._validate_entry_orderbook = Mock(return_value=True)
    bot.mapping_pipeline.process = AsyncMock(return_value={
        "team_assignments": {
            "H": {"pinnacle_role": "home", "ticker": "HOME", "fair_prob": .45},
            "A": {"pinnacle_role": "away", "ticker": "AWAY", "fair_prob": .30},
            "TIE": {"pinnacle_role": "draw", "ticker": "TIE", "fair_prob": .25},
        },
        "confidence": "high", "tier": 1,
    })

    async def call(func, *args):
        return await func(*args)

    bot.circuit_breaker = SimpleNamespace(call=call)
    await bot.handle_odds_update({"id": "e", "home": "H", "away": "A"})

    assert {c.kwargs["outcome_count"] for c in bot._evaluate_opportunity.await_args_list} == {3}


def test_fee_budget_reduces_size_instead_of_rejecting():
    engine = PortfolioRiskEngine(limits(max_fee_budget=1))
    engine.record_fill(0, 0.5, now=100)
    decision = engine.assess_entry(
        positions=[], pending_orders=[],
        proposal={
            "ticker": "KXNBA-26SEP28LALBOS-LAL", "side": "yes", "action": "buy",
            "size": 100, "price": 10,
            "risk_context": {"estimated_fee_per_contract": 0.01},
        },
        now=101,
    )
    # $0.50 of fee budget left at 1c per contract.
    assert decision.reason is None
    assert decision.approved_size == 50


def test_legacy_total_fee_estimate_is_spread_per_contract():
    engine = PortfolioRiskEngine(limits(max_fee_budget=1))
    engine.record_fill(0, 0.5, now=100)
    decision = engine.assess_entry(
        positions=[], pending_orders=[],
        proposal={
            "ticker": "KXNBA-26SEP28LALBOS-LAL", "side": "yes", "action": "buy",
            "size": 100, "price": 10,
            "risk_context": {"estimated_fee_dollars": 1.0},
        },
        now=101,
    )
    assert decision.approved_size == 50


def test_zero_fee_orders_still_blocked_once_budget_is_overspent():
    engine = PortfolioRiskEngine(limits(max_fee_budget=1))
    engine.record_fill(0, 1.5, now=100)
    decision = engine.assess_entry(
        positions=[], pending_orders=[],
        proposal={"ticker": "T-E-X", "side": "yes", "action": "buy", "size": 5, "price": 10},
        now=101,
    )
    assert decision.reason == "fee_budget"


@pytest.mark.asyncio
async def test_executor_records_fee_for_the_approved_size():
    executor = await _real_executor()
    executor.position_manager.max_position_size = 3

    assert await executor.execute_trade(
        ticker="KXNBA-26SEP28LALBOS-LAL", side="yes", action="buy", price=50, size=100,
        edge=.1, sizing_edge=.1, pinnacle_price=.6, kalshi_price=.5, client_order_id="c1",
    ) == "c1"

    context = executor.trade_metadata["c1"]["execution_context"]
    assert executor.trade_metadata["c1"]["quantity"] == 3
    assert context["estimated_fee_dollars"] == executor._calculate_estimated_fill_fee(50, 3, False)
    assert context["estimated_fee_per_contract"] == pytest.approx(
        executor._calculate_estimated_fill_fee(50, 100, False) / 100
    )
    await executor.ledger.close()
