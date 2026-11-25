"""The engine reports evaluated markets, priced with its own fee model, in /status."""
import time
from types import SimpleNamespace

import pytest

import main
from tests.factories import make_bot


def books(bid, ask, *, ready=True, age=0.5):
    return SimpleNamespace(get_best_bid_ask=lambda ticker, side: (bid, ask),
                           is_ready=lambda ticker: ready, get_age_seconds=lambda ticker: age)


def bot_with_book(bid, ask, **kwargs):
    bot = make_bot()
    bot.orderbook_manager = books(bid, ask, **kwargs)
    bot.mapping_pipeline.market_index = SimpleNamespace(get_market_metadata=lambda ticker: {"title": "Home vs Away"})
    bot.fee_calculator.fee_lookup = lambda ticker: None  # the configured 0.07 taker rate
    return bot


async def evaluate(bot, fair=0.65, age=1.0, decision="candidate", reason=None):
    await bot._capture_strategy_evaluation({
        "ticker": "KXNBAGAME-HOME", "team_name": "Home", "fair_probability_yes": fair,
        "pinnacle_reference_age_seconds": age,
    }, decision, reason)


@pytest.mark.asyncio
async def test_an_evaluated_market_is_reported_with_its_fee_adjusted_edge(monkeypatch):
    monkeypatch.setattr(main.Config, "MIN_EDGE_THRESHOLD", 0.05)
    monkeypatch.setattr(main.Config, "MAX_BID_ASK_SPREAD", 0.03)
    bot = bot_with_book(51, 52)
    token = main._EVALUATION_SPORT.set("basketball")
    try:
        await evaluate(bot)
    finally:
        main._EVALUATION_SPORT.reset(token)

    report = bot._live_edges_status()
    (row,) = report["markets"]
    # The strategy guide's worked example B: 65% fair, 51/52 book, 8.63c net per contract.
    assert row["net_edge_cents"] == pytest.approx(8.63, abs=0.01)
    assert (row["status"], row["sport"], row["title"], row["gap_cents"]) == ("entry", "basketball", "Home vs Away", 13)
    assert (report["min_edge_cents"], report["max_spread_cents"]) == (5, 3)


@pytest.mark.asyncio
async def test_the_edge_follows_the_current_book_between_alerts():
    bot = bot_with_book(51, 52)
    await evaluate(bot)
    bot.orderbook_manager = books(63, 64)  # Kalshi caught up; no new Pinnacle alert
    (row,) = bot._live_edges_status()["markets"]
    assert row["net_edge_cents"] < 0 and row["status"] == "far"


@pytest.mark.asyncio
async def test_an_unready_book_reports_no_book_age():
    bot = bot_with_book(51, 52, ready=False)
    await evaluate(bot)
    (row,) = bot._live_edges_status()["markets"]
    assert row["book_age_seconds"] is None


@pytest.mark.asyncio
async def test_evaluations_reach_the_board_without_an_event_recorder():
    bot = bot_with_book(51, 52)
    bot.event_recorder = None
    await evaluate(bot, decision="rejected", reason="edge_below_threshold")
    (row,) = bot._live_edges_status()["markets"]
    assert (row["last_decision"], row["last_reason"]) == ("rejected", "edge_below_threshold")


def test_a_pricing_failure_reports_an_empty_board():
    bot = bot_with_book(51, 52)
    bot.live_edges.observe({"ticker": "X", "fair_probability_yes": 0.6}, "candidate", None)

    def broken(**_kwargs):
        raise RuntimeError("boom")

    bot.live_edges.snapshot = broken
    assert bot._live_edges_status()["markets"] == []

