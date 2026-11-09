"""Limit-aware opportunity ranking and the no-vig (nvp) move filter."""

from unittest.mock import Mock

import pytest

import main
from src.pinnacle.nvp import NvpMoveTracker, nvp_probability
from src.strategy.latency_tracker import alert_context
from src.strategy.opportunity_scorer import Opportunity, OpportunityScorer
from tests.main.orchestration_helpers import _bot


def _alert(nvp, alert_id, *, event="E1", outcome="Home", limit=5000):
    return {"id": event, "sport_id": 6, "alert_id": alert_id,
            "pinnodds_drop": {"outcome": outcome, "nvp": nvp, "limit": limit}}


# --- no-vig move tracking -------------------------------------------------

@pytest.mark.parametrize("drop,expected", [
    ({"nvp": 2.0}, 0.5),
    ({"nvp": "4"}, 0.25),
    ({"nvp": 1.0}, None),
    ({"nvp": 0.5}, None),
    ({"nvp": True}, None),
    ({"nvp": None}, None),
    ({"nvp": "x"}, None),
    ({"nvp": [2]}, None),
    ({"nvp": float("inf")}, None),
    ({}, None),
    ("not-a-drop", None),
])
def test_nvp_probability_accepts_only_valid_decimal_odds(drop, expected):
    assert nvp_probability(drop) == expected


def test_first_alert_has_no_baseline_and_later_alerts_report_signed_moves():
    tracker = NvpMoveTracker()
    assert tracker.observe(_alert(2.0, "a1")) is None          # 50%: nothing to compare
    assert tracker.observe(_alert(1.6, "a2")) == pytest.approx(0.125)   # 50% -> 62.5%
    assert tracker.observe(_alert(1.6, "a3")) == pytest.approx(0.0)     # margin-only drop
    assert tracker.observe(_alert(2.0, "a4")) == pytest.approx(-0.125)  # fair price fell


def test_selections_are_tracked_per_event_and_outcome():
    tracker = NvpMoveTracker()
    tracker.observe(_alert(2.0, "a1", outcome="Home"))
    assert tracker.observe(_alert(2.5, "a2", outcome="away")) is None
    assert tracker.observe(_alert(2.0, "a3", event="E2")) is None
    assert tracker.observe(_alert(1.6, "a4", outcome=" HOME ")) == pytest.approx(0.125)


def test_reprocessing_the_same_alert_reports_its_original_move():
    tracker = NvpMoveTracker()
    tracker.observe(_alert(2.0, "a1"))
    assert tracker.observe(_alert(1.6, "a2")) == pytest.approx(0.125)
    assert tracker.observe(_alert(1.6, "a2")) == pytest.approx(0.125)  # e.g. a retried cached alert
    first = NvpMoveTracker()
    first.observe(_alert(2.0, "a1"))
    assert first.observe(_alert(2.0, "a1")) is None


def test_alerts_without_usable_identity_or_nvp_are_ignored():
    tracker = NvpMoveTracker()
    assert tracker.observe(None) is None
    assert tracker.observe({"id": "E1"}) is None
    assert tracker.observe(_alert(None, "a1")) is None
    assert tracker.observe(_alert(2.0, "a1", event="")) is None
    assert tracker.observe(_alert(2.0, "a1", outcome="")) is None
    assert tracker.observe({"event_id": "E1", "pinnodds_drop": {"outcome": "home", "nvp": 2,
                                                                "alert_id": "d1"}}) is None
    assert tracker.observe({"event_id": "E1", "pinnodds_drop": {"outcome": "home", "nvp": 1.6,
                                                                "alert_id": "d2"}}) == pytest.approx(0.125)


def test_history_without_alert_ids_still_compares_consecutive_alerts():
    tracker = NvpMoveTracker()
    tracker.observe(_alert(2.0, None))
    assert tracker.observe(_alert(1.6, None)) == pytest.approx(0.125)


def test_history_is_bounded_oldest_selection_first():
    tracker = NvpMoveTracker(max_selections=2)
    tracker.observe(_alert(2.0, "a1", event="E1"))
    tracker.observe(_alert(2.0, "a2", event="E2"))
    tracker.observe(_alert(2.0, "a3", event="E3"))
    assert tracker.observe(_alert(1.6, "a4", event="E1")) is None   # evicted
    assert tracker.observe(_alert(1.6, "a5", event="E3")) == pytest.approx(0.125)


def test_bot_attaches_the_move_before_evaluation_and_latency_context():
    bot = _bot()
    bot.nvp_tracker = None
    assert bot._observe_nvp_move(_alert(2.0, "a1")) == _alert(2.0, "a1")  # no tracker configured
    bot.nvp_tracker = NvpMoveTracker()
    assert bot._observe_nvp_move(_alert(2.0, "a1"))["_pinnacle_nvp_move"] is None
    observed = bot._observe_nvp_move(_alert(1.6, "a2"))
    assert observed["_pinnacle_nvp_move"] == pytest.approx(0.125)
    assert alert_context(observed)["pinnacle_nvp_move"] == pytest.approx(0.125)
    assert alert_context({"id": "E1"})["pinnacle_nvp_move"] is None


@pytest.mark.asyncio
async def test_handle_odds_update_records_history_even_when_unmapped():
    bot = _bot()
    bot.nvp_tracker = NvpMoveTracker()
    bot.circuit_breaker.call.return_value = None
    bot.mapping_pipeline.is_match_pending.return_value = True
    await bot.handle_odds_update(_alert(2.0, "a1"))
    assert bot.nvp_tracker.observe(_alert(1.6, "a2")) == pytest.approx(0.125)


async def _evaluate(odds, monkeypatch, *, min_move):
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_LIMIT", 0.0)
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_LIMIT_BY_SPORT", "")
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_NVP_MOVE", min_move)
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees",
                        lambda **_: (True, None))
    bot = _bot()
    bot._ticker_pinnacle_role = {"HOME": "home"}
    bot.orderbook_manager.get_best_bid = Mock(return_value=40)
    await bot._evaluate_side_entry(
        ticker="HOME", side="yes", label="YES (Home)", fair_prob=.7, ask=45,
        edge=.2, edge_raw=.2, exit_price=60, market={"ticker": "HOME", "volume_24h": 1},
        orderbook={}, market_metadata={"event_ticker": "EVT"}, calculation={},
        odds_data=odds, team_code="HOM", outcome_count=2,
    )
    reasons = [call.kwargs["payload"].get("reason") for call in bot.event_recorder.capture.await_args_list]
    return bot, reasons


@pytest.mark.asyncio
@pytest.mark.parametrize("move", [0.0, 0.0049, -0.03])
async def test_known_small_or_reversed_nvp_moves_are_skipped(move, monkeypatch):
    bot, reasons = await _evaluate({**_alert(1.6, "a2"), "_pinnacle_nvp_move": move},
                                   monkeypatch, min_move=0.005)
    bot.executor.execute_trade.assert_not_awaited()
    assert "pinnacle_nvp_unmoved" in reasons


@pytest.mark.asyncio
@pytest.mark.parametrize("odds,min_move", [
    ({**_alert(1.6, "a2"), "_pinnacle_nvp_move": 0.005}, 0.005),   # at the minimum
    ({**_alert(1.6, "a2"), "_pinnacle_nvp_move": None}, 0.005),    # first alert: no baseline
    ({**_alert(1.6, "a2"), "_pinnacle_nvp_move": 0.0}, 0.0),       # filter disabled
])
async def test_moved_unknown_or_disabled_nvp_checks_allow_entry(odds, min_move, monkeypatch):
    bot, reasons = await _evaluate(odds, monkeypatch, min_move=min_move)
    bot.executor.execute_trade.assert_awaited_once()
    assert "pinnacle_nvp_unmoved" not in reasons


# --- limit-aware ranking --------------------------------------------------

def _opportunity(ticker, score, limit):
    opportunity = Opportunity(ticker=ticker, side="yes", action="buy", price=50, size=10,
                              edge=.1, pinnacle_limit=limit)
    opportunity.total_score = score
    return opportunity


def _ranked(weight, *opportunities):
    scorer = OpportunityScorer(min_total_score=0, limit_rank_weight=weight)
    for opportunity in opportunities:
        scorer.add_opportunity(opportunity)
    return [o.ticker for o in scorer.get_best_opportunities(limit=10)]


def test_without_weight_queue_order_is_total_score_alone():
    assert _ranked(0.0, _opportunity("SMALL", .80, 100), _opportunity("BIG", .75, 20000)) == ["SMALL", "BIG"]


def test_bigger_limit_moves_ahead_of_a_slightly_better_score():
    assert _ranked(0.2, _opportunity("SMALL", .80, 100), _opportunity("BIG", .75, 20000)) == ["BIG", "SMALL"]


def test_limit_bonus_does_not_overturn_a_large_score_gap_or_reward_unknown_limits():
    assert _ranked(0.2, _opportunity("STRONG", .95, 1000), _opportunity("BIG", .70, 20000)) == ["STRONG", "BIG"]
    assert _ranked(0.2, _opportunity("UNKNOWN", .80, None), _opportunity("KNOWN", .70, 500)) == ["KNOWN", "UNKNOWN"]
    assert _ranked(0.2, _opportunity("A", .80, None), _opportunity("B", .70, None)) == ["A", "B"]


def test_rank_score_is_relative_to_the_largest_queued_limit_and_keeps_total_score():
    scorer = OpportunityScorer(min_total_score=0, limit_rank_weight=0.2)
    big, half = _opportunity("BIG", .5, 10000), _opportunity("HALF", .5, 5000)
    scorer.add_opportunity(big)
    scorer.add_opportunity(half)
    assert scorer.rank_score(big) == pytest.approx(.7)
    assert scorer.rank_score(half) == pytest.approx(.6)
    assert big.total_score == .5 and half.total_score == .5
    scorer.pop_best_opportunities(limit=1)
    assert scorer.rank_score(half) == pytest.approx(.7)   # now the largest remaining


def test_scored_opportunity_carries_the_limit_without_changing_admission():
    scorer = OpportunityScorer(min_edge_threshold=.01, min_total_score=0.99, limit_rank_weight=1.0)
    market = {"volume_24h": 100000}
    assert scorer.score_opportunity("T", "yes", "buy", 50, 10, .2, market, {},
                                    pinnacle_limit=20000) is None
    scorer.min_total_score = 0
    opportunity = scorer.score_opportunity("T", "yes", "buy", 50, 10, .2, market, {},
                                           pinnacle_limit=20000)
    assert opportunity.pinnacle_limit == 20000
    assert scorer.score_opportunity("T", "yes", "buy", 50, 10, .2, market, {}).pinnacle_limit is None


@pytest.mark.asyncio
async def test_entry_path_passes_the_alert_limit_to_the_scorer(monkeypatch):
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_LIMIT", 0.0)
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_LIMIT_BY_SPORT", "")
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_NVP_MOVE", 0.0)
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees",
                        lambda **_: (True, None))
    bot = _bot()
    bot._ticker_pinnacle_role = {"HOME": "home"}
    bot.orderbook_manager.get_best_bid = Mock(return_value=40)
    bot.opportunity_scorer = Mock()
    bot.opportunity_scorer.score_opportunity.return_value = None
    await bot._evaluate_side_entry(
        ticker="HOME", side="yes", label="YES (Home)", fair_prob=.7, ask=45,
        edge=.2, edge_raw=.2, exit_price=60, market={"ticker": "HOME", "volume_24h": 1},
        orderbook={}, market_metadata={"event_ticker": "EVT"}, calculation={},
        odds_data=_alert(1.6, "a2", limit=7777), team_code="HOM", outcome_count=2,
    )
    assert bot.opportunity_scorer.score_opportunity.call_args.kwargs["pinnacle_limit"] == 7777.0
