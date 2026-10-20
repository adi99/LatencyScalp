"""Three-way entries must survive a second devig method (see docs/STRATEGY.md)."""
from unittest.mock import AsyncMock, Mock

import pytest

import config
import main
from src.matching.normalizer import PinnacleNormalizer
from tests.test_exit_adjusted_edge import _evaluating_bot

# Pinnodds' worked example: 1.20 / 6.50 / 13.00, about 6.4% margin.
LOPSIDED = {"home": -500, "draw": 550, "away": 1200}


def _message(moneyline):
    return {"id": "E", "moneyline": moneyline}


@pytest.mark.asyncio
async def test_three_way_books_also_carry_the_check_method_fair_values():
    result = await PinnacleNormalizer()._process_odds(_message(LOPSIDED), "E")
    assert result["devig_check_method"] == "multiplicative"
    check = [result[f"check_fair_{role}_prob"] for role in ("home", "draw", "away")]
    assert sum(check) == pytest.approx(1)
    # Power takes more margin from the longshots, so it rates the favourite higher.
    assert result["check_fair_home_prob"] < result["fair_home_prob"]
    assert result["check_fair_home_prob"] == pytest.approx(.783, abs=.001)


@pytest.mark.asyncio
@pytest.mark.parametrize("normalizer,moneyline", [
    (PinnacleNormalizer(), {"home": -120, "away": 105}),  # two-way: nothing to check
    (PinnacleNormalizer(devig_check_method_three_way=None), LOPSIDED),  # disabled
    (PinnacleNormalizer(devig_check_method_three_way="power"), LOPSIDED),  # same method
])
async def test_no_check_values_when_there_is_nothing_to_compare(normalizer, moneyline):
    result = await normalizer._process_odds(_message(moneyline), "E")
    assert not any(key.startswith("check_fair") or key == "devig_check_method" for key in result)


@pytest.mark.asyncio
@pytest.mark.parametrize("check_fair,passes", [
    (.59, True),    # 6c realizable under the check method too
    (.56, False),   # 3c: the edge exists only under power devig
    (None, True),   # no complete three-way book was devigged locally
])
async def test_three_way_edges_must_clear_the_threshold_under_both_methods(monkeypatch, check_fair, passes):
    bot, _liquidity = _evaluating_bot(monkeypatch)
    bot._execution_value = Mock(return_value={"net_per_share": 1.0, "expected_net_dollars": 1.0})
    await bot._evaluate_opportunity(
        "HOME", .60, 52, 49, "Home", kalshi_yes_bid=51, kalshi_no_bid=44, check_fair_prob=check_fair,
    )
    assert bot.executor.execute_trade.await_count == (1 if passes else 0)
    first = bot._capture_strategy_evaluation.await_args_list[0]
    calculation, reason = first.args[0], first.kwargs["reason"]
    assert calculation["devig_check_fair_probability_yes"] == check_fair
    if passes:
        assert reason is None
    else:
        assert reason == "devig_sensitive_edge"
        assert calculation["devig_check_fee_adjusted_edge"] == pytest.approx(.03)


def test_polymarket_candidates_carry_the_check_value():
    from tests.test_main_orchestration import _bot
    bot = _bot()
    bot.polymarket = Mock()
    outcome = Mock()
    outcome.name = "Home"
    bot.polymarket.matcher.match = Mock(return_value=(Mock(outcomes={"home": outcome}), None))
    bot.polymarket.register = AsyncMock(return_value="PM-1")
    bot._validate_entry_orderbook = Mock(return_value=True)
    bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(50, 52))
    bot._normalized_events = {"ev": {"fair_home_prob": .6, "check_fair_home_prob": .58}}
    import asyncio
    candidate = asyncio.run(bot._polymarket_candidate({"id": "ev"}, "home"))
    assert candidate["check_fair_prob"] == .58


@pytest.mark.asyncio
async def test_kalshi_alerts_pass_the_check_value_to_evaluation():
    from types import SimpleNamespace
    from tests.test_main_orchestration import _bot
    bot = _bot()
    bot._evaluate_opportunity = AsyncMock()
    bot._validate_entry_orderbook = Mock(return_value=True)
    bot._execution_value = Mock(return_value={"net_per_share": 1.0, "expected_net_dollars": 1.0})
    bot.mapping_pipeline.process = AsyncMock(return_value={"team_assignments": {
        "H": {"pinnacle_role": "home", "ticker": "HOME", "fair_prob": .6, "check_fair_prob": .58},
        "A": {"pinnacle_role": "away", "ticker": "AWAY", "fair_prob": .3, "check_fair_prob": .31},
    }})
    async def call(func, *args):
        return await func(*args)
    bot.circuit_breaker = SimpleNamespace(call=call)
    bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(40, 42))
    await bot.handle_odds_update({"id": "e", "home": "H", "away": "A"})
    checks = {c.kwargs["ticker"]: c.kwargs["check_fair_prob"] for c in bot._evaluate_opportunity.await_args_list}
    assert checks == {"HOME": .58, "AWAY": .31}


@pytest.mark.parametrize("value,valid", [("multiplicative", True), ("off", True), ("bogus", False)])
def test_check_method_setting_is_validated(value, valid):
    cls = type("TestConfig", (config.Config,), {})
    cls.DEVIG_CHECK_METHOD_THREE_WAY = value
    errors = [e for e in cls.validate() if e.startswith("DEVIG_CHECK_METHOD_THREE_WAY")]
    assert (not errors) is valid
