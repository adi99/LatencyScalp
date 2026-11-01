"""Fresh devig checks and independent execution eligibility for matched outcomes."""
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import main
from src.matching.pipeline import MarketMappingPipeline
from src.matching.market_index import StaleCloseTimeError
from tests.test_main_orchestration import _bot, _assignment


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["kalshi", "polymarket"])
@pytest.mark.parametrize("check,expected", [
    (.52, "devig_sensitive_edge"), (.65, None), (None, None),
    (float("nan"), "devig_sensitive_edge"),
])
async def test_submission_checks_fresh_alternate_probability(monkeypatch, venue, check, expected):
    monkeypatch.setattr(main.Config, "PINNODDS_REST_VERIFICATION_ENABLED", False)
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
    bot = _bot()
    ticker = "HOME" if venue == "kalshi" else "PM-home"
    bot._validate_entry_orderbook = Mock(return_value=True)
    bot._execution_value = Mock(return_value={"net_per_share": 1})
    if venue == "kalshi":
        bot.mapping_pipeline.process = AsyncMock(return_value={"team_assignments": {
            "H": {"ticker": ticker, "fair_prob": .7, "check_fair_prob": check},
        }})
        bot.mapping_pipeline.get_fresh_fair_prob_for_ticker = (
            MarketMappingPipeline.get_fresh_fair_prob_for_ticker.__get__(bot.mapping_pipeline))
    else:
        bot._ticker_pinnacle_role[ticker] = "home"
        bot.mapping_pipeline.normalizer = SimpleNamespace(normalize=AsyncMock(return_value={
            "fair_home_prob": .7, "check_fair_home_prob": check,
        }))
    bot._fee_adjusted_exit_edge = Mock(wraps=bot._fee_adjusted_exit_edge)
    metadata = {"ticker": ticker, "side": "yes", "price": 45, "quantity": 7,
                "execution_context": {"pinnacle_event_id": "event"}}
    assert await bot._validate_queued_entry(metadata) == expected
    if check in (.52, .65):
        alternate = bot._fee_adjusted_exit_edge.call_args_list[-1]
        assert alternate.args[0] == check
        assert alternate.kwargs["size"] == 7
    if venue == "kalshi":
        bot.mapping_pipeline.process.assert_awaited_once()
    else:
        bot.mapping_pipeline.normalizer.normalize.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("failed_source", ["signal", "rest"])
async def test_rest_verification_cannot_erase_a_failed_devig_check(monkeypatch, failed_source):
    monkeypatch.setattr(main.Config, "PINNODDS_PLAN", "pro_sse")
    monkeypatch.setattr(main.Config, "PINNODDS_REST_VERIFICATION_ENABLED", True)
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
    monkeypatch.setattr(main.Config, "OPERATING_MODE", "shadow")
    bot = _bot()
    bot._validate_entry_orderbook = Mock(return_value=True)
    bot._execution_value = Mock(return_value={"net_per_share": 1})
    checks = [.52, .65] if failed_source == "signal" else [.65, .52]
    bot.mapping_pipeline.process = AsyncMock(side_effect=[
        {"team_assignments": {"H": {"ticker": "HOME", "fair_prob": .7, "check_fair_prob": check}}}
        for check in checks
    ])
    bot.mapping_pipeline.get_fresh_fair_prob_for_ticker = (
        MarketMappingPipeline.get_fresh_fair_prob_for_ticker.__get__(bot.mapping_pipeline))
    metadata = {"ticker": "HOME", "side": "yes", "price": 45, "quantity": 2,
                "execution_context": {"pinnacle_event_id": "event"}}
    assert await bot._validate_queued_entry(metadata) == "devig_sensitive_edge"
    assert bot.mapping_pipeline.process.await_count == 2


@pytest.mark.asyncio
async def test_updated_check_probability_is_not_reused_from_earlier_validation(monkeypatch):
    monkeypatch.setattr(main.Config, "PINNODDS_REST_VERIFICATION_ENABLED", False)
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
    bot = _bot()
    bot._validate_entry_orderbook = Mock(return_value=True)
    bot._execution_value = Mock(return_value={"net_per_share": 1})
    bot.mapping_pipeline.process = AsyncMock(side_effect=[
        {"team_assignments": {"H": {"ticker": "HOME", "fair_prob": .7, "check_fair_prob": check}}}
        for check in [.65, .52]
    ])
    bot.mapping_pipeline.get_fresh_fair_prob_for_ticker = (
        MarketMappingPipeline.get_fresh_fair_prob_for_ticker.__get__(bot.mapping_pipeline))
    metadata = {"ticker": "HOME", "side": "yes", "price": 45, "quantity": 2,
                "execution_context": {"pinnacle_event_id": "event"}}
    assert await bot._validate_queued_entry(metadata) is None
    assert await bot._validate_queued_entry(metadata) == "devig_sensitive_edge"


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", ["HOME", "AWAY"])
@pytest.mark.parametrize("failure", ["metadata", "closing", "close_time", "book", "price", "exception"])
async def test_unusable_outcome_does_not_suppress_healthy_outcome(bad, failure):
    bot = _bot()
    bot.circuit_breaker.call.return_value = _assignment()
    bot._evaluate_routed = AsyncMock()
    bot._capture_rejection = AsyncMock()
    bot._validate_entry_orderbook = Mock(return_value=True)
    if failure == "metadata":
        bot.mapping_pipeline.market_index.get_market_metadata.side_effect = (
            lambda ticker: None if ticker == bad else {"close_time_utc": "future"})
    elif failure in ("closing", "close_time", "exception"):
        async def closing(ticker, **kwargs):
            if ticker != bad:
                return False
            if failure == "close_time":
                raise StaleCloseTimeError("old")
            if failure == "exception":
                raise RuntimeError("unusable market")
            return True
        bot.mapping_pipeline.market_index.check_market_closing_soon.side_effect = closing
    elif failure == "book":
        bot._validate_entry_orderbook.side_effect = lambda **kwargs: kwargs["ticker"] != bad
    else:
        bot.orderbook_manager.get_best_bid_ask.side_effect = (
            lambda ticker, side: (40, None if ticker == bad else 45))
    await bot.handle_odds_update({"id": "event", "home": "Home", "away": "Away"})
    bot._evaluate_routed.assert_awaited_once()
    assert bot._evaluate_routed.await_args.args[3]["ticker"] == ("AWAY" if bad == "HOME" else "HOME")
