"""betfair-odds verification hooks in the entry path (observe vs enforce)."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import main
from src.betfair_odds import VerificationResult
from tests.test_main_orchestration import _bot

PINNACLE = {"id": "event", "sport_id": 6, "home": "Yankees", "away": "Red Sox",
            "starts": "2026-10-02T23:05:00Z", "outcome_count": 2}
VERIFIED = VerificationResult(True, "verified", feed="live", betfair_odds_prob=.66, betfair_odds_edge=.1)
REJECTED = VerificationResult(False, "betfair_odds_disagrees", feed="live", betfair_odds_edge=-.02)
# Unverified for lack of usable data; enforce must not block these.
NO_DATA = [VerificationResult(False, reason) for reason in (
    "suspended", "stale_feed", "no_betfair_odds_event", "thin_book", "unsupported_sport",
)]


def _bot_with_verifier(result, mode, monkeypatch):
    bot = _bot()
    bot.betfair_odds_verifier = SimpleNamespace(verify=Mock(return_value=result),
                                           get_stats=Mock(return_value={"outcomes": {}}))
    bot.betfair_odds_feed = SimpleNamespace(get_stats=Mock(return_value={"feeds": {}}))
    bot._ticker_pinnacle_role = {"HOME": "home"}
    bot.orderbook_manager.get_best_bid = Mock(return_value=40)
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", mode)
    return bot


async def _evaluate(bot, monkeypatch):
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees",
                        lambda **_: (True, None))
    await bot._evaluate_side_entry(
        ticker="HOME", side="yes", label="YES (Yankees)", fair_prob=.7, ask=45,
        edge=.2, edge_raw=.2, exit_price=60, market={"ticker": "HOME", "volume_24h": 1},
        orderbook={}, market_metadata={"event_ticker": "EVT"}, calculation={},
        odds_data=PINNACLE, team_code="NYY", outcome_count=2,
    )


@pytest.mark.asyncio
async def test_check_is_skipped_when_verification_is_off():
    bot = _bot()
    assert await bot._betfair_odds_check(PINNACLE, ticker="HOME", fair_prob=.7, ask=45,
                                    stage="decision") is None
    assert bot._betfair_odds_status() == {"mode": "off"}


@pytest.mark.asyncio
async def test_check_reads_cache_records_result_and_reports_status(monkeypatch):
    bot = _bot_with_verifier(VERIFIED, "observe", monkeypatch)
    result = await bot._betfair_odds_check(PINNACLE, ticker="HOME", fair_prob=.7, ask=45,
                                      stage="decision")
    assert result is VERIFIED
    bot.betfair_odds_verifier.verify.assert_called_once_with(
        PINNACLE, role="home", pinnacle_prob=.7, ask_cents=45, bid_cents=40)
    event_type = bot.event_recorder.capture.await_args.args[0]
    payload = bot.event_recorder.capture.await_args.kwargs["payload"]
    assert event_type == "betfair_odds_verification"
    assert payload["stage"] == "decision" and payload["verified"] is True
    assert payload["mode"] == "observe" and payload["betfair_odds_edge"] == .1
    assert await bot._betfair_odds_check(None, ticker="HOME", fair_prob=.7, ask=45,
                                    stage="decision") is None
    bot.event_recorder = None
    assert await bot._betfair_odds_check(PINNACLE, ticker="HOME", fair_prob=.7, ask=45,
                                    stage="decision") is VERIFIED
    assert bot._betfair_odds_status() == {"mode": "observe", "feed": {"feeds": {}}, "outcomes": {}}


@pytest.mark.asyncio
async def test_observe_mode_records_disagreement_but_still_trades(monkeypatch):
    bot = _bot_with_verifier(REJECTED, "observe", monkeypatch)
    await _evaluate(bot, monkeypatch)
    bot.executor.execute_trade.assert_awaited_once()
    context = bot.executor.execute_trade.await_args.kwargs["execution_context"]
    assert context["betfair_odds_verification"]["reason"] == "betfair_odds_disagrees"


@pytest.mark.asyncio
async def test_enforce_mode_blocks_entries_betfair_odds_contradicts(monkeypatch):
    bot = _bot_with_verifier(REJECTED, "enforce", monkeypatch)
    await _evaluate(bot, monkeypatch)
    bot.executor.execute_trade.assert_not_awaited()
    reasons = [call.kwargs["payload"].get("reason")
               for call in bot.event_recorder.capture.await_args_list]
    assert "betfair_odds_disagrees" in reasons


@pytest.mark.asyncio
async def test_enforce_mode_lets_verified_entries_through(monkeypatch):
    bot = _bot_with_verifier(VERIFIED, "enforce", monkeypatch)
    await _evaluate(bot, monkeypatch)
    bot.executor.execute_trade.assert_awaited_once()


def _queued(bot):
    bot._validate_entry_orderbook = Mock(return_value=True)
    bot._fee_adjusted_exit_edge = Mock(return_value=(.2, 40, .2))
    bot.pinnodds_feed.get_latest_pipeline_event = Mock(return_value=PINNACLE)
    return {"ticker": "HOME", "side": "yes", "price": 45, "quantity": 2,
            "execution_context": {"pinnacle_event_id": "event"}}


@pytest.mark.asyncio
@pytest.mark.parametrize("mode,result,expected,checked", [
    ("enforce", REJECTED, "betfair_odds_disagrees", True),
    ("enforce", VERIFIED, None, True),
    ("observe", REJECTED, None, False),
])
async def test_submission_recheck_only_blocks_in_enforce(monkeypatch, mode, result, expected, checked):
    bot = _bot_with_verifier(result, mode, monkeypatch)
    assert await bot._validate_queued_entry(_queued(bot)) == expected
    assert bot.betfair_odds_verifier.verify.called is checked
    if checked:
        assert bot.betfair_odds_verifier.verify.call_args.kwargs["ask_cents"] == 45


@pytest.mark.asyncio
async def test_run_starts_and_shutdown_closes_the_betfair_odds_feed(monkeypatch):
    bot = _bot()
    bot.betfair_odds_feed = SimpleNamespace(start=AsyncMock(), close=AsyncMock())
    bot.load_kalshi_markets = AsyncMock()
    for loop in ("_cache_cleanup_loop", "_stats_logging_loop", "_kill_switch_loop",
                 "_restore_exit_monitor_state"):
        setattr(bot, loop, AsyncMock())
    monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "standby")
    await bot.run()
    await asyncio.sleep(0)
    bot.betfair_odds_feed.start.assert_awaited_once()
    bot.betfair_odds_feed.close.assert_awaited_once()


def test_only_an_active_contradiction_counts():
    assert REJECTED.contradicts
    assert not VERIFIED.contradicts
    assert not any(result.contradicts for result in NO_DATA)


@pytest.mark.asyncio
@pytest.mark.parametrize("result", NO_DATA, ids=lambda result: result.reason)
async def test_enforce_lets_trades_through_when_betfair_odds_has_no_data(monkeypatch, result):
    bot = _bot_with_verifier(result, "enforce", monkeypatch)
    await _evaluate(bot, monkeypatch)
    bot.executor.execute_trade.assert_awaited_once()
    context = bot.executor.execute_trade.await_args.kwargs["execution_context"]
    # Still recorded, so observe-style analysis keeps working under enforce.
    assert context["betfair_odds_verification"]["reason"] == result.reason
    assert await bot._validate_queued_entry(_queued(bot)) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("sport_id,league,reason", [
    (7, "rugby", "unsupported_sport"),
    (14, "volleyball", "unsupported_sport"),
    (6, "KBO baseball, not listed on betfair-odds", "no_betfair_odds_event"),
])
async def test_enforce_trades_sports_and_leagues_betfair_odds_does_not_cover(
        monkeypatch, sport_id, league, reason):
    """Real verifier and feed: nothing to verify against must never block."""
    from src.betfair_odds import BetfairOddsFeed, BetfairOddsVerifier

    feed = BetfairOddsFeed(api_key="offline-test", ws_url="wss://unused.invalid")
    feed._connected, feed._alive_at = True, feed.clock()
    feed.apply_frame({"type": "snapshot", "feed": "live", "liveMap": {}})
    bot = _bot()
    bot.betfair_odds_feed = feed
    bot.betfair_odds_verifier = BetfairOddsVerifier(feed)
    bot._ticker_pinnacle_role = {"HOME": "home"}
    bot.orderbook_manager.get_best_bid = Mock(return_value=40)
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "enforce")
    pinnacle = {**PINNACLE, "sport_id": sport_id}
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees",
                        lambda **_: (True, None))

    await bot._evaluate_side_entry(
        ticker="HOME", side="yes", label="YES", fair_prob=.7, ask=45, edge=.2, edge_raw=.2,
        exit_price=60, market={"ticker": "HOME", "volume_24h": 1}, orderbook={},
        market_metadata={"event_ticker": "EVT"}, calculation={}, odds_data=pinnacle,
        team_code="H", outcome_count=2,
    )
    bot.executor.execute_trade.assert_awaited_once()
    context = bot.executor.execute_trade.await_args.kwargs["execution_context"]
    assert context["betfair_odds_verification"]["reason"] == reason

    queued = _queued(bot)
    bot.pinnodds_feed.get_latest_pipeline_event = Mock(return_value=pinnacle)
    assert await bot._validate_queued_entry(queued) is None
