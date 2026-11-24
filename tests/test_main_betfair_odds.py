"""betfair-odds verification hooks in the entry path (observe vs enforce)."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import main
from src.betfair_odds import VerificationResult
from tests.main.orchestration_helpers import _bot

PINNACLE = {"id": "event", "sport_id": 6, "home": "Yankees", "away": "Red Sox",
            "starts": "2026-10-02T23:05:00Z", "outcome_count": 2}
VERIFIED = VerificationResult(True, "verified", feed="live", betfair_odds_prob=.66, betfair_odds_edge=.1)
REJECTED = VerificationResult(False, "betfair_odds_disagrees", feed="live", betfair_odds_edge=-.02)
# Enforce rejects every unverified result.
NO_DATA = [VerificationResult(False, reason) for reason in (
    "suspended", "stale_feed", "no_betfair_odds_event", "thin_book", "unsupported_sport",
    "invalid_liquidity", "ambiguous_event", "stale_quote", "unknown_outcome", "no_kalshi_quote",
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
async def test_check_is_skipped_when_verification_is_off(monkeypatch):
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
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
        PINNACLE, role="home", pinnacle_prob=.7, ask_cents=45, bid_cents=40,
        size=None, ticker="HOME", fee_calculator=bot.fee_calculator)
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
    assert bot.betfair_odds_verifier.verify.call_args.kwargs["size"] == 2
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
        assert bot.betfair_odds_verifier.verify.call_args.kwargs["size"] == 2


@pytest.mark.asyncio
async def test_run_starts_and_shutdown_closes_the_betfair_odds_feed(monkeypatch):
    bot = _bot()
    bot.betfair_odds_feed = SimpleNamespace(start=AsyncMock(), close=AsyncMock())
    bot.load_kalshi_markets = AsyncMock()
    for loop in ("_cache_cleanup_loop", "_stats_logging_loop", "_kill_switch_loop",
                 "_restore_exit_monitor_state"):
        setattr(bot, loop, AsyncMock())
    monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "standby")
    bot._wait_for_shutdown = AsyncMock()
    await bot.run()
    await asyncio.sleep(0)
    bot.betfair_odds_feed.start.assert_awaited_once()
    bot.betfair_odds_feed.close.assert_awaited_once()


def test_only_an_active_contradiction_counts():
    assert REJECTED.reason == 'betfair_odds_disagrees'
    assert VERIFIED.reason != 'betfair_odds_disagrees'
    assert not any(result.reason == 'betfair_odds_disagrees' for result in NO_DATA)


@pytest.mark.asyncio
@pytest.mark.parametrize("result", NO_DATA, ids=lambda result: result.reason)
async def test_enforce_blocks_when_betfair_odds_has_no_data(monkeypatch, result):
    bot = _bot_with_verifier(result, "enforce", monkeypatch)
    await _evaluate(bot, monkeypatch)
    bot.executor.execute_trade.assert_not_awaited()
    assert await bot._validate_queued_entry(_queued(bot)) == result.reason


def _enforcing_bot_with_real_verifier(monkeypatch):
    from src.betfair_odds import BetfairOddsVerifier
    from tests.betfair_wire import FixtureFeed as BetfairOddsFeed

    feed = BetfairOddsFeed(api_key="offline-test", ws_url="wss://unused.invalid")
    feed._connected, feed._alive_at = True, feed.clock()
    feed.apply_frame({"type": "snapshot", "feed": "live", "liveMap": {}})
    bot = _bot()
    bot.betfair_odds_feed = feed
    bot.betfair_odds_verifier = BetfairOddsVerifier(feed)
    bot._ticker_pinnacle_role = {"HOME": "home"}
    bot.orderbook_manager.get_best_bid = Mock(return_value=40)
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "enforce")
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees",
                        lambda **_: (True, None))
    return bot


@pytest.mark.asyncio
@pytest.mark.parametrize("sport_id", [7, 14], ids=["rugby", "volleyball"])
async def test_enforce_does_not_block_sports_betfair_odds_does_not_carry(monkeypatch, sport_id):
    """Nothing to confirm against: the check is recorded but never blocks."""
    bot = _enforcing_bot_with_real_verifier(monkeypatch)
    monkeypatch.setattr(main.Config, "PINNODDS_PLAN", "pro_sse")
    monkeypatch.setattr(main.Config, "PINNODDS_REST_VERIFICATION_ENABLED", False)
    monkeypatch.setattr(main.Config, "PINNODDS_REST_VERIFICATION_REQUESTED", None)
    pinnacle = {**PINNACLE, "sport_id": sport_id}
    await bot._evaluate_side_entry(
        ticker="HOME", side="yes", label="YES", fair_prob=.7, ask=45, edge=.2, edge_raw=.2,
        exit_price=60, market={"ticker": "HOME", "volume_24h": 1}, orderbook={},
        market_metadata={"event_ticker": "EVT"}, calculation={}, odds_data=pinnacle,
        team_code="H", outcome_count=2,
    )
    bot.executor.execute_trade.assert_awaited_once()
    context = bot.executor.execute_trade.await_args.kwargs["execution_context"]
    assert context["betfair_odds_verification"]["reason"] == "unsupported_sport"

    # At submission, Pinnodds REST verification replaces the betfair-odds check.
    queued = _queued(bot)
    queued["execution_context"]["sport"] = str(sport_id)
    bot.pinnodds_feed.get_latest_pipeline_event = Mock(return_value=pinnacle)
    bot.pinnodds_feed.verify_rest_event = AsyncMock(return_value=None)
    assert await bot._validate_queued_entry(queued) == "pinnodds_rest_unavailable"
    bot.pinnodds_feed.verify_rest_event.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("sport_id,league,reason", [
    (6, "KBO baseball, not listed on betfair-odds", "no_betfair_odds_event"),
])
async def test_enforce_blocks_leagues_betfair_odds_does_not_cover(
        monkeypatch, sport_id, league, reason):
    """Real verifier and feed: a covered sport without confirmation is blocked."""
    from src.betfair_odds import BetfairOddsVerifier
    from tests.betfair_wire import FixtureFeed as BetfairOddsFeed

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
    bot.executor.execute_trade.assert_not_awaited()

    queued = _queued(bot)
    bot.pinnodds_feed.get_latest_pipeline_event = Mock(return_value=pinnacle)
    assert await bot._validate_queued_entry(queued) == reason


@pytest.mark.asyncio
async def test_enforce_blocks_missing_verifier_at_decision_and_submission(monkeypatch):
    bot = _bot_with_verifier(VERIFIED, "enforce", monkeypatch)
    bot.betfair_odds_verifier = None
    await _evaluate(bot, monkeypatch)
    bot.executor.execute_trade.assert_not_awaited()
    assert await bot._validate_queued_entry(_queued(bot)) == "betfair_odds_unavailable"


@pytest.mark.asyncio
@pytest.mark.parametrize("result", NO_DATA, ids=lambda result: result.reason)
async def test_observe_still_allows_unverified_data(monkeypatch, result):
    bot = _bot_with_verifier(result, "observe", monkeypatch)
    await _evaluate(bot, monkeypatch)
    bot.executor.execute_trade.assert_awaited_once()


@pytest.mark.asyncio
async def test_incident_confirmation_submits_without_opportunity_ranking(monkeypatch):
    from tests.main.startup_helpers import _tracker
    result = VerificationResult(True, "verified_suspension", verification_kind="incident")
    bot = _bot_with_verifier(result, "enforce", monkeypatch)
    bot.latency_tracker = _tracker()
    bot.opportunity_scorer = Mock()
    await _evaluate(bot, monkeypatch)
    bot.executor.execute_trade.assert_awaited_once()
    bot.opportunity_scorer.score_opportunity.assert_not_called()
    timing = bot.latency_tracker.begin.call_args.args[0]["betfair_odds_verification"]
    assert timing["incident_supported"] and not timing["price_verified"]
    execution = bot.executor.execute_trade.await_args.kwargs["execution_context"]
    assert execution["betfair_odds_verification"] == timing
    context = bot.executor.execute_trade.await_args.kwargs["execution_context"]
    assert context["betfair_odds_verification"]["verification_kind"] == "incident"
    assert await bot._validate_queued_entry(_queued(bot)) is None
    bot.betfair_odds_verifier.verify.return_value = VerificationResult(False, "suspension_expired")
    assert await bot._validate_queued_entry(_queued(bot)) == "suspension_expired"


@pytest.mark.asyncio
@pytest.mark.parametrize("rejection", ["stale_quote", "betfair_odds_disagrees", "thin_book"])
async def test_second_feed_arrival_retries_only_a_pending_matching_drop(monkeypatch, rejection):
    bot = _bot_with_verifier(VerificationResult(False, rejection), "enforce", monkeypatch)
    drop = {**PINNACLE, "pinnodds_drop": {"outcome": "Home"}}
    await bot._betfair_odds_check(drop, ticker="HOME", fair_prob=.7, ask=45, stage="decision")
    assert bot._pending_betfair_alerts == {"event": True}
    bot.betfair_odds_verifier.match_event = Mock(return_value=(("live", "BF", True), "matched"))
    bot.betfair_odds_verifier._comparable_market = Mock(return_value=("WIN", []))
    bot.betfair_odds_feed.events = Mock(return_value={"BF": {}})
    bot.pinnodds_feed.get_latest_pipeline_event = Mock(return_value=drop)
    bot.handle_odds_update = AsyncMock()
    await bot._on_betfair_suspension("live", "BF", "TOTAL")
    bot.handle_odds_update.assert_not_awaited()
    await bot._on_betfair_suspension("live", "BF", "WIN")
    bot.handle_odds_update.assert_awaited_once_with(drop)
    assert bot._pending_betfair_alerts == {}
    await bot._on_betfair_suspension("live", "BF", "WIN")
    bot.handle_odds_update.assert_awaited_once()


@pytest.mark.asyncio
async def test_opposite_outcome_cannot_queue_retry_for_already_confirmed_drop(monkeypatch):
    bot = _bot_with_verifier(VerificationResult(False, "suspension_unpaired"), "enforce", monkeypatch)
    await bot._betfair_odds_check({**PINNACLE, "pinnodds_drop": {"outcome": "Away"}},
        ticker="HOME", fair_prob=.7, ask=45, stage="decision")
    assert not bot._pending_betfair_alerts


@pytest.mark.asyncio
async def test_betfair_key_prevents_pinnodds_refresh_at_submission(monkeypatch):
    bot = _bot_with_verifier(VERIFIED, "enforce", monkeypatch)
    queued = _queued(bot)
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_API_KEY", "offline-betfair")
    bot.pinnodds_feed.get_latest_pipeline_event.return_value = None
    assert await bot._validate_queued_entry(queued) == "stale_pinnacle_signal"
    bot.pinnodds_feed.get_fresh_pipeline_event.assert_not_awaited()
    bot.betfair_odds_verifier.verify.assert_not_called()


def test_streamed_betfair_market_structure_requires_unique_ready_match(monkeypatch):
    bot = _bot_with_verifier(VERIFIED, "enforce", monkeypatch)
    bot.betfair_odds_verifier.match_event = Mock(return_value=(("live", "BF", True), "matched"))
    bot.betfair_odds_feed.events = Mock(return_value={"BF": {}})
    bot.betfair_odds_feed.feed_age_seconds = Mock(return_value=0)
    bot.betfair_odds_feed.is_stale = Mock(return_value=False)
    bot.betfair_odds_verifier._comparable_market = Mock(side_effect=lambda event, count: ("WIN", []) if count == 2 else None)
    assert bot._betfair_outcome_count(PINNACLE) == 2
    bot.betfair_odds_feed.feed_age_seconds.return_value = None
    assert bot._betfair_outcome_count(PINNACLE) is None
    bot.betfair_odds_feed.feed_age_seconds.return_value = 0
    bot.betfair_odds_verifier._comparable_market.side_effect = lambda *_: ("WIN", [])
    assert bot._betfair_outcome_count(PINNACLE) is None


def test_market_structure_is_unknown_without_a_verifier_or_a_match(monkeypatch):
    bot = _bot_with_verifier(VERIFIED, "enforce", monkeypatch)
    bot.betfair_odds_verifier.match_event = Mock(return_value=(None, "no_betfair_odds_event"))
    assert bot._betfair_outcome_count(PINNACLE) is None
    bot.betfair_odds_verifier = None
    assert bot._betfair_outcome_count(PINNACLE) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("running,mode", [(False, "enforce"), (True, "observe")])
async def test_suspension_retry_only_runs_while_enforcing(monkeypatch, running, mode):
    bot = _bot_with_verifier(VERIFIED, mode, monkeypatch)
    bot.running = running
    bot._pending_betfair_alerts = {"event": True}
    bot.pinnodds_feed.get_latest_pipeline_event = Mock()
    await bot._on_betfair_suspension("live", "BF", "WIN")
    bot.pinnodds_feed.get_latest_pipeline_event.assert_not_called()
    assert bot._pending_betfair_alerts == {"event": True}


@pytest.mark.asyncio
async def test_suspension_retry_forgets_drops_that_are_no_longer_fresh(monkeypatch):
    bot = _bot_with_verifier(VERIFIED, "enforce", monkeypatch)
    bot._pending_betfair_alerts = {"event": True}
    bot.pinnodds_feed.get_latest_pipeline_event = Mock(return_value=None)
    bot.handle_odds_update = AsyncMock()
    await bot._on_betfair_suspension("live", "BF", "WIN")
    assert bot._pending_betfair_alerts == {}
    bot.handle_odds_update.assert_not_awaited()


@pytest.mark.asyncio
async def test_pending_suspension_retries_are_bounded_oldest_first(monkeypatch):
    bot = _bot_with_verifier(VerificationResult(False, "stale_quote"), "enforce", monkeypatch)
    bot._pending_betfair_alerts = {f"old-{i}": True for i in range(1024)}
    await bot._betfair_odds_check({**PINNACLE, "pinnodds_drop": {"outcome": "Home"}},
                                  ticker="HOME", fair_prob=.7, ask=45, stage="decision")
    assert len(bot._pending_betfair_alerts) == 1024
    assert "old-0" not in bot._pending_betfair_alerts
    assert "event" in bot._pending_betfair_alerts


@pytest.mark.asyncio
async def test_betfair_key_prevents_pinnodds_refresh_when_revalidating_fair_value(monkeypatch):
    bot = _bot_with_verifier(VERIFIED, "enforce", monkeypatch)
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_API_KEY", "offline-betfair")
    bot.pinnodds_feed.get_latest_pipeline_event = Mock(return_value=None)
    bot.pinnodds_feed.get_fresh_pipeline_event = AsyncMock()
    opportunity = SimpleNamespace(ticker="HOME",
                                  execution={"pinnacle_event_id": "event", "team_code": "NYY"})
    assert await bot._resolve_fresh_pinnacle_price(opportunity, "yes") is None
    bot.pinnodds_feed.get_fresh_pipeline_event.assert_not_awaited()


@pytest.mark.asyncio
async def test_outcome_without_a_fair_price_is_not_evaluated(monkeypatch):
    bot = _bot_with_verifier(VERIFIED, "enforce", monkeypatch)
    bot.mapping_pipeline.market_index.get_market_metadata.reset_mock()
    await bot._evaluate_opportunity("HOME", None, 52, 49, "Home")
    bot.mapping_pipeline.market_index.get_market_metadata.assert_not_called()
    bot.event_recorder.capture.assert_not_awaited()


@pytest.mark.asyncio
async def test_stream_plan_never_rest_verifies_sports_betfair_odds_does_not_carry(monkeypatch):
    """Stream keeps its REST allowance for /health: no REST check at submission."""
    bot = _enforcing_bot_with_real_verifier(monkeypatch)
    monkeypatch.setattr(main.Config, "PINNODDS_PLAN", "stream")
    monkeypatch.setattr(main.Config, "PINNODDS_REST_VERIFICATION_ENABLED", False)
    monkeypatch.setattr(main.Config, "PINNODDS_REST_VERIFICATION_REQUESTED", None)
    pinnacle = {**PINNACLE, "sport_id": 7}
    queued = _queued(bot)
    queued["execution_context"]["sport"] = "7"
    bot.pinnodds_feed.get_latest_pipeline_event = Mock(return_value=pinnacle)
    bot.pinnodds_feed.verify_rest_event = AsyncMock(return_value=None)
    assert await bot._validate_queued_entry(queued) != "pinnodds_rest_unavailable"
    bot.pinnodds_feed.verify_rest_event.assert_not_awaited()
