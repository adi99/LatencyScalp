"""An alert that found its game pending in SportsMeld is evaluated the moment the match lands."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import main
from src.matching.sportsmeld_matcher import MATCHED, PENDING
from tests.test_main_orchestration import _bot
from tests.test_sportsmeld_matcher import make_matcher, normalized


# --- the matcher announces each match ------------------------------------------------

@pytest.mark.asyncio
async def test_listeners_hear_each_resolved_event_once_and_failures_are_contained():
    matcher, client, _, _ = make_matcher()
    heard = []
    matcher.on_resolved(heard.append)
    matcher.on_resolved(Mock(side_effect=RuntimeError("listener")))  # logged, never raised
    assert matcher.lookup(normalized())[0] == PENDING
    await matcher.resolve_pending_once()
    assert heard == ["1"] and matcher.lookup(normalized())[0] == MATCHED

    matcher.lookup(normalized("2", home="Nobody", away="Else"))  # SportsMeld finds no game
    await matcher.resolve_pending_once()
    assert heard == ["1"]  # only matches are announced


@pytest.mark.asyncio
async def test_the_polymarket_matcher_forwards_resolutions():
    from tests.test_polymarket_sportsmeld_matching import catalog_of, matcher_for
    from tests.test_polymarket_observer import two_way
    from tests.test_polymarket_sportsmeld_matching import normalized as pm_event

    matcher, _ = matcher_for(catalog_of([two_way()]))
    heard = []
    matcher.on_resolved(heard.append)
    matcher.match(pm_event())
    await matcher.sportsmeld.resolve_pending_once()
    assert heard == ["p1"]


# --- the engine remembers pending alerts and evaluates them on the answer ---------------

ALERT = {"id": "e1", "home": "Home", "away": "Away"}


def _engine():
    bot = _bot()
    bot.running = True
    return bot


def test_pending_alerts_are_kept_per_game_and_venue_and_bounded(monkeypatch):
    bot = _engine()
    bot._remember_pending_alert("kalshi", {"home": "no id"})  # nothing to key it by
    assert not bot._pending_alerts
    bot._remember_pending_alert("kalshi", ALERT)
    newer = {**ALERT, "seq": 2}
    bot._remember_pending_alert("kalshi", newer)  # the newest alert replaces the older one
    bot._remember_pending_alert("polymarket", ALERT)
    assert bot._pending_alerts == {("kalshi", "e1"): newer, ("polymarket", "e1"): ALERT}

    monkeypatch.setattr(main, "MAX_PENDING_ALERTS", 2)
    bot._remember_pending_alert("kalshi", {"id": "e2"})
    assert list(bot._pending_alerts) == [("polymarket", "e1"), ("kalshi", "e2")]  # oldest evicted

    bot._forget_pending_alerts({"id": "e2"})
    bot._forget_pending_alerts({"home": "no id"})
    assert list(bot._pending_alerts) == [("polymarket", "e1")]


@pytest.mark.asyncio
async def test_a_new_alert_supersedes_the_pending_one_and_is_evaluated():
    bot = _engine()
    bot._remember_pending_alert("kalshi", ALERT)
    bot._evaluate_alert = AsyncMock()
    await bot.handle_odds_update({**ALERT, "seq": 2})
    assert not bot._pending_alerts  # the new alert is evaluated (and re-queued if still pending)
    assert bot._evaluate_alert.await_args.args[0]["seq"] == 2


@pytest.mark.asyncio
async def test_the_kalshi_pending_branch_remembers_the_alert(monkeypatch):
    bot = _engine()
    bot.circuit_breaker.call.return_value = None
    bot.mapping_pipeline.is_match_pending.return_value = True
    bot._capture_rejection = AsyncMock()
    await bot.handle_odds_update(ALERT)
    assert ("kalshi", "e1") in bot._pending_alerts


@pytest.mark.asyncio
async def test_the_polymarket_pending_branch_remembers_the_alert():
    bot = _engine()
    bot._normalized_events = {"e1": {"event_id": "e1", "fair_home_prob": .6, "fair_away_prob": .4}}
    bot.polymarket = SimpleNamespace(matcher=SimpleNamespace(match=Mock(return_value=(None, "pending"))))
    bot._capture_rejection = AsyncMock()
    assert await bot._polymarket_candidate(ALERT, "home") is None
    assert ("polymarket", "e1") in bot._pending_alerts
    bot._capture_rejection.assert_awaited_with("polymarket_pending", event_id="e1", role="home")


@pytest.mark.asyncio
@pytest.mark.parametrize("venue", ["kalshi", "polymarket"])
async def test_the_answer_evaluates_the_pending_alert_on_that_venue_only(venue):
    bot = _engine()
    bot._remember_pending_alert(venue, ALERT)
    bot._evaluate_alert = AsyncMock()
    bot._on_match_resolved(venue, "e1")
    await asyncio.gather(*list(bot._reevaluation_tasks))
    bot._evaluate_alert.assert_awaited_once()
    evaluated = bot._evaluate_alert.await_args
    assert evaluated.kwargs == {"only_venue": venue}
    # The alert waited for this match, so it carries when the match landed.
    matched_at = evaluated.args[0].pop("_market_matched_at")
    assert isinstance(matched_at, float) and evaluated.args[0] == ALERT
    assert not bot._pending_alerts and not bot._reevaluation_tasks
    capture = bot.event_recorder.capture.await_args
    assert capture.args[0] == "match_resolved_reevaluation" and capture.kwargs["payload"]["venue"] == venue


def test_answers_with_nothing_pending_or_after_shutdown_do_nothing():
    bot = _engine()
    bot._on_match_resolved("kalshi", "e1")  # nothing pending for it
    bot._remember_pending_alert("kalshi", ALERT)
    bot.running = False
    bot._on_match_resolved("kalshi", "e1")
    assert not bot._reevaluation_tasks and not bot._pending_alerts


@pytest.mark.asyncio
async def test_a_kalshi_reevaluation_skips_the_polymarket_pass_and_vice_versa():
    bot = _engine()
    bot.polymarket = SimpleNamespace()
    bot._evaluate_polymarket_only = AsyncMock()
    bot.circuit_breaker.call.return_value = None
    bot.mapping_pipeline.is_match_pending.return_value = False
    bot._capture_rejection = AsyncMock()

    await bot._evaluate_alert(ALERT, only_venue="kalshi")
    bot.circuit_breaker.call.assert_awaited_once()  # the Kalshi path ran
    bot._evaluate_polymarket_only.assert_not_awaited()

    bot.circuit_breaker.call.reset_mock()
    await bot._evaluate_alert(ALERT, only_venue="polymarket")
    bot.circuit_breaker.call.assert_not_awaited()  # Kalshi already decided on this alert
    bot._evaluate_polymarket_only.assert_awaited_once_with(ALERT, set())


@pytest.mark.asyncio
async def test_shutdown_cancels_reevaluations_in_flight(monkeypatch):
    bot = _bot()
    blocker = asyncio.Event()

    async def slow():
        await blocker.wait()

    task = asyncio.create_task(slow())
    bot._reevaluation_tasks = {task}
    bot.load_kalshi_markets = AsyncMock()
    for name in ("_cache_cleanup_loop", "_stats_logging_loop", "_kill_switch_loop", "_restore_exit_monitor_state"):
        setattr(bot, name, AsyncMock())
    monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "standby")
    # Standby stays alive until shutdown is requested (covered by
    # test_a_standby_opens_no_drop_stream_and_spends_no_rest_budget); this
    # test exercises startup and cleanup, not that wait.
    bot._wait_for_shutdown = AsyncMock()
    await bot.run()
    assert task.cancelled()


# --- wiring ---------------------------------------------------------------------------

def test_engine_listens_for_matches_on_both_venues(monkeypatch):
    from tests.test_main_polymarket_routing import _init

    bot, instances = _init(monkeypatch)
    kalshi_listener = instances["MarketMappingPipeline"].matcher.on_resolved.call_args.args[0]
    bot._on_match_resolved = Mock()
    kalshi_listener("e1")
    bot._on_match_resolved.assert_called_with("kalshi", "e1")
    assert bot.polymarket.matcher.sportsmeld._resolution_listeners  # Polymarket's matcher too
    bot.polymarket.matcher.sportsmeld._resolution_listeners[0]("e2")
    bot._on_match_resolved.assert_called_with("polymarket", "e2")


def test_replay_mode_keeps_its_recorded_decisions(monkeypatch):
    from tests.test_main_initialization import _replace_components

    instances = _replace_components(monkeypatch)
    monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
    monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
    monkeypatch.setattr(main.Config, "OPERATING_MODE", "replay")
    main.LatencyBot()
    instances["MarketMappingPipeline"].matcher.on_resolved.assert_not_called()


@pytest.mark.asyncio
async def test_evaluations_record_operating_mode_and_the_alerts_sport():
    bot = _engine()

    async def evaluate(odds_data, *, only_venue=None):
        await bot._capture_rejection("edge_below_threshold", ticker="T")
    bot._evaluate_alert_venues = evaluate
    await bot._evaluate_alert({**ALERT, "sport_id": 3})
    recorded = bot.event_recorder.capture.await_args.kwargs["normalized"]
    assert recorded["sport"] == "basketball"
    assert recorded["operating_mode"] == main.Config.OPERATING_MODE
    # The sport is scoped to that alert's evaluation.
    await bot._capture_rejection("outside_an_alert")
    assert bot.event_recorder.capture.await_args.kwargs["normalized"]["sport"] is None
