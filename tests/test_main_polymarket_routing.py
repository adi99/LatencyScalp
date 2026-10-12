"""Polymarket wiring and venue routing in the bot orchestrator."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import config
import main
from src.venues.router import VenueRoutingClient
from tests.test_main_initialization import _replace_components
from tests.test_main_orchestration import _bot

PM = "PM-asset"


def _variant(**values):
    return type("TestConfig", (config.Config,), values)


def test_polymarket_trading_settings_are_validated():
    assert _variant(POLYMARKET_TRADING_ENABLED=False, OPERATING_MODE="demo")._validate_polymarket_trading() == []
    assert _variant(POLYMARKET_TRADING_ENABLED=True, OPERATING_MODE="replay")._validate_polymarket_trading() == []
    assert _variant(POLYMARKET_TRADING_ENABLED=True, OPERATING_MODE="shadow")._validate_polymarket_trading() == []
    demo = _variant(POLYMARKET_TRADING_ENABLED=True, OPERATING_MODE="demo")._validate_polymarket_trading()
    assert any("no demo exchange" in error for error in demo)
    missing = _variant(POLYMARKET_TRADING_ENABLED=True, OPERATING_MODE="live", POLYMARKET_PRIVATE_KEY=None,
                       POLYMARKET_SESSION_KEY=None)
    assert any("needs POLYMARKET_PRIVATE_KEY or POLYMARKET_SESSION_KEY" in e
               for e in missing._validate_polymarket_trading())
    placeholder = _variant(POLYMARKET_TRADING_ENABLED=True, OPERATING_MODE="live", POLYMARKET_PRIVATE_KEY="your-key")
    assert any("placeholder" in e for e in placeholder._validate_polymarket_trading())
    errors = _variant(
        POLYMARKET_TRADING_ENABLED=True, OPERATING_MODE="live", POLYMARKET_PRIVATE_KEY="0x" + "1" * 64,
        POLYMARKET_FILL_CONFIRMATION="SOON", POLYMARKET_SETTLE_GRACE_SECONDS=0,
        POLYMARKET_SETTLEMENT_ALERT_SECONDS=float("inf"), POLYMARKET_MAX_GAME_HOURS=-1,
        POLYMARKET_MIN_DAILY_VOLUME_USD=-5,
    )._validate_polymarket_trading()
    assert len(errors) == 5


def _init(monkeypatch, *, observer=False):
    instances = _replace_components(monkeypatch)
    monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
    monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
    monkeypatch.setattr(main.Config, "OPERATING_MODE", "shadow")
    monkeypatch.setattr(main.Config, "POLYMARKET_TRADING_ENABLED", True)
    monkeypatch.setattr(main.Config, "POLYMARKET_OBSERVER_ENABLED", observer)
    return main.LatencyBot(), instances


def test_trading_wires_polymarket_into_books_index_executor_and_kill_switch(monkeypatch):
    bot, instances = _init(monkeypatch)
    assert bot.polymarket is not None and not bot.polymarket.live
    client = main.TradeExecutor.call_args.kwargs["kalshi_client"]
    assert isinstance(client, VenueRoutingClient) and client.kalshi is instances["KalshiAsyncClient"]
    assert bot.orderbook_manager is bot.polymarket.orderbook_manager
    assert bot.market_index is bot.polymarket.market_index
    assert bot.polymarket.trading.latency_tracker is bot.latency_tracker
    assert bot.mapping_pipeline.on_normalized == bot._on_normalized
    assert bot._on_polymarket_book_update in bot.polymarket.stream.books.listeners
    # Latency milestones and competing trades follow Polymarket's market channel too.
    assert bot.latency_tracker.on_polymarket_book_update in bot.polymarket.stream.books.listeners
    assert bot.latency_tracker.on_polymarket_trade in bot.polymarket.stream.books.trade_listeners
    bot.polymarket.trading._api_error("x")
    instances["KillSwitchManager"].record_api_error.assert_called_once()


def test_observer_shares_the_trading_market_data(monkeypatch):
    build = Mock(return_value=SimpleNamespace(on_normalized=Mock()))
    monkeypatch.setattr(main, "build_lag_observer", build)
    bot, _ = _init(monkeypatch, observer=True)
    catalog, stream, matcher = build.call_args.kwargs["market_data"]
    assert catalog is bot.polymarket.catalog and stream is bot.polymarket.stream and matcher is bot.polymarket.matcher


def test_normalized_events_are_bounded():
    bot = _bot()
    bot._normalized_events = main.OrderedDict()
    bot.polymarket_observer = None
    for i in range(5002):
        bot._on_normalized({}, {"event_id": str(i)})
    bot._on_normalized({}, {})
    assert len(bot._normalized_events) == 5000 and "0" not in bot._normalized_events


def test_polymarket_book_updates_wake_exits_for_indexed_markets():
    bot = _bot()
    bot._venue_market_index = SimpleNamespace(get_market_metadata=lambda t: {"ticker": t} if t == PM else None)
    bot.exit_monitor = SimpleNamespace(on_orderbook_update=Mock())
    bot._on_polymarket_book_update("asset")
    bot._on_polymarket_book_update("other")
    bot.exit_monitor.on_orderbook_update.assert_called_once_with(
        {"type": "orderbook_delta", "msg": {"market_ticker": PM}})


def test_static_risk_context_labels_polymarket_markets():
    context = main.LatencyBot._static_risk_context(
        ticker=PM, side="yes", market_metadata={"venue": "polymarket", "event_ticker": "PIN-1",
                                                "outcome_name": "Mavericks", "title": "Mavericks vs. Rockets"},
        odds_data={}, team_code="Mavericks", outcome_count=2)
    assert context["venue"] == "polymarket" and context["market_label"] == "Mavericks — Mavericks vs. Rockets"
    assert context["event_id"] == "PIN-1"


@pytest.mark.asyncio
async def test_fresh_fair_prob_by_venue():
    bot = _bot()
    assert await bot._fresh_fair_prob({}, "KX") == .7
    assert await bot._fresh_fair_prob({}, PM) is None  # no role mapped
    bot._ticker_pinnacle_role[PM] = "home"
    bot.mapping_pipeline.normalizer = SimpleNamespace(normalize=AsyncMock(return_value={"fair_home_prob": .55}))
    assert await bot._fresh_fair_prob({}, PM) == .55
    bot.mapping_pipeline.normalizer.normalize.return_value = {"fair_home_prob": 1.2}
    assert await bot._fresh_fair_prob({}, PM) is None
    bot.mapping_pipeline.normalizer.normalize.side_effect = RuntimeError("bad")
    assert await bot._fresh_fair_prob({}, PM) is None


@pytest.mark.asyncio
async def test_event_key_and_held_venues():
    bot = _bot()
    bot._ticker_pinnacle_event = {"KX-A": "ev", PM: "ev", "KX-B": "other"}
    bot.mapping_pipeline.market_index.get_market_metadata = Mock(
        side_effect=lambda t: {"event_ticker": "KXEV"} if t == "KX-A" else {})
    assert bot._cross_venue_event_key("ev") == "KXEV"
    assert bot._cross_venue_event_key("other") == "PIN-other"
    bot.position_manager = SimpleNamespace(
        get_all_positions=AsyncMock(return_value=[{"ticker": PM}, {"ticker": "KX-B"}]),
        get_pending_orders=AsyncMock(return_value=[{"ticker": "KX-A"}]),
    )
    assert await bot._event_venues("ev") == {"kalshi", "polymarket"}
    assert await bot._event_venues(None) == set()


def _venue(match_result, *, register=PM):
    outcome = SimpleNamespace(name="Mavericks")
    match = SimpleNamespace(game="game", outcomes={"home": outcome, "away": SimpleNamespace(name="Rockets")})
    return SimpleNamespace(
        matcher=SimpleNamespace(match=Mock(return_value=(match, "matched") if match_result else (None, "no_match"))),
        register=AsyncMock(return_value=register),
    )


ODDS = {"id": "ev"}


@pytest.mark.asyncio
async def test_polymarket_candidate_paths():
    bot = _bot()
    bot._normalized_events = {"ev": {"event_id": "ev", "fair_home_prob": .6, "fair_away_prob": .4}}
    bot.polymarket = None
    assert await bot._polymarket_candidate(ODDS, "home") is None
    bot.polymarket = _venue(True)
    assert await bot._polymarket_candidate({"id": "missing"}, "home") is None
    bot.polymarket = _venue(False)
    bot._capture_rejection = AsyncMock()
    assert await bot._polymarket_candidate(ODDS, "home") is None
    assert bot._capture_rejection.call_args.args[0] == "polymarket_no_match"
    bot.polymarket = _venue(True)
    bot._validate_entry_orderbook = Mock(return_value=False)
    assert await bot._polymarket_candidate(ODDS, "home") is None
    assert bot._capture_rejection.call_args.args[0] == "polymarket_orderbook_validation"
    assert bot._ticker_pinnacle_event[PM] == "ev" and bot._ticker_pinnacle_role[PM] == "home"
    bot._validate_entry_orderbook = Mock(return_value=True)
    bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(40, None))
    assert await bot._polymarket_candidate(ODDS, "home") is None
    assert bot._capture_rejection.call_args.args[0] == "polymarket_orderbook_missing_prices"
    bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(40, 45))
    candidate = await bot._polymarket_candidate(ODDS, "away")
    assert candidate["ticker"] == PM and candidate["fair_prob"] == .4 and not candidate["is_home"]
    assert candidate["team_name"] == "Rockets" and candidate["outcome_count"] == 2
    bot.polymarket.register.assert_awaited_with("game", bot.polymarket.matcher.match.return_value[0].outcomes["away"],
                                                event_ticker="PIN-ev")


KALSHI = dict(ticker="KX", fair_prob=.6, kalshi_yes_ask=45, kalshi_yes_bid=44)
POLY = dict(ticker=PM, fair_prob=.6, kalshi_yes_ask=40, kalshi_yes_bid=39)


@pytest.mark.asyncio
@pytest.mark.parametrize("candidate,held,edges,expected", [
    (None, set(), {}, "KX"),
    (POLY, {"kalshi"}, {"KX": .01, PM: .2}, "KX"),
    (POLY, {"polymarket"}, {"KX": .2, PM: .01}, PM),
    (POLY, set(), {"KX": .05, PM: .1}, PM),
    (POLY, set(), {"KX": None, PM: .1}, PM),
    (POLY, set(), {"KX": .1, PM: .1}, "KX"),
    (POLY, set(), {"KX": .1, PM: None}, "KX"),
])
async def test_routing_picks_one_venue(candidate, held, edges, expected):
    bot = _bot()
    bot._polymarket_candidate = AsyncMock(return_value=candidate)
    bot._event_venues = AsyncMock(return_value=held)
    bot._candidate_edge = lambda c: edges.get(c["ticker"])
    bot._evaluate_opportunity = AsyncMock()
    bot._capture_strategy_evaluation = AsyncMock()
    routed = set()
    await bot._evaluate_routed("home", routed, ODDS, KALSHI)
    assert routed == {"home"}
    assert bot._evaluate_opportunity.call_args.kwargs["ticker"] == expected
    if candidate:
        recorded = bot._capture_strategy_evaluation.call_args.args[0]
        assert recorded["venue"] == ("polymarket" if expected == PM else "kalshi")


def test_candidate_edge_uses_fee_adjusted_exit_edge():
    bot = _bot()
    bot._fee_adjusted_exit_edge = Mock(return_value=(.1, 50, .08))
    assert bot._candidate_edge(KALSHI) == .08
    bot._fee_adjusted_exit_edge.assert_called_once_with(.6, 45, 44, "yes", ticker="KX")


@pytest.mark.asyncio
async def test_polymarket_only_evaluation():
    bot = _bot()
    bot.polymarket = None
    await bot._evaluate_polymarket_only(ODDS, set())
    bot.polymarket = object()
    bot._polymarket_candidate = AsyncMock(side_effect=[None, POLY, POLY])
    bot._event_venues = AsyncMock(side_effect=[{"kalshi"}, set()])
    bot._capture_rejection = AsyncMock()
    bot._evaluate_opportunity = AsyncMock()
    await bot._evaluate_polymarket_only(ODDS, {"home"})  # away: no candidate
    await bot._evaluate_polymarket_only(ODDS, {"home"})  # away: game held on Kalshi
    assert bot._capture_rejection.call_args.args[0] == "game_held_on_kalshi"
    await bot._evaluate_polymarket_only(ODDS, {"home"})
    bot._evaluate_opportunity.assert_awaited_once_with(**POLY)


@pytest.mark.asyncio
async def test_alert_handler_contains_polymarket_failures():
    bot = _bot()
    bot.polymarket = object()
    bot.mapping_pipeline.process = AsyncMock(return_value=None)
    bot._evaluate_polymarket_only = AsyncMock(side_effect=RuntimeError("boom"))
    await bot.handle_odds_update({"id": "ev", "home": "A", "away": "B"})
    bot._evaluate_polymarket_only.assert_awaited_once()


@pytest.mark.asyncio
async def test_run_starts_and_shutdown_stops_polymarket(monkeypatch):
    bot = _bot()
    bot.polymarket = SimpleNamespace(start=AsyncMock(), stop=AsyncMock())
    bot.mapping_pipeline.sportsmeld_client = SimpleNamespace(close=AsyncMock())
    bot.load_kalshi_markets = AsyncMock()
    for loop in ("_cache_cleanup_loop", "_stats_logging_loop", "_kill_switch_loop",
                 "_restore_exit_monitor_state"):
        setattr(bot, loop, AsyncMock())
    monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "standby")
    await bot.run()
    await asyncio.sleep(0)
    bot.polymarket.start.assert_awaited_once()
    bot.polymarket.stop.assert_awaited_once()
    # The shared SportsMeld client is closed even though the Kalshi pipeline never started.
    bot.mapping_pipeline.sportsmeld_client.close.assert_awaited_once()
