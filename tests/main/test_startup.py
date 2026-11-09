"""LatencyBot construction, configuration paths and component wiring."""
import asyncio
import json
import uuid
from types import SimpleNamespace
from unittest.mock import MagicMock, AsyncMock, Mock

import pytest

import config
import main
from config import Config
from scripts import polymarket_lag_report as report
from src.venues import BookTop
from tests.factories import make_bot
from tests.sportsmeld_fakes import pinnodds_message
from tests.dashboard.product_helpers import bot_and_request
from tests.main.orchestration_helpers import _bot
from tests.matching.pipeline_helpers import pipeline, ready  # noqa: F401  (fixtures)
from tests.main.startup_helpers import TIMING, _queued, _replace_components, _tracker


class TestMainInitialization:
    def test_latency_bot_initializes_all_production_components(self, monkeypatch):
        instances = _replace_components(monkeypatch)
        monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
        monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
        monkeypatch.setattr(main.Config, "SELECTIVE_EXECUTION", True)
        monkeypatch.setattr(main.Config, "CONTROL_PLANE_ENABLED", True)
        monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "writer")
        monkeypatch.setattr(main.Config, "OPERATING_MODE", "live")
        monkeypatch.setattr(main.Config, "SUBMISSIONS_ENABLED", True)
        monkeypatch.setattr(main.Config, "WRITER_LEASE_KEY", "scope")
        monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "enforce")
        monkeypatch.setattr(main.Config, "SPORTS_TO_MONITOR", ["tennis", "ice_hockey", "rugby"])

        bot = main.LatencyBot()

        assert bot.betfair_odds_feed is instances["BetfairOddsFeed"]
        assert main.BetfairOddsFeed.call_args.kwargs["sports"] == ["tennis", "ice hockey"]
        assert bot.betfair_odds_verifier is instances["BetfairOddsVerifier"]
        assert main.BetfairOddsVerifier.call_args.args == (instances["BetfairOddsFeed"],)
        assert bot.writer_lease is instances["DatabaseLeaderLease"]
        assert bot.opportunity_scorer is instances["OpportunityScorer"]
        assert bot.control_plane is instances["ControlPlaneServer"]
        assert bot.exchange_lifecycle is instances["ExchangeLifecycleSupervisor"]
        assert bot.running is False
        instances["KalshiAsyncClient"].on_api_error.assert_called_once()
        instances["KalshiAsyncClient"].on_orderbook_update.assert_any_call(
            instances["PositionExitMonitor"].on_orderbook_update
        )
        instances["KalshiAsyncClient"].on_orderbook_update.assert_any_call(
            bot.latency_tracker.on_orderbook_update
        )
        instances["TradeExecutor"].on_fill_mismatch.assert_called_once()

    def test_latency_bot_initializes_standby_without_optional_components(self, monkeypatch):
        _replace_components(monkeypatch)
        monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
        monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
        monkeypatch.setattr(main.Config, "SELECTIVE_EXECUTION", False)
        monkeypatch.setattr(main.Config, "CONTROL_PLANE_ENABLED", False)
        monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "standby")
        monkeypatch.setattr(main.Config, "OPERATING_MODE", "shadow")
        monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")

        bot = main.LatencyBot()

        assert bot.betfair_odds_verifier is None and bot.betfair_odds_feed is None
        assert bot.writer_lease is None
        assert bot.opportunity_scorer is None
        assert bot.control_plane is None

    def test_latency_bot_passes_configured_devig_method_to_pipeline(self, monkeypatch):
        _replace_components(monkeypatch)
        monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
        monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
        monkeypatch.setattr(main.Config, "DEVIG_METHOD", "power")
        monkeypatch.setattr(main.Config, "DEVIG_METHOD_THREE_WAY", "multiplicative")

        main.LatencyBot()

        pipeline_config = main.MarketMappingPipeline.call_args.kwargs["config"]
        assert pipeline_config.devig_method == "power"
        assert pipeline_config.devig_method_three_way == "multiplicative"

    def test_latency_bot_exits_on_invalid_configuration(self, monkeypatch):
        monkeypatch.setattr(
            main.Config, "validate", classmethod(lambda cls: ["first error", "second error"])
        )
        with pytest.raises(SystemExit) as exc_info:
            main.LatencyBot()
        assert exc_info.value.code == 1

    @pytest.mark.parametrize("key,enabled", [("offline-betfair", False), (None, True)])
    def test_betfair_key_selects_pinnodds_rest_policy(self, monkeypatch, key, enabled):
        _replace_components(monkeypatch)
        monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
        monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
        monkeypatch.setattr(main.Config, "BETFAIR_ODDS_API_KEY", key)
        monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "enforce" if key else "off")
        # Per-event snapshots exist only on Pro + SSE and Scale (Stream uses live boards).
        monkeypatch.setattr(main.Config, "PINNODDS_PLAN", "pro_sse")
        bot = main.LatencyBot()
        assert main.PinnoddsSSEClient.call_args.kwargs["rest_snapshots_enabled"] is enabled
        assert main.PinnoddsSSEClient.call_args.kwargs["outcome_count_provider"] == bot._event_outcome_count
        # Rugby (7) and volleyball (14) keep Pinnodds REST structure: betfair-odds has no data for them.
        assert main.PinnoddsSSEClient.call_args.kwargs["rest_snapshot_sport_ids"] == [7, 14]


# --- main.py: operator commands ---------------------------------------------

def _commandable_bot(monkeypatch):
    bot, request, position, book = bot_and_request(monkeypatch)
    # tests/test_kalshi_urls.py reloads the config module, so config.Config
    # may no longer be the class main.py reads; patch the one in use.
    monkeypatch.setattr(main.Config, "OPERATING_MODE", "live")
    monkeypatch.setattr(main.Config, "SUBMISSIONS_ENABLED", True)
    recorded = []
    monkeypatch.setattr("src.dashboard.diagnostics.record_stop", recorded.append)
    bot.request_shutdown = MagicMock()
    return bot, request, position, recorded


class TestOperatorAndConfigPaths:
    """Operator controls, supervised startup and dashboard credential overrides.

These paths must be exercised explicitly: a developer machine with a saved
dashboard configuration covers some of them incidentally, while CI has none."""

    # --- config.py: supervisor token and dashboard credential overrides ---------

    def test_supervised_engine_takes_control_token_from_supervisor(self, monkeypatch):
        monkeypatch.setenv("LATENCYSCALP_PROCESS_INSTANCE", "run-1")
        monkeypatch.setenv("CONTROL_PLANE_TOKEN", "from-supervisor")
        monkeypatch.setattr(config, "_dashboard_credentials", {"CONTROL_PLANE_TOKEN": "from-dashboard"})
        assert config._secret_value("CONTROL_PLANE_TOKEN") == "from-supervisor"

    def test_dashboard_credentials_override_secret_provider(self, monkeypatch):
        monkeypatch.delenv("LATENCYSCALP_PROCESS_INSTANCE", raising=False)
        monkeypatch.setattr(config, "_dashboard_credentials", {
            "PINNODDS_API_KEY": "dashboard-key",
            "KALSHI_PRIVATE_KEY_PATH": "data/private-keys/kalshi.pem",
        })
        assert config._secret_value("PINNODDS_API_KEY", "default") == "dashboard-key"
        assert config._secret_file("KALSHI_PRIVATE_KEY_PATH") == "data/private-keys/kalshi.pem"

    @pytest.mark.parametrize("setting,value,message", [
        ("PENDING_EXIT_STALE_SECONDS", 0.0, "PENDING_EXIT_STALE_SECONDS must be positive"),
        ("STALE_EXIT_BID_MAX_AGE_SECONDS", 0.0, "STALE_EXIT_BID_MAX_AGE_SECONDS must be finite"),
        ("STALE_EXIT_BID_MAX_AGE_SECONDS", float("inf"), "STALE_EXIT_BID_MAX_AGE_SECONDS must be finite"),
        ("MAX_PINNACLE_OVERROUND", 0.95, "Pinnacle overround bounds"),
        ("MIN_PINNACLE_OVERROUND", 1.05, "Pinnacle overround bounds"),
        ("MIN_PINNACLE_OVERROUND", 0.0, "Pinnacle overround bounds"),
    ])
    def test_invalid_safety_settings_fail_validation(self, monkeypatch, setting, value, message):
        monkeypatch.setattr(Config, setting, value)
        assert any(message in error for error in Config.validate())

    # --- main.py: supervised startup --------------------------------------------

    def test_supervised_startup_reports_configuration_errors(self, monkeypatch):
        monkeypatch.setenv("LATENCYSCALP_PROCESS_INSTANCE", "run-1")
        monkeypatch.delenv("LATENCYSCALP_STARTUP_ERRORS", raising=False)
        monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: ["bad edge", "bad key"]))
        with pytest.raises(SystemExit):
            main.LatencyBot()
        assert json.loads(main.os.environ["LATENCYSCALP_STARTUP_ERRORS"]) == ["bad edge", "bad key"]

    @pytest.mark.parametrize("revision,start_paused,paused", [
        ("", None, False),
        ("", "true", True),
        ("rev-7", None, True),
    ])
    def test_dashboard_starts_engine_with_entries_paused(self, monkeypatch, revision, start_paused, paused):
        instances = _replace_components(monkeypatch)
        monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
        monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
        monkeypatch.setattr(main.Config, "DASHBOARD_REVISION", revision, raising=False)
        if start_paused is None:
            monkeypatch.delenv("DASHBOARD_START_PAUSED", raising=False)
        else:
            monkeypatch.setenv("DASHBOARD_START_PAUSED", start_paused)
        main.LatencyBot()
        pause = instances["ExchangeLifecycleSupervisor"].machine.pause
        assert pause.called == paused
        if paused:
            pause.assert_called_once_with("operator_pause")

    def test_operator_shutdown_records_reason_and_requests_shutdown(self, monkeypatch):
        bot, _, _, recorded = _commandable_bot(monkeypatch)
        assert bot._operator_shutdown()["state"] == "requested"
        assert recorded == ["Safe shutdown requested by the operator."]
        bot.request_shutdown.assert_called_once_with()

    def test_operator_emergency_exit_flags_monitor_and_requests_shutdown(self, monkeypatch):
        bot, _, _, recorded = _commandable_bot(monkeypatch)
        assert bot._operator_emergency_exit()["state"] == "requested"
        assert recorded == ["Emergency exit requested by the operator."]
        assert bot.exit_monitor.emergency_requested is True
        bot.request_shutdown.assert_called_once_with()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("change,message", [
        ("not_a_dict", "Invalid position exit request"),
        ("extra_field", "Invalid position exit request"),
        ("non_string", "Invalid position exit request"),
        ("bad_uuid", "Invalid exit request ID"),
        ("non_canonical_uuid", "Invalid exit request ID"),
    ])
    async def test_malformed_operator_exit_request_is_rejected(self, monkeypatch, change, message):
        bot, request, _, _ = _commandable_bot(monkeypatch)
        changed = {
            "not_a_dict": lambda: ["not", "a", "dict"],
            "extra_field": lambda: {**request, "extra": "x"},
            "non_string": lambda: {**request, "ticker": 7},
            "bad_uuid": lambda: {**request, "id": "not-a-uuid"},
            "non_canonical_uuid": lambda: {**request, "id": request["id"].upper()},
        }[change]()
        with pytest.raises(RuntimeError, match=message):
            await bot._operator_exit_position(changed)
        assert not bot.exit_monitor.operator_exit_positions

    @pytest.mark.asyncio
    async def test_operator_exit_needs_an_engine_that_can_submit(self, monkeypatch):
        bot, request, _, _ = _commandable_bot(monkeypatch)
        monkeypatch.setattr(main.Config, "SUBMISSIONS_ENABLED", False)
        monkeypatch.setattr(main.Config, "PAPER_TRADING", False)  # record-only shadow or replay
        with pytest.raises(RuntimeError, match="cannot submit orders"):
            await bot._operator_exit_position(request)
        # Shadow paper trading exits through its paper exchange like live.
        monkeypatch.setattr(main.Config, "PAPER_TRADING", True)
        try:
            await bot._operator_exit_position(request)
        except RuntimeError as error:
            assert "cannot submit orders" not in str(error)

    @pytest.mark.asyncio
    async def test_operator_exit_id_cannot_be_reused_for_another_position(self, monkeypatch):
        bot, request, _, _ = _commandable_bot(monkeypatch)
        await bot._operator_exit_position(request)
        with pytest.raises(RuntimeError, match="already belongs to another position"):
            await bot._operator_exit_position({**request, "ticker": "OTHER"})

    @pytest.mark.asyncio
    async def test_operator_exit_requests_are_capped(self, monkeypatch):
        bot, request, _, _ = _commandable_bot(monkeypatch)
        await bot._operator_exit_position(request)  # Creates the request registry
        bot._position_exit_requests.update({str(uuid.uuid4()): {} for _ in range(10000)})
        with pytest.raises(RuntimeError, match="capacity reached"):
            await bot._operator_exit_position({**request, "id": str(uuid.uuid4())})

    @pytest.mark.asyncio
    @pytest.mark.parametrize("registers", [True, False])
    async def test_operator_exit_registers_unmonitored_position(self, monkeypatch, registers):
        bot, request, _, _ = _commandable_bot(monkeypatch)
        bot.exit_monitor.position_targets.clear()
        bot.exit_monitor.register_reconciled_position = MagicMock(return_value=registers)
        if registers:
            assert (await bot._operator_exit_position(request))["state"] == "accepted"
            assert bot.exit_monitor.operator_exit_positions == {"TEST:yes"}
        else:
            with pytest.raises(RuntimeError, match="cannot be registered"):
                await bot._operator_exit_position(request)
            assert not bot.exit_monitor.operator_exit_positions

    # --- main.py: dashboard position marks --------------------------------------

    def test_position_without_a_bid_gets_no_mark(self):
        bot = make_bot()
        bot.orderbook_manager = MagicMock()
        bot.orderbook_manager.is_ready.return_value = True
        bot.orderbook_manager.is_stale.return_value = False
        bot.orderbook_manager.get_best_bid.side_effect = lambda ticker, side: None if ticker == "NOBID" else 42
        bot.fee_calculator = MagicMock()
        bot.fee_calculator.calculate_one_way_fees.return_value = 0.02
        marks = bot._monitoring_marks([
            {"ticker": "NOBID", "side": "yes", "size": 3},
            {"ticker": "BID", "side": "yes", "size": 3},
        ])
        assert set(marks) == {"BID:yes"}
        assert marks["BID:yes"]["bid_cents"] == 42


def _variant(**values):
    return type("TestConfig", (config.Config,), values)


# --------------------------------------------------------------------------- report
def _observation(tradeable=True, survived=False, kalshi=True):
    home = {
        "samples": [{"ready": True, "edge": 0.08}], "seconds_delay": 1, "first_ask_change_ms": 400,
        "tradeable_at_receipt": tradeable, "gap_closed_ms": 900 if tradeable else None,
        "survived_delay": survived if tradeable else None,
    }
    if kalshi:
        home["kalshi"] = {"tradeable_at_receipt": True}
    away = {"samples": [{"ready": False, "edge": None}], "seconds_delay": 1, "tradeable_at_receipt": False}
    return {"type": "observation", "sport": "basketball", "outcomes": {"home": home, "away": away}}


class TestPolymarketIntegration:
    """Polymarket observer wiring: config, pipeline hook, bot lifecycle, report."""

    def test_polymarket_settings_are_validated_only_when_enabled(self):
        assert _variant(POLYMARKET_OBSERVER_ENABLED=False, POLYMARKET_TRADING_ENABLED=False,
                        POLYMARKET_GAMMA_URL="ftp://x")._validate_polymarket_observer() == []
        assert _variant(POLYMARKET_OBSERVER_ENABLED=True)._validate_polymarket_observer() == []
        errors = _variant(
            POLYMARKET_OBSERVER_ENABLED=True, POLYMARKET_GAMMA_URL="http://x", POLYMARKET_MARKET_WS_URL="https://x",
            POLYMARKET_OBSERVER_WINDOW_SECONDS=0, POLYMARKET_OBSERVER_REFERENCE_SIZE=0,
            POLYMARKET_CATALOG_REFRESH_SECONDS=5,
        )._validate_polymarket_observer()
        assert len(errors) == 5
        assert any("POLYMARKET_GAMMA_URL" in error for error in errors)
        invalid = _variant(POLYMARKET_OBSERVER_ENABLED=True, POLYMARKET_OBSERVER_WINDOW_SECONDS=301)
        assert any("POLYMARKET_OBSERVER_WINDOW_SECONDS" in error for error in invalid.validate())

    def test_print_config_reports_the_observer(self, capsys):
        _variant(POLYMARKET_OBSERVER_ENABLED=True).print_config()
        assert "Polymarket Lag Observer: on" in capsys.readouterr().out

    @pytest.mark.asyncio
    async def test_pipeline_reports_every_normalized_alert_and_contains_failures(self, ready):  # noqa: F811
        seen = []
        ready.on_normalized = lambda event, normalized: seen.append((event["id"], normalized["fair_home_prob"]))
        message = pinnodds_message()
        assert await ready.process(message) is None  # not yet mapped to Kalshi, still observed
        assert seen and seen[0][0] == message["id"]
        ready.on_normalized = Mock(side_effect=RuntimeError("observer"))
        await ready.process(message)
        ready.on_normalized.assert_called_once()

    @pytest.mark.parametrize("enabled,mode,wired", [(True, "shadow", True), (True, "replay", False), (False, "live", False)])
    def test_bot_wires_observer_only_when_enabled(self, monkeypatch, enabled, mode, wired):
        _replace_components(monkeypatch)
        monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
        monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
        monkeypatch.setattr(main.Config, "OPERATING_MODE", mode)
        monkeypatch.setattr(main.Config, "POLYMARKET_OBSERVER_ENABLED", enabled)
        monkeypatch.setattr(main.Config, "KALSHI_TRADING_ENABLED", True)
        sportsmeld = Mock()
        observer = SimpleNamespace(on_normalized=Mock(), matcher=SimpleNamespace(sportsmeld=sportsmeld))
        build = Mock(return_value=observer)
        monkeypatch.setattr(main, "build_lag_observer", build)
        bot = main.LatencyBot()
        assert isinstance(bot.kalshi_venue, main.KalshiVenue)
        assert bot.kalshi_venue.books is bot.orderbook_manager
        assert bot.kalshi_venue.fees is bot.fee_calculator
        assert (bot.polymarket_observer is observer) is wired
        if wired:
            assert build.call_args.kwargs["kalshi_quote"] == bot._kalshi_quote
            assert bot.mapping_pipeline.on_normalized == bot._on_normalized
            bot._on_normalized({"id": "e"}, {"event_id": "e"})
            observer.on_normalized.assert_called_once_with({"id": "e"}, {"event_id": "e"})
            assert bot._normalized_events["e"] == {"event_id": "e"}
            # With Kalshi also trading, one SportsMeld loop drives both venues' matchers.
            assert bot.sportsmeld_resolver._matchers == [bot.mapping_pipeline.matcher, sportsmeld]
            sportsmeld.drive_externally.assert_called_once()

    def test_kalshi_quote_finds_the_mapped_ticker_for_a_role(self, monkeypatch):
        bot = _bot()
        monkeypatch.setattr(main.Config, "POLYMARKET_OBSERVER_REFERENCE_SIZE", 10)
        bot._ticker_pinnacle_event = {"AWAY": "ev", "HOME": "ev", "OTHER": "ev2"}
        bot._ticker_pinnacle_role = {"AWAY": "away", "HOME": "home", "OTHER": "home"}
        bot.kalshi_venue = SimpleNamespace(
            book_top=Mock(return_value=BookTop(bid=0.4, ask=0.45, ready=True)),
            order_fee=Mock(return_value=0.2),
        )
        ticker, top, fee = bot._kalshi_quote("ev", "home")
        assert ticker == "HOME" and top.ask == 0.45
        assert fee(0.45) == pytest.approx(0.02)
        bot.kalshi_venue.order_fee.assert_called_once_with("HOME", 0.45, 10)
        assert bot._kalshi_quote("ev", "draw") is None

    @pytest.mark.asyncio
    async def test_run_starts_and_shutdown_stops_the_observer(self, monkeypatch):
        bot = _bot()
        bot.polymarket_observer = SimpleNamespace(start=AsyncMock(), stop=AsyncMock())
        bot.load_kalshi_markets = AsyncMock()
        for loop in ("_cache_cleanup_loop", "_stats_logging_loop", "_kill_switch_loop",
                     "_restore_exit_monitor_state"):
            setattr(bot, loop, AsyncMock())
        monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "standby")
        # Standby stays alive until shutdown is requested (covered by
        # test_a_standby_opens_no_drop_stream_and_spends_no_rest_budget); this
        # test exercises startup and cleanup, not that wait.
        bot._wait_for_shutdown = AsyncMock()
        await bot.run()
        await asyncio.sleep(0)
        bot.polymarket_observer.start.assert_awaited_once()
        bot.polymarket_observer.stop.assert_awaited_once()

    def test_report_summarizes_observations(self, tmp_path, capsys):
        path = tmp_path / "obs.jsonl"
        lines = [json.dumps(_observation()), json.dumps(_observation(survived=True, kalshi=False)), "", "not json",
                 json.dumps({"type": "other"}),
                 json.dumps({"type": "stats", "alerts": 10, "matched": 2, "no_match": 8})]
        path.write_text("\n".join(lines) + "\n")
        summary = report.summarize(report.read_records(path))
        assert summary["observations"] == 2 and summary["outcomes"] == 4
        assert summary["tradeable_at_receipt"] == 2 and summary["survived_delay"] == 1
        assert summary["gap_closed_ms"][50] == 900 and summary["kalshi_tradeable"] == 1
        assert summary["both_tradeable"] == 1
        text = report.render(summary)
        assert "Matched to Polymarket:    2/10 (20.0%)" in text
        assert "Survived sports delay:    1/2 (50.0%)" in text
        assert "Tradeable on Kalshi" in text
        assert report.main([str(path)]) == 0
        assert "Polymarket lag observation" in capsys.readouterr().out
        assert report.main([str(path), "--json"]) == 0
        assert json.loads(capsys.readouterr().out)["observations"] == 2

    def test_report_handles_missing_file_and_no_opportunities(self, tmp_path, capsys):
        assert report.main([str(tmp_path / "missing.jsonl")]) == 1
        assert "POLYMARKET_OBSERVER_ENABLED" in capsys.readouterr().err
        summary = report.summarize([_observation(tradeable=False, kalshi=False)])
        text = report.render(summary)
        assert "No Polymarket outcome met the entry rule" in text and "Alerts seen" not in text
        assert report.percentile([], 0.5) is None
        assert report._rate(0, 0) == "0/0"


PINNACLE = {"id": "event", "sport_id": 6, "home": "Yankees", "away": "Red Sox",
            "starts": "2026-10-02T23:05:00Z", "outcome_count": 2,
            "received_at": 1000.0, "alert_received_monotonic_ns": 5}


async def _evaluate(bot, monkeypatch, *, side="yes", odds_data=PINNACLE):
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees",
                        lambda **_: (True, None))
    await bot._evaluate_side_entry(
        ticker="HOME", side=side, label="YES (Yankees)", fair_prob=.7, ask=45,
        edge=.2, edge_raw=.2, exit_price=60, market={"ticker": "HOME", "volume_24h": 1},
        orderbook={}, market_metadata={"event_ticker": "EVT"}, calculation={},
        odds_data=odds_data, team_code="NYY", outcome_count=2,
    )


class TestMainLatencyIntegration:
    """LatencyTracker wiring in LatencyBot: telemetry never gates trading."""

    @pytest.fixture(autouse=True)
    def independent_of_saved_betfair_mode(self, monkeypatch):
        monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
        monkeypatch.setattr(main.Config, "BETFAIR_ODDS_API_KEY", None)

    def test_alert_annotation_records_receipt_books_for_mapped_tickers(self):
        bot = _bot()
        bot.latency_tracker = _tracker()
        bot.latency_tracker.book_at.side_effect = lambda ticker, side, received: (
            {"bid": 1, "ask": 2, "recorded": True} if side == "no" else None)
        bot._ticker_pinnacle_event = {"HOME": "event", "OTHER": "other-event"}
        bot.orderbook_manager.get_depth = Mock(return_value=12)

        annotated = bot._annotate_latency_alert(PINNACLE)

        assert "_latency_alert" not in PINNACLE  # the caller's dict is not mutated
        books = annotated["_latency_alert"]["receipt_books"]
        assert set(books) == {"HOME:yes", "HOME:no"}
        # No recorded book at receipt: fall back to the current local book.
        assert books["HOME:yes"]["bid"] == 40 and books["HOME:yes"]["bid_depth"] == 12
        assert books["HOME:yes"]["ready"] is True
        assert books["HOME:no"] == {"bid": 1, "ask": 2, "recorded": True}

    def test_alert_annotation_handles_missing_bid_and_telemetry_failures(self):
        bot = _bot()
        bot.latency_tracker = _tracker()
        bot._ticker_pinnacle_event = {"HOME": "event"}
        bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(None, 45))
        bot.orderbook_manager.get_depth = Mock()
        books = bot._annotate_latency_alert(PINNACLE)["_latency_alert"]["receipt_books"]
        assert books["HOME:yes"]["bid_depth"] == 0
        # No bid: bid depth is never looked up. The 45c ask is still read, as the
        # opposite side's bids at 55c.
        assert [c.args for c in bot.orderbook_manager.get_depth.call_args_list] == [
            ("HOME", "no", 55), ("HOME", "yes", 55)]

        bot.latency_tracker.book_at.side_effect = RuntimeError("telemetry down")
        assert "_latency_alert" not in bot._annotate_latency_alert(PINNACLE)

    def test_alerts_pass_through_unannotated_without_a_latency_tracker(self):
        bot = _bot()
        bot.latency_tracker = None
        annotated = bot._annotate_latency_alert(PINNACLE)
        assert annotated == PINNACLE and annotated is not PINNACLE

    @pytest.mark.asyncio
    async def test_only_yes_entries_are_evaluated(self, monkeypatch):
        bot = _bot()
        await _evaluate(bot, monkeypatch, side="no")
        bot.executor.execute_trade.assert_not_awaited()
        payload = bot.event_recorder.capture.await_args.kwargs["payload"]
        assert payload["reason"] == "yes_only_entries" and payload["side"] == "no"

    @pytest.mark.asyncio
    async def test_decision_starts_a_latency_signal_from_the_receipt_book(self, monkeypatch):
        bot = _bot()
        bot.latency_tracker = _tracker()
        receipt = {"bid": 40, "ask": 45}
        alert = {"event_id": "event", "receipt_books": {"HOME:yes": receipt}}
        await _evaluate(bot, monkeypatch, odds_data={**PINNACLE, "_latency_alert": alert})
        kwargs = bot.latency_tracker.begin.call_args.kwargs
        recorded = bot.latency_tracker.begin.call_args.args[0]
        assert recorded['event_id'] == alert['event_id']
        assert recorded['receipt_books'] is alert['receipt_books']
        assert recorded['execution_value']['calibration'] == 'configured_assumptions'
        assert 'execution_value' not in alert  # Per-outcome evidence must not mutate the shared feed alert.
        assert kwargs["receipt_book"] is receipt and kwargs["price"] == 45
        context = bot.executor.execute_trade.await_args.kwargs["execution_context"]
        assert context["latency_signal"]["signal_id"] == "sig"

    @pytest.mark.asyncio
    async def test_decision_builds_an_alert_context_when_none_was_annotated(self, monkeypatch):
        bot = _bot()
        bot.latency_tracker = _tracker()
        await _evaluate(bot, monkeypatch)
        alert = bot.latency_tracker.begin.call_args.args[0]
        assert alert["event_id"] == "event"
        assert bot.latency_tracker.begin.call_args.kwargs["receipt_book"] is None

    @pytest.mark.asyncio
    async def test_latency_signal_failure_never_blocks_the_entry(self, monkeypatch):
        bot = _bot()
        bot.latency_tracker = _tracker(begin=Mock(side_effect=RuntimeError("full")))
        await _evaluate(bot, monkeypatch)
        bot.executor.execute_trade.assert_awaited_once()
        assert "latency_signal" not in bot.executor.execute_trade.await_args.kwargs["execution_context"]

    @pytest.mark.asyncio
    async def test_ranked_opportunity_refresh_updates_the_signal(self):
        bot = _bot()
        bot.latency_tracker = _tracker()
        signal = {"signal_id": "sig"}
        opportunity = SimpleNamespace(ticker="HOME", execution={
            "pinnacle_event_id": "event", "team_code": "NYY",
            "risk_context": {"latency_signal": signal},
        })
        assert await bot._resolve_fresh_pinnacle_price(opportunity, "yes") == pytest.approx(.7)
        bot.latency_tracker.refresh.assert_called_once_with(signal, {"id": "event"}, .7)

    @pytest.mark.asyncio
    async def test_submission_refreshes_the_signal_and_keeps_the_original_limit(self):
        bot = _bot()
        bot.latency_tracker = _tracker()
        signal = {"signal_id": "sig", "approved_entry_price_cents": 45}
        assert await bot._validate_queued_entry(_queued(bot, latency_signal=signal)) is None
        bot.latency_tracker.refresh.assert_called_once_with(signal, {"id": "event"}, .7)

        lowered = {"signal_id": "sig", "approved_entry_price_cents": 44}
        assert await bot._validate_queued_entry(
            _queued(bot, latency_signal=lowered)) == "original_entry_limit_exceeded"

        bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(40, 50))
        assert await bot._validate_queued_entry(
            _queued(bot)) == "original_entry_limit_no_longer_executable"
        bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(None, None))
        assert await bot._validate_queued_entry(
            _queued(bot)) == "original_entry_limit_no_longer_executable"

    @pytest.mark.asyncio
    async def test_status_exports_latency_metrics(self, monkeypatch):
        bot = _bot()
        bot.latency_tracker = _tracker()
        monkeypatch.setattr(main.shutil, "disk_usage", lambda _: SimpleNamespace(free=10**12))
        status = await bot._control_plane_status()
        metrics = status["metric_values"]
        assert status["latency_timing"] is TIMING
        assert metrics["latency_scalp_receipt_to_decision_p50_ms"] == 1.5
        assert metrics["latency_scalp_receipt_to_decision_p99_ms"] == 0  # empty: zero gauge
        assert metrics["latency_scalp_receipt_to_decision_samples"] == 3
        assert metrics["latency_scalp_timing_shadow_orders"] == 2
        assert metrics["latency_scalp_timing_dropped_events_total"] == 1
        assert metrics["latency_scalp_timing_persistence_failures_total"] == 0
        assert metrics["latency_scalp_timing_observed_fill_rate"] == 0

    @pytest.mark.asyncio
    async def test_run_starts_and_shutdown_stops_the_tracker(self, monkeypatch):
        bot = _bot()
        bot.latency_tracker = _tracker()
        bot.load_kalshi_markets = AsyncMock()
        for loop in ("_cache_cleanup_loop", "_stats_logging_loop", "_kill_switch_loop",
                     "_restore_exit_monitor_state"):
            setattr(bot, loop, AsyncMock())
        monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "standby")
        # Standby now stays alive until shutdown is requested; this test exercises
        # telemetry startup/cleanup, not the shutdown signal wait itself.
        bot._wait_for_shutdown = AsyncMock()
        await bot.run()
        await asyncio.sleep(0)
        bot.latency_tracker.start.assert_awaited_once()
        bot.latency_tracker.stop.assert_awaited_once()
        assert bot.event_loop_lag_task.done()

    @pytest.mark.asyncio
    async def test_status_rebuilds_the_latency_report_at_most_once_per_ttl(self, monkeypatch):
        bot = _bot()
        bot.latency_tracker = _tracker()
        monkeypatch.setattr(main.shutil, "disk_usage", lambda _: SimpleNamespace(free=10**12))
        await bot._control_plane_status()
        await bot._control_plane_status()
        assert bot.latency_tracker.report.call_count == 1  # polling reuses the recent report
        tracker, built, report = bot._latency_report_cache
        bot._latency_report_cache = (tracker, built - main.LATENCY_REPORT_TTL_SECONDS, report)  # now expired
        await bot._control_plane_status()
        assert bot.latency_tracker.report.call_count == 2
        bot.latency_tracker = _tracker()  # a replaced tracker is never served a stale report
        await bot._control_plane_status()
        assert bot.latency_tracker.report.call_count == 1
