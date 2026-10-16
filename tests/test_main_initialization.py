from unittest.mock import MagicMock

import pytest

import main


def _replace_components(monkeypatch):
    names = (
        "TransactionalLedger",
        "DeterministicEventRecorder",
        "DatabaseLeaderLease",
        "KalshiOrderbookManager",
        "KalshiAsyncClient",
        "PinnoddsSSEClient",
        "BetfairOddsFeed",
        "BetfairOddsVerifier",
        "MarketMappingPipeline",
        "CircuitBreaker",
        "PositionManager",
        "TradeExecutor",
        "PositionExitMonitor",
        "KillSwitchManager",
        "OpportunityScorer",
        "ControlPlaneServer",
        "ExchangeLifecycleSupervisor",
    )
    instances = {}
    for name in names:
        instance = MagicMock(name=f"{name}Instance")
        if name == "DatabaseLeaderLease":
            instance.assert_held = MagicMock()
        constructor = MagicMock(name=name, return_value=instance)
        monkeypatch.setattr(main, name, constructor)
        instances[name] = instance
    monkeypatch.setattr(main, "configuration_fingerprint", lambda _: ("version", {"safe": True}))
    monkeypatch.setattr(main, "git_commit_sha", lambda _: "commit")
    monkeypatch.setattr(main, "set_log_context", MagicMock())
    return instances


def test_latency_bot_initializes_all_production_components(monkeypatch):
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


def test_latency_bot_initializes_standby_without_optional_components(monkeypatch):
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


def test_latency_bot_passes_configured_devig_method_to_pipeline(monkeypatch):
    _replace_components(monkeypatch)
    monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
    monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
    monkeypatch.setattr(main.Config, "DEVIG_METHOD", "power")
    monkeypatch.setattr(main.Config, "DEVIG_METHOD_THREE_WAY", "multiplicative")

    main.LatencyBot()

    pipeline_config = main.MarketMappingPipeline.call_args.kwargs["config"]
    assert pipeline_config.devig_method == "power"
    assert pipeline_config.devig_method_three_way == "multiplicative"


def test_latency_bot_exits_on_invalid_configuration(monkeypatch):
    monkeypatch.setattr(
        main.Config, "validate", classmethod(lambda cls: ["first error", "second error"])
    )
    with pytest.raises(SystemExit) as exc_info:
        main.LatencyBot()
    assert exc_info.value.code == 1


@pytest.mark.parametrize("key,enabled", [("offline-betfair", False), (None, True)])
def test_betfair_key_selects_pinnodds_rest_policy(monkeypatch, key, enabled):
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
