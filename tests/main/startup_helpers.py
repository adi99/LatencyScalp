"""Shared builders for test_startup.py (latencyBot construction, configuration paths and component wiring); other test modules use them too."""
from types import SimpleNamespace
from unittest.mock import MagicMock, AsyncMock, Mock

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


TIMING = {
    "latency_ms": {"receipt_to_decision": {"p50": 1.5, "p95": 4.0, "p99": None, "samples": 3}},
    "outcomes": {"shadow": 2},
    "dropped_events": 1,
    "persistence_failures": 0,
    "observed_order_fill_rate": None,
}


def _tracker(**overrides):
    tracker = SimpleNamespace(
        book_at=Mock(return_value=None),
        begin=Mock(return_value={"signal_id": "sig", "approved_entry_price_cents": 45}),
        refresh=Mock(), report=Mock(return_value=TIMING),
        start=AsyncMock(), stop=AsyncMock(),
    )
    for name, value in overrides.items():
        setattr(tracker, name, value)
    return tracker


def _queued(bot, **context):
    bot._validate_entry_orderbook = Mock(return_value=True)
    bot.orderbook_manager.get_best_bid = Mock(return_value=40)
    bot._fee_adjusted_exit_edge = Mock(return_value=(.2, 40, .2))
    return {"ticker": "HOME", "side": "yes", "price": 45, "quantity": 2,
            "execution_context": {"pinnacle_event_id": "event", **context}}
