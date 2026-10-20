"""LatencyTracker wiring in LatencyBot: telemetry never gates trading."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import main
from tests.test_main_orchestration import _bot

@pytest.fixture(autouse=True)
def independent_of_saved_betfair_mode(monkeypatch):
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_API_KEY", None)


PINNACLE = {"id": "event", "sport_id": 6, "home": "Yankees", "away": "Red Sox",
            "starts": "2026-10-02T23:05:00Z", "outcome_count": 2,
            "received_at": 1000.0, "alert_received_monotonic_ns": 5}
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


def test_alert_annotation_records_receipt_books_for_mapped_tickers():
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


def test_alert_annotation_handles_missing_bid_and_telemetry_failures():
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


def test_alerts_pass_through_unannotated_without_a_latency_tracker():
    bot = _bot()
    bot.latency_tracker = None
    annotated = bot._annotate_latency_alert(PINNACLE)
    assert annotated == PINNACLE and annotated is not PINNACLE


async def _evaluate(bot, monkeypatch, *, side="yes", odds_data=PINNACLE):
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees",
                        lambda **_: (True, None))
    await bot._evaluate_side_entry(
        ticker="HOME", side=side, label="YES (Yankees)", fair_prob=.7, ask=45,
        edge=.2, edge_raw=.2, exit_price=60, market={"ticker": "HOME", "volume_24h": 1},
        orderbook={}, market_metadata={"event_ticker": "EVT"}, calculation={},
        odds_data=odds_data, team_code="NYY", outcome_count=2,
    )


@pytest.mark.asyncio
async def test_only_yes_entries_are_evaluated(monkeypatch):
    bot = _bot()
    await _evaluate(bot, monkeypatch, side="no")
    bot.executor.execute_trade.assert_not_awaited()
    payload = bot.event_recorder.capture.await_args.kwargs["payload"]
    assert payload["reason"] == "yes_only_entries" and payload["side"] == "no"


@pytest.mark.asyncio
async def test_decision_starts_a_latency_signal_from_the_receipt_book(monkeypatch):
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
async def test_decision_builds_an_alert_context_when_none_was_annotated(monkeypatch):
    bot = _bot()
    bot.latency_tracker = _tracker()
    await _evaluate(bot, monkeypatch)
    alert = bot.latency_tracker.begin.call_args.args[0]
    assert alert["event_id"] == "event"
    assert bot.latency_tracker.begin.call_args.kwargs["receipt_book"] is None


@pytest.mark.asyncio
async def test_latency_signal_failure_never_blocks_the_entry(monkeypatch):
    bot = _bot()
    bot.latency_tracker = _tracker(begin=Mock(side_effect=RuntimeError("full")))
    await _evaluate(bot, monkeypatch)
    bot.executor.execute_trade.assert_awaited_once()
    assert "latency_signal" not in bot.executor.execute_trade.await_args.kwargs["execution_context"]


@pytest.mark.asyncio
async def test_ranked_opportunity_refresh_updates_the_signal():
    bot = _bot()
    bot.latency_tracker = _tracker()
    signal = {"signal_id": "sig"}
    opportunity = SimpleNamespace(ticker="HOME", execution={
        "pinnacle_event_id": "event", "team_code": "NYY",
        "risk_context": {"latency_signal": signal},
    })
    assert await bot._resolve_fresh_pinnacle_price(opportunity, "yes") == pytest.approx(.7)
    bot.latency_tracker.refresh.assert_called_once_with(signal, {"id": "event"}, .7)


def _queued(bot, **context):
    bot._validate_entry_orderbook = Mock(return_value=True)
    bot.orderbook_manager.get_best_bid = Mock(return_value=40)
    bot._fee_adjusted_exit_edge = Mock(return_value=(.2, 40, .2))
    return {"ticker": "HOME", "side": "yes", "price": 45, "quantity": 2,
            "execution_context": {"pinnacle_event_id": "event", **context}}


@pytest.mark.asyncio
async def test_submission_refreshes_the_signal_and_keeps_the_original_limit():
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
async def test_status_exports_latency_metrics(monkeypatch):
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
async def test_run_starts_and_shutdown_stops_the_tracker(monkeypatch):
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
async def test_status_rebuilds_the_latency_report_at_most_once_per_ttl(monkeypatch):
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
