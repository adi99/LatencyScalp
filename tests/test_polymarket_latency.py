"""Latency tracking on Polymarket: book milestones, competing trades, sports delay and fills."""

from unittest.mock import AsyncMock, Mock

import pytest

from src.kalshi.websocket import KalshiOrderbookManager
from src.polymarket_venue.market_stream import PolymarketBooks
from src.polymarket_venue.orderbook_view import PolymarketOrderbookView
from src.strategy.latency_report import build_latency_report
from src.strategy.latency_tracker import LatencyTracker, alert_context, timestamp
from src.utils.liquidity_filter import FeeCalculator
from src.venues.composite import VenueOrderbookManager
from src.venues.tickers import polymarket_ticker
from tests.test_latency_tracker import snapshot
from tests.test_polymarket_entry_orders import _buy, _drain
from tests.test_polymarket_trading_e2e import accepted, trade
from tests.test_polymarket_uncertain_and_risk_key import _client

ASSET = "a1"
PM = polymarket_ticker(ASSET)


def _book(bid="0.50", ask="0.52", ask_size="100", ts="1750000000000"):
    return {"event_type": "book", "asset_id": ASSET, "timestamp": ts,
            "bids": [{"price": bid, "size": "100"}], "asks": [{"price": ask, "size": ask_size}]}


def _change(*changes, ts="1750000000500"):
    return {"event_type": "price_change", "timestamp": ts, "price_changes": [
        {"asset_id": ASSET, "price": price, "size": size, "side": side} for price, size, side in changes]}


def _setup():
    kalshi, poly = KalshiOrderbookManager(), PolymarketBooks()
    kalshi.update_orderbook(snapshot())
    books = VenueOrderbookManager(kalshi, PolymarketOrderbookView(poly))
    tracker = LatencyTracker(books, FeeCalculator(), min_edge=.05, min_profit=.01, convergence_cents=2)
    poly.on_update(tracker.on_polymarket_book_update)
    poly.on_trade(tracker.on_polymarket_trade)
    poly.apply(_book())
    return tracker, poly


def _begin(tracker, ticker=PM, price=52):
    alert = alert_context({"id": "event", "moneyline": {"home": -200, "away": 180},
                           "alert_id": "original", "received_at": 100,
                           "alert_received_monotonic_ns": 1})
    return tracker.begin(alert, ticker=ticker, side="yes", fair_prob=.65, size=10, price=price)


def _state(tracker, context):
    return tracker.snapshot(context["signal_id"])


def test_books_version_each_asset_and_keep_the_exchange_timestamp():
    tracker, poly = _setup()
    view = tracker.books.polymarket
    assert tracker.books.book_version(PM) == view.book_version(PM) == 1
    assert view.exchange_ts_ms(PM) == "1750000000000"
    poly.apply(_change(("0.51", "100", "BUY")))
    assert tracker.books.book_version(PM) == 2 and view.exchange_ts_ms(PM) == "1750000000500"
    assert view.book_version("KXTEST") == 0 and view.exchange_ts_ms("KXTEST") is None
    assert tracker.books.book_version("TEST") == 1  # Kalshi's accepted updates


def test_polymarket_book_updates_reach_gap_and_convergence_milestones():
    tracker, poly = _setup()
    context = _begin(tracker)
    assert "gap_closed" not in _state(tracker, context)["milestones"]
    # Polymarket reprices: bid 64, ask 65 leaves no edge and meets fair value.
    poly.apply(_change(("0.50", "0", "BUY"), ("0.52", "0", "SELL"), ("0.64", "100", "BUY"), ("0.65", "100", "SELL")))
    state = _state(tracker, context)
    assert {"gap_closed", "converged"} <= set(state["milestones"])
    gap = state["milestone_events"]["gap_closed"]
    assert gap["message_type"] == "polymarket_book" and gap["exchange_ts_ms"] == "1750000000500"
    assert (gap["bid"], gap["ask"]) == (64, 65)


def test_size_pulled_at_the_polymarket_ask_is_observed_before_submission():
    tracker, poly = _setup()
    context = _begin(tracker)
    poly.apply(_change(("0.52", "5", "SELL")))  # same ask, only 5 of our 10 shares left
    state = _state(tracker, context)
    assert state["milestone_events"]["depth_pulled"]["ask_depth"] == 5


def test_an_unchanged_version_is_not_a_new_observation():
    tracker, poly = _setup()
    context = _begin(tracker)
    before = len(_state(tracker, context)["book_updates"])
    history = len(tracker.book_history)
    tracker.on_polymarket_book_update(ASSET)  # no new update applied
    assert len(_state(tracker, context)["book_updates"]) == before
    assert len(tracker.book_history) == history


def test_a_polymarket_disconnect_marks_only_polymarket_signals_uncertain():
    tracker, poly = _setup()
    pm_signal, kalshi_signal = _begin(tracker), _begin(tracker, ticker="TEST")
    poly.mark_unready()
    assert _state(tracker, pm_signal)["uncertain"]
    assert not _state(tracker, kalshi_signal)["uncertain"]
    reasons = {e.get("reason") for e in tracker.events if e["stage"] == "book_timeline_uncertain"}
    assert reasons == {"book_unready_or_stream_disconnected"}


def test_a_kalshi_disconnect_leaves_polymarket_signals_and_history_intact():
    tracker, poly = _setup()
    pm_signal, kalshi_signal = _begin(tracker), _begin(tracker, ticker="TEST")
    tracker.on_disconnect()
    assert _state(tracker, kalshi_signal)["uncertain"]
    assert not _state(tracker, pm_signal)["uncertain"]
    now = timestamp()
    assert tracker.book_at("TEST", "yes", now) is None
    receipt = tracker.book_at(PM, "yes", now)
    assert (receipt["bid"], receipt["ask"]) == (50, 52)


@pytest.mark.parametrize("trade_side,price,counted", [
    ("BUY", "0.51", True),    # a taker bought the outcome at or below our limit
    ("BUY", "0.53", False),   # above our limit
    ("SELL", "0.40", False),  # a taker sold the outcome: bought the complement
])
def test_public_polymarket_trades_mark_competition(trade_side, price, counted):
    tracker, poly = _setup()
    context = _begin(tracker)
    poly.apply({"event_type": "last_trade_price", "asset_id": ASSET, "price": price, "side": trade_side,
                "size": "20", "timestamp": "1750000000700", "transaction_hash": "0xabc"})
    milestones = _state(tracker, context)["milestone_events"]
    assert ("competing_trade" in milestones) is counted
    if counted:
        event = milestones["competing_trade"]
        assert (event["price_cents"], event["quantity"], event["trade_id"]) == (51, 20, "0xabc")
        assert event["exchange_ts_ms"] == "1750000000700"


def test_competition_is_not_observed_after_submission_or_from_malformed_trades():
    tracker, poly = _setup()
    context = _begin(tracker)
    tracker.on_polymarket_trade({"event_type": "last_trade_price", "asset_id": ASSET, "side": "BUY", "size": "x",
                                 "price": "0.5"})
    tracker.on_polymarket_trade({"event_type": "last_trade_price", "asset_id": ASSET, "side": "?", "size": "1",
                                 "price": "0.5"})
    tracker.on_polymarket_trade({"event_type": "book", "asset_id": ASSET})
    tracker.bind_order(context, "c1", quantity=10, price=52)
    tracker.stage("c1", "http_attempt_started", attempt=1)
    poly.apply({"event_type": "last_trade_price", "asset_id": ASSET, "price": "0.52", "side": "BUY",
                "size": "10", "timestamp": "1"})
    assert "competing_trade" not in _state(tracker, context)["milestones"]


def test_a_failing_trade_listener_does_not_stop_the_stream():
    poly = PolymarketBooks()
    poly.on_trade(Mock(side_effect=RuntimeError("boom")))
    seen = []
    poly.on_trade(seen.append)
    poly.apply({"event_type": "last_trade_price", "asset_id": ASSET, "price": "0.5", "side": "BUY", "size": "1"})
    assert len(seen) == 1


def _tracked_client():
    trading, gateway, now, fills, updates, errors = _client()
    trading.latency_tracker = Mock(prepare_attempt=AsyncMock())
    return trading, gateway, now, fills


def _stages(trading, name):
    return [call for call in trading.latency_tracker.stage.call_args_list if call.args[1] == name]


@pytest.mark.asyncio
async def test_the_sports_delay_is_timed_until_the_user_stream_reports_the_order():
    trading, gateway, now, _ = _tracked_client()
    await _buy(trading, gateway, accepted("o1", status="delayed", making="0", taking="0", trade_ids=()))
    (delayed,) = _stages(trading, "order_delayed")
    assert delayed.args[0] == "c1" and delayed.kwargs["seconds_delay"] == 1
    trading.handle_user_event({"type": "order", "payload": {"id": "o1", "status": "DELAYED"}})
    assert not _stages(trading, "delay_resolved")
    trading.handle_user_event({"type": "order", "payload": {"id": "o1", "status": "MATCHED", "size_matched": "10"}})
    trading.handle_user_event({"type": "order", "payload": {"id": "o1", "status": "MATCHED", "size_matched": "10"}})
    (resolved,) = _stages(trading, "delay_resolved")
    assert resolved.kwargs == {"status": "matched", "observed_by": "user_stream"}
    await _drain(trading)


@pytest.mark.asyncio
async def test_a_trade_on_a_delayed_order_ends_its_delay():
    trading, gateway, now, _ = _tracked_client()
    await _buy(trading, gateway, accepted("o1", status="delayed", making="0", taking="0", trade_ids=()))
    trading.handle_user_event({"type": "trade", "payload": trade("t1", "o1", status="MATCHED")})
    (resolved,) = _stages(trading, "delay_resolved")
    assert resolved.kwargs == {"status": "matched", "observed_by": "user_stream"}
    await _drain(trading)


@pytest.mark.asyncio
async def test_a_delay_end_found_by_polling_is_labelled_as_such():
    trading, gateway, now, _ = _tracked_client()
    await _buy(trading, gateway, accepted("o1", status="delayed", making="0", taking="0", trade_ids=()))
    now[0] += 1.6
    gateway.get_order = AsyncMock(return_value={"status": "LIVE", "size_matched": "0"})
    await trading.poll_once()
    (resolved,) = _stages(trading, "delay_resolved")
    assert resolved.kwargs == {"status": "live", "observed_by": "poll"}
    await _drain(trading)


@pytest.mark.asyncio
async def test_undelayed_orders_and_orders_without_a_tracker_record_no_delay():
    trading, gateway, now, _ = _tracked_client()
    await _buy(trading, gateway, accepted("o1"))
    assert not _stages(trading, "order_delayed")
    trading.handle_user_event({"type": "order", "payload": {"id": "o1", "status": "MATCHED"}})
    assert not _stages(trading, "delay_resolved")
    untracked, gateway, _, _, _, _ = _client()
    await _buy(untracked, gateway, accepted("o2", status="delayed", making="0", taking="0", trade_ids=()))
    untracked.handle_user_event({"type": "order", "payload": {"id": "o2", "status": "MATCHED"}})
    assert untracked.orders["o2"]["delay_resolved"]
    await _drain(trading)
    await _drain(untracked)


def test_fills_seen_on_the_user_stream_carry_their_receipt_time():
    trading, _, _, fills = _tracked_client()
    trading.handle_user_event({"type": "trade", "payload": trade("t1", "o1", status="MATCHED")})
    assert not fills  # not booked before on-chain confirmation
    trading.handle_user_event({"type": "trade", "payload": trade("t1", "o1", status="CONFIRMED")})
    received = fills[-1]["_latency_received"]
    assert isinstance(received["monotonic_ns"], int) and received["wall_time"] > 0
    # The receipt is when the match arrived, not the later confirmation.
    assert received == trading.trades["t1"]["received"]


def test_fills_found_by_polling_get_no_invented_receipt_time():
    trading, _, _, fills = _tracked_client()
    trading.record_trade(trade("t1", "o1", status="CONFIRMED"))
    assert fills and "_latency_received" not in fills[-1]


def _context(signal_id, ticker):
    return {"signal_id": signal_id, "ticker": ticker, "clock_session_id": "clock",
            "intended_quantity": 10, "fair_probability": .6}


def _row(signal_id, stage, ns, **extra):
    return {"event_id": f"{signal_id}-{stage}-{ns}", "signal_id": signal_id, "client_order_id": f"{signal_id}-o",
            "stage": stage, "clock_session_id": "clock",
            "observed": {"monotonic_ns": ns, "wall_time": ns / 1e9}, **extra}


def test_the_report_times_sports_delays_and_splits_venues():
    signals = [_context("pm", PM), _context("pm-poll", PM), _context("k", "KXTEST")]
    events = [
        _row("pm", "order_delayed", 1_000_000_000),
        _row("pm", "delay_resolved", 2_200_000_000, observed_by="user_stream"),
        _row("pm-poll", "order_delayed", 1_000_000_000),
        _row("pm-poll", "delay_resolved", 3_000_000_000, observed_by="poll"),
        _row("k", "http_attempt_started", 1_000_000_000, attempt=1),
    ]
    report = build_latency_report(signals, events)
    assert report["latency_ms"]["sports_delay"] == {"samples": 1, "p50": 1200.0, "p95": 1200.0, "p99": 1200.0}
    assert "sports_delay" in report["clock_basis"]
    assert set(report["venues"]) == {"kalshi", "polymarket"}
    assert report["venues"]["polymarket"]["signal_count"] == 2
    assert report["venues"]["polymarket"]["latency_ms"]["sports_delay"]["samples"] == 1
    assert report["venues"]["kalshi"]["signal_count"] == 1
    assert report["venues"]["kalshi"]["latency_ms"]["sports_delay"]["samples"] == 0
    assert "venues" not in build_latency_report(signals, events, by_venue=False)
