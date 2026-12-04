"""Betfair timing is observational and isolated from entry execution."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import main
from src.betfair_odds.feed import BetfairOddsFeed
from src.betfair_odds.observer import BetfairTimingObserver, WINDOW_NS
from tests.betfair_odds.verifier_helpers import _pinnacle, price_board
from tests.main.orchestration_helpers import _bot


PINNACLE = {"id": "event", "sport_id": 6, "home": "Yankees", "away": "Red Sox",
            "starts": "2026-10-02T23:05:00Z", "outcome_count": 2}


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
@pytest.mark.parametrize("ranked", [False, True])
async def test_pinnodds_entries_submit_with_betfair_unavailable(monkeypatch, ranked):
    bot = _bot()
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_API_KEY", "observer-key")
    bot.betfair_odds_verifier = Mock()
    bot.betfair_timing_observer = Mock()
    bot._ticker_pinnacle_role = {"HOME": "home"}
    bot._contract_rules_check = Mock(return_value={"verified": True, "betfair_compatible": True})
    bot.latency_tracker = None
    if ranked:
        opportunity = SimpleNamespace(ticker="HOME", side="yes", action="buy", total_score=1)
        bot.opportunity_scorer = SimpleNamespace(
            score_opportunity=Mock(return_value=opportunity), should_execute=Mock(return_value=True),
            add_opportunity=Mock(), pop_best_opportunities=Mock(return_value=[opportunity]),
            get_best_opportunities=Mock(return_value=[]),
        )
        bot._capture_scored_opportunity = AsyncMock()
        bot._revalidate_selective_opportunity = AsyncMock(return_value={
            "price": 45, "size": 2, "pinnacle_price": .7, "kalshi_price": .45, "edge": .2, "sizing_edge": .2,
        })
    await _evaluate(bot, monkeypatch)
    if ranked:
        bot.opportunity_scorer.add_opportunity.assert_called_once_with(opportunity)
        await bot._flush_selective_opportunities()
    bot.betfair_odds_verifier.verify.assert_not_called()
    bot.executor.execute_trade.assert_awaited_once()
    bot.betfair_timing_observer.submit.assert_called_once()
    assert bot.betfair_timing_observer.submit.call_args.args == (
        "order", "HOME", 45, 2, .7, PINNACLE, "home", True,
    )


class FrozenVerifier:
    def _verify(self, _event, **_kwargs):
        return SimpleNamespace(price_verified=self.feed._connected, reason="test",
                               quote_age_seconds=0.1)


@pytest.mark.asyncio
@pytest.mark.parametrize("case,ask,expected_available", [
    ("at_alert", 45, True), ("later", 46, False), ("later", 45, True), ("later", None, None),
    ("not_usable", 45, None), ("unknown", 45, None),
])
async def test_observer_classifies_filled_entry_candidates(monkeypatch, case, ask, expected_available):
    ns = 10_000_000_000
    monkeypatch.setattr("src.betfair_odds.observer.time.monotonic_ns", lambda: ns + WINDOW_NS)
    feed = BetfairOddsFeed(api_key="test", ws_url="wss://example.test")
    recorder = Mock()

    def book_at(ticker, side, boundary):
        stamp = boundary["monotonic_ns"]
        if stamp != ns and ask is None:
            return None
        return {"ready": True, "bid": 40, "ask": 45 if stamp == ns else ask,
                "book_observed": boundary}

    observer = BetfairTimingObserver(feed, FrozenVerifier(), book_at, recorder,
                                     quote_age_limit=1, book_age_limit=5, fee_calculator=None)
    feed._connected = case == "at_alert"
    event = {**PINNACLE, "alert_received_monotonic_ns": ns}
    if case != "unknown":
        observer.observe_alert_receipt(0, ns)
    feed._connected = case == "later"
    for delta in range(50_000_000, WINDOW_NS + 1, 50_000_000):
        observer.history.append((ns + delta, observer._snapshot(ns + delta, 0)))
    observer.submit("order", "HOME", 45, 2, .67, event, "home", True)
    while observer.tasks:
        await next(iter(observer.tasks))
    recorder.capture_nowait.assert_called_once()
    row = recorder.capture_nowait.call_args.kwargs["payload"]
    assert row["result"] == case
    assert row["client_order_id"] == "order"
    assert row["kalshi_price_available"] is expected_available
    assert row["delay_ms"] == {"at_alert": 0, "later": 50}.get(case)


@pytest.mark.asyncio
async def test_live_betfair_delta_does_not_rewrite_receipt_evidence(monkeypatch):
    feed, now, rows, _, verifier, update = price_board()
    ns = 1_000_000_000_000
    monkeypatch.setattr("src.betfair_odds.observer.time.monotonic_ns", lambda: ns + WINDOW_NS)
    recorder = Mock()

    def book_at(ticker, side, boundary):
        return {"ready": True, "bid": 44, "ask": 45, "book_observed": boundary}

    observer = BetfairTimingObserver(feed, verifier, book_at, recorder,
                                    quote_age_limit=1, book_age_limit=1, fee_calculator=None)
    observer.observe_alert_receipt(now[0], ns)
    now[0] += .05
    update(rows, inPlay=True)
    later = ns + 50_000_000
    observer.history.append((later, observer._snapshot(later, now[0])))
    observer.submit("order", "HOME", 45, 2, .62, _pinnacle(alert_received_monotonic_ns=ns),
                    "home", True)
    while observer.tasks:
        await next(iter(observer.tasks))
    row = recorder.capture_nowait.call_args.kwargs["payload"]
    assert row["result"] == "later"
    assert row["delay_ms"] == 50
    assert row["kalshi_price_available"] is True
