"""Regressions for odds parsing, overround rejection, exit-queue isolation and
exit-monitor fault isolation."""

import asyncio
import json
import time
from unittest.mock import AsyncMock

import pytest

from src.matching.normalizer import PinnacleNormalizer
from src.pinnacle.sse import PinnoddsSSEClient
from tests.test_emergency_exits import setup
from tests.test_unsent_order_cleanup import _executor


# --- Pinnodds prices are decimal, whatever their magnitude -----------------

@pytest.mark.parametrize("decimal_odds,american", [
    (1.01, -10000), (1.5, -200), (2.0, 100), (2.5, 150),
    (51.0, 5000), (101.0, 10000), (151.0, 15000), (301.0, 30000),
])
def test_decimal_prices_convert_to_american_regardless_of_size(decimal_odds, american):
    assert PinnoddsSSEClient._coerce_to_american(decimal_odds) == american
    assert PinnoddsSSEClient._coerce_to_american(str(decimal_odds)) == american


@pytest.mark.parametrize("value", [
    None, "", "abc", 0, 0.5, 1.0, -145, -110, True, False, float("inf"), float("nan"),
])
def test_invalid_decimal_prices_are_rejected(value):
    assert PinnoddsSSEClient._coerce_to_american(value) is None


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: 1000.0)
    return PinnoddsSSEClient(sse_url="https://test.invalid/odds-drop")


def _drop(side, price):
    return {
        "alerted": time.time(), "id": 1001, "sport_id": 3,
        "home": "Home team", "away": "Away team",
        "starts": "2026-09-03T12:00:00Z", "sect": "Moneyline",
        "outcome": side, "to_price": price, "outcome_count": 2,
    }


@pytest.mark.asyncio
async def test_longshot_above_decimal_100_keeps_its_small_probability(client):
    await client._process_sse_data(json.dumps([_drop("home", 1.01), _drop("away", 101.0)]))
    event = client.get_latest_pipeline_event("1001", max_age_seconds=5)
    assert event["moneyline"] == {"home": -10000, "away": 10000}

    normalized = await PinnacleNormalizer()._process_odds(event, "1001")
    assert normalized is not None
    # Raw implied 0.990 + 0.0099; previously the longshot was priced at ~33%.
    assert normalized["fair_away_prob"] == pytest.approx(0.0099 / 1.0, abs=0.001)
    assert normalized["fair_home_prob"] == pytest.approx(0.990, abs=0.001)


@pytest.mark.asyncio
async def test_rest_snapshot_longshot_is_also_parsed_as_decimal(client):
    message = client._event_object_to_pipeline_message({
        "event_id": 1001, "sport_id": 3, "home": "Home team", "away": "Away team",
        "starts": "2026-09-03T12:00:00Z",
        "periods": {"num_0": {"money_line": {"home": 1.01, "away": 101.0}}},
    })
    assert message["moneyline"] == {"home": -10000, "away": 10000}


# --- Incoherent books are rejected before de-vigging hides them -----------

def _message(home, away, draw=None):
    moneyline = {"home": home, "away": away}
    if draw is not None:
        moneyline["draw"] = draw
    return {"moneyline": moneyline}


@pytest.mark.asyncio
@pytest.mark.parametrize("moneyline", [
    (-10000, 101),        # The misparsed longshot book: implied sum ~1.49
    (-300, -300),         # Both sides favourites: ~1.50
    (150, 150),           # Both sides underdogs: ~0.80
    (-200, 300, 400),     # Three-way summing to ~1.12
])
async def test_out_of_range_overround_is_rejected(moneyline):
    normalizer = PinnacleNormalizer()
    assert await normalizer._process_odds(_message(*moneyline), "E") is None
    await normalizer._flush_thread_local_filtering_metrics()
    assert normalizer.filtering_metrics["overround_out_of_range"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("moneyline", [
    (-110, -110),         # Standard ~4.8% margin
    (-150, 130),          # ~3.5%
    (100, 100),           # No-vig book
    (150, 250, 230),      # Three-way ~1.03
])
async def test_normal_books_are_accepted(moneyline):
    normalized = await PinnacleNormalizer()._process_odds(_message(*moneyline), "E")
    assert normalized is not None
    probabilities = [normalized["fair_home_prob"], normalized["fair_away_prob"]]
    if normalized.get("fair_draw_prob") is not None:
        probabilities.append(normalized["fair_draw_prob"])
    assert sum(probabilities) == pytest.approx(1.0)


@pytest.mark.asyncio
async def test_overround_bounds_are_configurable():
    book = _message(-110, -110)  # ~1.048
    assert await PinnacleNormalizer(max_overround=1.04)._process_odds(book, "E") is None
    assert await PinnacleNormalizer(max_overround=1.05)._process_odds(book, "E") is not None
    assert await PinnacleNormalizer(min_overround=1.0)._process_odds(_message(105, 105), "E") is None


# --- Exits never wait behind entries ---------------------------------------

@pytest.mark.asyncio
async def test_exits_use_their_own_queue():
    executor = await _executor()
    await executor.position_manager.add_position("EXIT-MKT", "yes", 5, 40, 0.05)
    await executor.execute_trade(
        ticker="ENTRY-MKT", side="yes", action="buy", price=40, size=4,
        edge=.1, sizing_edge=.1, client_order_id="entry",
    )
    await executor.execute_trade(
        ticker="EXIT-MKT", side="yes", action="sell", price=38, size=5,
        edge=0.0, client_order_id="exit",
    )
    assert executor.order_queue.get_nowait()["client_order_id"] == "entry"
    assert executor.exit_queue.get_nowait()["client_order_id"] == "exit"
    assert executor.order_queue.empty() and executor.exit_queue.empty()


@pytest.mark.asyncio
async def test_exit_submits_while_entry_validation_is_still_running():
    executor = await _executor()
    executor.submissions_enabled = True
    entry_validating = asyncio.Event()
    release_entry = asyncio.Event()

    async def slow_validator(metadata):
        # Stands in for a REST verification that can take up to a second.
        entry_validating.set()
        await release_entry.wait()
        return None

    submitted = []

    async def create_order(**kwargs):
        submitted.append(kwargs["action"])
        return {"order": {"order_id": f"oid-{kwargs['client_order_id']}", "status": "resting"}}

    executor.entry_validator = slow_validator
    executor.kalshi_client.create_order = AsyncMock(side_effect=create_order)
    executor.ledger.record_order = AsyncMock()
    await executor.position_manager.add_position("EXIT-MKT", "yes", 5, 40, 0.05)

    executor.running = True
    workers = [
        asyncio.create_task(executor._order_worker_loop()),
        asyncio.create_task(executor._order_worker_loop(executor.exit_queue)),
    ]
    try:
        await executor.execute_trade(
            ticker="ENTRY-MKT", side="yes", action="buy", price=40, size=4,
            edge=.1, sizing_edge=.1, client_order_id="entry",
        )
        await asyncio.wait_for(entry_validating.wait(), 1)
        await executor.execute_trade(
            ticker="EXIT-MKT", side="yes", action="sell", price=38, size=5,
            edge=0.0, client_order_id="exit",
        )
        for _ in range(100):
            if submitted:
                break
            await asyncio.sleep(0.01)
        # The stop-loss reached the exchange while the entry was still blocked.
        assert submitted == ["sell"]
    finally:
        release_entry.set()
        executor.running = False
        for worker in workers:
            worker.cancel()
        await asyncio.gather(*workers, return_exceptions=True)


@pytest.mark.asyncio
async def test_emergency_stop_drains_the_exit_queue():
    executor = await _executor()
    await executor.position_manager.add_position("EXIT-MKT", "yes", 5, 40, 0.05)
    await executor.execute_trade(
        ticker="EXIT-MKT", side="yes", action="sell", price=38, size=5,
        edge=0.0, client_order_id="exit",
    )
    assert not executor.exit_queue.empty()
    processed = []

    async def process(order_request):
        processed.append(order_request["client_order_id"])

    executor._process_order = process
    await executor.emergency_stop(timeout=1)
    assert processed == ["exit"]
    assert executor.exit_queue.empty()


# --- One failing position cannot block exits for the others -----------------

@pytest.mark.asyncio
async def test_exit_check_failure_is_isolated_to_its_position():
    monitor, position, book, _ = setup("yes", "stop_loss", size=8, depth=100)
    broken = {**position, "ticker": "BROKEN"}
    monitor.register_position("BROKEN", "yes", 50, 65, "entry-broken")
    # The broken position is checked first, as a poisoned one would be.
    monitor.position_manager.get_all_positions = AsyncMock(return_value=[broken, position])
    original_check = monitor._check_exit_conditions

    async def check(pos):
        if pos["ticker"] == "BROKEN":
            raise KeyError("corrupt position state")
        return await original_check(pos)

    monitor._check_exit_conditions = check
    submitted = asyncio.Event()
    monitor.executor.execute_trade = AsyncMock(side_effect=lambda **_: submitted.set() or "exit-1")
    await monitor.start()
    try:
        await asyncio.wait_for(submitted.wait(), 1)
    finally:
        await monitor.stop()
    order = monitor.executor.execute_trade.await_args.kwargs
    assert (order["ticker"], order["close_reason"]) == ("TEST", "stop_loss")
