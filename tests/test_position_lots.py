"""Hold-time limits apply per entry lot, and repeated signals do not stack buys."""

import json
from datetime import datetime, timedelta, timezone

import pytest

from src.strategy.opportunity_scorer import Opportunity, OpportunityScorer
from src.strategy.position_manager import PositionManager
from tests.test_emergency_exits import setup as _emergency_setup

KEY = "TEST:yes"


async def _two_lot_position(old_age=70, new_age=10, old_size=4, new_size=6):
    pm = PositionManager(10_000, 10_000)
    await pm.add_position("TEST", "yes", old_size, 50, .1)
    await pm.add_position("TEST", "yes", new_size, 54, .1)
    now = datetime.now(timezone.utc)
    lots = pm.positions[KEY]["lots"]
    lots[0]["entry_time"] = now - timedelta(seconds=old_age)
    lots[1]["entry_time"] = now - timedelta(seconds=new_age)
    pm.positions[KEY]["entry_time"] = lots[0]["entry_time"]
    return pm


@pytest.mark.asyncio
async def test_each_add_records_its_own_lot():
    pm = await _two_lot_position()
    position = await pm.get_position("TEST", "yes")
    assert [lot["size"] for lot in position["lots"]] == [4, 6]
    assert position["size"] == 10
    assert position["entry_time"] == position["lots"][0]["entry_time"]
    # Snapshots must not alias internal lot state.
    position["lots"][0]["size"] = 99
    assert pm.positions[KEY]["lots"][0]["size"] == 4


@pytest.mark.asyncio
async def test_closing_consumes_oldest_lots_first():
    pm = await _two_lot_position()
    newer_time = pm.positions[KEY]["lots"][1]["entry_time"]

    await pm.close_position("TEST", 55, size=5, side="yes")

    assert pm.positions[KEY]["lots"] == [{"size": 5, "entry_time": newer_time}]
    assert pm.positions[KEY]["entry_time"] == newer_time


@pytest.mark.asyncio
async def test_lots_survive_a_durable_round_trip():
    pm = await _two_lot_position()
    durable = json.loads(json.dumps((await pm.export_durable_state())["positions"]))

    restored = PositionManager(10_000, 10_000)
    await restored.replace_positions(durable)

    assert restored.positions[KEY]["lots"] == pm.positions[KEY]["lots"]


@pytest.mark.asyncio
@pytest.mark.parametrize("lots", [
    None,
    [{"size": 3, "entry_time": "2026-09-28T10:00:00Z"}],  # sizes do not sum
    [{"size": 10, "entry_time": "not a time"}],
    [{"size": 10, "entry_time": "2026-09-28T10:00:00"}],  # no timezone
    [{"size": 0, "entry_time": "2026-09-28T10:00:00Z"}],
    ["junk"],
])
async def test_unusable_lots_fall_back_to_one_lot(lots):
    pm = PositionManager(10_000, 10_000)
    await pm.replace_positions([{
        "ticker": "TEST", "side": "yes", "size": 10, "total_cost_cents": "500",
        "entry_time": "2026-09-28T10:00:00Z", "lots": lots,
    }])
    assert pm.positions[KEY]["lots"] == [
        {"size": 10, "entry_time": datetime(2026, 9, 28, 10, 0, tzinfo=timezone.utc)}
    ]


@pytest.mark.asyncio
async def test_entry_times_are_restored_as_utc():
    pm = PositionManager(10_000, 10_000)
    await pm.replace_positions([{
        "ticker": "TEST", "side": "yes", "size": 2, "total_cost_cents": "100",
        "entry_time": "2026-09-28T10:00:00Z",
    }])
    entry_time = pm.positions[KEY]["entry_time"]
    assert entry_time == datetime(2026, 9, 28, 10, 0, tzinfo=timezone.utc)
    assert entry_time.tzinfo is timezone.utc


def test_entry_times_without_a_timezone_are_not_guessed():
    assert PositionManager._parse_entry_time("2026-09-28T10:00:00") is None
    assert PositionManager._parse_entry_time(datetime(2026, 9, 28, 10, 0)) is None
    assert PositionManager._parse_entry_time("2026-09-28T15:30:00+05:30") == datetime(
        2026, 9, 28, 10, 0, tzinfo=timezone.utc)


def _monitor_for(position):
    monitor, template, book, _index = _emergency_setup("yes", "timeout", size=position["size"], depth=100)
    template.clear()
    template.update(position)
    return monitor, template, book


@pytest.mark.asyncio
async def test_timeout_sells_only_lots_past_the_hold_limit():
    pm = await _two_lot_position(old_age=70, new_age=10)
    monitor, position, _book = _monitor_for(await pm.get_position("TEST", "yes"))

    condition = await monitor._check_exit_conditions(position)

    assert condition.reason == "timeout"
    assert condition.exit_size == 4

    await monitor._execute_exit(position, condition)
    assert monitor.executor.execute_trade.await_args.kwargs["size"] == 4


@pytest.mark.asyncio
async def test_added_contracts_get_their_full_hold_window():
    pm = await _two_lot_position(old_age=70, new_age=10)
    await pm.close_position("TEST", 55, size=4, side="yes")
    monitor, position, _book = _monitor_for(await pm.get_position("TEST", "yes"))

    condition = await monitor._check_exit_conditions(position)

    # Before, the timer ran from the first entry, so these 6 contracts added
    # 10s ago would already have been forced out.
    assert condition.reason != "timeout"
    assert not condition.should_exit


@pytest.mark.asyncio
async def test_all_expired_lots_are_sold_together():
    pm = await _two_lot_position(old_age=90, new_age=65)
    monitor, position, _book = _monitor_for(await pm.get_position("TEST", "yes"))

    condition = await monitor._check_exit_conditions(position)

    assert condition.reason == "timeout"
    assert condition.exit_size == 10


def _opportunity(ticker="T", side="yes", edge=.1):
    return Opportunity(
        ticker=ticker, side=side, action="buy", price=40, size=5, edge=edge,
        liquidity_score=1, edge_score=1, size_score=1, urgency_score=1,
    )


def test_repeated_signals_keep_one_queued_opportunity_per_market_side():
    scorer = OpportunityScorer()
    first, second = _opportunity(edge=.1), _opportunity(edge=.2)
    other_side, other_market = _opportunity(side="no"), _opportunity(ticker="U")

    for opportunity in (first, second, other_side, other_market):
        scorer.add_opportunity(opportunity)

    assert first not in scorer.opportunities
    assert second in scorer.opportunities
    assert {(o.ticker, o.side) for o in scorer.opportunities} == {("T", "yes"), ("T", "no"), ("U", "yes")}
    assert len(scorer.pop_best_opportunities(limit=10)) == 3
