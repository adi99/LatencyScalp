"""Past the hold time a position is kept while Pinnacle's live price still
shows an edge over the Kalshi bid, and sold at the hard limit regardless."""
from datetime import datetime, timedelta, timezone

import pytest

from src.strategy.exit_monitor import PositionExitMonitor
from tests.strategy.exit_monitor.exit_orders_helpers import setup


def _held(monitor, position, seconds):
    position["entry_time"] = datetime.now(timezone.utc) - timedelta(seconds=seconds)
    return position


def _fair(probability):
    async def provider(ticker, side):
        return probability
    return provider


@pytest.mark.asyncio
async def test_a_position_with_its_edge_still_open_is_held_past_the_hold_time():
    monitor, position, book, _ = setup(reason="timeout", size=8, depth=100)
    monitor.fair_value_provider = _fair(0.65)  # 65 - 2 spread - 49 bid = 14c upside
    result = await monitor._check_exit_conditions(_held(monitor, position, 120))
    assert result.reason != "timeout" and not result.should_exit
    assert not position.get("urgent_exit")


@pytest.mark.asyncio
async def test_the_hard_limit_sells_even_with_the_edge_open():
    monitor, position, book, _ = setup(reason="timeout", size=8, depth=100)
    monitor.fair_value_provider = _fair(0.65)
    limit = PositionExitMonitor.EDGE_HOLD_MAX_SECONDS
    result = await monitor._check_exit_conditions(_held(monitor, position, limit + 1))
    assert result.should_exit and result.reason == "timeout" and result.exit_size == 8


@pytest.mark.asyncio
@pytest.mark.parametrize("provider", [_fair(0.50), None], ids=["edge_gone", "no_live_price"])
async def test_without_a_live_edge_the_hold_time_still_sells(provider):
    monitor, position, book, _ = setup(reason="timeout", size=8, depth=100)
    monitor.fair_value_provider = provider  # 50 - 2 - 49 leaves no upside; None: unknown
    result = await monitor._check_exit_conditions(_held(monitor, position, 61))
    assert result.should_exit and result.reason == "timeout"


@pytest.mark.asyncio
async def test_the_stop_loss_is_not_delayed_by_an_open_edge():
    monitor, position, book, _ = setup(reason="stop_loss", size=8, depth=100)
    monitor.fair_value_provider = _fair(0.65)
    result = await monitor._check_exit_conditions(_held(monitor, position, 120))
    assert result.should_exit and result.reason == "stop_loss"


def test_the_hard_limit_is_never_shorter_than_the_hold_time():
    monitor, *_ = setup(reason="timeout")
    monitor.config.MAX_HOLD_TIME_SECONDS = 600
    assert monitor._edge_hold_limit() == 600


@pytest.mark.asyncio
async def test_the_hold_reads_the_streamed_price_when_the_checked_one_is_unavailable():
    # Live esports: the 1-second REST copy fails (boards 2+ s old), the stream has a price.
    monitor, position, book, _ = setup(reason="timeout", size=8, depth=100)
    monitor.fair_value_provider = _fair(None)
    monitor.set_recent_fair_value_provider(_fair(0.65))
    result = await monitor._check_exit_conditions(_held(monitor, position, 120))
    assert result.reason != "timeout" and not result.should_exit


@pytest.mark.asyncio
async def test_without_a_streamed_price_the_hold_time_sells():
    monitor, position, book, _ = setup(reason="timeout", size=8, depth=100)
    monitor.fair_value_provider = _fair(0.65)
    monitor.set_recent_fair_value_provider(_fair(None))
    result = await monitor._check_exit_conditions(_held(monitor, position, 61))
    assert result.should_exit and result.reason == "timeout"


@pytest.mark.asyncio
async def test_the_reason_a_stop_loss_fires_is_logged(caplog):
    monitor, position, book, _ = setup(reason="stop_loss", size=8, depth=100)
    with caplog.at_level("WARNING", logger="src.strategy.exit_monitor"):
        result = await monitor._check_exit_conditions(position)
    assert result.reason == "stop_loss"
    line = next(r.getMessage() for r in caplog.records if "stop_loss exit triggered" in r.getMessage())
    assert "TEST yes" in line and "past the stop" in line and "entry=50" in line
    caplog.clear()
    with caplog.at_level("WARNING", logger="src.strategy.exit_monitor"):
        await monitor._check_exit_conditions(position)  # already latched: logged once
    assert not [r for r in caplog.records if "exit triggered" in r.getMessage()]


def test_an_empty_bid_side_waits_five_seconds_before_a_stop():
    import config
    assert config.Config.EMPTY_BID_STOP_GRACE_SECONDS == 5.0


# --- Winners are held, and reversals sold, on the recent Pinnacle price ------

def _fire(bid, *, checked, recent, held):
    """33 bought at 87 (bid 86), as in the Fire Flux trade; 1c spread."""
    monitor, position, book, _ = setup(reason="timeout", size=33, depth=200)
    monitor.config.MIN_NET_PROFIT_DOLLARS = 0.25
    book.bid, book.ask = 86, 87
    monitor.position_targets.clear()
    monitor.register_position("TEST", "yes", 87, 92, "entry-1")
    monitor.fair_value_provider = _fair(checked)
    monitor.set_recent_fair_value_provider(_fair(recent))
    position.update(entry_price=87)
    book.bid, book.ask = bid, bid + 1
    return monitor, _held(monitor, position, held)


@pytest.mark.asyncio
@pytest.mark.parametrize("checked", [0.943, None], ids=["checked", "recent_only"])
@pytest.mark.parametrize("held", [20, 90])
@pytest.mark.parametrize("bid,expected", [(90, "holding"), (91, "holding"), (92, "convergence"), (93, "convergence")])
async def test_a_winner_is_held_until_kalshi_reaches_pinnacle(bid, expected, held, checked):
    monitor, position = _fire(bid, checked=checked, recent=0.943, held=held)
    result = await monitor._check_exit_conditions(position)
    assert result.reason == expected and result.should_exit is (expected == "convergence")


@pytest.mark.asyncio
async def test_a_small_profit_is_taken_when_pinnacle_has_no_price():
    monitor, position = _fire(90, checked=None, recent=None, held=20)
    result = await monitor._check_exit_conditions(position)
    assert result.should_exit and result.reason == "break_even"


@pytest.mark.asyncio
async def test_a_pinnacle_reversal_sells_on_the_recent_price_alone():
    monitor, position = _fire(85, checked=None, recent=0.80, held=20)
    result = await monitor._check_exit_conditions(position)
    assert result.should_exit and result.reason == "edge_gone"
    # Judged for this check only: the stored target remains the verified one.
    target = monitor.position_targets["TEST:yes"]
    assert target["target_price"] == 92 and target["fair_value_status"] == "unverified"


@pytest.mark.asyncio
async def test_a_failing_recent_price_is_no_price():
    monitor, position = _fire(85, checked=None, recent=None, held=20)

    async def broken(ticker, side):
        raise RuntimeError("feed")
    monitor.set_recent_fair_value_provider(broken)
    assert not (await monitor._check_exit_conditions(position)).should_exit


# --- A lost Kalshi book, and sellers pulling their quotes --------------------

@pytest.mark.asyncio
@pytest.mark.parametrize("recent", [0.65, None], ids=["edge_on_frozen_book", "no_price"])
async def test_a_frozen_kalshi_book_does_not_extend_the_hold(recent):
    monitor, position, book, _ = setup(reason="timeout", size=8, depth=100)
    monitor.set_recent_fair_value_provider(_fair(recent))
    book.age = 25
    result = await monitor._check_exit_conditions(_held(monitor, position, 90))
    assert result.should_exit and result.reason == "timeout"


@pytest.mark.asyncio
async def test_a_brief_book_gap_keeps_the_hold_and_a_long_one_ends_it(monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr("src.strategy.exit_monitor.time.monotonic", lambda: clock[0])
    monitor, position, book, _ = setup(reason="timeout", size=8, depth=100)
    monitor.set_recent_fair_value_provider(_fair(0.65))
    book.ready = False  # a resync
    for _ in range(2):
        await monitor._check_exit_conditions(_held(monitor, position, 90))
        assert not position.get("urgent_exit")
        clock[0] += 4
        book.ready = True  # back in time: the next gap starts afresh
        await monitor._check_exit_conditions(_held(monitor, position, 90))
        assert not position.get("urgent_exit")
        book.ready = False
    await monitor._check_exit_conditions(_held(monitor, position, 90))
    clock[0] += 5
    await monitor._check_exit_conditions(_held(monitor, position, 90))
    assert position["urgent_exit"]["reason"] == "timeout"


@pytest.mark.asyncio
@pytest.mark.parametrize("held", [20, 90])
async def test_sellers_pulling_their_quotes_do_not_sell_the_position(held):
    # Bid and Pinnacle unchanged; the ask jumps from 87 to 93 (or away to 99).
    for ask in (93, 99):
        monitor, position = _fire(86, checked=None, recent=0.92, held=held)
        monitor.orderbook_manager.ask = ask
        result = await monitor._check_exit_conditions(position)
        assert not result.should_exit and not position.get("urgent_exit")


@pytest.mark.asyncio
async def test_a_reversal_still_sells_through_a_wide_spread():
    monitor, position = _fire(86, checked=None, recent=0.80, held=20)
    monitor.orderbook_manager.ask = 93
    result = await monitor._check_exit_conditions(position)
    assert result.should_exit and result.reason == "edge_gone" and result.exit_price == 86
