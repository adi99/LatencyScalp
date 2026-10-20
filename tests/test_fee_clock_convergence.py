"""Kalshi fee model, UTC hold time, and convergence-target regressions."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import main
from config import Config
from main import LatencyBot
from src.strategy.exit_monitor import PositionExitMonitor
from src.strategy.executor import TradeExecutor
from src.strategy.position_manager import PositionManager
from src.utils.liquidity_filter import FeeCalculator, kalshi_order_fee
from tests.test_emergency_exits import setup as _exit_setup
from tests.test_main_orchestration import _bot
from tests.test_terminal_order_reconciliation import _executor, _fill
from tests.factories import make_executor


# --- #9: one per-order fee model -------------------------------------------

@pytest.mark.parametrize("price,size,coefficient,expected", [
    (50, 100, .07, 1.75),    # float math gives 1.7500000000000002 -> $1.76
    (50, 1, .07, .02),
    (30, 10, .07, .15),
    (50, 100, .0175, .44),   # maker: ceil(0.4375)
    (1, 1, .07, .01),
])
def test_order_fee_rounds_up_once_per_order(price, size, coefficient, expected):
    assert kalshi_order_fee(price, size, coefficient) == pytest.approx(expected)


def test_order_fee_zones_and_limits():
    assert kalshi_order_fee(50, 0, .07) == 0.0
    assert kalshi_order_fee(3, 10, .07, fee_free_min_price=5) == 0.0
    assert kalshi_order_fee(97, 10, .07, fee_free_max_price=95) == 0.0
    assert kalshi_order_fee(50, 100, .07, max_fee=.01) == pytest.approx(1.00)
    assert kalshi_order_fee(1, 10, .07, min_fee=.02) == pytest.approx(.20)


def test_round_trip_is_one_entry_and_one_exit_order():
    calculator = FeeCalculator()
    # Per-contract rounding used to charge 100 x 2c each way ($4.00).
    assert calculator.calculate_fees(100, 50) == pytest.approx(3.50)
    # Exit fees are charged at the exit price, not the entry price.
    assert calculator.calculate_fees(10, 50, exit_price=90) == pytest.approx(.18 + .07)
    assert calculator.calculate_one_way_fees(100, 50) == pytest.approx(1.75)


def test_configured_maker_coefficient_is_used():
    assert FeeCalculator(maker_fee_coefficient=.01).order_fee(100, 50, is_maker=True) == pytest.approx(.25)
    assert FeeCalculator().order_fee(100, 50, is_maker=True) == pytest.approx(.44)


def test_edge_and_profit_checks_use_expected_exit_price():
    calculator = FeeCalculator(min_profit_after_fees=0)
    # 10 contracts: entry at 50c ($0.18) and exit at 90c ($0.07).
    assert calculator.adjust_edge_for_fees(.10, 50, 10, exit_price=90) == pytest.approx(.075)
    assert calculator.calculate_profit_after_fees(.10, 50, 10, exit_price=90) == pytest.approx(.75)
    ok, per_contract, _ = calculator.is_profitable(.10, 50, 10, exit_price=90)
    assert ok and per_contract == pytest.approx(.075)


@pytest.mark.parametrize("price", [1, 7, 33, 50, 68, 99])
@pytest.mark.parametrize("size", [1, 3, 10, 57, 100])
@pytest.mark.parametrize("is_maker", [False, True])
def test_entry_fill_and_exit_estimates_agree(price, size, is_maker):
    calculator = FeeCalculator(
        fee_coefficient=Config.KALSHI_FEE_COEFFICIENT,
        maker_fee_coefficient=Config.KALSHI_MAKER_FEE_COEFFICIENT,
        min_fee=Config.KALSHI_MIN_FEE, max_fee=Config.KALSHI_MAX_FEE,
        fee_free_min_price=Config.KALSHI_FEE_FREE_MIN_PRICE,
        fee_free_max_price=Config.KALSHI_FEE_FREE_MAX_PRICE,
    )
    executor = make_executor()
    monitor = PositionExitMonitor(None, None, None, Config)

    expected = calculator.order_fee(size, price, is_maker)
    assert executor._calculate_estimated_fill_fee(price, size, is_maker) == pytest.approx(expected)
    assert monitor._calculate_kalshi_fee(price, size, is_maker) == pytest.approx(expected)


@pytest.mark.parametrize("ask,edge,expected", [
    (52, .07, 59), (52, None, None), (95, .10, 99), (2, -.05, 1),
])
def test_expected_exit_price(ask, edge, expected):
    assert LatencyBot._expected_exit_price(ask, edge) == expected


@pytest.mark.asyncio
async def test_entry_fee_checks_receive_expected_exit_price(monkeypatch):
    bot = _bot()
    bot.opportunity_scorer = None
    bot._capture_strategy_evaluation = AsyncMock()
    bot._validate_entry_orderbook = Mock(return_value=True)
    liquidity = Mock(return_value=(True, "ok"))
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees", liquidity)
    monkeypatch.setattr(main.Config, "MIN_EDGE_THRESHOLD", .05)

    await bot._evaluate_opportunity(
        "HOME", .60, 52, 49, "Home",
        kalshi_yes_bid=51, kalshi_no_bid=44,
    )

    # Fair 60c minus the 1c spread: the modelled exit is at 59c.
    yes_adjust = bot.fee_calculator.adjust_edge_for_fees.call_args_list[0].kwargs
    assert yes_adjust["exit_price"] == 59
    assert liquidity.call_args.kwargs["exit_price"] == 59
    # The first profit check is the strategy's own; the execution-value
    # estimate then prices its modelled exit bid separately.
    assert bot.fee_calculator.calculate_profit_after_fees.call_args_list[0].kwargs["exit_price"] == 59


@pytest.mark.asyncio
async def test_selective_revalidation_passes_expected_exit_price(monkeypatch):
    bot = _bot()
    liquidity = Mock(return_value=(True, "ok"))
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees", liquidity)
    monkeypatch.setattr(main.Config, "MIN_EDGE_THRESHOLD", .05)
    bot._validate_entry_orderbook = Mock(return_value=True)
    bot._resolve_fresh_pinnacle_price = AsyncMock(return_value=.60)
    bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(51, 52))

    assert await bot._revalidate_selective_opportunity(
        SimpleNamespace(ticker="HOME", side="yes", execution={}, price=52, size=2)
    )
    assert bot.fee_calculator.adjust_edge_for_fees.call_args.kwargs["exit_price"] == 59
    assert liquidity.call_args.kwargs["exit_price"] == 59


# --- #10: hold time in UTC -------------------------------------------------

@pytest.mark.asyncio
async def test_positions_record_timezone_aware_utc_entry_times():
    pm = PositionManager(1000, 300)
    await pm.add_position("TEST", "yes", 5, 50, .1)
    position = pm.positions["TEST:yes"]
    assert position["entry_time"].tzinfo is timezone.utc
    assert position["lots"][0]["entry_time"].tzinfo is timezone.utc


class _NewYorkClock(datetime):
    """A clock whose naive now() is New York wall-clock time."""

    frozen = None  # aware UTC instant
    utc_offset_hours = 0

    @classmethod
    def now(cls, tz=None):
        if tz is not None:
            return cls.frozen.astimezone(tz)
        return (cls.frozen + timedelta(hours=cls.utc_offset_hours)).replace(tzinfo=None)


@pytest.mark.asyncio
async def test_hold_time_is_unaffected_by_daylight_saving_fall_back(monkeypatch):
    for module in ("src.strategy.position_manager", "src.strategy.exit_monitor"):
        monkeypatch.setattr(f"{module}.datetime", _NewYorkClock)

    # Enter at 01:30 EDT (05:30 UTC).
    _NewYorkClock.frozen = datetime(2026, 11, 1, 5, 30, tzinfo=timezone.utc)
    _NewYorkClock.utc_offset_hours = -4
    pm = PositionManager(1000, 300)
    await pm.add_position("TEST", "yes", 4, 50, .1)

    # 40 minutes later clocks have fallen back: it is 01:10 EST (06:10 UTC).
    # The local wall clock reads 20 minutes *earlier* than the entry, so a
    # local-time hold timer would not time out for another 80 minutes.
    _NewYorkClock.frozen = datetime(2026, 11, 1, 6, 10, tzinfo=timezone.utc)
    _NewYorkClock.utc_offset_hours = -5
    monitor, _position, _book, _index = _exit_setup("yes", "timeout", size=4, depth=100)
    position = await pm.get_position("TEST", "yes")

    condition = await monitor._check_exit_conditions(position)

    assert condition.reason == "timeout"
    assert condition.exit_size == 4


@pytest.mark.asyncio
@pytest.mark.parametrize("entered", [
    datetime.now(timezone.utc) - timedelta(seconds=90),
    datetime.now(timezone(timedelta(hours=5, minutes=30))) - timedelta(seconds=90),
])
async def test_hold_time_accepts_utc_and_offset_times(entered):
    monitor, position, _book, _index = _exit_setup("yes", "timeout", size=4, depth=100)
    position["entry_time"] = entered

    assert (await monitor._check_exit_conditions(position)).reason == "timeout"


# --- #11: convergence target ------------------------------------------------

@pytest.mark.asyncio
async def test_convergence_target_is_rounded_not_truncated():
    e, monitor, metadata = await _executor()
    metadata["pinnacle_price"] = .58  # .58 * 100 == 57.99999999999999

    await e.handle_fill_update(_fill(metadata, size=5))

    assert monitor.position_targets["TEST:yes"]["target_price"] == 58
    assert e.position_manager.positions["TEST:yes"]["pinnacle_target_price"] == 58


def _convergence_monitor(bid, ask, target=60):
    monitor, position, book, _index = _exit_setup("yes", "stop_loss", size=8, depth=100)
    position.update(
        entry_price=50, pinnacle_target_price=target,
        entry_time=datetime.now(timezone.utc) - timedelta(seconds=20),
    )
    monitor.register_reconciled_position(position)
    monitor.config.CONVERGENCE_THRESHOLD_CENTS = 2
    book.bid, book.ask = bid, ask
    return monitor, position


@pytest.mark.asyncio
async def test_repriced_market_with_a_spread_counts_as_converged():
    # Ask 61 is past fair 60; the 57 bid is 3c below it because of the spread.
    monitor, position = _convergence_monitor(57, 61)
    condition = await monitor._check_exit_conditions(position)
    assert condition.reason == "convergence"
    assert condition.exit_price == 57


@pytest.mark.asyncio
async def test_market_past_the_target_counts_as_converged():
    monitor, position = _convergence_monitor(66, 68)
    assert (await monitor._check_exit_conditions(position)).reason == "convergence"


@pytest.mark.asyncio
async def test_market_short_of_the_target_has_not_converged():
    monitor, position = _convergence_monitor(55, 57)
    assert (await monitor._check_exit_conditions(position)).reason != "convergence"
