"""The sizing bankroll is the trading accounts' equity, read from the exchanges."""

import logging
from types import SimpleNamespace

import pytest

from src.strategy.executor import TradeExecutor
from src.strategy.position_manager import PositionManager
from tests.test_continuous_reconciliation import _executor
from tests.factories import make_executor

TICKER = "KXNBA-26SEP28-LALBOS-LAL"


# --- PositionManager.set_bankroll -------------------------------------------

@pytest.mark.asyncio
async def test_set_bankroll_moves_sizing_and_the_exposure_cap():
    pm = PositionManager(1000, 1000)
    before = await pm.calculate_position_size(TICKER, .07, 52)
    pm.set_bankroll(100.0)
    assert (pm.bankroll, pm.max_total_exposure) == (100.0, 100.0)
    # Quarter Kelly: 0.25 x 0.07 / 0.48 of $100 = $3.65 -> 7 contracts at 52c.
    assert await pm.calculate_position_size(TICKER, .07, 52) == 7 < before
    pm.set_bankroll(0)
    assert await pm.calculate_position_size(TICKER, .07, 52) == 0


@pytest.mark.parametrize("value", [float("nan"), float("inf"), None, True, "100"])
def test_set_bankroll_rejects_unusable_values(value):
    pm = PositionManager(1000, 1000)
    with pytest.raises(ValueError):
        pm.set_bankroll(value)
    assert pm.bankroll == 1000


def test_negative_bankroll_is_treated_as_empty():
    pm = PositionManager(1000, 1000)
    pm.set_bankroll(-5)
    assert (pm.bankroll, pm.max_total_exposure) == (0.0, 0.0)


def test_only_material_bankroll_changes_are_logged_at_info(caplog):
    pm = PositionManager(1000, 1000)
    with caplog.at_level(logging.DEBUG, logger="src.strategy.position_manager"):
        pm.set_bankroll(100.0)   # first value: info
        pm.set_bankroll(101.0)   # 1% mark move: debug
        pm.set_bankroll(80.0)    # -21%: info
    levels = [r.levelno for r in caplog.records if "Bankroll set" in r.getMessage()]
    assert levels == [logging.INFO, logging.DEBUG, logging.INFO]


# --- Executor._update_bankroll ------------------------------------------------

def _bare_executor(*, submissions_enabled, multiplier=1.0):
    executor = make_executor()
    executor.position_manager = PositionManager(1000, 1000)
    executor.submissions_enabled = submissions_enabled
    executor._config_value = lambda name, default: (
        multiplier if name == "DEPLOYMENT_ALLOCATION_MULTIPLIER" else default)
    return executor


@pytest.mark.parametrize("submissions_enabled", [True, False])
def test_equity_is_cash_plus_open_positions_in_dollars(submissions_enabled):
    executor = _bare_executor(submissions_enabled=submissions_enabled)
    # Cents, as Kalshi and the venue router report them: $80 cash + $25 positions.
    assert executor._update_bankroll({"balance": 8000, "portfolio_value": 2500}) == 105.0
    assert executor.position_manager.bankroll == 105.0


def test_deployment_allocation_scales_the_equity():
    executor = _bare_executor(submissions_enabled=True, multiplier=.1)
    assert executor._update_bankroll({"balance": 10_000, "portfolio_value": 0}) == pytest.approx(10.0)


def test_empty_account_stops_entries_when_orders_are_sent():
    executor = _bare_executor(submissions_enabled=True)
    assert executor._update_bankroll({"balance": 0, "portfolio_value": 0}) == 0.0
    assert executor.position_manager.bankroll == 0.0


def test_empty_account_keeps_the_paper_bankroll_in_shadow():
    executor = _bare_executor(submissions_enabled=False)
    assert executor._update_bankroll({"balance": 0, "portfolio_value": 0}) is None
    assert executor.position_manager.bankroll == 1000


@pytest.mark.parametrize("balance", [
    None, [], {}, {"balance": 100}, {"balance": "x", "portfolio_value": 0},
    {"balance": float("nan"), "portfolio_value": 0}, {"balance": -100, "portfolio_value": 0},
    {"balance": None, "portfolio_value": 0},
])
def test_unreadable_balances_change_nothing(balance):
    executor = _bare_executor(submissions_enabled=True)
    assert executor._update_bankroll(balance) is None
    assert executor.position_manager.bankroll == 1000


def test_position_manager_without_bankroll_support_is_left_alone():
    executor = _bare_executor(submissions_enabled=True)
    executor.position_manager = SimpleNamespace()
    assert executor._update_bankroll({"balance": 100, "portfolio_value": 0}) is None


# --- reconciliation applies it ----------------------------------------------

@pytest.mark.asyncio
async def test_startup_reconciliation_sets_the_bankroll_from_both_venues():
    # The venue router reports Kalshi + Polymarket together: $60 + $40 cash.
    executor = await _executor(balance={
        "balance": 10_000, "portfolio_value": 0,
        "venues": {"kalshi": {"balance": 6000}, "polymarket": {"balance": 4000}},
    })
    await executor.reconcile_state()
    assert executor.position_manager.bankroll == 100.0
    assert executor.position_manager.max_total_exposure == 100.0
    assert await executor.position_manager.calculate_position_size(TICKER, .07, 52) == 7


@pytest.mark.asyncio
async def test_each_reconciliation_follows_deposits_and_losses():
    executor = await _executor(balance={"balance": 10_000, "portfolio_value": 0})
    await executor.run_continuous_reconciliation_once()
    assert executor.position_manager.bankroll == 100.0

    executor.kalshi_client.get_balance.return_value = {"balance": 25_000, "portfolio_value": 0}
    await executor.run_continuous_reconciliation_once()
    assert executor.position_manager.bankroll == 250.0


# --- per-venue cash cap -------------------------------------------------------

PM = "PM-1234567890"


def _per_contract(price, fee=.07):
    p = price / 100
    return p + fee * p * (1 - p)  # the order plus its entry fee


@pytest.mark.asyncio
async def test_no_order_spends_more_than_its_venue_holds():
    pm = PositionManager(1000, 1000)   # quarter Kelly alone: 70 contracts at 52c
    pm.set_venue_cash({"kalshi": 10.0, "polymarket": 0.0})
    assert await pm.calculate_position_size(TICKER, .07, 52) == int(10 / _per_contract(52)) == 18
    assert await pm.calculate_position_size(PM, .07, 52) == 0


@pytest.mark.asyncio
async def test_without_a_balance_read_there_is_no_cash_cap():
    pm = PositionManager(1000, 1000)
    pm.set_venue_cash({"kalshi": 10.0})
    assert await pm.calculate_position_size(PM, .07, 52) == 70
    assert await PositionManager(1000, 1000).calculate_position_size(TICKER, .07, 52) == 70


@pytest.mark.asyncio
async def test_spending_since_the_read_comes_off_that_venue_only():
    pm = PositionManager(1000, 1000)
    pm.set_venue_cash({"kalshi": 10.0, "polymarket": 10.0})
    await pm.add_position("KXNFL-26SEP28-KCBUF-KC", "yes", 10, 50, .1)   # $5 filled on Kalshi
    await pm.reserve_pending_order(client_order_id="k2", ticker="KXNHL-26SEP28-BOSNYR-BOS", side="yes",
                                   action="buy", size=4, price=50, edge=.07)  # $2 pending on Kalshi
    assert await pm.calculate_position_size(TICKER, .07, 52) == int(3 / _per_contract(52)) == 5
    assert await pm.calculate_position_size(PM, .07, 52) == int(10 / _per_contract(52))


@pytest.mark.asyncio
async def test_positions_held_at_the_read_are_not_counted_twice():
    pm = PositionManager(1000, 1000)
    await pm.add_position("KXNFL-26SEP28-KCBUF-KC", "yes", 10, 50, .1)
    pm.set_venue_cash({"kalshi": 10.0})       # cash already excludes that position
    assert await pm.calculate_position_size(TICKER, .07, 52) == 18


@pytest.mark.asyncio
@pytest.mark.parametrize("ticker,venue", [(TICKER, "kalshi"), (PM, "polymarket")])
@pytest.mark.parametrize("exit_price", [40, 60])
async def test_cash_uses_actual_partial_exit_proceeds_and_all_fees(ticker, venue, exit_price):
    pm = PositionManager(1000, 1000)
    pm.set_venue_cash({"kalshi": 10.0, "polymarket": 10.0})
    await pm.add_position(ticker, "yes", 10, 50, .1, entry_fee=.18)
    await pm.deduct_fees_from_daily_pnl(.18, ticker=ticker)
    assert pm._venue_cash_available_unlocked(venue) == pytest.approx(4.82)
    await pm.close_position(ticker, exit_price, size=4, side="yes")
    await pm.deduct_fees_from_daily_pnl(.07, ticker=ticker)
    expected = 10 - 5 - .18 + 4 * exit_price / 100 - .07
    assert pm._venue_cash_available_unlocked(venue) == pytest.approx(expected)
    # A refresh includes earlier fills; subsequent fills must not double-count them.
    pm.set_venue_cash({venue: expected})
    await pm.close_position(ticker, exit_price, side="yes")
    await pm.deduct_fees_from_daily_pnl(.11, ticker=ticker)
    expected += 6 * exit_price / 100 - .11
    assert pm._venue_cash_available_unlocked(venue) == pytest.approx(expected)
    assert await pm.calculate_position_size(ticker, .07, 52) == int(expected / _per_contract(52))
    other = "kalshi" if venue == "polymarket" else "polymarket"
    assert pm._venue_cash_available_unlocked(other) == 10


@pytest.mark.asyncio
async def test_balance_refresh_keeps_unsent_buy_cash_reserved():
    pm = PositionManager(1000, 1000)
    pm.set_venue_cash({"kalshi": 10.0})
    await pm.reserve_pending_order(client_order_id="queued", ticker=TICKER, side="yes",
                                   action="buy", size=10, price=50, edge=.1)
    pm.set_venue_cash({"kalshi": 10.0})
    assert pm._venue_cash_available_unlocked("kalshi") == 5
    await pm.add_position(TICKER, "yes", 4, 49, .1)
    await pm.release_pending_order("queued", filled_size=4)
    assert pm._venue_cash_available_unlocked("kalshi") == pytest.approx(5.04)
    await pm.release_pending_order("queued")
    assert pm._venue_cash_available_unlocked("kalshi") == pytest.approx(8.04)


@pytest.mark.asyncio
async def test_reservations_respect_the_venue_cash():
    pm = PositionManager(1000, 1000)
    pm.set_venue_cash({"polymarket": 5.0})
    approved = await pm.reserve_pending_order(client_order_id="p1", ticker=PM, side="yes",
                                              action="buy", size=100, price=52, edge=.07,
                                              risk_context={'min_order_size': 5})
    assert approved == int(5 / _per_contract(52)) == 9


@pytest.mark.parametrize("cash", [float("nan"), None, True, "5"])
def test_unusable_venue_cash_is_rejected(cash):
    with pytest.raises(ValueError):
        PositionManager(1000, 1000).set_venue_cash({"kalshi": cash})


@pytest.mark.parametrize("balance,expected", [
    ({"balance": 9000, "portfolio_value": 0,
      "venues": {"kalshi": {"balance": 9000}, "polymarket": {"balance": 1000}}},
     {"kalshi": 90.0, "polymarket": 10.0}),
    ({"balance": 2500, "portfolio_value": 700}, {"kalshi": 25.0}),        # Kalshi client alone
    ({"balance": 1, "portfolio_value": 0, "venues": {"kalshi": {}}}, None),
    ({"balance": 1, "portfolio_value": 0, "venues": {"kalshi": {"balance": -1}}}, None),
    ({"balance": 1, "portfolio_value": 0, "venues": {"kalshi": None}}, None),
])
def test_cash_is_read_per_venue(balance, expected):
    assert TradeExecutor._venue_cash_dollars(balance) == expected


def test_unreadable_venue_cash_still_sets_the_bankroll():
    executor = _bare_executor(submissions_enabled=True)
    balance = {"balance": 5000, "portfolio_value": 0, "venues": {"kalshi": {"balance": "x"}}}
    assert executor._update_bankroll(balance) == 50.0
    assert executor.position_manager._venue_cash == {}


@pytest.mark.asyncio
async def test_reconciliation_caps_each_venue_at_its_own_cash():
    # $100 in total, but only $10 of it on Polymarket.
    executor = await _executor(balance={
        "balance": 10_000, "portfolio_value": 0,
        "venues": {"kalshi": {"balance": 9000}, "polymarket": {"balance": 1000}},
    })
    executor.position_manager.kelly_fraction = 1.0
    await executor.reconcile_state()
    pm = executor.position_manager
    assert pm.bankroll == 100.0
    assert await pm.calculate_position_size(TICKER, .07, 52) == 28      # full Kelly on $100
    assert await pm.calculate_position_size(PM, .07, 52) == int(10 / _per_contract(52)) == 18
