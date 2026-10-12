"""Quarter-Kelly sizing against the bankroll, capped per trade."""

import math
from unittest.mock import AsyncMock, Mock

import pytest

import config
import main
from src.strategy.position_manager import PositionManager
from tests.test_main_orchestration import _bot

# Fair 59%, ask 52c: Kelly = 0.07 / 0.48 * 0.25 = 3.65% of bankroll.
EDGE, PRICE = .07, 52
TICKER = "KXNBA-26SEP28-LALBOS-LAL"


def _manager(**kwargs):
    return PositionManager(1000, 300, **kwargs)


def _kelly(edge, price, bankroll=1000, fraction=.25):
    p = price / 100
    return math.floor(fraction * edge / (1 - p) * bankroll / p + 1e-9)


@pytest.mark.asyncio
async def test_size_is_a_fraction_of_bankroll_not_remaining_capacity():
    # $1000 bankroll * 3.65% = $36.46 -> 70 contracts at 52c. Sizing against
    # the $300 correlated cap instead would give 21.
    assert await _manager().calculate_position_size(TICKER, EDGE, PRICE) == _kelly(EDGE, PRICE) == 70


@pytest.mark.asyncio
async def test_size_grows_with_the_edge():
    pm = _manager()
    sizes = [await pm.calculate_position_size(TICKER, edge, PRICE) for edge in (.05, .1, .15)]
    assert sizes == [_kelly(edge, PRICE) for edge in (.05, .1, .15)] == [50, 100, 150]
    assert await pm.calculate_position_size(TICKER, 0, PRICE) == 0
    assert await pm.calculate_position_size(TICKER, -.01, PRICE) == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("price", [0, 100, -5])
async def test_impossible_prices_size_to_zero(price):
    assert await _manager().calculate_position_size(TICKER, EDGE, price) == 0


@pytest.mark.asyncio
async def test_kelly_fraction_is_configurable():
    half = _manager(kelly_fraction=.5)
    assert await half.calculate_position_size(TICKER, EDGE, PRICE) == _kelly(EDGE, PRICE, fraction=.5) == 140


@pytest.mark.asyncio
async def test_unrelated_exposure_does_not_shrink_new_trades():
    pm = _manager()
    await pm.add_position("KXNFL-26SEP28-KCBUF-KC", "yes", 900, 50, .1)  # $450 elsewhere
    assert await pm.calculate_position_size(TICKER, EDGE, PRICE) == 70


@pytest.mark.asyncio
async def test_remaining_capacity_still_caps_size():
    pm = _manager()
    await pm.add_position("KXNBA-26SEP28-LALBOS-BOS", "yes", 580, 50, .1)  # $290 same game
    # Only $10 of correlated capacity remains: 19 contracts at 52c.
    assert await pm.calculate_position_size(TICKER, EDGE, PRICE) == 19


@pytest.mark.asyncio
async def test_explicit_bankroll_overrides_total_exposure():
    assert await _manager(bankroll=500).calculate_position_size(TICKER, EDGE, PRICE) == 35


@pytest.mark.asyncio
@pytest.mark.parametrize("price", [60, 90])
async def test_no_per_trade_dollar_limit(price):
    # Kelly at 90c and a 7c edge stakes 17.5% of $1000: 194 contracts ($175).
    assert await _manager().calculate_position_size(TICKER, EDGE, price) == _kelly(EDGE, price)
    with pytest.raises(TypeError):
        _manager(max_trade_dollars=15)


@pytest.mark.asyncio
async def test_reservations_size_against_bankroll():
    approved = await _manager().reserve_pending_order(
        client_order_id="c1", ticker=TICKER, side="yes", action="buy", size=1000, price=PRICE, edge=EDGE,
    )
    assert approved == 70


def test_bot_passes_the_sizing_settings(monkeypatch):
    from tests.test_main_initialization import _replace_components
    _replace_components(monkeypatch)
    monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
    monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
    for name, value in (("KELLY_FRACTION", .1), ("KALSHI_FEE_COEFFICIENT", .07)):
        monkeypatch.setattr(main.Config, name, value)
    main.LatencyBot()
    kwargs = main.PositionManager.call_args.kwargs
    assert (kwargs["kelly_fraction"], kwargs["fee_coefficient"]) == (.1, .07)
    assert "risk_per_trade" not in kwargs and "max_trade_dollars" not in kwargs


@pytest.mark.parametrize("submissions_enabled,expected", [(True, 0.0), (False, 1000.0)])
def test_bankroll_starts_empty_when_orders_are_sent(monkeypatch, submissions_enabled, expected):
    # Demo and live size only against equity read from the accounts; shadow
    # and replay start from the paper bankroll.
    from tests.test_main_initialization import _replace_components
    _replace_components(monkeypatch)
    monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
    monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
    monkeypatch.setattr(main.Config, "SUBMISSIONS_ENABLED", submissions_enabled)
    monkeypatch.setattr(main.Config, "EFFECTIVE_MAX_TOTAL_EXPOSURE", 1000.0)
    main.LatencyBot()
    assert main.PositionManager.call_args.kwargs["max_total_exposure"] == expected


@pytest.mark.parametrize("name,value,message", [
    ("KELLY_FRACTION", 0.0, "KELLY_FRACTION must be in (0, 1], got 0.0"),
    ("KELLY_FRACTION", 1.5, "KELLY_FRACTION must be in (0, 1], got 1.5"),
])
def test_sizing_settings_are_validated(name, value, message):
    errors = type("TestConfig", (config.Config,), {name: value}).validate()
    assert any(message in error for error in errors)


def test_sizing_defaults():
    c = config.Config
    assert c.KELLY_FRACTION == .25
    for removed in ("RISK_PER_TRADE_PCT", "STOP_SLIPPAGE_CENTS", "MAX_TRADE_DOLLARS",
                    "EFFECTIVE_MAX_TRADE_DOLLARS", "MAX_POSITION_SIZE"):
        assert not hasattr(c, removed)


def _fee_bot(monkeypatch, fee=.02):
    bot = _bot()
    bot.opportunity_scorer = None
    bot._capture_strategy_evaluation = AsyncMock()
    bot._validate_entry_orderbook = Mock(return_value=True)
    bot.fee_calculator.adjust_edge_for_fees = Mock(side_effect=lambda edge, **_: edge - fee)
    monkeypatch.setattr(
        "src.utils.liquidity_filter.check_market_liquidity_and_fees",
        Mock(return_value=(True, "ok")),
    )
    monkeypatch.setattr(main.Config, "MIN_EDGE_THRESHOLD", .03)
    return bot


@pytest.mark.asyncio
async def test_entry_sizes_on_fee_adjusted_edge(monkeypatch):
    bot = _fee_bot(monkeypatch)
    await bot._evaluate_opportunity(
        "HOME", .60, 52, 49, "Home", True,
        kalshi_yes_bid=51, kalshi_no_bid=44,
    )

    # Exit-adjusted edge 7c, minus 2c round-trip fees.
    sized_edge = bot.position_manager.calculate_position_size.await_args.kwargs["edge"]
    assert sized_edge == pytest.approx(.05)
    assert bot.executor.execute_trade.await_args.kwargs["sizing_edge"] == pytest.approx(.05)


@pytest.mark.asyncio
async def test_selective_revalidation_sizes_on_fee_adjusted_edge(monkeypatch):
    bot = _fee_bot(monkeypatch)
    opportunity = Mock(ticker="HOME", side="yes", execution={}, price=52, size=2)
    bot._resolve_fresh_pinnacle_price = AsyncMock(return_value=.60)
    bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(51, 52))

    result = await bot._revalidate_selective_opportunity(opportunity)

    assert result["sizing_edge"] == pytest.approx(.05)
    sized_edge = bot.position_manager.calculate_position_size.await_args.kwargs["edge"]
    assert sized_edge == pytest.approx(.05)


@pytest.mark.asyncio
async def test_no_contract_limit_per_market_when_none():
    # Quarter Kelly on $1000 at a 15c edge and 80c: 0.25 x 0.15 / 0.2 = 18.75%
    # of bankroll = $187.50 -> 234 contracts; nothing but exposure caps it.
    pm = PositionManager(1000, 1000)
    assert await pm.calculate_position_size(TICKER, .15, 80) == _kelly(.15, 80) == 234
    # Already holding 1100 contracts of this market ($880): no contract limit
    # stops more, only the $120 of exposure left (150 contracts).
    await pm.add_position(TICKER, "yes", 1100, 80, .15)
    assert await pm.calculate_position_size(TICKER, .15, 80) == int((1000 - 880) / .8) == 150


def test_bot_sets_no_contract_limit(monkeypatch):
    from tests.test_main_initialization import _replace_components
    _replace_components(monkeypatch)
    monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
    monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
    main.LatencyBot()
    assert "max_position_size" not in main.PositionManager.call_args.kwargs
    assert not hasattr(config.Config, "MAX_POSITION_SIZE")


def test_contract_limit_is_not_a_setting():
    from src.dashboard.preferences import FIELDS
    assert "MAX_POSITION_SIZE" not in FIELDS
