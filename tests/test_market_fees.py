"""Fees follow each market's Kalshi series fee type/multiplier and event overrides."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.kalshi.async_client import KalshiAsyncClient
from src.matching.market_index import KalshiMarketIndex
from src.strategy.executor_payloads import ExchangePayloadMixin
from src.strategy.exit_monitor import PositionExitMonitor
from src.utils.fee_schedule import MarketFee, fee_coefficient
from src.utils.liquidity_filter import FeeCalculator
from tests.main.orchestration_helpers import _bot
from tests.factories import make_executor, make_exit_monitor, make_kalshi_client, make_market_index


def _coefficient(fee_type, multiplier, *, is_maker):
    return fee_coefficient(
        MarketFee(fee_type, multiplier), is_maker=is_maker,
        base_taker_coefficient=0.07, default_maker_coefficient=0.0175,
    )


@pytest.mark.parametrize("fee_type,multiplier,taker,maker", [
    ("quadratic", 1, 0.07, 0.0),                           # makers pay nothing
    ("quadratic_with_maker_fees", 1, 0.07, 0.0175),        # 0.25 of taker
    ("quadratic_with_combo_maker_fees", 1, 0.07, 0.035),   # 0.5 of taker
    ("quadratic_with_maker_fees", 0.5, 0.035, 0.00875),    # multiplier scales both
])
def test_coefficients_follow_fee_type_and_multiplier(fee_type, multiplier, taker, maker):
    assert _coefficient(fee_type, multiplier, is_maker=False) == pytest.approx(taker)
    assert _coefficient(fee_type, multiplier, is_maker=True) == pytest.approx(maker)


@pytest.mark.parametrize("market_fee", [None, MarketFee("flat", 1)])
def test_unknown_or_flat_fees_use_configured_coefficients(market_fee):
    kwargs = dict(base_taker_coefficient=0.07, default_maker_coefficient=0.0175)
    assert fee_coefficient(market_fee, is_maker=False, **kwargs) == 0.07
    assert fee_coefficient(market_fee, is_maker=True, **kwargs) == 0.0175


def test_event_override_takes_precedence_over_series():
    series = {"fee_type": "quadratic", "fee_multiplier": 1}

    assert MarketFee.resolve(series) == MarketFee("quadratic", 1.0)
    assert MarketFee.resolve(
        series, {"fee_type_override": "quadratic_with_maker_fees", "fee_multiplier_override": 0.5}
    ) == MarketFee("quadratic_with_maker_fees", 0.5)
    # An override without its own multiplier keeps the series multiplier.
    assert MarketFee.resolve(
        series, {"fee_type_override": "flat", "fee_multiplier_override": None}
    ) == MarketFee("flat", 1.0)
    # A multiplier override alone keeps the series fee type.
    assert MarketFee.resolve(
        series, {"fee_type_override": None, "fee_multiplier_override": 2}
    ) == MarketFee("quadratic", 2.0)


def test_sdk_enum_fee_types_are_normalized():
    enum_like = SimpleNamespace(value="quadratic")
    assert MarketFee.resolve({"fee_type": enum_like, "fee_multiplier": 1}).fee_type == "quadratic"


@pytest.mark.parametrize("series", [None, {}, {"fee_type": "quadratic"}, {"fee_type": "quadratic", "fee_multiplier": -1}])
def test_incomplete_fee_data_is_unknown(series):
    assert MarketFee.resolve(series) is None


def test_calculator_uses_market_multiplier_without_the_global_cap():
    fees = {"DOUBLE": MarketFee("quadratic", 2), "HALF": MarketFee("quadratic", 0.5)}
    calculator = FeeCalculator(fee_coefficient=0.07, max_fee=0.02, fee_lookup=fees.get)

    # 2 x 0.07 x 0.25 = $0.035 per contract; the $0.02 global cap must not apply.
    assert calculator.order_fee(100, 50, ticker="DOUBLE") == pytest.approx(3.50)
    assert calculator.order_fee(100, 50, ticker="HALF") == pytest.approx(0.88)
    # Unknown markets keep the configured estimate, including its cap.
    assert calculator.order_fee(100, 50, ticker="UNKNOWN") == pytest.approx(1.75)
    assert calculator.marginal_fee_per_contract(50, ticker="DOUBLE") == pytest.approx(0.07)


def test_edge_after_fees_uses_the_market_fee():
    calculator = FeeCalculator(fee_coefficient=0.07, fee_lookup={"HALF": MarketFee("quadratic", 0.5)}.get)

    standard = calculator.adjust_edge_for_fees(edge=0.08, price=50, size=100, exit_price=58)
    half = calculator.adjust_edge_for_fees(edge=0.08, price=50, size=100, exit_price=58, ticker="HALF")

    assert half > standard


def test_unreported_fill_fee_uses_the_market_fee():
    executor = make_executor()
    executor.fee_lookup = {"FREE-MAKER": MarketFee("quadratic", 1)}.get

    # Plain quadratic series charge makers nothing.
    assert executor._calculate_estimated_fill_fee(50, 100, True, ticker="FREE-MAKER") == 0.0
    assert executor._calculate_estimated_fill_fee(50, 100, False, ticker="FREE-MAKER") == pytest.approx(1.75)


def test_exit_profit_uses_the_market_fee():
    monitor = make_exit_monitor()
    monitor.market_index = SimpleNamespace(get_market_fee={"DOUBLE": MarketFee("quadratic", 2)}.get)
    monitor.config = SimpleNamespace(
        KALSHI_FEE_COEFFICIENT=0.07, KALSHI_MAKER_FEE_COEFFICIENT=0.0175,
        KALSHI_FEE_FREE_MIN_PRICE=0, KALSHI_FEE_FREE_MAX_PRICE=100,
        KALSHI_MIN_FEE=0.0, KALSHI_MAX_FEE=0.02, KALSHI_FEE_PRECISION_DOLLARS=0.01,
    )

    assert monitor._calculate_kalshi_fee(50, 100, ticker="DOUBLE") == pytest.approx(3.50)
    assert monitor._calculate_kalshi_fee(50, 100, ticker="OTHER") == pytest.approx(1.75)


@pytest.mark.asyncio
async def test_market_index_attaches_series_fees_and_event_overrides():
    index = make_market_index()
    index.client = SimpleNamespace(
        get_series_fee=AsyncMock(return_value={"fee_type": "quadratic", "fee_multiplier": 1}),
        get_event_fee_overrides=AsyncMock(return_value={
            "EVT-B": {"fee_type_override": "flat", "fee_multiplier_override": None},
        }),
    )
    metadata = {
        "A-1": {"series_ticker": "KXNBAGAME", "event_ticker": "EVT-A"},
        "B-1": {"series_ticker": "KXNBAGAME", "event_ticker": "EVT-B"},
        "C-1": {"series_ticker": "KXNFLGAME", "event_ticker": "EVT-C"},
    }

    await index._attach_market_fees("KXNBAGAME", metadata)

    assert metadata["A-1"]["fee"] == MarketFee("quadratic", 1.0)
    assert metadata["B-1"]["fee"] == MarketFee("flat", 1.0)
    assert "fee" not in metadata["C-1"]


@pytest.mark.asyncio
async def test_market_index_falls_back_when_fees_cannot_be_read():
    index = make_market_index()
    index.client = SimpleNamespace(
        get_series_fee=AsyncMock(side_effect=RuntimeError("503")),
        get_event_fee_overrides=AsyncMock(return_value={}),
    )
    metadata = {"A-1": {"series_ticker": "KXNBAGAME", "event_ticker": "EVT-A"}}

    await index._attach_market_fees("KXNBAGAME", metadata)

    assert "fee" not in metadata["A-1"]


@pytest.mark.asyncio
async def test_unsupported_fee_type_is_not_entered():
    bot = _bot()
    bot._capture_rejection = AsyncMock()
    bot.mapping_pipeline.market_index.get_market_metadata = lambda ticker: {
        "volume_24h": 100_000, "fee": MarketFee("flat", 1),
    }

    await bot._evaluate_opportunity("HOME", .70, 52, 49, "Home", kalshi_yes_bid=51)

    bot._capture_rejection.assert_awaited_once()
    assert bot._capture_rejection.await_args.args[0] == "unsupported_fee_type"
    bot.executor.execute_trade.assert_not_awaited()


def _client(responses):
    client = make_kalshi_client()
    client._update_activity = lambda: None

    async def execute(func, **_kwargs):
        return await func()

    client._execute_with_rate_limit = execute
    client.client = SimpleNamespace(**responses)
    return client


@pytest.mark.asyncio
async def test_client_reads_series_fee():
    client = _client({"get_series": AsyncMock(return_value={
        "series": {"ticker": "KXNBAGAME", "fee_type": "quadratic_with_maker_fees", "fee_multiplier": 0.5},
    })})

    assert await client.get_series_fee("KXNBAGAME") == {
        "fee_type": "quadratic_with_maker_fees", "fee_multiplier": 0.5,
    }


@pytest.mark.asyncio
async def test_client_collects_event_overrides_across_pages():
    pages = [
        {"events": [
            {"event_ticker": "E1", "fee_type_override": "flat", "fee_multiplier_override": 1},
            {"event_ticker": "E2", "fee_type_override": None},
        ], "cursor": "next"},
        {"events": [
            {"event_ticker": "E3", "fee_type_override": "quadratic", "fee_multiplier_override": 0.5},
            {"event_ticker": "E4", "fee_type_override": None, "fee_multiplier_override": 2},
        ]},
    ]
    get_events = AsyncMock(side_effect=pages)
    client = _client({"get_events": get_events})

    overrides = await client.get_event_fee_overrides("KXNBAGAME")

    assert overrides == {
        "E1": {"fee_type_override": "flat", "fee_multiplier_override": 1},
        "E3": {"fee_type_override": "quadratic", "fee_multiplier_override": 0.5},
        "E4": {"fee_type_override": None, "fee_multiplier_override": 2},
    }
    assert get_events.await_args_list[1].kwargs["cursor"] == "next"
