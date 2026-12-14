"""Entry sizing and risk context."""
import math
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import config
import main
from main import LatencyBot
from src.strategy.opportunity_scorer import Opportunity
from src.strategy.portfolio_risk import PortfolioRiskEngine
from src.strategy.position_manager import PositionManager
from tests.factories import make_bot
from tests.main.orchestration_helpers import _bot
from tests.strategy.portfolio_risk_helpers import limits
from tests.storage.ledger_helpers import _executor_unsent_order_cleanup as _real_executor
from tests.main.entry_sizing_helpers import ASK, _book


# Fair 59%, ask 52c: Kelly = 0.07 / 0.48 * 0.25 = 3.65% of bankroll.
EDGE, PRICE = .07, 52


TICKER = "KXNBA-26SEP28-LALBOS-LAL"


def _manager(**kwargs):
    return PositionManager(1000, 300, **kwargs)


def _kelly(edge, price, bankroll=1000):
    p = price / 100
    return math.floor(.25 * edge / (1 - p) * bankroll / p + 1e-9)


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


class TestKellySizing:
    """Quarter-Kelly sizing against the bankroll, capped per trade."""

    @pytest.mark.asyncio
    async def test_size_is_a_fraction_of_bankroll_not_remaining_capacity(self):
        # $1000 bankroll * 3.65% = $36.46 -> 70 contracts at 52c. Sizing against
        # the $300 correlated cap instead would give 21.
        assert await _manager().calculate_position_size(TICKER, EDGE, PRICE) == _kelly(EDGE, PRICE) == 70

    @pytest.mark.asyncio
    async def test_size_grows_with_the_edge(self):
        pm = _manager()
        sizes = [await pm.calculate_position_size(TICKER, edge, PRICE) for edge in (.05, .1, .15)]
        assert sizes == [_kelly(edge, PRICE) for edge in (.05, .1, .15)] == [50, 100, 150]
        assert await pm.calculate_position_size(TICKER, 0, PRICE) == 0
        assert await pm.calculate_position_size(TICKER, -.01, PRICE) == 0

    @pytest.mark.asyncio
    @pytest.mark.parametrize("price", [0, 100, -5])
    async def test_impossible_prices_size_to_zero(self, price):
        assert await _manager().calculate_position_size(TICKER, EDGE, price) == 0

    def test_quarter_kelly_cannot_be_overridden(self):
        with pytest.raises(TypeError, match="kelly_fraction"):
            _manager(kelly_fraction=.5)

    @pytest.mark.asyncio
    async def test_unrelated_exposure_does_not_shrink_new_trades(self):
        pm = _manager()
        await pm.add_position("KXNFL-26SEP28-KCBUF-KC", "yes", 900, 50, .1)  # $450 elsewhere
        assert await pm.calculate_position_size(TICKER, EDGE, PRICE) == 70

    @pytest.mark.asyncio
    async def test_remaining_capacity_still_caps_size(self):
        pm = _manager()
        await pm.add_position("KXNBA-26SEP28-LALBOS-BOS", "yes", 580, 50, .1)  # $290 same game
        # Only $10 of correlated capacity remains: 19 contracts at 52c.
        assert await pm.calculate_position_size(TICKER, EDGE, PRICE) == 19

    @pytest.mark.asyncio
    async def test_explicit_bankroll_overrides_total_exposure(self):
        assert await _manager(bankroll=500).calculate_position_size(TICKER, EDGE, PRICE) == 35

    @pytest.mark.asyncio
    @pytest.mark.parametrize('fraction,expected', [(0.01, 19), (0.02, 38), (0.10, 70)])
    async def test_entry_bankroll_cap_limits_the_fee_inclusive_quarter_kelly_size(self, fraction, expected):
        from src.utils.liquidity_filter import FeeCalculator
        fees = FeeCalculator()
        pm = _manager(max_entry_bankroll_fraction=fraction)
        pm.order_fee = lambda ticker, price, size: fees.order_fee(size, price, ticker=ticker)
        assert await pm.calculate_position_size(TICKER, EDGE, 50) == expected
        assert await pm.reserve_pending_order(
            client_order_id='c1', ticker=TICKER, side='yes', action='buy', size=100, price=50, edge=EDGE,
        ) == expected

    @pytest.mark.asyncio
    async def test_entry_budget_updates_with_account_equity(self):
        pm = _manager(max_entry_bankroll_fraction=0.01)
        assert await pm.calculate_position_size(TICKER, EDGE, 50) == 19
        pm.set_bankroll(500)
        assert await pm.calculate_position_size(TICKER, EDGE, 50) == 9

    @pytest.mark.asyncio
    async def test_fixed_entry_percentage_uses_available_cash_instead_of_kelly(self):
        pm = _manager(max_entry_bankroll_fraction=.01, fixed_entry_cash_fraction=.05)
        pm.set_bankroll(400, exposure_limit=1000)
        pm.set_venue_cash({'kalshi': 400})
        # 5% of $400 is $20 including fees. Quarter-Kelly at a 5c edge would spend $10.
        approved = await pm.reserve_pending_order(
            client_order_id='c1', ticker=TICKER, side='yes', action='buy', size=100, price=50, edge=.05,
        )
        assert approved == 38
        # The next budget is 5% of the cash left after reserving principal and fees.
        assert await pm.calculate_position_size(TICKER, .05, 50) == 36

    @pytest.mark.asyncio
    async def test_quarter_kelly_uses_spendable_cash(self):
        pm = _manager()
        pm.set_bankroll(400, exposure_limit=1000)
        pm.set_venue_cash({'kalshi': 400})
        assert await pm.calculate_position_size(TICKER, EDGE, 50) == 28

    @pytest.mark.asyncio
    @pytest.mark.parametrize("price", [60, 90])
    async def test_no_per_trade_dollar_limit(self, price):
        # Kelly at 90c and a 7c edge stakes 17.5% of $1000: 194 contracts ($175).
        assert await _manager().calculate_position_size(TICKER, EDGE, price) == _kelly(EDGE, price)
        with pytest.raises(TypeError):
            _manager(max_trade_dollars=15)

    @pytest.mark.asyncio
    async def test_reservations_size_against_bankroll(self):
        approved = await _manager().reserve_pending_order(
            client_order_id="c1", ticker=TICKER, side="yes", action="buy", size=1000, price=PRICE, edge=EDGE,
        )
        assert approved == 70

    @pytest.mark.parametrize('mode,fixed', [('quarter_kelly', None), ('fixed_cash_percent', .03)])
    def test_bot_passes_the_sizing_settings(self, monkeypatch, mode, fixed):
        from tests.main.startup_helpers import _replace_components
        _replace_components(monkeypatch)
        monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
        monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
        monkeypatch.setattr(main.Config, "KALSHI_FEE_COEFFICIENT", .07)
        monkeypatch.setattr(main.Config, "MAX_ENTRY_BANKROLL_FRACTION", .02)
        monkeypatch.setattr(main.Config, "ENTRY_SIZING_MODE", mode)
        monkeypatch.setattr(main.Config, "FIXED_ENTRY_CASH_FRACTION", .03)
        main.LatencyBot()
        kwargs = main.PositionManager.call_args.kwargs
        assert kwargs["fee_coefficient"] == .07
        assert kwargs["max_entry_bankroll_fraction"] == .02
        assert kwargs["fixed_entry_cash_fraction"] == fixed
        assert "kelly_fraction" not in kwargs
        assert "risk_per_trade" not in kwargs and "max_trade_dollars" not in kwargs

    @pytest.mark.parametrize("submissions_enabled,expected", [(True, 0.0), (False, 1000.0)])
    def test_bankroll_starts_empty_when_orders_are_sent(self, monkeypatch, submissions_enabled, expected):
        # Live sizes only against equity read from the accounts; shadow
        # and replay start from the paper bankroll.
        from tests.main.startup_helpers import _replace_components
        _replace_components(monkeypatch)
        monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
        monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
        monkeypatch.setattr(main.Config, "SUBMISSIONS_ENABLED", submissions_enabled)
        monkeypatch.setattr(main.Config, "MAX_TOTAL_EXPOSURE", 1000.0)
        main.LatencyBot()
        assert main.PositionManager.call_args.kwargs["max_total_exposure"] == expected

    def test_sizing_defaults(self):
        c = config.Config
        for removed in ("KELLY_FRACTION", "RISK_PER_TRADE_PCT", "STOP_SLIPPAGE_CENTS", "MAX_TRADE_DOLLARS",
                        "EFFECTIVE_MAX_TRADE_DOLLARS", "MAX_POSITION_SIZE"):
            assert not hasattr(c, removed)

    @pytest.mark.asyncio
    async def test_entry_sizes_on_fee_adjusted_edge(self, monkeypatch):
        bot = _fee_bot(monkeypatch)
        await bot._evaluate_opportunity(
            "HOME", .60, 52, 49, "Home",
            kalshi_yes_bid=51, kalshi_no_bid=44,
        )

        # Exit-adjusted edge 7c, minus 2c round-trip fees.
        sized_edge = bot.position_manager.calculate_position_size.await_args.kwargs["edge"]
        assert sized_edge == pytest.approx(.05)
        assert bot.executor.execute_trade.await_args.kwargs["sizing_edge"] == pytest.approx(.05)

    @pytest.mark.asyncio
    async def test_selective_revalidation_sizes_on_fee_adjusted_edge(self, monkeypatch):
        bot = _fee_bot(monkeypatch)
        opportunity = Mock(ticker="HOME", side="yes", execution={}, price=52, size=2)
        bot._resolve_fresh_pinnacle_price = AsyncMock(return_value=.60)
        bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(51, 52))

        result = await bot._revalidate_selective_opportunity(opportunity)

        assert result["sizing_edge"] == pytest.approx(.05)
        sized_edge = bot.position_manager.calculate_position_size.await_args.kwargs["edge"]
        assert sized_edge == pytest.approx(.05)

    @pytest.mark.asyncio
    async def test_no_contract_limit_per_market_when_none(self):
        # Quarter Kelly on $1000 at a 15c edge and 80c: 0.25 x 0.15 / 0.2 = 18.75%
        # of bankroll = $187.50 -> 234 contracts; nothing but exposure caps it.
        pm = PositionManager(1000, 1000)
        assert await pm.calculate_position_size(TICKER, .15, 80) == _kelly(.15, 80) == 234
        # Already holding 1100 contracts of this market ($880): no contract limit
        # stops more, only the $120 of exposure left (150 contracts).
        await pm.add_position(TICKER, "yes", 1100, 80, .15)
        assert await pm.calculate_position_size(TICKER, .15, 80) == int((1000 - 880) / .8) == 150

    def test_bot_sets_no_contract_limit(self, monkeypatch):
        from tests.main.startup_helpers import _replace_components
        _replace_components(monkeypatch)
        monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
        monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
        main.LatencyBot()
        assert "max_position_size" not in main.PositionManager.call_args.kwargs
        assert not hasattr(config.Config, "MAX_POSITION_SIZE")

    def test_contract_limit_is_not_a_setting(self):
        from src.dashboard.preferences import FIELDS
        assert "MAX_POSITION_SIZE" not in FIELDS


async def _enter(bot, monkeypatch, kelly_size=86):
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
    monkeypatch.setattr(main.Config, "MAX_ENTRY_TO_BID_DEPTH_RATIO", 1.0)
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees",
                        lambda **_: (True, None))
    bot.position_manager.calculate_position_size.return_value = kelly_size
    bot._edge_at_size = Mock(return_value=.2)
    await bot._evaluate_side_entry(
        ticker="HOME", side="yes", label="YES", fair_prob=.7, ask=ASK, edge=.2, edge_raw=.2,
        exit_price=60, market={"ticker": "HOME", "volume_24h": 1}, orderbook={},
        market_metadata={"event_ticker": "EVT"}, calculation={}, odds_data={"id": "event", "sport_id": 6},
        team_code="H", outcome_count=2,
    )
    return [call.kwargs["payload"] for call in bot.event_recorder.capture.await_args_list]


class TestLiquiditySizing:
    """Entry sizes shrink to the book's entry and exit liquidity."""

    @pytest.mark.parametrize("ask_depth,bid_depth,ratio,expected,limited_by", [
        (1000, 1000, 1.0, 86, None),          # deep book: Kelly size stands
        (60, 1000, 1.0, 60, "ask_depth"),      # only 60 offered at the ask
        (60.9, 1000, 1.0, 60, "ask_depth"),    # fractional contracts round down
        (1000, 30, 1.0, 30, "bid_depth"),      # exits could only sell 30
        (1000, 30, 2.0, 60, "bid_depth"),      # ratio allows twice the bid depth
        (40, 40, 1.0, 40, "ask_depth"),        # both bind equally: reported as the ask
        (1000, 0, 1.0, 0, "bid_depth"),        # nothing to exit into
    ])
    def test_size_is_capped_by_entry_and_exit_depth(self, monkeypatch, ask_depth, bid_depth, ratio, expected, limited_by):
        monkeypatch.setattr(main.Config, "MAX_ENTRY_TO_BID_DEPTH_RATIO", ratio)
        bot = _bot()
        _book(bot, ask_depth=ask_depth, bid_depth=bid_depth)
        size, details = bot._cap_size_to_liquidity("HOME", "yes", ASK, 86)
        assert size == expected
        assert details == {"kelly_size": 86, "ask_depth": int(ask_depth), "bid_depth": bid_depth,
                           "size_limited_by": limited_by}

    def test_missing_bid_means_no_exit_capacity(self):
        bot = _bot()
        _book(bot, bid=None)
        assert bot._cap_size_to_liquidity("HOME", "yes", ASK, 10)[0] == 0

    def test_improved_ask_keeps_depth_executable_within_approved_limit(self):
        from src.kalshi.websocket import KalshiOrderbookManager
        from src.utils.orderbook_guard import OrderbookGuard

        bot = _bot()
        books = bot.orderbook_manager = KalshiOrderbookManager()
        books.handle_snapshot({"msg": {"market_ticker": "HOME",
                                       "yes_dollars_fp": [["0.48", "100"]],
                                       "no_dollars_fp": [["0.50", "5"], ["0.51", "7"], ["0.53", "999"]]}})
        assert books.get_best_ask("HOME", "yes") == 50
        size, details = bot._cap_size_to_liquidity("HOME", "yes", 52, 20)
        assert size == details["ask_depth"] == 12
        assert bot._cap_size_to_liquidity("HOME", "yes", 49, 20)[0] == 0
        guard = OrderbookGuard(max_age_seconds=2, max_spread_dollars=.03,
                               min_depth=10, market_close_buffer_seconds=0)
        check = guard.validate(orderbook_manager=books, ticker="HOME", side="yes",
                               action="buy", price=52, size=size)
        assert check.ok and check.depth == 12

    def test_size_never_increases(self):
        bot = _bot()
        _book(bot, ask_depth=5000, bid_depth=5000)
        assert bot._cap_size_to_liquidity("HOME", "yes", ASK, 7)[0] == 7

    @pytest.mark.asyncio
    async def test_thin_ask_shrinks_the_trade_instead_of_rejecting_it(self, monkeypatch):
        bot = _bot()
        _book(bot, ask_depth=60)
        await _enter(bot, monkeypatch)
        assert bot.executor.execute_trade.await_args.kwargs["size"] == 60
        # The edge is re-checked at the smaller size, where fee rounding is worse.
        assert bot._edge_at_size.call_args.args[2] == 60
        validated = bot.orderbook_guard.validate.call_args.kwargs
        assert validated["size"] == 60

    @pytest.mark.asyncio
    async def test_entry_without_exit_liquidity_is_rejected(self, monkeypatch):
        bot = _bot()
        _book(bot, bid_depth=0)
        payloads = await _enter(bot, monkeypatch)
        bot.executor.execute_trade.assert_not_awaited()
        rejected = [p for p in payloads if p.get("reason") == "no_executable_liquidity"]
        assert len(rejected) == 1
        assert rejected[0]["kelly_size"] == 86 and rejected[0]["size_limited_by"] == "bid_depth"

    @pytest.mark.asyncio
    async def test_no_value_estimate_is_made_or_required_for_an_entry(self, monkeypatch):
        # The execution value model was removed on 14 Dec 2026: an entry that
        # passes the edge, price, sizing and book checks is sent.
        monkeypatch.setattr(main.Config, 'MIN_PROFIT_AFTER_FEES', .01)
        bot = _bot()
        _book(bot)

        payloads = await _enter(bot, monkeypatch)

        assert not [p for p in payloads if str(p.get('reason', '')).startswith('execution_value')]
        bot.executor.execute_trade.assert_awaited_once()
        recorded = bot.executor.execute_trade.await_args.kwargs['execution_context'].get('execution_value') or {}
        assert 'net_per_share' not in recorded and 'expected_net_dollars' not in recorded

    @pytest.mark.parametrize("name,value,message", [
        ("MAX_ENTRY_TO_BID_DEPTH_RATIO", 0.0,
         "MAX_ENTRY_TO_BID_DEPTH_RATIO must be finite and positive, got 0.0"),
        ("MAX_ENTRY_TO_BID_DEPTH_RATIO", float("inf"),
         "MAX_ENTRY_TO_BID_DEPTH_RATIO must be finite and positive, got inf"),
    ])
    def test_depth_ratio_is_validated(self, name, value, message):
        assert message in type("TestConfig", (config.Config,), {name: value}).validate()
        assert config.Config.MAX_ENTRY_TO_BID_DEPTH_RATIO == 0.5


METADATA = {"event_ticker": "KXNBA-26SEP28LALBOS", "series_ticker": "KXNBA"}


ODDS = {"id": "p1", "sport_id": 3, "starts": "2026-09-28T23:00:00Z"}


def _static(side="yes", **overrides):
    kwargs = dict(
        ticker="KXNBA-26SEP28LALBOS-LAL", side=side, market_metadata=METADATA,
        odds_data=ODDS, team_code="LAL", outcome_count=2,
    )
    kwargs.update(overrides)
    return LatencyBot._static_risk_context(**kwargs)


def _book_entry_risk_context(bid=51, ask=53, depth=200):
    return SimpleNamespace(
        get_best_bid_ask=Mock(return_value=(bid, ask)),
        get_depth=Mock(return_value=depth),
    )


class TestEntryRiskContext:
    """Entries carry the metadata the portfolio risk engine needs."""

    def test_yes_entry_context_identifies_event_league_and_outcome_group(self):
        assert _static() == {
            "event_id": "KXNBA-26SEP28LALBOS",
            "correlation_group": "KXNBA-26SEP28LALBOS",
            "sport": "3",
            "league": "KXNBA",
            "start_time": "2026-09-28T23:00:00Z",
            "pinnacle_event_id": "p1",
            "outcome_group": "event:KXNBA-26SEP28LALBOS",
            "outcome": "LAL",
            "outcome_count": 2,
        }

    def test_no_entries_are_correlated_but_not_part_of_the_exhaustive_group(self):
        context = _static(side="no")
        assert context["correlation_group"] == "KXNBA-26SEP28LALBOS"
        assert "outcome_group" not in context

    def test_missing_metadata_falls_back_to_ticker_event_and_league(self):
        context = _static(market_metadata={}, odds_data=None, outcome_count=None, team_code=None)
        assert context == {
            "event_id": "KXNBA-26SEP28LALBOS",
            "correlation_group": "KXNBA-26SEP28LALBOS",
        }
        assert _static(odds_data={})["sport"] == "KXNBA"

    def test_entry_context_adds_spread_and_exit_side_depth_dollars(self):
        bot = _bot()
        bot.orderbook_manager = _book_entry_risk_context()
        context = bot._entry_risk_context({"event_id": "E"}, ticker="T", side="no")
        assert context == {"event_id": "E", "spread_cents": 2, "book_depth_dollars": pytest.approx(102.0)}
        bot.orderbook_manager.get_best_bid_ask.assert_called_once_with("T", "no")
        bot.orderbook_manager.get_depth.assert_called_once_with("T", "no", 51)

    @pytest.mark.parametrize("bid,ask,depth,expected", [
        (None, 53, 200, {}),
        (53, 53, 200, {}),
        (True, 53, 200, {}),
        (51, 53, 0, {"spread_cents": 2}),
        (51, 53, None, {"spread_cents": 2}),
    ])
    def test_unknown_liquidity_is_left_out(self, bid, ask, depth, expected):
        bot = _bot()
        bot.orderbook_manager = _book_entry_risk_context(bid, ask, depth)
        assert bot._entry_risk_context({}, ticker="T", side="yes") == expected

    def test_book_errors_leave_context_unchanged(self):
        bot = _bot()
        bot.orderbook_manager = SimpleNamespace(get_best_bid_ask=Mock(side_effect=RuntimeError("book")))
        assert bot._entry_risk_context({"event_id": "E"}, ticker="T", side="yes") == {"event_id": "E"}

    def test_complete_context_lets_engine_net_hedged_yes_outcomes_and_skip_depth_penalty(self):
        engine = PortfolioRiskEngine(limits())
        positions = [
            {"ticker": "KXNBA-26SEP28LALBOS-LAL", "side": "yes", "size": 10, "price": 50,
             "risk_context": {**_static(), "book_depth_dollars": 500, "spread_cents": 1}},
            {"ticker": "KXNBA-26SEP28LALBOS-BOS", "side": "yes", "size": 10, "price": 50,
             "risk_context": {**_static(ticker="KXNBA-26SEP28LALBOS-BOS", team_code="BOS"),
                              "book_depth_dollars": 500, "spread_cents": 1}},
        ]
        snapshot = engine.snapshot(positions, [])
        # Holding both teams guarantees $10 back on $10 of premium.
        assert snapshot["guaranteed_payout"] == 10
        assert snapshot["netted_loss"] == 0
        # Deep books: each $5 leg gets only the 1c spread penalty (x1.01), not
        # the x2 applied when depth is unknown.
        assert snapshot["liquidity_adjusted_loss"] == pytest.approx(10.1)

    @pytest.mark.asyncio
    async def test_direct_entry_passes_complete_context(self, monkeypatch):
        bot = _bot()
        bot.opportunity_scorer = None
        bot._capture_strategy_evaluation = AsyncMock()
        bot._validate_entry_orderbook = Mock(return_value=True)
        bot.mapping_pipeline.market_index.get_market_metadata = Mock(return_value={**METADATA, "volume_24h": 1})
        bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(51, 52))
        bot.orderbook_manager.get_depth = Mock(return_value=100)
        monkeypatch.setattr(
            "src.utils.liquidity_filter.check_market_liquidity_and_fees", Mock(return_value=(True, "ok")),
        )
        monkeypatch.setattr(main.Config, "MIN_EDGE_THRESHOLD", .05)

        await bot._evaluate_opportunity(
            "KXNBA-26SEP28LALBOS-LAL", .60, 52, 49, "Lakers", ODDS, "LAL",
            kalshi_yes_bid=51, kalshi_no_bid=44, outcome_count=2,
        )

        context = bot.executor.execute_trade.await_args.kwargs["execution_context"]
        assert 'execution_cohort' in context.pop('execution_value')
        assert context.pop('contract_rules')['verified']
        assert context.pop('price_evidence')['status'] == 'verified_price'
        assert context.pop('sizing_mode') == main.Config.ENTRY_SIZING_MODE
        assert 'kelly_sizes' in context
        context.pop('kelly_sizes')
        assert context == {**_static(), "spread_cents": 1, "book_depth_dollars": pytest.approx(51.0)}

    @pytest.mark.asyncio
    async def test_selective_entry_reads_book_liquidity_at_execution_time(self):
        bot = _bot()
        static = _static()
        opportunity = Opportunity(
            ticker="KXNBA-26SEP28LALBOS-LAL", side="yes", action="buy", price=52, size=2, edge=.1,
        )
        bot.opportunity_scorer = SimpleNamespace(add_opportunity=Mock())
        bot._queue_selective_opportunity(
            opportunity, pinnacle_price=.6, kalshi_price=.52, risk_context=static,
        )
        bot.opportunity_scorer = SimpleNamespace(
            pop_best_opportunities=Mock(return_value=[opportunity]),
            should_execute=Mock(return_value=True),
            get_best_opportunities=Mock(return_value=[]),
        )
        bot._revalidate_selective_opportunity = AsyncMock(return_value={
            "price": 52, "size": 2, "edge": .05, "sizing_edge": .05,
            "pinnacle_price": .6, "kalshi_price": .52,
        })
        bot.orderbook_manager.get_best_bid_ask = Mock(return_value=(50, 52))
        bot.orderbook_manager.get_depth = Mock(return_value=40)

        await bot._flush_selective_opportunities()

        context = bot.executor.execute_trade.await_args.kwargs["execution_context"]
        assert context == {**static, "spread_cents": 2, "book_depth_dollars": pytest.approx(20.0)}

    @pytest.mark.asyncio
    async def test_handle_odds_update_passes_outcome_count(self):
        bot = _bot()
        bot._evaluate_opportunity = AsyncMock()
        bot._validate_entry_orderbook = Mock(return_value=True)
        bot.mapping_pipeline.process = AsyncMock(return_value={
            "team_assignments": {
                "H": {"pinnacle_role": "home", "ticker": "HOME", "fair_prob": .45},
                "A": {"pinnacle_role": "away", "ticker": "AWAY", "fair_prob": .30},
                "TIE": {"pinnacle_role": "draw", "ticker": "TIE", "fair_prob": .25},
            },
        })

        async def call(func, *args):
            return await func(*args)

        bot.circuit_breaker = SimpleNamespace(call=call)
        await bot.handle_odds_update({"id": "e", "home": "H", "away": "A"})

        calls = {c.kwargs["ticker"]: c.kwargs for c in bot._evaluate_opportunity.await_args_list}
        assert {c["outcome_count"] for c in calls.values()} == {3}
        # The draw market is evaluated like each team: its YES against Pinnacle's no-vig draw.
        assert set(calls) == {"HOME", "AWAY", "TIE"}
        assert calls["TIE"]["fair_prob"] == .25
        assert calls["TIE"]["team_code"] == "TIE" and calls["TIE"]["team_name"] == "Draw"
        assert bot._ticker_pinnacle_role["TIE"] == "draw"

    def test_fee_budget_reduces_size_instead_of_rejecting(self):
        engine = PortfolioRiskEngine(limits(max_fee_budget=1))
        engine.record_fill(0, 0.5, now=100)
        decision = engine.assess_entry(
            positions=[], pending_orders=[],
            proposal={
                "ticker": "KXNBA-26SEP28LALBOS-LAL", "side": "yes", "action": "buy",
                "size": 100, "price": 10,
                "risk_context": {"estimated_fee_per_contract": 0.01},
            },
            now=101,
        )
        # $0.50 of fee budget left at 1c per contract.
        assert decision.reason is None
        assert decision.approved_size == 50

    def test_zero_fee_orders_still_blocked_once_budget_is_overspent(self):
        engine = PortfolioRiskEngine(limits(max_fee_budget=1))
        engine.record_fill(0, 1.5, now=100)
        decision = engine.assess_entry(
            positions=[], pending_orders=[],
            proposal={"ticker": "T-E-X", "side": "yes", "action": "buy", "size": 5, "price": 10},
            now=101,
        )
        assert decision.reason == "fee_budget"

    @pytest.mark.asyncio
    async def test_executor_records_fee_for_the_approved_size(self):
        executor = await _real_executor()
        executor.position_manager.max_total_exposure = 1.5   # 3 contracts at 50c

        assert await executor.execute_trade(
            ticker="KXNBA-26SEP28LALBOS-LAL", side="yes", action="buy", price=50, size=100,
            edge=.1, sizing_edge=.1, pinnacle_price=.6, kalshi_price=.5, client_order_id="c1",
        ) == "c1"

        context = executor.trade_metadata["c1"]["execution_context"]
        assert executor.trade_metadata["c1"]["quantity"] == 3
        assert context["estimated_fee_dollars"] == executor._calculate_estimated_fill_fee(50, 3, False)
        assert context["estimated_fee_per_contract"] == pytest.approx(
            executor._calculate_estimated_fill_fee(50, 100, False) / 100
        )
        await executor.ledger.close()


class TestSizePreview:
    """Sizing respects portfolio caps without reserving capital."""

    @pytest.mark.asyncio
    async def test_size_preview_observes_portfolio_caps_without_reserving(self):
        from src.strategy.portfolio_risk import PortfolioRiskEngine
        from tests.strategy.portfolio_risk_helpers import limits
        manager = PositionManager(bankroll=1000, max_total_exposure=1, max_correlated_exposure=1,
                                  portfolio_risk=PortfolioRiskEngine(limits(max_event_exposure=0)))
        assert await manager.calculate_position_size("KX", .2, 50) > 0
        assert await manager.calculate_position_size("KX", .2, 50, risk_context={"event_id": "game"}) == 0
        assert await manager.get_pending_orders() == []


class _MarketIndex:
    def get_market_metadata(self, ticker):
        return {"volume_24h": 100000}


class _OrderbookManager:
    def get_orderbook_snapshot(self, ticker):
        return {
            "yes": [
                {"price": 89, "type": "bid", "size": 100},
                {"price": 90, "type": "ask", "size": 100},
            ],
            "no": [
                {"price": 49, "type": "bid", "size": 100},
                {"price": 50, "type": "ask", "size": 100},
            ],
        }


class _FeeCalculator:
    def adjust_edge_for_fees(self, edge, price, size, side, exit_price=None, ticker=None):
        return edge


class _Executor:
    def __init__(self):
        self.orders = []

    async def execute_trade(self, **kwargs):
        self.orders.append(kwargs)
        return "order-1"


class TestMirroredExposure:
    @pytest.mark.asyncio
    async def test_two_outcome_events_skip_mirrored_no_opportunities(self):
        bot = make_bot()
        bot.mapping_pipeline = SimpleNamespace(market_index=_MarketIndex())
        bot.orderbook_manager = _OrderbookManager()
        bot.fee_calculator = _FeeCalculator()
        bot.opportunity_scorer = None
        bot.executor = _Executor()

        await bot._evaluate_opportunity(
            ticker="KXTEST-GAME-HOME",
            fair_prob=0.20,
            kalshi_yes_ask=90,
            kalshi_no_ask=50,
            team_name="Home",
            kalshi_yes_bid=89,
            kalshi_no_bid=49,
        )

        assert bot.executor.orders == []


class TestKellyModes:
    """Full, half and quarter Kelly, selectable and recorded side by side."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize('divisor', [1, 2, 4])
    async def test_each_mode_bets_its_share_of_the_kelly_stake(self, divisor):
        # Wide exposure limits, so only the Kelly stake decides the size.
        pm = PositionManager(100000, 100000, bankroll=1000, kelly_divisor=divisor)
        p = PRICE / 100
        expected = math.floor(EDGE / (1 - p) / divisor * 1000 / p + 1e-9)
        assert await pm.calculate_position_size(TICKER, EDGE, PRICE) == expected

    @pytest.mark.asyncio
    async def test_all_three_sizes_are_computed_whichever_mode_trades(self):
        pm = PositionManager(100000, 100000, bankroll=1000)  # trades quarter Kelly
        sizes = await pm.kelly_sizes(TICKER, EDGE, PRICE)
        assert sizes['quarter_kelly'] == await pm.calculate_position_size(TICKER, EDGE, PRICE)
        assert sizes['full_kelly'] >= 2 * sizes['half_kelly'] - 1
        assert sizes['half_kelly'] >= 2 * sizes['quarter_kelly'] - 1

    @pytest.mark.asyncio
    async def test_the_same_caps_apply_to_all_three(self):
        pm = _manager()  # $300 same-game limit caps full Kelly
        sizes = await pm.kelly_sizes(TICKER, EDGE, PRICE)
        assert sizes['full_kelly'] * PRICE / 100 <= 300

    @pytest.mark.asyncio
    async def test_fixed_cash_mode_still_records_kelly_sizes(self):
        pm = PositionManager(100000, 100000, bankroll=1000, fixed_entry_cash_fraction=.01)
        sizes = await pm.kelly_sizes(TICKER, EDGE, PRICE)
        assert sizes['full_kelly'] > sizes['half_kelly'] > sizes['quarter_kelly'] > 0

    @pytest.mark.parametrize('divisor', [0, 3, True, 1.5])
    def test_only_full_half_and_quarter_are_allowed(self, divisor):
        with pytest.raises(ValueError, match='Kelly divisor'):
            PositionManager(1000, 300, kelly_divisor=divisor)

    @pytest.mark.parametrize('mode,divisor', [('full_kelly', 1), ('half_kelly', 2), ('quarter_kelly', 4)])
    def test_the_setting_selects_the_mode(self, monkeypatch, mode, divisor):
        monkeypatch.setattr(main.Config, 'ENTRY_SIZING_MODE', mode)
        assert not [e for e in main.Config.validate() if 'ENTRY_SIZING_MODE' in e]
        assert main.Config.KELLY_SIZING_MODES[mode] == divisor

    def test_an_unknown_mode_fails_validation(self, monkeypatch):
        monkeypatch.setattr(main.Config, 'ENTRY_SIZING_MODE', 'double_kelly')
        assert [e for e in main.Config.validate() if 'ENTRY_SIZING_MODE' in e]

    @pytest.mark.asyncio
    async def test_each_entry_records_all_three_sizes(self, monkeypatch):
        bot = _bot()
        _book(bot)
        bot.position_manager.kelly_sizes = AsyncMock(return_value={
            'full_kelly': 400, 'half_kelly': 200, 'quarter_kelly': 100})
        await _enter(bot, monkeypatch)
        context = bot.executor.execute_trade.await_args.kwargs['execution_context']
        assert context['kelly_sizes'] == {'full_kelly': 400, 'half_kelly': 200, 'quarter_kelly': 100}
        assert context['sizing_mode'] == main.Config.ENTRY_SIZING_MODE
