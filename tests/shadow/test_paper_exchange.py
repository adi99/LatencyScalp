"""Shadow paper exchange and confirmation risk."""
import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

import config
from config import Config
from src.shadow.paper_exchange import PaperExchange, PaperTradingClient
from src.strategy.exit_monitor import PositionExitMonitor
from src.strategy.position_manager import PositionManager
from src.utils.liquidity_filter import FeeCalculator
from tests.shadow.paper_exchange_helpers import Book, KX, PM, client, exchange


async def buy(paper_client, ticker=KX, price=53, size=12, **kwargs):
    return await paper_client.create_order(ticker=ticker, side="yes", action="buy", count=size,
                                           yes_price=price, client_order_id="c1", **kwargs)


async def _resting(book, size=4):
    paper, fills, updates = exchange(book)
    response = await client(paper).create_order(ticker=KX, side="yes", action="sell", count=size, yes_price=55,
                                                client_order_id="m", post_only=True, expiration_ts=2000)
    return paper, fills, updates, response["order"]["order_id"]


class TestPaperExchange:
    """Shadow mode's paper exchange: live order handling, simulated matching. No exchange is contacted."""

    @pytest.mark.asyncio
    async def test_a_taker_buy_walks_the_levels_within_its_limit_and_cancels_the_rest(self):
        book = Book()
        book.set(KX, asks=[(52, 5), (53, 10), (55, 10)])
        paper, fills, updates = exchange(book)
        response = await buy(client(paper), size=20)
        assert [(f["yes_price_dollars"], f["count_fp"]) for f in fills] == [("0.5200", "5.00"), ("0.5300", "10.00")]
        assert response["order"]["status"] == "canceled" and response["order"]["fill_count_fp"] == "15.00"
        assert updates[-1]["status"] == "canceled"
        fee = FeeCalculator(fee_coefficient=0.07).order_fee(5, 52, False, ticker=KX)
        assert fills[0]["fee_cost"] == f"{fee:.4f}" and fills[0]["is_taker"] is True
        assert (fills[0]["outcome_side"], fills[0]["book_side"]) == ("yes", "bid")

    @pytest.mark.asyncio
    async def test_a_price_move_during_the_round_trip_costs_the_fill(self):
        book = Book()
        book.set(KX, asks=[(52, 5)])
        # A competitor takes the 52c ask while the order is on its way.
        paper, fills, _ = exchange(book, latency=.2, on_sleep=lambda: book.set(KX, asks=[(54, 5)]))
        response = await buy(client(paper), price=52, size=5)
        assert fills == [] and response["order"]["status"] == "canceled"

    @pytest.mark.asyncio
    async def test_no_book_means_no_fill(self):
        book = Book()
        book.set(KX, asks=[(52, 5)])
        book.ready = False
        paper, fills, _ = exchange(book)
        assert (await buy(client(paper), price=52, size=5))["order"]["fill_count_fp"] == "0.00"
        assert fills == []

    @pytest.mark.asyncio
    async def test_depth_already_taken_stays_used_until_the_level_changes(self):
        book = Book()
        book.set(KX, asks=[(52, 5)])
        paper, fills, _ = exchange(book)
        paper_client = client(paper)
        await buy(paper_client, price=52, size=5)
        assert (await buy(paper_client, price=52, size=5))["order"]["fill_count_fp"] == "0.00"
        book.set(KX, asks=[(52, 8)])  # only the additional three contracts replenish depth
        assert (await buy(paper_client, price=52, size=5))["order"]["fill_count_fp"] == "3.00"

    @pytest.mark.asyncio
    async def test_a_taker_exit_sells_into_the_bids_at_or_above_its_limit(self):
        book = Book()
        book.set(KX, bids=[(50, 3), (49, 10), (47, 10)])
        paper, fills, _ = exchange(book)
        response = await client(paper).create_order(ticker=KX, side="yes", action="sell", count=5,
                                                    yes_price=49, client_order_id="exit")
        assert [(f["yes_price_dollars"], f["count_fp"]) for f in fills] == [("0.5000", "3.00"), ("0.4900", "2.00")]
        assert response["order"]["status"] == "executed"
        assert (fills[0]["outcome_side"], fills[0]["book_side"]) == ("no", "ask")

    @pytest.mark.asyncio
    async def test_polymarket_orders_wait_the_markets_sports_delay_then_match(self):
        book = Book()
        book.set(PM, asks=[(40, 10)])
        paper, fills, updates = exchange(book, delay=3.0)
        response = await buy(client(paper), ticker=PM, price=40, size=4)
        assert response["order"]["status"] == "delayed" and fills == []
        for _ in range(5):
            await asyncio.sleep(0)
        assert fills[0]["venue"] == "polymarket" and fills[0]["trade_status"] == "CONFIRMED"
        assert updates[-1]["status"] == "executed"

    @pytest.mark.asyncio
    async def test_post_only_sell_that_would_cross_is_refused(self):
        book = Book()
        book.set(KX, asks=[(56, 5)], bids=[(55, 5)])
        paper, _, _ = exchange(book)
        response = await client(paper).create_order(ticker=KX, side="yes", action="sell", count=4, yes_price=55,
                                                    client_order_id="m", post_only=True, expiration_ts=2000)
        assert response == {"error": "post_only_would_cross", "not_submitted": True, "rejected": True}
        assert paper.orders == {}

    @pytest.mark.asyncio
    async def test_a_resting_sell_fills_from_buyers_at_its_price_after_its_queue(self):
        book = Book()
        book.set(KX, asks=[(55, 10)], bids=[(53, 5)])
        paper, fills, updates, order_id = await _resting(book)
        paper.on_trade(KX, False, 55, 50)          # taker sells do not reach an ask
        paper.on_trade(KX, True, 55, 8, "t1")       # queue of 10 ahead: 2 left
        assert fills == []
        paper.on_trade(KX, True, 55, 8, "t1")       # the same trade is counted once
        paper.on_trade(KX, True, 55, 5, "t2")       # 2 to the queue, 3 to us
        assert [f["count_fp"] for f in fills] == ["3.00"] and fills[0]["is_taker"] is False
        paper.on_trade(KX, True, 57, 1, "t3")       # a buy above our price swept the level
        assert [f["count_fp"] for f in fills] == ["3.00", "1.00"]
        assert updates[-1]["status"] == "executed"

    @pytest.mark.asyncio
    async def test_quote_changes_do_not_prove_queue_advancement_or_maker_fills(self):
        book = Book()
        book.set(KX, asks=[(55, 10)], bids=[(53, 5)])
        paper, fills, _, order_id = await _resting(book)
        book.set(KX, asks=[(55, 1)], bids=[(53, 5)])
        paper.on_book_update(KX)
        assert paper.orders[order_id].queue_ahead == 10
        book.set(KX, asks=[(56, 5)], bids=[(55, 3)])  # buyers now bid our price
        paper.on_book_update(KX)
        paper.on_book_update(KX)  # the same displayed bid is not counted twice
        assert fills == []

    @pytest.mark.asyncio
    async def test_resting_orders_expire_and_cancel_with_their_fill_count(self):
        book = Book()
        book.set(KX, asks=[(55, 0.5)], bids=[(53, 5)])
        paper, fills, updates, order_id = await _resting(book)
        paper.on_trade(KX, True, 55, 1.5, "t1")
        response = await client(paper).cancel_order(order_id)
        assert response["order"]["status"] == "canceled" and response["order"]["fill_count_fp"] == "1.00"
        # A resting order expires on its own at expiration_ts (here 0.5 s away).
        paper2, _, updates2 = exchange(book)
        await client(paper2).create_order(ticker=KX, side="yes", action="sell", count=4, yes_price=55,
                                          client_order_id="m2", post_only=True, expiration_ts=1000.5)
        for _ in range(5):
            await asyncio.sleep(0)
        assert updates2[-1]["status"] == "canceled"

    @pytest.mark.asyncio
    async def test_orders_from_before_a_restart_cancel_with_their_recorded_fills(self):
        paper, _, _ = exchange(Book())
        paper.restored_fill_counts = {"paper-7-old": 2.0}
        response = await client(paper).cancel_order("paper-7-old")
        assert response["order"]["status"] == "canceled" and response["order"]["fill_count_fp"] == "2.00"

    @pytest.mark.asyncio
    async def test_the_paper_client_never_reaches_a_real_order_method(self):
        real = SimpleNamespace(create_order=AsyncMock(), cancel_order=AsyncMock(), queue_order=AsyncMock(),
                               cancel_all_resting_orders=AsyncMock(), trigger_order_group=AsyncMock(),
                               get_market=AsyncMock(return_value={}))
        book = Book()
        book.set(KX, asks=[(52, 5)], bids=[(51, 5)])
        paper, _, _ = exchange(book)
        paper_client = client(paper, real)
        await buy(paper_client, price=52, size=1)
        await paper_client.cancel_all_resting_orders()
        await paper_client.cancel_order("paper-1-c1")
        assert (await paper_client.queue_order({}))["not_submitted"] is True
        assert paper_client.get_market is real.get_market  # market data passes through
        assert not hasattr(paper_client, "trigger_order_group")
        assert getattr(paper_client, "amend_order", None) is None
        for method in (real.create_order, real.cancel_order, real.queue_order, real.cancel_all_resting_orders):
            method.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_the_live_clients_last_checks_still_apply(self):
        book = Book()
        book.set(KX, asks=[(52, 5)])
        paper, fills, _ = exchange(book)
        paper_client = client(paper)
        assert (await paper_client.create_order(ticker=KX, side="no", action="buy", count=1, no_price=48))["error"] == "yes_only_entries"
        paper_client.order_submission_validator = AsyncMock(return_value="entry_edge_expired")
        assert (await buy(paper_client, price=52, size=1))["error"] == "entry_edge_expired"
        paper_client.order_submission_validator = None
        paper_client.order_submission_deadline = lambda client_order_id: 0.0
        assert (await buy(paper_client, price=52, size=1))["error"] == "entry_expired"
        paper_client.order_submission_deadline = None
        paper_client.block_new_entries()
        assert (await buy(paper_client, price=52, size=1))["not_submitted"] is True
        exit_response = await paper_client.create_order(ticker=KX, side="yes", action="sell", count=1,
                                                        yes_price=1, client_order_id="exit")
        assert "order" in exit_response  # exits still go through
        assert fills == []

    @pytest.mark.asyncio
    async def test_shadow_entry_and_exit_run_the_live_executor_path_end_to_end(self):
        from src.storage.ledger import TransactionalLedger
        from src.strategy.executor import TradeExecutor
        from src.strategy.position_manager import PositionManager
        from src.shadow.paper_exchange import PaperBankroll

        ledger = TransactionalLedger("sqlite+aiosqlite:///:memory:")
        await ledger.initialize()
        book = Book()
        book.set(KX, asks=[(52, 10)], bids=[(51, 10)])
        paper, _, _ = exchange(book)
        real = SimpleNamespace(orderbook_manager=book, resolve_exchange_index=AsyncMock(return_value=0),
                               create_order=AsyncMock())
        paper_client = PaperTradingClient(real, paper)
        positions = PositionManager(1000, 300)
        executor = TradeExecutor(paper_client, positions, ledger, submissions_enabled=False, paper_trading=True,
                                 metrics_file=".ledger-test-data/paper-metrics.json")

        async def settle():
            for _ in range(50):
                await asyncio.sleep(0)

        await executor.execute_trade(ticker=KX, side="yes", action="buy", price=52, size=4, edge=.1,
                                     sizing_edge=.1, pinnacle_price=.6, kalshi_price=.52, client_order_id="entry")
        await executor._process_order(executor.order_queue.get_nowait())
        await settle()
        held = await positions.get_position(KX, "yes")
        assert held["size"] == 4

        book.set(KX, asks=[(58, 10)], bids=[(57, 10)])  # the market caught up
        await executor.execute_trade(ticker=KX, side="yes", action="sell", price=57, size=4, edge=0,
                                     client_order_id="exit", close_reason="convergence")
        queue = executor.exit_queue if executor.exit_queue is not None else executor.order_queue
        await executor._process_order(queue.get_nowait())
        await settle()
        assert await positions.get_position(KX, "yes") is None
        realized = await ledger.realized_pnl_total()
        fees = sum(FeeCalculator(fee_coefficient=0.07).order_fee(4, price, False, ticker=KX) for price in (52, 57))
        assert float(realized) == pytest.approx(4 * (57 - 52) / 100 - fees, abs=.011)
        real.create_order.assert_not_awaited()

        bankroll = await PaperBankroll(ledger, positions, starting_balance=1000, venues=["kalshi"]).refresh()
        assert bankroll["equity"] == pytest.approx(1000 + float(realized))
        await executor.ledger.close()

    def test_shadow_uses_its_own_ledger_and_refuses_the_live_one(self):
        cls = type("TestConfig", (config.Config,), {})
        cls.PAPER_TRADING = True
        cls.SHADOW_LEDGER_DATABASE_URL = cls.LIVE_LEDGER_DATABASE_URL
        assert any("SHADOW_LEDGER_DATABASE_URL" in e for e in cls.validate())
        assert config.Config.SHADOW_LEDGER_DATABASE_URL.endswith("/data/ledger-shadow.db")

    def test_latency_variation_is_reproducible_and_preserves_configured_mean(self):
        import random
        paper, _, _ = exchange(Book(), latency=.2)
        paper.latency_jitter = .35
        paper.rng = random.Random(42)
        samples = [paper.sample_latency(KX) for _ in range(10000)]
        assert min(samples) > 0
        assert max(samples) > .4
        assert sum(samples) / len(samples) == pytest.approx(.2, rel=.02)
        paper.rng = random.Random(42)
        assert paper.sample_latency(KX) == samples[0]

    @pytest.mark.asyncio
    async def test_stale_books_cannot_fill_orders(self):
        book = Book()
        book.set(KX, asks=[(52, 10)])
        book.get_age_seconds = lambda ticker: 5
        paper, fills, _ = exchange(book)
        paper.max_book_age_seconds = 2
        assert (await buy(client(paper), price=52, size=5))["order"]["fill_count_fp"] == "0.00"
        assert fills == []

    @pytest.mark.asyncio
    async def test_trade_above_maker_limit_does_not_invent_fill_volume(self):
        book = Book()
        book.set(KX, asks=[(55, 1)], bids=[(53, 5)])
        paper, fills, _, order_id = await _resting(book, size=10)
        paper.on_trade(KX, True, 57, 3, "sweep")
        assert paper.orders[order_id].filled == 2
        assert fills[0]["count_fp"] == "2.00"
        await paper.close()

    @pytest.mark.asyncio
    async def test_polymarket_cancel_uses_its_venue_and_waits_both_legs(self):
        book = Book()
        paper, _, _ = exchange(book)
        paper.latency_seconds = lambda ticker: .4 if ticker == PM else .1
        order = paper.new_order("cancel", PM, "sell", 55, 4)
        sleeps = []
        async def sleep(delay):
            sleeps.append(delay)
        paper.sleep = sleep
        await client(paper).cancel_order(order.order_id)
        assert sleeps == [.2, .2]
        await paper.close()

    @pytest.mark.asyncio
    async def test_fill_delivery_waits_for_the_return_network_leg(self):
        book = Book()
        book.set(KX, asks=[(52, 5)])
        paper, fills, _ = exchange(book, latency=.2)
        release = asyncio.Event()
        async def sleep(delay):
            await release.wait()
        paper.sleep = sleep
        order = paper.new_order("delayed-message", KX, "buy", 52, 2)
        paper.match_taker(order)
        assert order.filled == 2 and fills == []
        release.set()
        await asyncio.sleep(0)
        assert fills[0]["count_fp"] == "2.00"
        await paper.close()

    @pytest.mark.asyncio
    async def test_a_public_print_cannot_fill_multiple_orders_with_the_same_volume(self):
        book = Book()
        book.set(KX, asks=[(56, 5)], bids=[(53, 5)])
        paper, fills, _, first_id = await _resting(book, size=4)
        second = await client(paper).create_order(ticker=KX, side="yes", action="sell", count=4,
            yes_price=55, client_order_id="second", post_only=True, expiration_ts=2000)
        paper.on_trade(KX, True, 55, 5, "one-print")
        assert paper.orders[first_id].filled == 4
        assert paper.orders[second["order"]["order_id"]].filled == 1
        assert sum(float(fill["count_fp"]) for fill in fills) == 5
        await paper.close()

    @pytest.mark.asyncio
    async def test_order_can_fill_while_cancel_is_in_flight(self):
        book = Book()
        book.set(KX, asks=[(56, 5)], bids=[(53, 5)])
        paper, fills, _, order_id = await _resting(book, size=4)
        paper.latency_seconds = lambda ticker: .2
        calls = []
        async def sleep(delay):
            calls.append(delay)
            if len(calls) == 1:
                paper.on_trade(KX, True, 55, 2, "before-cancel-arrives")
        paper.sleep = sleep
        response = await client(paper).cancel_order(order_id)
        assert response["order"]["status"] == "canceled"
        assert response["order"]["fill_count_fp"] == "2.00"
        assert sum(float(fill["count_fp"]) for fill in fills) == 2
        await paper.close()

    @pytest.mark.parametrize("market_delay, expected", [(0, 1.0), (None, 1.0), (3, 3.0)])
    def test_shadow_polymarket_orders_wait_at_least_the_configured_delay(self, monkeypatch, market_delay, expected):
        import main
        monkeypatch.setattr(main.Config, "SHADOW_POLYMARKET_SECONDS_DELAY", 1.0)
        index = SimpleNamespace(get_market_metadata=lambda ticker: {"seconds_delay": market_delay})
        assert main.LatencyBot._paper_sports_delay(SimpleNamespace(market_index=index), PM) == expected

    @pytest.mark.asyncio
    async def test_a_price_move_during_the_one_second_delay_costs_the_fill(self):
        book = Book()
        book.set(PM, asks=[(40, 10)])

        async def sleep(seconds):
            if seconds == 1.0:  # the sports delay, not the round trip
                book.set(PM, asks=[(45, 10)])
            await asyncio.sleep(0)
        paper = PaperExchange(book, fee_calculator=FeeCalculator(fee_coefficient=0.07),
                              latency_seconds=lambda ticker: 0.0, sports_delay=lambda ticker: 1.0,
                              sleep=sleep, clock=lambda: 1000.0)
        fills = []
        paper.fill_callbacks.append(lambda update: fills.append(update["msg"]))
        response = await buy(client(paper), ticker=PM, price=40, size=4)
        assert response["order"]["status"] == "delayed"
        for _ in range(5):
            await asyncio.sleep(0)
        assert fills == [] and paper.orders[response["order"]["order_id"]].status == "canceled"

    def test_shadow_polymarket_delay_must_be_a_sane_number_of_seconds(self):
        cls = type("TestConfig", (config.Config,), {})
        assert config.Config.SHADOW_POLYMARKET_SECONDS_DELAY == 1.0
        cls.SHADOW_POLYMARKET_SECONDS_DELAY = -1.0
        assert any("SHADOW_POLYMARKET_SECONDS_DELAY" in e for e in cls.validate())


class TestConfirmationRisk:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('failed', [False, True])
    async def test_paper_matches_reserve_exposure_but_are_not_fills_until_confirmation(self, failed):
        book, clock, release = Book(), [1000.0], asyncio.Event()
        book.set(PM, asks=[(50, 10)])
        async def sleep(seconds):
            if seconds == 2:
                await release.wait()
            else:
                await asyncio.sleep(0)
        paper = PaperExchange(book, fee_calculator=FeeCalculator(), latency_seconds=lambda _: 0,
                              confirmation_seconds=2, confirmation_failure_probability=int(failed),
                              sleep=sleep, clock=lambda: clock[0])
        client = PaperTradingClient(SimpleNamespace(), paper)
        fills, updates = [], []
        client.on_fill(fills.append)
        client.on_order_update(updates.append)
        try:
            result = await client.create_order(PM, 'yes', 'buy', 10, yes_price=50, client_order_id='c')
            order_id = result['order']['order_id']
            assert result['order']['status'] == 'pending_settlement'
            assert (await client.get_fills())['fills'] == []
            assert (await client.get_order(order_id))['order']['fill_count_fp'] == '0.00'
            pending = client.pending_matched_exposure()
            assert pending[0]['quantity'] == 10 and pending[0]['notional_dollars'] == 5
            assert pending[0]['matched_at'] == 1000
            # A cancel cannot erase an already matched, unresolved trade.
            assert (await client.cancel_order(order_id))['order']['status'] == 'pending_settlement'
            clock[0] = 1070
            release.set()
            for _ in range(5):
                await asyncio.sleep(0)
            assert client.pending_matched_exposure() == []
            assert updates[-1]['msg']['status'] == ('canceled' if failed else 'executed')
            assert len(fills) == (0 if failed else 1)
            if not failed:
                assert fills[0]['msg']['ts_ms'] == 1_000_000
                assert fills[0]['msg']['trade_status'] == 'CONFIRMED'
            assert len((await client.get_fills())['fills']) == len(fills)
        finally:
            await paper.close()

    @pytest.mark.asyncio
    async def test_confirmation_does_not_restart_hold_time_and_survives_recovery(self):
        manager = PositionManager(1000, 1000)
        matched_at = datetime.now(timezone.utc).timestamp() - 70
        await manager.add_position(PM, 'yes', 10, 50, .1, client_order_id='entry',
                                   entry_fee=.1, entry_fees_known=True, matched_at=matched_at)
        position = await manager.get_position(PM, 'yes', include_cost_basis=True)
        monitor = PositionExitMonitor.__new__(PositionExitMonitor)
        monitor.config = SimpleNamespace(MAX_HOLD_TIME_SECONDS=60)
        assert monitor._expired_size(position, datetime.now(timezone.utc)) == 10
        assert position['entry_time'].timestamp() == pytest.approx(matched_at)
        await manager.replace_positions([position])
        recovered = await manager.get_position(PM, 'yes')
        assert recovered['entry_time'] == position['entry_time']
        assert recovered['entry_fees_known'] is True
        assert recovered['position_id'] == 'entry'
        assert recovered['lifetime_entry_quantity'] == 10

    @pytest.mark.asyncio
    async def test_late_confirmation_keeps_lots_sorted_by_match_time(self):
        manager = PositionManager(1000, 1000)
        stamp = datetime.now(timezone.utc).timestamp()
        await manager.add_position(PM, 'yes', 3, 50, .1, matched_at=stamp - 5)
        await manager.add_position(PM, 'yes', 4, 50, .1, matched_at=stamp - 70)
        position = await manager.get_position(PM, 'yes')
        assert [lot['size'] for lot in position['lots']] == [4, 3]
        assert position['entry_time'].timestamp() == pytest.approx(stamp - 70)

    @pytest.mark.parametrize('field,value', [
        ('EXECUTION_REVERSAL_PROBABILITY', -.1), ('EXECUTION_FAILED_EXIT_PROBABILITY', float('nan')),
        ('EXECUTION_REVERSAL_LOSS_CENTS', -1), ('SHADOW_POLYMARKET_CONFIRMATION_SECONDS', float('inf')),
        ('SHADOW_POLYMARKET_FAILURE_PROBABILITY', 1.1),
    ])
    def test_invalid_risk_and_confirmation_assumptions_fail_config_validation(self, field, value):
        cls = type('TestConfig', (Config,), {field: value})
        assert any(field in message for message in cls.validate())
