"""Execution quality and the Polymarket delay budget."""
import asyncio
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.polymarket_venue.catalog import parse_games
from src.polymarket_venue.delay import DelayBudget
from src.strategy.execution_quality import ExecutionQualityConfig, ExecutionQualityEngine
from tests.factories import make_kalshi_client, make_executor
from tests.polymarket_venue.observer_helpers import two_way, make_observer, book, normalized
from tests.polymarket_venue.trading_helpers import accepted
from tests.polymarket_venue.trading_helpers import _client


class TestExecutionQuality:
    @pytest.mark.asyncio
    async def test_execution_quality_captures_prices_fees_markouts_and_dimensions(self, monkeypatch):
        async def immediate_sleep(_seconds):
            return None

        monkeypatch.setattr("src.strategy.execution_quality.asyncio.sleep", immediate_sleep)
        engine = ExecutionQualityEngine(
            ExecutionQualityConfig(minimum_fills=10),
            mark_provider=lambda _ticker, _side: 49.0,
        )
        submitted_at = time.time() - 0.1
        engine.record_submission(
            "client-1",
            ticker="KXNBA-GAME-TEAM",
            side="yes",
            action="buy",
            expected_price_cents=50,
            quantity=2,
            sport="KXNBA",
            start_time=time.time() + 1200,
            book_depth=40,
            submitted_at=submitted_at,
        )
        engine.record_ack("client-1", "order-1", latency_ms=12.5)
        engine.record_queue_position("order-1", 8, 40)
        engine.record_fill(
            fill_id="fill-1",
            client_order_id="client-1",
            order_id="order-1",
            realized_price_cents=51,
            quantity=2,
            predicted_fee_dollars=0.02,
            actual_fee_dollars=0.03,
        )
        await asyncio.gather(*engine._markout_tasks)

        snapshot = engine.snapshot()
        assert snapshot["ack_latency_ms"]["p95"] == 12.5
        assert snapshot["expected_vs_realized"]["mean_expected_price_cents"] == 50
        assert snapshot["expected_vs_realized"]["mean_realized_price_cents"] == 51
        assert snapshot["expected_vs_realized"]["slippage_cents"]["mean"] == 1
        assert snapshot["slippage_by_market"]["KXNBA-GAME-TEAM"]["count"] == 1
        assert snapshot["slippage_by_sport"]["KXNBA"]["mean"] == 1
        assert snapshot["slippage_by_time_to_start"]["5m_to_30m"]["mean"] == 1
        assert snapshot["markouts_cents"]["1000"]["mean"] == -2
        assert snapshot["markouts_cents"]["1000"]["adverse_selection_rate"] == 1
        assert snapshot["fees"]["mean_absolute_error_dollars"] == pytest.approx(0.01)
        queue = snapshot["fill_probability_by_queue_and_depth"]
        assert queue["queue=1_to_10|depth=10_to_50"]["probability"] == 1
        await engine.close()

    def test_execution_quality_suspends_after_minimum_bad_entry_fills(self):
        reasons = []
        engine = ExecutionQualityEngine(
            ExecutionQualityConfig(
                minimum_fills=2,
                max_mean_slippage_cents=0.5,
                max_ack_p95_ms=10_000,
            ),
            suspend_callback=reasons.append,
        )
        now = time.time()
        for index in range(2):
            client_id = f"client-{index}"
            engine.record_submission(
                client_id,
                ticker="KXNFL-GAME-TEAM",
                side="yes",
                action="buy",
                expected_price_cents=50,
                quantity=1,
                submitted_at=now,
            )
            engine.record_fill(
                fill_id=f"fill-{index}",
                client_order_id=client_id,
                order_id=None,
                realized_price_cents=52,
                quantity=1,
                predicted_fee_dollars=0.01,
                actual_fee_dollars=0.01,
                filled_at=now,
            )

        assert engine.suspended
        assert engine.suspension_reason == "mean_slippage=2.000c"
        assert reasons == ["mean_slippage=2.000c"]

    def test_cancellation_latency_and_unfilled_queue_outcome(self):
        engine = ExecutionQualityEngine(ExecutionQualityConfig(minimum_fills=10))
        engine.record_submission(
            "client-1", ticker="KXMLB-GAME-TEAM", side="no", action="buy",
            expected_price_cents=45, quantity=1,
        )
        engine.record_ack("client-1", "order-1", latency_ms=10)
        engine.record_queue_position("order-1", 60, 250)
        engine.record_cancel_requested("order-1")
        engine.record_cancel_ack("order-1", latency_ms=25)

        snapshot = engine.snapshot()
        assert snapshot["cancellation_latency_ms"]["p95"] == 25
        outcome = snapshot["fill_probability_by_queue_and_depth"][
            "queue=51_to_200|depth=over_200"
        ]
        assert outcome == {"samples": 1, "fills": 0, "probability": 0.0}

    def test_low_queue_fill_probability_suspends_entries(self):
        reasons = []
        engine = ExecutionQualityEngine(
            ExecutionQualityConfig(
                minimum_fills=100,
                minimum_queue_samples=2,
                min_fill_probability=0.5,
            ),
            suspend_callback=reasons.append,
        )
        for index in range(2):
            client_id, order_id = f"client-{index}", f"order-{index}"
            engine.record_submission(
                client_id, ticker="KXNHL-GAME-TEAM", side="yes", action="buy",
                expected_price_cents=50, quantity=1,
            )
            engine.record_ack(client_id, order_id, latency_ms=10)
            engine.record_queue_position(order_id, 25, 100)
            engine.record_terminal(order_id, filled=False)

        assert engine.suspended
        assert reasons == ["queue_fill_probability=0.0%"]

    @pytest.mark.asyncio
    async def test_kalshi_queue_position_api_uses_documented_filters(self):
        client = make_kalshi_client()
        client.subaccount = 3
        client._update_activity = lambda: None
        client.client = SimpleNamespace(
            get_order_queue_positions=AsyncMock(
                return_value=SimpleNamespace(
                    to_dict=lambda: {
                        "queue_positions": [{
                            "order_id": "order-1",
                            "market_ticker": "KXTEST",
                            "queue_position_fp": "10.00",
                        }]
                    }
                )
            )
        )

        async def execute(call, **_kwargs):
            return await call()

        client._execute_with_rate_limit = execute
        response = await client.get_queue_positions(
            market_tickers=["KXTEST", "KXTEST"], event_ticker="EVENT"
        )

        assert response["queue_positions"][0]["queue_position_fp"] == "10.00"
        client.client.get_order_queue_positions.assert_awaited_once_with(
            market_tickers="KXTEST", event_ticker="EVENT", subaccount=3
        )


class TestPolymarketDelayBudget:
    @pytest.mark.parametrize('value', [None, 'INVALID', -1, True, float('nan'), float('inf')])
    def test_catalog_preserves_unknown_delay(self, value):
        game = parse_games([two_way(secondsDelay=value)])[0]
        assert all(outcome.seconds_delay is None for outcome in game.outcomes)

    def test_explicit_zero_is_known_and_tail_samples_expire(self):
        assert parse_games([two_way(secondsDelay=0)])[0].outcomes[0].seconds_delay == 0
        now = [0]
        policy = DelayBudget(lambda _: {'seconds_delay': 1}, clock=lambda: now[0])
        assert policy.horizon(1) == 2.1
        policy.record(request=3, queue=.5)
        assert policy.horizon(1) == 4.5
        assert policy.check('PM-a', 1.5, 5)[0] == 'polymarket_delay_exceeds_signal_lifetime'
        now[0] = 601
        assert policy.horizon(1) == 2.1

    def test_queue_is_not_counted_twice_at_send(self):
        policy = DelayBudget(lambda _: {'seconds_delay': 1})
        policy.record(queue=2)
        assert policy.check('PM-a', 2, 5, queue_complete=True)[0] is None
        # Two seconds already elapsed: three remain, and only request + hold remain.
        assert policy.check('PM-a', 0, 3, queue_complete=True)[0] is None

    @pytest.mark.asyncio
    async def test_explicit_cancel_waits_for_pending_delay_resolution(self):
        trading, gateway, *_ = _client()
        gateway.responses.append(accepted('o1', status='delayed', making='0', taking='0', trade_ids=()))
        await trading.create_order('PM-t-mav', 'yes', 'buy', 10, yes_price=48)
        result = await trading.cancel_order('o1')
        assert result['error'] == 'polymarket_pending_delay'
        assert not gateway.cancelled

    @pytest.mark.asyncio
    async def test_unknown_delay_blocks_buy_but_keeps_exit_available(self):
        trading, gateway, *_ = _client()
        trading.market_index.market_metadata['PM-t-mav']['seconds_delay'] = None
        result = await trading.create_order('PM-t-mav', 'yes', 'buy', 10, yes_price=48)
        assert result['error'] == 'polymarket_delay_unknown'
        assert not gateway.posted
        gateway.responses.append(accepted('exit', making='10', taking='4.80'))
        await trading.create_order('PM-t-mav', 'yes', 'sell', 10, yes_price=48)
        assert gateway.posted

    @pytest.mark.asyncio
    async def test_submission_rejects_delay_that_outlives_remaining_signal(self):
        trading, gateway, *_ = _client()
        trading.order_submission_deadline = lambda _: time.monotonic() + .5
        result = await trading.create_order('PM-t-mav', 'yes', 'buy', 10, yes_price=48)
        assert result['error'] == 'polymarket_delay_exceeds_signal_lifetime'
        assert result['not_submitted'] and not gateway.posted

    @pytest.mark.asyncio
    async def test_admission_and_queue_wait_both_apply_budget(self):
        trading, gateway, *_ = _client()
        executor = make_executor(kalshi_client=trading)
        context = {'latency_signal': {'received': {'monotonic_ns': time.monotonic_ns() - 4_000_000_000}}}
        assert await executor.execute_trade('PM-t-mav', 'yes', 'buy', 48, 5, .2,
                                           sizing_edge=.2, execution_context=context) is None
        cid = await executor.execute_trade('PM-t-mav', 'yes', 'buy', 48, 5, .2, sizing_edge=.2)
        assert cid
        request = executor.order_queue.get_nowait()
        timestamp, retries = executor.pending_client_order_ids[cid]
        executor.pending_client_order_ids[cid] = (timestamp - 3.5, retries)
        assert await executor._entry_submission_reason(request) == 'polymarket_delay_exceeds_signal_lifetime'
        assert not gateway.posted

    @pytest.mark.asyncio
    async def test_observer_full_horizon_detects_edge_lost_after_exchange_delay(self, tmp_path, monkeypatch):
        from src.polymarket_venue import observer as module
        observer, stream = make_observer(tmp_path, [two_way(secondsDelay=.03)])
        observer.delay_budget = DelayBudget(request_floor=.04, queue_floor=.01)
        book(stream, 't-mav', .47, .48)
        book(stream, 't-hou', .5, .52)
        clock = [1.0]
        monkeypatch.setattr(module.time, 'monotonic_ns', lambda: int(clock[0] * 1e9))
        monkeypatch.setattr(module, 'CHECKPOINTS', (.1,))
        async def advance(seconds):
            clock[0] += seconds
            if clock[0] >= 1.05:
                book(stream, 't-mav', .59, .6)
        monkeypatch.setattr(module.asyncio, 'sleep', advance)
        match, _ = observer.matcher.match(normalized())
        await observer._observe_unsafe({'alert_received_monotonic_ns': 1_000_000_000}, normalized(), match)
        track = observer._queue.get_nowait()['outcomes']['home']
        assert track['survived_delay'] is True
        assert track['execution_horizon_seconds'] == pytest.approx(.08)
        assert track['survived_execution_horizon'] is False

    @pytest.mark.asyncio
    async def test_actual_fill_cohort_excludes_nonfills(self, monkeypatch):
        from src.strategy.execution_quality import ExecutionQualityEngine, ExecutionQualityConfig
        async def immediate(_):
            pass
        monkeypatch.setattr('src.strategy.execution_quality.asyncio.sleep', immediate)
        engine = ExecutionQualityEngine(ExecutionQualityConfig(), mark_provider=lambda *_: 53)
        for cid in ('real', 'unfilled'):
            engine.record_submission(cid, ticker='PM-a', side='yes', action='buy',
                                     expected_price_cents=50, quantity=2)
            if cid != 'unfilled':
                engine.record_fill(fill_id=cid, client_order_id=cid, order_id=cid,
                                   realized_price_cents=50, quantity=2, predicted_fee_dollars=.02,
                                   actual_fee_dollars=.02)
        await asyncio.gather(*engine._markout_tasks)
        report = engine.snapshot()['actual_filled_entry_markouts_by_venue']['polymarket'][1000]
        assert report['samples'] == 1
        assert report['after_entry_fee_cents']['mean'] == 2
        await engine.close()

    def test_shadow_delay_floor_raises_short_delays_and_keeps_unknown_unknown(self):
        delays = {'PM-zero': 0, 'PM-slow': 3, 'PM-unknown': None}
        policy = DelayBudget(lambda ticker: {'seconds_delay': delays[ticker]}, delay_floor=1.0)
        assert policy.horizon(0) == policy.horizon(1) == 2.1
        assert policy.horizon(3) == 4.1
        assert policy.horizon(None) is None
        reason, details = policy.check('PM-zero', 0, 5)
        assert reason is None
        assert (details['seconds_delay'], details['market_seconds_delay'], details['delay_floor_seconds']) == (1.0, 0, 1.0)
        assert policy.check('PM-unknown', 0, 5)[0] == 'polymarket_delay_unknown'
        # Without a floor an explicit zero stays zero, as live.
        assert DelayBudget().horizon(0) == 1.1
