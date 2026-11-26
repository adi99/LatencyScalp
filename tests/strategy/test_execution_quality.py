"""Execution quality of Kalshi orders and fills."""
import asyncio
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.strategy.execution_quality import ExecutionQualityConfig, ExecutionQualityEngine
from tests.factories import make_kalshi_client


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


class TestFilledEntryMarkouts:
    @pytest.mark.asyncio
    async def test_actual_fill_cohort_excludes_nonfills(self, monkeypatch):
        from src.strategy.execution_quality import ExecutionQualityEngine, ExecutionQualityConfig
        async def immediate(_):
            pass
        monkeypatch.setattr('src.strategy.execution_quality.asyncio.sleep', immediate)
        engine = ExecutionQualityEngine(ExecutionQualityConfig(), mark_provider=lambda *_: 53)
        for cid in ('real', 'unfilled'):
            engine.record_submission(cid, ticker='KX-a', side='yes', action='buy',
                                     expected_price_cents=50, quantity=2)
            if cid != 'unfilled':
                engine.record_fill(fill_id=cid, client_order_id=cid, order_id=cid,
                                   realized_price_cents=50, quantity=2, predicted_fee_dollars=.02,
                                   actual_fee_dollars=.02)
        await asyncio.gather(*engine._markout_tasks)
        report = engine.snapshot()['actual_filled_entry_markouts_by_venue']['kalshi'][1000]
        assert report['samples'] == 1
        assert report['after_entry_fee_cents']['mean'] == 2
        await engine.close()


# --- Published markouts --------------------------------------------------------


@pytest.mark.asyncio
async def test_published_markouts_carry_side_sport_price_age_and_fees(monkeypatch):
    async def immediate_sleep(_seconds):
        return None

    monkeypatch.setattr("src.strategy.execution_quality.asyncio.sleep", immediate_sleep)
    published = []
    engine = ExecutionQualityEngine(ExecutionQualityConfig(minimum_fills=10), mark_provider=lambda *_: 55.0)
    engine.sample_sink = lambda kind, sample_id, details: published.append((kind, sample_id, details))
    engine.record_submission("c1", ticker="KXNBAGAME-HOME", side="yes", action="buy", expected_price_cents=52,
                             quantity=10, sport="basketball", reference_age_seconds=1.7)
    engine.record_fill(fill_id="f1", client_order_id="c1", order_id="o1", realized_price_cents=52, quantity=10,
                       predicted_fee_dollars=0.18, actual_fee_dollars=0.18)
    await asyncio.gather(*engine._markout_tasks)

    markouts = {details["horizon_ms"]: (sample_id, details) for kind, sample_id, details in published if kind == "markout"}
    assert sorted(markouts) == [100, 1000, 5000, 30000]
    sample_id, details = markouts[1000]
    assert sample_id == "markout:f1:1000"
    assert details["markout_cents"] == 3 and details["adverse"] is False
    assert (details["action"], details["sport"], details["reference_age_seconds"]) == ("buy", "basketball", 1.7)
    assert (details["fill_id"], details["quantity"], details["realized_price_cents"]) == ("f1", 10, 52)
    assert details["after_entry_fee_cents"] == pytest.approx(3 - 1.8)


def test_an_invalid_price_age_is_stored_as_unknown():
    engine = ExecutionQualityEngine()
    for bad in (float("nan"), True, "2"):
        engine.record_submission("c", ticker="T", side="yes", action="buy", expected_price_cents=50,
                                 quantity=1, reference_age_seconds=bad)
        assert engine.orders["c"]["reference_age_seconds"] is None
