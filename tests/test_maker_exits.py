"""Maker (post-only) exits: price choice, supervision, submission and rejection."""

import time
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.strategy.exit_monitor import ExitCondition, MAKER_EXIT_CANCEL_GRACE_SECONDS
from tests.test_client_shutdown_safety import client, _order  # noqa: F401  (fixture)
from tests.test_live_exit_targets import _monitor, _position
from tests.test_unsent_order_cleanup import _executor


def _maker_monitor(bid, ask, *, enabled=True, fair_prob=0.60):
    # Entered at 52 with a 60 target; the market has repriced to it.
    monitor, _calls = _monitor(bid, ask, entry_price=52, target_price=60, fair_prob=fair_prob)
    monitor.config.MAKER_EXITS_ENABLED = enabled
    monitor.config.MAKER_EXIT_TIMEOUT_SECONDS = 5
    monitor.pending_exit_orders = {}
    monitor.maker_exit_orders = {}
    return monitor


@pytest.mark.asyncio
@pytest.mark.parametrize("bid,ask,expected", [(58, 61, 60), (59, 60, 60)])
async def test_converged_exit_rests_inside_the_spread_without_crossing(bid, ask, expected):
    monitor = _maker_monitor(bid, ask)

    result = await monitor._check_exit_conditions(_position(52))

    assert result.should_exit and result.maker
    assert result.reason == "convergence"
    # One tick inside the ask when that stays above the bid, else join the ask.
    assert result.exit_price == expected


@pytest.mark.asyncio
async def test_maker_exits_disabled_or_already_tried_sell_at_the_bid():
    disabled = _maker_monitor(58, 61, enabled=False)
    tried = _maker_monitor(58, 61)
    tried.position_targets["TEST:yes"]["maker_exit_attempted"] = True

    for monitor in (disabled, tried):
        result = await monitor._check_exit_conditions(_position(52))
        assert result.should_exit and not result.maker
        assert (result.reason, result.exit_price) == ("convergence", 58)


@pytest.mark.asyncio
async def test_urgent_exits_never_rest():
    # Stop loss: bid fell 5 from the 51 entry bid.
    monitor = _maker_monitor(46, 48, fair_prob=0.47)

    result = await monitor._check_exit_conditions(_position(52))

    assert result.should_exit and not result.maker
    assert result.reason == "stop_loss"


@pytest.mark.asyncio
async def test_maker_exit_submits_expiring_post_only_sell_and_is_tracked():
    monitor = _maker_monitor(58, 61)
    monitor.executor = SimpleNamespace(execute_trade=AsyncMock(return_value="exit-1"))
    condition = ExitCondition(True, 60, "convergence", "converged", maker=True)

    before = time.time()
    await monitor._execute_exit(_position(52), condition)

    kwargs = monitor.executor.execute_trade.await_args.kwargs
    assert kwargs["action"] == "sell" and kwargs["price"] == 60 and kwargs["size"] == 10
    assert kwargs["post_only"] is True
    assert before + 5 <= kwargs["expiration_ts"] <= time.time() + 6
    assert monitor.pending_exit_orders["TEST:yes"][0] == "exit-1"
    assert monitor.maker_exit_orders["TEST:yes"] == "exit-1"
    assert monitor.position_targets["TEST:yes"]["maker_exit_attempted"] is True


@pytest.mark.asyncio
async def test_taker_exit_passes_no_maker_arguments():
    monitor = _maker_monitor(58, 61, enabled=False)
    monitor.executor = SimpleNamespace(execute_trade=AsyncMock(return_value="exit-1"))

    await monitor._execute_exit(_position(52), ExitCondition(True, 58, "convergence", "converged"))

    assert "post_only" not in monitor.executor.execute_trade.await_args.kwargs
    assert "TEST:yes" not in monitor.maker_exit_orders


@pytest.mark.asyncio
@pytest.mark.parametrize("bid,ask,age,cancels", [
    (58, 61, 1.0, False),   # still converged: keep resting
    (46, 48, 1.0, True),    # stop loss while resting: cancel first
    (58, 61, 5 + MAKER_EXIT_CANCEL_GRACE_SECONDS + 1, True),  # past expiry
])
async def test_resting_maker_exit_is_supervised(bid, ask, age, cancels):
    monitor = _maker_monitor(bid, ask, fair_prob=0.60 if bid > 50 else 0.47)
    monitor.position_targets["TEST:yes"]["maker_exit_attempted"] = True
    monitor.executor = SimpleNamespace(cancel_resting_order=AsyncMock(return_value=True))
    pending = ("exit-1", time.time() - age)
    monitor.pending_exit_orders["TEST:yes"] = pending
    monitor.maker_exit_orders["TEST:yes"] = "exit-1"

    assert monitor._is_maker_exit("TEST:yes", pending)
    await monitor._supervise_maker_exit(_position(52), "TEST:yes", pending)

    if cancels:
        monitor.executor.cancel_resting_order.assert_awaited_once_with("exit-1")
    else:
        monitor.executor.cancel_resting_order.assert_not_awaited()


def test_ended_maker_exit_releases_both_blocks():
    monitor = _maker_monitor(58, 61)
    monitor.pending_exit_orders["TEST:yes"] = ("exit-1", time.time())
    monitor.maker_exit_orders["TEST:yes"] = "exit-1"

    monitor.clear_pending_exit("TEST", "exit-1", side="yes")

    assert "TEST:yes" not in monitor.pending_exit_orders
    assert "TEST:yes" not in monitor.maker_exit_orders


def test_restored_pending_exit_is_not_treated_as_maker():
    monitor = _maker_monitor(58, 61)
    assert not monitor._is_maker_exit("TEST:yes", ("restored", time.time()))


@pytest.mark.asyncio
async def test_executor_rejects_post_only_buys_and_non_expiring_sells():
    executor = await _executor()
    with pytest.raises(ValueError):
        await executor.execute_trade(
            ticker="T", side="yes", action="buy", price=40, size=1, edge=.1,
            sizing_edge=.1, post_only=True, expiration_ts=int(time.time()) + 5,
        )
    with pytest.raises(ValueError):
        await executor.execute_trade(
            ticker="T", side="yes", action="sell", price=60, size=1, edge=0.0, post_only=True,
        )


@pytest.mark.asyncio
async def test_executor_submits_post_only_exit_as_expiring_resting_order():
    executor = await _executor()
    executor.submissions_enabled = True
    executor.use_batch = True  # maker exits must bypass batching
    executor.kalshi_client.create_order = AsyncMock(
        return_value={"order": {"order_id": "ex-1", "status": "resting"}},
    )
    executor.kalshi_client.queue_order = AsyncMock()
    expiry = int(time.time()) + 5
    request = {
        "ticker": "TEST", "side": "yes", "action": "sell", "price": 60, "size": 3,
        "edge": 0.0, "sizing_edge": None, "pinnacle_price": 0.0, "kalshi_price": 0.6,
        "client_order_id": "exit-1", "exit_monitor": None, "close_reason": "convergence",
        "execution_context": {}, "post_only": True, "expiration_ts": expiry,
    }
    executor._store_order_metadata("exit-1", {
        "client_order_id": "exit-1", "order_id": None, "ticker": "TEST", "side": "yes",
        "action": "sell", "price": 60, "quantity": 3, "filled_size": 0, "fees_paid": 0.0,
        "execution_context": {}, "post_only": True, "expiration_ts": expiry,
    })

    await executor._process_order(request)

    executor.kalshi_client.queue_order.assert_not_awaited()
    kwargs = executor.kalshi_client.create_order.await_args.kwargs
    assert kwargs["time_in_force"] == "good_till_canceled"
    assert kwargs["post_only"] is True and kwargs["expiration_ts"] == expiry
    assert executor.trade_metadata["exit-1"]["order_id"] == "ex-1"


@pytest.mark.asyncio
async def test_cancel_resting_order_cancels_known_orders_and_resolves_uncertain_ones():
    executor = await _executor()
    executor._cancel_timed_out_order = AsyncMock(
        side_effect=lambda cid, metadata: metadata.__setitem__("cancel_requested", True),
    )
    executor._resolve_unknown_submission = AsyncMock()
    executor.trade_metadata["known"] = {"client_order_id": "known", "order_id": "ex-1"}
    executor.trade_metadata["uncertain"] = {"client_order_id": "uncertain", "submission_uncertain": True}

    assert await executor.cancel_resting_order("known") is True
    assert await executor.cancel_resting_order("known") is True  # already requested
    executor._cancel_timed_out_order.assert_awaited_once()
    assert await executor.cancel_resting_order("uncertain") is False
    executor._resolve_unknown_submission.assert_awaited_once()
    assert await executor.cancel_resting_order("missing") is False


@pytest.mark.asyncio
async def test_post_only_order_is_sent_once_and_a_4xx_is_a_definitive_rejection(client):  # noqa: F811
    class _Rejected(Exception):
        status = 400
        body = "post only order would cross"

    client.client.create_order_v2 = AsyncMock(side_effect=_Rejected())

    result = await client.create_order(
        **_order("exit", action="sell"), time_in_force="good_till_canceled",
        post_only=True, expiration_ts=int(time.time()) + 5,
    )

    assert result["not_submitted"] is True and result["rejected"] is True
    client.client.create_order_v2.assert_awaited_once()
    sent = client.client.create_order_v2.await_args.kwargs
    assert sent["post_only"] is True and sent["time_in_force"] == "good_till_canceled"


@pytest.mark.asyncio
async def test_post_only_network_error_stays_uncertain(client):  # noqa: F811
    client.client.create_order_v2 = AsyncMock(side_effect=ConnectionError("reset"))

    with pytest.raises(Exception):
        await client.create_order(
            **_order("exit", action="sell"), time_in_force="good_till_canceled",
            post_only=True, expiration_ts=int(time.time()) + 5,
        )
    client.client.create_order_v2.assert_awaited_once()


@pytest.mark.asyncio
async def test_regular_orders_still_send_post_only_false(client):  # noqa: F811
    await client.create_order(**_order())
    assert client.client.create_order_v2.await_args.kwargs["post_only"] is False
