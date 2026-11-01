import asyncio
import time

import pytest

from src.polymarket_venue.catalog import parse_games
from src.polymarket_venue.delay import DelayBudget
from tests.test_polymarket_observer import two_way, make_observer, book, normalized
from tests.test_polymarket_uncertain_and_risk_key import _client
from tests.test_polymarket_trading_e2e import accepted
from tests.factories import make_executor


@pytest.mark.parametrize('value', [None, 'INVALID', -1, True, float('nan'), float('inf')])
def test_catalog_preserves_unknown_delay(value):
    game = parse_games([two_way(secondsDelay=value)])[0]
    assert all(outcome.seconds_delay is None for outcome in game.outcomes)


def test_explicit_zero_is_known_and_tail_samples_expire():
    assert parse_games([two_way(secondsDelay=0)])[0].outcomes[0].seconds_delay == 0
    now = [0]
    policy = DelayBudget(lambda _: {'seconds_delay': 1}, clock=lambda: now[0])
    assert policy.horizon(1) == 2.1
    policy.record(request=3, queue=.5)
    assert policy.horizon(1) == 4.5
    assert policy.check('PM-a', 1.5, 5)[0] == 'polymarket_delay_exceeds_signal_lifetime'
    now[0] = 601
    assert policy.horizon(1) == 2.1


def test_queue_is_not_counted_twice_at_send():
    policy = DelayBudget(lambda _: {'seconds_delay': 1})
    policy.record(queue=2)
    assert policy.check('PM-a', 2, 5, queue_complete=True)[0] is None
    # Two seconds already elapsed: three remain, and only request + hold remain.
    assert policy.check('PM-a', 0, 3, queue_complete=True)[0] is None


@pytest.mark.asyncio
async def test_explicit_cancel_waits_for_pending_delay_resolution():
    trading, gateway, *_ = _client()
    gateway.responses.append(accepted('o1', status='delayed', making='0', taking='0', trade_ids=()))
    await trading.create_order('PM-t-mav', 'yes', 'buy', 10, yes_price=48)
    result = await trading.cancel_order('o1')
    assert result['error'] == 'polymarket_pending_delay'
    assert not gateway.cancelled


@pytest.mark.asyncio
async def test_unknown_delay_blocks_buy_but_keeps_exit_available():
    trading, gateway, *_ = _client()
    trading.market_index.market_metadata['PM-t-mav']['seconds_delay'] = None
    result = await trading.create_order('PM-t-mav', 'yes', 'buy', 10, yes_price=48)
    assert result['error'] == 'polymarket_delay_unknown'
    assert not gateway.posted
    gateway.responses.append(accepted('exit', making='10', taking='4.80'))
    await trading.create_order('PM-t-mav', 'yes', 'sell', 10, yes_price=48)
    assert gateway.posted


@pytest.mark.asyncio
async def test_submission_rejects_delay_that_outlives_remaining_signal():
    trading, gateway, *_ = _client()
    trading.order_submission_deadline = lambda _: time.monotonic() + .5
    result = await trading.create_order('PM-t-mav', 'yes', 'buy', 10, yes_price=48)
    assert result['error'] == 'polymarket_delay_exceeds_signal_lifetime'
    assert result['not_submitted'] and not gateway.posted


@pytest.mark.asyncio
async def test_admission_and_queue_wait_both_apply_budget():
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
async def test_observer_full_horizon_detects_edge_lost_after_exchange_delay(tmp_path, monkeypatch):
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
async def test_actual_fill_cohort_excludes_nonfills(monkeypatch):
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


def test_shadow_delay_floor_raises_short_delays_and_keeps_unknown_unknown():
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
