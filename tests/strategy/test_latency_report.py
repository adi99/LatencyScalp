"""Latency report milestones and stage breakdown."""

from unittest.mock import AsyncMock, Mock
import json
import math
import time

import pytest

from scripts import lag_histogram as lag
from src.strategy.latency_report import (
    CLOCK_BASIS,
    CROSS_CLOCK,
    LATENCIES,
    build_latency_report,
    wall_elapsed,
)
from src.strategy.latency_tracker import alert_context, ask_depth, timestamp
from tests.factories import make_kalshi_websocket
from tests.strategy.executor.reconciliation_helpers import _executor, _fill
from tests.strategy.latency_report_helpers import CLOCK, _context
from tests.strategy.latency_tracker_helpers import begin, tracker, apply, delta


def _event(stage, event_id, monotonic_ns=None, clock=CLOCK, **details):
    observed = {'wall_time': 0, 'monotonic_ns': monotonic_ns} if monotonic_ns is not None else None
    return {'event_id': event_id, 'signal_id': 's1', 'client_order_id': 'order-1', 'stage': stage,
            'clock_session_id': clock, 'observed': observed, **details}


def _latency(report, name):
    return report['latency_ms'][name]


class TestLatencyBreakdown:
    """Stage-by-stage latency: receipt, source, submission, fill receipt and confirmation."""

    def test_every_requested_stage_is_reported_with_its_clock_basis(self):
        for name in ('receipt_to_decision', 'source_to_decision', 'decision_to_submit', 'fill_to_confirmation'):
            assert name in LATENCIES and name in CLOCK_BASIS
        assert set(CROSS_CLOCK) <= set(LATENCIES)
        report = build_latency_report([], [])
        assert report['clock_skew_samples'] == {'source_to_decision': 0, 'dispatch_to_receipt': 0,
                                                'dispatch_to_decision': 0, 'exchange_fill_to_receipt': 0}
        assert report['clock_basis'] == CLOCK_BASIS

    def test_receipt_and_source_to_decision(self):
        report = build_latency_report([_context()], [])
        assert _latency(report, 'receipt_to_decision') == {'samples': 1, 'p50': 15.0, 'p95': 15.0, 'p99': 15.0}
        assert _latency(report, 'source_to_decision')['p50'] == pytest.approx(215.0)

    @pytest.mark.parametrize('source', [None, 'unknown', float('nan'), 0])
    def test_source_to_decision_needs_a_usable_source_time(self, source):
        report = build_latency_report([_context(source_updated_at=source)], [])
        assert _latency(report, 'source_to_decision')['samples'] == 0
        assert report['clock_skew_samples']['source_to_decision'] == 0

    def test_source_time_comes_from_the_triggering_drop_not_the_oldest_cached_outcome(self):
        report = build_latency_report([_context(source_updated_at=990.0, alert_source_updated_at=1000.1)], [])
        assert _latency(report, 'source_to_decision')['p50'] == pytest.approx(115.0)
        assert alert_context({'source_updated_at': 990.0,
                              'pinnodds_drop': {'source_updated_at': 1000.1}})['alert_source_updated_at'] == 1000.1
        assert alert_context({'source_updated_at': 990.0})['alert_source_updated_at'] is None
        assert alert_context({'pinnodds_drop': 'bad'})['alert_source_updated_at'] is None

    def test_dispatch_stamps_give_millisecond_pinnodds_timing(self):
        report = build_latency_report([_context(alert_flushed_at=1000.101, alert_dispatched_at=1000.134)], [])
        assert _latency(report, 'flush_to_dispatch')['p50'] == pytest.approx(33.0)
        assert _latency(report, 'dispatch_to_receipt')['p50'] == pytest.approx(66.0)
        assert _latency(report, 'dispatch_to_decision')['p50'] == pytest.approx(81.0)
        for name in ('flush_to_dispatch', 'dispatch_to_receipt', 'dispatch_to_decision'):
            assert name in LATENCIES and name in CLOCK_BASIS

    def test_missing_dispatch_stamps_report_no_samples(self):
        report = build_latency_report([_context()], [])
        for name in ('flush_to_dispatch', 'dispatch_to_receipt', 'dispatch_to_decision'):
            assert _latency(report, name)['samples'] == 0
        assert report['clock_skew_samples']['dispatch_to_receipt'] == 0

    def test_dispatch_after_receipt_is_counted_as_clock_skew(self):
        report = build_latency_report([_context(alert_dispatched_at=1000.3)], [])
        assert _latency(report, 'dispatch_to_receipt')['samples'] == 0
        assert report['clock_skew_samples']['dispatch_to_receipt'] == 1

    def test_flush_after_dispatch_is_ignored(self):
        report = build_latency_report([_context(alert_flushed_at=1000.2, alert_dispatched_at=1000.1)], [])
        assert _latency(report, 'flush_to_dispatch')['samples'] == 0

    @pytest.mark.parametrize('drop,flushed,dispatched', [
        ({'flushed_ms': 1777625196201, 'dispatched_ms': 1777625196234}, 1777625196.201, 1777625196.234),
        ({'flushed_ms': '1777625196201', 'dispatched_ms': 1777625196234.0}, 1777625196.201, 1777625196.234),
        ({}, None, None),
        ({'flushed_ms': None, 'dispatched_ms': True}, None, None),
        ({'flushed_ms': 'soon', 'dispatched_ms': float('nan')}, None, None),
        # Seconds, not milliseconds: would otherwise read as 1970.
        ({'flushed_ms': 1777625196, 'dispatched_ms': 1777625196}, None, None),
    ])
    def test_alert_context_reads_millisecond_drop_stamps(self, drop, flushed, dispatched):
        context = alert_context({'pinnodds_drop': drop})
        assert context['alert_flushed_at'] == (pytest.approx(flushed) if flushed else None)
        assert context['alert_dispatched_at'] == (pytest.approx(dispatched) if dispatched else None)
        assert alert_context({})['alert_dispatched_at'] is None

    def test_source_after_decision_is_counted_as_clock_skew_not_latency(self):
        report = build_latency_report([_context(source_updated_at=1000.5)], [])
        assert _latency(report, 'source_to_decision')['samples'] == 0
        assert report['clock_skew_samples']['source_to_decision'] == 1

    def test_receipt_to_decision_requires_the_signal_clock(self):
        report = build_latency_report([_context(clock_session_id=None)], [])
        assert _latency(report, 'receipt_to_decision')['samples'] == 0

    def test_decision_to_submit_uses_the_first_attempt_on_the_same_clock(self):
        events = [
            _event('order_queued', 'q', 1_016_000_000),
            _event('http_attempt_started', 'a1', 1_040_000_000, attempt=1),
            _event('http_attempt_started', 'a2', 1_090_000_000, attempt=2),
        ]
        report = build_latency_report([_context()], events)
        assert _latency(report, 'decision_to_submit')['p50'] == 25.0
        assert _latency(report, 'queue_to_http')['p50'] == 24.0

    def test_fill_receipt_and_confirmation_are_measured_once_per_fill(self):
        received = {'wall_time': 1001.050, 'monotonic_ns': 2_000_000_000}
        events = [
            _event('fill_processed', 'f', 2_001_000_000, fill_id='fill-1', quantity=10, price_cents=52,
                   received=received, exchange_timestamp=1001.0),
            _event('fill_confirmed', 'c1', 2_004_000_000, fill_id='fill-1', received=received),
            _event('fill_confirmed', 'c2', 2_009_000_000, fill_id='fill-1', received=received),  # duplicate
        ]
        report = build_latency_report([_context()], events)
        assert _latency(report, 'fill_to_confirmation') == {'samples': 1, 'p50': 4.0, 'p95': 4.0, 'p99': 4.0}
        assert _latency(report, 'exchange_fill_to_receipt')['p50'] == pytest.approx(50.0)

    def test_fill_timing_without_evidence_or_with_skew_is_not_invented(self):
        events = [
            # REST-reconciled fill: no local receipt, no exchange time.
            _event('fill_processed', 'f1', 2_001_000_000, fill_id='rest', quantity=5, price_cents=52),
            _event('fill_confirmed', 'c1', 2_004_000_000, fill_id='rest', received=None),
            # Exchange clock ahead of ours.
            _event('fill_processed', 'f2', 2_001_000_000, fill_id='ws', quantity=5, price_cents=52,
                   received={'wall_time': 1001.0, 'monotonic_ns': 2_000_000_000}, exchange_timestamp=1001.2),
            # Confirmation from a different process clock cannot be compared.
            _event('fill_confirmed', 'c2', 2_004_000_000, clock='clock-b', fill_id='ws',
                   received={'wall_time': 1001.0, 'monotonic_ns': 2_000_000_000}),
        ]
        report = build_latency_report([_context()], events)
        assert _latency(report, 'fill_to_confirmation')['samples'] == 0
        assert _latency(report, 'exchange_fill_to_receipt')['samples'] == 0
        assert report['clock_skew_samples']['exchange_fill_to_receipt'] == 1

    @pytest.mark.parametrize('start,end,expected', [
        (1000.0, {'wall_time': 1000.25}, 250.0),
        (1000.0, {'wall_time': 999.0}, -1000.0),
        (None, {'wall_time': 1.0}, None),
        (1000.0, None, None),
        (1000.0, {'wall_time': 'x'}, None),
        (float('inf'), {'wall_time': 1.0}, None),
        (-5, {'wall_time': 1.0}, None),
    ])
    def test_wall_elapsed(self, start, end, expected):
        assert wall_elapsed(start, end) == expected

    @pytest.mark.asyncio
    async def test_executor_records_fill_confirmation_after_the_ledger_commit(self):
        executor, _, metadata = await _executor()
        t = tracker()
        context = begin(t)
        t.bind_order(context, 'client-1', quantity=10, price=50)
        executor.latency_tracker = t
        metadata['execution_context'] = {'latency_signal': context}
        received = {'wall_time': time.time(), 'monotonic_ns': time.monotonic_ns()}
        update = {'msg': {**_fill(metadata), 'ts_ms': 1671899397000}, '_latency_received': received}
        await executor.handle_fill_update(update)
        await executor.handle_fill_update(update)  # duplicate delivery
        processed = [e for e in t.events if e['stage'] == 'fill_processed']
        confirmed = [e for e in t.events if e['stage'] == 'fill_confirmed']
        assert len(processed) == 1 and len(confirmed) == 1
        assert confirmed[0]['fill_id'] == processed[0]['fill_id']
        assert confirmed[0]['received'] == received
        assert confirmed[0]['observed']['monotonic_ns'] >= processed[0]['observed']['monotonic_ns']
        report = t.report()
        assert report['latency_ms']['fill_to_confirmation']['samples'] == 1
        assert report['latency_ms']['fill_to_confirmation']['p50'] >= 0


def _trade(price=52, side='yes', count='4.00', ticker='TEST', block=False):
    return {'type': 'trade', 'sid': 9, 'seq': 1, 'sending_ts_ms': 1000001,
            'msg': {'trade_id': 't-1', 'market_ticker': ticker,
                    'yes_price_dollars': f'{price / 100:.4f}',
                    'no_price_dollars': f'{(100 - price) / 100:.4f}',
                    'count_fp': count, 'taker_side': side, 'taker_outcome_side': side,
                    'taker_book_side': 'bid' if side == 'yes' else 'ask',
                    'is_block_trade': block, 'ts_ms': 1000000}}


def _competing(t):
    return [e for e in t.events if e['stage'] == 'competing_trade']


# --- report --------------------------------------------------------------

def _compete(ns):
    return _row('competing_trade', f'trade-{ns}', ns, boundary={'wall_time': 0, 'monotonic_ns': ns})


# --- subscription --------------------------------------------------------

def _socket(trade_stream):
    ws = make_kalshi_websocket()
    ws.websocket = AsyncMock()
    ws.channel_sids = {}
    ws.subscribed_tickers = set()
    ws.request_id = 1000
    ws.trade_stream = trade_stream
    return ws


def _sent(ws):
    return [json.loads(call.args[0]) for call in ws.websocket.send.await_args_list]


def _pulled(t):
    return [e for e in t.events if e['stage'] == 'depth_pulled']


# --- report --------------------------------------------------------------

CLOCK_depth_pulled = 'clock-a'


def _context_depth_pulled():
    return {'signal_id': 's1', 'context': {
        'signal_id': 's1', 'clock_session_id': CLOCK_depth_pulled, 'fair_probability': .65,
        'intended_quantity': 10,
        'received': {'wall_time': 1000.0, 'monotonic_ns': 1_000_000_000},
        'decision_completed': {'wall_time': 1000.01, 'monotonic_ns': 1_010_000_000},
    }}


def _row(stage, event_id, ns, **details):
    return {'event_id': event_id, 'signal_id': 's1', 'stage': stage, 'clock_session_id': CLOCK_depth_pulled,
            'observed': {'wall_time': 0, 'monotonic_ns': ns}, **details}


def _pull(ns):
    return _row('depth_pulled', f'pull-{ns}', ns, boundary={'wall_time': 0, 'monotonic_ns': ns})


def _attempt(ns):
    return _row('http_attempt_started', 'attempt', ns, client_order_id='order-1', attempt=1)


class TestCompetingTrade:
    """The competing_trade milestone: someone else buys our target ask before we do.

Measurement only: these observations never change trading decisions."""

    def test_first_taker_buy_at_or_below_our_limit_is_recorded_once(self):
        t = tracker()
        context = begin(t)                        # 10 YES at the 52c ask
        t.on_trade(_trade(price=52))
        t.on_trade(_trade(price=51))              # later trades are not new milestones
        events = _competing(t)
        assert len(events) == 1
        assert (events[0]['price_cents'], events[0]['quantity'], events[0]['trade_id']) == (52, 4.0, 't-1')
        assert events[0]['exchange_ts_ms'] == 1000000
        assert 'competing_trade' in t.snapshot(context['signal_id'])['milestones']

    @pytest.mark.parametrize('trade', [
        _trade(price=53),             # paid more than our limit: not our liquidity
        _trade(price=52, side='no'),  # a NO buyer sold YES into the bid
        _trade(ticker='OTHER'),       # another market
        _trade(block=True),           # off-book block trade
        {'type': 'trade', 'msg': {'market_ticker': 'TEST', 'taker_outcome_side': 'yes'}},  # malformed
    ])
    def test_unrelated_trades_are_ignored(self, trade):
        t = tracker()
        begin(t)
        t.on_trade(trade)
        assert _competing(t) == []

    def test_tracking_stops_once_our_order_is_sent(self):
        t = tracker()
        context = begin(t)
        t.bind_order(context, 'order', quantity=10, price=52)
        t.stage('order', 'http_attempt_started', attempt=1)
        t.on_trade(_trade())                      # could be our own fill
        assert _competing(t) == []

    def test_uncertain_timeline_records_nothing(self):
        t = tracker()
        begin(t)
        t.on_disconnect()
        t.on_trade(_trade())
        assert _competing(t) == []

    def test_report_includes_the_competing_trade_stage(self):
        assert 'alert_to_competing_trade' in LATENCIES and 'alert_to_competing_trade' in CLOCK_BASIS
        report = build_latency_report([_context_depth_pulled()], [_compete(1_025_000_000)])
        assert report['competing_trade_signals'] == 1
        assert report['latency_ms']['alert_to_competing_trade'] == {
            'samples': 1, 'p50': 25.0, 'p95': 25.0, 'p99': 25.0}

    @pytest.mark.parametrize('events,expected', [
        ([_compete(1_020_000_000), _attempt(1_040_000_000)], True),
        ([_attempt(1_040_000_000)], False),
        ([_row('order_queued', 'q', 1_015_000_000, client_order_id='order-1')], None),
    ])
    def test_each_order_records_whether_someone_traded_first(self, events, expected):
        report = build_latency_report([_context_depth_pulled()], events)
        assert report['orders'][0]['competing_trade_before_submit'] is expected

    @pytest.mark.asyncio
    async def test_trade_channel_follows_orderbook_markets_when_enabled(self):
        ws = _socket(True)
        await ws.subscribe_orderbook(['A'])
        for request, channel, sid in [(1001, 'orderbook_delta', 1), (1002, 'trade', 2)]:
            await ws._handle_message({'id': request, 'type': 'subscribed', 'msg': {'channel': channel, 'sid': sid}})
        await ws.subscribe_orderbook(['B'])
        for request, sid in [(1003, 1), (1004, 2)]:
            await ws._handle_message({'id': request, 'type': 'ok', 'sid': sid, 'msg': {'market_tickers': ['A', 'B']}})
        await ws.unsubscribe('A')

        messages = _sent(ws)
        assert messages[1]['params'] == {'channels': ['trade'], 'market_tickers': ['A']}
        assert messages[3]['cmd'] == 'update_subscription'
        assert messages[3]['params'] == {'sids': [2], 'market_tickers': ['B'], 'action': 'add_markets'}
        assert messages[5]['params'] == {'sids': [2], 'market_tickers': ['A'], 'action': 'delete_markets'}

    @pytest.mark.asyncio
    async def test_trade_channel_is_off_by_default(self):
        ws = _socket(False)
        await ws.subscribe_orderbook(['A'])
        assert [m['params'].get('channels') for m in _sent(ws)] == [['orderbook_delta']]


class TestDepthPulled:
    """The depth_pulled milestone: size withdrawn at the original ask while its price holds.

Measurement only: these observations never change trading decisions."""

    def test_ask_depth_reads_the_opposite_sides_bids(self):
        books = Mock()
        books.get_depth.return_value = 7
        assert ask_depth(books, 'T', 'yes', 52) == 7
        books.get_depth.assert_called_with('T', 'no', 48)
        assert ask_depth(books, 'T', 'no', 40) == 7
        books.get_depth.assert_called_with('T', 'yes', 60)
        assert ask_depth(books, 'T', 'yes', None) == 0

    def test_size_withdrawn_at_the_unchanged_ask_is_recorded_once(self):
        t = tracker()                      # YES 50/52, 100 contracts at the 52c ask
        context = begin(t)                 # order: 10 contracts at 52c
        assert _pulled(t) == []
        apply(t, delta(2, 52, '-95.00', side='no'))   # 5 left at 52c
        apply(t, delta(3, 52, '-2.00', side='no'))    # 3 left: not a new milestone
        events = _pulled(t)
        assert len(events) == 1
        assert (events[0]['ask'], events[0]['ask_depth'], events[0]['bid']) == (52, 5, 50)
        assert 'depth_pulled' in t.snapshot(context['signal_id'])['milestones']

    def test_depth_equal_to_the_order_size_is_not_pulled(self):
        t = tracker()
        begin(t)
        apply(t, delta(2, 52, '-90.00', side='no'))   # exactly 10 left for a 10-lot
        assert _pulled(t) == []

    def test_a_moved_ask_is_a_price_change_not_a_depth_pull(self):
        t = tracker()
        begin(t)
        apply(t, delta(2, 51, '100.00', side='no'))   # NO bid at 49c: YES ask improves to 51c
        apply(t, delta(3, 51, '-99.00', side='no'))   # thin at 51c, but the ask moved
        assert _pulled(t) == []

    def test_tracking_stops_once_our_order_is_sent(self):
        t = tracker()
        context = begin(t)
        t.bind_order(context, 'order', quantity=10, price=52)
        t.stage('order', 'http_attempt_started', attempt=1)
        apply(t, delta(2, 52, '-95.00', side='no'))   # could be our own fill
        assert _pulled(t) == []

    def test_unknown_receipt_depth_never_counts_as_pulled(self):
        t = tracker()
        receipt = {'bid': 50, 'ask': 52, 'ready': True, 'bid_depth': 100, 'ask_depth': None,
                   'observed': timestamp()}
        begin(t, receipt_book=receipt)
        assert _pulled(t) == []
        t2 = tracker()
        begin(t2, receipt_book={**receipt, 'ask_depth': 3})
        assert len(_pulled(t2)) == 1 and _pulled(t2)[0]['baseline'] is True

    def test_receipt_time_book_history_carries_ask_depth(self):
        t = tracker()
        apply(t, delta(2, 52, '-95.00', side='no'))
        received = timestamp()
        book = t.book_at('TEST', 'yes', received)
        assert book['ask'] == 52 and book['ask_depth'] == 5

    def test_report_includes_the_depth_pulled_stage(self):
        assert 'alert_to_depth_pulled' in LATENCIES and 'alert_to_depth_pulled' in CLOCK_BASIS
        report = build_latency_report([_context_depth_pulled()], [_pull(1_030_000_000), _pull(1_050_000_000)])
        assert report['depth_pulled_signals'] == 1
        assert report['latency_ms']['alert_to_depth_pulled'] == {
            'samples': 1, 'p50': 30.0, 'p95': 30.0, 'p99': 30.0}

    @pytest.mark.parametrize('events,expected', [
        ([_pull(1_020_000_000), _attempt(1_040_000_000)], True),    # gone before we sent
        ([_attempt(1_040_000_000)], False),                          # never pulled before sending
        ([_row('order_queued', 'q', 1_015_000_000, client_order_id='order-1')], None),  # never sent
        ([_pull(1_020_000_000), _attempt(1_040_000_000),
          _row('book_timeline_uncertain', 'u', 1_025_000_000)], None),  # incomplete evidence
    ])
    def test_each_order_records_whether_size_was_pulled_before_submission(self, events, expected):
        report = build_latency_report([_context_depth_pulled()], events)
        assert report['orders'][0]['depth_pulled_before_submit'] is expected


# Lag histogram

def clock(ms):
    return {'monotonic_ns': int(ms * 1e6), 'wall_time': 1000 + ms / 1000}


def signal(signal_id, ticker='KXMLBGAME-26OCT02NYYBOS-NYY', received=0, decided=5,
           clock_session_id='process', **extra):
    return {'signal_id': signal_id, 'context': {
        'signal_id': signal_id, 'ticker': ticker, 'run_id': 'run', 'mode': 'shadow',
        'clock_session_id': clock_session_id, 'received': clock(received),
        'decision_completed': clock(decided), 'source_updated_at': 999.9,
        'fair_probability': .6, 'approved_entry_price_cents': 50, **extra}}


def event(signal_id, stage, at=None, event_id=None, **details):
    row = {'event_id': event_id or f'{signal_id}:{stage}:{at}', 'signal_id': signal_id,
           'stage': stage, 'clock_session_id': 'process', **details}
    if at is not None:
        row['boundary'] = clock(at)
    return {'details': row}


def statuses(rows):
    return {row['signal_id']: row['status'] for row in rows}


def test_classifies_closed_censored_uncertain_and_tracking():
    signals = [signal('closed'), signal('early'), signal('open'), signal('bad'), signal('live')]
    events = [
        event('closed', 'gap_closed', 750), event('closed', 'gap_closed', 900),
        event('early', 'gap_closed', 3),
        event('open', 'tracking_ended', reason='ttl_expired'),
        event('bad', 'book_timeline_uncertain', reason='stream_disconnected'),
        event('bad', 'tracking_ended', reason='ttl_expired'),
    ]
    rows = lag.classify_signals(signals, events)
    assert statuses(rows) == {'closed': 'closed', 'early': 'closed_at_decision',
                              'open': 'censored', 'bad': 'uncertain', 'live': 'still_tracking'}
    closed = next(r for r in rows if r['signal_id'] == 'closed')
    assert closed['lag_ms'] == 750
    assert closed['series'] == 'KXMLBGAME'
    assert closed['source_lag_ms'] == pytest.approx(850)


def test_milestone_from_another_process_clock_is_not_compared():
    rows = lag.classify_signals([signal('s', clock_session_id='old')],
                                [event('s', 'gap_closed', 100)])
    assert rows[0]['status'] == 'still_tracking'
    assert rows[0]['lag_ms'] is None


def test_missing_receipt_clock_is_reported_not_guessed():
    sig = signal('s')
    sig['context']['received'] = {'monotonic_ns': None, 'wall_time': None}
    rows = lag.classify_signals([sig], [event('s', 'gap_closed', 100)])
    assert rows[0]['status'] == 'no_receipt_clock'


def test_duplicate_events_and_converged_milestone():
    events = [event('s', 'converged', 2_000, event_id='x'),
              event('s', 'converged', 50, event_id='x'),
              event('s', 'gap_closed', 10)]
    rows = lag.classify_signals([signal('s')], events, milestone='converged')
    assert rows[0]['lag_ms'] == 2_000
    with pytest.raises(ValueError):
        lag.classify_signals([], [], milestone='filled')


def test_percentiles_count_censored_signals_as_longer_than_ttl():
    assert lag.percentile([100, 200], 2, .5) == 200
    assert lag.percentile([100, 200], 2, .75) == math.inf
    assert lag.percentile([], 0, .5) is None


def test_report_bins_groups_and_renders():
    signals = [signal('a'), signal('b'), signal('c', ticker='KXNBAGAME-X-Y'), signal('d')]
    events = [event('a', 'gap_closed', 80), event('b', 'gap_closed', 4_000),
              event('c', 'gap_closed', 200_000),
              event('d', 'tracking_ended', reason='ttl_expired')]
    report = lag.build_lag_report(signals, events)
    overall = report['overall']
    assert overall['eligible'] == 4
    counts = {bucket['upper_ms']: bucket['count'] for bucket in overall['bins']}
    assert counts[100] == 1 and counts[5_000] == 1 and counts[None] == 1
    assert set(report['groups']) == {'KXMLBGAME', 'KXNBAGAME'}
    text = lag.render_text(overall, 'all')
    assert 'open > 120s' in text and 'p95 > 120s' in text
    assert 'no measurable' in lag.render_text(lag.summarize([]), 'empty')


def test_main_writes_json_and_csv(tmp_path, monkeypatch, capsys):
    data = ([signal('a'), signal('b')],
            [event('a', 'gap_closed', 300), event('b', 'tracking_ended', reason='ttl_expired')])

    async def fake_load(args):
        assert args.run_id == 'run'
        return data

    monkeypatch.setattr(lag, '_load', fake_load)
    out_json, out_csv = tmp_path / 'lag.json', tmp_path / 'lag.csv'
    lag.main(['--database-url', 'sqlite+aiosqlite:///unused.db', '--run-id', 'run',
              '--min-group-signals', '1', '--json', str(out_json), '--csv', str(out_csv)])
    printed = capsys.readouterr().out
    assert 'series=KXMLBGAME' in printed
    saved = json.loads(out_json.read_text(encoding='utf-8'))
    assert saved['overall']['percentiles_ms']['p95'] == 'censored'
    assert out_csv.read_text(encoding='utf-8').startswith('signal_id,')


@pytest.mark.parametrize('result,code,message', [
    (([], []), 1, 'No latency signals'),
    (RuntimeError('(sqlite3.OperationalError) no such table: latency_signals'), 2, 'migrate.py'),
])
def test_main_explains_empty_or_old_ledgers(monkeypatch, capsys, result, code, message):
    async def fake_load(args):
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr(lag, '_load', fake_load)
    with pytest.raises(SystemExit) as exited:
        lag.main(['--database-url', 'sqlite+aiosqlite:///unused.db'])
    assert exited.value.code == code
    assert message in capsys.readouterr().err


def test_main_reraises_unrelated_errors(monkeypatch):
    async def fake_load(args):
        raise RuntimeError('disk I/O error')

    monkeypatch.setattr(lag, '_load', fake_load)
    with pytest.raises(RuntimeError):
        lag.main(['--database-url', 'sqlite+aiosqlite:///unused.db'])
