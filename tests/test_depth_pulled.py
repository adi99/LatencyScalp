"""The depth_pulled milestone: size withdrawn at the original ask while its price holds.

Measurement only: these observations never change trading decisions.
"""

from unittest.mock import Mock

import pytest

from src.strategy.latency_report import CLOCK_BASIS, LATENCIES, build_latency_report
from src.strategy.latency_tracker import ask_depth, timestamp
from tests.test_latency_tracker import apply, begin, delta, tracker


def _pulled(t):
    return [e for e in t.events if e['stage'] == 'depth_pulled']


def test_ask_depth_reads_the_opposite_sides_bids():
    books = Mock()
    books.get_depth.return_value = 7
    assert ask_depth(books, 'T', 'yes', 52) == 7
    books.get_depth.assert_called_with('T', 'no', 48)
    assert ask_depth(books, 'T', 'no', 40) == 7
    books.get_depth.assert_called_with('T', 'yes', 60)
    assert ask_depth(books, 'T', 'yes', None) == 0


def test_size_withdrawn_at_the_unchanged_ask_is_recorded_once():
    t = tracker()                      # YES 50/52, 100 contracts at the 52c ask
    context = begin(t)                 # order: 10 contracts at 52c
    assert _pulled(t) == []
    apply(t, delta(2, 52, '-95.00', side='no'))   # 5 left at 52c
    apply(t, delta(3, 52, '-2.00', side='no'))    # 3 left: not a new milestone
    events = _pulled(t)
    assert len(events) == 1
    assert (events[0]['ask'], events[0]['ask_depth'], events[0]['bid']) == (52, 5, 50)
    assert 'depth_pulled' in t.snapshot(context['signal_id'])['milestones']


def test_depth_equal_to_the_order_size_is_not_pulled():
    t = tracker()
    begin(t)
    apply(t, delta(2, 52, '-90.00', side='no'))   # exactly 10 left for a 10-lot
    assert _pulled(t) == []


def test_a_moved_ask_is_a_price_change_not_a_depth_pull():
    t = tracker()
    begin(t)
    apply(t, delta(2, 51, '100.00', side='no'))   # NO bid at 49c: YES ask improves to 51c
    apply(t, delta(3, 51, '-99.00', side='no'))   # thin at 51c, but the ask moved
    assert _pulled(t) == []


def test_tracking_stops_once_our_order_is_sent():
    t = tracker()
    context = begin(t)
    t.bind_order(context, 'order', quantity=10, price=52)
    t.stage('order', 'http_attempt_started', attempt=1)
    apply(t, delta(2, 52, '-95.00', side='no'))   # could be our own fill
    assert _pulled(t) == []


def test_unknown_receipt_depth_never_counts_as_pulled():
    t = tracker()
    receipt = {'bid': 50, 'ask': 52, 'ready': True, 'bid_depth': 100, 'ask_depth': None,
               'observed': timestamp()}
    begin(t, receipt_book=receipt)
    assert _pulled(t) == []
    t2 = tracker()
    begin(t2, receipt_book={**receipt, 'ask_depth': 3})
    assert len(_pulled(t2)) == 1 and _pulled(t2)[0]['baseline'] is True


def test_receipt_time_book_history_carries_ask_depth():
    t = tracker()
    apply(t, delta(2, 52, '-95.00', side='no'))
    received = timestamp()
    book = t.book_at('TEST', 'yes', received)
    assert book['ask'] == 52 and book['ask_depth'] == 5


# --- report --------------------------------------------------------------

CLOCK = 'clock-a'


def _context():
    return {'signal_id': 's1', 'context': {
        'signal_id': 's1', 'clock_session_id': CLOCK, 'fair_probability': .65,
        'intended_quantity': 10,
        'received': {'wall_time': 1000.0, 'monotonic_ns': 1_000_000_000},
        'decision_completed': {'wall_time': 1000.01, 'monotonic_ns': 1_010_000_000},
    }}


def _row(stage, event_id, ns, **details):
    return {'event_id': event_id, 'signal_id': 's1', 'stage': stage, 'clock_session_id': CLOCK,
            'observed': {'wall_time': 0, 'monotonic_ns': ns}, **details}


def _pull(ns):
    return _row('depth_pulled', f'pull-{ns}', ns, boundary={'wall_time': 0, 'monotonic_ns': ns})


def _attempt(ns):
    return _row('http_attempt_started', 'attempt', ns, client_order_id='order-1', attempt=1)


def test_report_includes_the_depth_pulled_stage():
    assert 'alert_to_depth_pulled' in LATENCIES and 'alert_to_depth_pulled' in CLOCK_BASIS
    report = build_latency_report([_context()], [_pull(1_030_000_000), _pull(1_050_000_000)])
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
def test_each_order_records_whether_size_was_pulled_before_submission(events, expected):
    report = build_latency_report([_context()], events)
    assert report['orders'][0]['depth_pulled_before_submit'] is expected
