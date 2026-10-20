"""Analytics competition section: built from recorded competing_trade evidence."""
from datetime import datetime, timezone
import json
import sqlite3

import pytest
from aiohttp.test_utils import TestClient, TestServer

from src.dashboard import analytics
from src.dashboard.operations import Journal
from src.dashboard.preferences import Preferences
from src.dashboard.server import create_app
from src.strategy.latency_report import build_latency_report
from tests.test_dashboard import reader  # noqa: F401  (fixture)

CLOCK = 'clock-a'


def _context(signal_id, sport, ticker='KXNBA-BOS-NYK'):
    return {'signal_id': signal_id, 'context': {
        'signal_id': signal_id, 'clock_session_id': CLOCK, 'fair_probability': .65,
        'intended_quantity': 10, 'approved_entry_price_cents': 54, 'ticker': ticker,
        'sport': sport, 'mode': 'replay',
        'received': {'wall_time': 1000.0, 'monotonic_ns': 1_000_000_000},
        'decision_completed': {'wall_time': 1000.01, 'monotonic_ns': 1_010_000_000},
    }}


def _event(signal_id, stage, ns, clock=CLOCK, **details):
    return {'event_id': f'{signal_id}-{stage}-{ns}', 'signal_id': signal_id, 'stage': stage,
            'clock_session_id': clock, 'observed': {'wall_time': 1000 + ns / 1e9, 'monotonic_ns': ns},
            **details}


def _trade(signal_id, ns, price=53, **details):
    return _event(signal_id, 'competing_trade', ns, price_cents=price, quantity=6.0,
                  boundary={'wall_time': 1000 + ns / 1e9, 'monotonic_ns': ns}, **details)


def _sent(signal_id, ns, order='order', filled=False):
    rows = [_event(signal_id, 'http_attempt_started', ns, client_order_id=f'{order}-{signal_id}', attempt=1)]
    if filled:
        rows.append(_event(signal_id, 'fill_processed', ns + 1, client_order_id=f'{order}-{signal_id}',
                           fill_id=f'fill-{signal_id}', quantity=10, price_cents=54,
                           received={'wall_time': 0, 'monotonic_ns': ns + 1}))
    return rows


def _build(signals, events):
    return analytics.competition(signals, events, build_latency_report(signals, events))


def test_rates_fill_comparison_sports_and_recent_trades():
    signals = [_context('a', 'Basketball'), _context('b', 'Basketball'),
               _context('c', 'Tennis', 'KXTENNIS-X'), _context('d', 'Tennis', 'KXTENNIS-Y')]
    events = [
        _trade('a', 1_200_000_000), _trade('a', 1_300_000_000, price=52),  # only the first counts
        *_sent('a', 1_400_000_000),                                        # beaten, unfilled
        *_sent('b', 1_100_000_000, filled=True),                           # clear, filled
        _trade('c', 1_500_000_000),                                        # never sent (shadow)
        *_sent('d', 1_100_000_000),                                        # clear, unfilled
    ]

    result = _build(signals, events)

    assert result['signal_count'] == 4 and result['competing_trade_signals'] == 2
    assert result['competing_trade_rate'] == .5
    assert result['alert_to_competing_trade_ms']['samples'] == 2
    assert result['beaten'] == {'orders': 1, 'filled': 0, 'fill_rate': 0.0}
    assert result['clear'] == {'orders': 2, 'filled': 1, 'fill_rate': .5}
    sports = {row['sport']: row for row in result['by_sport']}
    assert (sports['Basketball']['competed'], sports['Basketball']['rate']) == (1, .5)
    assert sports['Basketball']['after_alert_ms']['p50'] == 200.0
    assert sports['Tennis']['after_alert_ms']['p50'] == 500.0
    recent = {row['signal_id']: row for row in result['recent']}
    assert set(recent) == {'a', 'c'}
    assert recent['a']['price_cents'] == 53 and recent['a']['limit_cents'] == 54
    assert recent['a']['before_our_order'] is True and recent['a']['after_alert_ms'] == 200.0
    assert recent['c']['before_our_order'] is None
    assert [row['signal_id'] for row in result['recent']] == ['c', 'a']  # newest first


def test_cross_session_timing_and_no_signals_are_not_invented():
    signals = [_context('a', None)]
    result = _build(signals, [_trade('a', 1_200_000_000, clock='other-process')])
    assert result['recent'][0]['after_alert_ms'] is None
    assert result['by_sport'][0]['sport'] == 'Unknown'
    assert result['by_sport'][0]['after_alert_ms']['samples'] == 0
    assert result['beaten']['fill_rate'] is None

    empty = _build([], [])
    assert empty['competing_trade_rate'] is None and empty['recent'] == []


def test_recent_list_is_bounded():
    signals = [_context(str(i), 'Soccer') for i in range(30)]
    events = [_trade(str(i), 1_100_000_000 + i) for i in range(30)]
    assert len(_build(signals, events)['recent']) == 20


@pytest.mark.asyncio
async def test_report_includes_competition_from_the_ledger(reader):  # noqa: F811
    now = datetime.now(timezone.utc).isoformat()
    signal = _context('s1', 'Basketball')
    with sqlite3.connect(reader.path) as db:
        db.execute('INSERT INTO latency_signals VALUES(?,?,?,?)',
                   ('s1', 'run', json.dumps(signal['context']), now))
        for event in (_trade('s1', 1_250_000_000), *_sent('s1', 1_400_000_000)):
            db.execute('INSERT INTO latency_observations(event_id,signal_id,details) VALUES(?,?,?)',
                       (event['event_id'], 's1', json.dumps(event)))

    report = analytics.report(reader, analytics.filters({'mode': 'replay'}))

    assert report['competition']['competing_trade_signals'] == 1
    assert report['competition']['beaten']['orders'] == 1
    assert report['competition']['recent'][0]['ticker'] == 'KXNBA-BOS-NYK'
    assert analytics.report(reader, analytics.filters({'sport': 'tennis'}))['competition'] is None
