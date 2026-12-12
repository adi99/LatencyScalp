"""Pipeline health row: rate windows and per-stage status."""
import pytest

from src.strategy import health_row
from src.strategy.health_row import RateWindow


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


def test_rates_need_ten_seconds_and_cover_the_last_minute():
    clock = Clock()
    window = RateWindow(clock)
    assert window.sample('x', 0) is None
    clock.now = 5
    assert window.sample('x', 10) is None
    clock.now = 30
    assert window.sample('x', 60) == 120.0  # 60 in 30 s
    for t in range(40, 200, 10):
        clock.now = t
        rate = window.sample('x', 60 + (t - 30) * 2)  # 2 per second from now on
    assert rate == pytest.approx(120.0)
    clock.now = 210
    assert window.delta('x', 400) is not None
    clock.now = 220
    assert window.sample('x', 5) is None  # a restarted counter restarts its window
    assert window.sample('x', True) is None and window.sample('y', None) is None


def _inputs(**over):
    inputs = dict(
        pinnodds={'strategy_alerts': 0, 'dropped_events': 0, 'connected': True, 'strategy_age_seconds': 2.0,
                  'silent': False, 'degraded': False},
        matching={'lookups': 0, 'api_failures': 0, 'consecutive_failures': 0, 'pending': 0, 'decision_p95_ms': 4.0},
        books={'updates': 0, 'sequence_gaps': 0, 'connected': True, 'synchronized': True, 'dispatch_p95_ms': 1.5},
        orders={'sent_last_minute': 2, 'rejected_last_minute': 0, 'ack_p95_ms': 60.0, 'auth_errors': False, 'entries_allowed': True},
    )
    for key, value in over.items():
        inputs[key] = {**inputs[key], **value}
    return inputs


def _rows(window=None, **over):
    return {row['key']: row for row in health_row.build(window or RateWindow(), latency_limit_ms=500, **_inputs(**over))}


def test_all_stages_are_reported_in_data_flow_order():
    rows = health_row.build(RateWindow(), latency_limit_ms=500, **_inputs())
    assert [r['key'] for r in rows] == ['pinnodds', 'matching', 'kalshi', 'orders']
    assert all(r['status'] == 'ok' for r in rows)
    assert rows[0]['latency'] == {'value_ms': 2000.0, 'label': 'since last strategy alert'}
    assert rows[3]['rate'] == {'value': 2, 'unit': 'sent (1 min)'} and rows[0]['rate']['value'] is None  # still measuring


@pytest.mark.parametrize('over,key,status', [
    ({'pinnodds': {'connected': False}}, 'pinnodds', 'down'),
    ({'pinnodds': {'silent': True}}, 'pinnodds', 'warn'),
    ({'matching': {'consecutive_failures': 2}}, 'matching', 'warn'),
    ({'matching': {'decision_p95_ms': 900}}, 'matching', 'warn'),
    ({'books': {'connected': False}}, 'kalshi', 'down'),
    ({'books': {'synchronized': False}}, 'kalshi', 'warn'),
    ({'books': {'dispatch_p95_ms': 700}}, 'kalshi', 'warn'),
    ({'orders': {'auth_errors': True}}, 'orders', 'down'),
    ({'orders': {'rejected_last_minute': 3}}, 'orders', 'warn'),
    ({'orders': {'ack_p95_ms': 800}}, 'orders', 'warn'),
    ({'orders': {'entries_allowed': False}}, 'orders', 'idle'),
])
def test_each_stage_reports_its_own_problems(over, key, status):
    row = _rows(**over)[key]
    assert row['status'] == status and row['note']


def test_errors_in_the_last_minute_degrade_a_stage():
    clock = Clock()
    window = RateWindow(clock)
    _rows(window)
    clock.now = 20
    rows = _rows(window, books={'sequence_gaps': 2}, pinnodds={'dropped_events': 1})
    assert rows['kalshi']['errors']['value'] == 2 and rows['kalshi']['status'] == 'warn'
    assert rows['pinnodds']['errors']['value'] == 1 and rows['pinnodds']['status'] == 'warn'


def test_keepalives_raw_odds_and_strategy_receipt_are_independent():
    clock = Clock()
    window = RateWindow(clock)
    base = {'keepalives': 0, 'controls': 0, 'raw_odds': 0, 'unsupported_markets': 0, 'strategy_age_seconds': None}
    _rows(window, pinnodds=base)

    clock.now = 60
    keepalives = {**base, 'keepalives': 6, 'stream_age_seconds': 1}
    quiet = _rows(window, pinnodds=keepalives)['pinnodds']
    assert quiet['rate']['value'] == 0
    assert quiet['latency']['value_ms'] is None
    assert quiet['activity']['stream_age_ms'] == 1000
    assert quiet['activity']['odds_age_ms'] is None
    assert 'No raw odds' in quiet['note']

    clock.now = 120
    raw = {**keepalives, 'raw_odds': 4, 'unsupported_markets': 4, 'odds_age_seconds': 2}
    filtered = _rows(window, pinnodds=raw)['pinnodds']
    assert filtered['rate']['value'] == 0
    assert filtered['latency']['value_ms'] is None
    assert filtered['activity']['odds_age_ms'] == 2000
    assert {'label': 'Unsupported markets', 'value': 4} in filtered['activity']['counts']
    assert 'No alerts reached the strategy' in filtered['note']

    clock.now = 180
    received = _rows(window, pinnodds={**raw, 'strategy_alerts': 1, 'strategy_age_seconds': 3})['pinnodds']
    assert received['rate']['value'] == 1
    assert received['latency']['value_ms'] == 3000
