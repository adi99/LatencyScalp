"""One health row per pipeline stage, in data-flow order, for the dashboard.

Grafana's RED method for each stage: rate (throughput per minute), errors and
duration. Stages: the Pinnodds odds stream, matching and pricing, Kalshi order
books, and orders. Rates come from cumulative counters sampled on each status
read, so the first minute after startup shows "measuring".
"""
import time
from collections import deque
from typing import Any, Deque, Dict, Optional, Tuple

WINDOW_SECONDS = 60.0
MIN_SPAN_SECONDS = 10.0

STREAM_COUNTS = (
    ('raw_odds', 'Raw odds items'),
    ('keepalives', 'Keep-alive comments'),
    ('controls', 'Control frames'),
    ('normalized', 'Normalized alerts'),
    ('malformed', 'Malformed payloads'),
    ('filtered_sports', 'Unmonitored sports'),
    ('unsupported_markets', 'Unsupported markets'),
    ('unsupported_periods', 'Unsupported periods'),
    ('incomplete', 'Incomplete odds'),
    ('coalesced', 'Superseded callbacks'),
)


class RateWindow:
    """Per-minute rates of cumulative counters over roughly the last minute."""

    def __init__(self, clock=time.monotonic):
        self._clock = clock
        self._samples: Dict[str, Deque[Tuple[float, float]]] = {}

    def sample(self, name: str, value: Any) -> Optional[float]:
        """Record ``value`` now; return its rate per minute, or None until 10 s of history exist.

        A counter that went down (a restarted component) restarts its window.
        """
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        now = self._clock()
        samples = self._samples.setdefault(name, deque())
        if samples and value < samples[-1][1]:
            samples.clear()
        samples.append((now, float(value)))
        while len(samples) > 2 and now - samples[1][0] >= WINDOW_SECONDS:
            samples.popleft()
        start_time, start_value = samples[0]
        span = now - start_time
        if span < MIN_SPAN_SECONDS:
            return None
        return round((value - start_value) * 60.0 / span, 2)

    def delta(self, name: str, value: Any) -> Optional[float]:
        """How much a cumulative counter rose over the window (errors in the last minute)."""
        rate = self.sample(name, value)
        if rate is None:
            return None
        samples = self._samples[name]
        return samples[-1][1] - samples[0][1]


def _stage(key, label, status, rate, rate_unit, errors, errors_label, latency_ms, latency_label, note=None):
    return {'key': key, 'label': label, 'status': status,
            'rate': {'value': rate, 'unit': rate_unit},
            'errors': {'value': errors, 'label': errors_label},
            'latency': {'value_ms': None if latency_ms is None else round(float(latency_ms), 1), 'label': latency_label},
            'note': note}


def build(window: RateWindow, *, pinnodds: Dict[str, Any], matching: Dict[str, Any],
          books: Dict[str, Any], orders: Dict[str, Any], latency_limit_ms: float):
    """The four stage rows. Each input holds the stage's current counters and state."""
    rows = []

    alerts_rate = window.sample('pinnodds_alerts', pinnodds.get('strategy_alerts'))
    dropped = window.delta('pinnodds_dropped', pinnodds.get('dropped_events'))
    age = pinnodds.get('strategy_age_seconds')
    counts = {key: window.delta(f'pinnodds_{key}', pinnodds.get(key)) for key, _ in STREAM_COUNTS}
    if not pinnodds.get('connected'):
        status, note = 'down', 'Not connected to the Pinnodds stream'
    elif pinnodds.get('silent') or pinnodds.get('degraded'):
        status, note = 'warn', 'Pinnodds is quiet or reports degraded data'
    elif dropped:
        status, note = 'warn', 'Alerts were dropped under load'
    else:
        status, note = 'ok', None
        if alerts_rate == 0:
            if counts['raw_odds']:
                note = 'Raw odds arrived. No alerts reached the strategy in this window.'
            elif counts['raw_odds'] == 0 and (counts['keepalives'] or counts['controls']):
                note = 'Stream traffic received. No raw odds items in this window.'
    stream = _stage('pinnodds', 'Pinnodds odds stream', status, alerts_rate, 'strategy alerts/min', dropped,
                    'dropped under load (1 min)', None if age is None else age * 1000, 'since last strategy alert', note)
    stream['activity'] = {
        'counts': [{'label': label, 'value': counts[key]} for key, label in STREAM_COUNTS],
        'stream_age_ms': None if pinnodds.get('stream_age_seconds') is None else pinnodds['stream_age_seconds'] * 1000,
        'odds_age_ms': None if pinnodds.get('odds_age_seconds') is None else pinnodds['odds_age_seconds'] * 1000,
    }
    rows.append(stream)

    lookups_rate = window.sample('matching_lookups', matching.get('lookups'))
    failures = window.delta('matching_failures', matching.get('api_failures'))
    pending = matching.get('pending')
    if matching.get('consecutive_failures'):
        status, note = 'warn', 'SportsMeld requests are failing; new games stay unmatched'
    elif failures:
        status, note = 'warn', 'Some SportsMeld requests failed in the last minute'
    else:
        status, note = 'ok', f'{pending} games waiting for a match' if pending else None
    decision_p95 = matching.get('decision_p95_ms')
    if decision_p95 is not None and decision_p95 >= latency_limit_ms and status == 'ok':
        status, note = 'warn', 'Alerts take too long to price'
    rows.append(_stage('matching', 'Matching and pricing', status, lookups_rate, 'lookups/min', failures,
                       'SportsMeld failures (1 min)', decision_p95, 'alert → decision p95', note))

    updates_rate = window.sample('kalshi_updates', books.get('updates'))
    gaps = window.delta('kalshi_gaps', books.get('sequence_gaps'))
    dispatch_p95 = books.get('dispatch_p95_ms')
    if not books.get('connected'):
        status, note = 'down', 'Not connected to Kalshi'
    elif not books.get('synchronized'):
        status, note = 'warn', 'Order books are resynchronizing'
    elif books.get('fresh') is False:
        status, note = 'warn', 'No fresh Kalshi order books'
    elif gaps or (dispatch_p95 is not None and dispatch_p95 >= latency_limit_ms):
        status, note = 'warn', 'Book updates were missed or are queuing'
    else:
        status, note = 'ok', None
    rows.append(_stage('kalshi', 'Kalshi order books', status, updates_rate, 'updates/min', gaps, 'sequence gaps (1 min)',
                       dispatch_p95, 'message wait p95', note))

    sent = orders.get('sent_last_minute')
    rejected = orders.get('rejected_last_minute')
    ack_p95 = orders.get('ack_p95_ms')
    if orders.get('auth_errors'):
        status, note = 'down', 'Kalshi is rejecting the API key'
    elif rejected:
        status, note = 'warn', 'Kalshi rejected orders in the last minute'
    elif ack_p95 is not None and ack_p95 >= latency_limit_ms:
        status, note = 'warn', 'Kalshi is acknowledging orders slowly'
    elif not orders.get('entries_allowed'):
        status, note = 'idle', 'Entries are paused or blocked'
    else:
        status, note = 'ok', None
    rows.append(_stage('orders', 'Orders', status, sent, 'sent (1 min)', rejected, 'rejected (1 min)',
                       ack_p95, 'acknowledgement p95', note))
    return rows
