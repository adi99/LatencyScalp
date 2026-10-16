"""Deterministic timing reports from durable or in-memory evidence.

Primary outcomes describe LOCAL observation ordering, never causal proof that
a venue reacted to Pinnacle. Exchange ordering is a separate, optional comparison.
Signals on Kalshi and Polymarket are reduced together and, under ``venues``,
separately.
"""

from collections import Counter, defaultdict
import math

from src.venues.tickers import is_polymarket_ticker


OUTCOMES = ('filled_before_gap', 'filled_after_gap', 'mixed_partial_fills',
            'unfilled', 'uncertain', 'pending', 'rejected', 'shadow')
# Local same-process durations use monotonic clocks and are precise.
# CROSS_CLOCK durations subtract another host's wall clock from ours: they
# include any clock offset, and negative results are counted as clock skew
# rather than reported as latency.
LATENCIES = ('callback_wait', 'receipt_to_decision', 'source_to_decision', 'flush_to_dispatch', 'dispatch_to_receipt',
             'dispatch_to_decision', 'decision_to_submit', 'queue_to_http',
             'attempt_to_response', 'alert_to_first_fill', 'alert_to_final_fill', 'alert_to_gap_closed',
             'alert_to_depth_pulled', 'alert_to_competing_trade', 'exchange_fill_to_receipt',
             'fill_to_confirmation', 'sports_delay', 'submission_to_first_fill',
             'submission_to_terminal_resolution')
CROSS_CLOCK = ('source_to_decision', 'dispatch_to_receipt', 'dispatch_to_decision', 'exchange_fill_to_receipt')
CLOCK_BASIS = {
    'submission_to_first_fill': 'local monotonic: first HTTP send -> first fill receipt',
    'submission_to_terminal_resolution': 'local monotonic: first HTTP send -> reconciled terminal outcome (includes canceled/unfilled)',
    'callback_wait': 'local monotonic: validated Pinnodds dispatch -> callback start',
    'receipt_to_decision': 'local monotonic: Pinnodds alert receipt -> trade decision',
    'source_to_decision': ('Pinnodds source wall clock (alerted, whole seconds) -> local wall clock '
                           'at decision; includes clock offset and up to 1 s of source rounding'),
    'flush_to_dispatch': ('Pinnodds server clock: drop flushed_ms -> dispatched_ms (both Pinnodds stamps, '
                          'no clock offset)'),
    'dispatch_to_receipt': ('Pinnodds dispatched_ms (millisecond server wall clock) -> local wall clock at '
                            'alert receipt; network delivery plus clock offset'),
    'dispatch_to_decision': ('Pinnodds dispatched_ms (millisecond server wall clock) -> local wall clock at '
                             'decision; includes clock offset, without the 1 s rounding of alerted'),
    'decision_to_submit': 'local monotonic: trade decision -> first order HTTP request sent',
    'exchange_fill_to_receipt': ('exchange fill wall clock (Kalshi fill time, Polymarket match time) -> '
                                 'local wall clock at fill message receipt; includes clock offset'),
    'fill_to_confirmation': ('local monotonic: fill message receipt -> fill committed to the ledger; '
                             'on Polymarket this includes waiting for on-chain confirmation'),
    'sports_delay': ('local monotonic: Polymarket order response marked delayed -> the user stream '
                     'reports it matched, rested or was killed; poll-observed ends are excluded'),
    'alert_to_depth_pulled': ('local monotonic: alert receipt -> original ask still quoted but offering '
                              'fewer contracts than the order; observed only until the order is sent'),
    'alert_to_competing_trade': ('local monotonic: alert receipt -> first public trade buying the same '
                                 'contract at or below the approved entry price; observed from the '
                                 'decision until the order is sent'),
}


def distribution(values):
    values = sorted(value for value in values if math.isfinite(value) and value >= 0)
    return {'samples': len(values), **{
        name: values[max(0, math.ceil(fraction * len(values)) - 1)] if values else None
        for name, fraction in (('p50', .5), ('p95', .95), ('p99', .99))}}


def elapsed(start, end):
    if not start or not end:
        return None
    a, b = start.get('monotonic_ns'), end.get('monotonic_ns')
    if not isinstance(a, int) or not isinstance(b, int) or b < a:
        return None
    return (b - a) / 1e6


def wall_elapsed(start_seconds, end):
    """Milliseconds between a wall-clock time in seconds and a local timestamp."""
    try:
        start, finish = float(start_seconds), float((end or {}).get('wall_time'))
    except (TypeError, ValueError):
        return None
    if not (math.isfinite(start) and math.isfinite(finish)) or start <= 0 or finish <= 0:
        return None
    return (finish - start) * 1000


def venue_of(context):
    return 'polymarket' if is_polymarket_ticker((context or {}).get('ticker')) else 'kalshi'


VENUE_FIELDS = ('signal_count', 'incomplete_signals', 'depth_pulled_signals', 'competing_trade_signals',
                'outcomes', 'submitted_orders', 'filled_orders', 'observed_order_fill_rate', 'latency_ms',
                'clock_skew_samples')


def build_latency_report(signals, events, *, by_venue=True):
    """Reduce idempotently; event IDs and fill IDs prevent retry/replay counts."""
    report = _reduce(signals, events)
    # Keep incident-supported entries separate: timing corroboration supplies
    # neither an independent outcome probability nor directional price evidence.
    cohorts = defaultdict(list)
    for row in signals:
        verification = row.get('context', row).get('betfair_odds_verification') or {}
        kind = verification.get('verification_kind')
        cohort = kind if verification.get('verified') and kind in {'price', 'incident'} else 'unverified_or_unavailable'
        cohorts[cohort].append(row)
    report['betfair_cohorts'] = {}
    for cohort, rows in sorted(cohorts.items()):
        ids = {row['signal_id'] for row in rows}
        subset = [event for event in events if event.get('details', event).get('signal_id') in ids]
        reduced = _reduce(rows, subset)
        report['betfair_cohorts'][cohort] = {key: reduced[key] for key in (
            *VENUE_FIELDS, 'fill_outcomes', 'observed_quantity_fill_rate', 'fair_minus_fill_cents')}
    if by_venue:
        groups = defaultdict(list)
        for row in signals:
            groups[venue_of(row.get('context', row))].append(row)
        venues = {}
        for venue, rows in sorted(groups.items()):
            ids = {row['signal_id'] for row in rows}
            subset = [event for event in events if event.get('details', event).get('signal_id') in ids]
            reduced = _reduce(rows, subset)
            venues[venue] = {key: reduced[key] for key in VENUE_FIELDS}
        report['venues'] = venues
    return report


def _reduce(signals, events):
    contexts = {row['signal_id']: row.get('context', row) for row in signals}
    grouped = defaultdict(list)
    seen = set()
    for event in events:
        event = event.get('details', event)
        event_id = event.get('event_id')
        if event_id is not None and event_id in seen:
            continue
        if event_id is not None:
            seen.add(event_id)
        grouped[event['signal_id']].append(event)
    samples = {name: [] for name in LATENCIES}
    clock_skew = {name: 0 for name in CROSS_CLOCK}
    outcomes, fill_outcomes = Counter(), Counter()
    records, advantages = [], []
    submitted, filled_orders, confirmed_orders = 0, 0, 0
    filled_quantity, requested_quantity = 0, 0
    incomplete_signals = 0
    depth_pulled_signals = 0
    competing_trade_signals = 0

    def add(name, start, end):
        value = elapsed(start, end)
        if value is not None:
            samples[name].append(value)

    def add_cross_clock(name, start_seconds, end):
        value = wall_elapsed(start_seconds, end)
        if value is None:
            return
        if value < 0:
            clock_skew[name] += 1
        else:
            samples[name].append(value)

    for signal_id, context in contexts.items():
        rows = grouped[signal_id]
        origin_clock = context.get('clock_session_id')
        same_clock = lambda row: bool(row) and origin_clock is not None and row.get('clock_session_id') == origin_clock
        incomplete = any(row.get('telemetry_incomplete') or row.get('stage') in {
            'book_timeline_uncertain', 'signal_recovered', 'publication_failed',
        } for row in rows)
        incomplete_signals += int(incomplete)
        gaps = [row for row in rows if row['stage'] == 'gap_closed']
        gaps.extend(row['book_evidence']['gap'] for row in rows
                    if (row.get('book_evidence') or {}).get('gap'))
        gap = min(gaps, key=lambda row: (row.get('boundary') or {}).get('monotonic_ns', 0)) if gaps else None
        orders = defaultdict(list)
        for row in rows:
            if row.get('client_order_id'):
                orders[row['client_order_id']].append(row)
        if origin_clock:
            add('receipt_to_decision', context.get('received'), context.get('decision_completed'))
            callback_wait = context.get('callback_wait_ms')
            if isinstance(callback_wait, (int, float)) and not isinstance(callback_wait, bool):
                if math.isfinite(callback_wait) and callback_wait >= 0:
                    samples['callback_wait'].append(callback_wait)
        source = context.get('alert_source_updated_at')
        add_cross_clock('source_to_decision',
                        source if source is not None else context.get('source_updated_at'),
                        context.get('decision_completed'))
        dispatched = context.get('alert_dispatched_at')
        add_cross_clock('dispatch_to_receipt', dispatched, context.get('received'))
        add_cross_clock('dispatch_to_decision', dispatched, context.get('decision_completed'))
        flushed = wall_elapsed(context.get('alert_flushed_at'), {'wall_time': dispatched})
        if flushed is not None and flushed >= 0:
            samples['flush_to_dispatch'].append(flushed)
        if gap and same_clock(gap):
            add('alert_to_gap_closed', context.get('received'), gap.get('boundary'))
        pulls = [row for row in rows if row['stage'] == 'depth_pulled']
        pulled = min(pulls, key=lambda row: (row.get('boundary') or {}).get('monotonic_ns', 0)) if pulls else None
        depth_pulled_signals += int(pulled is not None)
        if pulled and same_clock(pulled):
            add('alert_to_depth_pulled', context.get('received'), pulled.get('boundary'))
        competing = [row for row in rows if row['stage'] == 'competing_trade']
        competed = (min(competing, key=lambda row: (row.get('boundary') or {}).get('monotonic_ns', 0))
                    if competing else None)
        competing_trade_signals += int(competed is not None)
        if competed and same_clock(competed):
            add('alert_to_competing_trade', context.get('received'), competed.get('boundary'))
        for order_id, order_rows in orders.items():
            queue = next((r for r in order_rows if r['stage'] == 'order_queued'), None)
            intent = next((r for r in order_rows if r['stage'] == 'order_intent'), None)
            prepared = [r for r in order_rows if r['stage'] == 'http_attempt_prepared']
            attempts = [r for r in order_rows if r['stage'] == 'http_attempt_started']
            responses = [r for r in order_rows if r['stage'] == 'http_response_received']
            terminal = next((r for r in reversed(order_rows)
                             if r['stage'] == 'order_terminal' and r.get('terminal_reconciled')), None)
            rejected = any(r['stage'] == 'entry_rejected' for r in order_rows)
            shadow = any(r['stage'] == 'shadow_order' for r in order_rows)
            uncertain_submission = any(r['stage'] == 'submission_uncertain' for r in order_rows)
            fills = {}
            for row in order_rows:
                if row['stage'] == 'fill_processed':
                    fills.setdefault(row['fill_id'], row)
            actual_fills = list(fills.values())
            for fill in actual_fills:
                add_cross_clock('exchange_fill_to_receipt', fill.get('exchange_timestamp'), fill.get('received'))
            confirmations = {}
            for row in order_rows:
                if row['stage'] == 'fill_confirmed':
                    confirmations.setdefault(row.get('fill_id'), row)
            for row in confirmations.values():
                if same_clock(row):
                    add('fill_to_confirmation', row.get('received'), row['observed'])
            quantity = sum(row['quantity'] for row in actual_fills)
            admitted = queue or intent or {}
            requested = admitted.get('approved_quantity', context.get('intended_quantity', 0))
            is_submitted = bool(prepared or attempts or actual_fills or terminal)
            submitted += int(is_submitted and not shadow and not rejected)
            filled_orders += int(bool(actual_fills) and not shadow)
            requested_quantity += requested if is_submitted and not shadow and not rejected else 0
            filled_quantity += quantity if not shadow else 0
            finalized = (terminal.get('filled_quantity') == quantity if terminal else
                         requested > 0 and quantity == requested)
            confirmed_orders += int(finalized)
            first_attempt = next((r for r in attempts if same_clock(r)), None)
            # Was the size already gone before our order left? Tracking stops
            # at submission, so no pull before it means none was observed.
            depth_pulled_before_submit = competing_trade_before_submit = None
            if first_attempt and not incomplete:
                depth_pulled_before_submit = bool(
                    pulled and same_clock(pulled)
                    and elapsed(pulled.get('boundary'), first_attempt['observed']) is not None)
                competing_trade_before_submit = bool(
                    competed and same_clock(competed)
                    and elapsed(competed.get('boundary'), first_attempt['observed']) is not None)
            if first_attempt:
                add('decision_to_submit', context.get('decision_completed'), first_attempt['observed'])
                if queue and same_clock(queue):
                    add('queue_to_http', queue['observed'], first_attempt['observed'])
            delayed = next((r for r in order_rows if r['stage'] == 'order_delayed' and same_clock(r)), None)
            resolved = next((r for r in order_rows if r['stage'] == 'delay_resolved' and same_clock(r)
                             and r.get('observed_by') != 'poll'), None)
            if delayed and resolved:
                add('sports_delay', delayed['observed'], resolved['observed'])
            for attempt in attempts:
                response = next((r for r in responses if r.get('attempt') == attempt.get('attempt')
                                 and r.get('clock_session_id') == attempt.get('clock_session_id')), None)
                if response:
                    add('attempt_to_response', attempt['observed'], response['observed'])
            timed_fills = [r for r in actual_fills if same_clock(r) and r.get('received')
                           and elapsed(context.get('received'), r['received']) is not None]
            timed_fills.sort(key=lambda r: r['received']['monotonic_ns'])
            if timed_fills:
                add('alert_to_first_fill', context.get('received'), timed_fills[0]['received'])
                if first_attempt and not shadow:
                    add('submission_to_first_fill', first_attempt['observed'], timed_fills[0]['received'])
            if first_attempt and terminal and same_clock(terminal) and not shadow:
                add('submission_to_terminal_resolution', first_attempt['observed'], terminal['observed'])
            if finalized and len(timed_fills) == len(actual_fills) and timed_fills:
                add('alert_to_final_fill', context.get('received'), timed_fills[-1]['received'])

            classified = []
            for fill in actual_fills:
                label = 'uncertain'
                receive_ns = (fill.get('received') or {}).get('monotonic_ns')
                if (not incomplete and same_clock(fill) and receive_ns is not None
                        and context.get('book_timeline_start') == 'sse_receipt'
                        and elapsed(context.get('received'), fill.get('received')) is not None):
                    gap_ns = (gap.get('boundary') or {}).get('monotonic_ns') if gap else None
                    coverage = (fill.get('book_evidence') or {}).get('coverage_through')
                    if gap is None and elapsed(fill.get('received'), coverage) is not None:
                        label = 'filled_before_gap'
                    elif same_clock(gap) and gap_ns is not None and gap_ns != receive_ns:
                        label = 'filled_before_gap' if receive_ns < gap_ns else 'filled_after_gap'
                fill_outcomes[label] += 1
                exchange_label = 'uncertain'
                gap_exchange = gap.get('exchange_ts_ms') if gap else None
                fill_exchange = fill.get('exchange_ts_ms')
                try:
                    a, b = float(fill_exchange), float(gap_exchange)
                    if not incomplete and math.isfinite(a) and math.isfinite(b) and a != b:
                        exchange_label = 'before_gap' if a < b else 'after_gap'
                except (ValueError, TypeError):
                    pass
                advantage = context['fair_probability'] * 100 - fill['price_cents']
                advantages.append(advantage)
                classified.append({'fill_id': fill['fill_id'], 'quantity': fill['quantity'],
                                   'local_outcome': label, 'exchange_ordering': exchange_label,
                                   'fair_minus_fill_cents': advantage})
            if shadow:
                outcome = 'shadow'
            elif actual_fills:
                labels = {row['local_outcome'] for row in classified}
                if 'uncertain' in labels or not finalized:
                    outcome = 'uncertain'
                elif len(labels) > 1:
                    outcome = 'mixed_partial_fills'
                else:
                    outcome = next(iter(labels))
            elif finalized:
                outcome = 'unfilled'
            elif rejected and not attempts:
                outcome = 'rejected'
            elif prepared or attempts or uncertain_submission:
                outcome = 'uncertain'
            else:
                outcome = 'pending'
            outcomes[outcome] += 1
            records.append({'signal_id': signal_id, 'client_order_id': order_id,
                            'outcome': outcome, 'finalized': finalized,
                            'requested_quantity': requested, 'filled_quantity': quantity,
                            'depth_pulled_before_submit': depth_pulled_before_submit,
                            'competing_trade_before_submit': competing_trade_before_submit,
                            'fills': classified})
    return {
        'basis': 'local_observation_ordering', 'signal_count': len(contexts),
        'incomplete_signals': incomplete_signals,
        'depth_pulled_signals': depth_pulled_signals,
        'competing_trade_signals': competing_trade_signals,
        'outcomes': {name: outcomes[name] for name in OUTCOMES},
        'fill_outcomes': dict(fill_outcomes), 'orders': records,
        'submitted_orders': submitted, 'filled_orders': filled_orders,
        'confirmed_orders': confirmed_orders,
        'observed_order_fill_rate': filled_orders / submitted if submitted else None,
        'observed_quantity_fill_rate': filled_quantity / requested_quantity if requested_quantity else None,
        'fair_minus_fill_cents': {'samples': len(advantages),
                                 'mean': sum(advantages) / len(advantages) if advantages else None},
        'latency_ms': {name: distribution(values) for name, values in samples.items()},
        'clock_skew_samples': clock_skew,
        'clock_basis': CLOCK_BASIS,
    }
