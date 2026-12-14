"""Bounded, read-only opportunity evidence. Never join trades by time proximity."""
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal
import math

from .analytics import captured_clause, clause
from .queries import CAPTURED_DATA, obj, iso, recorded_mode, money
from src.strategy.latency_report import build_latency_report, wall_elapsed

LIMIT = 5000


def tables(db):
    return {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def listing(reader, filters, offset=0):
    if not 0 <= offset <= 100000:
        raise ValueError('Invalid offset')
    with closing(reader.connect()) as db:
        available = tables(db)
        queries, args = [], []
        if 'latency_signals' in available:
            where, params = clause(filters, 'created_at', "json_extract(context,'$.mode')",
                                   "json_extract(context,'$.sport')")
            queries.append(f"SELECT 'signal:' || signal_id AS id, created_at AS time, context AS data, 'signal' AS kind FROM latency_signals WHERE {where}")
            args.extend(params)
        if 'captured_events' in available:
            where, params = captured_clause(filters)
            queries.append(f"SELECT 'evaluation:' || sequence AS id, wall_time AS time, {CAPTURED_DATA} AS data, 'evaluation' AS kind FROM captured_events WHERE event_type='strategy_evaluation' AND {where}")
            args.extend(params)
        if not queries:
            return {'items': [], 'has_more': False, 'offset': offset, 'note': 'No signal or evaluation tables available.'}
        rows = db.execute('SELECT * FROM (' + ' UNION ALL '.join(queries) + ') ORDER BY time DESC, id DESC LIMIT 26 OFFSET ?', [*args, offset]).fetchall()
        items = []
        for row in rows[:25]:
            data = obj(row['data'])
            ticker = data.get('ticker')
            items.append({'id': row['id'], 'kind': row['kind'], 'time': iso(row['time']),
                          'ticker': ticker, 'market': ticker or 'Market unavailable',
                          'mode': recorded_mode(data.get('mode') or data.get('operating_mode')),
                          'decision': data.get('decision') or 'Tracked signal', 'reason': data.get('reason')})
        return {'items': items, 'has_more': len(rows) > 25, 'offset': offset,
                'note': 'Signals and captured evaluations are separate records, not unique trade counts. Early rejections require event capture; unlinked records are not merged.'}


def bounded(rows):
    rows = list(rows)
    if len(rows) > LIMIT:
        raise ValueError('Evidence exceeds 5,000 records. Use the offline ledger tools; no partial result was returned.')
    return rows


def epoch(value):
    """Seconds since the epoch from a float wall time or an ISO timestamp; None when unusable."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value) if math.isfinite(value) and value > 0 else None
    try:
        parsed = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    except ValueError:
        return None
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).timestamp()


# Book milestones the latency tracker records, as timeline markers.
MILESTONES = {'gap_closed': 'Edge gone on Kalshi', 'converged': 'Kalshi converged',
              'depth_pulled': 'Ask depth pulled', 'competing_trade': 'Someone else traded'}


def build_timeline(context, events, stage_times, source, fills):
    """One time axis for a signal: Pinnacle's move, the bot's stages, Kalshi's quotes and milestones.

    Pinnacle's source time is on Pinnacle's clock; everything else is this
    machine's wall clock, so the first gap includes clock offset.
    """
    stages = []
    pinnacle = epoch(source)
    if pinnacle is not None:
        stages.append({'label': 'Pinnacle moved', 'time': pinnacle, 'cross_clock': True})
    stages += [{'label': label, 'time': epoch(at)} for label, at in stage_times
               if label != 'Market matched' and epoch(at) is not None]
    for fill in fills:
        if fill['action'] == 'buy' and epoch(fill['time']) is not None:
            stages.append({'label': f"Bought {fill['quantity']} at {fill['price']}¢", 'time': epoch(fill['time'])})
    quotes = []
    # The book when the alert arrived and when the decision was made, if recorded.
    receipt, decision = context.get('receipt_book') or {}, context.get('decision_book') or {}
    for book, observed in ((receipt, receipt.get('observed')), (decision, context.get('decision_completed'))):
        when = epoch((observed or {}).get('wall_time'))
        bid, ask = book.get('bid'), book.get('ask')
        if when is not None and isinstance(bid, (int, float)) and isinstance(ask, (int, float)):
            quotes.append({'time': when, 'bid': bid, 'ask': ask})
    markers = []
    for event in events:
        when = epoch(((event.get('boundary') or event.get('observed')) or {}).get('wall_time'))
        if when is None:
            continue
        if event.get('stage') == 'book_quote' and isinstance(event.get('bid'), (int, float)):
            quotes.append({'time': when, 'bid': event['bid'], 'ask': event.get('ask')})
        elif event.get('stage') in MILESTONES:
            markers.append({'label': MILESTONES[event['stage']], 'time': when,
                            'price': event.get('price_cents', event.get('ask'))})
    quotes = sorted({(q['time'], q['bid'], q['ask']): q for q in quotes}.values(), key=lambda q: q['time'])
    times = [row['time'] for row in stages + quotes + markers]
    fair = context.get('fair_probability', context.get('fair_prob'))
    return {'stages': sorted(stages, key=lambda s: s['time']), 'quotes': quotes[:200],
            'markers': sorted(markers, key=lambda m: m['time']),
            'fair_cents': round(float(fair) * 100, 2) if isinstance(fair, (int, float)) and not isinstance(fair, bool) else None,
            'entry_price_cents': context.get('approved_entry_price_cents'),
            'start': min(times) if times else None, 'end': max(times) if times else None}


def detail(reader, identity):
    kind, _, key = identity.partition(':')
    if kind not in ('signal', 'evaluation') or not key or len(key) > 255:
        raise ValueError('Invalid opportunity identity')
    with closing(reader.connect()) as db:
        available = tables(db)
        table, column = ('latency_signals', 'signal_id') if kind == 'signal' else ('captured_events', 'sequence')
        if table not in available:
            return None
        row = db.execute(f'SELECT * FROM {table} WHERE {column}=?' + (" AND event_type='strategy_evaluation'" if kind == 'evaluation' else ''), (key,)).fetchone()
        if row is None:
            return None
        # An empty normalized copy means it equals the payload (append_captured_events).
        context = obj(row['context']) if kind == 'signal' else (obj(row['normalized']) or obj(row['payload']))
        events = [obj(r[0]) for r in bounded(db.execute('SELECT details FROM latency_observations WHERE signal_id=? ORDER BY sequence LIMIT ?', (key, LIMIT + 1)))] if kind == 'signal' and 'latency_observations' in available else []
        order_rows = bounded(db.execute("SELECT * FROM orders WHERE json_extract(details,'$.execution_context.latency_signal.signal_id')=? ORDER BY updated_at LIMIT ?", (key, LIMIT + 1))) if kind == 'signal' and 'orders' in available else []
        orders, fills, values = [], [], []
        for order in order_rows:
            data = obj(order['details'])
            value = (data.get('execution_context') or {}).get('execution_value')
            if value:
                values.append({'order_id': order['client_order_id'], **{k: value.get(k) for k in ('expected_net_dollars', 'conditional_net_dollars', 'net_per_share', 'calibration')}})
            orders.append({'id': order['client_order_id'], 'action': order['action'], 'status': order['status'],
                           'quantity': money(order['quantity']), 'filled_quantity': money(order['filled_quantity']), 'price': money(order['price_cents'])})
        ids = [o['id'] for o in orders]
        if ids and {'fills', 'trade_records'} <= available:
            marks = ','.join('?' for _ in ids)
            for fill in bounded(db.execute(f'SELECT f.*, t.details AS accounting FROM fills f LEFT JOIN trade_records t ON t.exchange_fill_id=f.exchange_fill_id WHERE f.client_order_id IN ({marks}) ORDER BY processed_at LIMIT ?', [*ids, LIMIT + 1])):
                accounting = obj(fill['accounting']).get('exit_accounting') or {}
                fills.append({'id': fill['exchange_fill_id'], 'order_id': fill['client_order_id'], 'action': fill['action'],
                              'time': iso(fill['processed_at']), 'quantity': money(fill['size']), 'price': money(fill['price_cents']),
                              'fees': money(fill['fee']), 'net_pnl': accounting.get('net_pnl'), 'position_closed': accounting.get('position_closed')})
        reduced = build_latency_report([{'signal_id': key, 'context': context}], events) if kind == 'signal' else None
        def event_time(stage, field='boundary'):
            event = next((e for e in events if e.get('stage') == stage), {})
            return (event.get(field) or {}).get('wall_time')
        # A processed-fill time is not a receipt timestamp.
        receipt = next(((e.get('received') or {}).get('wall_time') for e in events if e.get('stage') == 'fill_processed' and (e.get('received') or {}).get('wall_time') is not None), None)
        # Engines record when a pending alert's match landed; an alert on a
        # cached mapping was matched before it arrived. Older signals record neither.
        matched = context.get('market_matched') or {}
        notes = {'Market matched': 'Matched before the alert (cached mapping)'
                 if matched.get('source') == 'cached_mapping' else None}
        stage_times = [
            ('Alert received', (context.get('received') or {}).get('wall_time')),
            ('Market matched', matched.get('wall_time')),
            ('Edge checked', (context.get('decision_completed') or {}).get('wall_time') if kind == 'signal' else iso(row['wall_time']) if context.get('fair_prob') is not None or context.get('yes_fee_adjusted_edge') is not None else None),
            ('Order queued', event_time('order_queued', 'observed')),
            ('Order sent', event_time('http_attempt_started', 'observed')),
            ('Fill received', receipt),
            ('Position exited', next((f['time'] for f in reversed(fills) if f['action'] == 'sell' and f['position_closed'] is True), None)),
        ]
        rejected = [e.get('reason') for e in events if e.get('stage') == 'entry_rejected' and e.get('reason')]
        if context.get('reason'):
            rejected.append(context['reason'])
        if ids and 'strategy_decisions' in available:
            decision_ids = [f'{order_id}:entry-skipped' for order_id in ids]
            for decision in db.execute(
                'SELECT * FROM strategy_decisions WHERE decision_id IN ('
                + ','.join('?' for _ in ids) + ") AND decision='rejected'", decision_ids,
            ):
                if decision['reason']:
                    rejected.append(decision['reason'])
                details = decision['details'] if 'details' in decision.keys() else None
                book_reason = obj(obj(details).get('orderbook_validation')).get('reason')
                if book_reason:
                    rejected.append(book_reason)
        source = context.get('alert_source_updated_at')
        if source is None:
            source = context.get('source_updated_at')
        age = wall_elapsed(source, context.get('received')) if kind == 'signal' else None
        timeline = build_timeline(context, events, stage_times, source, fills) if kind == 'signal' else None
        sell_fills = [f for f in fills if f['action'] == 'sell']
        known = [f for f in sell_fills if f['net_pnl'] is not None]
        ticker = context.get('ticker')
        book_validation = context.get('orderbook_validation') or {}
        price_evidence = obj(context.get('price_evidence'))
        return {'id': identity, 'kind': kind, 'ticker': ticker,
                'alert_id': context.get('alert_id'),
                'orderbook_validation_reason': book_validation.get('reason') if isinstance(book_validation, dict) else None,
                'price_verification_failure': price_evidence.get('failure'),
                'minimum_execution_value_per_contract': context.get('minimum_execution_value_per_contract'),
                'execution_value_failure': context.get('execution_value_failure'),
                'stages': [{'label': label, 'time': at, 'note': notes.get(label)} for label, at in stage_times],
                'source_age_ms': age if age is not None and age >= 0 else None,
                'source_age_note': 'Cross-clock source-to-receipt measurement; includes clock offset and source rounding.' if age is None or age >= 0 else 'Clock skew: source timestamp is later than local receipt.',
                'fair_probability': context.get('fair_probability', context.get('fair_prob', context.get('fair_probability_yes'))),
                'decision_book': context.get('decision_book') or {'bid': context.get('kalshi_yes_bid_cents'), 'ask': context.get('kalshi_yes_ask_cents')},
                'execution_values': values or ([{k: context['execution_value'].get(k) for k in ('expected_net_dollars', 'conditional_net_dollars', 'net_per_share', 'calibration')}] if context.get('execution_value') else []),
                'reasons': list(dict.fromkeys(rejected)), 'orders': orders, 'fills': fills,
                'timeline': timeline,
                'timing': reduced['latency_ms'] if reduced else None, 'outcomes': reduced['orders'] if reduced else [],
                'incomplete': bool(reduced and reduced['incomplete_signals']),
                'realized_pnl': str(sum((Decimal(str(f['net_pnl'])) for f in known), Decimal(0))) if known and len(known) == len(sell_fills) else None,
                'exit_link_note': 'Only orders with an explicit signal ID and their fills are linked. Historical exit orders often lack this ID; no exit or P&L is attributed by ticker or time proximity.'}
