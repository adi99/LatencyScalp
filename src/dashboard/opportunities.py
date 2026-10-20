"""Bounded, read-only opportunity evidence. Never join trades by time proximity."""
from contextlib import closing
from decimal import Decimal

from .analytics import clause
from .queries import obj, iso, market_label, recorded_mode, venue_of, money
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
                                   "json_extract(context,'$.sport')", "json_extract(context,'$.ticker')")
            queries.append(f"SELECT 'signal:' || signal_id AS id, created_at AS time, context AS data, 'signal' AS kind FROM latency_signals WHERE {where}")
            args.extend(params)
        if 'captured_events' in available:
            where, params = clause(filters, 'wall_time', "json_extract(normalized,'$.operating_mode')",
                                   "json_extract(normalized,'$.sport')", "coalesce(json_extract(normalized,'$.ticker'),json_extract(normalized,'$.selected_ticker'))")
            queries.append(f"SELECT 'evaluation:' || sequence AS id, wall_time AS time, normalized AS data, 'evaluation' AS kind FROM captured_events WHERE event_type='strategy_evaluation' AND {where}")
            args.extend(params)
        if not queries:
            return {'items': [], 'has_more': False, 'offset': offset, 'note': 'No signal or evaluation tables available.'}
        rows = db.execute('SELECT * FROM (' + ' UNION ALL '.join(queries) + ') ORDER BY time DESC, id DESC LIMIT 26 OFFSET ?', [*args, offset]).fetchall()
        items = []
        for row in rows[:25]:
            data = obj(row['data'])
            ticker = data.get('ticker') or data.get('selected_ticker')
            items.append({'id': row['id'], 'kind': row['kind'], 'time': iso(row['time']),
                          'ticker': ticker, 'market': market_label(ticker, data) if ticker else 'Market unavailable',
                          'venue': venue_of(ticker) if ticker else 'unknown',
                          'mode': recorded_mode(data.get('mode') or data.get('operating_mode')),
                          'decision': data.get('decision') or 'Tracked signal', 'reason': data.get('reason')})
        return {'items': items, 'has_more': len(rows) > 25, 'offset': offset,
                'note': 'Signals and captured evaluations are separate records, not unique trade counts. Early rejections require event capture; unlinked records are not merged.'}


def bounded(rows):
    rows = list(rows)
    if len(rows) > LIMIT:
        raise ValueError('Evidence exceeds 5,000 records. Use the offline ledger tools; no partial result was returned.')
    return rows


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
        context = obj(row['context'] if kind == 'signal' else row['normalized'])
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
        reduced = build_latency_report([{'signal_id': key, 'context': context}], events, by_venue=False) if kind == 'signal' else None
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
            ('Venue selected', (context.get('routing') or {}).get('selected_at') or (iso(row['wall_time']) if kind == 'evaluation' and context.get('decision') == 'routed' else event_time('venue_selected'))),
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
            rejected.extend(r[0] for r in db.execute('SELECT reason FROM strategy_decisions WHERE decision_id IN (' + ','.join('?' for _ in ids) + ") AND decision='rejected'", decision_ids) if r[0])
        source = context.get('alert_source_updated_at')
        if source is None:
            source = context.get('source_updated_at')
        age = wall_elapsed(source, context.get('received')) if kind == 'signal' else None
        sell_fills = [f for f in fills if f['action'] == 'sell']
        known = [f for f in sell_fills if f['net_pnl'] is not None]
        ticker = context.get('ticker') or context.get('selected_ticker')
        return {'id': identity, 'kind': kind, 'ticker': ticker,
                'stages': [{'label': label, 'time': at, 'note': notes.get(label)} for label, at in stage_times],
                'source_age_ms': age if age is not None and age >= 0 else None,
                'source_age_note': 'Cross-clock source-to-receipt measurement; includes clock offset and source rounding.' if age is None or age >= 0 else 'Clock skew: source timestamp is later than local receipt.',
                'fair_probability': context.get('fair_probability', context.get('fair_prob', context.get('fair_probability_yes'))),
                'decision_book': context.get('decision_book') or {'bid': context.get('kalshi_yes_bid_cents'), 'ask': context.get('kalshi_yes_ask_cents')},
                'execution_values': values or ([{k: context['execution_value'].get(k) for k in ('expected_net_dollars', 'conditional_net_dollars', 'net_per_share', 'calibration')}] if context.get('execution_value') else []),
                'selected_ticker': (context.get('routing') or {}).get('selected_ticker') or context.get('selected_ticker'),
                'alternatives': [{'ticker': v.get('ticker'), 'expected_net_dollars': (v.get('execution_value') or {}).get('expected_net_dollars')} for v in (context.get('routing') or context).get('venues', [])],
                'reasons': list(dict.fromkeys(rejected)), 'orders': orders, 'fills': fills,
                'timing': reduced['latency_ms'] if reduced else None, 'outcomes': reduced['orders'] if reduced else [],
                'incomplete': bool(reduced and reduced['incomplete_signals']),
                'realized_pnl': str(sum((Decimal(str(f['net_pnl'])) for f in known), Decimal(0))) if known and len(known) == len(sell_fills) else None,
                'exit_link_note': 'Only orders with an explicit signal ID and their fills are linked. Historical exit orders often lack this ID; no exit or P&L is attributed by ticker or time proximity.'}
