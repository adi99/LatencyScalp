"""Read-only, bounded analytics. Exit-fill performance is not account equity."""
from collections import defaultdict
from contextlib import closing
import csv
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import io
import json
from .queries import RECORDED_MODES, VENUES, iso, market_label, mode_sql, obj, recorded_mode, venue_of, venue_sql
from src.strategy.latency_report import build_latency_report, distribution, elapsed

LIMIT = 50000
MODES = ('all', 'unknown', *RECORDED_MODES)
EXPORT_COLUMNS = ('id', 'time', 'ticker', 'sport', 'mode', 'side', 'quantity', 'exit_price',
                  'entry_cost', 'entry_fees', 'exit_fees', 'net_pnl', 'reason', 'status', 'venue', 'market',
                  'reference_age_seconds')
# Age of the oldest Pinnacle price an entry was sent on (upper bound, label).
# 2.5 s is the cut-off Pinnodds uses as an example; the bot's entry limit
# defaults to 5 s; exits and feed health allow 15 s.
# https://pinnodds.com/blog/why-do-positive-ev-bets-disappear-when-i-click-them
REFERENCE_AGE_BUCKETS = ((1.0, 'Under 1 s'), (2.5, '1–2.5 s'), (5.0, '2.5–5 s'), (15.0, '5–15 s'))
REFERENCE_AGE_ORDER = [label for _, label in REFERENCE_AGE_BUCKETS] + ['15 s or more', 'Unknown']


def reference_age_bucket(age):
    """The bucket of an entry's Pinnacle price age; 'Unknown' for entries before it was recorded."""
    try:
        age = float(age)
    except (TypeError, ValueError):
        return 'Unknown'
    return next((label for limit, label in REFERENCE_AGE_BUCKETS if age < limit), '15 s or more')


def filters(query):
    end = date.fromisoformat(query.get('end', datetime.now(timezone.utc).date().isoformat()))
    start = date.fromisoformat(query.get('start', (end - timedelta(days=29)).isoformat()))
    mode = query.get('mode', 'all')
    sport = query.get('sport', '').lower()
    venue = query.get('venue', 'all')
    if (start > end or (end - start).days > 366 or mode not in MODES or len(sport) > 60
            or venue not in VENUES):
        raise ValueError('Choose a valid date range (up to 367 days), mode, sport and venue')
    return {'start': start.isoformat(), 'end': end.isoformat(), 'mode': mode, 'sport': sport, 'venue': venue}


def clause(f, time_column, mode_column, sport_column, ticker_column=None):
    conditions = [f'julianday({time_column}) >= julianday(?)', f'julianday({time_column}) < julianday(?)']
    args = [f['start'], (date.fromisoformat(f['end']) + timedelta(days=1)).isoformat()]
    if f['mode'] != 'all':
        conditions.append(f"{mode_sql(mode_column)} = ?")
        args.append(f['mode'])
    if f['sport']:
        conditions.append(f"lower(coalesce({sport_column}, 'Unknown')) = ?")
        args.append(f['sport'])
    if f.get('venue', 'all') != 'all' and ticker_column:
        conditions.append(f'{venue_sql(ticker_column)} = ?')
        args.append(f['venue'])
    return ' AND '.join(conditions), args


def summarize(rows):
    groups, days, venues, ages = {}, {}, {}, {}
    def blank():
        return {'exit_fills': 0, 'accounted_fills': 0, 'wins': 0, 'losses': 0, 'breakeven': 0,
                'net_pnl': Decimal(0), 'exit_fees': Decimal(0), 'quantity': Decimal(0)}
    total = blank()
    for row in rows:
        group = groups.setdefault((row['sport'], row['mode']), blank())
        day = days.setdefault(row['time'][:10], blank())
        venue = venues.setdefault(row.get('venue') or venue_of(row.get('ticker')), blank())
        age = ages.setdefault(reference_age_bucket(row.get('reference_age_seconds')), blank())
        for target in (total, group, day, venue, age):
            target['exit_fills'] += 1
            target['quantity'] += Decimal(str(row['quantity']))
            if row['exit_fees'] is not None:
                target['exit_fees'] += Decimal(str(row['exit_fees']))
            if row['net_pnl'] is not None:
                value = Decimal(str(row['net_pnl']))
                target['accounted_fills'] += 1
                target['net_pnl'] += value
                target['wins' if value > 0 else 'losses' if value < 0 else 'breakeven'] += 1
    def finish(row):
        return {**row, 'quantity': str(row['quantity']), 'exit_fees': str(row['exit_fees']),
                'net_pnl': str(row['net_pnl']) if row['accounted_fills'] else None,
                'win_rate': row['wins'] / row['accounted_fills'] if row['accounted_fills'] else None,
                'missing_accounting': row['exit_fills'] - row['accounted_fills']}
    return {'summary': finish(total),
            'by_sport': [{'sport': sport, 'mode': mode, **finish(row)} for (sport, mode), row in sorted(groups.items())],
            'daily': [{'date': day, **finish(row)} for day, row in sorted(days.items())],
            'by_venue': [{'venue': venue, **finish(row)} for venue, row in sorted(venues.items())],
            'by_reference_age': [{'bucket': bucket, **finish(ages[bucket])}
                                 for bucket in REFERENCE_AGE_ORDER if bucket in ages]}


def exits(db, f):
    where, args = clause(f, 'f.processed_at', "json_extract(t.details,'$.operating_mode')",
                         "json_extract(t.details,'$.sport')", 'f.ticker')
    rows = db.execute(f'''SELECT f.exchange_fill_id,f.ticker,f.side,f.size,f.price_cents,f.fee,
                        f.processed_at,t.details FROM fills f LEFT JOIN trade_records t
                        ON f.exchange_fill_id=t.exchange_fill_id WHERE f.action='sell' AND {where}
                        ORDER BY f.processed_at,f.exchange_fill_id LIMIT ?''', [*args, LIMIT + 1]).fetchall()
    if len(rows) > LIMIT:
        raise ValueError('More than 50,000 exit fills match. Narrow the date range or filters.')
    result = []
    for row in rows:
        details = obj(row['details'])
        accounting = details.get('exit_accounting') or {}
        result.append({'id': row['exchange_fill_id'], 'time': iso(row['processed_at']), 'ticker': row['ticker'],
            'sport': details.get('sport') or 'Unknown', 'mode': recorded_mode(details.get('operating_mode')),
            'side': row['side'], 'quantity': str(row['size']), 'exit_price': str(row['price_cents']),
            'entry_cost': accounting.get('entry_cost'), 'entry_fees': accounting.get('entry_fees'),
            'exit_fees': str(row['fee']) if row['fee'] is not None else None, 'net_pnl': accounting.get('net_pnl'),
            'reason': accounting.get('reason', 'Unknown'),
            'status': ('Closed' if accounting['position_closed'] else 'Partial exit') if 'position_closed' in accounting else 'Executed exit',
            'venue': venue_of(row['ticker']), 'market': market_label(row['ticker'], details),
            'reference_age_seconds': details.get('pinnacle_reference_age_seconds')})
    return result


def skips(db, f, tables):
    """Entries skipped, by stage and reason, most frequent first.

    Submission skips (the check just before an order is sent) are always kept
    in the ledger; evaluation skips only while event capture records them.
    """
    counts = []
    if 'strategy_decisions' in tables:
        where, args = clause(f, 'created_at', "json_extract(details,'$.operating_mode')",
                             "json_extract(details,'$.sport')", "json_extract(details,'$.ticker')")
        counts += [('submission', r[0], r[1]) for r in db.execute(
            f"SELECT reason, count(*) FROM strategy_decisions WHERE decision='rejected' "
            f"AND json_extract(details,'$.stage')='submission' AND {where} GROUP BY reason", args)]
    if 'captured_events' in tables:
        where, args = clause(f, 'wall_time', "json_extract(normalized,'$.operating_mode')",
                             "json_extract(normalized,'$.sport')",
                             "coalesce(json_extract(normalized,'$.ticker'),json_extract(normalized,'$.selected_ticker'))")
        counts += [('evaluation', r[0], r[1]) for r in db.execute(
            f"SELECT json_extract(normalized,'$.reason'), count(*) FROM captured_events "
            f"WHERE event_type='strategy_evaluation' AND json_extract(normalized,'$.decision')='rejected' "
            f"AND {where} GROUP BY 1", args)]
    return [{'stage': stage, 'reason': reason or 'unknown', 'count': count}
            for stage, reason, count in sorted(counts, key=lambda c: (-c[2], c[0], c[1] or ''))]


def competition(signals, events, reduced, recent_limit=20):
    """Who took the target ask before our order: public-trade evidence.

    Built from the latency tracker's competing_trade milestones. Signal
    rates count every signal (incomplete evidence can only undercount); the
    fill comparison uses only sent orders with complete evidence.
    """
    contexts = {row['signal_id']: row['context'] for row in signals}
    first = {}
    for event in events:
        if event.get('stage') != 'competing_trade' or event.get('signal_id') not in contexts:
            continue
        ns = (event.get('boundary') or {}).get('monotonic_ns', 0)
        held = first.get(event['signal_id'])
        if held is None or ns < (held.get('boundary') or {}).get('monotonic_ns', 0):
            first[event['signal_id']] = event

    def after_alert_ms(signal_id):
        context, event = contexts[signal_id], first[signal_id]
        if event.get('clock_session_id') != context.get('clock_session_id'):
            return None
        return elapsed(context.get('received'), event.get('boundary'))

    orders = defaultdict(list)
    for order in reduced['orders']:
        orders[order['signal_id']].append(order)

    def fill_rates(beaten):
        rows = [o for o in reduced['orders'] if o['competing_trade_before_submit'] is beaten]
        filled = sum(1 for o in rows if o['filled_quantity'] > 0)
        return {'orders': len(rows), 'filled': filled, 'fill_rate': filled / len(rows) if rows else None}

    by_sport = defaultdict(lambda: {'signals': 0, 'competed': 0, 'delays': []})
    for signal_id, context in contexts.items():
        row = by_sport[str(context.get('sport') or 'Unknown')]
        row['signals'] += 1
        if signal_id in first:
            row['competed'] += 1
            delay = after_alert_ms(signal_id)
            if delay is not None:
                row['delays'].append(delay)

    recent = []
    for signal_id, event in first.items():
        context = contexts[signal_id]
        sent = [o['competing_trade_before_submit'] for o in orders[signal_id]
                if o['competing_trade_before_submit'] is not None]
        recent.append({
            'signal_id': signal_id,
            'time': (event.get('boundary') or {}).get('wall_time'),
            'ticker': context.get('ticker'), 'sport': context.get('sport') or 'Unknown',
            'price_cents': event.get('price_cents'), 'quantity': event.get('quantity'),
            'limit_cents': context.get('approved_entry_price_cents'),
            'after_alert_ms': after_alert_ms(signal_id),
            # True: someone traded before our order; False: our order went first;
            # None: no order was sent (shadow, rejected) or evidence is incomplete.
            'before_our_order': any(sent) if sent else None,
        })
    recent.sort(key=lambda r: r['time'] or 0, reverse=True)
    signal_count = reduced['signal_count']
    return {
        'signal_count': signal_count,
        'competing_trade_signals': reduced['competing_trade_signals'],
        'competing_trade_rate': reduced['competing_trade_signals'] / signal_count if signal_count else None,
        'depth_pulled_signals': reduced['depth_pulled_signals'],
        'alert_to_competing_trade_ms': reduced['latency_ms']['alert_to_competing_trade'],
        'beaten': fill_rates(True), 'clear': fill_rates(False),
        'by_sport': [{'sport': sport, 'signals': row['signals'], 'competed': row['competed'],
                      'rate': row['competed'] / row['signals'],
                      'after_alert_ms': distribution(row['delays'])}
                     for sport, row in sorted(by_sport.items())],
        'recent': recent[:recent_limit],
    }


def report(reader, f):
    with closing(reader.connect()) as db:
        result = summarize(exits(db, f))
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        result.update(filters=f, generated_at=datetime.now(timezone.utc).isoformat(), latency=None,
                      verification=None, competition=None, skips=skips(db, f, tables))
        if {'latency_signals', 'latency_observations'} <= tables:
            where, args = clause(f, 'created_at', "json_extract(context,'$.mode')", "json_extract(context,'$.sport')",
                                 "json_extract(context,'$.ticker')")
            signals = db.execute(f'SELECT * FROM latency_signals WHERE {where} ORDER BY created_at DESC LIMIT 1001', args).fetchall()
            if len(signals) > 1000:
                result['latency_note'] = 'More than 1,000 signals match. Narrow filters for complete timing evidence.'
            elif signals:
                marks = ','.join('?' for _ in signals)
                observations = db.execute(f'SELECT details FROM latency_observations WHERE signal_id IN ({marks}) ORDER BY sequence LIMIT ?',
                                          [*[r['signal_id'] for r in signals], LIMIT + 1]).fetchall()
                if len(observations) > LIMIT:
                    result['latency_note'] = 'Timing evidence exceeds 50,000 events. Narrow filters; incomplete samples are not reduced.'
                else:
                    contexts = [{'signal_id': r['signal_id'], 'context': obj(r['context'])} for r in signals]
                    events = [obj(r['details']) for r in observations]
                    reduced = build_latency_report(contexts, events, by_venue=False)
                    result['latency'] = {k: reduced[k] for k in ('signal_count', 'incomplete_signals', 'latency_ms', 'outcomes', 'clock_basis', 'clock_skew_samples')}
                    result['competition'] = competition(contexts, events, reduced)
        if 'captured_events' in tables:
            where, args = clause(f, 'wall_time', "json_extract(normalized,'$.operating_mode')", "json_extract(normalized,'$.sport')")
            rows = db.execute(f"SELECT event_type, normalized FROM captured_events WHERE event_type IN ('betfair_odds_verification','pinnodds_rest_verification') AND {where} ORDER BY sequence LIMIT ?", [*args, LIMIT + 1]).fetchall()
            if len(rows) > LIMIT:
                result['verification_note'] = 'More than 50,000 verification checks match. Narrow filters.'
            elif rows:
                grouped = defaultdict(int)
                for row in rows:
                    data = obj(row['normalized'])
                    key = (row['event_type'], data.get('stage', 'unknown'), data.get('mode', 'unknown'),
                           recorded_mode(data.get('operating_mode')), data.get('reason', 'unknown'), data.get('verified') is True)
                    grouped[key] += 1
                result['verification'] = [{'provider': k[0], 'stage': k[1], 'verification_mode': k[2], 'mode': k[3],
                                          'reason': k[4], 'verified': k[5], 'count': count} for k, count in sorted(grouped.items())]
        return result


def csv_text(rows):
    output = io.StringIO(newline='')
    writer = csv.writer(output)
    writer.writerow(EXPORT_COLUMNS)
    for row in rows:
        values = []
        for key in EXPORT_COLUMNS:
            value = row.get(key)
            text = '' if value is None else str(value)
            # Text fields may originate upstream. Prevent spreadsheet formula execution.
            if key in ('id', 'time', 'ticker', 'sport', 'mode', 'side', 'reason', 'status', 'venue', 'market') and text.lstrip().startswith(('=', '+', '-', '@', '\t', '\r', '\n')):
                text = "'" + text
            values.append(text)
        writer.writerow(values)
    return '\ufeff' + output.getvalue()


def export(reader, f):
    with closing(reader.connect()) as db:
        return csv_text(exits(db, f))
