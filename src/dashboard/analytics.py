"""Read-only, bounded analytics. Exit-fill performance is not account equity."""
from collections import defaultdict
from contextlib import closing
import csv
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import io
import json
from .queries import obj, iso
from src.strategy.latency_report import build_latency_report

LIMIT = 50000
MODES = ('all', 'unknown', 'shadow', 'demo', 'live', 'replay')
EXPORT_COLUMNS = ('id', 'time', 'ticker', 'sport', 'mode', 'side', 'quantity', 'exit_price',
                  'entry_cost', 'entry_fees', 'exit_fees', 'net_pnl', 'reason', 'status')


def filters(query):
    end = date.fromisoformat(query.get('end', datetime.now(timezone.utc).date().isoformat()))
    start = date.fromisoformat(query.get('start', (end - timedelta(days=29)).isoformat()))
    mode = query.get('mode', 'all')
    sport = query.get('sport', '').lower()
    if start > end or (end - start).days > 366 or mode not in MODES or len(sport) > 60:
        raise ValueError('Choose a valid date range (up to 367 days), mode and sport')
    return {'start': start.isoformat(), 'end': end.isoformat(), 'mode': mode, 'sport': sport}


def clause(f, time_column, mode_column, sport_column):
    conditions = [f'julianday({time_column}) >= julianday(?)', f'julianday({time_column}) < julianday(?)']
    args = [f['start'], (date.fromisoformat(f['end']) + timedelta(days=1)).isoformat()]
    if f['mode'] != 'all':
        conditions.append(f"coalesce({mode_column}, 'unknown') = ?")
        args.append(f['mode'])
    if f['sport']:
        conditions.append(f"lower(coalesce({sport_column}, 'Unknown')) = ?")
        args.append(f['sport'])
    return ' AND '.join(conditions), args


def summarize(rows):
    groups, days = {}, {}
    def blank():
        return {'exit_fills': 0, 'accounted_fills': 0, 'wins': 0, 'losses': 0, 'breakeven': 0,
                'net_pnl': Decimal(0), 'exit_fees': Decimal(0), 'quantity': Decimal(0)}
    total = blank()
    for row in rows:
        group = groups.setdefault((row['sport'], row['mode']), blank())
        day = days.setdefault(row['time'][:10], blank())
        for target in (total, group, day):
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
            'daily': [{'date': day, **finish(row)} for day, row in sorted(days.items())]}


def exits(db, f):
    where, args = clause(f, 'f.processed_at', "json_extract(t.details,'$.operating_mode')",
                         "json_extract(t.details,'$.sport')")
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
            'sport': details.get('sport') or 'Unknown', 'mode': details.get('operating_mode') or 'unknown',
            'side': row['side'], 'quantity': str(row['size']), 'exit_price': str(row['price_cents']),
            'entry_cost': accounting.get('entry_cost'), 'entry_fees': accounting.get('entry_fees'),
            'exit_fees': str(row['fee']) if row['fee'] is not None else None, 'net_pnl': accounting.get('net_pnl'),
            'reason': accounting.get('reason', 'Unknown'),
            'status': ('Closed' if accounting['position_closed'] else 'Partial exit') if 'position_closed' in accounting else 'Executed exit'})
    return result


def report(reader, f):
    with closing(reader.connect()) as db:
        result = summarize(exits(db, f))
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        result.update(filters=f, generated_at=datetime.now(timezone.utc).isoformat(), latency=None, verification=None)
        if {'latency_signals', 'latency_observations'} <= tables:
            where, args = clause(f, 'created_at', "json_extract(context,'$.mode')", "json_extract(context,'$.sport')")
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
                    reduced = build_latency_report([{'signal_id': r['signal_id'], 'context': obj(r['context'])} for r in signals],
                                                   [obj(r['details']) for r in observations])
                    result['latency'] = {k: reduced[k] for k in ('signal_count', 'incomplete_signals', 'latency_ms', 'outcomes', 'clock_basis', 'clock_skew_samples')}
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
                           data.get('operating_mode', 'unknown'), data.get('reason', 'unknown'), data.get('verified') is True)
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
            if key in ('id', 'time', 'ticker', 'sport', 'mode', 'side', 'reason', 'status') and text.lstrip().startswith(('=', '+', '-', '@', '\t', '\r', '\n')):
                text = "'" + text
            values.append(text)
        writer.writerow(values)
    return '\ufeff' + output.getvalue()


def export(reader, f):
    with closing(reader.connect()) as db:
        return csv_text(exits(db, f))
