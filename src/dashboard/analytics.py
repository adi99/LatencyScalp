"""Read-only, bounded analytics. Exit-fill performance is not account equity."""
from collections import defaultdict
from contextlib import closing
import csv
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import io
import json
from .queries import CAPTURED_DATA, RECORDED_MODES, captured_field, iso, mode_sql, obj, recorded_mode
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
    if start > end or (end - start).days > 366 or mode not in MODES or len(sport) > 60:
        raise ValueError('Choose a valid date range (up to 367 days), mode and sport')
    return {'start': start.isoformat(), 'end': end.isoformat(), 'mode': mode, 'sport': sport}


def clause(f, time_column, mode_column, sport_column):
    start, end = date.fromisoformat(f['start']), date.fromisoformat(f['end']) + timedelta(days=1)
    # The first two conditions compare the stored ISO text directly, so SQLite
    # can use an index on the time column; julianday() cannot. They are a day
    # wider than the range, since a UTC offset (at most 14 h) can move a stored
    # time across midnight. The julianday() conditions then decide exactly.
    conditions = [f'{time_column} >= ?', f'{time_column} < ?',
                  f'julianday({time_column}) >= julianday(?)', f'julianday({time_column}) < julianday(?)']
    args = [(start - timedelta(days=1)).isoformat(), (end + timedelta(days=1)).isoformat(),
            start.isoformat(), end.isoformat()]
    if f['mode'] != 'all':
        conditions.append(f"{mode_sql(mode_column)} = ?")
        args.append(f['mode'])
    if f['sport']:
        conditions.append(f"lower(coalesce({sport_column}, 'Unknown')) = ?")
        args.append(f['sport'])
    return ' AND '.join(conditions), args


def captured_clause(f):
    """``clause`` for captured_events, reading mode and sport from the normalized data."""
    return clause(f, 'wall_time', captured_field('operating_mode'), captured_field('sport'))


def summarize(rows):
    groups, days, ages = {}, {}, {}
    def blank():
        return {'exit_fills': 0, 'accounted_fills': 0, 'wins': 0, 'losses': 0, 'breakeven': 0,
                'net_pnl': Decimal(0), 'exit_fees': Decimal(0), 'quantity': Decimal(0)}
    total = blank()
    for row in rows:
        group = groups.setdefault((row['sport'], row['mode']), blank())
        day = days.setdefault(row['time'][:10], blank())
        age = ages.setdefault(reference_age_bucket(row.get('reference_age_seconds')), blank())
        for target in (total, group, day, age):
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
            'by_reference_age': [{'bucket': bucket, **finish(ages[bucket])}
                                 for bucket in REFERENCE_AGE_ORDER if bucket in ages]}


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
            'sport': details.get('sport') or 'Unknown', 'mode': recorded_mode(details.get('operating_mode')),
            'side': row['side'], 'quantity': str(row['size']), 'exit_price': str(row['price_cents']),
            'entry_cost': accounting.get('entry_cost'), 'entry_fees': accounting.get('entry_fees'),
            'exit_fees': str(row['fee']) if row['fee'] is not None else None, 'net_pnl': accounting.get('net_pnl'),
            'reason': accounting.get('reason', 'Unknown'),
            'status': ('Closed' if accounting['position_closed'] else 'Partial exit') if 'position_closed' in accounting else 'Executed exit',
            'venue': 'kalshi', 'market': row['ticker'],
            'reference_age_seconds': details.get('pinnacle_reference_age_seconds')})
    return result


def count_rows(db, sql, args):
    """How many rows share each value of the selected columns, counted while streaming.

    SQLite sorts every row into a temporary file for an unindexed GROUP BY or
    DISTINCT. On the hosted engine /tmp is a small in-memory filesystem, and
    weeks of captured evaluations outgrow it ("database or disk is full").
    The groups are few, so counting here needs no temporary storage at all.
    """
    counts = defaultdict(int)
    for row in db.execute(sql, args):
        counts[tuple(row)] += 1
    return counts


# Entry refusals by the executor. Older builds recorded the admission refusals
# (hard risk, market blocked, shutdown) without a stage; exits never count.
SUBMISSION_REFUSAL = ("decision='rejected' AND COALESCE(json_extract(details,'$.stage'),'submission')='submission' "
                      "AND COALESCE(json_extract(details,'$.action'),'buy')='buy'")
# The flush records an executor refusal as this; the executor's own record,
# counted at the final step under its real reason, is the same entry.
EXECUTOR_REFUSAL = 'flush_order_not_admitted'


def skips(db, f, tables):
    """Entries skipped, by stage and reason, most frequent first.

    Submission skips (the check just before an order is sent) are always kept
    in the ledger; evaluation skips only while event capture records them.
    """
    counts = []
    if 'strategy_decisions' in tables:
        where, args = clause(f, 'created_at', "json_extract(details,'$.operating_mode')",
                             "json_extract(details,'$.sport')")
        counts += [('submission', key[0], count) for key, count in count_rows(db,
            f"SELECT reason FROM strategy_decisions WHERE {SUBMISSION_REFUSAL} AND {where}", args).items()]
    if 'captured_events' in tables:
        where, args = captured_clause(f)
        counts += [('evaluation', key[0], count) for key, count in count_rows(db,
            f"SELECT {captured_field('reason')} FROM captured_events "
            f"WHERE event_type='strategy_evaluation' AND {captured_field('decision')}='rejected' "
            f"AND {captured_field('reason')} IS NOT 'match_pending' "
            f"AND {where}", args).items()]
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


MARKOUT_HORIZONS_MS = (100, 1000, 5000, 30000)
MARKOUT_LIMIT = 200000


def _markout_stats(values, after_fee):
    """Mean, median and adverse share of one group's markouts at one horizon, in cents."""
    if not values:
        return None
    ordered = sorted(values)
    middle = len(ordered) // 2
    median = ordered[middle] if len(ordered) % 2 else (ordered[middle - 1] + ordered[middle]) / 2
    fees = [v for v in after_fee if v is not None]
    return {'samples': len(values), 'mean_cents': round(sum(values) / len(values), 3),
            'median_cents': round(median, 3),
            'adverse_share': round(sum(1 for v in values if v < 0) / len(values), 4),
            'mean_after_entry_fee_cents': round(sum(fees) / len(fees), 3) if fees else None}


def markouts(db, f, tables):
    """Markout curves: the Kalshi mid's move after each fill, in the fill's favour, by horizon.

    One sample per fill and horizon, recorded by the engine's execution-quality
    monitor and persisted as ``execution_samples`` of kind ``markout``. Entry
    (buy) fills are split by sport and by the age of the Pinnacle price behind
    them; exit (sell) fills get one overall curve. Samples recorded before the
    engine stored the fill's side are counted as unclassified, never guessed.
    Returns None when the ledger has no samples table.
    """
    if 'execution_samples' not in tables:
        return None
    conditions = ["kind = 'markout'", 'julianday(observed_at) >= julianday(?)', 'julianday(observed_at) < julianday(?)']
    args = [f['start'], (date.fromisoformat(f['end']) + timedelta(days=1)).isoformat()]
    if f['mode'] != 'all':
        conditions.append(mode_sql("json_extract(details,'$.mode')") + ' = ?')
        args.append(f['mode'])
    if f['sport']:
        conditions.append("lower(coalesce(json_extract(details,'$.sport'), 'Unknown')) = ?")
        args.append(f['sport'])
    rows = db.execute(f"SELECT details FROM execution_samples WHERE {' AND '.join(conditions)} LIMIT ?",
                      [*args, MARKOUT_LIMIT + 1]).fetchall()
    if len(rows) > MARKOUT_LIMIT:
        return {'note': 'More than 200,000 markout samples match. Narrow the date range or filters.'}
    groups = defaultdict(lambda: defaultdict(lambda: ([], [])))
    fills = defaultdict(set)
    unclassified = 0
    for row in rows:
        d = obj(row['details'])
        horizon, value = d.get('horizon_ms'), d.get('markout_cents')
        if horizon not in MARKOUT_HORIZONS_MS or isinstance(value, bool) or not isinstance(value, (int, float)):
            continue
        action = d.get('action')
        if action not in ('buy', 'sell'):
            unclassified += 1
            continue
        after = d.get('after_entry_fee_cents')
        after = after if isinstance(after, (int, float)) and not isinstance(after, bool) else None
        keys = [('exits', 'All')] if action == 'sell' else [
            ('entries', 'All'), ('sport', str(d.get('sport') or 'Unknown')),
            ('reference_age', reference_age_bucket(d.get('reference_age_seconds')))]
        for key in keys:
            values, fees = groups[key][horizon]
            values.append(float(value))
            fees.append(after)
            if d.get('fill_id') is not None:
                fills[key].add(d['fill_id'])

    def curve(key):
        horizons = groups.get(key)
        if not horizons:
            return None
        return {'fills': len(fills[key]) or max(len(v[0]) for v in horizons.values()),
                'horizons': [{'horizon_ms': h, **(_markout_stats(*horizons[h]) or {'samples': 0})}
                             for h in MARKOUT_HORIZONS_MS]}

    sports = sorted(name for kind, name in groups if kind == 'sport')
    ages = [b for b in REFERENCE_AGE_ORDER if ('reference_age', b) in groups]
    return {
        'horizons_ms': list(MARKOUT_HORIZONS_MS),
        'entries': curve(('entries', 'All')),
        'exits': curve(('exits', 'All')),
        'by_sport': [{'sport': name, **curve(('sport', name))} for name in sports],
        'by_reference_age': [{'bucket': name, **curve(('reference_age', name))} for name in ages],
        'unclassified_samples': unclassified,
    }


# Where each recorded rejection reason stops a market evaluation, in pipeline order.
# Every evaluation records exactly one outcome: a rejection, or "candidate" when the
# edge passes (later steps then record their own rejection, or the entry is queued).
FUNNEL_STEPS = (
    # Recorded once per alert, before any market is evaluated: the game has
    # no usable Kalshi market (not listed, a duplicate listing, still being
    # matched, closing, or no two-sided book).
    ('matching', 'Matched to a quoted Kalshi market', {'market_unmapped', 'duplicate_listing', 'match_pending',
                                                     'missing_ticker_assignment', 'missing_market_metadata',
                                                     'stale_close_time', 'market_closing_soon'},
     ('home_orderbook', 'away_orderbook', 'draw_orderbook')),
    ('market_data', 'Market data available', {'market_not_in_index', 'unsupported_fee_type', 'orderbook_snapshot_missing'}, ()),
    ('edge', 'Net edge clears the minimum', {'edge_below_threshold', 'devig_sensitive_edge', 'unexplained_edge'}, ()),
    ('signal', 'Signal and contract checks', {'yes_only_entries', 'stale_pinnacle_reference', 'pinnacle_limit_missing',
                                              'pinnacle_limit_below_minimum', 'pinnacle_nvp_unmoved',
                                              'pinnacle_reopened_recently'},
     ('contract_rules_', 'urgent_')),
    ('verification', 'Current price verified', {'current_price_unverified', 'verified_price_edge_gone',
                                                'no_betfair_odds_event', 'ambiguous_event', 'stale_feed', 'stale_quote',
                                                'suspended', 'no_comparable_market', 'runner_not_found',
                                                'runner_order_mismatch', 'incomplete_book', 'invalid_liquidity',
                                                'thin_book', 'wide_book', 'no_kalshi_quote', 'betfair_odds_disagrees'}, ()),
    ('sizing', 'Sized against liquidity and value', {'exchange_shard_unresolved', 'position_sizing_zero',
                                                     'no_executable_liquidity', 'edge_below_threshold_at_size',
                                                     'orderbook_validation_failed', 'execution_value_insufficient'},
     ('Liquidity check failed', 'Fee check failed')),
    ('scoring', 'Ranked for execution', {'score_below_threshold', 'opportunity_scoring_failed'}, ()),
    ('flush', 'After recorded queue drops', set(), ('flush_',)),
)
NEAR_MISS_CENTS = 2.0


def funnel_step(reason):
    """The funnel step a rejection reason belongs to; 'other' for reasons not listed."""
    reason = reason or ''
    for key, _label, names, prefixes in FUNNEL_STEPS:
        if reason in names or reason.startswith(prefixes):
            return key
    return 'other'


def funnel(db, f, tables):
    """How many market evaluations survive each step, and why the rest stopped.

    Needs event capture (``captured_events`` strategy evaluations). Submission-time
    rejections come from ``strategy_decisions``; orders, fills and exits from the
    order and fill records. Evaluations are per market and alert; orders, fills
    and exits are counted in their own units, so later steps are not a strict
    subset of earlier ones. Returns None without evaluation records.
    """
    if 'captured_events' not in tables:
        return None
    where, args = captured_clause(f)
    rows = [(*key, count) for key, count in count_rows(
        db, f"SELECT {captured_field('decision')}, {captured_field('reason')} "
            f"FROM captured_events WHERE event_type='strategy_evaluation' AND {where}", args).items()]
    # count(DISTINCT ...) ignores NULL, and so does this.
    confirmed = sum(1 for key in count_rows(
        db, f"SELECT {captured_field('client_order_id')} FROM captured_events "
            f"WHERE event_type='entry_final_check_passed' AND {where}", args) if key[0] is not None)
    if not rows and not confirmed:
        return None
    rejected = defaultdict(lambda: defaultdict(int))
    candidates = 0
    for decision, reason, count in rows:
        if decision == 'candidate':
            candidates += count
        elif reason == EXECUTOR_REFUSAL:
            continue
        elif decision == 'rejected' or (decision == 'deferred' and reason == 'match_pending'):
            rejected[funnel_step(reason)][reason or 'unknown'] += count
    submission = defaultdict(int)
    if 'strategy_decisions' in tables:
        where, args = clause(f, 'created_at', "json_extract(details,'$.operating_mode')", "json_extract(details,'$.sport')")
        for (reason,), count in count_rows(db, f"SELECT reason FROM strategy_decisions WHERE {SUBMISSION_REFUSAL} "
                                                f"AND {where}", args).items():
            submission[reason or 'unknown'] += count

    def reasons(counts):
        return [{'reason': r, 'count': c} for r, c in sorted(counts.items(), key=lambda item: (-item[1], item[0]))]

    first_steps = sum(rejected[key][r] for key in ('market_data', 'edge') for r in rejected[key])
    evaluated = candidates + first_steps
    # Alerts stopped before evaluation come first, so they never subtract
    # from evaluations that got further (they used to sit after sizing).
    steps, remaining = [], evaluated + sum(rejected['matching'].values())
    labels = [(key, label) for key, label, _names, _prefixes in FUNNEL_STEPS]
    labels.append(('other', 'Other checks'))
    for key, label in labels:
        counts = rejected.get(key, {})
        lost = sum(counts.values())
        if key == 'matching':
            remaining = evaluated
        elif key == 'edge':
            remaining = candidates  # exact: the edge step records every evaluation that got this far
        else:
            remaining = max(0, remaining - lost)
        steps.append({'key': key, 'label': label, 'passed': remaining, 'stopped': lost, 'reasons': reasons(counts)})
    lost = sum(submission.values())
    steps.append({'key': 'submission', 'label': 'Confirmed final entry checks passed', 'passed': confirmed,
                  'stopped': lost, 'reasons': reasons(submission)})

    outcomes = {'orders_sent': None, 'orders_filled': None, 'exit_fills': None, 'profitable_exit_fills': None}
    if 'orders' in tables:
        where, args = clause(f, 'updated_at', "json_extract(details,'$.operating_mode')",
                             "json_extract(details,'$.execution_context.sport')")
        sent, filled = db.execute(f"SELECT count(*), sum(CASE WHEN CAST(filled_quantity AS REAL) > 0 THEN 1 ELSE 0 END) "
                                  f"FROM orders WHERE action='buy' AND {where}", args).fetchone()
        outcomes.update(orders_sent=sent or 0, orders_filled=filled or 0)
    # Exit P&L is allocated per fill, so profit is counted per accounted exit fill.
    accounted = [row for row in exits(db, f) if row['net_pnl'] is not None]
    if accounted:
        outcomes.update(exit_fills=len(accounted),
                        profitable_exit_fills=sum(1 for r in accounted if Decimal(str(r['net_pnl'])) > 0))

    near = []
    where, args = captured_clause(f)
    near_rows = db.execute(f"""SELECT wall_time, {CAPTURED_DATA} AS normalized FROM captured_events
        WHERE event_type='strategy_evaluation'
        AND {captured_field('decision')}='rejected' AND {captured_field('reason')}='edge_below_threshold'
        AND {captured_field('yes_fee_adjusted_edge')} >= {captured_field('minimum_edge')} - ?
        AND {where} ORDER BY wall_time DESC LIMIT 1001""", [NEAR_MISS_CENTS / 100, *args]).fetchall()
    for row in near_rows[:20]:
        data = obj(row['normalized'])
        near.append({'time': iso(row['wall_time']), 'ticker': data.get('ticker'), 'team': data.get('team_name'),
                     'sport': data.get('sport'), 'fair_cents': _cents(data.get('fair_probability_yes')),
                     'bid_cents': data.get('kalshi_yes_bid_cents'), 'ask_cents': data.get('kalshi_yes_ask_cents'),
                     'net_edge_cents': _cents(data.get('yes_fee_adjusted_edge')),
                     'minimum_edge_cents': _cents(data.get('minimum_edge'))})
    return {'evaluated': evaluated, 'considered': evaluated + sum(rejected['matching'].values()),
            'steps': steps, 'outcomes': outcomes,
            'near_miss_cents': NEAR_MISS_CENTS, 'near_miss_count': len(near_rows) if len(near_rows) <= 1000 else '1000+',
            'near_misses': near}


def _cents(probability):
    if isinstance(probability, bool) or not isinstance(probability, (int, float)):
        return None
    return round(probability * 100, 2)


def report(reader, f):
    with closing(reader.connect()) as db:
        result = summarize(exits(db, f))
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        result.update(filters=f, generated_at=datetime.now(timezone.utc).isoformat(), latency=None,
                      verification=None, competition=None, skips=skips(db, f, tables),
                      markouts=markouts(db, f, tables), funnel=funnel(db, f, tables))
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
                    contexts = [{'signal_id': r['signal_id'], 'context': obj(r['context'])} for r in signals]
                    events = [obj(r['details']) for r in observations]
                    reduced = build_latency_report(contexts, events)
                    result['latency'] = {k: reduced[k] for k in ('signal_count', 'incomplete_signals', 'latency_ms', 'outcomes', 'clock_basis', 'clock_skew_samples')}
                    result['competition'] = competition(contexts, events, reduced)
        if 'captured_events' in tables:
            where, args = captured_clause(f)
            rows = db.execute(f"SELECT event_type, {CAPTURED_DATA} AS normalized FROM captured_events WHERE event_type IN ('betfair_odds_verification','pinnodds_rest_verification') AND {where} ORDER BY sequence LIMIT ?", [*args, LIMIT + 1]).fetchall()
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
