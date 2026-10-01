"""Histogram of how long Kalshi takes to close the gap after a Pinnacle alert.

Read-only: queries the ledger's latency tables and never constructs a trading
client or reads .env. Run a shadow session first to collect signals.

Lag is measured on the process monotonic clock from local Pinnodds alert
receipt to the first Kalshi book update that reached the milestone:

- ``gap_closed``: the edge after fees fell below MIN_EDGE_THRESHOLD (the
  opportunity was gone).
- ``converged``: the Kalshi midpoint reached the Pinnacle fair value.

Signals are only registered for candidates that passed every entry check, so
this describes the bot's tradable opportunities, not all Pinnacle moves.
Signals the tracker stopped watching (TTL, default 120 s) before the milestone
are right-censored: they count as "still open" rather than being dropped, so
percentiles that land among them are reported as "> TTL". Signals whose book
timeline became uncertain (disconnects, sequence gaps, evicted history) are
excluded, as are signals still being tracked.

The optional ``source_lag`` adds Pinnodds' upstream age by comparing the
milestone's wall clock with the alert's ``source_updated_at``; wall clocks
come from different machines, so treat it as approximate.
"""

import argparse
import asyncio
from collections import defaultdict
import csv
import json
import math
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

MILESTONES = ('gap_closed', 'converged')
# Upper bin edges in milliseconds; the last bin is open-ended.
BIN_EDGES_MS = (100, 250, 500, 1_000, 2_000, 5_000, 10_000, 30_000, 60_000, 120_000)
CENSORED = 'censored'
CLOSED_AT_DECISION = 'closed_at_decision'


def series_of(ticker):
    """Kalshi series prefix (e.g. KXMLBGAME), which identifies the sport."""
    return (ticker or 'unknown').split('-', 1)[0] or 'unknown'


def _ms(start, end):
    if not start or not end:
        return None
    a, b = start.get('monotonic_ns'), end.get('monotonic_ns')
    if not isinstance(a, int) or not isinstance(b, int) or b < a:
        return None
    return (b - a) / 1e6


def _wall_ms(start_seconds, end):
    try:
        value = (float((end or {}).get('wall_time')) - float(start_seconds)) * 1000
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) else None


def classify_signals(signals, events, milestone='gap_closed'):
    """Return one row per signal: its lag, or why it has none."""
    if milestone not in MILESTONES:
        raise ValueError(f'milestone must be one of {MILESTONES}')
    grouped = defaultdict(list)
    seen = set()
    for event in events:
        event = event.get('details', event)
        event_id = event.get('event_id')
        if event_id is not None:
            if event_id in seen:
                continue
            seen.add(event_id)
        grouped[event['signal_id']].append(event)

    rows = []
    for signal in signals:
        context = signal.get('context', signal)
        signal_id = context.get('signal_id') or signal.get('signal_id')
        evidence = grouped.get(signal_id, [])
        clock = context.get('clock_session_id')
        hits = [e for e in evidence if e.get('stage') == milestone
                and clock is not None and e.get('clock_session_id') == clock]
        hit = min(hits, key=lambda e: (e.get('boundary') or {}).get('monotonic_ns', 0),
                  default=None)
        row = {
            'signal_id': signal_id,
            'run_id': context.get('run_id'),
            'mode': context.get('mode') or 'unknown',
            'ticker': context.get('ticker'),
            'series': series_of(context.get('ticker')),
            'fair_probability': context.get('fair_probability'),
            'entry_price_cents': context.get('approved_entry_price_cents'),
            'status': None, 'lag_ms': None, 'source_lag_ms': None,
        }
        uncertain = any(e.get('stage') == 'book_timeline_uncertain'
                        or e.get('telemetry_incomplete') for e in evidence)
        if hit:
            boundary = hit.get('boundary')
            lag = _ms(context.get('received'), boundary)
            if lag is None:
                row['status'] = 'no_receipt_clock'
            else:
                row['lag_ms'] = lag
                row['source_lag_ms'] = _wall_ms(context.get('source_updated_at'), boundary)
                decided = (context.get('decision_completed') or {}).get('monotonic_ns')
                at_ns = (boundary or {}).get('monotonic_ns')
                # Gone by the time the bot finished deciding: too slow to act.
                row['status'] = (CLOSED_AT_DECISION if decided is not None
                                 and at_ns is not None and at_ns <= decided else 'closed')
        elif uncertain:
            row['status'] = 'uncertain'
        elif any(e.get('stage') == 'tracking_ended' for e in evidence):
            row['status'] = CENSORED
        else:
            row['status'] = 'still_tracking'
        rows.append(row)
    return rows


def percentile(lags, censored, fraction):
    """Nearest-rank percentile with censored samples counted as +infinity."""
    total = len(lags) + censored
    if not total:
        return None
    rank = max(0, math.ceil(fraction * total) - 1)
    ordered = sorted(lags)
    return ordered[rank] if rank < len(ordered) else math.inf


def summarize(rows, ttl_seconds=120.0):
    measured = [r for r in rows if r['status'] in ('closed', CLOSED_AT_DECISION)]
    censored = sum(r['status'] == CENSORED for r in rows)
    lags = [r['lag_ms'] for r in measured]
    eligible = len(lags) + censored
    bins = [0] * (len(BIN_EDGES_MS) + 1)
    for lag in lags:
        index = next((i for i, edge in enumerate(BIN_EDGES_MS) if lag < edge), len(BIN_EDGES_MS))
        bins[index] += 1
    status_counts = defaultdict(int)
    for row in rows:
        status_counts[row['status']] += 1
    source = [r['source_lag_ms'] for r in measured if r['source_lag_ms'] is not None]
    return {
        'signals': len(rows),
        'eligible': eligible,
        'status_counts': dict(sorted(status_counts.items())),
        'closed_at_decision': status_counts[CLOSED_AT_DECISION],
        'censored_after_ttl': censored,
        'ttl_seconds': ttl_seconds,
        'percentiles_ms': {name: percentile(lags, censored, fraction)
                           for name, fraction in (('p10', .1), ('p25', .25), ('p50', .5),
                                                  ('p75', .75), ('p90', .9), ('p95', .95))},
        'source_lag_p50_ms': percentile(source, 0, .5),
        'bins': [{'upper_ms': edge, 'count': count} for edge, count in
                 zip(list(BIN_EDGES_MS) + [None], bins)],
    }


def build_lag_report(signals, events, milestone='gap_closed', ttl_seconds=120.0, group_by='series'):
    rows = classify_signals(signals, events, milestone)
    groups = defaultdict(list)
    for row in rows:
        groups[row[group_by] or 'unknown'].append(row)
    return {
        'milestone': milestone,
        'basis': 'local alert receipt -> first Kalshi book update reaching the milestone',
        'overall': summarize(rows, ttl_seconds),
        'groups': {key: summarize(value, ttl_seconds) for key, value in sorted(groups.items())},
        'rows': rows,
    }


def _label(upper, previous):
    def fmt(ms):
        return f'{ms / 1000:g}s' if ms >= 1000 else f'{ms}ms'
    if upper is None:
        return f'>= {fmt(previous)}'
    return f'{fmt(previous) if previous else "0"}-{fmt(upper)}'


def _fmt_ms(value, ttl_seconds):
    if value is None:
        return 'n/a'
    if value == math.inf:
        return f'> {ttl_seconds:g}s'
    return f'{value / 1000:.2f}s' if value >= 1000 else f'{value:.0f}ms'


def render_text(summary, title, width=40):
    lines = [f'== {title} ==',
             f"signals {summary['signals']}  eligible {summary['eligible']}  "
             f"censored(>{summary['ttl_seconds']:g}s) {summary['censored_after_ttl']}  "
             f"closed before decision finished {summary['closed_at_decision']}",
             f"statuses: {summary['status_counts']}"]
    if not summary['eligible']:
        return '\n'.join(lines + ['(no measurable signals)'])
    counts = [b['count'] for b in summary['bins']] + [summary['censored_after_ttl']]
    peak = max(counts) or 1
    previous = 0
    for bucket in summary['bins']:
        lines.append(_bar(_label(bucket['upper_ms'], previous), bucket['count'],
                          summary['eligible'], peak, width))
        previous = bucket['upper_ms'] or previous
    lines.append(_bar(f"open > {summary['ttl_seconds']:g}s", summary['censored_after_ttl'],
                      summary['eligible'], peak, width))
    ttl = summary['ttl_seconds']
    lines.append('  '.join(f'{name} {_fmt_ms(value, ttl)}'
                           for name, value in summary['percentiles_ms'].items()))
    if summary['source_lag_p50_ms'] is not None:
        lines.append(f"Pinnacle source -> milestone p50 (wall clock, approx) "
                     f"{_fmt_ms(summary['source_lag_p50_ms'], ttl)}")
    return '\n'.join(lines)


def _bar(label, count, total, peak, width):
    share = count / total if total else 0
    return f'{label:>13} | {"#" * round(width * count / peak):<{width}} {count:>5} ({share:6.1%})'


def _json_safe(value):
    """Censored percentiles are infinite; JSON has no infinity."""
    if isinstance(value, dict):
        return {key: _json_safe(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_json_safe(item) for item in value]
    return 'censored' if value == math.inf else value


async def _load(args):
    from src.storage import TransactionalLedger

    ledger = TransactionalLedger(args.database_url)
    try:
        return await ledger.latency_evidence(limit_signals=args.limit_signals, run_id=args.run_id)
    finally:
        await ledger.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--database-url', required=True)
    parser.add_argument('--run-id')
    parser.add_argument('--limit-signals', type=int, default=10000)
    parser.add_argument('--milestone', choices=MILESTONES, default='gap_closed')
    parser.add_argument('--group-by', choices=('series', 'mode', 'run_id', 'ticker'),
                        default='series')
    parser.add_argument('--ttl-seconds', type=float, default=120.0,
                        help='LatencyTracker signal lifetime used for censoring labels')
    parser.add_argument('--min-group-signals', type=int, default=5,
                        help='Hide groups with fewer eligible signals in the text output')
    parser.add_argument('--json', help='Write the full report (with per-signal rows) here')
    parser.add_argument('--csv', help='Write per-signal rows here')
    args = parser.parse_args(argv)

    try:
        signals, events = asyncio.run(_load(args))
    except Exception as error:
        if 'no such table' not in str(error):
            raise
        parser.exit(2, 'This ledger has no latency tables; run scripts/migrate.py '
                       'on it first (older databases predate them).\n')
    if not signals:
        parser.exit(1, 'No latency signals recorded. Collect some with '
                       'OPERATING_MODE=shadow first; only candidates that pass every '
                       'entry check are recorded.\n')
    report = build_lag_report(signals, events, args.milestone, args.ttl_seconds, args.group_by)

    print(f"Kalshi lag after Pinnacle alerts: milestone={args.milestone} "
          f"({report['basis']})\n")
    print(render_text(report['overall'], 'all signals'))
    for name, summary in report['groups'].items():
        if summary['eligible'] >= args.min_group_signals:
            print()
            print(render_text(summary, f'{args.group_by}={name}'))

    if args.json:
        Path(args.json).write_text(json.dumps(_json_safe(report), indent=2, default=str) + '\n',
                                   encoding='utf-8')
    if args.csv and report['rows']:
        with open(args.csv, 'w', newline='', encoding='utf-8') as handle:
            writer = csv.DictWriter(handle, fieldnames=list(report['rows'][0]))
            writer.writeheader()
            writer.writerows(report['rows'])


if __name__ == '__main__':
    main()
