"""Compare saved status snapshots or latency reports; no clients, .env or network."""
import argparse
import json
import math
from pathlib import Path


def summarize(document):
    latency = document.get('latency_timing') or document
    if not isinstance(latency, dict):
        raise ValueError('Expected a status snapshot or latency report object')
    stages = dict(latency.get('latency_ms') or {})
    for name, values in (document.get('runtime_timing') or {}).items():
        stages[f'runtime.{name}'] = values
    for name, values in (document.get('admission_timing') or {}).items():
        if isinstance(values, dict):
            stages[f'admission.{name}'] = values
    if not stages:
        raise ValueError('No latency measurements found in input')
    return {
        'stages_ms': stages,
        'outcomes': latency.get('outcomes'),
        'observed_order_fill_rate': latency.get('observed_order_fill_rate'),
        'submitted_orders': latency.get('submitted_orders'),
        'signal_count': latency.get('signal_count'),
        'incomplete_signals': latency.get('incomplete_signals'),
        'depth_pulled_signals': latency.get('depth_pulled_signals'),
        'clock_skew_samples': latency.get('clock_skew_samples'),
        'clock_basis': latency.get('clock_basis'),
        'run_ids': document.get('run_ids'), 'modes': document.get('modes'),
        'diagnostic_logging': document.get('diagnostic_logging'),
        'benchmark_context': document.get('benchmark_context'),
        'venues': latency.get('venues'),
        'betfair_cohorts': latency.get('betfair_cohorts'),
        'execution_quality': document.get('execution_quality'),
        'realized_returns': document.get('realized_returns'),
    }


def compare(baseline, candidate):
    baseline, candidate = summarize(baseline), summarize(candidate)
    deltas = {}
    for stage in sorted(baseline['stages_ms'].keys() | candidate['stages_ms'].keys()):
        before, after = baseline['stages_ms'].get(stage, {}), candidate['stages_ms'].get(stage, {})
        values = {}
        for percentile in ('p50', 'p95', 'p99'):
            a, b = before.get(percentile), after.get(percentile)
            usable = (before.get('samples', 0) > 0 and after.get('samples', 0) > 0
                      and all(isinstance(v, (int, float)) and not isinstance(v, bool)
                              and math.isfinite(v) for v in (a, b)))
            values[percentile] = b - a if usable else None
        deltas[stage] = values
    return {
        'baseline': baseline, 'candidate': candidate, 'candidate_minus_baseline_ms': deltas,
        'interpretation': ('Negative deltas mean lower measured latency, not proven improvement. '
                           'Match traffic, sports, operating mode, clock synchronization and sample '
                           'windows; inspect fill outcomes and incomplete evidence. Do not sum percentiles.'),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('baseline', type=Path)
    parser.add_argument('candidate', type=Path)
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    try:
        result = compare(json.loads(args.baseline.read_text(encoding='utf-8-sig')),
                         json.loads(args.candidate.read_text(encoding='utf-8-sig')))
    except (ValueError, TypeError, AttributeError) as error:
        parser.error(str(error))
    encoded = json.dumps(result, indent=2, allow_nan=False) + '\n'
    if args.output:
        args.output.write_text(encoded, encoding='utf-8')
    else:
        print(encoded, end='')


if __name__ == '__main__':
    main()
