"""Kalshi lag histogram: censoring, clock checks, grouping, and output."""

import json
import math

import pytest

from scripts import lag_histogram as lag


def clock(ms):
    return {'monotonic_ns': int(ms * 1e6), 'wall_time': 1000 + ms / 1000}


def signal(signal_id, ticker='KXMLBGAME-26OCT02NYYBOS-NYY', received=0, decided=5,
           clock_session_id='process', **extra):
    return {'signal_id': signal_id, 'context': {
        'signal_id': signal_id, 'ticker': ticker, 'run_id': 'run', 'mode': 'shadow',
        'clock_session_id': clock_session_id, 'received': clock(received),
        'decision_completed': clock(decided), 'source_updated_at': 999.9,
        'fair_probability': .6, 'approved_entry_price_cents': 50, **extra}}


def event(signal_id, stage, at=None, event_id=None, **details):
    row = {'event_id': event_id or f'{signal_id}:{stage}:{at}', 'signal_id': signal_id,
           'stage': stage, 'clock_session_id': 'process', **details}
    if at is not None:
        row['boundary'] = clock(at)
    return {'details': row}


def statuses(rows):
    return {row['signal_id']: row['status'] for row in rows}


def test_classifies_closed_censored_uncertain_and_tracking():
    signals = [signal('closed'), signal('early'), signal('open'), signal('bad'), signal('live')]
    events = [
        event('closed', 'gap_closed', 750), event('closed', 'gap_closed', 900),
        event('early', 'gap_closed', 3),
        event('open', 'tracking_ended', reason='ttl_expired'),
        event('bad', 'book_timeline_uncertain', reason='stream_disconnected'),
        event('bad', 'tracking_ended', reason='ttl_expired'),
    ]
    rows = lag.classify_signals(signals, events)
    assert statuses(rows) == {'closed': 'closed', 'early': 'closed_at_decision',
                              'open': 'censored', 'bad': 'uncertain', 'live': 'still_tracking'}
    closed = next(r for r in rows if r['signal_id'] == 'closed')
    assert closed['lag_ms'] == 750
    assert closed['series'] == 'KXMLBGAME'
    assert closed['source_lag_ms'] == pytest.approx(850)


def test_milestone_from_another_process_clock_is_not_compared():
    rows = lag.classify_signals([signal('s', clock_session_id='old')],
                                [event('s', 'gap_closed', 100)])
    assert rows[0]['status'] == 'still_tracking'
    assert rows[0]['lag_ms'] is None


def test_missing_receipt_clock_is_reported_not_guessed():
    sig = signal('s')
    sig['context']['received'] = {'monotonic_ns': None, 'wall_time': None}
    rows = lag.classify_signals([sig], [event('s', 'gap_closed', 100)])
    assert rows[0]['status'] == 'no_receipt_clock'


def test_duplicate_events_and_converged_milestone():
    events = [event('s', 'converged', 2_000, event_id='x'),
              event('s', 'converged', 50, event_id='x'),
              event('s', 'gap_closed', 10)]
    rows = lag.classify_signals([signal('s')], events, milestone='converged')
    assert rows[0]['lag_ms'] == 2_000
    with pytest.raises(ValueError):
        lag.classify_signals([], [], milestone='filled')


def test_percentiles_count_censored_signals_as_longer_than_ttl():
    assert lag.percentile([100, 200], 2, .5) == 200
    assert lag.percentile([100, 200], 2, .75) == math.inf
    assert lag.percentile([], 0, .5) is None


def test_report_bins_groups_and_renders():
    signals = [signal('a'), signal('b'), signal('c', ticker='KXNBAGAME-X-Y'), signal('d')]
    events = [event('a', 'gap_closed', 80), event('b', 'gap_closed', 4_000),
              event('c', 'gap_closed', 200_000),
              event('d', 'tracking_ended', reason='ttl_expired')]
    report = lag.build_lag_report(signals, events)
    overall = report['overall']
    assert overall['eligible'] == 4
    counts = {bucket['upper_ms']: bucket['count'] for bucket in overall['bins']}
    assert counts[100] == 1 and counts[5_000] == 1 and counts[None] == 1
    assert set(report['groups']) == {'KXMLBGAME', 'KXNBAGAME'}
    text = lag.render_text(overall, 'all')
    assert 'open > 120s' in text and 'p95 > 120s' in text
    assert 'no measurable' in lag.render_text(lag.summarize([]), 'empty')


def test_main_writes_json_and_csv(tmp_path, monkeypatch, capsys):
    data = ([signal('a'), signal('b')],
            [event('a', 'gap_closed', 300), event('b', 'tracking_ended', reason='ttl_expired')])

    async def fake_load(args):
        assert args.run_id == 'run'
        return data

    monkeypatch.setattr(lag, '_load', fake_load)
    out_json, out_csv = tmp_path / 'lag.json', tmp_path / 'lag.csv'
    lag.main(['--database-url', 'sqlite+aiosqlite:///unused.db', '--run-id', 'run',
              '--min-group-signals', '1', '--json', str(out_json), '--csv', str(out_csv)])
    printed = capsys.readouterr().out
    assert 'series=KXMLBGAME' in printed
    saved = json.loads(out_json.read_text(encoding='utf-8'))
    assert saved['overall']['percentiles_ms']['p95'] == 'censored'
    assert out_csv.read_text(encoding='utf-8').startswith('signal_id,')


@pytest.mark.parametrize('result,code,message', [
    (([], []), 1, 'No latency signals'),
    (RuntimeError('(sqlite3.OperationalError) no such table: latency_signals'), 2, 'migrate.py'),
])
def test_main_explains_empty_or_old_ledgers(monkeypatch, capsys, result, code, message):
    async def fake_load(args):
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr(lag, '_load', fake_load)
    with pytest.raises(SystemExit) as exited:
        lag.main(['--database-url', 'sqlite+aiosqlite:///unused.db'])
    assert exited.value.code == code
    assert message in capsys.readouterr().err


def test_main_reraises_unrelated_errors(monkeypatch):
    async def fake_load(args):
        raise RuntimeError('disk I/O error')

    monkeypatch.setattr(lag, '_load', fake_load)
    with pytest.raises(RuntimeError):
        lag.main(['--database-url', 'sqlite+aiosqlite:///unused.db'])
