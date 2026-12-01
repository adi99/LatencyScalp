import json
import sqlite3
from types import SimpleNamespace
import time

import pytest

from src.dashboard.opportunities import detail, listing
from src.dashboard.analytics import filters
from src.dashboard.queries import LedgerReader
from src.dashboard.exposure import exit_evidence
from datetime import datetime, timezone
from src.dashboard.opportunities import build_timeline, epoch


@pytest.fixture
def evidence(tmp_path):
    path = tmp_path / 'evidence.db'
    with sqlite3.connect(path) as db:
        db.executescript('''
        CREATE TABLE latency_signals(signal_id TEXT, context TEXT, created_at TEXT);
        CREATE TABLE latency_observations(sequence INTEGER PRIMARY KEY, signal_id TEXT, details TEXT);
        CREATE TABLE orders(client_order_id TEXT, action TEXT, status TEXT, quantity REAL, filled_quantity REAL, price_cents REAL, details TEXT, updated_at TEXT);
        CREATE TABLE fills(exchange_fill_id TEXT, client_order_id TEXT, action TEXT, processed_at TEXT, size REAL, price_cents REAL, fee REAL);
        CREATE TABLE trade_records(exchange_fill_id TEXT, details TEXT);
        CREATE TABLE strategy_decisions(decision_id TEXT, decision TEXT, reason TEXT);
        CREATE TABLE captured_events(sequence INTEGER PRIMARY KEY, event_type TEXT, wall_time TEXT, payload TEXT NOT NULL DEFAULT '{}', normalized TEXT);
        ''')
        context = {'signal_id': 's1', 'ticker': 'KX-123', 'mode': 'live', 'sport': 'basketball', 'clock_session_id': 'c1',
                   'received': {'wall_time': 100, 'monotonic_ns': 1000000000}, 'source_updated_at': 99,
                   'decision_completed': {'wall_time': 101, 'monotonic_ns': 2000000000},
                   'fair_probability': .7, 'decision_book': {'bid': 51, 'ask': 52}, 'approved_entry_price_cents': 52}
        db.execute('INSERT INTO latency_signals VALUES(?,?,?)', ('s1', json.dumps(context), '2026-10-17T00:00:00'))
        for oid, action, sid in [('buy1', 'buy', 's1'), ('sell1', 'sell', 's1'), ('other', 'sell', 'different')]:
            data = {'execution_context': {'latency_signal': {'signal_id': sid}, 'execution_value': {'expected_net_dollars': 2, 'conditional_net_dollars': 4}}, 'secret': 'DO-NOT-EXPOSE'}
            db.execute('INSERT INTO orders VALUES(?,?,?,?,?,?,?,?)', (oid, action, 'filled', 10, 10, 52, json.dumps(data), '2026-10-17T00:00:00'))
            db.execute('INSERT INTO fills VALUES(?,?,?,?,?,?,?)', ('fill-' + oid, oid, action, '2026-10-17T00:00:00', 10, 60, .1))
            db.execute('INSERT INTO trade_records VALUES(?,?)', ('fill-' + oid, json.dumps({'exit_accounting': {'net_pnl': '1.20', 'position_closed': False}})))
        db.execute('INSERT INTO strategy_decisions VALUES(?,?,?)', ('buy1:entry-skipped', 'rejected', 'stale_pinnacle_signal'))
        event = {'event_id': 'e1', 'signal_id': 's1', 'clock_session_id': 'c1', 'stage': 'order_queued', 'client_order_id': 'buy1', 'observed': {'wall_time': 102, 'monotonic_ns': 3000000000}}
        db.execute('INSERT INTO latency_observations(signal_id,details) VALUES(?,?)', ('s1', json.dumps(event)))
        db.execute('INSERT INTO captured_events(sequence,event_type,wall_time,normalized) VALUES(?,?,?,?)', (1, 'strategy_evaluation', '2026-10-17T00:01:00', json.dumps({'ticker': 'KX-123', 'decision': 'rejected', 'reason': 'edge_small', 'fair_probability_yes': .6, 'kalshi_yes_bid_cents': 50, 'kalshi_yes_ask_cents': 52})))
    return LedgerReader(path)


def test_explicit_links_only_and_missing_stages(evidence):
    before = evidence.path.read_bytes()
    result = detail(evidence, 'signal:s1')
    assert {o['id'] for o in result['orders']} == {'buy1', 'sell1'}
    assert {f['id'] for f in result['fills']} == {'fill-buy1', 'fill-sell1'}
    assert result['realized_pnl'] == '1.20'
    stages = {s['label']: s['time'] for s in result['stages']}
    assert stages['Order queued'] == 102
    assert stages['Market matched'] is None
    assert stages['Order sent'] is None  # filled order is not a send timestamp
    assert stages['Fill received'] is None  # ledger time is not receipt time
    assert stages['Position exited'] is None  # partial exit is not closure
    assert result['source_age_ms'] == 1000
    assert 'stale_pinnacle_signal' in result['reasons']
    assert 'DO-NOT-EXPOSE' not in json.dumps(result)
    assert evidence.path.read_bytes() == before


def test_captured_rejections_prices_and_filters(evidence):
    result = detail(evidence, 'evaluation:1')
    assert result['fair_probability'] == .6
    assert result['decision_book'] == {'bid': 50, 'ask': 52}
    assert result['reasons'] == ['edge_small']
    assert result['orders'] == [] and result['realized_pnl'] is None
    f = filters({'start': '2026-10-17', 'end': '2026-10-17'})
    assert len(listing(evidence, f)['items']) == 2
    assert len(listing(evidence, {**f, 'mode': 'live'})['items']) == 1
    assert listing(evidence, {**f, 'sport': 'soccer'})['items'] == []
    assert detail(evidence, 'signal:missing') is None
    with pytest.raises(ValueError): listing(evidence, f, -1)


def test_missing_exit_link_and_clock_skew_are_not_reconstructed(evidence):
    with sqlite3.connect(evidence.path) as db:
        db.execute("DELETE FROM orders WHERE action='sell'")
        context = json.loads(db.execute('SELECT context FROM latency_signals').fetchone()[0])
        context['source_updated_at'] = 110
        db.execute('UPDATE latency_signals SET context=?', (json.dumps(context),))
    result = detail(evidence, 'signal:s1')
    assert result['realized_pnl'] is None
    assert result['source_age_ms'] is None and 'Clock skew' in result['source_age_note']
    assert all(f['action'] == 'buy' for f in result['fills'])


def test_exit_states_require_explicit_current_evidence():
    position = {'ticker': 'KX-1', 'side': 'yes'}
    monitor = SimpleNamespace(position_targets={'KX-1:yes': {}}, pending_exit_orders={}, maker_exit_orders={}, maker_cancel_requested=set())
    assert exit_evidence(monitor, position, [])['exit_state'] == 'Monitoring'
    monitor._dashboard_exit_checks = {'KX-1:yes': {'reason': 'exit_liquidity_empty', 'observed_at': time.time()}}
    assert exit_evidence(monitor, position, [])['exit_state'] == 'Waiting for liquidity'
    monitor._dashboard_exit_checks['KX-1:yes']['observed_at'] = 0
    assert exit_evidence(monitor, position, [])['exit_state'] == 'Monitoring'
    monitor.pending_exit_orders = {'KX-1:yes': ('o', time.time())}
    monitor.maker_exit_orders = {'KX-1:yes': 'o'}
    order = {**position, 'client_order_id': 'o', 'status': 'resting', 'filled_size': 0, 'submission_uncertain': True}
    assert exit_evidence(monitor, position, [order]) == {'exit_state': 'Maker sell resting', 'uncertain_orders': 1}
    order['filled_size'] = 2
    assert exit_evidence(monitor, position, [order])['exit_state'] == 'Partial exit'
    monitor.maker_cancel_requested.add('o')
    assert exit_evidence(monitor, position, [order])['exit_state'] == 'Cancel pending'


@pytest.mark.parametrize('matched,time_shown,note', [
    ({'wall_time': 100.5, 'source': 'pending_alert'}, 100.5, None),
    ({'wall_time': None, 'source': 'cached_mapping'}, None, 'Matched before the alert (cached mapping)'),
])
def test_market_matched_stage_uses_recorded_match_evidence(evidence, matched, time_shown, note):
    with sqlite3.connect(evidence.path) as db:
        context = json.loads(db.execute('SELECT context FROM latency_signals').fetchone()[0])
        db.execute('UPDATE latency_signals SET context=?', (json.dumps({**context, 'market_matched': matched}),))
    stage = next(s for s in detail(evidence, 'signal:s1')['stages'] if s['label'] == 'Market matched')
    assert stage['time'] == time_shown and stage['note'] == note


# --- Signal timeline -----------------------------------------------------------


def test_epoch_reads_wall_times_and_iso_strings():
    assert epoch(1_700_000_000.5) == 1_700_000_000.5
    assert epoch("2026-11-25T12:00:00Z") == datetime(2026, 11, 25, 12, tzinfo=timezone.utc).timestamp()
    assert epoch(None) is epoch(True) is epoch("nope") is epoch(float("nan")) is None


def test_the_timeline_puts_pinnacle_stages_quotes_and_milestones_on_one_axis():
    t0 = 1_700_000_000.0
    context = {'fair_probability': 0.65, 'approved_entry_price_cents': 52,
               'receipt_book': {'bid': 50, 'ask': 52, 'observed': {'wall_time': t0 + 0.02}},
               'decision_book': {'bid': 50, 'ask': 52}, 'decision_completed': {'wall_time': t0 + 0.03}}
    events = [{'stage': 'book_quote', 'bid': 51, 'ask': 53, 'boundary': {'wall_time': t0 + 0.4}},
              {'stage': 'gap_closed', 'ask': 60, 'boundary': {'wall_time': t0 + 1.2}},
              {'stage': 'competing_trade', 'price_cents': 52, 'boundary': {'wall_time': t0 + 0.2}},
              {'stage': 'order_queued', 'observed': {'wall_time': t0 + 0.05}}]
    stages = [('Alert received', t0 + 0.01), ('Market matched', None), ('Order sent', t0 + 0.25),
              ('Position exited', '2023-11-14T22:14:20+00:00')]
    fills_ = [{'action': 'buy', 'quantity': '10', 'price': '52', 'time': '2023-11-14T22:13:20.300000+00:00'}]
    timeline = build_timeline(context, events, stages, t0, fills_)

    labels = [s['label'] for s in timeline['stages']]
    assert labels == ['Pinnacle moved', 'Alert received', 'Order sent', 'Bought 10 at 52¢', 'Position exited']
    assert timeline['stages'][0]['cross_clock'] is True
    assert [(q['bid'], q['ask']) for q in timeline['quotes']] == [(50, 52), (50, 52), (51, 53)]
    assert [m['label'] for m in timeline['markers']] == ['Someone else traded', 'Edge gone on Kalshi']
    assert timeline['markers'][1]['price'] == 60
    assert (timeline['fair_cents'], timeline['entry_price_cents'], timeline['start']) == (65, 52, t0)


def test_a_signal_without_times_has_an_empty_timeline():
    timeline = build_timeline({}, [], [('Alert received', None)], None, [])
    assert timeline['stages'] == [] and timeline['start'] is None and timeline['fair_cents'] is None
