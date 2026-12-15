"""Analytics reports: markout curves and the opportunity funnel."""

from datetime import datetime, timezone
from types import SimpleNamespace
import json
import sqlite3
import time

from aiohttp.test_utils import TestClient, TestServer
from sqlalchemy import insert
import pytest
import pytest_asyncio

from src.dashboard import analytics
from src.dashboard.analytics import filters
from src.dashboard.exposure import exit_evidence
from src.dashboard.operations import Journal
from src.dashboard.opportunities import detail, listing, build_timeline, epoch
from src.dashboard.preferences import Preferences
from src.dashboard.queries import LedgerReader
from src.dashboard.server import create_app
from src.storage.ledger import TransactionalLedger, fills, orders, strategy_decisions, trade_records
from src.strategy.latency_report import build_latency_report
from tests.dashboard.queries_helpers import reader


# --- Markouts ---------------------------------------------------------------


def _sample(fill, horizon, value, *, action="buy", sport="basketball", age=0.5, mode="shadow", after=None):
    details = {"run_id": "run", "mode": mode, "ticker": "T", "horizon_ms": horizon, "markout_cents": value,
               "adverse": value < 0, "fill_id": fill, "sport": sport, "action": action, "quantity": 1,
               "reference_age_seconds": age, "after_entry_fee_cents": after}
    return {"sample_id": f"markout:{fill}:{horizon}", "run_id": "run", "kind": "markout",
            "details": {k: v for k, v in details.items() if v is not None or k == "after_entry_fee_cents"}}


@pytest_asyncio.fixture
async def markout_reader(tmp_path):
    path = tmp_path / "markouts.db"
    ledger = TransactionalLedger("sqlite+aiosqlite:///" + path.as_posix())
    await ledger.initialize()
    samples = []
    for horizon in (100, 1000, 5000, 30000):
        # Fresh basketball entries gained; a stale hockey entry lost.
        samples += [_sample("b1", horizon, 2.0, after=0.25), _sample("b2", horizon, 4.0, after=2.25),
                    _sample("h1", horizon, -3.0, sport="ice_hockey", age=7.0),
                    _sample("x1", horizon, 1.0, action="sell"),
                    _sample("live1", horizon, 9.0, mode="live")]
    # Recorded before the side was stored: counted, never guessed.
    legacy = {"sample_id": "markout:old:1000", "run_id": "run", "kind": "markout",
              "details": {"run_id": "run", "mode": "shadow", "ticker": "T", "horizon_ms": 1000, "markout_cents": 5.0}}
    await ledger.record_execution_samples([*samples, legacy,
        {"sample_id": "ack:1", "run_id": "run", "kind": "ack", "details": {"mode": "shadow", "latency_ms": 20}}])
    await ledger.close()
    return LedgerReader(path)


def _report(markout_reader, **query):
    day = datetime.now(timezone.utc).date().isoformat()
    return analytics.report(markout_reader, analytics.filters({"start": day, "end": day, **query}))["markouts"]


def test_entry_markouts_are_averaged_by_horizon_and_split_by_sport_and_price_age(markout_reader):
    report = _report(markout_reader, mode="shadow")
    entries = {p["horizon_ms"]: p for p in report["entries"]["horizons"]}
    assert report["entries"]["fills"] == 3 and entries[1000]["samples"] == 3
    assert entries[1000]["mean_cents"] == 1.0 and entries[1000]["median_cents"] == 2.0
    assert entries[1000]["adverse_share"] == pytest.approx(1 / 3, abs=1e-4)
    assert entries[1000]["mean_after_entry_fee_cents"] == 1.25  # only fills with a known fee

    by_sport = {row["sport"]: row for row in report["by_sport"]}
    assert [row["sport"] for row in report["by_sport"]] == ["basketball", "ice_hockey"]
    assert by_sport["basketball"]["horizons"][1]["mean_cents"] == 3.0
    assert by_sport["ice_hockey"]["horizons"][1]["mean_cents"] == -3.0

    assert [row["bucket"] for row in report["by_reference_age"]] == ["Under 1 s", "5–15 s"]
    assert report["by_reference_age"][1]["horizons"][0]["mean_cents"] == -3.0

    assert report["exits"]["fills"] == 1 and report["exits"]["horizons"][2]["mean_cents"] == 1.0
    assert report["unclassified_samples"] == 1


def test_mode_and_sport_filters_apply_to_markouts(markout_reader):
    assert _report(markout_reader, mode="live")["entries"]["horizons"][1]["mean_cents"] == 9.0
    hockey = _report(markout_reader, mode="all", sport="ice_hockey")
    assert hockey["entries"]["fills"] == 1 and hockey["exits"] is None


def test_no_samples_or_no_samples_table_is_reported_as_such(markout_reader, tmp_path):
    empty = _report(markout_reader, mode="replay")
    assert empty["entries"] is None and empty["by_sport"] == [] and empty["unclassified_samples"] == 0

    import sqlite3
    bare = tmp_path / "bare.db"
    sqlite3.connect(bare).close()
    assert analytics.markouts(sqlite3.connect(bare), analytics.filters({}), set()) is None


def test_too_many_samples_returns_a_note(markout_reader, monkeypatch):
    monkeypatch.setattr(analytics, "MARKOUT_LIMIT", 3)
    assert "Narrow" in _report(markout_reader)["note"]


# --- Opportunity funnel ----------------------------------------------------


def _evaluation(i, decision, reason=None, **extra):
    data = {'decision': decision, 'reason': reason, 'operating_mode': 'shadow', 'sport': 'basketball', **extra}
    return dict(capture_session_id='s', event_id=f'e{i}', event_type='strategy_evaluation', source='strategy',
                payload=data, normalized=data, config_version='v', code_commit_sha='c',
                wall_time=datetime.now(timezone.utc), monotonic_ns=i)


@pytest_asyncio.fixture
async def funnel_reader(tmp_path):
    path = tmp_path / 'funnel.db'
    ledger = TransactionalLedger('sqlite+aiosqlite:///' + path.as_posix())
    await ledger.initialize()
    now = datetime.now(timezone.utc)
    rows, i = [], 0
    plan = ([('rejected', 'market_not_in_index', {})] * 2
            + [('rejected', 'edge_below_threshold', {'yes_fee_adjusted_edge': 0.01, 'minimum_edge': 0.05})] * 5
            + [('rejected', 'edge_below_threshold', {'yes_fee_adjusted_edge': 0.04, 'minimum_edge': 0.05,
                                                     'ticker': 'KXNBAGAME-A', 'team_name': 'Home',
                                                     'fair_probability_yes': 0.6, 'kalshi_yes_ask_cents': 55})] * 2
            + [('candidate', None, {})] * 10
            + [('rejected', 'contract_rules_unverified', {})] * 3
            + [('rejected', 'current_price_unverified', {})] * 2
            + [('rejected', 'Liquidity check failed: depth', {})]
            + [('rejected', 'something_new', {})]
            + [('rejected', 'score_below_threshold', {})])
    for decision, reason, extra in plan:
        i += 1
        rows.append(_evaluation(i, decision, reason, **extra))
    # Through the engine's own write path, which stores an identical
    # normalized copy as {} (the dashboard must read it from payload).
    assert await ledger.append_captured_events(rows) == len(rows)
    async with ledger.engine.begin() as connection:
        await connection.execute(insert(strategy_decisions).values(
            decision_id='o1:entry-skipped', decision='rejected', reason='stale_pinnacle_signal', created_at=now,
            details={'stage': 'submission', 'operating_mode': 'shadow', 'sport': 'basketball'}))
        for n, filled in ((1, 10), (2, 0)):
            await connection.execute(insert(orders).values(
                client_order_id=f'b{n}', ticker='KXNBAGAME-A', side='yes', action='buy', price_cents=52, quantity=10,
                filled_quantity=filled, fees=0, status='filled' if filled else 'canceled', updated_at=now,
                details={'operating_mode': 'shadow', 'execution_context': {'sport': 'basketball'}}))
        for fill_id, pnl in (('x1', '0.80'), ('x2', '-0.40')):
            await connection.execute(insert(fills).values(
                exchange_fill_id=fill_id, event_id='e' + fill_id, client_order_id='s' + fill_id, ticker='KXNBAGAME-A',
                side='yes', action='sell', size=5, price_cents=55, fee=.1, raw_payload={}, processed_at=now))
            await connection.execute(insert(trade_records).values(exchange_fill_id=fill_id, created_at=now, details={
                'operating_mode': 'shadow', 'sport': 'basketball',
                'exit_accounting': {'net_pnl': pnl, 'position_closed': True, 'reason': 'convergence'}}))
    await ledger.close()
    return LedgerReader(path)


def _funnel(funnel_reader, **query):
    day = datetime.now(timezone.utc).date().isoformat()
    return analytics.report(funnel_reader, analytics.filters({'start': day, 'end': day, **query}))['funnel']


def test_the_funnel_counts_survivors_and_reasons_step_by_step(funnel_reader):
    funnel = _funnel(funnel_reader)
    assert funnel['evaluated'] == 19  # 2 without market data + 7 below the edge + 10 candidates
    steps = {s['key']: s for s in funnel['steps']}
    assert [s['key'] for s in funnel['steps']] == ['matching', 'market_data', 'edge', 'signal', 'verification',
                                                   'sizing', 'scoring', 'flush', 'other', 'submission']
    # Nothing in this ledger was stopped before evaluation.
    assert (steps['matching']['passed'], steps['matching']['stopped']) == (19, 0)
    assert (steps['market_data']['passed'], steps['market_data']['stopped']) == (17, 2)
    assert (steps['edge']['passed'], steps['edge']['stopped']) == (10, 7)
    assert (steps['signal']['passed'], steps['verification']['passed'], steps['sizing']['passed']) == (7, 5, 4)
    assert steps['other']['reasons'] == [{'reason': 'something_new', 'count': 1}]
    assert (steps['scoring']['passed'], steps['flush']['passed'], steps['other']['passed']) == (3, 3, 2)
    assert steps['submission']['passed'] == 0  # Legacy candidates and order rows do not prove a final pass.
    assert steps['submission']['reasons'] == [{'reason': 'stale_pinnacle_signal', 'count': 1}]
    assert funnel['outcomes'] == {'orders_sent': 2, 'orders_filled': 1, 'exit_fills': 2, 'profitable_exit_fills': 1}


@pytest.mark.asyncio
async def test_executor_refusals_are_counted_once_at_the_final_step(tmp_path):
    """Hard-risk refusals from older builds carry no stage and still count;
    exit refusals never count; the flush's own record of the same refused
    entry (flush_order_not_admitted) is not counted a second time."""
    path = tmp_path / 'refusals.db'
    ledger = TransactionalLedger('sqlite+aiosqlite:///' + path.as_posix())
    await ledger.initialize()
    now = datetime.now(timezone.utc)
    rows = [_evaluation(i, 'candidate') for i in range(4)]
    rows += [_evaluation(10 + i, 'rejected', 'flush_order_not_admitted') for i in range(2)]
    await ledger.append_captured_events(rows)
    async with ledger.engine.begin() as connection:
        for decision_id, reason, details in (
                ('a:hard-risk-rejected', 'max_contracts_per_minute', {'ticker': 'T'}),  # older build: no stage
                ('b:hard-risk-rejected', 'max_contracts_per_minute', {'stage': 'submission', 'action': 'buy',
                                                                      'operating_mode': 'shadow'}),
                ('c:shutdown-rejected', 'shutdown_barrier', {'action': 'sell'})):  # an exit, not an entry
            await connection.execute(insert(strategy_decisions).values(
                decision_id=decision_id, decision='rejected', reason=reason, created_at=now, details=details))
    await ledger.close()
    funnel = _funnel(LedgerReader(path))
    steps = {s['key']: s for s in funnel['steps']}
    assert steps['flush']['stopped'] == 0
    assert steps['other']['passed'] == 4
    assert steps['submission']['stopped'] == 2
    assert steps['submission']['reasons'] == [{'reason': 'max_contracts_per_minute', 'count': 2}]


def test_evaluation_counts_need_no_sqlite_temporary_storage(funnel_reader, monkeypatch):
    """The hosted /tmp is a 128 MB tmpfs. A GROUP BY or DISTINCT over weeks of
    captured evaluations sorts them into a temporary file there and failed with
    "database or disk is full", so these counts are made while streaming."""
    statements = []
    connect = funnel_reader.connect

    def traced():
        db = connect()
        db.set_trace_callback(statements.append)
        return db

    monkeypatch.setattr(funnel_reader, 'connect', traced)
    day = datetime.now(timezone.utc).date().isoformat()
    analytics.report(funnel_reader, analytics.filters({'start': day, 'end': day}))
    scans = [q for q in statements if 'captured_events' in q or 'strategy_decisions' in q]
    assert scans
    assert not [q for q in scans if 'GROUP BY' in q.upper() or 'DISTINCT' in q.upper()]


@pytest.mark.asyncio
async def test_final_passes_require_explicit_evidence_and_deduplicate_orders(tmp_path):
    path = tmp_path / 'final-checks.db'
    ledger = TransactionalLedger('sqlite+aiosqlite:///' + path.as_posix())
    await ledger.initialize()
    rows = [_evaluation(i, 'candidate') for i in range(95)]
    for i, client_id, sport in ((100, 'b1', 'basketball'), (101, 'b1', 'basketball'), (102, 's1', 'soccer')):
        rows.append({**_evaluation(i, None, client_order_id=client_id, sport=sport),
                     'event_type': 'entry_final_check_passed'})
    await ledger.append_captured_events(rows)
    await ledger.close()
    reader = LedgerReader(path)
    assert _funnel(reader)['steps'][-1]['passed'] == 2
    assert _funnel(reader, sport='basketball', mode='shadow')['steps'][-1]['passed'] == 1
    assert _funnel(reader, sport='soccer', mode='shadow')['steps'][-1]['passed'] == 1


def test_near_misses_are_edge_rejections_within_two_cents(funnel_reader):
    funnel = _funnel(funnel_reader)
    assert funnel['near_miss_count'] == 2 and len(funnel['near_misses']) == 2
    miss = funnel['near_misses'][0]
    assert (miss['team'], miss['net_edge_cents'], miss['minimum_edge_cents'], miss['fair_cents']) == ('Home', 4, 5, 60)


def test_reasons_map_to_steps_with_unknown_reasons_kept_visible():
    assert analytics.funnel_step('contract_rules_changed') == 'signal'
    assert analytics.funnel_step('stale_quote') == 'verification'
    assert analytics.funnel_step('Fee check failed: x') == 'sizing'
    assert analytics.funnel_step(None) == analytics.funnel_step('brand_new') == 'other'


def test_filters_apply_and_no_evaluations_means_no_funnel(funnel_reader):
    assert _funnel(funnel_reader, mode='live') is None
    assert _funnel(funnel_reader, sport='tennis') is None


@pytest.mark.asyncio
async def test_pending_matches_are_visible_in_funnel_but_not_entry_skips(tmp_path):
    path = tmp_path / 'pending-matches.db'
    ledger = TransactionalLedger('sqlite+aiosqlite:///' + path.as_posix())
    await ledger.initialize()
    await ledger.append_captured_events([
        _evaluation(1, 'rejected', 'match_pending'),  # legacy recording
        _evaluation(2, 'deferred', 'match_pending'),
        _evaluation(3, 'rejected', 'duplicate_listing'),
    ])
    await ledger.close()
    reader = LedgerReader(path)
    matching = _funnel(reader)['steps'][0]
    assert matching['reasons'] == [{'reason': 'match_pending', 'count': 2},
                                   {'reason': 'duplicate_listing', 'count': 1}]
    with sqlite3.connect(path) as db:
        assert analytics.skips(db, analytics.filters({}), {'captured_events'}) == [
            {'stage': 'evaluation', 'reason': 'duplicate_listing', 'count': 1}]


@pytest.mark.asyncio
async def test_engine_written_events_reach_verification_and_opportunities(tmp_path):
    """The engine stores normalized as {} when it equals payload; every view still reads it."""
    from src.dashboard import opportunities
    path = tmp_path / 'engine.db'
    ledger = TransactionalLedger('sqlite+aiosqlite:///' + path.as_posix())
    await ledger.initialize()
    check = {'operating_mode': 'shadow', 'sport': 'basketball', 'mode': 'enforce', 'stage': 'queued_entry',
             'reason': 'snapshot_confirmed', 'verified': True}
    await ledger.append_captured_events([
        _evaluation(1, 'rejected', 'edge_below_threshold', ticker='KXNBAGAME-A'),
        dict(_evaluation(2, 'rejected'), event_type='pinnodds_rest_verification', source='pinnodds',
             payload=check, normalized=check),
        _evaluation(3, 'rejected', 'current_price_unverified', ticker='KXNBAGAME-B',
                    price_evidence={'verified': False, 'failure': 'alert_too_old',
                                    'failure_evidence': {'alert_age_seconds': 1.25, 'limit_seconds': 1}}),
    ])
    await ledger.close()
    with sqlite3.connect(path) as db:
        assert {row[0] for row in db.execute('SELECT normalized FROM captured_events')} == {'{}'}
    reader = LedgerReader(path)
    day = datetime.now(timezone.utc).date().isoformat()
    report = analytics.report(reader, analytics.filters({'start': day, 'end': day, 'mode': 'shadow'}))
    assert [(row['reason'], row['verified'], row['count']) for row in report['verification']] == [
        ('snapshot_confirmed', True, 1)]
    steps = {step['key']: step for step in report['funnel']['steps']}
    assert steps['edge']['reasons'] == [{'reason': 'edge_below_threshold', 'count': 1}]
    listed = opportunities.listing(reader, analytics.filters({'start': day, 'end': day, 'mode': 'shadow'}))
    assert {(item['ticker'], item['mode'], item['reason']) for item in listed['items']} == {
        ('KXNBAGAME-A', 'shadow', 'edge_below_threshold'),
        ('KXNBAGAME-B', 'shadow', 'current_price_unverified')}
    rejected = next(item for item in listed['items'] if item['ticker'] == 'KXNBAGAME-B')
    evaluation = opportunities.detail(reader, rejected['id'])
    assert evaluation['price_verification_failure'] == 'alert_too_old'


# Dashboard competition

CLOCK = 'clock-a'


def _context(signal_id, sport, ticker='KXNBA-BOS-NYK'):
    return {'signal_id': signal_id, 'context': {
        'signal_id': signal_id, 'clock_session_id': CLOCK, 'fair_probability': .65,
        'intended_quantity': 10, 'approved_entry_price_cents': 54, 'ticker': ticker,
        'sport': sport, 'mode': 'replay',
        'received': {'wall_time': 1000.0, 'monotonic_ns': 1_000_000_000},
        'decision_completed': {'wall_time': 1000.01, 'monotonic_ns': 1_010_000_000},
    }}


def _event(signal_id, stage, ns, clock=CLOCK, **details):
    return {'event_id': f'{signal_id}-{stage}-{ns}', 'signal_id': signal_id, 'stage': stage,
            'clock_session_id': clock, 'observed': {'wall_time': 1000 + ns / 1e9, 'monotonic_ns': ns},
            **details}


def _trade(signal_id, ns, price=53, **details):
    return _event(signal_id, 'competing_trade', ns, price_cents=price, quantity=6.0,
                  boundary={'wall_time': 1000 + ns / 1e9, 'monotonic_ns': ns}, **details)


def _sent(signal_id, ns, order='order', filled=False):
    rows = [_event(signal_id, 'http_attempt_started', ns, client_order_id=f'{order}-{signal_id}', attempt=1)]
    if filled:
        rows.append(_event(signal_id, 'fill_processed', ns + 1, client_order_id=f'{order}-{signal_id}',
                           fill_id=f'fill-{signal_id}', quantity=10, price_cents=54,
                           received={'wall_time': 0, 'monotonic_ns': ns + 1}))
    return rows


def _build(signals, events):
    return analytics.competition(signals, events, build_latency_report(signals, events))


def test_rates_fill_comparison_sports_and_recent_trades():
    signals = [_context('a', 'Basketball'), _context('b', 'Basketball'),
               _context('c', 'Tennis', 'KXTENNIS-X'), _context('d', 'Tennis', 'KXTENNIS-Y')]
    events = [
        _trade('a', 1_200_000_000), _trade('a', 1_300_000_000, price=52),  # only the first counts
        *_sent('a', 1_400_000_000),                                        # beaten, unfilled
        *_sent('b', 1_100_000_000, filled=True),                           # clear, filled
        _trade('c', 1_500_000_000),                                        # never sent (shadow)
        *_sent('d', 1_100_000_000),                                        # clear, unfilled
    ]

    result = _build(signals, events)

    assert result['signal_count'] == 4 and result['competing_trade_signals'] == 2
    assert result['competing_trade_rate'] == .5
    assert result['alert_to_competing_trade_ms']['samples'] == 2
    assert result['beaten'] == {'orders': 1, 'filled': 0, 'fill_rate': 0.0}
    assert result['clear'] == {'orders': 2, 'filled': 1, 'fill_rate': .5}
    sports = {row['sport']: row for row in result['by_sport']}
    assert (sports['Basketball']['competed'], sports['Basketball']['rate']) == (1, .5)
    assert sports['Basketball']['after_alert_ms']['p50'] == 200.0
    assert sports['Tennis']['after_alert_ms']['p50'] == 500.0
    recent = {row['signal_id']: row for row in result['recent']}
    assert set(recent) == {'a', 'c'}
    assert recent['a']['price_cents'] == 53 and recent['a']['limit_cents'] == 54
    assert recent['a']['before_our_order'] is True and recent['a']['after_alert_ms'] == 200.0
    assert recent['c']['before_our_order'] is None
    assert [row['signal_id'] for row in result['recent']] == ['c', 'a']  # newest first


def test_cross_session_timing_and_no_signals_are_not_invented():
    signals = [_context('a', None)]
    result = _build(signals, [_trade('a', 1_200_000_000, clock='other-process')])
    assert result['recent'][0]['after_alert_ms'] is None
    assert result['by_sport'][0]['sport'] == 'Unknown'
    assert result['by_sport'][0]['after_alert_ms']['samples'] == 0
    assert result['beaten']['fill_rate'] is None

    empty = _build([], [])
    assert empty['competing_trade_rate'] is None and empty['recent'] == []


def test_recent_list_is_bounded():
    signals = [_context(str(i), 'Soccer') for i in range(30)]
    events = [_trade(str(i), 1_100_000_000 + i) for i in range(30)]
    assert len(_build(signals, events)['recent']) == 20


@pytest.mark.asyncio
async def test_report_includes_competition_from_the_ledger(reader):  # noqa: F811
    now = datetime.now(timezone.utc).isoformat()
    signal = _context('s1', 'Basketball')
    with sqlite3.connect(reader.path) as db:
        db.execute('INSERT INTO latency_signals VALUES(?,?,?,?)',
                   ('s1', 'run', json.dumps(signal['context']), now))
        for event in (_trade('s1', 1_250_000_000), *_sent('s1', 1_400_000_000)):
            db.execute('INSERT INTO latency_observations(event_id,signal_id,details) VALUES(?,?,?)',
                       (event['event_id'], 's1', json.dumps(event)))

    report = analytics.report(reader, analytics.filters({'mode': 'replay'}))

    assert report['competition']['competing_trade_signals'] == 1
    assert report['competition']['beaten']['orders'] == 1
    assert report['competition']['recent'][0]['ticker'] == 'KXNBA-BOS-NYK'
    assert analytics.report(reader, analytics.filters({'sport': 'tennis'}))['competition'] is None


# Dashboard opportunities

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


def test_linked_submission_displays_the_specific_orderbook_failure(evidence):
    guard_reason = 'Insufficient depth at the limit: 12 < 50'
    with sqlite3.connect(evidence.path) as db:
        db.execute('ALTER TABLE strategy_decisions ADD COLUMN details TEXT')
        db.execute('UPDATE strategy_decisions SET reason=?, details=? WHERE decision_id=?', (
            'orderbook_validation_failed',
            json.dumps({'orderbook_validation': {'reason': guard_reason}, 'private': 'DO-NOT-EXPOSE'}),
            'buy1:entry-skipped',
        ))
    result = detail(evidence, 'signal:s1')
    assert result['reasons'] == ['orderbook_validation_failed', guard_reason]
    assert 'DO-NOT-EXPOSE' not in json.dumps(result)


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


def test_unmatched_alerts_are_counted_before_evaluation_not_after_sizing():
    """Regression: 50,940 unmapped and duplicate alerts once sat after sizing and
    zeroed the 76 evaluations that had passed every check."""
    assert analytics.funnel_step('market_unmapped') == 'matching'
    assert analytics.funnel_step('duplicate_listing') == 'matching'
    assert analytics.funnel_step('away_orderbook_validation') == 'matching'
    assert analytics.funnel_step('flush_verified_price_edge_gone') == 'flush'
    assert analytics.funnel_step('unexplained_edge') == 'edge'
