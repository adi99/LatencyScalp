"""Equity curve evidence (cash transfers, realized history) and the pipeline health row."""
import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from src.dashboard.bankroll import BankrollHistory, trading_cash
from src.dashboard.queries import LedgerReader
from src.strategy import health_row
from src.strategy.health_row import RateWindow


# --- Rate window and stage rows ---------------------------------------------


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


def test_rates_need_ten_seconds_and_cover_the_last_minute():
    clock = Clock()
    window = RateWindow(clock)
    assert window.sample('x', 0) is None
    clock.now = 5
    assert window.sample('x', 10) is None
    clock.now = 30
    assert window.sample('x', 60) == 120.0  # 60 in 30 s
    for t in range(40, 200, 10):
        clock.now = t
        rate = window.sample('x', 60 + (t - 30) * 2)  # 2 per second from now on
    assert rate == pytest.approx(120.0)
    clock.now = 210
    assert window.delta('x', 400) is not None
    clock.now = 220
    assert window.sample('x', 5) is None  # a restarted counter restarts its window
    assert window.sample('x', True) is None and window.sample('y', None) is None


def _inputs(**over):
    inputs = dict(
        pinnodds={'total_events': 0, 'dropped_events': 0, 'connected': True, 'age_seconds': 2.0, 'silent': False, 'degraded': False},
        matching={'lookups': 0, 'api_failures': 0, 'consecutive_failures': 0, 'pending': 0, 'decision_p95_ms': 4.0},
        books={'updates': 0, 'sequence_gaps': 0, 'connected': True, 'synchronized': True, 'dispatch_p95_ms': 1.5},
        orders={'sent_last_minute': 2, 'rejected_last_minute': 0, 'ack_p95_ms': 60.0, 'auth_errors': False, 'entries_allowed': True},
    )
    for key, value in over.items():
        inputs[key] = {**inputs[key], **value}
    return inputs


def _rows(window=None, **over):
    return {row['key']: row for row in health_row.build(window or RateWindow(), latency_limit_ms=500, **_inputs(**over))}


def test_all_stages_are_reported_in_data_flow_order():
    rows = health_row.build(RateWindow(), latency_limit_ms=500, **_inputs())
    assert [r['key'] for r in rows] == ['pinnodds', 'matching', 'kalshi', 'orders']
    assert all(r['status'] == 'ok' for r in rows)
    assert rows[0]['latency'] == {'value_ms': 2000.0, 'label': 'since last alert'}
    assert rows[3]['rate'] == {'value': 2, 'unit': 'sent (1 min)'} and rows[0]['rate']['value'] is None  # still measuring


@pytest.mark.parametrize('over,key,status', [
    ({'pinnodds': {'connected': False}}, 'pinnodds', 'down'),
    ({'pinnodds': {'silent': True}}, 'pinnodds', 'warn'),
    ({'matching': {'consecutive_failures': 2}}, 'matching', 'warn'),
    ({'matching': {'decision_p95_ms': 900}}, 'matching', 'warn'),
    ({'books': {'connected': False}}, 'kalshi', 'down'),
    ({'books': {'synchronized': False}}, 'kalshi', 'warn'),
    ({'books': {'dispatch_p95_ms': 700}}, 'kalshi', 'warn'),
    ({'orders': {'auth_errors': True}}, 'orders', 'down'),
    ({'orders': {'rejected_last_minute': 3}}, 'orders', 'warn'),
    ({'orders': {'ack_p95_ms': 800}}, 'orders', 'warn'),
    ({'orders': {'entries_allowed': False}}, 'orders', 'idle'),
])
def test_each_stage_reports_its_own_problems(over, key, status):
    row = _rows(**over)[key]
    assert row['status'] == status and row['note']


def test_errors_in_the_last_minute_degrade_a_stage():
    clock = Clock()
    window = RateWindow(clock)
    _rows(window)
    clock.now = 20
    rows = _rows(window, books={'sequence_gaps': 2}, pinnodds={'dropped_events': 1})
    assert rows['kalshi']['errors']['value'] == 2 and rows['kalshi']['status'] == 'warn'
    assert rows['pinnodds']['errors']['value'] == 1 and rows['pinnodds']['status'] == 'warn'


def test_the_engine_reports_a_health_row_and_never_fails_status_for_it():
    from tests.factories import make_bot
    bot = make_bot()
    bot.pinnodds_feed.total_events_count = 10
    bot.pinnodds_feed.dropped_events_count = 0
    bot.mapping_pipeline.matcher = SimpleNamespace(get_stats=lambda: {'lookups': 3, 'api_failures': 0, 'pending': 1, 'consecutive_failures': 0})
    bot.orderbook_manager.applied_updates = {'A': 5, 'B': 7}
    bot.executor.order_submission_times = [datetime.now().timestamp() - 5, datetime.now().timestamp() - 90]
    bot.executor.order_ack_latencies_ms = [40, 60, 80]
    bot.executor.trading_mode = lambda: 'active'
    rows = bot._health_row(now=datetime.now().timestamp(), stream_age=1.0, pinnodds_connected=True, kalshi_connected=True,
                           books_synchronized=True, gap_count=0, dispatch={'delay_p95_ms': 2.0},
                           recent_rejections=0, auth_error_count=0)
    by_key = {r['key']: r for r in rows}
    assert by_key['orders']['rate']['value'] == 1 and by_key['orders']['latency']['value_ms'] == 80
    assert by_key['matching']['note'] == '1 games waiting for a match'
    bot.mapping_pipeline.matcher = SimpleNamespace(get_stats=lambda: 1 / 0)
    assert bot._health_row(now=0, stream_age=None, pinnodds_connected=False, kalshi_connected=False,
                           books_synchronized=False, gap_count=0, dispatch={}, recent_rejections=0, auth_error_count=0) == []


# --- Cash transfers and realized history -------------------------------------


def _ledger(tmp_path):
    path = tmp_path / 'ledger.db'
    db = sqlite3.connect(path)
    db.execute('CREATE TABLE fills (exchange_fill_id TEXT, action TEXT, size NUMERIC, price_cents NUMERIC, fee NUMERIC, processed_at TEXT)')
    db.execute('CREATE TABLE reconciliation_runs (id INTEGER PRIMARY KEY, started_at TEXT, summary TEXT)')
    db.execute('CREATE TABLE daily_accounting (accounting_day TEXT, net_realized_pnl NUMERIC)')
    return path, db


def test_trading_cash_counts_purchases_sales_and_fees_in_the_interval(tmp_path):
    _path, db = _ledger(tmp_path)
    db.executemany('INSERT INTO fills VALUES (?,?,?,?,?,?)', [
        ('a', 'buy', 10, 52, 0.18, '2026-10-16T10:00:00+00:00'),
        ('b', 'sell', 10, 60, 0.17, '2026-10-16T10:01:00+00:00'),
        ('c', 'buy', 5, 40, 0.1, '2026-10-17T10:00:00+00:00'),  # outside the interval
    ])
    assert trading_cash(db, '2026-10-15T23:00:00Z', '2026-10-16T23:00:00Z') == Decimal('0.4500')
    assert trading_cash(db, None, '2026-10-16T23:00:00Z') is None


def test_cash_changes_the_fills_do_not_explain_are_marked_as_transfers(tmp_path):
    import json
    path, db = _ledger(tmp_path)
    db.executemany('INSERT INTO fills VALUES (?,?,?,?,?,?)', [
        ('a', 'buy', 10, 50, 0.2, '2026-10-17T10:00:00+00:00'),   # -5.20 on day two
    ])
    today = datetime.now(timezone.utc).date()
    days = [(today - timedelta(days=2 - i)).isoformat() for i in range(3)]
    balances = [('100', '0'), ('300', '0'), ('294.80', '5')]  # +200 deposit, then a -5.20 purchase
    for i, (day, (cash, holdings)) in enumerate(zip(days, balances), start=1):
        point = {'venue': 'kalshi', 'mode': 'live', 'cash': cash, 'holdings': holdings,
                 'equity': str(Decimal(cash) + Decimal(holdings)), 'as_of': f'{day}T23:00:00+00:00'}
        db.execute('INSERT INTO reconciliation_runs VALUES (?,?,?)', (i, f'{day}T23:00:00', json.dumps({'venue_bankroll': [point]})))
    db.execute("UPDATE fills SET processed_at=?", (f'{days[2]}T10:00:00+00:00',))
    db.commit()
    db.row_factory = sqlite3.Row
    points = BankrollHistory().read(db)['points']
    assert 'flow' not in points[0]
    assert points[1]['flow'] is True and Decimal(points[1]['external_flow']) == 200
    assert points[2]['flow'] is False and Decimal(points[2]['trading_cash']) == Decimal('-5.2')


def test_realized_history_is_cumulative_from_the_first_day(tmp_path):
    path, db = _ledger(tmp_path)
    today = datetime.now(timezone.utc).date()
    db.executemany('INSERT INTO daily_accounting VALUES (?,?)', [
        ((today - timedelta(days=200)).isoformat(), 10),  # before the window, still counted
        ((today - timedelta(days=1)).isoformat(), -2.5),
        (today.isoformat(), 4),
    ])
    db.commit()
    db.row_factory = sqlite3.Row
    history = LedgerReader._realized_history(db)
    assert [p['cumulative'] for p in history] == ['7.5', '11.5']
    assert history[-1]['net_realized_pnl'] == '4'


# --- Dashboard pass-through ---------------------------------------------------

from aiohttp import web  # noqa: E402
from aiohttp.test_utils import TestClient, TestServer  # noqa: E402
from src.dashboard.server import create_app  # noqa: E402
from tests.dashboard.queries_helpers import ledger, reader  # noqa: E402,F401 (fixtures)
from tests.dashboard_session import admin_store, login  # noqa: E402


@pytest.mark.asyncio
async def test_health_rows_and_paper_balance_are_shape_checked(reader):
    good = {'key': 'kalshi', 'label': 'Kalshi order books', 'status': 'warn', 'rate': {'value': 12.5, 'unit': 'updates/min'},
            'errors': {'value': 2, 'label': 'sequence gaps (1 min)'}, 'latency': {'value_ms': 3.0, 'label': 'p95'},
            'note': 'x' * 500, 'secret': 'dropped'}
    status = {'operating_mode': 'shadow', 'paper_account': {'starting_balance': 1000},
              'health_row': [good, {'status': 'exploded'}, 'nonsense', {**good, 'rate': {'value': True}}]}
    engine = web.Application()
    engine.router.add_get('/status', lambda request: web.json_response(status))
    async with TestServer(engine) as control:
        app = create_app(reader, admin_store('test-token'), control_url=str(control.make_url('')).rstrip('/'))
        async with TestClient(TestServer(app)) as client:
            await login(client, 'test-token')
            data = await (await client.get('/api/snapshot')).json()
    rows = data['health_row']
    assert len(rows) == 2 and 'secret' not in rows[0] and len(rows[0]['note']) == 200
    assert rows[0]['rate'] == {'value': 12.5, 'unit': 'updates/min'} and rows[1]['rate']['value'] is None
    assert data['paper_account'] == {'starting_balance': 1000}
