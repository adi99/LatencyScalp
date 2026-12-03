import json
import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from src.storage.bankroll import venue_bankroll
from src.dashboard.bankroll import BankrollHistory, trading_cash


def test_venue_bankroll_keeps_cash_holdings_and_modes_separate():
    balance = {'balance': '10000', 'portfolio_value': '2500'}
    rows = venue_bankroll(balance, 'live', '2026-10-18T12:00:00Z')
    assert [(r['venue'], r['cash'], r['holdings'], r['equity']) for r in rows] == [('kalshi', '100', '25', '125')]
    assert venue_bankroll(balance, 'demo', 'now') == []
    assert venue_bankroll(balance, 'shadow', 'now') == []
    assert venue_bankroll({'balance': 100}, 'live', 'now') == []
    assert venue_bankroll({'balance': 0, 'portfolio_value': 0}, 'live', 'now')[0]['equity'] == '0'
    assert venue_bankroll({'balance': 'NaN', 'portfolio_value': 0}, 'live', 'now') == []


def test_daily_bankroll_latest_utc_observation_survives_reopen_without_backfill(tmp_path):
    path = tmp_path / 'history.db'
    with sqlite3.connect(path) as db:
        db.execute('CREATE TABLE reconciliation_runs(id INTEGER PRIMARY KEY, started_at TEXT, summary TEXT)')
        def record(at, value, mode='live', venue='kalshi'):
            point = {'as_of': at, 'cash': value, 'holdings': '0', 'equity': value, 'mode': mode, 'venue': venue}
            db.execute('INSERT INTO reconciliation_runs(started_at, summary) VALUES(?,?)',
                       (at, json.dumps({'venue_bankroll': [point]})))
        record('2026-10-15T08:00:00Z', '100')
        record('2026-10-15T20:00:00Z', '110')
        record('2026-10-15T09:00:00Z', '105')  # late arrival must not replace newer evidence
        record('2026-10-18T10:00:00Z', '115')
        record('2026-10-18T10:00:00Z', '900', mode='demo')  # only live accounts are shown
        record('2026-10-18T10:00:00Z', '50', venue='polymarket')  # retired venue: never shown
        record('2026-10-19T01:00:00+05:30', '120')  # same UTC day
        record('2025-10-18T10:00:00Z', '1')
        db.execute("INSERT INTO reconciliation_runs(started_at, summary) VALUES('2026-10-18T11:00:00Z', '{}')")
    with sqlite3.connect(path) as db:
        db.row_factory = sqlite3.Row
        history = BankrollHistory(chunk_rows=None).read(db, datetime(2026, 10, 18, 23, tzinfo=timezone.utc))
    live = [p for p in history['points'] if p['mode'] == 'live' and p['venue'] == 'kalshi']
    assert [(p['day'], p['equity']) for p in live] == [('2026-10-15', '110'), ('2026-10-18', '120')]
    assert len(history['points']) == 2
    assert {p['mode'] for p in history['points']} == {'live'}
    assert history['end'] == '2026-10-18'


@pytest.mark.asyncio
async def test_reconciliation_persists_the_kalshi_bankroll_without_dashboard():
    from tests.strategy.executor.reconciliation_helpers import _executor_continuous_reconciliation as _executor
    from sqlalchemy import select
    from src.storage.ledger import reconciliation_runs
    executor = await _executor(balance={'balance': 10000, 'portfolio_value': 0})
    original = executor._config_value
    executor._config_value = lambda name, default: {'OPERATING_MODE': 'live'}.get(name, original(name, default))
    try:
        await executor.run_continuous_reconciliation_once()
        async with executor.ledger.engine.connect() as conn:
            summary = (await conn.execute(select(reconciliation_runs.c.summary))).scalar_one()
        assert [p['equity'] for p in summary['venue_bankroll']] == ['100']
        assert all(p['as_of'] == summary['user_data_as_of'] for p in summary['venue_bankroll'])
    finally:
        await executor.ledger.close()


# --- Cash transfers ------------------------------------------------------------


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


def test_late_fill_is_attributed_to_its_exchange_time_and_updates_cached_history(tmp_path):
    _path, db = _ledger(tmp_path)
    db.row_factory = sqlite3.Row
    db.execute('ALTER TABLE fills ADD COLUMN raw_payload TEXT')
    times = ['2026-10-16T12:00:00Z', '2026-10-17T12:00:00Z', '2026-10-18T12:00:00Z']
    for at, cash in zip(times, ('100', '80', '80')):
        point = {'venue': 'kalshi', 'mode': 'live', 'cash': cash, 'equity': '100', 'as_of': at}
        db.execute('INSERT INTO reconciliation_runs(started_at, summary) VALUES (?, ?)',
                   (at, json.dumps({'venue_bankroll': [point]})))
    now = datetime.fromisoformat(times[-1])
    history = BankrollHistory()
    assert history.read(db, now)['points'][1]['flow'] is True
    payload = {'msg': {'ts_ms': int(datetime.fromisoformat(times[1]).timestamp() * 1000) - 10}}
    db.execute('INSERT INTO fills VALUES (?, ?, ?, ?, ?, ?, ?)',
               ('late', 'buy', 40, 50, 0, '2026-10-17T12:00:03Z', json.dumps(payload)))
    first, second = history.read(db, now)['points'][1:]
    assert first['flow'] is False and Decimal(first['trading_cash']) == -20
    assert second['flow'] is False and Decimal(second['trading_cash']) == 0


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
