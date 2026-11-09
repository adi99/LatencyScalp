import json
import sqlite3
from datetime import datetime, timezone

import pytest

from src.storage.bankroll import venue_bankroll
from src.dashboard.bankroll import daily_bankroll


def test_venue_bankroll_keeps_cash_holdings_modes_and_disabled_venues_separate():
    balance = {'venues': {'kalshi': {'balance': '10000', 'portfolio_value': '2500'},
                          'polymarket': {'balance': '8000', 'portfolio_value': '500'}}}
    rows = venue_bankroll(balance, 'live', 'both', '2026-10-18T12:00:00Z')
    assert [(r['venue'], r['cash'], r['holdings'], r['equity']) for r in rows] == [
        ('kalshi', '100', '25', '125'), ('polymarket', '80', '5', '85')]
    assert len(venue_bankroll(balance, 'live', 'polymarket', 'now')) == 1
    assert venue_bankroll(balance, 'demo', 'kalshi', 'now') == []
    assert venue_bankroll(balance, 'shadow', 'both', 'now') == []
    assert venue_bankroll({'balance': 100, 'portfolio_value': 0}, 'live', 'both', 'now') == []
    assert venue_bankroll({'balance': 0, 'portfolio_value': 0}, 'live', 'kalshi', 'now')[0]['equity'] == '0'
    assert venue_bankroll({'balance': 'NaN', 'portfolio_value': 0}, 'live', 'kalshi', 'now') == []


def test_daily_bankroll_latest_utc_observation_survives_reopen_without_backfill(tmp_path):
    path = tmp_path / 'history.db'
    with sqlite3.connect(path) as db:
        db.execute('CREATE TABLE reconciliation_runs(id INTEGER PRIMARY KEY, summary TEXT)')
        def record(at, value, mode='live', venue='kalshi'):
            point = {'as_of': at, 'cash': value, 'holdings': '0', 'equity': value, 'mode': mode, 'venue': venue}
            db.execute('INSERT INTO reconciliation_runs(summary) VALUES(?)', (json.dumps({'venue_bankroll': [point]}),))
        record('2026-10-15T08:00:00Z', '100')
        record('2026-10-15T20:00:00Z', '110')
        record('2026-10-15T09:00:00Z', '105')  # late arrival must not replace newer evidence
        record('2026-10-18T10:00:00Z', '115')
        record('2026-10-18T10:00:00Z', '900', mode='demo')  # only live accounts are shown
        record('2026-10-18T10:00:00Z', '50', venue='polymarket')
        record('2026-10-19T01:00:00+05:30', '120')  # same UTC day
        record('2025-10-18T10:00:00Z', '1')
        db.execute("INSERT INTO reconciliation_runs(summary) VALUES('{}')")
    with sqlite3.connect(path) as db:
        db.row_factory = sqlite3.Row
        history = daily_bankroll(db, datetime(2026, 10, 18, 23, tzinfo=timezone.utc))
    live = [p for p in history['points'] if p['mode'] == 'live' and p['venue'] == 'kalshi']
    assert [(p['day'], p['equity']) for p in live] == [('2026-10-15', '110'), ('2026-10-18', '120')]
    assert len(history['points']) == 3
    assert {p['mode'] for p in history['points']} == {'live'}
    assert history['end'] == '2026-10-18'


@pytest.mark.asyncio
async def test_reconciliation_persists_per_venue_bankroll_without_dashboard():
    from tests.strategy.executor.reconciliation_helpers import _executor_continuous_reconciliation as _executor
    from sqlalchemy import select
    from src.storage.ledger import reconciliation_runs
    executor = await _executor(balance={'balance': 15000, 'portfolio_value': 0,
        'venues': {'kalshi': {'balance': 10000, 'portfolio_value': 0},
                   'polymarket': {'balance': 5000, 'portfolio_value': 0}}})
    original = executor._config_value
    executor._config_value = lambda name, default: {'OPERATING_MODE': 'live', 'TRADING_VENUES': 'both'}.get(name, original(name, default))
    try:
        await executor.run_continuous_reconciliation_once()
        async with executor.ledger.engine.connect() as conn:
            summary = (await conn.execute(select(reconciliation_runs.c.summary))).scalar_one()
        assert [p['equity'] for p in summary['venue_bankroll']] == ['100', '50']
        assert all(p['as_of'] == summary['user_data_as_of'] for p in summary['venue_bankroll'])
    finally:
        await executor.ledger.close()
