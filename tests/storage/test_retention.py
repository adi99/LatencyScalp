"""Ledger retention keeps what every reader needs and bounds the rest."""
import json
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from src.dashboard.bankroll import BankrollHistory
from src.storage.ledger import TransactionalLedger
from src.storage.retention import LedgerRetention


NOW = datetime(2026, 11, 5, 15, tzinfo=timezone.utc)


def stamp(at):
    return at.astimezone(timezone.utc).strftime('%Y-%m-%d %H:%M:%S.%f')


async def ledger(tmp_path):
    instance = TransactionalLedger(f"sqlite+aiosqlite:///{(tmp_path / 'ledger.db').as_posix()}")
    await instance.initialize()
    return instance, tmp_path / 'ledger.db'


def write(path, sql, rows):
    with closing(sqlite3.connect(path)) as db, db:
        db.executemany(sql, rows)


def runs(path, times, discrepancy_at=()):
    rows = []
    for at in times:
        point = {'as_of': at.isoformat(), 'mode': 'live', 'venue': 'kalshi',
                 'cash': str(at.hour), 'holdings': '0', 'equity': str(at.hour)}
        rows.append((stamp(at), stamp(at), 'ok', json.dumps({'venue_bankroll': [point]})))
    write(path, 'INSERT INTO reconciliation_runs(started_at, completed_at, status, summary) VALUES (?,?,?,?)', rows)
    with closing(sqlite3.connect(path)) as db, db:
        for at in discrepancy_at:
            run_id = db.execute('SELECT id FROM reconciliation_runs WHERE started_at=?', (stamp(at),)).fetchone()[0]
            db.execute("INSERT INTO reconciliation_discrepancies(run_id, kind, details) VALUES (?, 'position', '{}')",
                       (run_id,))


def kept_runs(path):
    with closing(sqlite3.connect(path)) as db:
        return [row[0] for row in db.execute('SELECT started_at FROM reconciliation_runs ORDER BY id')]


def bankroll(path):
    with closing(sqlite3.connect(path)) as db:
        db.row_factory = sqlite3.Row
        return BankrollHistory(chunk_rows=None).read(db, NOW)['points']


def events(path, specs):
    rows = []
    for number, (session, event_type, at) in enumerate(specs):
        rows.append((session, f'e{number}', event_type, 'test', '{}', '{}', 'v1', 'sha', stamp(at), number))
    write(path, 'INSERT INTO captured_events(capture_session_id, event_id, event_type, source, payload, normalized, '
                'config_version, code_commit_sha, wall_time, monotonic_ns) VALUES (?,?,?,?,?,?,?,?,?,?)', rows)


def kept_events(path):
    with closing(sqlite3.connect(path)) as db:
        return [(row[0], row[1]) for row in db.execute(
            'SELECT capture_session_id, event_type FROM captured_events ORDER BY sequence')]


async def _noop(retention, interval):
    return retention, interval


class TestLedgerRetention:
    """Ledger retention keeps what every reader needs and bounds the rest."""

    @pytest.mark.asyncio
    async def test_runs_keep_recent_days_the_last_run_of_older_days_and_discrepancies(self, tmp_path):
        instance, path = await ledger(tmp_path)
        try:
            times = [NOW - timedelta(days=day, hours=hour) for day in range(12, -1, -1) for hour in (12, 9, 6, 3)]
            flagged = NOW - timedelta(days=11, hours=9)
            runs(path, times, discrepancy_at=[flagged])
            before = bankroll(path)
            retention = LedgerRetention(instance, reconciliation_days=7, capture_days=14, analytics_days=400,
                                        batch_rows=2, pause_seconds=0)

            result = await retention.apply(NOW)

            cutoff = datetime(2026, 10, 29, tzinfo=timezone.utc)  # midnight 7 full days back
            kept = kept_runs(path)
            recent = [stamp(at) for at in times if at >= cutoff]
            assert kept[-len(recent):] == recent  # every run of the recent days
            old = kept[:-len(recent)]
            old_days = sorted({at.date() for at in times if at < cutoff})
            # The last run of each older day, plus the run with a discrepancy.
            assert old == sorted([stamp(max(at for at in times if at.date() == day)) for day in old_days]
                                 + [stamp(flagged)])
            assert result['reconciliation_runs'] == len(times) - len(kept)
            assert bankroll(path) == before  # the dashboard's daily bankroll is unchanged
            again = LedgerRetention(instance, reconciliation_days=7, capture_days=14, analytics_days=400)
            assert (await again.apply(NOW))['reconciliation_runs'] == 0
            await again.close()
        finally:
            await retention.close()
            await instance.close()

    @pytest.mark.asyncio
    async def test_raw_events_go_first_analytics_events_later_and_replay_is_told(self, tmp_path):
        instance, path = await ledger(tmp_path)
        try:
            old, older, recent = NOW - timedelta(days=20), NOW - timedelta(days=500), NOW - timedelta(days=1)
            events(path, [
                ('s0', 'capture_session', older), ('s0', 'strategy_evaluation', older),
                ('s1', 'capture_session', old), ('s1', 'kalshi_orderbook_delta', old),
                ('s1', 'kalshi_orderbook_snapshot', old), ('s1', 'strategy_evaluation', old),
                ('s1', 'betfair_odds_verification', old), ('s1', 'kalshi_orderbook_delta', recent),
                ('s2', 'kalshi_orderbook_delta', recent),
            ])
            retention = LedgerRetention(instance, reconciliation_days=7, capture_days=14, analytics_days=400,
                                        batch_rows=1, pause_seconds=0)

            result = await retention.apply(NOW)

            assert result == {'reconciliation_runs': 0, 'captured_events': 2, 'analytics_events': 2}
            assert kept_events(path) == [
                ('s1', 'capture_session'), ('s1', 'strategy_evaluation'), ('s1', 'betfair_odds_verification'),
                ('s1', 'kalshi_orderbook_delta'), ('s2', 'kalshi_orderbook_delta')]
            trimmed = await instance.capture_trim('s1')
            assert trimmed['trimmed_events'] == 2 and trimmed['trimmed_through'].startswith('2026-10-16')
            assert (await instance.capture_trim('s0'))['trimmed_events'] == 2
            assert await instance.capture_trim('s2') is None
            assert [e['event_type'] for e in await instance.list_captured_events('s1')][-1] == 'kalshi_orderbook_delta'
            assert sum((await retention.apply(NOW)).values()) == 0
        finally:
            await retention.close()
            await instance.close()

    @pytest.mark.asyncio
    async def test_captured_event_cutoffs_follow_wall_time_even_for_late_inserts(self, tmp_path):
        instance, path = await ledger(tmp_path)
        retention = LedgerRetention(instance, reconciliation_days=7, capture_days=14, analytics_days=30,
                                    batch_rows=1, pause_seconds=0)
        raw, analytics = 'kalshi_orderbook_delta', 'strategy_evaluation'
        try:
            events(path, [
                ('old-raw', raw, NOW - timedelta(days=15)),
                ('in-window-raw', raw, NOW - timedelta(days=13)),
                ('old-raw-late', raw, NOW - timedelta(days=16)),
                ('boundary-raw', raw, NOW - timedelta(days=14)),
                ('in-window-analytics', analytics, NOW - timedelta(days=29)),
                ('old-analytics-late', analytics, NOW - timedelta(days=31)),
            ])
            assert await retention.apply(NOW) == {
                'reconciliation_runs': 0, 'captured_events': 2, 'analytics_events': 1,
            }
            assert kept_events(path) == [
                ('in-window-raw', raw), ('boundary-raw', raw), ('in-window-analytics', analytics),
            ]
            events(path, [('between-passes', raw, NOW - timedelta(days=20))])
            assert (await retention.apply(NOW))['captured_events'] == 1
            assert (await instance.capture_trim('between-passes'))['trimmed_events'] == 1
            assert await instance.capture_trim('in-window-raw') is None
        finally:
            await retention.close()
            await instance.close()

    @pytest.mark.asyncio
    async def test_a_stale_writer_deletes_nothing(self, tmp_path):
        instance, path = await ledger(tmp_path)
        try:
            runs(path, [NOW - timedelta(days=30, hours=hour) for hour in (6, 3)])
            events(path, [('s1', 'kalshi_orderbook_delta', NOW - timedelta(days=30))])
            instance.configure_fencing('lease', 'someone', 7)  # no such lease is held
            retention = LedgerRetention(instance, reconciliation_days=7, capture_days=14, analytics_days=400)
            with pytest.raises(RuntimeError, match='fencing'):
                await retention.apply(NOW)
            assert len(kept_runs(path)) == 2 and len(kept_events(path)) == 1
        finally:
            await retention.close()
            await instance.close()

    @pytest.mark.asyncio
    async def test_a_clock_that_stepped_back_still_finishes(self, tmp_path):
        instance, path = await ledger(tmp_path)
        try:
            base = NOW - timedelta(days=20)
            runs(path, [base + timedelta(hours=5), base + timedelta(days=1), base - timedelta(days=2),
                        base + timedelta(days=1, hours=1), NOW])
            retention = LedgerRetention(instance, reconciliation_days=7, capture_days=14, analytics_days=400,
                                        pause_seconds=0)
            await retention.apply(NOW)
            assert stamp(NOW) in kept_runs(path)
            assert sum((await retention.apply(NOW)).values()) == 0
        finally:
            await retention.close()
            await instance.close()

    def test_windows_must_be_positive(self):
        with pytest.raises(ValueError):
            LedgerRetention(SimpleNamespace(), reconciliation_days=0, capture_days=14, analytics_days=400)

    @pytest.mark.asyncio
    async def test_only_a_real_writer_ledger_starts_retention(self, tmp_path, monkeypatch):
        from config import Config
        from src.strategy.executor import TradeExecutor
        instance, _path = await ledger(tmp_path)
        try:
            executor = SimpleNamespace(ledger=instance, running=True, _config_value=TradeExecutor._config_value,
                                       _ledger_retention_loop=TradeExecutor._ledger_retention_loop)
            monkeypatch.setattr(Config, 'LEDGER_RETENTION_ENABLED', False)
            assert TradeExecutor._start_ledger_retention(executor) is None
            monkeypatch.setattr(Config, 'LEDGER_RETENTION_ENABLED', True)
            executor._ledger_retention_loop = lambda retention, interval: _noop(retention, interval)
            task = TradeExecutor._start_ledger_retention(executor)
            retention, interval = await task
            assert interval == Config.LEDGER_RETENTION_INTERVAL_SECONDS
            assert retention.capture_days == Config.CAPTURE_RETENTION_DAYS
            assert retention.engine is not instance.engine  # never the engine's own connection
            await retention.close()
            executor.ledger = object()
            assert TradeExecutor._start_ledger_retention(executor) is None
        finally:
            await instance.close()
