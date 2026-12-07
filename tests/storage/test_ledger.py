"""TransactionalLedger: admission, fills, recovery and SQLite storage."""
import asyncio
import errno
import sqlite3
import subprocess
import sys
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from sqlalchemy import func, select, event, insert, Integer, MetaData

from config import Config
from src.kalshi.websocket import KalshiOrderbookManager
from src.storage import DatabaseLeaderLease, LeaseUnavailable
from src.storage.ledger import (
    TransactionalLedger,
    capital_reservations,
    daily_accounting,
    fill_effect_checkpoints,
    fills,
    inbox,
    orders,
    outbox,
    position_cost_lots,
    trade_records,
    captured_events,
    strategy_decisions,
    writer_leases,
    execution_samples,
    metadata,
)
from src.storage.maintenance import backup_database, migrate_database
from src.storage.sqlite import project_ledger_path, sqlite_database_path
from src.strategy.execution_samples import ExecutionSampleRecorder
from src.strategy.executor import TradeExecutor
from src.strategy.position_manager import PositionManager
from tests._ledger_crash_worker import sample_order, sample_state
from tests.factories import make_executor, make_kalshi_client
from tests.strategy.exit_monitor.exit_orders_helpers import setup as exit_setup
from tests.strategy.executor.reconciliation_helpers import _fill, _executor
from tests.storage.ledger_helpers import (
    _assert_released,
    _buy,
    _decisions,
    _executor_unsent_order_cleanup,
    admission,
    fill_arguments,
    fill_order,
    rows,
    setup,
)


class TestTransactionalLedger:
    @pytest.fixture
    def ledger_database_path(self):
        directory = Path(__file__).parents[2] / ".ledger-test-data"
        directory.mkdir(exist_ok=True)
        path = directory / f"{uuid.uuid4().hex}.db"
        yield path
        for candidate in (path, Path(f"{path}-shm"), Path(f"{path}-wal")):
            if candidate.exists():
                candidate.unlink()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("crash_step", TransactionalLedger.COMMIT_STEPS)
    async def test_hard_crash_after_every_fill_step_restarts_identically(self, ledger_database_path, crash_step):
        database = ledger_database_path
        url = f"sqlite+aiosqlite:///{database.as_posix()}"
        result = subprocess.run(
            [sys.executable, "-m", "tests._ledger_crash_worker", url, crash_step],
            cwd=Path(__file__).parents[2], capture_output=True, text=True, timeout=30,
        )
        assert result.returncode == 91, result.stderr

        restarted = TransactionalLedger(url)
        await restarted.initialize()
        assert (await restarted.load_runtime_state())["processed_fill_ids"] == set()

        assert await restarted.commit_fill(**fill_arguments()) is True
        recovered = await restarted.load_runtime_state()
        assert recovered["processed_fill_ids"] == {"fill-1"}
        assert recovered["positions"] == sample_state()["positions"]
        assert recovered["reservations"] == sample_state()["reservations"]

        table_counts = {}
        async with restarted.engine.connect() as connection:
            for table in (
                inbox, fills, fill_effect_checkpoints, orders, position_cost_lots,
                capital_reservations, daily_accounting, trade_records, outbox,
            ):
                table_counts[table.name] = await connection.scalar(
                    select(func.count()).select_from(table)
                )
        assert table_counts == {
            "event_inbox": 1, "fills": 1, "fill_effect_checkpoints": 3,
            "orders": 1, "position_cost_lots": 1, "capital_reservations": 1,
            "daily_accounting": 1, "trade_records": 1, "side_effect_outbox": 1,
        }
        assert await restarted.commit_fill(**fill_arguments()) is False
        await restarted.close()

    @pytest.mark.asyncio
    async def test_raw_inbox_and_strategy_decisions_are_idempotent(self, ledger_database_path):
        url = f"sqlite+aiosqlite:///{ledger_database_path.as_posix()}"
        ledger = TransactionalLedger(url)
        await ledger.initialize()
        assert await ledger.record_raw_message("order:o1:open", "order", {"status": "open"})
        assert not await ledger.record_raw_message("order:o1:open", "order", {"status": "open"})
        await ledger.record_decision("decision-1", "rejected", "stale_book", {"age": 3.2})
        await ledger.record_decision("decision-1", "rejected", "stale_book", {"age": 3.2})
        await ledger.close()

    @pytest.mark.asyncio
    async def test_initialize_rejects_outdated_daily_accounting_schema(self, 
        ledger_database_path,
    ):
        connection = sqlite3.connect(ledger_database_path)
        connection.execute(
            "CREATE TABLE daily_accounting ("
            "accounting_day DATE PRIMARY KEY, net_realized_pnl NUMERIC NOT NULL, "
            "fees NUMERIC NOT NULL, trade_count INTEGER NOT NULL, updated_at DATETIME NOT NULL)"
        )
        connection.commit()
        connection.close()

        ledger = TransactionalLedger(
            f"sqlite+aiosqlite:///{ledger_database_path.as_posix()}"
        )
        try:
            with pytest.raises(RuntimeError, match="daily_accounting missing.*portfolio_state"):
                await ledger.initialize()
        finally:
            await ledger.close()

    @pytest.mark.asyncio
    async def test_initialize_rejects_integer_contract_columns(self):
        from sqlalchemy import MetaData, Integer
        from src.storage.ledger import metadata

        ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
        old = MetaData()
        for table in metadata.sorted_tables:
            table.to_metadata(old)
        old.tables['orders'].c.quantity.type = Integer()
        try:
            async with ledger.engine.begin() as connection:
                await connection.run_sync(old.create_all)
            with pytest.raises(RuntimeError, match='orders.quantity requires NUMERIC'):
                await ledger.initialize()
        finally:
            await ledger.close()


class TestIncrementalAdmission:
    """Atomic admission, bounded writes, crash recovery and lock timing."""

    @pytest.mark.asyncio
    async def test_admission_only_writes_affected_rows_and_recovers_after_restart(self, tmp_path):
        url = f"sqlite+aiosqlite:///{(tmp_path / 'ledger.db').as_posix()}"
        ledger = TransactionalLedger(url)
        await ledger.initialize()
        await ledger.sync_runtime_state(sample_state(), [sample_order()])
        tables = (position_cost_lots, capital_reservations, orders, daily_accounting)
        before = {t.name: await rows(ledger, t) for t in tables}
        statements = []

        def observe(conn, cursor, statement, parameters, context, many):
            statements.append(statement)

        event.listen(ledger.engine.sync_engine, 'before_cursor_execute', observe)
        ledger.configure_capture('session', 'config', 'sha')
        await ledger.admit_order(*admission())
        event.remove(ledger.engine.sync_engine, 'before_cursor_execute', observe)
        assert statements.count('BEGIN IMMEDIATE') == 1
        assert not any(s.startswith(('DELETE', 'UPDATE position_cost_lots', 'UPDATE daily_accounting'))
                       for s in statements)
        for table in tables:
            after = await rows(ledger, table)
            for previous in before[table.name]:
                assert previous in after  # Includes timestamps: unrelated rows are untouched.
        assert len(await rows(ledger, strategy_decisions)) == 1
        assert len(await rows(ledger, captured_events)) == 1
        await ledger.close()
        restarted = TransactionalLedger(url)
        state = await restarted.load_runtime_state()
        assert {r['client_order_id'] for r in state['reservations']} == {'new', 'client-1'}
        assert {o['client_order_id'] for o in state['orders']} == {'new', 'client-1'}
        await restarted.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('failure', ['decision', 'fence'])
    async def test_failure_rolls_back_whole_admission(self, failure, monkeypatch):
        ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
        await ledger.initialize()
        if failure == 'fence':
            ledger.configure_fencing('missing', 'owner', 1)
        else:
            original = ledger._record_decision

            async def fail_after_decision(*args):
                await original(*args)
                raise RuntimeError('injected after decision insert')

            monkeypatch.setattr(ledger, '_record_decision', fail_after_decision)
        with pytest.raises(RuntimeError):
            await ledger.admit_order(*admission())
        for table in (orders, capital_reservations, strategy_decisions):
            assert await rows(ledger, table) == []
        assert ledger.admission_timing_report()['failed'] == 1
        await ledger.close()

    @pytest.mark.asyncio
    async def test_executor_admission_never_exports_or_syncs_portfolio(self, monkeypatch):
        executor = await _executor_unsent_order_cleanup()

        async def forbidden(*args):
            raise AssertionError('admission must not snapshot or sync the portfolio')

        monkeypatch.setattr(executor.position_manager, 'export_durable_state', forbidden)
        monkeypatch.setattr(executor.ledger, 'sync_runtime_state', forbidden)
        assert await _buy(executor) == 'new'
        assert len(await rows(executor.ledger, strategy_decisions)) == 1
        assert len(await rows(executor.ledger, capital_reservations)) == 1
        await executor.ledger.close()

    @pytest.mark.asyncio
    async def test_database_lock_wait_is_separate_from_transaction_work(self, tmp_path):
        url = f"sqlite+aiosqlite:///{(tmp_path / 'locked.db').as_posix()}"
        ledger, blocker = TransactionalLedger(url), TransactionalLedger(url)
        await ledger.initialize()
        await blocker.initialize()
        started = asyncio.Event()

        def before_begin(conn, cursor, statement, parameters, context, many):
            if statement == 'BEGIN IMMEDIATE':
                started.set()

        event.listen(ledger.engine.sync_engine, 'before_cursor_execute', before_begin)
        async with blocker.engine.begin():
            task = asyncio.create_task(ledger.admit_order(*admission()))
            await asyncio.wait_for(started.wait(), 2)
            await asyncio.sleep(.05)
            assert not task.done()
        await asyncio.wait_for(task, 3)
        sample = ledger.admission_timings[-1]
        assert sample['lock_acquire_ms'] >= 40
        assert sample['transaction_ms'] >= 0
        assert sample['pool_wait_ms'] >= 0
        assert sample['committed']
        assert 0 <= sample['commit_ms'] <= sample['transaction_ms']
        assert ledger.admission_timing_report()['commit_ms']['samples'] == 1
        await ledger.close()
        await blocker.close()

    @pytest.mark.asyncio
    async def test_pool_wait_has_its_own_measurement(self):
        ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
        await ledger.initialize()
        async with ledger.engine.connect():
            task = asyncio.create_task(ledger.admit_order(*admission()))
            await asyncio.sleep(.05)
            assert not task.done()
        await asyncio.wait_for(task, 3)
        assert ledger.admission_timings[-1]['pool_wait_ms'] >= 40
        await ledger.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('committed', [False, True])
    async def test_hard_crash_preserves_all_or_none_of_admission(self, tmp_path, committed):
        url = f"sqlite+aiosqlite:///{(tmp_path / 'crash.db').as_posix()}"
        step = 'admission-after-commit' if committed else 'admission-before-commit'
        result = await asyncio.to_thread(subprocess.run,
            [sys.executable, '-m', 'tests._ledger_crash_worker', url, step],
            cwd=Path(__file__).parents[2], capture_output=True, text=True, timeout=30)
        assert result.returncode == 91, result.stderr
        ledger = TransactionalLedger(url)
        for table in (orders, capital_reservations, strategy_decisions):
            assert len(await rows(ledger, table)) == int(committed)
        await ledger.close()

    @pytest.mark.asyncio
    async def test_repeated_admission_does_not_duplicate_decision_or_capture(self):
        ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
        await ledger.initialize()
        ledger.configure_capture('session', 'config', 'sha')
        await ledger.admit_order(*admission())
        await ledger.admit_order(*admission())
        for table in (orders, capital_reservations, strategy_decisions, captured_events):
            assert len(await rows(ledger, table)) == 1
        await ledger.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('lease_state', ['valid', 'replaced', 'expired'])
    async def test_admission_enforces_current_writer_lease(self, lease_state):
        ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
        await ledger.initialize()
        now = datetime.now(timezone.utc)
        async with ledger.engine.begin() as connection:
            await connection.execute(insert(writer_leases).values(
                lease_key='writer', owner_id='owner',
                fencing_token=2 if lease_state == 'replaced' else 1,
                expires_at=now + timedelta(seconds=-30 if lease_state == 'expired' else 60),
                updated_at=now))
        ledger.configure_fencing('writer', 'owner', 1)
        if lease_state == 'valid':
            await ledger.admit_order(*admission())
            assert (await rows(ledger, strategy_decisions))[0]['fencing_token'] == 1
        else:
            with pytest.raises(RuntimeError, match='Stale writer fencing token'):
                await ledger.admit_order(*admission())
            for table in (orders, capital_reservations, strategy_decisions):
                assert await rows(ledger, table) == []
        await ledger.close()


class TestFractionalExecution:
    """Kalshi's 0.01-contract quantities and 0.0001-dollar prices remain intact."""

    @pytest.mark.parametrize('count', ['0.01', '0.50', '1.50', '278.00'])
    def test_fill_and_terminal_quantities(self, count):
        assert TradeExecutor._contracts_from_fp(count) == float(count)
        assert TradeExecutor._terminal_fill_count({'fill_count': count}) == float(count)

    @pytest.mark.parametrize('price,cents', [('0.5050', 50.5), ('0.0001', .01), ('0.9999', 99.99)])
    def test_fill_prices_preserve_subcent_ticks(self, price, cents):
        parser = make_executor()
        assert parser._extract_fill_price({'yes_price_dollars': price}, 'yes') == cents
        assert KalshiOrderbookManager._price_to_cents(price) == cents

    @pytest.mark.parametrize('signed,side', [('0.50', 'yes'), ('-0.50', 'no')])
    def test_exchange_fractional_positions(self, signed, side):
        position = TradeExecutor._extract_exchange_position({
            'ticker': 'TEST', 'position_fp': signed, 'market_exposure_dollars': '.2525',
        })
        assert position['size'] == .5
        assert position['entry_price'] == 50.5
        assert position['side'] == side

    @pytest.mark.asyncio
    async def test_fractional_fills_recover_and_exit_with_exact_cost_and_fees(self):
        e, monitor, first = await setup()
        first['quantity'] = 2
        try:
            for i, size in enumerate(['0.10', '0.20', '1.20']):
                fill = _fill(first, trade_id=f'f{i}')
                fill.update(count_fp=size, yes_price_dollars='0.5050', fee_cost='.010000')
                await e.handle_fill_update(fill)
                await e.handle_fill_update(fill)
            position = await e.position_manager.get_position('TEST', 'yes', include_cost_basis=True)
            assert position['size'] == 1.5
            assert Decimal(position['total_cost_cents']) == Decimal('75.75')
            e._note_terminal_order(first, {'fill_count': '1.50'}, 'canceled')
            async with e._fill_state_lock():
                assert await e._finalize_terminal_order(first)
            state = await e.ledger.load_runtime_state()
            restored = PositionManager(1000, 300)
            await restored.restore_durable_state(state)
            e.position_manager = restored
            position = await restored.get_position('TEST', 'yes')
            assert [lot['size'] for lot in position['lots']] == [.1, .2, 1.2]
            assert await restored.reserve_pending_order(client_order_id='sell', ticker='TEST',
                side='yes', action='sell', size=1.5, price=50.7, edge=0) == 1.5
            await e._persist_runtime_state([])
            async with e.ledger.engine.connect() as conn:
                assert (await conn.execute(select(capital_reservations.c.size))).scalar_one() == Decimal('1.50')
                assert (await conn.execute(select(orders.c.filled_quantity))).scalar_one() == Decimal('1.50')
                assert list((await conn.execute(select(fills.c.size))).scalars()) == [Decimal('.10'), Decimal('.20'), Decimal('1.20')]
            sell = dict(client_order_id='sell', order_id='sell-order', ticker='TEST', side='yes',
                        action='sell', price=50.7, quantity=1.5, filled_size=0, fees_paid=0., exit_monitor=monitor)
            e._store_order_metadata('sell', sell)
            e.order_metadata_by_order_id['sell-order'] = sell
            fill = _fill(sell, trade_id='exit')
            fill.update(order_id='sell-order', count_fp='1.50', yes_price_dollars='.5070', fee_cost='.01')
            await e.handle_fill_update(fill)
            assert not await restored.get_all_positions()
            assert not e.metrics_tracker.open_trades
            assert restored.daily_pnl == pytest.approx(-.037)
            assert sum(t.pnl for t in e.metrics_tracker.trades) == pytest.approx(-.037)
        finally:
            await e.ledger.close()

    @pytest.mark.asyncio
    async def test_timeout_sells_fractional_bid_depth(self):
        monitor, position, book, _ = exit_setup(size=.5, depth=.25, reason='timeout')
        book.bid, book.ask = 49.5, 50.5
        condition = await monitor._check_exit_conditions(position)
        assert condition.should_exit
        assert condition.exit_size == .25
        await monitor._execute_exit(position, condition)
        assert monitor.executor.execute_trade.await_args.kwargs['size'] == .25
        assert monitor.executor.execute_trade.await_args.kwargs['price'] == 49.5

    def test_orderbook_keeps_distinct_ticks_and_fractional_deltas(self):
        from tests.test_kalshi_orderbook_sequence import _snapshot, _delta
        book = KalshiOrderbookManager()
        snapshot = _snapshot()
        snapshot['msg']['yes_dollars_fp'] = [['.5050', '.10'], ['.5060', '.20']]
        book.update_orderbook(snapshot)
        book.update_orderbook(_delta(11, price='.5050', delta='.20'))
        assert book.get_depth('TEST-MARKET', 'yes', 50.5) == .3
        assert book.get_depth('TEST-MARKET', 'yes', 50.6) == .2
        book.update_orderbook(_delta(12, price='.5050', delta='-.30'))
        assert book.get_depth('TEST-MARKET', 'yes', 50.5) == 0

    @pytest.mark.asyncio
    async def test_sdk_receives_fractional_exit_and_four_decimal_price(self):
        client = make_kalshi_client()
        client.remember_market_shard({'ticker': 'TEST', 'exchange_index': 0})
        client._closing = False
        client._update_activity = lambda: None
        client.client = SimpleNamespace(create_order_v2=AsyncMock(
            return_value=SimpleNamespace(to_dict=lambda: {'order_id': 'exit'})
        ))

        async def execute(operation, **kwargs):
            return await operation()

        client._execute_with_rate_limit = execute
        await client.create_order(ticker='TEST', side='yes', action='sell', count=.5,
                                  yes_price=50.5, time_in_force='immediate_or_cancel')
        request = client.client.create_order_v2.await_args.kwargs
        assert request['count'] == '0.50'
        assert request['price'] == '0.5050'
        assert request['side'] == 'ask'

    def test_rolling_risk_restores_and_counts_fractional_activity(self):
        import time
        from src.strategy.hard_risk import HardRiskController, HardRiskLimits
        risk = HardRiskController(HardRiskLimits(Decimal(100), 10, 1, Decimal(100)))
        risk.restore([{'fill_id': 'half', 'size': '.50', 'price_cents': '50.50', 'timestamp': time.time()}])
        assert risk.snapshot([])['contracts_last_minute'] == .5
        pending = [{'action': 'buy', 'size': .25, 'price': 50.5}]
        assert risk.reject_reason(size=.25, price_cents=50.5, pending_orders=pending) is None
        assert risk.reject_reason(size=.26, price_cents=50.5, pending_orders=pending) == 'max_contracts_per_minute'


class TestAggregatePositionMetrics:
    """Multiple entry orders must share one position's fees and exit metrics."""

    @pytest.mark.asyncio
    async def test_two_entries_full_exit_accounts_for_all_fees_and_closes_metrics(self):
        e, monitor, _ = await setup()
        try:
            await fill_order(e, monitor, 'entry-a', 'buy', 5)
            await fill_order(e, monitor, 'entry-b', 'buy', 5)
            assert list(e.metrics_tracker.open_trades) == ['entry-a']
            await fill_order(e, monitor, 'exit', 'sell', 10, fee='.20')
            assert not e.metrics_tracker.open_trades
            assert not await e.position_manager.get_all_positions()
            assert sum(t.pnl for t in e.metrics_tracker.trades) == pytest.approx(-.40)
            assert e.position_manager.daily_pnl == pytest.approx(-.40)
        finally:
            await e.ledger.close()

    @pytest.mark.asyncio
    async def test_partial_exit_additional_entry_and_durable_fee_recovery(self):
        e, monitor, _ = await setup()
        try:
            await fill_order(e, monitor, 'entry-a', 'buy', 5, price=40)
            await fill_order(e, monitor, 'entry-b', 'buy', 5, price=60)
            await fill_order(e, monitor, 'exit-a', 'sell', 5, fee='.10')
            state = await e.ledger.load_runtime_state()
            restored = PositionManager(1000, 300)
            await restored.restore_durable_state(state)
            e.position_manager = restored
            monitor.position_manager = restored
            position = await restored.get_position('TEST', 'yes')
            assert float(position['remaining_entry_fees']) == pytest.approx(.10)
            await fill_order(e, monitor, 'entry-c', 'buy', 5, price=40)
            await fill_order(e, monitor, 'exit-b', 'sell', 10, price=50, fee='.20')
            assert not e.metrics_tracker.open_trades
            assert sum(t.fees_paid for t in e.metrics_tracker.trades) == pytest.approx(.60)
            assert sum(t.pnl for t in e.metrics_tracker.trades) == pytest.approx(-.10)
            assert e.position_manager.daily_pnl == pytest.approx(-.10)
        finally:
            await e.ledger.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('action', ['buy', 'sell'])
    async def test_failed_fill_restores_aggregate_metrics_and_fees(self, action):
        e, monitor, _ = await setup()
        try:
            await fill_order(e, monitor, 'entry-a', 'buy', 5)
            original = e.ledger.commit_fill
            e.ledger.commit_fill = AsyncMock(side_effect=RuntimeError('commit failed'))
            with pytest.raises(RuntimeError):
                await fill_order(e, monitor, 'failed', action, 2)
            assert e.metrics_tracker.open_trades['entry-a'].quantity == 5
            assert len(e.metrics_tracker.trades) == 0
            assert float((await e.position_manager.get_position('TEST', 'yes'))['remaining_entry_fees']) == pytest.approx(.10)
            e.ledger.commit_fill = original
            m = e.trade_metadata['failed']
            fill = _fill(m, trade_id='fill-failed', size=2)
            fill.update(order_id='failed', fee_cost='.10')
            await e.handle_fill_update(fill)
            assert e.metrics_tracker.open_trades['entry-a'].quantity == (7 if action == 'buy' else 3)
        finally:
            await e.ledger.close()


class TestNetExecutionFills:
    @pytest.mark.asyncio
    async def test_net_evidence_is_atomic_with_sells_and_counts_partial_exits_once(self):
        executor, _, metadata = await _executor('sell')
        ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
        await ledger.initialize()
        executor.ledger = ledger
        quality = executor._quality_engine()
        recorder = ExecutionSampleRecorder(ledger, run_id='run', mode='live', dashboard_revision='rev')
        quality.sample_sink = recorder
        position = executor.position_manager.positions['TEST:yes']
        position.update(position_id='entry', lifetime_entry_quantity=10,
                        remaining_entry_fees='.10', entry_fees_known=True)
        try:
            first = _fill(metadata, 'first', 5)
            first['fee_cost'] = '.10'
            await executor.handle_fill_update(first)
            assert quality.net_execution_summary()['kalshi']['closed_positions'] == 0
            second = _fill(metadata, 'second', 5)
            second.update(fee_cost='.10', yes_price_dollars='.60')
            await executor.handle_fill_update(second)
            await executor.handle_fill_update(second)
            summary = quality.net_execution_summary()['kalshi']
            assert summary['closed_positions'] == 1
            assert summary['net_pnl_dollars'] == pytest.approx(.2)
            # No telemetry worker has run: these rows were committed with each fill.
            async with ledger.engine.connect() as connection:
                rows = (await connection.execute(select(execution_samples))).mappings().all()
            assert len(rows) == 2
            assert all(r['kind'] == 'realized_exit' and r['run_id'] == 'run' for r in rows)
            assert sum(r['details']['net_pnl_dollars'] for r in rows) == pytest.approx(.2)
        finally:
            await quality.close()
            await ledger.close()

    @pytest.mark.asyncio
    async def test_failed_fill_commit_cannot_leave_profitability_evidence_behind(self):
        ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
        await ledger.initialize()
        args = fill_arguments()
        args['fill']['trade'] = {
            'net_execution': dict(fill_id='fill-1', venue='kalshi', position_id='entry',
                                  entry_quantity=2, quantity=2, net_pnl_dollars=-1,
                                  fees_known=True, position_closed=True),
            'net_execution_run': dict(run_id='r', mode='live', dashboard_revision='rev'),
        }
        def fail_after_evidence(step):
            if step == 'outbox':
                raise RuntimeError('crash after net evidence insert')
        try:
            with pytest.raises(RuntimeError, match='crash after'):
                await ledger.commit_fill(**args, failure_injector=fail_after_evidence)
            async with ledger.engine.connect() as connection:
                assert (await connection.execute(select(execution_samples))).all() == []
            assert await ledger.commit_fill(**args)
            assert not await ledger.commit_fill(**args)
            async with ledger.engine.connect() as connection:
                assert len((await connection.execute(select(execution_samples))).all()) == 1
        finally:
            await ledger.close()


class TestPostCommitFillRecovery:
    """Failures after SQL commit must never undo a live position or realized exit."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize('action', ['buy', 'sell'])
    @pytest.mark.parametrize('failed_step', ['outbox', 'quality', 'terminal', 'terminal_persist'])
    async def test_committed_fill_survives_failure_and_retries_once(self, action, failed_step):
        executor, monitor, metadata = await _executor(action)
        ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
        await ledger.initialize()
        executor.ledger = ledger
        quality = executor._quality_engine()
        quality.record_fill = Mock(wraps=quality.record_fill)
        executor.hard_risk = Mock()
        metadata['terminal_status'] = 'canceled'
        metadata['terminal_fill_count'] = 5
        owner, method = {
            'outbox': (ledger, 'pending_outbox'),
            'quality': (quality, 'record_fill'),
            'terminal': (executor, '_finalize_terminal_order'),
            'terminal_persist': (ledger, 'sync_runtime_state'),
        }[failed_step]
        original = getattr(owner, method)
        failing = Mock(side_effect=RuntimeError('post-commit failure')) if failed_step == 'quality' else AsyncMock(
            side_effect=RuntimeError('post-commit failure')
        )
        setattr(owner, method, failing)
        fill = _fill(metadata, size=5)
        fill['fee_cost'] = '0.10'
        try:
            await executor.handle_fill_update(fill)
            assert (await executor.position_manager.get_position('TEST', 'yes'))['size'] == 5
            assert executor.position_manager.daily_pnl == pytest.approx(-.10)
            saved = await ledger.load_runtime_state()
            assert saved['positions'][0]['size'] == 5
            assert saved['processed_fill_ids'] == {'fill-1'}
            assert executor.processed_fill_ids == {'fill-1'}
            assert 'TEST:yes' in monitor.position_targets
            assert 'fill-1' in executor._committed_fill_work
            executor.hard_risk.record_fill.assert_called_once()

            setattr(owner, method, original)
            # Periodic recovery works even if the exchange never redelivers a fill.
            await executor._retry_committed_fill_work()
            await executor.handle_fill_update(fill)
            assert executor._committed_fill_work == {}
            assert (await executor.position_manager.get_position('TEST', 'yes'))['size'] == 5
            assert executor.position_manager.daily_pnl == pytest.approx(-.10)
            assert metadata['filled_size'] == 5
            assert metadata['terminal_reconciled']
            saved = await ledger.load_runtime_state()
            assert saved['reservations'] == []
            executor.hard_risk.record_fill.assert_called_once()
            quality.record_fill.assert_called_once()
            assert await ledger.pending_outbox() == []
        finally:
            await ledger.close()

    @pytest.mark.asyncio
    async def test_redelivered_fill_retries_post_commit_work_without_double_fill(self):
        executor, _monitor, metadata = await _executor()
        original = executor.ledger.pending_outbox
        executor.ledger.pending_outbox = AsyncMock(side_effect=RuntimeError('query failed'))
        fill = _fill(metadata, size=5)
        await executor.handle_fill_update(fill)
        executor.ledger.pending_outbox = original
        await executor.handle_fill_update(fill)
        assert executor._committed_fill_work == {}
        assert (await executor.position_manager.get_position('TEST', 'yes'))['size'] == 5
        assert len(executor.position_manager.trades) == 1

    @pytest.mark.asyncio
    async def test_reconciliation_daemon_retries_without_redelivery(self):
        executor, _monitor, metadata = await _executor()
        original = executor.ledger.pending_outbox
        executor.ledger.pending_outbox = AsyncMock(side_effect=RuntimeError('query failed'))
        await executor.handle_fill_update(_fill(metadata, size=5))
        executor.ledger.pending_outbox = original
        executor.running = True
        executor.reconciliation_interval_seconds = .05

        async def reconcile():
            assert executor._committed_fill_work == {}
            executor.running = False

        executor.run_continuous_reconciliation_once = AsyncMock(side_effect=reconcile)
        await executor._continuous_reconciliation_loop()
        executor.run_continuous_reconciliation_once.assert_awaited_once()


async def _durable(executor):
    state = await executor.ledger.load_runtime_state()
    orders = {order["client_order_id"]: order for order in state["orders"]}
    reservations = {row["client_order_id"] for row in state["reservations"]}
    return orders, reservations


class TestUnsentOrderCleanup:
    """Orders admitted but never submitted must not leak state in memory or the ledger."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("invalid", ["cleaned", "expired", "reservation", "edge", "validator_error"])
    async def test_invalid_queued_entry_never_reaches_client(self, invalid):
        executor = await _executor_unsent_order_cleanup()
        executor.submissions_enabled = True
        executor.kalshi_client.create_order = AsyncMock()
        await _buy(executor)
        request = executor.order_queue.get_nowait()
        if invalid == "cleaned":
            await executor._drop_order_state("new")
        elif invalid == "expired":
            executor.entry_max_age_seconds = -1
        elif invalid == "reservation":
            await executor.position_manager.release_pending_order("new")
        elif invalid == "edge":
            executor.entry_validator = AsyncMock(return_value="entry_edge_expired")
        else:
            executor.entry_validator = AsyncMock(side_effect=RuntimeError("validation unavailable"))
        await executor._process_order(request)
        executor.kalshi_client.create_order.assert_not_awaited()
        _assert_released(executor)
        assert "new" not in (await _durable(executor))[1]
        await executor.ledger.close()

    @pytest.mark.asyncio
    async def test_cleanup_during_validation_invalidates_submission(self):
        executor = await _executor_unsent_order_cleanup()
        await _buy(executor)
        request = executor.order_queue.get_nowait()

        async def cleanup(metadata):
            await executor._drop_order_state("new")

        executor.entry_validator = cleanup
        assert await executor._validate_entry_submission(request) == "entry_intent_missing"
        _assert_released(executor)
        await executor.ledger.close()

    @pytest.mark.asyncio
    async def test_fresh_reserved_intent_passes_but_changed_price_does_not(self):
        executor = await _executor_unsent_order_cleanup()
        await _buy(executor)
        request = executor.order_queue.get_nowait()
        assert await executor._validate_entry_submission({**request, "price": 41}) == "entry_intent_mismatch"
        assert await executor._validate_entry_submission(request) is None
        assert executor.trade_metadata["new"]["submission_started"] is True
        assert await executor._validate_entry_submission({"action": "sell"}) is None
        await executor.ledger.close()

    @pytest.mark.asyncio
    async def test_full_queue_rejects_before_anything_is_persisted(self):
        executor = await _executor_unsent_order_cleanup(max_queue_size=1)
        assert await _buy(executor, "first") == "first"

        assert await _buy(executor, "new", ticker="OTHER-MARKET") is None

        _assert_released(executor)
        orders, reservations = await _durable(executor)
        assert "new" not in orders
        assert reservations == {"first"}
        decision = (await _decisions(executor))["new:queue-rejected"]
        assert decision["reason"] == "order_queue_full"
        await executor.ledger.close()

    @pytest.mark.asyncio
    async def test_queue_filled_while_saving_marks_saved_order_discarded(self):
        executor = await _executor_unsent_order_cleanup(max_queue_size=1)
        real_sync = executor.ledger.admit_order
        saving = asyncio.Event()
        proceed = asyncio.Event()

        async def slow_sync(order, reservation):
            if order.get("client_order_id") == "new" and not saving.is_set():
                saving.set()
                await proceed.wait()
            await real_sync(order, reservation)

        executor.ledger.admit_order = slow_sync
        task = asyncio.create_task(_buy(executor, "new"))
        await saving.wait()
        executor.order_queue.put_nowait({"client_order_id": "someone-else"})
        proceed.set()

        assert await task is None
        _assert_released(executor)
        orders, reservations = await _durable(executor)
        assert orders["new"]["discarded"] is True
        assert "new" not in reservations
        assert "new:queue-rejected" in await _decisions(executor)
        await executor.ledger.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("error", [ConnectionError("db down"), OSError("disk"), RuntimeError("fence")])
    async def test_persistence_failure_releases_reservation_for_any_error(self, error):
        executor = await _executor_unsent_order_cleanup()
        executor.ledger.admit_order = AsyncMock(side_effect=error)

        assert await _buy(executor) is None

        _assert_released(executor)
        assert executor.order_queue.empty()
        await executor.ledger.close()

    @pytest.mark.asyncio
    async def test_decision_failure_after_save_discards_saved_order(self):
        executor = await _executor_unsent_order_cleanup()
        real_record = executor.ledger._record_decision

        async def fail_accept(connection, decision_id, *args):
            if decision_id.endswith(":accepted"):
                raise ConnectionError("db down")
            return await real_record(connection, decision_id, *args)

        executor.ledger._record_decision = fail_accept

        assert await _buy(executor) is None

        _assert_released(executor)
        orders, reservations = await _durable(executor)
        assert orders["new"]["discarded"] is True
        assert "new" not in reservations
        assert (await _decisions(executor))["new:metadata-rejected"]["reason"] == "order_tracking_failed"
        await executor.ledger.close()

    @pytest.mark.asyncio
    async def test_cleanup_failure_still_releases_memory_and_does_not_raise(self):
        executor = await _executor_unsent_order_cleanup(max_queue_size=1)
        assert await _buy(executor, "first") == "first"
        executor.ledger.sync_runtime_state = AsyncMock(side_effect=ConnectionError("db down"))
        executor.ledger.record_decision = AsyncMock(side_effect=ConnectionError("db down"))

        assert await _buy(executor, "new", ticker="OTHER-MARKET") is None

        _assert_released(executor)
        await executor.ledger.close()

    @pytest.mark.asyncio
    async def test_restart_does_not_restore_discarded_orders(self):
        ledger = TransactionalLedger("sqlite+aiosqlite:///:memory:")
        await ledger.initialize()
        executor = await _executor_unsent_order_cleanup(ledger=ledger)
        assert await _buy(executor, "kept") == "kept"
        real_record = ledger._record_decision

        async def fail_accept(connection, decision_id, *args):
            if decision_id == "dropped:accepted":
                raise ConnectionError("db down")
            return await real_record(connection, decision_id, *args)

        ledger._record_decision = fail_accept
        assert await _buy(executor, "dropped", ticker="OTHER-MARKET") is None
        ledger._record_decision = real_record
        orders, _reservations = await _durable(executor)
        assert set(orders) == {"kept", "dropped"}

        restarted = await _executor_unsent_order_cleanup(ledger=ledger)
        await restarted.start()
        try:
            assert "dropped" not in restarted.trade_metadata
            assert "kept" in restarted.trade_metadata
        finally:
            await restarted.stop()
            await ledger.close()

    @pytest.mark.asyncio
    async def test_dropping_a_partially_filled_order_keeps_it_restorable(self):
        executor = await _executor_unsent_order_cleanup()
        assert await _buy(executor) == "new"
        executor.trade_metadata["new"]["filled_size"] = 2

        await executor._drop_order_state("new")

        assert "discarded" not in executor.trade_metadata["new"]
        orders, _reservations = await _durable(executor)
        assert not orders["new"].get("discarded")
        await executor.ledger.close()


class TestRecoveryDrills:
    """Storage fault and real backup/restore acceptance, entirely in temporary databases."""

    @pytest.mark.asyncio
    async def test_backup_restore_preserves_exposure_cash_and_fill_deduplication(self, tmp_path):
        source, restored = tmp_path / 'original.db', tmp_path / 'restored.db'
        ledger = TransactionalLedger(f'sqlite+aiosqlite:///{source.as_posix()}')
        await ledger.initialize()
        assert await ledger.commit_fill(**fill_arguments())
        before = await ledger.load_runtime_state()
        # Backup a live WAL database using SQLite's backup API, then simulate a new host.
        backup_database(source, restored)
        await ledger.close()
        recovered = TransactionalLedger(f'sqlite+aiosqlite:///{restored.as_posix()}')
        try:
            await recovered.initialize()
            after = await recovered.load_runtime_state()
            assert after == before
            assert after['positions'][0]['size'] == 2
            assert Decimal(str(after['positions'][0]['total_cost_cents'])) == Decimal('83')
            assert Decimal(str(after['daily']['daily_pnl'])) == Decimal('-.03')
            assert not await recovered.commit_fill(**fill_arguments())
            assert await recovered.load_runtime_state() == after
        finally:
            await recovered.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('step', TransactionalLedger.COMMIT_STEPS)
    async def test_disk_full_rolls_back_every_fill_boundary_then_replays_once(self, tmp_path, step):
        ledger = TransactionalLedger(f'sqlite+aiosqlite:///{(tmp_path / "ledger.db").as_posix()}')
        await ledger.initialize()
        def disk_full(current):
            if current == step:
                raise OSError(errno.ENOSPC, 'injected disk full')
        try:
            with pytest.raises(OSError):
                await ledger.commit_fill(**fill_arguments(), failure_injector=disk_full)
            assert (await ledger.load_runtime_state())['processed_fill_ids'] == set()
            assert await ledger.commit_fill(**fill_arguments())
            assert not await ledger.commit_fill(**fill_arguments())
        finally:
            await ledger.close()


class TestLedgerRuntime:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('reported_fill_count', [0, 1])
    async def test_terminal_stream_finishes_before_http_response(self, reported_fill_count, caplog):
        from types import SimpleNamespace
        from src.storage.ledger import TransactionalLedger
        from src.strategy.executor import TradeExecutor
        from src.strategy.position_manager import PositionManager
        from tests.shadow.paper_exchange_helpers import Book, exchange, client, KX
        ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
        await ledger.initialize()
        book = Book()
        book.set(KX, asks=[(52, 10)], bids=[])
        paper, _, _ = exchange(book)
        paper_client = client(paper)
        manager = PositionManager(1000, 1000)
        await manager.add_position(KX, 'yes', 4, 50, .1)
        executor = TradeExecutor(paper_client, manager, ledger, submissions_enabled=False, paper_trading=True)
        original = paper_client.create_order

        async def delayed_response(**kwargs):
            response = await original(**kwargs)
            while executor._background_tasks:
                await asyncio.gather(*list(executor._background_tasks))
            response['order']['fill_count_fp'] = f'{reported_fill_count:.2f}'
            return response

        paper_client.create_order = delayed_response
        try:
            await executor.execute_trade(ticker=KX, side='yes', action='sell', price=48, size=4,
                                         edge=0, client_order_id='empty-exit')
            await executor._process_order(executor.exit_queue.get_nowait())
            assert 'unknown client_order_id' not in caplog.text
            assert 'empty-exit' not in executor.trade_metadata
            assert not await manager.get_pending_orders()
            assert (await manager.get_position(KX, 'yes'))['size'] == 4
            assert executor.fill_mismatch_count == reported_fill_count
            if reported_fill_count:
                assert executor._entries_blocked
        finally:
            await paper.close()
            await ledger.close()


def url(path):
    return f"sqlite+aiosqlite:///{path.as_posix()}"


class TestSqliteStorage:
    @pytest.mark.parametrize("value", [
        "postgresql+asyncpg://db/ledger", "sqlite+aiosqlite:///:memory:",
        "sqlite+aiosqlite:///", "sqlite+aiosqlite:///file:ledger?mode=memory&uri=true",
        "sqlite+aiosqlite://///server/share/ledger.db", "invalid", "sqlite+aiosqlite:///db?mode=ro",
    ])
    def test_runtime_config_rejects_nonpersistent_or_nonlocal_ledger(self, value):
        config = type("SQLiteConfig", (Config,), {"LEDGER_DATABASE_URL": value})
        assert any("LEDGER_DATABASE_URL" in error for error in config.validate())

    def test_live_mode_rejects_sqlite_outside_the_project(self, tmp_path):
        external_url = url(tmp_path / 'live.db')
        config = type("SQLiteConfig", (Config,), {
            'OPERATING_MODE': 'live', 'PAPER_TRADING': False, 'LEDGER_DATABASE_URL': external_url,
        })
        assert any('LEDGER_DATABASE_URL must use the project ledger' in error for error in config.validate())
        assert sqlite_database_path(external_url) == (tmp_path / 'live.db').as_posix()

    def test_project_ledger_refuses_a_symlink_outside_the_project(self, tmp_path):
        root = tmp_path / 'checkout'
        root.mkdir()
        outside = tmp_path / 'external'
        outside.mkdir()
        try:
            (root / 'data').symlink_to(outside, target_is_directory=True)
        except OSError as exc:
            pytest.skip(f'Symlinks unavailable: {exc}')
        with pytest.raises(ValueError, match='must resolve inside the project'):
            project_ledger_path(root)

    @pytest.mark.asyncio
    async def test_durable_pragmas_reapplied_after_reconnect(self, tmp_path):
        ledger = TransactionalLedger(url(tmp_path / "ledger.db"))
        try:
            for _ in range(2):
                await ledger.initialize()
                async with ledger.engine.connect() as connection:
                    for pragma, expected in [("journal_mode", "wal"), ("synchronous", 2), ("busy_timeout", 5000)]:
                        assert (await connection.exec_driver_sql(f"PRAGMA {pragma}")).scalar() == expected
                await ledger.engine.dispose()
        finally:
            await ledger.close()

    @pytest.mark.asyncio
    async def test_concurrent_fills_are_applied_once_across_connections(self, tmp_path):
        ledgers = [TransactionalLedger(url(tmp_path / "ledger.db")) for _ in range(2)]
        try:
            await asyncio.gather(*(ledger.initialize() for ledger in ledgers))
            results = await asyncio.gather(*(
                ledgers[i % 2].commit_fill(**fill_arguments()) for i in range(20)
            ))
            assert results.count(True) == 1
            async with ledgers[0].engine.connect() as connection:
                assert await connection.scalar(select(func.count()).select_from(fills)) == 1
        finally:
            for ledger in ledgers:
                await ledger.close()

    @pytest.mark.asyncio
    async def test_concurrent_lease_acquisition_has_one_owner(self, tmp_path):
        ledgers = [TransactionalLedger(url(tmp_path / "ledger.db")) for _ in range(2)]
        leases = [DatabaseLeaderLease(ledger, lease_key="account:7", owner_id=str(i)) for i, ledger in enumerate(ledgers)]
        try:
            results = await asyncio.gather(*(lease.acquire() for lease in leases), return_exceptions=True)
            assert sum(isinstance(result, LeaseUnavailable) for result in results) == 1
            assert sum(lease.state is not None for lease in leases) == 1
        finally:
            for lease, ledger in zip(leases, ledgers):
                await lease.stop()
                await ledger.close()

    def test_backup_includes_wal_and_never_overwrites(self, tmp_path):
        source, destination = tmp_path / "ledger.db", tmp_path / "backup.db"
        with sqlite3.connect(source) as writer:
            writer.execute("PRAGMA journal_mode=WAL")
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute("CREATE TABLE history (value TEXT)")
            writer.execute("INSERT INTO history VALUES ('preserve me')")
            writer.commit()
            assert Path(str(source) + "-wal").stat().st_size > 0
            backup_database(source, destination)
            with sqlite3.connect(destination) as reader:
                assert reader.execute("SELECT value FROM history").fetchall() == [("preserve me",)]
            with pytest.raises(FileExistsError):
                backup_database(source, destination)
            with pytest.raises(FileExistsError):
                backup_database(source, source)

    @pytest.mark.asyncio
    async def test_migration_preserves_existing_fills_and_backups(self, tmp_path):
        path = tmp_path / "ledger.db"
        ledger = TransactionalLedger(url(path))
        try:
            await ledger.initialize()
            await ledger.commit_fill(**fill_arguments())
            before = await ledger.load_runtime_state()
        finally:
            await ledger.close()
        backup = await migrate_database(url(path))
        assert backup.is_file()
        with sqlite3.connect(backup) as reader:
            assert reader.execute("SELECT count(*) FROM fills").fetchone()[0] == 1
        restored = TransactionalLedger(url(path))
        try:
            await restored.initialize()
            assert await restored.load_runtime_state() == before
            assert not await restored.commit_fill(**fill_arguments())
        finally:
            await restored.close()
        second_backup = await migrate_database(url(path))
        assert second_backup != backup

    @pytest.mark.asyncio
    async def test_migration_refuses_old_integer_quantity_ledgers(self, tmp_path):
        # Old ledgers stored contract quantities as INTEGER; they are not converted.
        path = tmp_path / "ledger.db"
        ledger = TransactionalLedger(url(path))
        old = MetaData()
        for table in metadata.sorted_tables:
            table.to_metadata(old)
        old.tables["fills"].c["size"].type = Integer()
        try:
            async with ledger.engine.begin() as connection:
                await connection.run_sync(old.create_all)
        finally:
            await ledger.close()
        with pytest.raises(RuntimeError, match="fills.size requires NUMERIC"):
            await migrate_database(url(path))
        with sqlite3.connect(path) as reader:
            assert dict((row[1], row[2]) for row in reader.execute("PRAGMA table_info(fills)"))["size"] == "INTEGER"

    @pytest.mark.asyncio
    async def test_migration_refuses_active_writer(self, tmp_path):
        path = tmp_path / "ledger.db"
        ledger = TransactionalLedger(url(path))
        lease = DatabaseLeaderLease(ledger, lease_key="account", owner_id="owner")
        try:
            await lease.acquire()
            with pytest.raises(RuntimeError, match="Stop the bot"):
                await migrate_database(url(path))
        finally:
            await lease.stop()
            await ledger.close()

    @pytest.mark.asyncio
    async def test_migration_rolls_back_unknown_schema(self, tmp_path):
        path = tmp_path / "ledger.db"
        with sqlite3.connect(path) as connection:
            connection.execute("CREATE TABLE orders (client_order_id TEXT PRIMARY KEY, custom_history TEXT)")
            connection.execute("INSERT INTO orders VALUES ('original', 'retain this')")
        with pytest.raises(RuntimeError, match="Unsupported ledger schema: orders missing"):
            await migrate_database(url(path))
        with sqlite3.connect(path) as connection:
            assert connection.execute("SELECT * FROM orders").fetchall() == [("original", "retain this")]



@pytest.mark.asyncio
async def test_slow_write_lock_is_logged_with_connection_and_statements(tmp_path, monkeypatch, caplog):
    import logging
    import src.storage.ledger as ledger_module
    from src.storage.ledger import TransactionalLedger

    ledger = TransactionalLedger(f"sqlite+aiosqlite:///{(tmp_path / 'l.db').as_posix()}", name="retention")
    await ledger.initialize()
    monkeypatch.setattr(ledger_module, "SLOW_WRITE_LOCK_SECONDS", 0.0)
    with caplog.at_level(logging.WARNING, logger="src.storage.ledger"):
        async with ledger.engine.begin() as connection:
            await connection.exec_driver_sql("SELECT 1")
    messages = [r.getMessage() for r in caplog.records if "Slow SQLite write lock" in r.getMessage()]
    assert messages and "retention connection" in messages[-1]
    assert "committed" in messages[-1] and "first: SELECT 1" in messages[-1]
    monkeypatch.setattr(ledger_module, "SLOW_WRITE_LOCK_SECONDS", 1.0)
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="src.storage.ledger"):
        async with ledger.engine.begin() as connection:
            await connection.exec_driver_sql("SELECT 1")
    assert not [r for r in caplog.records if "Slow SQLite write lock" in r.getMessage()]
    await ledger.close()
