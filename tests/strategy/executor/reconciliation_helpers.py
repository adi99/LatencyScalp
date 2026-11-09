"""Shared builders for test_reconciliation.py (tradeExecutor reconciliation with the exchanges); other test modules use them too."""
import asyncio
import time
from datetime import datetime, timezone, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from src.storage.ledger import TransactionalLedger
from src.strategy.executor import TradeExecutor
from src.strategy.exit_monitor import PositionExitMonitor
from src.strategy.position_manager import PositionManager
from tests.factories import make_executor
from tests.ledger_stub import LedgerStub


async def _executor(action='buy', side='yes'):
    e = make_executor()
    e.ledger = LedgerStub()
    e._fill_effect_states = {}
    e.position_manager = PositionManager(1000, 300)
    e.kalshi_client = SimpleNamespace()
    e.pending_lock = asyncio.Lock()
    e.pending_client_order_ids = {'client-1': (time.time(), 0)}
    e.trade_metadata = {}
    e.order_metadata_by_order_id = {}
    e.unmatched_fills_by_order_id = {}
    e.unmatched_fill_ids = set()
    e.processed_fill_ids = set()
    e._trade_metadata_max_size = 10000
    e.fill_mismatch_count = 0
    e.fill_mismatch_callbacks = []
    e.metrics_tracker = SimpleNamespace(
        open_trades={}, record_trade_entry=AsyncMock(),
        record_partial_exit=AsyncMock(), record_trade_exit=AsyncMock(),
    )
    monitor = PositionExitMonitor(e.position_manager, None, e, None)
    if action == 'sell':
        await e.position_manager.add_position('TEST', side, 10, 50, .2)
        monitor.register_position('TEST', side, 50, 65, 'old-entry')
        monitor.pending_exit_orders[f'TEST:{side}'] = ('client-1', time.time())
    await e.position_manager.reserve_pending_order(
        client_order_id='client-1', ticker='TEST', side=side,
        action=action, size=10, price=50, edge=.2,
    )
    metadata = dict(
        client_order_id='client-1', order_id='exchange-1', ticker='TEST',
        side=side, action=action, price=50, quantity=10, edge=.2,
        pinnacle_price=.65, kalshi_price=.5, filled_size=0, fees_paid=0.,
        exit_monitor=monitor, close_reason='timeout' if action == 'sell' else None,
    )
    e._store_order_metadata('client-1', metadata)
    e.order_metadata_by_order_id['exchange-1'] = metadata
    return e, monitor, metadata


def _fill(metadata, trade_id='fill-1', size=5):
    outcome, book = TradeExecutor._expected_canonical_direction(metadata['side'], metadata['action'])
    return dict(
        trade_id=trade_id, order_id='exchange-1', market_ticker='TEST',
        outcome_side=outcome, book_side=book, count_fp=f'{size}.00',
        **{f"{metadata['side']}_price_dollars": '0.5000'},
        is_taker=True, fee_cost='0.00',
    )


async def _terminal(e, status='canceled', **extra):
    e._handle_order_update({'msg': dict(
        order_id='exchange-1', client_order_id='client-1', status=status, **extra,
    )})
    await asyncio.sleep(0)
    await asyncio.sleep(0)


def _as_of(seconds_from_now=0):
    return {
        "as_of_time": (
            datetime.now(timezone.utc) + timedelta(seconds=seconds_from_now)
        ).isoformat()
    }


async def _executor_continuous_reconciliation(*, positions=None, orders=None, fills=None, balance=None):
    client = SimpleNamespace(
        get_user_data_timestamp=AsyncMock(return_value=_as_of()),
        get_positions=AsyncMock(return_value={"positions": positions or []}),
        get_orders=AsyncMock(return_value={"orders": orders or []}),
        get_fills=AsyncMock(return_value={"fills": fills or []}),
        get_balance=AsyncMock(return_value=balance or {
            "balance": 10_000, "portfolio_value": 0,
        }),
        block_new_entries=Mock(),
    )
    ledger = TransactionalLedger("sqlite+aiosqlite:///:memory:")
    await ledger.initialize()
    manager = PositionManager(1000, 300)
    executor = TradeExecutor(
        client, manager, ledger, submissions_enabled=True,
        metrics_file=".ledger-test-data/reconciliation-metrics.json",
    )
    executor.reconciliation_lag_timeout_seconds = 0
    return executor
