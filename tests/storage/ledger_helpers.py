"""Shared builders for test_ledger.py (transactionalLedger: admission, fills, recovery and SQLite storage); other test modules use them too."""
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from sqlalchemy import select

from src.storage.ledger import TransactionalLedger, strategy_decisions
from src.strategy.executor import TradeExecutor
from src.strategy.position_manager import PositionManager
from src.utils.metrics_tracker import MetricsTracker
from tests._ledger_crash_worker import sample_order, sample_state
from tests.strategy.executor.reconciliation_helpers import _fill, _executor


def fill_arguments():
    return {
        "fill": {
            "exchange_fill_id": "fill-1", "event_id": "fill:fill-1",
            "client_order_id": "client-1", "exchange_order_id": "order-1",
            "ticker": "KXTEST-YES", "side": "yes", "action": "buy",
            "size": 2, "price_cents": 41.5, "fee": 0.03,
        },
        "raw_payload": {"type": "fill", "trade_id": "fill-1"},
        "checkpoints": ["metadata_accounted", "position_applied", "fee_accounted"],
        "runtime_state": sample_state(),
        "order": sample_order(),
        "outbox_events": [{"topic": "metrics", "payload": {"fill_id": "fill-1"}}],
    }


def admission():
    order = {**sample_order(), 'client_order_id': 'new', 'order_id': None,
             'filled_size': 0, 'fees_paid': 0, 'status': 'pending'}
    reservation = {**sample_state()['reservations'][0], 'client_order_id': 'new', 'size': 3}
    return order, reservation


async def rows(ledger, table):
    async with ledger.engine.connect() as connection:
        return [dict(row) for row in (await connection.execute(select(table))).mappings()]


async def setup():
    e, monitor, first = await _executor()
    if getattr(e, 'ledger', None) is not None:
        await e.ledger.close()  # replaced below; do not leak its engine
    e.ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
    await e.ledger.initialize()
    e.metrics_tracker = MetricsTracker('.aggregate-test-unused.json')
    e.metrics_tracker._maybe_write = AsyncMock()
    return e, monitor, first


async def fill_order(e, monitor, key, action, size, price=50, fee='.10'):
    m = dict(client_order_id=key, order_id=key, ticker='TEST', side='yes',
             action=action, price=price, quantity=size, filled_size=0, fees_paid=0.,
             pinnacle_price=.70, edge=.2, exit_monitor=monitor)
    e._store_order_metadata(key, m)
    e.order_metadata_by_order_id[key] = m
    fill = _fill(m, trade_id='fill-' + key, size=size)
    fill.update(order_id=key, yes_price_dollars=str(price / 100), fee_cost=fee)
    await e.handle_fill_update(fill)
    await e.handle_fill_update(fill)


async def _executor_unsent_order_cleanup(*, ledger=None, max_queue_size=10):
    if ledger is None:
        ledger = TransactionalLedger("sqlite+aiosqlite:///:memory:")
        await ledger.initialize()
    client = SimpleNamespace(block_new_entries=Mock())
    executor = TradeExecutor(
        client, PositionManager(1000, 300), ledger,
        submissions_enabled=False,
        metrics_file=".ledger-test-data/unsent-order-metrics.json",
        max_queue_size=max_queue_size,
    )
    return executor


async def _buy(executor, client_order_id="new", ticker="TEST-MARKET", size=4):
    return await executor.execute_trade(
        ticker=ticker, side="yes", action="buy", price=40, size=size,
        edge=.1, sizing_edge=.1, pinnacle_price=.5, kalshi_price=.4,
        client_order_id=client_order_id,
    )


def _assert_released(executor, client_order_id="new"):
    assert client_order_id not in executor.position_manager.pending_orders
    assert client_order_id not in executor.pending_client_order_ids
    assert client_order_id not in executor.trade_metadata


async def _decisions(executor):
    from sqlalchemy import select
    from src.storage.ledger import strategy_decisions
    async with executor.ledger.engine.connect() as connection:
        rows = (await connection.execute(select(strategy_decisions))).mappings().all()
    return {row["decision_id"]: row for row in rows}
