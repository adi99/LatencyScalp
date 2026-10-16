"""Kalshi's 0.01-contract quantities and 0.0001-dollar prices remain intact."""
from decimal import Decimal
from unittest.mock import AsyncMock
from types import SimpleNamespace

import pytest
from sqlalchemy import select

from src.storage.ledger import fills, orders, capital_reservations
from src.strategy.executor import TradeExecutor
from src.strategy.position_manager import PositionManager
from src.kalshi.websocket import KalshiOrderbookManager
from src.kalshi.async_client import KalshiAsyncClient
from tests.test_aggregate_position_metrics import setup
from tests.test_terminal_order_reconciliation import _fill
from tests.test_emergency_exits import setup as exit_setup
from tests.factories import make_executor, make_kalshi_client


@pytest.mark.parametrize('count', ['0.01', '0.50', '1.50', '278.00'])
def test_fill_and_terminal_quantities(count):
    assert TradeExecutor._contracts_from_fp(count) == float(count)
    assert TradeExecutor._terminal_fill_count({'fill_count': count}) == float(count)


@pytest.mark.parametrize('price,cents', [('0.5050', 50.5), ('0.0001', .01), ('0.9999', 99.99)])
def test_fill_prices_preserve_subcent_ticks(price, cents):
    parser = make_executor()
    assert parser._extract_fill_price({'yes_price_dollars': price}, 'yes') == cents
    assert KalshiOrderbookManager._price_to_cents(price) == cents


@pytest.mark.parametrize('signed,side', [('0.50', 'yes'), ('-0.50', 'no')])
def test_exchange_fractional_positions(signed, side):
    position = TradeExecutor._extract_exchange_position({
        'ticker': 'TEST', 'position_fp': signed, 'market_exposure_dollars': '.2525',
    })
    assert position['size'] == .5
    assert position['entry_price'] == 50.5
    assert position['side'] == side


@pytest.mark.asyncio
async def test_fractional_fills_recover_and_exit_with_exact_cost_and_fees():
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
async def test_timeout_sells_fractional_bid_depth():
    monitor, position, book, _ = exit_setup(size=.5, depth=.25, reason='timeout')
    book.bid, book.ask = 49.5, 50.5
    condition = await monitor._check_exit_conditions(position)
    assert condition.should_exit
    assert condition.exit_size == .25
    await monitor._execute_exit(position, condition)
    assert monitor.executor.execute_trade.await_args.kwargs['size'] == .25
    assert monitor.executor.execute_trade.await_args.kwargs['price'] == 49.5


def test_orderbook_keeps_distinct_ticks_and_fractional_deltas():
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
async def test_sdk_receives_fractional_exit_and_four_decimal_price():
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


def test_rolling_risk_restores_and_counts_fractional_activity():
    import time
    from src.strategy.hard_risk import HardRiskController, HardRiskLimits
    risk = HardRiskController(HardRiskLimits(Decimal(100), 10, 1, Decimal(100)))
    risk.restore([{'fill_id': 'half', 'size': '.50', 'price_cents': '50.50', 'timestamp': time.time()}])
    assert risk.snapshot([])['contracts_last_minute'] == .5
    pending = [{'action': 'buy', 'size': .25, 'price': 50.5}]
    assert risk.reject_reason(size=.25, price_cents=50.5, pending_orders=pending) is None
    assert risk.reject_reason(size=.26, price_cents=50.5, pending_orders=pending) == 'max_contracts_per_minute'
