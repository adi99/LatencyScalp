"""Monitoring reads committed accounting; the server cannot submit trades."""
import asyncio
import json
import sqlite3
from datetime import datetime, timezone
from decimal import Decimal

import pytest
import pytest_asyncio
from aiohttp.test_utils import TestClient, TestServer
from sqlalchemy import insert
from src.storage.ledger import TransactionalLedger, orders, fills, trade_records, position_cost_lots, daily_accounting
from src.dashboard.queries import LedgerReader
from src.dashboard.server import create_app


@pytest_asyncio.fixture
async def reader(tmp_path):
    path = tmp_path / 'monitor.db'
    ledger = TransactionalLedger('sqlite+aiosqlite:///' + path.as_posix())
    await ledger.initialize()
    now = datetime.now(timezone.utc)
    async with ledger.engine.begin() as connection:
        for i in range(3):
            await connection.execute(insert(orders).values(client_order_id=f'order-{i}', ticker='TEST-BASKETBALL', side='yes', action='sell',
                price_cents=60,quantity=4,filled_quantity=2,fees=.03,status='cancelled',
                details={'operating_mode':'demo','execution_context':{'sport':'basketball'},'secret':'never-serialize-me'},updated_at=now))
        await connection.execute(insert(position_cost_lots).values(position_key='TEST-BASKETBALL:yes',ticker='TEST-BASKETBALL',side='yes',
            size=2,cost_cents=100,realized_pnl=0,details={'remaining_entry_fees':'.02','entry_time':now.isoformat(),'risk_context':{'sport':'basketball','operating_mode':'demo'}},updated_at=now))
        for i in range(2):
            await connection.execute(insert(fills).values(exchange_fill_id=f'fill-{i}',event_id=f'event-{i}',client_order_id='order-0',ticker='TEST-BASKETBALL',
                side='yes',action='sell',size=2,price_cents=60,fee=.02,raw_payload={'api_key':'hidden'},processed_at=now))
            details = {'operating_mode':'demo','sport':'basketball'}
            if i == 0:
                details['exit_accounting']={'entry_cost':'1','entry_fees':'.02','exit_fees':'.02','net_pnl':'.16','position_closed':False,'reason':'convergence'}
            await connection.execute(insert(trade_records).values(exchange_fill_id=f'fill-{i}',details=details,created_at=now))
        await connection.execute(insert(daily_accounting).values(accounting_day=now.date(),net_realized_pnl=Decimal('.16'),fees=Decimal('.04'),trade_count=2,updated_at=now))
    await ledger.close()
    return LedgerReader(path)


def test_missing_database_is_not_created(tmp_path):
    path=tmp_path/'missing.db'
    with pytest.raises(sqlite3.OperationalError):
        LedgerReader(path).snapshot()
    assert not path.exists()


@pytest.mark.asyncio
async def test_read_model_preserves_partial_exit_and_unknown_accounting(reader):
    before=reader.path.read_bytes()
    data=reader.snapshot()
    assert data['positions_total']==1
    assert Decimal(data['exposure'])==1
    assert Decimal(data['daily_pnl'])==Decimal('.16')
    assert data['positions'][0]['unrealized_pnl'] is None
    old,new=data['trades']['items']
    assert old['net_pnl'] is None and old['status']=='Executed exit'
    assert Decimal(new['net_pnl'])==Decimal('.16') and new['status']=='Partial exit'
    assert 'secret' not in json.dumps(data) and 'hidden' not in json.dumps(data)
    assert before==reader.path.read_bytes()
    with reader.connect() as connection:
        with pytest.raises(sqlite3.OperationalError):
            connection.execute('DELETE FROM orders')
    connection.close()


@pytest.mark.asyncio
async def test_pagination_and_mode_filter(reader):
    page=reader.page('orders',limit=1,offset=1,search='BASKET',mode='demo')
    assert page['total']==3 and len(page['items'])==1
    assert reader.page('orders',mode='live')['total']==0
    assert reader.page('orders',search="' OR 1=1 --")['total']==0
    with pytest.raises(ValueError): reader.page('orders',limit=101)
    with pytest.raises(ValueError): reader.page('orders',offset=-1)


@pytest.mark.asyncio
async def test_http_authentication_stream_and_offline_history(reader):
    app=create_app(reader,'test-token',control_url='http://127.0.0.1:1',interval=.05)
    async with TestClient(TestServer(app)) as client:
        assert (await client.get('/api/snapshot')).status==401
        assert (await client.post('/api/session',json={'token':'wrong'})).status==401
        assert (await client.post('/api/session',json={'token':'test-token'},headers={'Origin':'https://wrong.example'})).status==403
        login=await client.post('/api/session',json={'token':'test-token'})
        assert login.status==200
        assert login.cookies['monitor_session']['httponly']
        assert login.cookies['monitor_session']['samesite']=='Strict'
        assert (await client.get('/api/orders?limit=999')).status==400
        response=await client.get('/api/trades')
        assert (await response.json())['total']==2
        ws=await client.ws_connect('/api/stream')
        first=await ws.receive_json(timeout=2)
        next_event=await ws.receive_json(timeout=2)
        assert next_event['sequence']>first['sequence']
        assert next_event['ledger_available'] is True
        assert next_event['engine_online'] is False
        assert next_event['positions'][0]['bid'] is None
        assert (await client.post('/api/pause')).status==404
        await client.delete('/api/session')
        assert (await client.get('/api/orders')).status==401
        from aiohttp import WSMsgType
        for _ in range(5):
            message = await ws.receive(timeout=2)
            if message.type in (WSMsgType.CLOSE, WSMsgType.CLOSED):
                break
        else:
            pytest.fail('Logged-out socket retained access')
        await ws.close()

@pytest.mark.asyncio
async def test_executor_persists_exact_partial_exit_accounting(tmp_path):
    from tests.test_terminal_order_reconciliation import _executor, _fill
    from sqlalchemy import select
    e, monitor, order = await _executor('sell')
    ledger = TransactionalLedger('sqlite+aiosqlite:///' + (tmp_path/'fills.db').as_posix())
    await ledger.initialize()
    e.ledger = ledger
    position=e.position_manager.positions['TEST:yes']
    position['remaining_entry_fees']='.20'
    position['risk_context']={'sport':'basketball'}
    for i in range(2):
        fill=_fill(order,trade_id=f'exit-{i}',size=5)
        fill['yes_price_dollars']='0.6000'
        fill['fee_cost']='0.10'
        await e.handle_fill_update(fill)
        await e.handle_fill_update(fill)
    async with ledger.engine.connect() as c:
        rows=(await c.execute(select(trade_records).order_by(trade_records.c.id))).mappings().all()
    assert len(rows)==2
    closes=[r['details']['exit_accounting'] for r in rows]
    assert [r['position_closed'] for r in closes]==[False,True]
    assert sum(Decimal(r['entry_cost']) for r in closes)==Decimal('5')
    assert sum(Decimal(r['entry_fees']) for r in closes)==Decimal('.20')
    assert sum(Decimal(r['net_pnl']) for r in closes)==Decimal('.60')
    assert all(r['details']['sport']=='basketball' for r in rows)
    await ledger.close()

@pytest.mark.asyncio
async def test_monitoring_marks_never_value_stale_books(monkeypatch):
    from unittest.mock import Mock
    from tests.test_main_orchestration import _bot
    bot=_bot()
    bot.orderbook_manager.is_stale=Mock(return_value=True)
    bot.orderbook_manager.get_best_bid=Mock(return_value=55)
    bot.fee_calculator.calculate_one_way_fees=Mock(return_value=.1)
    position={'ticker':'HOME','side':'yes','size':10}
    assert bot._monitoring_marks([position])=={}
    bot.orderbook_manager.is_stale.return_value=False
    marks=bot._monitoring_marks([position])
    assert marks['HOME:yes']['bid_cents']==55
    bot.fee_calculator.calculate_one_way_fees.assert_called_once_with(price=55,size=10,side='yes',is_maker=False,ticker='HOME')
