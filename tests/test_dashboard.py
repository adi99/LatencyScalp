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
from tests.dashboard_session import login, admin_store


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
                details={'operating_mode':'replay','execution_context':{'sport':'basketball'},'secret':'never-serialize-me'},updated_at=now))
        await connection.execute(insert(position_cost_lots).values(position_key='TEST-BASKETBALL:yes',ticker='TEST-BASKETBALL',side='yes',
            size=2,cost_cents=100,realized_pnl=0,details={'remaining_entry_fees':'.02','entry_time':now.isoformat(),'risk_context':{'sport':'basketball','operating_mode':'replay'}},updated_at=now))
        for i in range(2):
            await connection.execute(insert(fills).values(exchange_fill_id=f'fill-{i}',event_id=f'event-{i}',client_order_id='order-0',ticker='TEST-BASKETBALL',
                side='yes',action='sell',size=2,price_cents=60,fee=.02,raw_payload={'api_key':'hidden'},processed_at=now))
            details = {'operating_mode':'replay','sport':'basketball'}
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


def test_exposure_projection_uses_recorded_game_identity_and_reservations(reader):
    with sqlite3.connect(reader.path) as db:
        row = db.execute('SELECT details FROM position_cost_lots').fetchone()
        import json
        data = json.loads(row[0])
        data['risk_context'].update(pinnacle_event_id='fixture-123', pinnacle_role='home')
        db.execute('UPDATE position_cost_lots SET details=?', (json.dumps(data),))
        db.execute("INSERT INTO capital_reservations(client_order_id,ticker,side,action,size,price_cents,exposure,details,updated_at) VALUES(?,?,?,?,?,?,?,?,?)",
                   ('pending', 'PM-123', 'yes', 'buy', 10, 50, 5, '{}', '2026-10-17'))
    result = reader.snapshot()
    position = result['positions'][0]
    assert position['game_id'] == 'fixture-123' and position['game_id_source'] == 'pinnacle'
    assert position['outcome'] == 'home'
    assert position['exit_state'].startswith('Unavailable')
    venues = {r['venue']: r for r in result['venue_exposure']}
    assert Decimal(venues['polymarket']['reserved_principal']) == 5
    assert Decimal(venues['kalshi']['open_cost']) == 1
    assert venues['kalshi']['available_cash'] is None


def test_pnl_scopes_preserve_missing_accounting_and_sum_beyond_latest_page(reader):
    with sqlite3.connect(reader.path) as db:
        for i in range(30):
            fill_id = f'live-{i}'
            db.execute("INSERT INTO fills(exchange_fill_id,event_id,client_order_id,ticker,side,action,size,price_cents,fee,raw_payload,processed_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                       (fill_id, fill_id, 'order-0', 'TEST', 'yes', 'sell', 1, 60, 0, '{}', '2026-10-17'))
            db.execute("INSERT INTO trade_records(exchange_fill_id,details,created_at) VALUES(?,?,?)",
                       (fill_id, json.dumps({'operating_mode': 'live', 'exit_accounting': {'net_pnl': '0.10'}}), '2026-10-17'))
        db.execute("UPDATE trade_records SET details='{}' WHERE exchange_fill_id='fill-1'")
        # A mode the engine no longer records (retired demo runs) counts as unknown.
        db.execute("INSERT INTO fills(exchange_fill_id,event_id,client_order_id,ticker,side,action,size,price_cents,fee,raw_payload,processed_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                   ('demo-0', 'demo-0', 'order-0', 'TEST', 'yes', 'sell', 1, 60, 0, '{}', '2026-10-17'))
        db.execute("INSERT INTO trade_records(exchange_fill_id,details,created_at) VALUES(?,?,?)",
                   ('demo-0', json.dumps({'operating_mode': 'demo', 'exit_accounting': {'net_pnl': '1'}}), '2026-10-17'))
    data = reader.snapshot()
    scopes = data['pnl_scopes']
    assert scopes['live']['exit_count'] == scopes['live']['accounted_exits'] == 30
    assert Decimal(scopes['live']['realized_exit_pnl']) == Decimal('3')
    assert len(scopes['live']['recent_exits']) == 25
    assert scopes['unknown']['exit_count'] == 2
    assert scopes['unknown']['accounted_exits'] == 1
    assert 'demo' not in scopes
    assert scopes['shadow']['realized_exit_pnl'] is None
    assert scopes['all']['exit_count'] == 33
    assert scopes['all']['accounted_exits'] == 32
    assert Decimal(scopes['all']['realized_exit_pnl']) == Decimal('4.16')
    assert Decimal(data['daily_pnl']) == Decimal('.16')
    assert data['daily_accounting_count'] == 2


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
    page=reader.page('orders',limit=1,offset=1,search='BASKET',mode='replay')
    assert page['total']==3 and len(page['items'])==1
    assert reader.page('orders',mode='live')['total']==0
    with pytest.raises(ValueError): reader.page('orders',mode='demo')
    assert reader.page('orders',search="' OR 1=1 --")['total']==0
    with pytest.raises(ValueError): reader.page('orders',limit=101)
    with pytest.raises(ValueError): reader.page('orders',offset=-1)


@pytest.mark.asyncio
async def test_http_authentication_stream_and_offline_history(reader):
    app=create_app(reader, admin_store('test-token'),control_url='http://127.0.0.1:1',interval=.05)
    async with TestClient(TestServer(app)) as client:
        assert (await client.get('/api/snapshot')).status==401
        assert (await login(client, 'wrong')).status==401
        assert (await client.post('/api/session',json={'token':'test-token'},headers={'Origin':'https://wrong.example'})).status==403
        session=await login(client, 'test-token')
        assert session.status==200
        assert session.cookies['monitor_session']['httponly']
        assert session.cookies['monitor_session']['samesite']=='Strict'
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


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['replay', 'live', 'shadow'])
async def test_dashboard_equity_and_marks_retain_engine_mode(reader, mode):
    from aiohttp import web
    import time
    async def status(request):
        return web.json_response({'operating_mode': mode, 'trading_venues': 'both',
            'position_marks': {'TEST-BASKETBALL:yes': {'observed_at': time.time(), 'quantity': 2, 'bid_cents': 60, 'exit_fee': '.02'}},
            'reconciliation': {'status': 'completed', 'user_data_as_of': '2026-10-18T12:00:00Z',
                               'equity': {'account_equity_cents': '12345'}}})
    engine = web.Application()
    engine.router.add_get('/status', status)
    async with TestServer(engine) as control:
        app = create_app(reader, admin_store('test-token'), control_url=str(control.make_url('')).rstrip('/'))
        async with TestClient(TestServer(app)) as client:
            await login(client, 'test-token')
            data = await (await client.get('/api/snapshot')).json()
            assert data['engine_online']
            assert (data['positions'][0]['unrealized_pnl'] is not None) == (mode == 'replay')
            if mode != 'live':
                assert 'account_equity' not in data
            else:
                assert data['account_equity'] == {'value': '123.45', 'mode': mode, 'venues': 'both',
                    'as_of': '2026-10-18T12:00:00Z', 'reconciliation_status': 'completed'}
