"""Dashboard ledger reads: snapshots and ledger selection."""

from contextlib import closing, contextmanager
from datetime import datetime, timezone, timedelta
from decimal import Decimal
import json
import sqlite3

from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
import pytest

from src.dashboard.bankroll import BankrollHistory, trading_cash
from src.dashboard.operations import Journal
from src.dashboard.preferences import Preferences
from src.dashboard.queries import LedgerReader, ActiveLedgerReader
from src.dashboard.server import create_app
from src.storage.bankroll import venue_bankroll
from src.storage.ledger import TransactionalLedger, trade_records
from tests.dashboard.queries_helpers import ledger, reader
from tests.dashboard_session import login, admin_store


class TestDashboard:
    """Monitoring reads committed accounting; the server cannot submit trades."""

    def test_missing_database_is_not_created(self, tmp_path):
        path=tmp_path/'missing.db'
        with pytest.raises(sqlite3.OperationalError):
            LedgerReader(path).snapshot()
        assert not path.exists()

    def test_exposure_projection_uses_recorded_game_identity_and_reservations(self, reader):
        with sqlite3.connect(reader.path) as db:
            row = db.execute('SELECT details FROM position_cost_lots').fetchone()
            import json
            data = json.loads(row[0])
            data['risk_context'].update(pinnacle_event_id='fixture-123', pinnacle_role='home')
            db.execute('UPDATE position_cost_lots SET details=?', (json.dumps(data),))
            db.execute("INSERT INTO capital_reservations(client_order_id,ticker,side,action,size,price_cents,exposure,details,updated_at) VALUES(?,?,?,?,?,?,?,?,?)",
                       ('pending', 'KX-123', 'yes', 'buy', 10, 50, 5, '{}', '2026-10-17'))
        result = reader.snapshot()
        position = result['positions'][0]
        assert position['game_id'] == 'fixture-123' and position['game_id_source'] == 'pinnacle'
        assert position['outcome'] == 'home'
        assert position['exit_state'].startswith('Unavailable')
        venues = {r['venue']: r for r in result['venue_exposure']}
        assert list(venues) == ['kalshi']
        assert Decimal(venues['kalshi']['reserved_principal']) == 5
        assert Decimal(venues['kalshi']['open_cost']) == 1
        assert venues['kalshi']['available_cash'] is None

    def test_pnl_scopes_preserve_missing_accounting_and_sum_beyond_latest_page(self, reader):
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
    async def test_read_model_preserves_partial_exit_and_unknown_accounting(self, reader):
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
    async def test_pagination_and_mode_filter(self, reader):
        page=reader.page('orders',limit=1,offset=1,search='BASKET',mode='replay')
        assert page['total']==3 and len(page['items'])==1
        assert reader.page('orders',mode='live')['total']==0
        with pytest.raises(ValueError): reader.page('orders',mode='demo')
        assert reader.page('orders',search="' OR 1=1 --")['total']==0
        with pytest.raises(ValueError): reader.page('orders',limit=101)
        with pytest.raises(ValueError): reader.page('orders',offset=-1)

    @pytest.mark.asyncio
    async def test_http_authentication_stream_and_offline_history(self, reader):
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
    async def test_executor_persists_exact_partial_exit_accounting(self, tmp_path):
        from main import LatencyBot
        from tests.strategy.executor.reconciliation_helpers import _executor, _fill
        from sqlalchemy import select
        e, monitor, order = await _executor('sell')
        ledger = TransactionalLedger('sqlite+aiosqlite:///' + (tmp_path/'fills.db').as_posix())
        await ledger.initialize()
        e.ledger = ledger
        reservations = (await e.position_manager.export_durable_state())['reservations']
        await e.position_manager.replace_positions([])
        for size, price in ((3, 1.9), (7, 1.8)):
            context = LatencyBot._static_risk_context(
                ticker='TEST', side='yes', market_metadata={'series_ticker': 'basketball'},
                odds_data={'pinnodds_drop': {'from_price': 2.0, 'to_price': price}},
                team_code=None, outcome_count=None,
            )
            await e.position_manager.add_position('TEST', 'yes', size, 50, .2, risk_context=context)
        # Exercise a restart before either partial exit.
        await e.position_manager.replace_positions((await e.position_manager.export_durable_state())['positions'])
        await e.position_manager.replace_positions([{
            'ticker': 'TEST', 'side': 'yes', 'size': 10, 'total_cost_cents': '500',
        }])
        await e.position_manager.replace_pending_orders(reservations)
        position=e.position_manager.positions['TEST:yes']
        position['remaining_entry_fees']='.20'
        position['risk_context']={'sport':'basketball'}
        for i in range(2):
            fill=_fill(order,trade_id=f'exit-{i}',size=5)
            fill['yes_price_dollars']='0.6000'
            fill['fee_cost']='0.10'
            await e.handle_fill_update(fill)
            await e.handle_fill_update(fill)
            if i == 0:
                remaining = LedgerReader(tmp_path / 'fills.db').snapshot()['positions']
                assert remaining[0]['pinnodds_drop_pct'] == pytest.approx(10)
        async with ledger.engine.connect() as c:
            rows=(await c.execute(select(trade_records).order_by(trade_records.c.id))).mappings().all()
        assert len(rows)==2
        closes=[r['details']['exit_accounting'] for r in rows]
        assert [r['position_closed'] for r in closes]==[False,True]
        assert sum(Decimal(r['entry_cost']) for r in closes)==Decimal('5')
        assert sum(Decimal(r['entry_fees']) for r in closes)==Decimal('.20')
        assert sum(Decimal(r['net_pnl']) for r in closes)==Decimal('.60')
        assert all(r['details']['sport']=='basketball' for r in rows)
        trades = LedgerReader(tmp_path / 'fills.db').page('trades')['items']
        assert {row['id']: row['pinnodds_drop_pct'] for row in trades} == pytest.approx({'exit-0': 7, 'exit-1': 10})
        await ledger.close()

    @pytest.mark.asyncio
    async def test_monitoring_marks_never_value_stale_books(self, monkeypatch):
        from unittest.mock import Mock
        from tests.main.orchestration_helpers import _bot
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
    async def test_dashboard_available_cash_excludes_holdings_and_respects_engine_mode(self, reader, mode):
        from aiohttp import web
        import time
        async def status(request):
            return web.json_response({'operating_mode': mode,
                'risk': {'venue_cash': {'kalshi': {'available': 42.5, 'observed_at': 1792324800}}},
                'position_marks': {'TEST-BASKETBALL:yes': {'observed_at': time.time(), 'quantity': 2, 'bid_cents': 60, 'exit_fee': '.02'}},
                'reconciliation': {'status': 'completed', 'user_data_as_of': '2026-10-18T12:00:00Z',
                                   'equity': {'account_equity_cents': '12345', 'cash_cents': '5000'}}})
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
                    assert data['account_equity'] == {'value': '42.5', 'mode': mode,
                        'as_of': '2026-10-18T12:00:00+00:00', 'reconciliation_status': 'completed'}

    @pytest.mark.asyncio
    async def test_position_target_projects_verified_price_only_for_the_same_holding(self, reader):
        import time

        with sqlite3.connect(reader.path) as db:
            details = json.loads(db.execute('SELECT details FROM position_cost_lots').fetchone()[0])
            details.update(position_id='entry-1', pinnacle_target_price=58)
            db.execute('UPDATE position_cost_lots SET details=?', (json.dumps(details),))
        target = {'cents': 62.25, 'valid_until': time.time() + 1, 'position_id': 'entry-1'}

        async def status(request):
            return web.json_response({'operating_mode': 'replay', 'position_controls': {
                'TEST-BASKETBALL:yes': {'verified_target': target},
            }})

        engine = web.Application()
        engine.router.add_get('/status', status)
        async with TestServer(engine) as control:
            app = create_app(reader, admin_store('test-token'), interval=0,
                             control_url=str(control.make_url('')).rstrip('/'))
            async with TestClient(TestServer(app)) as client:
                await login(client, 'test-token')
                position = (await (await client.get('/api/snapshot')).json())['positions'][0]
                assert position['target'] == 62.25
                assert position['target_verified_until'] == target['valid_until']

                target['position_id'] = 'another-entry'
                position = (await (await client.get('/api/snapshot')).json())['positions'][0]
                assert position['target'] == 58
                assert 'target_verified_until' not in position

    @pytest.mark.asyncio
    async def test_live_edges_are_passed_through_shape_checked_and_bounded(self, reader):
        from aiohttp import web
        row = {'ticker': 'KXNBAGAME-HOME', 'team': 'Home', 'sport': 'basketball', 'fair_cents': 65,
               'bid_cents': 51, 'ask_cents': 52, 'net_edge_cents': 8.63, 'status': 'entry',
               'evaluated_at': 1.0, 'secret': 'never forwarded'}
        markets = [row] * 400 + ['not a row', {'ticker': None}]

        async def status(request):
            return web.json_response({'operating_mode': 'shadow', 'live_edges': {
                'markets': markets, 'min_edge_cents': 5, 'max_spread_cents': 3, 'max_reference_age_seconds': 5}})
        engine = web.Application()
        engine.router.add_get('/status', status)
        async with TestServer(engine) as control:
            app = create_app(reader, admin_store('test-token'), control_url=str(control.make_url('')).rstrip('/'))
            async with TestClient(TestServer(app)) as client:
                await login(client, 'test-token')
                edges = (await (await client.get('/api/snapshot')).json())['live_edges']
        assert len(edges['markets']) == 300 and edges['min_edge_cents'] == 5
        assert edges['markets'][0]['net_edge_cents'] == 8.63 and 'secret' not in edges['markets'][0]

    @pytest.mark.asyncio
    @pytest.mark.parametrize('report', [None, 'nonsense', {'markets': 'nonsense'}])
    async def test_a_missing_or_malformed_live_edge_report_is_null(self, reader, report):
        from aiohttp import web

        async def status(request):
            return web.json_response({'operating_mode': 'shadow', **({'live_edges': report} if report else {})})
        engine = web.Application()
        engine.router.add_get('/status', status)
        async with TestServer(engine) as control:
            app = create_app(reader, admin_store('test-token'), control_url=str(control.make_url('')).rstrip('/'))
            async with TestClient(TestServer(app)) as client:
                await login(client, 'test-token')
                assert (await (await client.get('/api/snapshot')).json())['live_edges'] is None


async def _ledger(path):
    ledger = TransactionalLedger(f"sqlite+aiosqlite:///{path.as_posix()}")
    await ledger.initialize()
    await ledger.close()
    return LedgerReader(path)


async def _server(handler_map):
    app = web.Application()
    for path, body in handler_map.items():
        async def handle(request, body=body):
            if body is None:
                raise web.HTTPServiceUnavailable()
            return web.json_response(body)
        app.router.add_get(path, handle)
    server = TestServer(app)
    await server.start_server()
    return server


class TestDashboardLedgerSelection:
    """The dashboard reads whichever ledger the engine writes: shadow paper trading has its own."""

    @pytest.mark.asyncio
    async def test_the_reader_switches_between_live_and_shadow_ledgers(self, tmp_path):
        live, shadow = await _ledger(tmp_path / "live.db"), await _ledger(tmp_path / "shadow.db")
        reader = ActiveLedgerReader(live, shadow)
        assert reader.snapshot()["ledger"] == "live" and reader.current_reader.path == live.path
        assert reader.select("shadow") == "shadow"
        assert reader.snapshot()["ledger"] == "shadow" and reader.current_reader.path == shadow.path
        assert reader.current_reader.page("orders")["total"] == 0
        assert reader.select("unknown") == "shadow"  # an unrecognised value changes nothing

    def test_a_missing_shadow_ledger_is_unavailable_not_created(self, tmp_path):
        reader = ActiveLedgerReader(LedgerReader(tmp_path / "live.db"), LedgerReader(tmp_path / "missing.db"))
        reader.select("shadow")
        with pytest.raises(Exception):
            reader.snapshot()
        assert not (tmp_path / "missing.db").exists()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("engine,supervisor,expected", [
        ({"operating_mode": "shadow", "ledger": "shadow"}, None, "shadow"),
        ({"operating_mode": "shadow"}, None, None),                # require a declared ledger
        (None, {"process": {"mode": "shadow"}}, "shadow"),          # offline: the last supervised run decides
        (None, {"process": {"mode": "live"}}, "live"),
    ])
    async def test_history_and_snapshot_follow_the_engines_ledger(self, tmp_path, engine, supervisor, expected):
        live, shadow = await _ledger(tmp_path / "live.db"), await _ledger(tmp_path / "shadow.db")
        reader = ActiveLedgerReader(live, shadow)
        for n, ledger_reader in enumerate((live, shadow), start=1):
            with writing(ledger_reader.path) as db:
                exit_fill(db, n, NOW, '1.00')
        engine_server = await _server({"/status": engine})
        supervisor_server = await _server({"/status": supervisor})
        url = lambda server: str(server.make_url("")).rstrip("/")
        try:
            app = create_app(reader, admin_store("login"), journal=Journal(tmp_path / "operator.db"),
                             preferences=Preferences(tmp_path / "settings.json"), control_token="token",
                             control_url=url(engine_server), supervisor_url=url(supervisor_server))
            async with TestClient(TestServer(app)) as client:
                await login(client, "login")
                response = await client.get("/api/trades")
                if expected is None:
                    assert response.status == 503
                    snapshot = await (await client.get("/api/snapshot")).json()
                    assert not snapshot["ledger_available"] and "ledger" not in snapshot
                    return
                assert response.status == 200
                history = await response.json()
                assert [row['id'] for row in history['items']] == ['f2' if expected == 'shadow' else 'f1']
                snapshot = await (await client.get("/api/snapshot")).json()
                assert snapshot["ledger"] == expected and reader.active == expected
        finally:
            for server in (engine_server, supervisor_server):
                await server.close()

    @pytest.mark.asyncio
    async def test_reports_exports_and_signal_requests_resolve_and_pin_the_ledger(self, tmp_path):
        live, shadow = await _ledger(tmp_path / 'live.db'), await _ledger(tmp_path / 'shadow.db')
        reader = ActiveLedgerReader(live, shadow)
        for number, mode, source in [(1, 'live', live), (2, 'shadow', shadow)]:
            with writing(source.path) as db:
                exit_fill(db, number, NOW, str(number), mode=mode)
                db.execute('INSERT INTO latency_signals(signal_id, context, created_at) VALUES (?,?,?)',
                           ('same-id', json.dumps({'ticker': f'KX-{mode.upper()}', 'mode': mode}), NOW.isoformat()))
        status = {'operating_mode': 'shadow', 'ledger': 'shadow'}
        engine = await _server({'/status': status})
        try:
            app = create_app(reader, admin_store('login'), control_url=str(engine.make_url('')).rstrip('/'),
                             journal=Journal(tmp_path / 'operator.db'))
            date_range = f'start={NOW.date()}&end={NOW.date()}&mode=shadow'
            async with TestClient(TestServer(app)) as client:
                await login(client, 'login')
                report = await (await client.get('/api/analytics?' + date_range)).json()
                assert report['ledger'] == 'shadow' and report['summary']['net_pnl'] == '2'
                reader.select('live')  # Each endpoint must resolve independently of previous requests.
                csv = await (await client.get('/api/exports/trades.csv?' + date_range)).text()
                assert 'f2,' in csv and 'f1,' not in csv
                reader.select('live')
                listing = await (await client.get('/api/opportunities?' + date_range)).json()
                assert listing['ledger'] == 'shadow' and [row['ticker'] for row in listing['items']] == ['KX-SHADOW']
                reader.select('live')
                detail = await (await client.get('/api/opportunities?id=signal:same-id&ledger=shadow')).json()
                assert detail['ticker'] == 'KX-SHADOW'
                status.update(operating_mode='live', ledger='live')
                assert (await client.get('/api/opportunities?id=signal:same-id&ledger=shadow')).status == 409
                assert (await client.get('/api/exports/trades.csv?' + date_range + '&ledger=shadow')).status == 409
        finally:
            await engine.close()


@contextmanager
def writing(path):
    """Commit and close, so Windows releases the file."""
    with closing(sqlite3.connect(path)) as db, db:
        yield db


NOW = datetime(2026, 11, 5, 12, tzinfo=timezone.utc)


def run(db, at, equity, venue='kalshi', as_of=None, mode='live'):
    point = {'as_of': (as_of or at).isoformat(), 'mode': mode, 'venue': venue,
             'cash': equity, 'holdings': '0', 'equity': equity}
    stamp = at.strftime('%Y-%m-%d %H:%M:%S.%f')
    db.execute('INSERT INTO reconciliation_runs(started_at, completed_at, status, summary) VALUES (?,?,?,?)',
               (stamp, stamp, 'ok', json.dumps({'venue_bankroll': [point]})))


def exit_fill(db, number, at, pnl, mode='live'):
    stamp = at.strftime('%Y-%m-%d %H:%M:%S.%f')
    db.execute('INSERT INTO fills(exchange_fill_id, event_id, ticker, side, action, size, price_cents, fee, '
               'raw_payload, processed_at) VALUES (?,?,?,?,?,?,?,?,?,?)',
               (f'f{number}', f'e{number}', 'KX-T', 'yes', 'sell', 5, 50, 0.02, '{}', stamp))
    details = {'operating_mode': mode, 'exit_accounting': {'net_pnl': pnl, 'position_closed': True}}
    db.execute('INSERT INTO trade_records(exchange_fill_id, details, created_at) VALUES (?,?,?)',
               (f'f{number}', json.dumps(details), stamp))


def read(reader, history):
    with closing(reader.connect()) as db:
        return history.read(db, NOW), BankrollHistory(chunk_rows=None).read(db, NOW)


class TestDashboardIncrementalReads:
    """Dashboard snapshots read each reconciliation run and exit fill once."""

    def test_bankroll_reads_new_runs_only_and_matches_a_full_read(self, tmp_path):
        path = tmp_path / 'ledger.db'
        reader = ledger(path)
        with writing(path) as db:
            run(db, NOW - timedelta(days=200), '1')  # long before the window: never read
            for hour in range(6):
                run(db, NOW - timedelta(days=2, hours=-hour), str(100 + hour))
            run(db, NOW - timedelta(days=1), '50', venue='polymarket')  # retired venue: never shown
        history = BankrollHistory(chunk_rows=3)
        seen = []
        for _ in range(5):
            partial, full = read(reader, history)
            seen.append(partial['complete'])
            if partial['complete']:
                break
        assert seen[0] is False and seen[-1] is True
        assert partial['points'] == full['points']
        assert [(p['day'], p['venue'], p['equity']) for p in partial['points']] == [
            ('2026-11-03', 'kalshi', '105')]
        assert history.after_id > 1  # skipped the run before the window by binary search

        with writing(path) as db:
            run(db, NOW, '120')
            # Arrives later but reports older evidence for that day: not an update.
            run(db, NOW, '90', as_of=NOW - timedelta(days=2, hours=-1))
            run(db, NOW, '999', mode='shadow')
        partial, full = read(reader, history)
        assert partial['complete'] and partial['points'] == full['points']
        assert [p['equity'] for p in partial['points']] == ['105', '120']

    def test_bankroll_rereads_a_replaced_ledger(self, tmp_path):
        path = tmp_path / 'ledger.db'
        reader = ledger(path)
        with writing(path) as db:
            run(db, NOW, '100')
            run(db, NOW, '110')
        history = BankrollHistory()
        assert [p['equity'] for p in read(reader, history)[0]['points']] == ['110']
        # A restore swaps in another file whose runs reuse the same ids.
        path = tmp_path / 'restored.db'
        reader = ledger(path)
        with writing(path) as db:
            run(db, NOW - timedelta(hours=1), '70')
            run(db, NOW - timedelta(hours=1), '80')
        assert [p['equity'] for p in read(reader, history)[0]['points']] == ['80']

    def test_exit_totals_add_new_exits_and_keep_trade_history_order(self, tmp_path):
        path = tmp_path / 'ledger.db'
        reader = ledger(path)
        with writing(path) as db:
            for number in range(30):
                exit_fill(db, number, NOW + timedelta(seconds=number), '1.00')
            exit_fill(db, 30, NOW + timedelta(seconds=5), '-0.50', mode='shadow')
        first = reader.snapshot()['pnl_scopes']
        assert first['all']['exit_count'] == 31 and first['all']['realized_exit_pnl'] == '29.50'
        assert first['live']['realized_exit_pnl'] == '30.00' and first['shadow']['exit_count'] == 1
        assert [e['id'] for e in first['live']['recent_exits']][:2] == ['f29', 'f28']
        assert len(first['live']['recent_exits']) == 25
        assert first['replay']['realized_exit_pnl'] is None and first['replay']['recent_exits'] == []

        with writing(path) as db:
            # Inserted last, but processed earlier: Trade history order still holds.
            exit_fill(db, 31, NOW - timedelta(seconds=1), '2.00')
            exit_fill(db, 32, NOW + timedelta(seconds=60), '3.00', mode='replay')
        after = reader.snapshot()['pnl_scopes']
        assert after['all']['exit_count'] == 33 and after['all']['realized_exit_pnl'] == '34.50'
        assert after['replay']['realized_exit_pnl'] == '3.00'
        assert [e['id'] for e in after['all']['recent_exits']][0] == 'f32'
        assert 'f31' not in [e['id'] for e in after['live']['recent_exits']]  # 31 newer exits came after it
        assert reader.exits.after == 33

        # A restore swaps in another file whose fills reuse the same rowids.
        path = tmp_path / 'restored.db'
        reader_after_restore = ledger(path)
        reader_after_restore.exits = reader.exits
        with writing(path) as db:
            exit_fill(db, 'x', NOW, '0.25')
        restored = reader_after_restore.snapshot()['pnl_scopes']
        assert restored['all']['exit_count'] == 1 and restored['all']['realized_exit_pnl'] == '0.25'


# --- Realized history ----------------------------------------------------------


def _accounting_ledger(tmp_path):
    path = tmp_path / 'ledger.db'
    db = sqlite3.connect(path)
    db.execute('CREATE TABLE fills (exchange_fill_id TEXT, action TEXT, size NUMERIC, price_cents NUMERIC, fee NUMERIC, processed_at TEXT)')
    db.execute('CREATE TABLE reconciliation_runs (id INTEGER PRIMARY KEY, started_at TEXT, summary TEXT)')
    db.execute('CREATE TABLE daily_accounting (accounting_day TEXT, net_realized_pnl NUMERIC)')
    return path, db


def test_realized_history_is_cumulative_from_the_first_day(tmp_path):
    path, db = _accounting_ledger(tmp_path)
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


# Dashboard bankroll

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


def _bankroll_ledger(tmp_path):
    path = tmp_path / 'ledger.db'
    db = sqlite3.connect(path)
    db.execute('CREATE TABLE fills (exchange_fill_id TEXT, action TEXT, size NUMERIC, price_cents NUMERIC, fee NUMERIC, processed_at TEXT)')
    db.execute('CREATE TABLE reconciliation_runs (id INTEGER PRIMARY KEY, started_at TEXT, summary TEXT)')
    db.execute('CREATE TABLE daily_accounting (accounting_day TEXT, net_realized_pnl NUMERIC)')
    return path, db


def test_trading_cash_counts_purchases_sales_and_fees_in_the_interval(tmp_path):
    _path, db = _bankroll_ledger(tmp_path)
    db.executemany('INSERT INTO fills VALUES (?,?,?,?,?,?)', [
        ('a', 'buy', 10, 52, 0.18, '2026-10-16T10:00:00+00:00'),
        ('b', 'sell', 10, 60, 0.17, '2026-10-16T10:01:00+00:00'),
        ('c', 'buy', 5, 40, 0.1, '2026-10-17T10:00:00+00:00'),  # outside the interval
    ])
    assert trading_cash(db, '2026-10-15T23:00:00Z', '2026-10-16T23:00:00Z') == Decimal('0.4500')
    assert trading_cash(db, None, '2026-10-16T23:00:00Z') is None


def test_late_fill_is_attributed_to_its_exchange_time_and_updates_cached_history(tmp_path):
    _path, db = _bankroll_ledger(tmp_path)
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
    path, db = _bankroll_ledger(tmp_path)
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
