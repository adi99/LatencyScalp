"""Dashboard ledger reads: snapshots, venues and ledger selection."""
import json
import pytest_asyncio
import sqlite3
from contextlib import closing, contextmanager
from datetime import datetime, timezone, timedelta
from decimal import Decimal

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
from sqlalchemy import insert

from src.dashboard import analytics, product
from src.dashboard.bankroll import BankrollHistory, daily_bankroll
from src.dashboard.operations import Journal
from src.dashboard.preferences import Preferences, polymarket_private_key, validate
from src.dashboard.queries import LedgerReader, market_label, venue_of, ActiveLedgerReader
from src.dashboard.server import create_app
from src.storage.ledger import TransactionalLedger, orders, fills, trade_records, position_cost_lots
from tests.dashboard_session import login, admin_store
from tests.dashboard.product_helpers import Vault
from tests.dashboard.queries_helpers import Client, Gateway, KEY, ledger, reader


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
        from tests.strategy.executor.reconciliation_helpers import _executor, _fill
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
    async def test_dashboard_equity_and_marks_retain_engine_mode(self, reader, mode):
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


PM = "PM-" + "1" * 70


class TestDashboardPolymarket:
    """Dashboard support for Polymarket: venue filters, labels, settings and connection test."""

    @pytest_asyncio.fixture
    async def reader(self, tmp_path):
        path = tmp_path / "venues.db"
        ledger = TransactionalLedger("sqlite+aiosqlite:///" + path.as_posix())
        await ledger.initialize()
        now = datetime.now(timezone.utc)
        label = "Mavericks — Mavericks vs. Rockets"
        async with ledger.engine.begin() as connection:
            for i, ticker in enumerate(("KXNBAGAME-A", PM)):
                context = {"sport": "basketball", **({"market_label": label} if ticker == PM else {})}
                await connection.execute(insert(orders).values(
                    client_order_id=f"o{i}", ticker=ticker, side="yes", action="buy", price_cents=48,
                    quantity=10, filled_quantity=10, fees=.1, status="executed",
                    details={"operating_mode": "live", "execution_context": context}, updated_at=now))
                await connection.execute(insert(fills).values(
                    exchange_fill_id=f"f{i}", event_id=f"e{i}", client_order_id=f"o{i}", ticker=ticker,
                    side="yes", action="sell", size=10, price_cents=55, fee=.1, raw_payload={}, processed_at=now))
                details = {"operating_mode": "live", "sport": "basketball",
                           "exit_accounting": {"net_pnl": str(i + 1), "entry_cost": "4.8", "entry_fees": ".1",
                                               "position_closed": True, "reason": "convergence"}}
                if ticker == PM:
                    details["market_label"] = label
                await connection.execute(insert(trade_records).values(exchange_fill_id=f"f{i}", details=details, created_at=now))
            await connection.execute(insert(position_cost_lots).values(
                position_key=PM + ":yes", ticker=PM, side="yes", size=10, cost_cents=480, realized_pnl=0,
                details={"risk_context": {"sport": "basketball", "market_label": label}}, updated_at=now))
        await ledger.close()
        return LedgerReader(path)

    def test_venue_and_label_helpers(self):
        assert venue_of(PM) == "polymarket" and venue_of("KXNBA-1") == "kalshi" and venue_of(None) == "kalshi"
        assert market_label(PM, {}, {"market_label": "Team"}) == "Team"
        assert market_label(PM) == "Polymarket …" + PM[-8:]
        assert market_label("PM-short") == "PM-short"
        assert market_label("KXNBA-1", None) == "KXNBA-1"

    @pytest.mark.asyncio
    async def test_tables_filter_and_label_by_venue(self, reader):
        every = reader.page("orders")
        assert {row["venue"] for row in every["items"]} == {"kalshi", "polymarket"}
        polymarket = reader.page("orders", venue="polymarket")
        assert polymarket["total"] == 1
        assert polymarket["items"][0]["market"].startswith("Mavericks")
        assert reader.page("trades", venue="kalshi")["items"][0]["market"] == "KXNBAGAME-A"
        assert reader.page("trades", search="mavericks")["total"] == 1
        assert reader.page("orders", search="rockets")["total"] == 1
        with pytest.raises(ValueError):
            reader.page("orders", venue="betfair")
        position = reader.snapshot()["positions"][0]
        assert position["venue"] == "polymarket" and position["market"].startswith("Mavericks")

    @pytest.mark.asyncio
    async def test_analytics_by_venue_filter_and_export(self, reader):
        day = datetime.now(timezone.utc).date().isoformat()
        result = analytics.report(reader, analytics.filters({"start": day, "end": day}))
        by_venue = {row["venue"]: row for row in result["by_venue"]}
        assert by_venue["kalshi"]["net_pnl"] == "1" and by_venue["polymarket"]["net_pnl"] == "2"
        only = analytics.report(reader, analytics.filters({"start": day, "end": day, "venue": "polymarket"}))
        assert only["summary"]["exit_fills"] == 1 and [r["venue"] for r in only["by_venue"]] == ["polymarket"]
        csv = analytics.export(reader, analytics.filters({"start": day, "end": day}))
        assert csv.splitlines()[0].endswith(",venue,market,reference_age_seconds") and "polymarket,Mavericks" in csv
        with pytest.raises(ValueError):
            analytics.filters({"venue": "nope"})

    def test_polymarket_settings_and_key_validation(self, tmp_path):
        assert validate({"POLYMARKET_WALLET_ADDRESS": ""}) == {"POLYMARKET_WALLET_ADDRESS": ""}
        wallet = "0x" + "a" * 40
        assert validate({"POLYMARKET_WALLET_ADDRESS": wallet, "TRADING_VENUES": "both",
                         "POLYMARKET_FILL_CONFIRMATION": "MINED", "POLYMARKET_MAX_GAME_HOURS": 4})["POLYMARKET_MAX_GAME_HOURS"] == 4
        for bad in ("0x123", "a" * 42, "0x" + "g" * 40, 5):
            with pytest.raises(ValueError):
                validate({"POLYMARKET_WALLET_ADDRESS": bad})
        assert polymarket_private_key(KEY.upper()) == "0x" + KEY
        assert polymarket_private_key("0x" + KEY) == "0x" + KEY
        with pytest.raises(ValueError):
            polymarket_private_key("0x1234")

        store = Preferences(tmp_path / "settings.json", vault=Vault())
        saved = store.save_credential("polymarket", {"POLYMARKET_PRIVATE_KEY": KEY}, "")
        assert KEY not in store.path.read_text()
        assert store.credential("polymarket") == {"POLYMARKET_PRIVATE_KEY": "0x" + KEY}
        with pytest.raises(ValueError, match="hexadecimal"):
            store.save_credential("polymarket", {"POLYMARKET_PRIVATE_KEY": "nope"}, saved["revision"])
        with pytest.raises(ValueError, match="Supply every field"):
            store.save_credential("polymarket", {}, saved["revision"], private_key_pem="-----BEGIN")
        public = store.public()
        assert public["connections"]["polymarket"] == ["POLYMARKET_PRIVATE_KEY"]
        assert public["values"]["POLYMARKET_WALLET_ADDRESS"] == ""
        assert public["choices"]["TRADING_VENUES"]["options"] == ["kalshi", "polymarket", "both"]
        assert public["venue_connections"]["polymarket"] == [["pinnodds"], ["sportsmeld"], ["polymarket", "polymarket_session"]]
        assert public["connections"]["polymarket_session"] == ["POLYMARKET_SESSION_KEY", "POLYMARKET_WALLET_ADDRESS"]
        saved = store.save_credential("polymarket_session", {"POLYMARKET_SESSION_KEY": "0x" + "cd" * 32,
                                                             "POLYMARKET_WALLET_ADDRESS": "0x" + "e" * 40},
                                      store.revision())
        assert store.credential("polymarket_session") == {"POLYMARKET_SESSION_KEY": "0x" + "cd" * 32}
        assert store.credential("polymarket") == {"POLYMARKET_PRIVATE_KEY": "0x" + KEY}  # both kept

    @pytest.mark.asyncio
    async def test_polymarket_probe_outcomes(self):
        values = {"POLYMARKET_PRIVATE_KEY": "0x" + KEY, "POLYMARKET_WALLET_ADDRESS": None}
        allowed = Client({"blocked": False, "country": "IN"})
        ok = await product.polymarket_probe(values, allowed, lambda **kw: Gateway(**kw))
        assert ok["ok"] and "12.50 pUSD" in ok["message"] and "0xDEPOSIT" in ok["message"]
        assert "No order" in ok["message"]
        blocked = await product.polymarket_probe(values, Client({"blocked": True, "country": "US"}))
        assert not blocked["ok"] and "US" in blocked["message"]
        unreachable = await product.polymarket_probe(values, Client(error=OSError("down")))
        assert not unreachable["ok"] and "region access" in unreachable["message"]
        rejected = await product.polymarket_probe(values, allowed, lambda **kw: Gateway(fail=True, **kw))
        assert not rejected["ok"] and "rejected the key" in rejected["message"]
        closed = await product.polymarket_probe(values, allowed, lambda **kw: Gateway(closed=True, **kw))
        assert not closed["ok"] and "close-only" in closed["message"]
        # A private key with a saved (legacy Proxy/Safe) wallet tests that wallet.
        legacy = {**values, "POLYMARKET_WALLET_ADDRESS": "0x" + "1" * 40}
        made = []
        ok = await product.polymarket_probe(legacy, allowed, lambda **kw: made.append(Gateway(**kw)) or made[-1])
        assert ok["ok"] and made[0].wallet_arg == "0x" + "1" * 40 and ("0x" + "1" * 40) in ok["message"]

    @pytest.mark.asyncio
    async def test_polymarket_probe_reports_an_sdk_that_cannot_load(self, monkeypatch):
        import builtins

        real_import = builtins.__import__

        def blocked(name, *args, **kwargs):
            if name == "polymarket":
                raise OSError("Application Control policy has blocked this file")
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", blocked)
        result = await product.polymarket_probe(
            {"POLYMARKET_PRIVATE_KEY": "0x" + KEY}, Client({"blocked": False, "country": "IN"}))
        assert not result["ok"] and "could not load" in result["message"]

    @pytest.mark.asyncio
    async def test_connection_test_route_passes_the_saved_wallet(self, tmp_path, monkeypatch):
        from aiohttp.test_utils import TestClient, TestServer
        from src.dashboard.server import create_app
        from tests.dashboard_session import login

        store = Preferences(tmp_path / "settings.json", vault=Vault())
        saved = store.save_credential("polymarket", {"POLYMARKET_PRIVATE_KEY": KEY}, "")
        store.save({"POLYMARKET_WALLET_ADDRESS": "0x" + "b" * 40}, saved["revision"])
        seen = {}

        async def fake_probe(name, values):
            seen.update(name=name, values=values)
            return {"ok": True, "message": "checked"}

        monkeypatch.setattr(product, "probe", fake_probe)
        async with TestClient(TestServer(create_app(None, admin_store("login"), preferences=store))) as client:
            await login(client, "login")
            response = await client.post("/api/connections/polymarket/test")
            assert (await response.json())["message"] == "checked"
        assert seen["values"]["POLYMARKET_WALLET_ADDRESS"] == "0x" + "b" * 40
        assert json.dumps(seen["values"]).count("0x" + KEY) == 1

    def test_polymarket_connection_fields(self, tmp_path):
        store = Preferences(tmp_path / "settings.json", vault=Vault())
        session_key, wallet = "0x" + "cd" * 32, "0x" + "e" * 40
        with pytest.raises(ValueError, match="Supply every field"):
            store.save_credential("polymarket_session", {"POLYMARKET_SESSION_KEY": session_key}, "")
        with pytest.raises(ValueError, match="nonempty"):
            store.save_credential("polymarket_session", {"POLYMARKET_SESSION_KEY": session_key,
                                                         "POLYMARKET_WALLET_ADDRESS": " "}, "")
        with pytest.raises(ValueError, match="Polygon wallet address"):
            store.save_credential("polymarket_session", {"POLYMARKET_SESSION_KEY": session_key,
                                                         "POLYMARKET_WALLET_ADDRESS": "0x12"}, "")
        saved = store.save_credential("polymarket_session", {"POLYMARKET_SESSION_KEY": session_key,
                                                             "POLYMARKET_WALLET_ADDRESS": wallet}, "")
        # The wallet is a plain setting; only the key is in the credential store.
        assert store.credential("polymarket_session") == {"POLYMARKET_SESSION_KEY": session_key}
        assert saved["values"]["POLYMARKET_WALLET_ADDRESS"] == wallet

        with pytest.raises(ValueError, match="together"):
            store.save_credential("polymarket", {"POLYMARKET_PRIVATE_KEY": KEY, "POLYMARKET_API_KEY": "k"},
                                  saved["revision"])
        with pytest.raises(ValueError, match="Supply every field"):
            store.save_credential("polymarket", {"POLYMARKET_PRIVATE_KEY": KEY, "SOMETHING": "x"}, saved["revision"])
        with pytest.raises(ValueError, match="single-line"):
            store.save_credential("polymarket", {"POLYMARKET_PRIVATE_KEY": KEY, "POLYMARKET_API_KEY": "a\nb"},
                                  saved["revision"])
        # The private key may name its wallet (a legacy Proxy or Safe wallet); it is
        # saved as a setting, never with the key.
        saved = store.save_credential("polymarket", {"POLYMARKET_PRIVATE_KEY": KEY, "POLYMARKET_WALLET_ADDRESS": wallet},
                                      saved["revision"])
        assert store.public()["values"]["POLYMARKET_WALLET_ADDRESS"] == wallet
        assert "POLYMARKET_WALLET_ADDRESS" not in store.credential("polymarket")
        with pytest.raises(ValueError, match="0x-prefixed"):
            store.save_credential("polymarket", {"POLYMARKET_PRIVATE_KEY": KEY, "POLYMARKET_WALLET_ADDRESS": "nope"},
                                  saved["revision"])
        saved = store.save_credential("polymarket", {
            "POLYMARKET_PRIVATE_KEY": KEY, "POLYMARKET_API_KEY": " k ", "POLYMARKET_API_SECRET": "s",
            "POLYMARKET_API_PASSPHRASE": "p"}, saved["revision"])
        assert store.credential("polymarket") == {"POLYMARKET_PRIVATE_KEY": "0x" + KEY, "POLYMARKET_API_KEY": "k",
                                                  "POLYMARKET_API_SECRET": "s", "POLYMARKET_API_PASSPHRASE": "p"}
        assert saved["values"]["POLYMARKET_WALLET_ADDRESS"] == wallet  # the session key's wallet is untouched
        # Empty optional secrets are left out.
        saved = store.save_credential("polymarket", {
            "POLYMARKET_PRIVATE_KEY": KEY, "POLYMARKET_API_KEY": "", "POLYMARKET_API_SECRET": "",
            "POLYMARKET_API_PASSPHRASE": ""}, saved["revision"])
        assert store.credential("polymarket") == {"POLYMARKET_PRIVATE_KEY": "0x" + KEY}
        public = store.public()
        assert public["optional_connection_fields"]["polymarket"] == [
            "POLYMARKET_WALLET_ADDRESS", "POLYMARKET_API_KEY", "POLYMARKET_API_SECRET", "POLYMARKET_API_PASSPHRASE",
            "POLYMARKET_RELAYER_API_KEY", "POLYMARKET_RELAYER_API_KEY_ADDRESS"]
        assert public["setting_connection_fields"] == [
            "POLYMARKET_WALLET_ADDRESS", "SPORTSMELD_CUSTOM_MAX_EVENTS_PER_SOURCE", "SPORTSMELD_CUSTOM_MAX_SOURCES",
            "SPORTSMELD_CUSTOM_REQUESTS_PER_SECOND", "SPORTSMELD_PLAN"]
        assert KEY not in store.path.read_text() and session_key not in store.path.read_text()


async def _ledger(path):
    ledger = TransactionalLedger(f"sqlite+aiosqlite:///{path.as_posix()}")
    await ledger.initialize()
    await ledger.close()
    return LedgerReader(path)


async def _server(handler_map):
    app = web.Application()
    for path, body in handler_map.items():
        async def handle(request, body=body):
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
        assert reader.snapshot()["ledger"] == "live" and reader.path == live.path
        assert reader.select("shadow") == "shadow"
        assert reader.snapshot()["ledger"] == "shadow" and reader.path == shadow.path
        assert reader.page("orders")["total"] == 0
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
        ({"operating_mode": "shadow"}, None, "live"),               # an engine that reports no ledger writes the live one
        (None, {"process": {"mode": "shadow"}}, "shadow"),          # offline: the last supervised run decides
        (None, {"process": {"mode": "live"}}, "live"),
    ])
    async def test_the_snapshot_follows_the_engines_ledger(self, tmp_path, engine, supervisor, expected):
        reader = ActiveLedgerReader(await _ledger(tmp_path / "live.db"), await _ledger(tmp_path / "shadow.db"))
        engine_server = await _server({"/status": engine}) if engine else None
        supervisor_server = await _server({"/status": supervisor}) if supervisor else None
        url = lambda server: str(server.make_url("")).rstrip("/") if server else "http://127.0.0.1:9"
        try:
            app = create_app(reader, admin_store("login"), journal=Journal(tmp_path / "operator.db"),
                             preferences=Preferences(tmp_path / "settings.json"), control_token="token",
                             control_url=url(engine_server), supervisor_url=url(supervisor_server))
            async with TestClient(TestServer(app)) as client:
                await login(client, "login")
                snapshot = await (await client.get("/api/snapshot")).json()
                assert snapshot["ledger"] == expected and reader.active == expected
        finally:
            for server in (engine_server, supervisor_server):
                if server:
                    await server.close()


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
        return history.read(db, NOW), daily_bankroll(db, NOW)


class TestDashboardIncrementalReads:
    """Dashboard snapshots read each reconciliation run and exit fill once."""

    def test_bankroll_reads_new_runs_only_and_matches_a_full_read(self, tmp_path):
        path = tmp_path / 'ledger.db'
        reader = ledger(path)
        with writing(path) as db:
            run(db, NOW - timedelta(days=200), '1')  # long before the window: never read
            for hour in range(6):
                run(db, NOW - timedelta(days=2, hours=-hour), str(100 + hour))
            run(db, NOW - timedelta(days=1), '50', venue='polymarket')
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
            ('2026-11-03', 'kalshi', '105'), ('2026-11-04', 'polymarket', '50')]
        assert history.after_id > 1  # skipped the run before the window by binary search

        with writing(path) as db:
            run(db, NOW, '120')
            # Arrives later but reports older evidence for that day: not an update.
            run(db, NOW, '90', as_of=NOW - timedelta(days=2, hours=-1))
            run(db, NOW, '999', mode='shadow')
        partial, full = read(reader, history)
        assert partial['complete'] and partial['points'] == full['points']
        assert [p['equity'] for p in partial['points']] == ['105', '50', '120']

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
