"""Removing orders and trades from their tables hides them; the trading ledger is never changed."""
import sqlite3

import pytest
from aiohttp.test_utils import TestClient, TestServer

import src.dashboard.server as server
from src.dashboard.operations import Journal
from src.dashboard.server import create_app
from tests.dashboard_session import admin_store, login
from tests.test_dashboard import reader  # noqa: F401  (fixture: 3 orders, 2 exit fills)

PASSWORD = 'correct horse battery'


@pytest.fixture
def journal(tmp_path):
    return Journal(tmp_path / 'ops.db')


@pytest.fixture(autouse=True)
def fast(monkeypatch):
    monkeypatch.setattr(server, 'FAILED_LOGIN_DELAY_SECONDS', 0)


def _ids(reader, journal, table, **kwargs):
    page = reader.page(table, hidden_uri=journal.attach_uri, **kwargs)
    return [item['id'] for item in page['items']], page


def _ledger_rows(reader):
    with sqlite3.connect(reader.path) as db:
        return (db.execute('SELECT count(*) FROM orders').fetchone()[0],
                db.execute('SELECT count(*) FROM fills').fetchone()[0])


def test_hidden_records_leave_the_list_but_not_the_ledger(reader, journal):
    before = _ledger_rows(reader)
    assert journal.hide_records('orders', ['order-1', 'order-1']) == 1
    ids, page = _ids(reader, journal, 'orders')
    assert 'order-1' not in ids and page['total'] == 2 and page['hidden_total'] == 1
    # Show hidden: every record, with the hidden one flagged.
    ids, page = _ids(reader, journal, 'orders', show_hidden=True)
    assert len(ids) == 3 and {i['id'] for i in page['items'] if i['hidden']} == {'order-1'}
    assert _ledger_rows(reader) == before
    assert journal.restore_records('orders', ['order-1']) == 1
    assert _ids(reader, journal, 'orders')[1]['total'] == 3


def test_hiding_trades_keeps_pnl_and_accounting(reader, journal):
    snapshot = reader.snapshot()
    journal.hide_records('trades', reader.record_ids('trades'))
    assert _ids(reader, journal, 'trades')[0] == []
    after = reader.snapshot()
    assert after['pnl_scopes'] == snapshot['pnl_scopes'] and after['daily_pnl'] == snapshot['daily_pnl']
    assert journal.restore_records('trades') == 2


def test_record_ids_cover_orders_and_exit_fills(reader):
    assert sorted(reader.record_ids('orders')) == ['order-0', 'order-1', 'order-2']
    assert sorted(reader.record_ids('trades')) == ['fill-0', 'fill-1']
    with pytest.raises(ValueError):
        reader.record_ids('fills')


@pytest.mark.parametrize('kind,ids', [('fills', ['a']), ('orders', []), ('orders', [1]), ('orders', 'all'),
                                      ('orders', ['x' * 256])])
def test_record_selection_is_validated(journal, kind, ids):
    with pytest.raises(ValueError):
        journal.hide_records(kind, ids)


def test_the_ledger_connection_stays_read_only(reader, journal):
    with pytest.raises(sqlite3.OperationalError):
        with __import__('contextlib').closing(reader.connect()) as db:
            db.execute('ATTACH DATABASE ? AS ops', (journal.attach_uri,))
            db.execute("INSERT INTO ops.hidden_records VALUES('orders','x','now')")


# --- API -------------------------------------------------------------------------

def _app(reader, journal):
    return create_app(reader, admin_store(PASSWORD), journal=journal, control_url='http://127.0.0.1:1', interval=60)


@pytest.mark.asyncio
async def test_remove_selected_and_all_then_restore(reader, journal):
    before = _ledger_rows(reader)
    async with TestClient(TestServer(_app(reader, journal))) as client:
        assert (await client.post('/api/records/orders/hide', json={'ids': ['order-0']})).status == 401
        await login(client, PASSWORD)
        # Reversible and money-neutral, so no password re-entry.
        response = await client.post('/api/records/orders/hide', json={'ids': ['order-0']})
        assert response.status == 200 and await response.json() == {'hidden': 1}
        page = await (await client.get('/api/orders')).json()
        assert page['total'] == 2 and page['hidden_total'] == 1
        assert (await (await client.post('/api/records/orders/hide', json={'all': True})).json()) == {'hidden': 2}
        assert (await (await client.get('/api/orders')).json())['items'] == []
        shown = await (await client.get('/api/orders?hidden=show')).json()
        assert len(shown['items']) == 3 and all(item['hidden'] for item in shown['items'])
        assert (await (await client.post('/api/records/orders/restore', json={'all': True})).json()) == {'restored': 3}
        assert (await (await client.get('/api/orders')).json())['total'] == 3
        assert (await client.post('/api/records/orders/hide', json={})).status == 400
        assert (await client.post('/api/records/fills/hide', json={'all': True})).status == 404
    assert _ledger_rows(reader) == before
    actions = {(row['action'], row['outcome']) for row in journal.activity()['items']}
    assert {('records.orders.hide', 'accepted'), ('records.orders.restore', 'accepted')} <= actions
