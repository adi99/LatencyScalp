"""Shared builders for test_queries.py (dashboard ledger reads: snapshots, venues and ledger selection); other test modules use them too."""
import pytest_asyncio
from datetime import datetime, timezone
from decimal import Decimal

from sqlalchemy import insert, create_engine

from src.dashboard.queries import LedgerReader
from src.storage.ledger import (
    TransactionalLedger,
    orders,
    fills,
    trade_records,
    position_cost_lots,
    daily_accounting,
    metadata,
)
from tests.dashboard.product_helpers import Vault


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


KEY = "ab" * 32


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def raise_for_status(self):
        return None

    async def json(self):
        return self.payload


class Client:
    def __init__(self, payload=None, error=None):
        self.payload, self.error = payload, error

    def get(self, *args, **kwargs):
        if self.error:
            raise self.error
        return FakeResponse(self.payload)


class Gateway:
    def __init__(self, *, private_key, wallet, fail=False, closed=False):
        self.private_key, self.wallet_arg, self.fail, self.closed = private_key, wallet, fail, closed
        self.wallet = wallet or "0xDEPOSIT"
        self.closed_called = False

    async def start(self):
        if self.fail:
            raise RuntimeError("rejected")

    async def collateral_balance(self):
        return Decimal("12.5")

    async def closed_only(self):
        return self.closed

    async def close(self):
        raise RuntimeError("close errors are ignored")


def ledger(path):
    engine = create_engine(f'sqlite:///{path}')
    metadata.create_all(engine)
    engine.dispose()
    return LedgerReader(path)
