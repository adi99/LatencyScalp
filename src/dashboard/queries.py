"""Bounded, read-only ledger projections for the monitoring API."""
from contextlib import closing
import json
import sqlite3
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path


def obj(value):
    return json.loads(value) if isinstance(value, str) else (value or {})


def money(value):
    return str(Decimal(str(value))) if value is not None else None


VENUES = ('all', 'kalshi', 'polymarket')


def venue_sql(column):
    """Venue of a ledger row: Polymarket tickers are ``PM-<asset_id>``."""
    return f"(CASE WHEN substr({column}, 1, 3) = 'PM-' THEN 'polymarket' ELSE 'kalshi' END)"


def venue_of(ticker):
    return 'polymarket' if str(ticker or '').startswith('PM-') else 'kalshi'


def market_label(ticker, *contexts):
    """Readable market name; Polymarket tickers are long asset ids."""
    for context in contexts:
        label = (context or {}).get('market_label')
        if label:
            return label
    if venue_of(ticker) == 'polymarket' and len(ticker) > 14:
        return f'Polymarket …{ticker[-8:]}'
    return ticker


def iso(value):
    if not value:
        return None
    parsed = datetime.fromisoformat(str(value))
    return parsed.replace(tzinfo=timezone.utc).isoformat() if parsed.tzinfo is None else parsed.isoformat()


class LedgerReader:
    def __init__(self, path):
        self.path = Path(path).resolve()

    def connect(self):
        # mode=ro cannot create a missing database or write to an existing one.
        db = sqlite3.connect(self.path.as_uri() + '?mode=ro', uri=True, timeout=.5)
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA query_only=ON')
        db.execute('BEGIN')
        return db

    def page(self, table, limit=25, offset=0, search='', mode='all', venue='all'):
        with closing(self.connect()) as db:
            return self._page(db, table, limit, offset, search, mode, venue)

    def _page(self, db, table, limit=25, offset=0, search='', mode='all', venue='all'):
        if table not in ('orders', 'trades'):
            raise ValueError('Unsupported view')
        if not 1 <= limit <= 100 or not 0 <= offset <= 100000 or len(search) > 100:
            raise ValueError('Invalid pagination or search')
        if mode not in ('all', 'unknown', 'live', 'demo', 'shadow', 'replay'):
            raise ValueError('Invalid operating mode')
        if venue not in VENUES:
            raise ValueError('Invalid venue')
        is_trade = table == 'trades'
        source = 'fills f LEFT JOIN trade_records t ON t.exchange_fill_id=f.exchange_fill_id' if is_trade else 'orders f'
        details = 't.details' if is_trade else 'f.details'
        where = ["f.action='sell'"] if is_trade else ['1=1']
        args = []
        if search:
            label = (f"json_extract({details}, '$.market_label')" if is_trade
                     else "json_extract(f.details, '$.execution_context.market_label')")
            where.append(f"instr(lower(f.ticker || ' ' || coalesce({label}, '')), lower(?)) > 0")
            args.append(search)
        if venue != 'all':
            where.append(f"{venue_sql('f.ticker')} = ?")
            args.append(venue)
        if mode != 'all':
            where.append(f"coalesce(json_extract({details}, '$.operating_mode'), 'unknown') = ?")
            args.append(mode)
        clause = ' AND '.join(where)
        total = db.execute(f'SELECT count(*) FROM {source} WHERE {clause}', args).fetchone()[0]
        fields = 'f.*, t.details AS trade_details' if is_trade else 'f.*'
        order = 'f.processed_at DESC, f.exchange_fill_id DESC' if is_trade else 'f.updated_at DESC, f.client_order_id DESC'
        rows = db.execute(f'SELECT {fields} FROM {source} WHERE {clause} ORDER BY {order} LIMIT ? OFFSET ?', [*args, limit, offset])
        items = []
        for row in rows:
            d = obj(row['trade_details'] if is_trade else row['details'])
            context = d.get('execution_context') or {}
            common = {'ticker': row['ticker'], 'side': row['side'], 'mode': d.get('operating_mode', 'unknown'),
                      'venue': venue_of(row['ticker']), 'market': market_label(row['ticker'], d, context),
                      'sport': d.get('sport') or context.get('sport') or 'Unknown'}
            if is_trade:
                close = d.get('exit_accounting') or {}
                items.append({**common, 'id': row['exchange_fill_id'], 'time': iso(row['processed_at']),
                    'quantity': money(row['size']), 'exit_price': money(row['price_cents']),
                    'entry_cost': close.get('entry_cost'), 'entry_fees': close.get('entry_fees'),
                    'exit_fees': money(row['fee']), 'net_pnl': close.get('net_pnl'),
                    'entry_time': close.get('entry_time'), 'reason': close.get('reason', 'Unknown'),
                    'status': ('Closed' if close['position_closed'] else 'Partial exit') if 'position_closed' in close else 'Executed exit',
                    'accounting_available': close.get('net_pnl') is not None})
            else:
                items.append({**common, 'id': row['client_order_id'], 'exchange_id': row['exchange_order_id'],
                    'time': iso(row['updated_at']), 'action': row['action'], 'price': money(row['price_cents']),
                    'quantity': money(row['quantity']), 'filled_quantity': money(row['filled_quantity']),
                    'fees': money(row['fees']), 'status': row['status']})
        return {'items': items, 'total': total, 'limit': limit, 'offset': offset}

    def snapshot(self):
        with closing(self.connect()) as db:
            positions = []
            exiting = {tuple(r) for r in db.execute(
                "SELECT DISTINCT ticker, side FROM capital_reservations WHERE action='sell'")}
            for row in db.execute('SELECT * FROM position_cost_lots WHERE size > 0 ORDER BY updated_at DESC'):
                d = obj(row['details'])
                risk = d.get('risk_context') or {}
                positions.append({'id': row['position_key'], 'ticker': row['ticker'], 'side': row['side'],
                    'venue': venue_of(row['ticker']), 'market': market_label(row['ticker'], risk),
                    'quantity': money(row['size']), 'cost': money(Decimal(str(row['cost_cents'])) / 100),
                    'entry_price': money(Decimal(str(row['cost_cents'])) / Decimal(str(row['size']))),
                    'entry_fees': d.get('remaining_entry_fees'), 'entry_time': d.get('entry_time'),
                    'target': d.get('pinnacle_target_price'), 'sport': risk.get('sport', 'Unknown'),
                    'mode': risk.get('operating_mode', 'unknown'), 'bid': None, 'unrealized_pnl': None,
                    'quote_status': 'Unavailable', 'pending_exit': (row['ticker'], row['side']) in exiting})
            count, exposure = db.execute('SELECT count(*), coalesce(sum(cost_cents),0) FROM position_cost_lots WHERE size>0').fetchone()
            day = datetime.now(timezone.utc).date().isoformat()
            accounting = db.execute('SELECT * FROM daily_accounting WHERE accounting_day=?', (day,)).fetchone()
            return {'ledger_available': True, 'positions': positions, 'positions_total': count,
                'exposure': money(Decimal(str(exposure)) / 100),
                'daily_pnl': money(accounting['net_realized_pnl']) if accounting else None,
                'accounting_day': day, 'accounting_at': iso(accounting['updated_at']) if accounting else None,
                'orders': self._page(db, 'orders'), 'trades': self._page(db, 'trades')}

