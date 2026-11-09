"""Bounded, read-only ledger projections for the monitoring API."""
from collections import deque
from contextlib import closing
import json
import sqlite3
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import threading


def obj(value):
    return json.loads(value) if isinstance(value, str) else (value or {})


def money(value):
    return str(Decimal(str(value))) if value is not None else None


VENUES = ('all', 'kalshi', 'polymarket')


# Modes the engine records. Anything else (absent, or a retired mode) is unknown.
RECORDED_MODES = ('live', 'shadow', 'replay')


def recorded_mode(value):
    return value if value in RECORDED_MODES else 'unknown'


def mode_sql(expression):
    """SQL for ``recorded_mode`` of a JSON-extracted mode."""
    return f"CASE WHEN {expression} IN {RECORDED_MODES} THEN {expression} ELSE 'unknown' END"


def venue_sql(column):
    """Venue of a ledger row: Polymarket tickers are ``PM-<asset_id>``.

    A record without a ticker (an alert rejected before any market was chosen)
    has no venue, so it matches only the ``all`` filter.
    """
    return (f"(CASE WHEN {column} IS NULL THEN NULL "
            f"WHEN substr({column}, 1, 3) = 'PM-' THEN 'polymarket' ELSE 'kalshi' END)")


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


LIVE_LEDGER = ('LEDGER_DATABASE_URL', 'sqlite+aiosqlite:///./data/ledger.db')
SHADOW_LEDGER = ('SHADOW_LEDGER_DATABASE_URL', 'sqlite+aiosqlite:///./data/ledger-shadow.db')


def ledger_path(root, setting=LIVE_LEDGER):
    """A configured SQLite ledger file, relative paths resolved from ``root``."""
    import os
    from src.storage.sqlite import sqlite_database_path
    name, default = setting
    path = Path(sqlite_database_path(os.getenv(name, default)))
    return path if path.is_absolute() else Path(root) / path


class ActiveLedgerReader:
    """Reads the live or the shadow ledger, whichever the engine is writing.

    Shadow paper trading keeps its fills and positions in a separate ledger,
    so every dashboard view follows the engine to the one it uses.
    """

    def __init__(self, live, shadow):
        self.readers = {'live': live, 'shadow': shadow}
        self.active = 'live'

    def select(self, ledger):
        if ledger in self.readers:
            self.active = ledger
        return self.active

    @property
    def path(self):
        return self.readers[self.active].path

    def connect(self):
        return self.readers[self.active].connect()

    def page(self, *args, **kwargs):
        return self.readers[self.active].page(*args, **kwargs)

    def record_ids(self, table):
        return self.readers[self.active].record_ids(table)

    def snapshot(self):
        return {**self.readers[self.active].snapshot(), 'ledger': self.active}


class ExitTotals:
    """Realized exit P&L per mode, reading each exit fill once.

    Sums recorded exit accounting, including partial exits, without a page
    limit; an absent mode or cost basis stays unknown rather than counting as
    live. Fills and their trade records are insert-only and committed
    together, so the fill rowid is the read cursor and each refresh reads only
    exits added since. A ledger replaced underneath is detected by the row at
    the cursor changing, and is then read again in full.
    """

    RECENT = 25
    # Candidates kept per mode in insertion order; the page orders them by
    # processed_at like Trade history, so a little clock skew cannot drop one.
    CANDIDATES = 100
    MODES = ('all', *RECORDED_MODES, 'unknown')

    def __init__(self):
        self._lock = threading.Lock()
        self._reset()

    def _reset(self):
        self.after = 0
        self.mark = None
        self.totals = {mode: {'total': 0, 'accounted': 0, 'value': Decimal(0)} for mode in self.MODES}
        self.recent = {mode: deque(maxlen=self.CANDIDATES) for mode in self.MODES}

    @staticmethod
    def _mark(db, rowid):
        row = db.execute('SELECT exchange_fill_id FROM fills WHERE rowid=?', (rowid,)).fetchone()
        return row[0] if row else None

    def read(self, db, item):
        with self._lock:
            top = db.execute('SELECT max(rowid) FROM fills').fetchone()[0] or 0
            if top < self.after or self._mark(db, self.after) != self.mark:
                self._reset()
            if top > self.after:
                for row in db.execute("""SELECT f.rowid, t.details FROM fills f LEFT JOIN trade_records t
                        ON t.exchange_fill_id=f.exchange_fill_id
                        WHERE f.action='sell' AND f.rowid > ? AND f.rowid <= ? ORDER BY f.rowid""",
                        (self.after, top)):
                    details = obj(row['details'])
                    mode = recorded_mode(details.get('operating_mode'))
                    value = (details.get('exit_accounting') or {}).get('net_pnl')
                    for scope in ('all', mode):
                        self.totals[scope]['total'] += 1
                        self.recent[scope].append(row[0])
                        if value is not None:
                            self.totals[scope]['accounted'] += 1
                            self.totals[scope]['value'] += Decimal(str(value))
                self.after, self.mark = top, self._mark(db, top)
            return {mode: {'exit_count': row['total'], 'accounted_exits': row['accounted'],
                           'realized_exit_pnl': str(row['value']) if row['accounted'] else None,
                           'recent_exits': [item(fill, True) for fill in db.execute(
                               """SELECT f.*, t.details AS trade_details FROM fills f LEFT JOIN trade_records t
                                  ON t.exchange_fill_id=f.exchange_fill_id
                                  WHERE f.rowid IN (SELECT value FROM json_each(?))
                                  ORDER BY f.processed_at DESC, f.exchange_fill_id DESC LIMIT ?""",
                               (json.dumps(list(self.recent[mode])), self.RECENT))]}
                    for mode, row in self.totals.items()}


class LedgerReader:
    def __init__(self, path):
        self.path = Path(path).resolve()
        # Both read only what the ledger added since the previous snapshot.
        self.exits = ExitTotals()
        from .bankroll import BankrollHistory
        self.bankroll = BankrollHistory()

    def connect(self):
        # mode=ro cannot create a missing database or write to an existing one.
        db = sqlite3.connect(self.path.as_uri() + '?mode=ro', uri=True, timeout=.5)
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA query_only=ON')
        db.execute('BEGIN')
        return db

    def page(self, table, limit=25, offset=0, search='', mode='all', venue='all', *, hidden_uri=None,
             show_hidden=False):
        """A page of orders or exit fills. With ``hidden_uri`` (the operator journal), records the
        operator hid are left out, or with ``show_hidden`` included and flagged."""
        with closing(self.connect()) as db:
            if hidden_uri:
                db.execute('ATTACH DATABASE ? AS ops', (hidden_uri,))
            return self._page(db, table, limit, offset, search, mode, venue,
                              hidden=bool(hidden_uri), show_hidden=show_hidden)

    def record_ids(self, table):
        """Every order or exit-fill ID the ledger holds, for hiding them all."""
        if table not in ('orders', 'trades'):
            raise ValueError('Unsupported view')
        query = ("SELECT exchange_fill_id FROM fills WHERE action='sell'" if table == 'trades'
                 else 'SELECT client_order_id FROM orders')
        with closing(self.connect()) as db:
            return [row[0] for row in db.execute(query)]

    def _page(self, db, table, limit=25, offset=0, search='', mode='all', venue='all', *, hidden=False,
              show_hidden=False):
        if table not in ('orders', 'trades'):
            raise ValueError('Unsupported view')
        if not 1 <= limit <= 100 or not 0 <= offset <= 100000 or len(search) > 100:
            raise ValueError('Invalid pagination or search')
        if mode not in ('all', 'unknown', *RECORDED_MODES):
            raise ValueError('Invalid operating mode')
        if venue not in VENUES:
            raise ValueError('Invalid venue')
        is_trade = table == 'trades'
        source = 'fills f LEFT JOIN trade_records t ON t.exchange_fill_id=f.exchange_fill_id' if is_trade else 'orders f'
        details = 't.details' if is_trade else 'f.details'
        key = 'f.exchange_fill_id' if is_trade else 'f.client_order_id'
        where = ["f.action='sell'"] if is_trade else ['1=1']
        args = []
        if hidden and not show_hidden:
            where.append(f'{key} NOT IN (SELECT record_id FROM ops.hidden_records WHERE kind=?)')
            args.append(table)
        if search:
            label = (f"json_extract({details}, '$.market_label')" if is_trade
                     else "json_extract(f.details, '$.execution_context.market_label')")
            where.append(f"instr(lower(f.ticker || ' ' || coalesce({label}, '')), lower(?)) > 0")
            args.append(search)
        if venue != 'all':
            where.append(f"{venue_sql('f.ticker')} = ?")
            args.append(venue)
        if mode != 'all':
            mode_column = f"json_extract({details}, '$.operating_mode')"
            where.append(f'{mode_sql(mode_column)} = ?')
            args.append(mode)
        clause = ' AND '.join(where)
        total = db.execute(f'SELECT count(*) FROM {source} WHERE {clause}', args).fetchone()[0]
        fields = 'f.*, t.details AS trade_details' if is_trade else 'f.*'
        order = 'f.processed_at DESC, f.exchange_fill_id DESC' if is_trade else 'f.updated_at DESC, f.client_order_id DESC'
        rows = db.execute(f'SELECT {fields} FROM {source} WHERE {clause} ORDER BY {order} LIMIT ? OFFSET ?', [*args, limit, offset])
        items = [self._item(row, is_trade) for row in rows]
        result = {'items': items, 'total': total, 'limit': limit, 'offset': offset}
        if hidden:
            hidden_ids = {row[0] for row in db.execute(
                'SELECT record_id FROM ops.hidden_records WHERE kind=? AND record_id IN (SELECT value FROM json_each(?))',
                (table, json.dumps([item['id'] for item in items])))}
            for item in items:
                item['hidden'] = item['id'] in hidden_ids
            result['hidden_total'] = db.execute(
                'SELECT count(*) FROM ops.hidden_records WHERE kind=?', (table,)).fetchone()[0]
        return result

    @staticmethod
    def _item(row, is_trade):
        """One Orders or Trade history row as the API shows it."""
        d = obj(row['trade_details'] if is_trade else row['details'])
        context = d.get('execution_context') or {}
        common = {'ticker': row['ticker'], 'side': row['side'], 'mode': recorded_mode(d.get('operating_mode')),
                  'venue': venue_of(row['ticker']), 'market': market_label(row['ticker'], d, context),
                  'sport': d.get('sport') or context.get('sport') or 'Unknown'}
        if is_trade:
            close = d.get('exit_accounting') or {}
            return {**common, 'id': row['exchange_fill_id'], 'time': iso(row['processed_at']),
                'quantity': money(row['size']), 'exit_price': money(row['price_cents']),
                'entry_cost': close.get('entry_cost'), 'entry_fees': close.get('entry_fees'),
                'exit_fees': money(row['fee']), 'net_pnl': close.get('net_pnl'),
                'entry_time': close.get('entry_time'), 'reason': close.get('reason', 'Unknown'),
                'status': ('Closed' if close['position_closed'] else 'Partial exit') if 'position_closed' in close else 'Executed exit',
                'accounting_available': close.get('net_pnl') is not None}
        else:
            return {**common, 'id': row['client_order_id'], 'exchange_id': row['exchange_order_id'],
                'time': iso(row['updated_at']), 'action': row['action'], 'price': money(row['price_cents']),
                'quantity': money(row['quantity']), 'filled_quantity': money(row['filled_quantity']),
                'fees': money(row['fees']), 'status': row['status']}

    def _pnl_scopes(self, db):
        return self.exits.read(db, self._item)

    def snapshot(self):
        with closing(self.connect()) as db:
            positions = []
            exiting = {tuple(r) for r in db.execute(
                "SELECT DISTINCT ticker, side FROM capital_reservations WHERE action='sell'")}
            for row in db.execute('SELECT * FROM position_cost_lots WHERE size > 0 ORDER BY updated_at DESC'):
                d = obj(row['details'])
                risk = d.get('risk_context') or {}
                positions.append({'id': row['position_key'], 'ticker': row['ticker'], 'side': row['side'],
                    'game_id': str(risk.get('pinnacle_event_id') or risk.get('event_id') or '') or None,
                    'game_id_source': 'pinnacle' if risk.get('pinnacle_event_id') else 'event',
                    'outcome': risk.get('pinnacle_role') or risk.get('outcome'),
                    'exit_state': 'Unavailable (engine evidence required)',
                    'venue': venue_of(row['ticker']), 'market': market_label(row['ticker'], risk),
                    'quantity': money(row['size']), 'cost': money(Decimal(str(row['cost_cents'])) / 100),
                    'entry_price': money(Decimal(str(row['cost_cents'])) / Decimal(str(row['size']))),
                    'entry_fees': d.get('remaining_entry_fees'), 'entry_time': d.get('entry_time'),
                    'target': d.get('pinnacle_target_price'), 'sport': risk.get('sport', 'Unknown'),
                    'mode': recorded_mode(risk.get('operating_mode')), 'bid': None, 'unrealized_pnl': None,
                    'quote_status': 'Unavailable', 'pending_exit': (row['ticker'], row['side']) in exiting})
            count, exposure = db.execute('SELECT count(*), coalesce(sum(cost_cents),0) FROM position_cost_lots WHERE size>0').fetchone()
            day = datetime.now(timezone.utc).date().isoformat()
            accounting = db.execute('SELECT * FROM daily_accounting WHERE accounting_day=?', (day,)).fetchone()
            venue_exposure = []
            for venue in ('kalshi', 'polymarket'):
                cost = sum((Decimal(p['cost']) for p in positions if p['venue'] == venue), Decimal(0))
                reserved = db.execute(f"SELECT coalesce(sum(exposure),0) FROM capital_reservations WHERE action='buy' AND {venue_sql('ticker')}=?", (venue,)).fetchone()[0]
                venue_exposure.append({'venue': venue, 'open_cost': str(cost), 'reserved_principal': money(reserved), 'available_cash': None, 'cash_observed_at': None})
            return {'ledger_available': True, 'positions': positions, 'positions_total': count,
                'bankroll_history': self.bankroll.read(db),
                'pnl_scopes': self._pnl_scopes(db),
                'daily_accounting_count': accounting['trade_count'] if accounting else None,
                'venue_exposure': venue_exposure,
                'exposure': money(Decimal(str(exposure)) / 100),
                'daily_pnl': money(accounting['net_realized_pnl']) if accounting else None,
                'accounting_day': day, 'accounting_at': iso(accounting['updated_at']) if accounting else None,
                'orders': self._page(db, 'orders'), 'trades': self._page(db, 'trades')}

