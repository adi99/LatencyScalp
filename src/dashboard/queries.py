"""Bounded, read-only ledger projections for the monitoring API."""
from collections import deque
from contextlib import closing
import json
import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
import threading
from src.strategy.entry_drop import lot_drop_percent, valid_drop_percent


def obj(value):
    return json.loads(value) if isinstance(value, str) else (value or {})


def money(value):
    return str(Decimal(str(value))) if value is not None else None


# Modes the engine records. Anything else (absent, or a retired mode) is unknown.
RECORDED_MODES = ('live', 'shadow', 'replay')


def recorded_mode(value):
    return value if value in RECORDED_MODES else 'unknown'


def mode_sql(expression):
    """SQL for ``recorded_mode`` of a JSON-extracted mode."""
    return f"CASE WHEN {expression} IN {RECORDED_MODES} THEN {expression} ELSE 'unknown' END"


# The ledger stores ``normalized`` as ``{}`` when it equals ``payload`` (see
# TransactionalLedger.append_captured_events), so SQL that reads a captured
# event must fall back to ``payload``, as list_captured_events does.
CAPTURED_DATA = "COALESCE(NULLIF(normalized, '{}'), payload)"


def captured_field(name):
    """SQL for one top-level field of a captured event's normalized data."""
    return f"json_extract({CAPTURED_DATA},'$.{name}')"


def iso(value):
    if not value:
        return None
    parsed = datetime.fromisoformat(str(value))
    return parsed.replace(tzinfo=timezone.utc).isoformat() if parsed.tzinfo is None else parsed.isoformat()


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
    def current_reader(self):
        return self.readers[self.active]

    def snapshot(self):
        ledger = self.active
        return {**self.readers[ledger].snapshot(), 'ledger': ledger}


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
        self.removed_at = 0
        self.totals = {mode: {'total': 0, 'accounted': 0, 'value': Decimal(0)} for mode in self.MODES}
        self.recent = {mode: deque(maxlen=self.CANDIDATES) for mode in self.MODES}

    @staticmethod
    def _mark(db, rowid):
        row = db.execute('SELECT exchange_fill_id FROM fills WHERE rowid=?', (rowid,)).fetchone()
        return row[0] if row else None

    def read(self, db, item):
        with self._lock:
            top = db.execute('SELECT max(rowid) FROM fills').fetchone()[0] or 0
            removed = 0
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='removed_exit_fills'").fetchone():
                removed = db.execute('SELECT max(rowid) FROM removed_exit_fills').fetchone()[0] or 0
            if removed != self.removed_at or top < self.after or self._mark(db, self.after) != self.mark:
                self._reset()
            self.removed_at = removed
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

    def page(self, table, limit=25, offset=0, search='', mode='all', *, hidden_uri=None,
             show_hidden=False):
        """A page of orders or exit fills, with optional visibility settings for orders."""
        if table == 'trades':
            hidden_uri = None
        with closing(self.connect()) as db:
            if hidden_uri:
                db.execute('ATTACH DATABASE ? AS ops', (hidden_uri,))
            return self._page(db, table, limit, offset, search, mode,
                              hidden=bool(hidden_uri), show_hidden=show_hidden)

    def record_ids(self, table, search='', mode='all', *, hidden_uri=None, hidden_only=False):
        """All order or exit-fill IDs matching the history view, across pages."""
        source, key, clause, args = self._history_filter(table, search, mode, hidden_only if hidden_uri else None)
        with closing(self.connect()) as db:
            if hidden_uri:
                db.execute('ATTACH DATABASE ? AS ops', (hidden_uri,))
            return [row[0] for row in db.execute(f'SELECT {key} FROM {source} WHERE {clause}', args)]

    def exit_trades(self, search='', mode='all', ids=None, *, report=False):
        """Return selected exit IDs, or a snapshot of the rows for a PDF report."""
        source, key, clause, args = self._history_filter('trades', search, mode)
        if ids is not None:
            clause += f' AND {key} IN (SELECT value FROM json_each(?))'
            args.append(json.dumps(ids))
        with closing(self.connect()) as db:
            if not report:
                return [row[0] for row in db.execute(f'SELECT {key} FROM {source} WHERE {clause}', args)]
            rows = db.execute(f'SELECT f.*, t.details AS trade_details FROM {source} WHERE {clause} '
                              'ORDER BY f.processed_at DESC, f.exchange_fill_id DESC', args)
            return [self._item(row, True) for row in rows]

    @staticmethod
    def _history_filter(table, search, mode, hidden_only=None):
        if table not in ('orders', 'trades'):
            raise ValueError('Unsupported view')
        if not isinstance(search, str) or len(search) > 100:
            raise ValueError('Invalid market search')
        if mode not in ('all', 'unknown', *RECORDED_MODES):
            raise ValueError('Invalid operating mode')
        is_trade = table == 'trades'
        source = 'fills f LEFT JOIN trade_records t ON t.exchange_fill_id=f.exchange_fill_id' if is_trade else 'orders f'
        details = 't.details' if is_trade else 'f.details'
        key = 'f.exchange_fill_id' if is_trade else 'f.client_order_id'
        where = ["f.action='sell'"] if is_trade else ['1=1']
        args = []
        if hidden_only is not None:
            operator = 'IN' if hidden_only else 'NOT IN'
            where.append(f'{key} {operator} (SELECT record_id FROM ops.hidden_records WHERE kind=?)')
            args.append(table)
        if search:
            where.append("instr(lower(f.ticker), lower(?)) > 0")
            args.append(search)
        if mode != 'all':
            mode_column = f"json_extract({details}, '$.operating_mode')"
            where.append(f'{mode_sql(mode_column)} = ?')
            args.append(mode)
        return source, key, ' AND '.join(where), args

    def _page(self, db, table, limit=25, offset=0, search='', mode='all', *, hidden=False,
              show_hidden=False):
        if not 1 <= limit <= 100 or not 0 <= offset <= 100000:
            raise ValueError('Invalid pagination')
        is_trade = table == 'trades'
        source, _, clause, args = self._history_filter(table, search, mode, False if hidden and not show_hidden else None)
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
            _, _, hidden_clause, hidden_args = self._history_filter(table, search, mode, True)
            result['hidden_total'] = db.execute(f'SELECT count(*) FROM {source} WHERE {hidden_clause}', hidden_args).fetchone()[0]
        return result

    @staticmethod
    def _item(row, is_trade):
        """One Orders or Trade history row as the API shows it."""
        d = obj(row['trade_details'] if is_trade else row['details'])
        context = d.get('execution_context') or {}
        common = {'ticker': row['ticker'], 'side': row['side'], 'mode': recorded_mode(d.get('operating_mode')),
                  'venue': 'kalshi', 'market': row['ticker'],
                  'sport': d.get('sport') or context.get('sport') or 'Unknown'}
        if is_trade:
            close = d.get('exit_accounting') or {}
            return {**common, 'id': row['exchange_fill_id'], 'time': iso(row['processed_at']),
                'pinnodds_drop_pct': valid_drop_percent(d.get('pinnodds_drop_pct')),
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

    @staticmethod
    def _realized_history(db, days=90):
        """Cumulative net realized P&L at the end of each accounting day, for the last ``days`` days.

        The running total starts from the ledger's first day, so a window that
        opens later still begins at the true cumulative figure.
        """
        rows = db.execute('SELECT accounting_day, net_realized_pnl FROM daily_accounting ORDER BY accounting_day').fetchall()
        start = (datetime.now(timezone.utc).date() - timedelta(days=days - 1)).isoformat()
        total, points = Decimal(0), []
        for row in rows:
            total += Decimal(str(row['net_realized_pnl']))
            day = str(row['accounting_day'])[:10]
            if day >= start:
                points.append({'day': day, 'net_realized_pnl': money(row['net_realized_pnl']), 'cumulative': money(total)})
        return points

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
                    'position_id': d.get('position_id') or d.get('client_order_id'),
                    'game_id': str(risk.get('pinnacle_event_id') or risk.get('event_id') or '') or None,
                    'game_id_source': 'pinnacle' if risk.get('pinnacle_event_id') else 'event',
                    'outcome': risk.get('pinnacle_role') or risk.get('outcome'),
                    'exit_state': 'Unavailable (engine evidence required)',
                    'venue': 'kalshi', 'market': row['ticker'],
                    'quantity': money(row['size']), 'cost': money(Decimal(str(row['cost_cents'])) / 100),
                    'pinnodds_drop_pct': lot_drop_percent(d.get('lots'), row['size']),
                    'entry_price': money(Decimal(str(row['cost_cents'])) / Decimal(str(row['size']))),
                    'entry_fees': d.get('remaining_entry_fees'), 'entry_time': d.get('entry_time'),
                    'target': d.get('pinnacle_target_price'), 'sport': risk.get('sport', 'Unknown'),
                    'mode': recorded_mode(risk.get('operating_mode')), 'bid': None, 'unrealized_pnl': None,
                    'quote_status': 'Unavailable', 'pending_exit': (row['ticker'], row['side']) in exiting})
            count, exposure = db.execute('SELECT count(*), coalesce(sum(cost_cents),0) FROM position_cost_lots WHERE size>0').fetchone()
            day = datetime.now(timezone.utc).date().isoformat()
            accounting = db.execute('SELECT * FROM daily_accounting WHERE accounting_day=?', (day,)).fetchone()
            cost = sum((Decimal(p['cost']) for p in positions), Decimal(0))
            reserved = db.execute("SELECT coalesce(sum(exposure),0) FROM capital_reservations WHERE action='buy'").fetchone()[0]
            venue_exposure = [{'venue': 'kalshi', 'open_cost': str(cost), 'reserved_principal': money(reserved),
                               'available_cash': None, 'cash_observed_at': None}]
            return {'ledger_available': True, 'positions': positions, 'positions_total': count,
                'bankroll_history': self.bankroll.read(db),
                'realized_history': self._realized_history(db),
                'pnl_scopes': self._pnl_scopes(db),
                'daily_accounting_count': accounting['trade_count'] if accounting else None,
                'venue_exposure': venue_exposure,
                'exposure': money(Decimal(str(exposure)) / 100),
                'daily_pnl': money(accounting['net_realized_pnl']) if accounting else None,
                'accounting_day': day, 'accounting_at': iso(accounting['updated_at']) if accounting else None,
                'orders': self._page(db, 'orders'), 'trades': self._page(db, 'trades')}

