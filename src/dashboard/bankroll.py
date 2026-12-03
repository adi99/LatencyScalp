"""Daily venue bankroll from persisted reconciliation evidence; never backfill.

Live reconciliation stores a run every few seconds and the ledger keeps every
run, so reading them all on each dashboard refresh grows without bound.
``BankrollHistory`` reads each run once: it remembers the best point per day
and venue and on later refreshes reads only runs added since.
"""
import hashlib
import json
import threading
from bisect import bisect_left
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from math import isfinite

from ..utils.timestamps import parse_timestamp

WINDOW_DAYS = 90
# Runs read per refresh while catching up, about half a second of work. Later
# refreshes read only the few runs written since the previous one.
CHUNK_ROWS = 20000
# Runs that started more than this before the window cannot hold evidence in
# it (``as_of`` precedes the run); the margin absorbs venue clock skew.
START_MARGIN = timedelta(days=1)

_EVIDENCE = """
    SELECT r.id, j.value AS point,
           date(json_extract(j.value, '$.as_of')) AS day,
           julianday(json_extract(j.value, '$.as_of')) AS observed,
           json_extract(j.value, '$.venue') AS venue
    FROM reconciliation_runs r, json_each(r.summary, '$.venue_bankroll') j
    WHERE r.id > ? AND r.id <= ?
      AND json_extract(j.value, '$.mode') = 'live'
      AND json_extract(j.value, '$.venue') = 'kalshi'
"""


def _window(now):
    now = now or datetime.now(timezone.utc)
    return (now.date() - timedelta(days=WINDOW_DAYS - 1)).isoformat(), now.date().isoformat()


class BankrollHistory:
    """The latest reported account point per UTC day and live venue.

    Reconciliation runs are insert-only with increasing ids, so ``id`` is the
    read cursor. A ledger replaced underneath (restore, new file) is detected
    by the cursor row changing and read again from the start of the window.
    """

    def __init__(self, chunk_rows=CHUNK_ROWS):
        self.chunk_rows = chunk_rows
        self._lock = threading.Lock()
        self._reset()

    def _reset(self):
        self._flows = {}  # (venue, mode, previous as_of, as_of) -> trading cash in that interval
        self._fills_version = None
        self.after_id = None
        self.cursor_mark = None  # digest of the run at after_id
        self.best = {}  # (day, venue) -> (observed, id, point)

    @staticmethod
    def _mark(db, run_id):
        row = db.execute('SELECT summary FROM reconciliation_runs WHERE id=?', (run_id,)).fetchone()
        return hashlib.sha256(str(row[0]).encode()).hexdigest() if row else None

    @staticmethod
    def _first_id(db, start):
        """First run id worth reading for a window starting at ``start``."""
        # Separate statements: SQLite answers a lone min() or max() from the
        # key index, but scans the table for both in one statement.
        low = db.execute('SELECT min(id) FROM reconciliation_runs').fetchone()[0]
        high = db.execute('SELECT max(id) FROM reconciliation_runs').fetchone()[0]
        if low is None:
            return 0
        # Runs are written as they happen, so started_at rises with id: binary
        # search on the primary key costs a few lookups instead of a scan.
        threshold = (datetime.fromisoformat(start) - START_MARGIN).date().isoformat()
        high += 1
        while low < high:
            middle = (low + high) // 2
            row = db.execute('SELECT id, date(started_at) >= ? FROM reconciliation_runs '
                             'WHERE id >= ? ORDER BY id LIMIT 1', (threshold, middle)).fetchone()
            if row is None or row[1]:
                high = middle
            else:
                low = row[0] + 1
        return low

    def read(self, db, now=None):
        start, end = _window(now)
        with self._lock:
            top = db.execute('SELECT max(id) FROM reconciliation_runs').fetchone()[0] or 0
            if self.after_id is not None and (
                    top < self.after_id or self._mark(db, self.after_id) != self.cursor_mark):
                self._reset()
            if self.after_id is None:
                self.after_id = self._first_id(db, start) - 1
                self.cursor_mark = self._mark(db, self.after_id)
            upto = top if self.chunk_rows is None else min(top, self.after_id + self.chunk_rows)
            if upto > self.after_id:
                for row in db.execute(_EVIDENCE, (self.after_id, upto)):
                    if row['day'] is None or row['day'] < start:
                        continue
                    key, rank = (row['day'], row['venue']), (row['observed'], row['id'])
                    held = self.best.get(key)
                    # A late arrival never replaces newer evidence for that day.
                    if held is None or rank > held[:2]:
                        self.best[key] = (*rank, row['point'])
                self.after_id = upto
                self.cursor_mark = self._mark(db, upto)
            for key in [key for key in self.best if key[0] < start]:
                del self.best[key]
            points = [dict(json.loads(point), day=day)
                      for (day, _venue), (_observed, _id, point) in sorted(self.best.items())
                      if day <= end]
            self._annotate_flows(db, points)
            return {'start': start, 'end': end, 'points': points,
                    # False while older runs are still being read.
                    'complete': self.after_id >= top}

    def _annotate_flows(self, db, points):
        """Mark cash changes the ledger's fills do not explain: deposits and withdrawals.

        Between two balance observations, Kalshi cash changes only through
        fills (buys, sells, fees and settlements, which are booked as fills)
        and transfers in or out. Whatever the recorded fills do not explain is
        reported as ``external_flow``; ``flow`` marks the material ones (at
        least $1 and 0.5% of equity), so a fill landing near an observation's
        timestamp does not look like a transfer. Trading on the same account
        outside this bot also shows up here.
        """
        version = tuple(db.execute(f'SELECT max(rowid) FROM {table}').fetchone()[0]
                        if _has_table(db, table) else None for table in ('fills', 'removed_exit_fills'))
        if version != self._fills_version:
            self._flows.clear()
            self._fills_version = version
        pairs = []
        for previous, point in zip(points, points[1:]):
            if (previous['venue'], previous['mode']) != (point['venue'], point['mode']):
                continue
            key = (point['venue'], point['mode'], previous.get('as_of'), point.get('as_of'))
            pairs.append((key, previous, point))
        missing = [key for key, _, _ in pairs if key not in self._flows]
        if missing:
            self._flows.update(_trading_cash_intervals(db, missing))
        for key, previous, point in pairs:
            traded = self._flows[key]
            try:
                change = Decimal(point['cash']) - Decimal(previous['cash'])
                equity = Decimal(point['equity'])
            except (KeyError, InvalidOperation, TypeError):
                continue
            if traded is None:
                continue
            external = change - traded
            point.update(trading_cash=str(traded), external_flow=str(external),
                         flow=abs(external) >= max(Decimal(1), equity * Decimal('0.005')))
        for key in set(self._flows) - {key for key, _, _ in pairs}:
            del self._flows[key]


def trading_cash(db, start, end):
    """Cash the ledger's fills moved between two times: sale proceeds less purchase costs and fees."""
    key = ('kalshi', 'live', start, end)
    return _trading_cash_intervals(db, [key])[key]


def _has_table(db, table):
    return db.execute('SELECT 1 FROM sqlite_master WHERE name=?', (table,)).fetchone() is not None


def _fill_time(raw_payload, processed_at):
    """Prefer the exchange's execution timestamp. Compact receipts may only have processing time."""
    try:
        payload = json.loads(raw_payload) if raw_payload else {}
    except (TypeError, ValueError):
        payload = {}
    if isinstance(payload, dict):
        msg = payload.get('msg')
        if isinstance(msg, dict):
            payload = msg
        for key in ('ts_ms', 'ts', 'created_time'):
            value = payload.get(key)
            if value is None or isinstance(value, bool):
                continue
            try:
                numeric = float(value)
            except (TypeError, ValueError):
                try:
                    return parse_timestamp(value).timestamp()
                except (ValueError, OverflowError, OSError):
                    continue
            if isfinite(numeric) and numeric > 0:
                return numeric / 1000 if key == 'ts_ms' or numeric > 1e12 else numeric
    return parse_timestamp(processed_at).timestamp()


def _trading_cash_intervals(db, keys):
    """Attribute fills to nonoverlapping balance intervals in a single ledger scan."""
    result = dict.fromkeys(keys)
    intervals = []
    for key in keys:
        try:
            start, end = (parse_timestamp(value).timestamp() for value in key[2:])
        except (ValueError, OverflowError, OSError):
            continue
        intervals.append((end, start, key))
    if not intervals or not _has_table(db, 'fills'):
        return result
    intervals.sort()
    ends = [end for end, _, _ in intervals]
    columns = {row[1] for row in db.execute('PRAGMA table_info(fills)')}
    payload = 'raw_payload' if 'raw_payload' in columns else 'NULL'
    source = f'SELECT action, size, price_cents, fee, processed_at, {payload} FROM fills'
    if _has_table(db, 'removed_exit_fills'):
        source += " UNION ALL SELECT 'sell', size, price_cents, fee, processed_at, NULL FROM removed_exit_fills"
    totals = dict.fromkeys((key for _, _, key in intervals), Decimal(0))
    try:
        for action, size, price, fee, processed_at, raw_payload in db.execute(source):
            try:
                occurred = _fill_time(raw_payload, processed_at)
            except (ValueError, OverflowError, OSError):
                continue
            index = bisect_left(ends, occurred)
            if index == len(intervals) or occurred <= intervals[index][1]:
                continue
            key = intervals[index][2]
            notional = Decimal(str(size)) * Decimal(str(price)) / 100
            totals[key] += (notional if action == 'sell' else -notional) - Decimal(str(fee or 0))
    except Exception:
        return result
    result.update({key: total.quantize(Decimal('0.0001')) for key, total in totals.items()})
    return result
