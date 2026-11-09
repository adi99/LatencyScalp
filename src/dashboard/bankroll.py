"""Daily venue bankroll from persisted reconciliation evidence; never backfill.

Live reconciliation stores a run every few seconds and the ledger keeps every
run, so reading them all on each dashboard refresh grows without bound.
``BankrollHistory`` reads each run once: it remembers the best point per day
and venue and on later refreshes reads only runs added since.
"""
import hashlib
import json
import threading
from datetime import datetime, timedelta, timezone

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
      AND json_extract(j.value, '$.venue') IN ('kalshi', 'polymarket')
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
        columns = {row[1] for row in db.execute('PRAGMA table_info(reconciliation_runs)')}
        # Separate statements: SQLite answers a lone min() or max() from the
        # key index, but scans the table for both in one statement.
        low = db.execute('SELECT min(id) FROM reconciliation_runs').fetchone()[0]
        high = db.execute('SELECT max(id) FROM reconciliation_runs').fetchone()[0]
        if low is None or 'started_at' not in columns:
            return low or 0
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
            return {'start': start, 'end': end, 'points': points,
                    # False while older runs are still being read.
                    'complete': self.after_id >= top}


def daily_bankroll(db, now=None):
    """The whole window in one read."""
    return BankrollHistory(chunk_rows=None).read(db, now)
