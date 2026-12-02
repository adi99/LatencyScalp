"""Durable operator journal, separate from the trading ledger."""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import sqlite3
from pathlib import Path
from uuid import UUID, uuid4
from threading import RLock
import time

ROOT = Path(__file__).resolve().parents[2]
ACTIONS = {'start', 'pause', 'resume', 'shutdown', 'emergency_exit'}
ACTIVE_STATES = ('requested', 'running')
# Audit history is bounded by age and size; commands are few and kept.
AUDIT_RETENTION_DAYS = 365
AUDIT_MAX_ROWS = 100000
PRUNE_EVERY = 1000
# Most rows one remove request may name; "remove all" has no limit.
MAX_REMOVE_IDS = 500
# A current effect observed this recently is ongoing (the monitor samples every
# 5 seconds) and cannot be removed; the Incidents page marks older ones STALE.
INCIDENT_ONGOING_SECONDS = 15
# Creating the journal's tables retries this many times while another process holds the file.
SCHEMA_ATTEMPTS = 8


def now():
    return datetime.now(timezone.utc).isoformat()


def validate_command(command):
    if not isinstance(command, dict):
        raise ValueError('Expected a command object')
    fields = {'id', 'action', 'mode', 'revision'}
    if command.get('action') == 'emergency_exit':
        fields.add('instance')
        instance = command.get('instance')
        if not isinstance(instance, str) or not instance.strip() or len(instance) > 128:
            raise ValueError('Emergency exit requires the confirmed engine instance')
    if set(command) != fields or command['action'] not in ACTIONS:
        raise ValueError('Invalid command')
    if not isinstance(command['id'], str) or str(UUID(command['id'])) != command['id']:
        raise ValueError('Invalid command ID')
    if command['mode'] not in ('shadow', 'live') or not isinstance(command['revision'], str) or len(command['revision']) > 64:
        raise ValueError('Invalid mode or configuration revision')


class Journal:
    def __init__(self, path=None):
        self._lock = RLock()
        self.memory_uri = f'file:ops-{uuid4().hex}?mode=memory&cache=shared' if path == ':memory:' else None
        self.anchor = sqlite3.connect(self.memory_uri, uri=True, check_same_thread=False) if self.memory_uri else None
        self.path = Path(path or ROOT / 'data' / 'operator.db')
        if not self.memory_uri:
            self.path.parent.mkdir(parents=True, exist_ok=True)
        # The supervisor and the dashboard create this file together on a fresh
        # install; the loser of that race waits instead of exiting.
        for attempt in range(SCHEMA_ATTEMPTS):
            try:
                self._create_schema()
                break
            except sqlite3.OperationalError as error:
                if 'locked' not in str(error) or attempt == SCHEMA_ATTEMPTS - 1:
                    raise
                time.sleep(0.5 * (attempt + 1))
        self.writes = 0
        self.prune()

    def _create_schema(self):
        with self._lock, closing(self.connect(timeout=10)) as db:
            if not self.memory_uri:
                # WAL (persistent in the file): the supervisor and the dashboard
                # both write here, and the ledger reader ATTACHes it for every
                # Orders / Trades page. Readers then never wait for a writer.
                db.execute('PRAGMA journal_mode=WAL')
            db.executescript('''CREATE TABLE IF NOT EXISTS commands (
              id TEXT PRIMARY KEY, action TEXT NOT NULL, actor TEXT NOT NULL,
              mode TEXT NOT NULL, revision TEXT NOT NULL, state TEXT NOT NULL,
              message TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
              instance TEXT);
              CREATE TABLE IF NOT EXISTS audit (
              id INTEGER PRIMARY KEY, time TEXT NOT NULL, actor TEXT NOT NULL,
              action TEXT NOT NULL, outcome TEXT NOT NULL, revision TEXT, command_id TEXT);
              -- IDs of removed commands, so a late retry cannot run one again.
              CREATE TABLE IF NOT EXISTS removed_commands (id TEXT PRIMARY KEY);
              -- Ledger orders and exit fills hidden from the Orders and Trade
              -- history tables. The trading ledger itself is never changed.
              CREATE TABLE IF NOT EXISTS hidden_records (
              kind TEXT NOT NULL, record_id TEXT NOT NULL, hidden_at TEXT NOT NULL,
              PRIMARY KEY(kind, record_id));''')
            db.executescript('''CREATE TABLE IF NOT EXISTS incident_state (
              venue TEXT, code TEXT, state TEXT, observed_at TEXT, effect TEXT,
              PRIMARY KEY(venue,code));
              CREATE TABLE IF NOT EXISTS incident_events (
              id INTEGER PRIMARY KEY, time TEXT, venue TEXT, code TEXT, state TEXT,
              effect TEXT, recovery TEXT);''')
            db.commit()

    def connect(self, timeout=3):
        db = sqlite3.connect(self.memory_uri or self.path, timeout=timeout, uri=bool(self.memory_uri))
        db.row_factory = sqlite3.Row
        return db

    @property
    def attach_uri(self):
        """Read-only URI the ledger reader ATTACHes to leave hidden records out."""
        return self.memory_uri or self.path.resolve().as_uri() + '?mode=ro'

    def hide_records(self, kind, ids, *, bulk=False):
        """Hide ledger records (``kind`` is orders or trades) from their table. Returns the count newly hidden."""
        _record_ids(kind, ids, bulk=bulk)
        stamp = now()
        with self._lock, closing(self.connect()) as db:
            before = db.total_changes
            db.executemany('INSERT OR IGNORE INTO hidden_records(kind,record_id,hidden_at) VALUES(?,?,?)',
                           [(kind, i, stamp) for i in dict.fromkeys(ids)])
            hidden = db.total_changes - before
            db.commit()
        return hidden

    def restore_records(self, kind, ids=None, *, bulk=False):
        """Show hidden records again: the named ones, or all of ``kind``. Returns the count."""
        if ids is not None:
            _record_ids(kind, ids, bulk=bulk)
            ids = list(dict.fromkeys(ids))
        elif kind not in ('orders', 'trades'):
            raise ValueError('Unknown record kind')
        with self._lock, closing(self.connect()) as db:
            if ids is None:
                restored = db.execute('DELETE FROM hidden_records WHERE kind=?', (kind,)).rowcount
            else:
                restored = db.execute('DELETE FROM hidden_records WHERE kind=? '
                                      'AND record_id IN (SELECT value FROM json_each(?))',
                                      (kind, json.dumps(ids))).rowcount
            db.commit()
        return restored

    def prune(self):
        cutoff = (datetime.now(timezone.utc) - timedelta(days=AUDIT_RETENTION_DAYS)).isoformat()
        with self._lock, closing(self.connect()) as db:
            db.execute('DELETE FROM audit WHERE time < ?', (cutoff,))
            db.execute('DELETE FROM audit WHERE id <= (SELECT id FROM audit ORDER BY id DESC LIMIT 1 OFFSET ?)',
                       (AUDIT_MAX_ROWS,))
            db.commit()

    def audit(self, actor, action, outcome, revision=None, command_id=None):
        # Callers supply fixed action/outcome codes; no request bodies or provider errors.
        with self._lock, closing(self.connect()) as db:
            db.execute('INSERT INTO audit(time,actor,action,outcome,revision,command_id) VALUES(?,?,?,?,?,?)',
                       (now(), actor, action, outcome, revision, command_id))
            db.commit()
        self.writes += 1
        if self.writes % PRUNE_EVERY == 0:
            self.prune()

    def submit(self, command, actor):
        validate_command(command)
        instance = command.get('instance')
        with self._lock, closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            if db.execute('SELECT 1 FROM removed_commands WHERE id=?', (command['id'],)).fetchone():
                raise ValueError('Command ID belongs to a removed command; send a new request')
            old = db.execute('SELECT * FROM commands WHERE id=?', (command['id'],)).fetchone()
            if old:
                if (any(old[k] != command[k] for k in ('action', 'mode', 'revision'))
                        or (instance is not None and old['instance'] != instance)):
                    raise ValueError('Command ID is already used for another request')
                return dict(old)
            # Serialize intent: a second command cannot race start or undo shutdown.
            # Emergency exit is the exception: it supersedes any other operation.
            active = db.execute("SELECT * FROM commands WHERE state IN ('requested','running')").fetchall()
            if active:
                if command['action'] != 'emergency_exit' or any(row['action'] == 'emergency_exit' for row in active):
                    raise ValueError('An operation is already in progress')
                for row in active:
                    db.execute("UPDATE commands SET state='needs_attention',message='Superseded by emergency exit',updated_at=? WHERE id=?", (now(), row['id']))
                    db.execute('INSERT INTO audit(time,actor,action,outcome,revision,command_id) VALUES(?,?,?,?,?,?)',
                               (now(), actor, row['action'], 'escalated', row['revision'], row['id']))
            stamp = now()
            db.execute('INSERT INTO commands VALUES(?,?,?,?,?,?,?,?,?,?)',
                (command['id'], command['action'], actor, command['mode'], command['revision'], 'requested', 'Queued', stamp, stamp, instance))
            db.execute('INSERT INTO audit(time,actor,action,outcome,revision,command_id) VALUES(?,?,?,?,?,?)',
                (stamp, actor, command['action'], 'requested', command['revision'], command['id']))
            db.commit()
        return self.get(command['id'])

    def get(self, command_id):
        with self._lock, closing(self.connect()) as db:
            row = db.execute('SELECT * FROM commands WHERE id=?', (command_id,)).fetchone()
            return dict(row) if row else None

    def update(self, command_id, state, message, instance=None, *, only_active=False):
        """Record a command's new state; False when ``only_active`` skips a finished command.

        ``only_active`` keeps a superseded (or otherwise finished) command's
        record intact when a worker that read it earlier reports late.
        """
        with self._lock, closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT * FROM commands WHERE id=?', (command_id,)).fetchone()
            if only_active and row['state'] not in ACTIVE_STATES:
                return False
            db.execute('UPDATE commands SET state=?,message=?,updated_at=?,instance=coalesce(?,instance) WHERE id=?',
                       (state, message, now(), instance, command_id))
            db.execute('INSERT INTO audit(time,actor,action,outcome,revision,command_id) VALUES(?,?,?,?,?,?)',
                       (now(), row['actor'], row['action'], state, row['revision'], command_id))
            db.commit()
        return True

    def commands(self, active=False):
        with self._lock, closing(self.connect()) as db:
            where = "WHERE state IN ('requested','running')" if active else ''
            return [dict(r) for r in db.execute(f'SELECT * FROM commands {where} ORDER BY created_at DESC LIMIT 50')]

    def remove_commands(self, ids=None):
        """Delete finished commands: the named ones, or all when ``ids`` is None.

        Queued and running commands are kept, since the supervisor is still
        acting on them. Returns (removed, kept) counts for the request.
        """
        ids = _ids(ids, str)
        with self._lock, closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            if ids is None:
                rows = db.execute("SELECT id FROM commands WHERE state NOT IN ('requested','running')").fetchall()
                kept = db.execute("SELECT count(*) FROM commands WHERE state IN ('requested','running')").fetchone()[0]
            else:
                marks = ','.join('?' * len(ids))
                rows = db.execute(f"SELECT id FROM commands WHERE id IN ({marks}) "
                                  "AND state NOT IN ('requested','running')", ids).fetchall()
                kept = db.execute(f"SELECT count(*) FROM commands WHERE id IN ({marks}) "
                                  "AND state IN ('requested','running')", ids).fetchone()[0]
            removed = [row['id'] for row in rows]
            db.executemany('INSERT OR IGNORE INTO removed_commands(id) VALUES(?)', [(i,) for i in removed])
            db.executemany('DELETE FROM commands WHERE id=?', [(i,) for i in removed])
            db.commit()
        return len(removed), kept

    def remove_audit(self, ids=None):
        """Delete audit rows: the named ones, or all when ``ids`` is None. Returns the count."""
        ids = _ids(ids, int)
        with self._lock, closing(self.connect()) as db:
            if ids is None:
                removed = db.execute('DELETE FROM audit').rowcount
            else:
                marks = ','.join('?' * len(ids))
                removed = db.execute(f'DELETE FROM audit WHERE id IN ({marks})', ids).rowcount
            db.commit()
        return removed

    def remove_incident_state(self, keys=None, *, clock=None):
        """Forget stale current effects: the named [venue, code] pairs, or all when ``keys`` is None.

        Ongoing effects (observed within INCIDENT_ONGOING_SECONDS) are kept:
        the monitor would record them again on its next check. Returns
        (removed, kept) counts for the request.
        """
        keys = _ids(keys, list)
        if keys is not None and any(len(k) != 2 or not all(isinstance(v, str) and 1 <= len(v) <= 64 for v in k)
                                    for k in keys):
            raise ValueError('Each current effect is [venue, code]')
        moment = clock() if clock else datetime.now(timezone.utc)
        cutoff = (moment - timedelta(seconds=INCIDENT_ONGOING_SECONDS)).isoformat()
        with self._lock, closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            if keys is None:
                kept = db.execute('SELECT count(*) FROM incident_state WHERE observed_at >= ?', (cutoff,)).fetchone()[0]
                removed = db.execute('DELETE FROM incident_state WHERE observed_at < ?', (cutoff,)).rowcount
            else:
                removed = kept = 0
                for venue, code in keys:
                    gone = db.execute('DELETE FROM incident_state WHERE venue=? AND code=? AND observed_at < ?',
                                      (venue, code, cutoff)).rowcount
                    removed += gone
                    if not gone:
                        kept += db.execute('SELECT count(*) FROM incident_state WHERE venue=? AND code=?',
                                           (venue, code)).fetchone()[0]
            db.commit()
        return removed, kept

    def remove_incident_events(self, ids=None):
        """Delete recorded transitions: the named ones, or all when ``ids`` is None. Returns the count."""
        ids = _ids(ids, int)
        with self._lock, closing(self.connect()) as db:
            if ids is None:
                removed = db.execute('DELETE FROM incident_events').rowcount
            else:
                marks = ','.join('?' * len(ids))
                removed = db.execute(f'DELETE FROM incident_events WHERE id IN ({marks})', ids).rowcount
            db.commit()
        return removed

    def observe_incidents(self, observations):
        stamp = now()
        with self._lock, closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            for item in observations:
                venue, code, state, effect = item['venue'], item['code'], item['state'], item['effect']
                old = db.execute('SELECT state FROM incident_state WHERE venue=? AND code=?', (venue, code)).fetchone()
                if old is None or old['state'] != state:
                    recovery = ('Recovered' if old and old['state'] == 'blocked' and state == 'healthy'
                                else 'Observed healthy' if state == 'healthy' else 'Unresolved' if state == 'blocked' else 'Unconfirmed')
                    db.execute('INSERT INTO incident_events(time,venue,code,state,effect,recovery) VALUES(?,?,?,?,?,?)',
                               (stamp, venue, code, state, effect, recovery))
                db.execute('INSERT OR REPLACE INTO incident_state VALUES(?,?,?,?,?)', (venue, code, state, stamp, effect))
            db.execute('DELETE FROM incident_events WHERE id <= (SELECT id FROM incident_events ORDER BY id DESC LIMIT 1 OFFSET 9999)')
            db.commit()

    def incidents(self):
        with self._lock, closing(self.connect()) as db:
            return {'current': [dict(r) for r in db.execute('SELECT * FROM incident_state ORDER BY venue,code')],
                    'events': [dict(r) for r in db.execute('SELECT * FROM incident_events ORDER BY id DESC LIMIT 200')],
                    'retained_events': db.execute('SELECT count(*) FROM incident_events').fetchone()[0]}

    def activity(self, offset=0, limit=50):
        if not 0 <= offset <= 100000 or not 1 <= limit <= 100:
            raise ValueError('Invalid pagination')
        with self._lock, closing(self.connect()) as db:
            return {'total': db.execute('SELECT count(*) FROM audit').fetchone()[0],
                    'items': [dict(r) for r in db.execute('SELECT * FROM audit ORDER BY id DESC LIMIT ? OFFSET ?', (limit, offset))]}


def _ids(ids, kind):
    """A validated, de-duplicated list of row IDs, or None for every row."""
    if ids is None:
        return None
    if (not isinstance(ids, list) or not 1 <= len(ids) <= MAX_REMOVE_IDS
            or any(type(i) is not kind for i in ids)
            or (kind is str and any(not 1 <= len(i) <= 64 for i in ids))):
        raise ValueError(f'Select between 1 and {MAX_REMOVE_IDS} rows')
    if kind is list:
        return list({tuple(i): list(i) for i in ids}.values())
    return list(dict.fromkeys(ids))


def _record_ids(kind, ids, *, bulk=False):
    """Validate a selection of ledger order or exit-fill IDs."""
    if kind not in ('orders', 'trades'):
        raise ValueError('Unknown record kind')
    if (not isinstance(ids, list) or not ids or (not bulk and len(ids) > MAX_REMOVE_IDS)
            or any(not isinstance(i, str) or not 1 <= len(i) <= 255 for i in ids)):
        raise ValueError(f'Select between 1 and {MAX_REMOVE_IDS} records')
