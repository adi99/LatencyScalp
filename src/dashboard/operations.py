"""Durable operator journal, separate from the trading ledger."""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import sqlite3
from pathlib import Path
from uuid import UUID, uuid4
from threading import RLock

ROOT = Path(__file__).resolve().parents[2]
ACTIONS = {'start', 'pause', 'resume', 'shutdown', 'emergency_exit'}
ACTIVE_STATES = ('requested', 'running')
# Audit history is bounded by age and size; commands are few and kept.
AUDIT_RETENTION_DAYS = 365
AUDIT_MAX_ROWS = 100000
PRUNE_EVERY = 1000


def now():
    return datetime.now(timezone.utc).isoformat()


class Journal:
    def __init__(self, path=None):
        self._lock = RLock()
        self.memory_uri = f'file:ops-{uuid4().hex}?mode=memory&cache=shared' if path == ':memory:' else None
        self.anchor = sqlite3.connect(self.memory_uri, uri=True, check_same_thread=False) if self.memory_uri else None
        self.path = Path(path or ROOT / 'data' / 'operator.db')
        if not self.memory_uri:
            self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._lock, closing(self.connect()) as db:
            db.executescript('''CREATE TABLE IF NOT EXISTS commands (
              id TEXT PRIMARY KEY, action TEXT NOT NULL, actor TEXT NOT NULL,
              mode TEXT NOT NULL, revision TEXT NOT NULL, state TEXT NOT NULL,
              message TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
              instance TEXT);
              CREATE TABLE IF NOT EXISTS audit (
              id INTEGER PRIMARY KEY, time TEXT NOT NULL, actor TEXT NOT NULL,
              action TEXT NOT NULL, outcome TEXT NOT NULL, revision TEXT, command_id TEXT);''')
            db.executescript('''CREATE TABLE IF NOT EXISTS incident_state (
              venue TEXT, code TEXT, state TEXT, observed_at TEXT, effect TEXT,
              PRIMARY KEY(venue,code));
              CREATE TABLE IF NOT EXISTS incident_events (
              id INTEGER PRIMARY KEY, time TEXT, venue TEXT, code TEXT, state TEXT,
              effect TEXT, recovery TEXT);''')
            db.commit()
        self.writes = 0
        self.prune()

    def connect(self):
        db = sqlite3.connect(self.memory_uri or self.path, timeout=3, uri=bool(self.memory_uri))
        db.row_factory = sqlite3.Row
        return db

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
        if not isinstance(command, dict) or set(command) != {'id', 'action', 'mode', 'revision'}:
            raise ValueError('Expected id, action, mode and revision')
        if str(UUID(command['id'])) != command['id'] or command['action'] not in ACTIONS:
            raise ValueError('Invalid command')
        if command['mode'] not in ('shadow', 'live') or not isinstance(command['revision'], str) or len(command['revision']) > 64:
            raise ValueError('Invalid mode or configuration revision')
        with self._lock, closing(self.connect()) as db:
            db.execute('BEGIN IMMEDIATE')
            old = db.execute('SELECT * FROM commands WHERE id=?', (command['id'],)).fetchone()
            if old:
                if any(old[k] != command[k] for k in ('action', 'mode', 'revision')):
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
            db.execute('INSERT INTO commands VALUES(?,?,?,?,?,?,?,?,?,NULL)',
                (command['id'], command['action'], actor, command['mode'], command['revision'], 'requested', 'Queued', stamp, stamp))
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
