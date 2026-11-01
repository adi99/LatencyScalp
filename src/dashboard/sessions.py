"""Signed-in dashboard sessions.

A session lasts until the admin signs out or the password changes; it does
not time out. With a path, sessions survive dashboard restarts. Only SHA-256
digests of the cookie and session key are written, so a copy of the file
cannot be used to sign in.
"""
import hashlib
import hmac
import json
import os
from pathlib import Path
import secrets
import threading
import uuid
from datetime import datetime, timezone

from src.utils.logger import get_logger

logger = get_logger(__name__)
MAX_SESSIONS = 32


def _digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


class SessionStore:
    def __init__(self, path=None):
        # Login/logout/password changes run in worker threads. Serialize the
        # mutation and its file replacement, not just the replacement itself.
        self._lock = threading.RLock()
        self.path = Path(path) if path else None
        self._sessions = {}  # cookie digest -> {'key', 'account', 'created_at'}
        # One-action password confirmations are never written to disk.
        self._confirmed = {}
        if self.path:
            try:
                data = json.loads(self.path.read_text(encoding='utf-8'))
                if isinstance(data, dict):
                    self._sessions = {k: v for k, v in data.items()
                                      if isinstance(v, dict) and {'key', 'account'} <= v.keys()}
            except FileNotFoundError:
                pass
            except (OSError, ValueError):
                logger.warning('Dashboard sessions could not be read; signing in again is required')

    def _save(self):
        if not self.path:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_name(f'{self.path.name}.{uuid.uuid4().hex}.tmp')
        try:
            fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, 'w', encoding='utf-8') as handle:
                json.dump(self._sessions, handle)
            os.replace(temporary, self.path)
        finally:
            temporary.unlink(missing_ok=True)

    def create(self, account):
        """A new (cookie, key) pair for ``account`` (its fingerprint)."""
        with self._lock:
            if len(self._sessions) >= MAX_SESSIONS:
                oldest = min(self._sessions, key=lambda k: self._sessions[k].get('created_at', ''))
                del self._sessions[oldest]
                self._confirmed.pop(oldest, None)
            cookie, key = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
            self._sessions[_digest(cookie)] = {'key': _digest(key), 'account': account,
                                               'created_at': datetime.now(timezone.utc).isoformat()}
            self._save()
            return cookie, key

    def valid(self, cookie, account):
        """Whether ``cookie`` is a session for the current ``account`` fingerprint."""
        with self._lock:
            session = self._sessions.get(_digest(cookie or ''))
            return session is not None and account is not None and session['account'] == account

    def key_matches(self, cookie, key):
        with self._lock:
            session = self._sessions.get(_digest(cookie or ''))
            return session is not None and hmac.compare_digest(_digest(key or ''), session['key'])

    def confirm(self, cookie, until):
        with self._lock:
            self._confirmed[_digest(cookie or '')] = until

    def take_confirmation(self, cookie, now):
        """Use up the session's password confirmation; False when there is none in time."""
        with self._lock:
            until = self._confirmed.pop(_digest(cookie or ''), 0)
            return until > now

    def remove(self, cookie):
        with self._lock:
            digest = _digest(cookie or '')
            self._confirmed.pop(digest, None)
            if self._sessions.pop(digest, None) is not None:
                self._save()

    def clear(self):
        with self._lock:
            self._sessions.clear()
            self._confirmed.clear()
            self._save()

    def __len__(self):
        with self._lock:
            return len(self._sessions)
