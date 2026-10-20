"""The dashboard's single admin account.

Only a scrypt hash of the password is kept, in the same credential store as
the other administrative secrets (the OS keychain, or private files on a VPS).
The account is created and reset from a terminal on the machine, never from
the browser, so whoever opens the page first cannot claim it.

    python -m src.dashboard.admin setup    create the account (first run)
    python -m src.dashboard.admin reset    replace a forgotten password
    python -m src.dashboard.admin status   show whether an account exists
"""
import base64
from dataclasses import dataclass
import getpass
import hashlib
import hmac
import json
import os
import re
import secrets
import sys
import time
from typing import Optional

SERVICE = 'latencyscalp-local-admin'
ENTRY = 'DASHBOARD_ADMIN'
MIN_PASSWORD_LENGTH = 12
MAX_PASSWORD_LENGTH = 256
USERNAME = re.compile(r'[A-Za-z0-9._@-]{1,64}')
# About 32 MiB and tens of milliseconds per check: cheap for one login, costly
# for anyone trying passwords against a copied hash.
SCRYPT_N, SCRYPT_R, SCRYPT_P = 2 ** 15, 8, 1
SCRYPT_MAXMEM = 64 * 1024 * 1024


def _scrypt(password, salt, n, r, p):
    return hashlib.scrypt(password.encode(), salt=salt, n=n, r=r, p=p, maxmem=SCRYPT_MAXMEM, dklen=32)


@dataclass(frozen=True)
class Account:
    username: str
    salt: bytes
    digest: bytes
    n: int = SCRYPT_N
    r: int = SCRYPT_R
    p: int = SCRYPT_P
    changed_at: float = 0.0

    def verify(self, username, password):
        """Constant-time check of both fields; the hash is computed even for a wrong username."""
        if not isinstance(username, str) or not isinstance(password, str) or len(password) > MAX_PASSWORD_LENGTH:
            return False
        digest = _scrypt(password, self.salt, self.n, self.r, self.p)
        same_user = hmac.compare_digest(username.encode(), self.username.encode())
        return hmac.compare_digest(digest, self.digest) and same_user

    @classmethod
    def create(cls, username, password, *, clock=time.time):
        """Hash a password without the strength rules; see create_account."""
        salt = secrets.token_bytes(16)
        return cls(username, salt, _scrypt(password, salt, SCRYPT_N, SCRYPT_R, SCRYPT_P), changed_at=clock())

    @property
    def fingerprint(self):
        """Changes with every new password, so sessions from the old one end."""
        return hashlib.sha256(self.salt + self.digest).hexdigest()[:32]

    def to_json(self):
        return json.dumps({'username': self.username, 'salt': base64.b64encode(self.salt).decode(),
                           'hash': base64.b64encode(self.digest).decode(), 'n': self.n, 'r': self.r,
                           'p': self.p, 'changed_at': self.changed_at}, sort_keys=True)

    @classmethod
    def from_json(cls, text):
        data = json.loads(text)
        if not isinstance(data, dict) or not USERNAME.fullmatch(str(data.get('username', ''))):
            raise ValueError('Stored admin account is invalid')
        account = cls(data['username'], base64.b64decode(data['salt'], validate=True),
                      base64.b64decode(data['hash'], validate=True), int(data['n']), int(data['r']),
                      int(data['p']), float(data.get('changed_at', 0)))
        if len(account.salt) < 16 or len(account.digest) != 32 or account.n < 2 ** 14 or account.r < 8 or account.p < 1:
            raise ValueError('Stored admin account is invalid')
        return account


def username_problem(username):
    if not USERNAME.fullmatch(username or ''):
        return 'Username must be 1-64 letters, digits or . _ @ -'
    return None


def password_problem(username, password):
    """Why a new password is not acceptable, or None."""
    if len(password) < MIN_PASSWORD_LENGTH:
        return f'Password must be at least {MIN_PASSWORD_LENGTH} characters'
    if len(password) > MAX_PASSWORD_LENGTH:
        return f'Password must be at most {MAX_PASSWORD_LENGTH} characters'
    if password.lower() == (username or '').lower() or len(set(password)) < 5:
        return 'Password is too easy to guess'
    return None


def create_account(username, password, *, clock=time.time):
    problem = username_problem(username) or password_problem(username, password)
    if problem:
        raise ValueError(problem)
    return Account.create(username, password, clock=clock)


def _vault(vault):
    if vault is not None:
        return vault
    from .preferences import Preferences
    return Preferences().keyring()


def load_account(vault=None) -> Optional[Account]:
    text = _vault(vault).get_password(SERVICE, ENTRY)
    return Account.from_json(text) if text else None


def save_account(account, vault=None):
    _vault(vault).set_password(SERVICE, ENTRY, account.to_json())


class AdminStore:
    """Where the dashboard reads and replaces the admin account."""

    def __init__(self, vault=None):
        self.vault = vault

    def load(self):
        return load_account(self.vault)

    def save(self, account):
        save_account(account, self.vault)


def prompt_account(username=None, *, read=getpass.getpass, ask=input, out=print):
    """Ask for a username and a password typed twice; nothing is echoed."""
    while True:
        name = username or ask('Admin username: ').strip()
        problem = username_problem(name)
        if problem:
            out(problem)
            username = None
            continue
        username = name  # Asked once; a rejected password asks only for the password
        password = read('New password: ')
        problem = password_problem(name, password)
        if problem:
            out(problem)
            continue
        if read('Repeat password: ') != password:
            out('Passwords do not match')
            continue
        return create_account(name, password)


def ensure_account(*, interactive=None, vault=None, out=print):
    """Return the admin account, creating it at the terminal on first run."""
    account = load_account(vault)
    if account is not None:
        return account
    interactive = sys.stdin.isatty() if interactive is None else interactive
    if not interactive:
        raise SystemExit('No dashboard admin account. Run: python -m src.dashboard.admin setup')
    out('Create the dashboard admin account. Only this account can sign in.')
    account = prompt_account(out=out)
    save_account(account, vault)
    out(f'Admin account "{account.username}" created.')
    return account


def main(argv=None, *, vault=None, read=getpass.getpass, ask=input, out=print):
    from dotenv import load_dotenv
    from .operations import ROOT
    load_dotenv(ROOT / '.env')
    args = list(sys.argv[1:] if argv is None else argv)
    action = args[0] if args else ''
    current = load_account(vault)
    if action == 'status':
        out(f'Admin account: {current.username}' if current else 'No admin account')
        return 0
    if action == 'setup':
        if current is not None:
            out(f'Admin account "{current.username}" already exists; use reset to replace its password')
            return 1
        account = prompt_account(ask=ask, read=read, out=out)
    elif action == 'reset':
        # Anyone at this terminal can already read the credential store, so
        # local access is the recovery path; the old password is not needed.
        keep = current.username if current else None
        if keep:
            out(f'Resetting the password for "{keep}". Every dashboard session will be signed out.')
        account = prompt_account(keep, ask=ask, read=read, out=out)
    else:
        out(__doc__.strip())
        return 2
    save_account(account, vault)
    out(f'Admin account "{account.username}" saved.')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
