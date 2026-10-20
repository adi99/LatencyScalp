"""Credential backends for desktop and headless installations."""
import hashlib
import os
from pathlib import Path
import stat
import uuid


class FileCredentialStore:
    """Keyring-compatible private files. Filesystem permissions are not encryption."""

    def __init__(self, directory):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        if self.directory.is_symlink():
            raise RuntimeError('Credential directory cannot be a symlink')
        if os.name != 'nt' and stat.S_IMODE(self.directory.stat().st_mode) & 0o077:
            raise RuntimeError('Credential directory must have mode 0700')

    def path(self, service, username):
        digest = hashlib.sha256((service + '\0' + username).encode()).hexdigest()
        return self.directory / (digest + '.secret')

    def get_password(self, service, username):
        path = self.path(service, username)
        try:
            fd = os.open(path, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0))
        except FileNotFoundError:
            return None
        with os.fdopen(fd, 'r', encoding='utf-8') as handle:
            info = os.fstat(handle.fileno())
            if not stat.S_ISREG(info.st_mode) or (os.name != 'nt' and stat.S_IMODE(info.st_mode) & 0o077):
                raise RuntimeError('Credential file must be a regular file with mode 0600')
            return handle.read()

    def set_password(self, service, username, password):
        path = self.path(service, username)
        temporary = self.directory / (uuid.uuid4().hex + '.tmp')
        try:
            fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, 'w', encoding='utf-8') as handle:
                handle.write(password)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)

    def delete_password(self, service, username):
        self.path(service, username).unlink(missing_ok=True)


def load_admin_tokens(*, create=False, names=('CONTROL_PLANE_TOKEN',)):
    """Load the internal control-plane token without printing it.

    Browser sign-in uses the admin account (admin.py), never a token.
    """
    import secrets
    from .preferences import Preferences
    from src.utils.secrets import SecretResolver
    vault = None
    for name in names:
        if os.getenv(name):
            continue
        if os.getenv(name + '_FILE'):
            value = SecretResolver('file').value(name)
        else:
            vault = vault or Preferences().keyring()
            value = vault.get_password('latencyscalp-local-admin', name)
            if not value and create:
                value = secrets.token_urlsafe(32)
                vault.set_password('latencyscalp-local-admin', name, value)
        if not value:
            raise RuntimeError('Missing administrative credential: ' + name)
        os.environ[name] = value
