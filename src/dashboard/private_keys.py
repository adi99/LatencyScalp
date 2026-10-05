"""Managed private-key files. Never use browser-supplied filenames or paths."""
import os
from pathlib import Path
import re
import subprocess
import uuid

MAX_PEM_BYTES = 16384


def validate_pem(value):
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.rsa import RSAPrivateKey
    try:
        if not isinstance(value, str) or len(value.encode('utf-8')) > MAX_PEM_BYTES:
            raise ValueError()
        key = serialization.load_pem_private_key(value.strip().encode('utf-8'), password=None)
        if not isinstance(key, RSAPrivateKey) or key.key_size < 2048:
            raise ValueError()
        return key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                 serialization.NoEncryption())
    except Exception:
        raise ValueError('Supply an unencrypted RSA private key in PEM format (2048 bits or larger)') from None


def protect_directory(directory):
    if os.name != 'nt':
        directory.chmod(0o700)
        return
    options = dict(capture_output=True, text=True, timeout=10, creationflags=subprocess.CREATE_NO_WINDOW)
    identity = subprocess.run(['whoami', '/user', '/fo', 'csv', '/nh'], **options)
    match = re.search(r'S-1-5-\d+(?:-\d+)+', identity.stdout)
    if identity.returncode or not match:
        raise RuntimeError('Cannot identify the local account for private-key permissions')
    result = subprocess.run(['icacls', str(directory), '/inheritance:r', '/grant:r',
                             f'*{match.group(0)}:(OI)(CI)F', '*S-1-5-18:(OI)(CI)F'], **options)
    if result.returncode:
        raise RuntimeError('Cannot restrict private-key directory permissions')


def write_private_key(settings_path, connection, pem_bytes):
    directory = Path(settings_path).parent / 'private-keys'
    if directory.is_symlink() or (directory.exists() and directory.resolve() != directory.absolute()):
        raise RuntimeError('Private-key directory must be a local directory without links')
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    # Restrict the parent before creating or writing any private-key bytes.
    protect_directory(directory)
    path = directory / f'{connection}-{uuid.uuid4().hex}.pem'
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, 'wb') as handle:
            handle.write(pem_bytes)
            handle.flush()
            os.fsync(handle.fileno())
        return path.resolve()
    except Exception:
        path.unlink(missing_ok=True)
        raise
