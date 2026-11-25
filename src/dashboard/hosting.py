"""Hosted mode: the dashboard behind an HTTPS proxy on a public server.

Locally the dashboard only answers on 127.0.0.1 and the admin account is
created at the terminal. On a hosted server (the one-click Hostinger and Vultr
installs) there is no terminal session, so:

- the proxy's public hostname is accepted (``DASHBOARD_ALLOWED_HOSTS``), and the
  scheme the browser used comes from the proxy's ``X-Forwarded-Proto``;
- the first admin account is created in the browser, but only with a one-time
  setup code that the server's owner can see (container logs, or the server
  console's sign-in banner) and someone who merely finds the URL cannot.

Hosted mode is on only when ``DASHBOARD_HOSTED`` is set, which only the hosted
compose file does; local installs keep the terminal-only account setup.
"""
import hmac
import os
import re
import secrets
from pathlib import Path

CODE_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'  # no 0/O, 1/I
CODE_GROUPS, CODE_GROUP_LENGTH = 4, 4  # 16 characters, about 80 bits


def hosted() -> bool:
    return os.getenv('DASHBOARD_HOSTED', '').strip().lower() in ('1', 'true', 'yes')


def allowed_hosts() -> set:
    """Public hostnames the dashboard answers to, besides localhost."""
    raw = os.getenv('DASHBOARD_ALLOWED_HOSTS', '') if hosted() else ''
    return {h.strip().lower() for h in raw.split(',') if h.strip()}


def host_allowed(host: str) -> bool:
    name = (host or '').rsplit(':', 1)[0].lower() if not (host or '').startswith('[') else host.lower()
    return name in ('localhost', '127.0.0.1') or name in allowed_hosts()


def public_scheme(request) -> str:
    """The scheme the browser used: the proxy's forwarded one in hosted mode."""
    if hosted():
        forwarded = request.headers.get('X-Forwarded-Proto', '').split(',')[0].strip().lower()
        if forwarded in ('http', 'https'):
            return forwarded
    return request.scheme


def _normalize(code) -> str:
    return re.sub(r'[\s-]', '', str(code or '')).upper()


def new_setup_code() -> str:
    raw = ''.join(secrets.choice(CODE_ALPHABET) for _ in range(CODE_GROUPS * CODE_GROUP_LENGTH))
    return '-'.join(raw[i:i + CODE_GROUP_LENGTH] for i in range(0, len(raw), CODE_GROUP_LENGTH))


def setup_code_path(root) -> Path:
    return Path(root) / 'data' / 'setup-code.txt'


def setup_code(root):
    """The current one-time setup code: DASHBOARD_SETUP_CODE, else the saved one; None when there is none."""
    supplied = os.getenv('DASHBOARD_SETUP_CODE', '').strip()
    if supplied:
        return supplied
    path = setup_code_path(root)
    try:
        return path.read_text(encoding='utf-8').strip() or None
    except OSError:
        return None


def ensure_setup_code(root) -> str:
    """The setup code, created and saved privately on first use."""
    current = setup_code(root)
    if current:
        return current
    code = new_setup_code()
    path = setup_code_path(root)
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, 'w', encoding='utf-8') as handle:
        handle.write(code)
    return code


def setup_code_matches(root, supplied) -> bool:
    expected = setup_code(root)
    if not expected or len(_normalize(expected)) < 12:
        return False
    return hmac.compare_digest(_normalize(supplied).encode(), _normalize(expected).encode())


def clear_setup_code(root) -> None:
    """Forget the saved code once the admin account exists; it cannot be used again."""
    setup_code_path(root).unlink(missing_ok=True)
