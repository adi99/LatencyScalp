"""Container entry point for one-click hosted installs (Hostinger, Vultr).

python -m src.dashboard.hosted

1. Decide the dashboard's public hostname: ``PUBLIC_HOSTNAME`` when the owner
   set one (their own domain), otherwise ``<public-ip>.sslip.io``, a free name
   that resolves to the server's own IP so the proxy can get an HTTPS
   certificate without a domain.
2. Share it with the HTTPS proxy container through ``HOSTED_SHARED_DIR``.
3. While no admin account exists, make sure a one-time setup code exists and
   print the dashboard address and the code to the container log (the Vultr
   startup script also shows them on the server console).
4. Run the usual dashboard and supervisor (src.dashboard.container) in hosted
   mode. The trading engine is never started here; the owner starts it,
   paused, from the dashboard.
"""
import ipaddress
import os
import re
import sys
import urllib.request
from pathlib import Path

from .operations import ROOT

# Each answers with the caller's public IPv4 address as plain text.
IP_SERVICES = ('https://api.ipify.org', 'https://ipv4.icanhazip.com', 'https://checkip.amazonaws.com')
HOSTNAME = re.compile(r'(?=.{1,253}$)([a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}')


def detect_public_ip(fetch=None):
    """The server's public IPv4 address: PUBLIC_IP, else the first service that answers."""
    configured = os.getenv('PUBLIC_IP', '').strip()
    candidates = [configured] if configured else []
    if not candidates:
        def default_fetch(url):
            with urllib.request.urlopen(url, timeout=5) as response:
                return response.read(64).decode('ascii', 'replace')
        fetch = fetch or default_fetch
        for url in IP_SERVICES:
            try:
                candidates.append(fetch(url).strip())
                break
            except Exception:
                continue
    for value in candidates:
        try:
            address = ipaddress.IPv4Address(value)
        except ValueError:
            continue
        if address.is_global:
            return str(address)
    return None


def public_hostname(fetch=None):
    """The owner's PUBLIC_HOSTNAME, else <ip-with-dashes>.sslip.io; None when neither is known."""
    configured = os.getenv('PUBLIC_HOSTNAME', '').strip().lower().rstrip('.')
    if configured:
        if not HOSTNAME.fullmatch(configured):
            raise SystemExit(f'PUBLIC_HOSTNAME is not a valid hostname: {configured!r}')
        return configured
    address = detect_public_ip(fetch)
    return address.replace('.', '-') + '.sslip.io' if address else None


def main():
    from . import hosting
    from .admin import AdminStore
    from .credential_store import load_admin_tokens

    hostname = public_hostname()
    if hostname is None:
        print('Could not determine this server\'s public IP address. Set PUBLIC_HOSTNAME (your domain) '
              'or PUBLIC_IP and restart.', flush=True)
        raise SystemExit(1)
    shared = Path(os.getenv('HOSTED_SHARED_DIR', str(ROOT / 'hosted')))
    shared.mkdir(parents=True, exist_ok=True)
    (shared / 'hostname').write_text(hostname, encoding='utf-8')

    os.environ.update(DASHBOARD_HOSTED='1', DASHBOARD_ALLOWED_HOSTS=hostname,
                      DASHBOARD_HOST=os.getenv('DASHBOARD_HOST', '0.0.0.0'))
    load_admin_tokens(create=True)
    if AdminStore().load() is None:
        code = hosting.ensure_setup_code(ROOT)
        print('=' * 64, f'LatencyScalp dashboard: https://{hostname}',
              f'Setup code (create your admin login with it): {code}',
              'The code works once, until the admin account exists.', '=' * 64, sep='\n', flush=True)
    else:
        print(f'LatencyScalp dashboard: https://{hostname}', flush=True)

    from .container import main as run
    run()


if __name__ == '__main__':
    sys.exit(main())
