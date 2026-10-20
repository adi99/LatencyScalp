"""VPS service lifecycle. Services start automatically; trading never does."""
import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.request
import uuid

from .credential_store import load_admin_tokens
from .operations import ROOT


def request(path, data=None):
    req = urllib.request.Request('http://127.0.0.1:9091' + path,
        data=json.dumps(data).encode() if data is not None else None,
        headers={'Authorization': 'Bearer ' + os.environ['CONTROL_PLANE_TOKEN'],
                 'Content-Type': 'application/json'})
    with urllib.request.urlopen(req, timeout=5) as response:
        return json.load(response)


def health():
    load_admin_tokens()
    request('/status')
    with urllib.request.urlopen('http://127.0.0.1:8080/', timeout=5) as response:
        if response.status != 200:
            raise RuntimeError('Dashboard is unavailable')


def drain():
    """Do not stop the supervisor while its independent engine resolves exposure."""
    try:
        status = request('/status')
    except Exception:
        from .process import locked
        with socket.socket() as sock:
            sock.settimeout(1)
            if not locked(ROOT / 'data' / 'engine.lock') and sock.connect_ex(('127.0.0.1', 9090)) != 0:
                return
        raise
    if status['engine_online']:
        request('/commands', {'id': str(uuid.uuid4()), 'action': 'shutdown',
            'mode': status['mode'], 'revision': status.get('revision') or ''})
    while True:
        status = request('/status')
        if not status['engine_online'] and not status['process']['lock_held'] and not status['control_port_occupied']:
            return
        time.sleep(2)


def main():
    load_admin_tokens(create=True)
    from .preferences import Preferences
    store = Preferences()
    if not store.path.exists():
        store.save({'SECRET_PROVIDER': 'file'}, store.revision())
    stopping = False
    def stop(signum, frame):
        nonlocal stopping
        stopping = True
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    children = [subprocess.Popen([sys.executable, '-m', 'src.dashboard.supervisor'], cwd=ROOT),
                subprocess.Popen([sys.executable, '-c', 'from src.dashboard.server import main; main()'], cwd=ROOT)]
    failed = False
    while not stopping:
        if any(child.poll() is not None for child in children):
            failed = True
            break
        time.sleep(1)
    # Failed control plane: keep the container and engine alive for inspection;
    # never turn a dashboard failure into an unconfirmed engine termination.
    while True:
        try:
            drain()
            break
        except Exception:
            print('Services need attention: cannot confirm engine shutdown; keeping processes alive.', flush=True)
            time.sleep(5)
    for child in children:
        if child.poll() is None:
            child.terminate()
    for child in children:
        child.wait()
    raise SystemExit(1 if failed else 0)


if __name__ == '__main__':
    if '--health' in sys.argv:
        health()
    else:
        main()
