"""Launch local services without starting a trading engine."""
import os
import secrets
import subprocess
import sys
from dotenv import load_dotenv
from .operations import ROOT
from .preferences import Preferences
from .process import locked


def main():
    load_dotenv(ROOT / '.env')
    vault = None
    for name in ('CONTROL_PLANE_TOKEN', 'DASHBOARD_TOKEN'):
        if not os.getenv(name):
            vault = vault or Preferences().keyring()
            value = vault.get_password('latencyscalp-local-admin', name)
            if not value:
                value = secrets.token_urlsafe(32)
                vault.set_password('latencyscalp-local-admin', name, value)
            os.environ[name] = value
    if not locked(ROOT / 'data' / 'supervisor.lock'):
        kwargs = {'cwd': str(ROOT), 'env': dict(os.environ), 'stdin': subprocess.DEVNULL,
                  'stdout': subprocess.DEVNULL, 'stderr': subprocess.DEVNULL, 'close_fds': True}
        if os.name == 'nt':
            kwargs['creationflags'] = subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP
        else:
            kwargs['start_new_session'] = True
        subprocess.Popen([sys.executable, '-m', 'src.dashboard.supervisor'], **kwargs)
    print('Dashboard access token:', os.environ['DASHBOARD_TOKEN'])
    print('Open http://127.0.0.1:8080. The trading engine starts only from Operations.')
    from .server import main as dashboard
    dashboard()


if __name__ == '__main__':
    main()
