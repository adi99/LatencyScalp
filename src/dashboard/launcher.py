"""Launch local services without starting a trading engine."""
from contextlib import suppress
import os
import subprocess
import sys
from dotenv import load_dotenv
from .operations import ROOT
from .process import locked


def main():
    load_dotenv(ROOT / '.env')
    from .admin import ensure_account
    from .credential_store import load_admin_tokens
    load_admin_tokens(create=True)
    # First run asks for the admin username and password here, at this
    # computer's terminal; later runs just sign in at the page.
    account = ensure_account()
    if not locked(ROOT / 'data' / 'supervisor.lock'):
        # Keep the supervisor's output so a crash can be diagnosed; the previous
        # run's log is kept alongside.
        log = ROOT / 'data' / 'supervisor.log'
        log.parent.mkdir(parents=True, exist_ok=True)
        with suppress(OSError):
            os.replace(log, log.with_suffix('.previous.log'))
        output = log.open('wb')
        kwargs = {'cwd': str(ROOT), 'env': dict(os.environ), 'stdin': subprocess.DEVNULL,
                  'stdout': output, 'stderr': subprocess.STDOUT, 'close_fds': True}
        if os.name == 'nt':
            kwargs['creationflags'] = subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP
        else:
            kwargs['start_new_session'] = True
        try:
            subprocess.Popen([sys.executable, '-m', 'src.dashboard.supervisor'], **kwargs)
        finally:
            output.close()  # The child holds its own handle.
    print(f'Open http://127.0.0.1:8080 and sign in as "{account.username}".')
    print('Forgot the password? Run: python -m src.dashboard.admin reset')
    print('The trading engine starts only from Home in the dashboard.')
    from .server import main as dashboard
    dashboard()


if __name__ == '__main__':
    main()
