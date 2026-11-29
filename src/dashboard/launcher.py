"""Launch local services without starting a trading engine."""
from contextlib import suppress
import os
import subprocess
import sys
import threading
import time
import urllib.request
import webbrowser
from dotenv import load_dotenv
from .operations import ROOT
from .process import locked

DASHBOARD_URL = 'http://127.0.0.1:8080/'
# How long to wait for the dashboard to answer before giving up on opening the browser.
OPEN_BROWSER_WAIT_SECONDS = 60


def dashboard_answers(url=DASHBOARD_URL):
    """Whether the dashboard serves its page yet."""
    try:
        with urllib.request.urlopen(url, timeout=2) as response:
            # Read the whole page: closing with unread data resets the connection, which
            # Windows asyncio reports as a ConnectionResetError traceback.
            response.read()
            return response.status == 200
    except (OSError, ValueError):
        return False


def open_when_ready(url=DASHBOARD_URL, *, ready=dashboard_answers, open_page=webbrowser.open,
                    sleep=time.sleep, clock=time.monotonic, wait=OPEN_BROWSER_WAIT_SECONDS):
    """Open the sign-in page in the default browser once the dashboard answers.

    Returns whether it was opened. A dashboard that never comes up (port in use,
    startup error) opens nothing; the terminal shows why.
    """
    deadline = clock() + wait
    while clock() < deadline:
        if ready(url):
            with suppress(Exception):  # No browser (a server or SSH session) is not an error.
                return bool(open_page(url))
            return False
        sleep(0.5)
    return False


def browser_wanted():
    """Open the browser unless DASHBOARD_OPEN_BROWSER is set to false, 0 or no."""
    return os.getenv('DASHBOARD_OPEN_BROWSER', 'true').strip().lower() not in ('false', '0', 'no', 'off')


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
    if browser_wanted():
        # The dashboard runs in this thread; the browser opens once it answers.
        threading.Thread(target=open_when_ready, name='open-dashboard', daemon=True).start()
    from .server import main as dashboard
    dashboard()


if __name__ == '__main__':
    main()
