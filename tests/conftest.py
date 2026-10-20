import os
import tempfile

# main.py attaches a file handler to Config.LOG_FILE when it is imported. Point
# it at a throwaway directory before any test imports config or main, so test
# runs never write into the bot's real log. load_dotenv does not override
# variables that are already set, so this wins over LOG_FILE in .env.
os.environ["LOG_FILE"] = os.path.join(tempfile.mkdtemp(prefix="latencyscalp-test-logs-"), "bot.log")

# Tests must see the code defaults, not a developer's local .env (credentials,
# betfair-odds enforce mode, risk limits). config.py imports load_dotenv by
# name, so patching it here, before any test imports config, keeps the project
# .env out of every test run. CI has no .env, so this matches CI behavior.
import dotenv  # noqa: E402

# Constructing the bot reads the Pinnodds plan over the network; tests opt in.
os.environ.setdefault("PINNODDS_PLAN_DETECTION", "false")

dotenv.load_dotenv = lambda *args, **kwargs: False

# Settings saved from the dashboard (data/dashboard-settings.json) are applied
# when config is imported, and code that builds Preferences() without a path
# reads and writes that file. Point the default at a throwaway file so saved
# settings (e.g. Trading venues) cannot change test results or be overwritten.
from pathlib import Path  # noqa: E402

import src.dashboard.preferences as _preferences  # noqa: E402

_preferences.PATH = Path(tempfile.mkdtemp(prefix="latencyscalp-test-settings-")) / "dashboard-settings.json"
_preferences.Preferences.__init__.__defaults__ = (_preferences.PATH,)


import pytest  # noqa: E402


@pytest.fixture(autouse=True)
def _drain_diagnostic_logging():
    """Write each test's queued log lines before pytest closes its output capture.

    Diagnostics are written by a background thread. A line still being written
    when the next test's capture starts split multi-byte characters such as the
    fee calculator's "×", and pytest then failed that test and the following
    ones with UnicodeDecodeError.
    """
    yield
    from src.utils.logger import drain_logging
    drain_logging(timeout=2.0)
