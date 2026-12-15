import importlib.machinery
import importlib.util
import os
import sys
import tempfile
import types

# Tests never call the Kalshi SDK. When it is not installed, a minimal stand-in
# lets src.kalshi import; it must be in place before any test module imports src.
if importlib.util.find_spec("kalshi_python_async") is None:
    _sdk = types.ModuleType("kalshi_python_async")
    _sdk.__spec__ = importlib.machinery.ModuleSpec("kalshi_python_async", None)
    _sdk.Configuration = type("Configuration", (), {})
    _sdk.KalshiClient = type("KalshiClient", (), {})
    _models = types.ModuleType("kalshi_python_async.models")
    _models.__spec__ = importlib.machinery.ModuleSpec("kalshi_python_async.models", None)

    class _CreateOrderRequest:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

        def to_dict(self):
            return self.kwargs

    _models.CreateOrderRequest = _CreateOrderRequest
    _models.CreateOrderV2Request = _CreateOrderRequest
    sys.modules["kalshi_python_async"] = _sdk
    sys.modules["kalshi_python_async.models"] = _models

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
os.environ.setdefault("BETFAIR_ODDS_PLAN_DETECTION", "false")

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


def _config_settings(cls):
    return {name: value for name, value in vars(cls).items() if name.isupper()}


@pytest.fixture(autouse=True)
def _isolate_environment_and_config():
    """Each test starts from the same environment variables and Config settings.

    Applying dashboard settings and loading admin credentials write into
    os.environ, and many tests set Config attributes directly. Without this,
    whatever one test leaves behind changes the next test's results, so the
    suite would pass or fail depending on the order tests run in.
    """
    import config as config_module

    environment = dict(os.environ)
    config_class = config_module.Config
    settings = _config_settings(config_class)
    yield
    for name in set(os.environ) - set(environment):
        del os.environ[name]
    for name, value in environment.items():
        if os.environ.get(name) != value:
            os.environ[name] = value
    config_module.Config = config_class
    for name in set(_config_settings(config_class)) - set(settings):
        delattr(config_class, name)
    for name, value in settings.items():
        if vars(config_class).get(name, _MISSING) is not value:
            setattr(config_class, name, value)


_MISSING = object()


@pytest.fixture(autouse=True)
def _isolate_registered_secrets():
    """Secrets one test registers for log redaction must not redact another test's logs.

    The registry is process-wide; a test that registers a short value such as
    "key" would otherwise rewrite "api_key=" in every later test's log lines.
    """
    from src.utils import logger

    with logger._secret_lock:
        saved = set(logger._SECRET_VALUES)
    yield
    with logger._secret_lock:
        logger._SECRET_VALUES.clear()
        logger._SECRET_VALUES.update(saved)


@pytest.fixture(autouse=True)
def _no_entry_cooldown(monkeypatch):
    """Most tests buy the same test market several times in a row; the
    one-entry-per-game cooldown is tested in tests/strategy/test_entry_cooldown.py."""
    from src.strategy.executor import TradeExecutor
    monkeypatch.setattr(TradeExecutor, "ENTRY_COOLDOWN_SECONDS", 0)


@pytest.fixture(autouse=True)
def _outside_kalshi_weekly_maintenance(monkeypatch):
    """The engine's kill-switch state reads the wall clock for Kalshi's
    Thursday-morning maintenance; tests must not depend on when they run.
    The window itself is tested in tests/test_kill_switch.py."""
    import main
    monkeypatch.setattr(main, "in_kalshi_weekly_maintenance", lambda now=None: False)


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


import functools  # noqa: E402
import inspect  # noqa: E402

import pytest_asyncio  # noqa: E402


@pytest_asyncio.fixture
async def _close_test_ledgers(monkeypatch):
    """Dispose every ledger engine an async test created and left open.

    Helpers build in-memory ledgers that tests rarely close. Their aiosqlite
    worker threads then outlived the test's event loop and raised "Event loop
    is closed" during garbage collection, attributed to an unrelated test.
    """
    from src.storage.ledger import TransactionalLedger

    created = []
    original = TransactionalLedger.__init__

    @functools.wraps(original)
    def tracking(self, *args, **kwargs):
        original(self, *args, **kwargs)
        created.append(self)

    monkeypatch.setattr(TransactionalLedger, "__init__", tracking)
    yield
    for ledger in created:
        try:
            await ledger.close()  # disposing an already closed engine is a no-op
        except Exception:
            pass


def pytest_collection_modifyitems(items):
    for item in items:
        if inspect.iscoroutinefunction(getattr(item, "function", None)):
            item.fixturenames.append("_close_test_ledgers")
