import importlib.machinery
import importlib.util
import sys
import types
import importlib
import pytest

if importlib.util.find_spec("dotenv") is None:
    dotenv_module = types.ModuleType("dotenv")
    dotenv_module.__spec__ = importlib.machinery.ModuleSpec("dotenv", None)
    dotenv_module.load_dotenv = lambda *args, **kwargs: None
    sys.modules["dotenv"] = dotenv_module

if importlib.util.find_spec("kalshi_python_async") is None:
    kalshi_sdk = types.ModuleType("kalshi_python_async")
    kalshi_sdk.__spec__ = importlib.machinery.ModuleSpec("kalshi_python_async", None)

    class _Configuration:
        pass

    class _KalshiClient:
        pass

    kalshi_sdk.Configuration = _Configuration
    kalshi_sdk.KalshiClient = _KalshiClient

    kalshi_models = types.ModuleType("kalshi_python_async.models")
    kalshi_models.__spec__ = importlib.machinery.ModuleSpec("kalshi_python_async.models", None)
    sys.modules["kalshi_python_async"] = kalshi_sdk
    sys.modules["kalshi_python_async.models"] = kalshi_models

import config as config_module
from src.kalshi.async_client import KalshiAsyncClient


@pytest.fixture(autouse=True)
def isolate_project_dotenv(monkeypatch):
    import dotenv

    monkeypatch.setattr(dotenv, "load_dotenv", lambda *args, **kwargs: None)
    monkeypatch.setattr('src.dashboard.preferences.load_startup_preferences', lambda: ('', {}))
    monkeypatch.setenv('SECRET_PROVIDER', 'environment')
    # config's import already loaded the local .env into os.environ; clear
    # everything these tests derive defaults from.
    for key in (
        "OPERATING_MODE",
        "DEPLOYMENT_STAGE",
        "KALSHI_BASE_URL",
        "KALSHI_WS_URL",
        "KALSHI_DEMO_PRIVATE_KEY",
        "KALSHI_DEMO_API_KEY_ID",
        "KALSHI_PROD_PRIVATE_KEY",
        "KALSHI_PROD_API_KEY_ID",
        "KALSHI_PROD_READ_ONLY_PRIVATE_KEY",
        "KALSHI_PROD_READ_ONLY_API_KEY_ID",
        "INSTANCE_ROLE",
        "KALSHI_KEY_ACCESS",
        "KALSHI_SUBACCOUNT",
        "KALSHI_ORDER_GROUP_ID",
        "PINNODDS_API_KEY",
        "PINNODDS_SSE_URL",
        "SPORTSMELD_API_KEY",
        "SPORTSMELD_BASE_URL",
    ):
        monkeypatch.delenv(key, raising=False)


@pytest.mark.parametrize('sub,group,expected', [
    ('', '', (0, None)), ('1', '', (0, None)),
    ('0', 'group-one', (0, None)), ('1', 'group-one', (1, 'group-one')),
])
def test_optional_account_pair_resolved_during_config_load(monkeypatch, sub, group, expected):
    monkeypatch.setenv('KALSHI_SUBACCOUNT', sub)
    monkeypatch.setenv('KALSHI_ORDER_GROUP_ID', group)
    module = importlib.reload(config_module)
    assert (module.Config.KALSHI_SUBACCOUNT, module.Config.KALSHI_ORDER_GROUP_ID) == expected


def test_kalshi_default_rest_host_uses_external_api_v2(monkeypatch):
    monkeypatch.delenv("KALSHI_BASE_URL", raising=False)
    module = importlib.reload(config_module)

    assert module.Config.KALSHI_BASE_URL == "https://external-api.kalshi.com/trade-api/v2"


def test_demo_rest_host_derives_demo_websocket_host():
    assert KalshiAsyncClient._derive_ws_url(
        "https://external-api.demo.kalshi.co/trade-api/v2"
    ) == "wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2"


def test_pinnodds_sse_url_defaults_when_unset(monkeypatch):
    monkeypatch.setenv("KALSHI_PROD_API_KEY_ID", "test-key")
    monkeypatch.setenv("KALSHI_PROD_PRIVATE_KEY", "tests/test_kalshi_urls.py")
    monkeypatch.setenv("PINNODDS_API_KEY", "test-pinnodds")
    monkeypatch.setenv("SPORTSMELD_API_KEY", "test-sportsmeld")
    monkeypatch.delenv("PINNODDS_SSE_URL", raising=False)

    module = importlib.reload(config_module)

    assert module.Config.PINNODDS_SSE_URL == "https://pinnodds.com/odds-drop"
    assert module.Config.validate() == []


def test_pinnodds_api_key_is_required(monkeypatch):
    monkeypatch.setenv("KALSHI_PROD_API_KEY_ID", "test-key")
    monkeypatch.setenv("KALSHI_PROD_PRIVATE_KEY", "tests/test_kalshi_urls.py")
    monkeypatch.delenv("PINNODDS_API_KEY", raising=False)

    module = importlib.reload(config_module)

    assert "PINNODDS_API_KEY is required" in module.Config.validate()


def test_sportsmeld_api_key_is_required(monkeypatch):
    monkeypatch.setenv("KALSHI_PROD_API_KEY_ID", "test-key")
    monkeypatch.setenv("KALSHI_PROD_PRIVATE_KEY", "tests/test_kalshi_urls.py")
    monkeypatch.setenv("PINNODDS_API_KEY", "test-pinnodds")
    monkeypatch.delenv("SPORTSMELD_API_KEY", raising=False)

    module = importlib.reload(config_module)

    assert "SPORTSMELD_API_KEY is required" in module.Config.validate()


def test_sportsmeld_defaults_match_the_entry_plan(monkeypatch):
    for name in (
        "SPORTSMELD_BASE_URL", "SPORTSMELD_REQUESTS_PER_SECOND",
        "SPORTSMELD_MAX_EVENTS_PER_SOURCE",
    ):
        monkeypatch.delenv(name, raising=False)

    module = importlib.reload(config_module)

    assert module.Config.SPORTSMELD_BASE_URL == "https://sportsmeld.arbitragex.pro"
    assert module.Config.SPORTSMELD_REQUESTS_PER_SECOND == 3
    assert module.Config.SPORTSMELD_MAX_EVENTS_PER_SOURCE == 50


def test_example_credentials_are_rejected_before_network_calls(monkeypatch):
    monkeypatch.setenv("KALSHI_PROD_API_KEY_ID", "your-key-id-here")
    monkeypatch.setenv("KALSHI_PROD_PRIVATE_KEY", "tests/test_kalshi_urls.py")
    monkeypatch.setenv("PINNODDS_API_KEY", "your-pinnodds-key-here")
    monkeypatch.setenv("SPORTSMELD_API_KEY", "your-sportsmeld-key-here")

    module = importlib.reload(config_module)
    errors = module.Config.validate()

    assert "KALSHI_API_KEY_ID still contains an example placeholder" in errors
    assert "PINNODDS_API_KEY still contains an example placeholder" in errors
    assert "SPORTSMELD_API_KEY still contains an example placeholder" in errors


def test_kalshi_private_key_path_is_project_root_relative(monkeypatch):
    monkeypatch.setenv("KALSHI_PROD_PRIVATE_KEY", "tests/test_kalshi_urls.py")

    module = importlib.reload(config_module)

    assert module.Config.KALSHI_PRIVATE_KEY_PATH == str(
        module.PROJECT_ROOT / "tests/test_kalshi_urls.py"
    )


def test_kalshi_private_key_path_rejects_directories(monkeypatch):
    monkeypatch.setenv("KALSHI_PROD_API_KEY_ID", "test-key")
    monkeypatch.setenv("PINNODDS_API_KEY", "test-pinnodds")
    monkeypatch.setenv("KALSHI_PROD_PRIVATE_KEY", "tests")

    module = importlib.reload(config_module)

    assert any(
        "private key reference must point to a file" in error
        for error in module.Config.validate()
    )


def test_standby_selects_read_only_production_credentials(monkeypatch):
    monkeypatch.setenv("INSTANCE_ROLE", "standby")
    monkeypatch.setenv("KALSHI_PROD_READ_ONLY_API_KEY_ID", "monitor-key")
    monkeypatch.setenv("KALSHI_PROD_READ_ONLY_PRIVATE_KEY", "tests/test_kalshi_urls.py")
    module = importlib.reload(config_module)
    assert module.Config.KALSHI_API_KEY_ID == "monitor-key"
    assert module.Config.KALSHI_KEY_ACCESS == "read_only"
