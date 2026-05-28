import importlib.machinery
import importlib.util
import sys
import types
import importlib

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


def test_kalshi_default_rest_host_uses_external_api_v2(monkeypatch):
    monkeypatch.delenv("KALSHI_BASE_URL", raising=False)
    module = importlib.reload(config_module)

    assert module.Config.KALSHI_BASE_URL == "https://external-api.kalshi.com/trade-api/v2"


def test_demo_rest_host_derives_demo_websocket_host():
    assert KalshiAsyncClient._derive_ws_url(
        "https://external-api.demo.kalshi.co/trade-api/v2"
    ) == "wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2"
