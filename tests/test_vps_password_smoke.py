import asyncio

import pytest
from aiohttp.test_utils import TestServer

from scripts.smoke_dashboard_login import check
from src.dashboard import admin
from src.dashboard.preferences import Preferences
from src.dashboard.server import create_app
from tests.dashboard_session import MemoryVault
from tests.test_dashboard import reader  # noqa: F401


@pytest.mark.asyncio
async def test_password_smoke_initial_setup_and_new_session(reader, tmp_path, monkeypatch):
    store = admin.AdminStore(MemoryVault())
    monkeypatch.setattr(admin, 'AdminStore', lambda: store)
    credentials = {'username': 'smoke-admin', 'password': 'disposable smoke password'}
    for initialize in (True, False):
        app = create_app(reader, store, preferences=Preferences(tmp_path / 'settings.json'),
                         control_url='http://127.0.0.1:1', interval=60)
        async with TestServer(app) as server:
            await asyncio.to_thread(check, credentials, initialize=initialize,
                                    base_url=str(server.make_url('')).rstrip('/'))
    with pytest.raises(RuntimeError, match='existing administrator'):
        check(credentials, initialize=True)
