"""The dashboard reads whichever ledger the engine writes: shadow paper trading has its own."""
import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from src.dashboard.operations import Journal
from src.dashboard.preferences import Preferences
from src.dashboard.queries import ActiveLedgerReader, LedgerReader
from src.dashboard.server import create_app
from src.storage.ledger import TransactionalLedger
from tests.dashboard_session import login, admin_store


async def _ledger(path):
    ledger = TransactionalLedger(f"sqlite+aiosqlite:///{path.as_posix()}")
    await ledger.initialize()
    await ledger.close()
    return LedgerReader(path)


@pytest.mark.asyncio
async def test_the_reader_switches_between_live_and_shadow_ledgers(tmp_path):
    live, shadow = await _ledger(tmp_path / "live.db"), await _ledger(tmp_path / "shadow.db")
    reader = ActiveLedgerReader(live, shadow)
    assert reader.snapshot()["ledger"] == "live" and reader.path == live.path
    assert reader.select("shadow") == "shadow"
    assert reader.snapshot()["ledger"] == "shadow" and reader.path == shadow.path
    assert reader.page("orders")["total"] == 0
    assert reader.select("unknown") == "shadow"  # an unrecognised value changes nothing


def test_a_missing_shadow_ledger_is_unavailable_not_created(tmp_path):
    reader = ActiveLedgerReader(LedgerReader(tmp_path / "live.db"), LedgerReader(tmp_path / "missing.db"))
    reader.select("shadow")
    with pytest.raises(Exception):
        reader.snapshot()
    assert not (tmp_path / "missing.db").exists()


async def _server(handler_map):
    app = web.Application()
    for path, body in handler_map.items():
        async def handle(request, body=body):
            return web.json_response(body)
        app.router.add_get(path, handle)
    server = TestServer(app)
    await server.start_server()
    return server


@pytest.mark.asyncio
@pytest.mark.parametrize("engine,supervisor,expected", [
    ({"operating_mode": "shadow", "ledger": "shadow"}, None, "shadow"),
    ({"operating_mode": "shadow"}, None, "live"),               # an engine that reports no ledger writes the live one
    (None, {"process": {"mode": "shadow"}}, "shadow"),          # offline: the last supervised run decides
    (None, {"process": {"mode": "live"}}, "live"),
])
async def test_the_snapshot_follows_the_engines_ledger(tmp_path, engine, supervisor, expected):
    reader = ActiveLedgerReader(await _ledger(tmp_path / "live.db"), await _ledger(tmp_path / "shadow.db"))
    engine_server = await _server({"/status": engine}) if engine else None
    supervisor_server = await _server({"/status": supervisor}) if supervisor else None
    url = lambda server: str(server.make_url("")).rstrip("/") if server else "http://127.0.0.1:9"
    try:
        app = create_app(reader, admin_store("login"), journal=Journal(tmp_path / "operator.db"),
                         preferences=Preferences(tmp_path / "settings.json"), control_token="token",
                         control_url=url(engine_server), supervisor_url=url(supervisor_server))
        async with TestClient(TestServer(app)) as client:
            await login(client, "login")
            snapshot = await (await client.get("/api/snapshot")).json()
            assert snapshot["ledger"] == expected and reader.active == expected
    finally:
        for server in (engine_server, supervisor_server):
            if server:
                await server.close()
