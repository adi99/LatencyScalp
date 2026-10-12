"""Dashboard login: no lockout by flooding, slow wrong-token answers, token strength,
security headers on errors, and audited client errors."""

import time
import pytest
from aiohttp.test_utils import TestClient, TestServer
import src.dashboard.server as server
from src.dashboard.operations import Journal
from src.dashboard.server import create_app
from tests.test_dashboard import reader
from tests.dashboard_session import login


TOKEN = "correct-dashboard-token"


def _app(reader, **kwargs):
    return create_app(reader, TOKEN, control_url="http://127.0.0.1:1", interval=60, **kwargs)


def _assert_security_headers(response):
    assert response.headers["Cache-Control"] == "no-store"
    assert response.headers["X-Content-Type-Options"] == "nosniff"
    assert "frame-ancestors 'none'" in response.headers["Content-Security-Policy"]


@pytest.mark.asyncio
async def test_failed_login_flood_cannot_lock_out_the_correct_token(reader, monkeypatch):
    monkeypatch.setattr(server, "FAILED_LOGIN_DELAY_SECONDS", 0)
    async with TestClient(TestServer(_app(reader))) as client:
        statuses = [
            (await client.post("/api/session", json={"token": f"guess-{i}"})).status
            for i in range(server.FAILED_LOGIN_LIMIT + 5)
        ]
        assert statuses[:server.FAILED_LOGIN_LIMIT] == [401] * server.FAILED_LOGIN_LIMIT
        assert set(statuses[server.FAILED_LOGIN_LIMIT:]) == {429}

        response = await login(client, TOKEN)
        assert response.status == 200
        assert (await client.get("/api/snapshot")).status == 200


@pytest.mark.asyncio
async def test_wrong_token_is_answered_slowly_and_right_one_is_not(reader, monkeypatch):
    monkeypatch.setattr(server, "FAILED_LOGIN_DELAY_SECONDS", 0.2)
    async with TestClient(TestServer(_app(reader))) as client:
        started = time.monotonic()
        assert (await login(client, "wrong")).status == 401
        assert time.monotonic() - started >= 0.2
        started = time.monotonic()
        assert (await login(client, TOKEN)).status == 200
        assert time.monotonic() - started < 0.2


def test_short_configured_dashboard_token_is_refused(monkeypatch):
    monkeypatch.setenv("DASHBOARD_TOKEN", "short")
    monkeypatch.setattr("sys.argv", ["dashboard"])

    def started(*args, **kwargs):  # Fail rather than serve forever on regression
        raise AssertionError("dashboard started with a short token")

    monkeypatch.setattr(server.web, "run_app", started)
    with pytest.raises(SystemExit, match="at least 16 characters"):
        server.main()


@pytest.mark.asyncio
async def test_error_responses_have_security_headers(reader):
    app = _app(reader)

    async def boom(request):
        raise RuntimeError("unexpected")

    app.router.add_get("/boom", boom)
    async with TestClient(TestServer(app)) as client:
        unauthorized = await client.get("/api/snapshot")
        assert unauthorized.status == 401
        _assert_security_headers(unauthorized)

        forbidden = await client.post("/api/session", json={"token": TOKEN},
                                      headers={"Origin": "https://evil.example"})
        assert forbidden.status == 403
        _assert_security_headers(forbidden)

        missing = await client.get("/no-such-page")
        assert missing.status == 404
        _assert_security_headers(missing)

        crashed = await client.get("/boom")
        assert crashed.status == 500
        _assert_security_headers(crashed)
        assert "unexpected" not in await crashed.text()

        ok = await login(client, TOKEN)
        assert ok.status == 200
        _assert_security_headers(ok)


@pytest.mark.asyncio
async def test_raised_client_error_is_audited_as_rejected(reader, tmp_path):
    journal = Journal(tmp_path / "operator.db")
    async with TestClient(TestServer(_app(reader, journal=journal))) as client:
        response = await client.post("/api/session", data="not json",
                                     headers={"Content-Type": "application/json"})
        assert response.status == 400
    outcomes = [row["outcome"] for row in journal.activity()["items"]
                if row["action"] == "session.login"]
    assert outcomes == ["rejected", "requested"]  # Newest first
