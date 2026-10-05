"""Regressions for dashboard login lockout, security headers on error
responses, and the power devig solver."""

import time

import pytest
from aiohttp.test_utils import TestClient, TestServer

import src.dashboard.server as server
from src.dashboard.operations import Journal
from src.dashboard.server import create_app
from src.utils.vig_removal import VigRemover
from tests.test_dashboard import reader  # noqa: F401  (fixture)


TOKEN = "correct-dashboard-token"


def _app(reader, **kwargs):
    return create_app(reader, TOKEN, control_url="http://127.0.0.1:1", interval=60, **kwargs)


def _assert_security_headers(response):
    assert response.headers["Cache-Control"] == "no-store"
    assert response.headers["X-Content-Type-Options"] == "nosniff"
    assert "frame-ancestors 'none'" in response.headers["Content-Security-Policy"]


# --- Login: bad guesses cannot lock the operator out -------------------------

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

        response = await client.post("/api/session", json={"token": TOKEN})
        assert response.status == 200
        assert (await client.get("/api/snapshot")).status == 200


@pytest.mark.asyncio
async def test_wrong_token_is_answered_slowly_and_right_one_is_not(reader, monkeypatch):
    monkeypatch.setattr(server, "FAILED_LOGIN_DELAY_SECONDS", 0.2)
    async with TestClient(TestServer(_app(reader))) as client:
        started = time.monotonic()
        assert (await client.post("/api/session", json={"token": "wrong"})).status == 401
        assert time.monotonic() - started >= 0.2
        started = time.monotonic()
        assert (await client.post("/api/session", json={"token": TOKEN})).status == 200
        assert time.monotonic() - started < 0.2


def test_short_configured_dashboard_token_is_refused(monkeypatch):
    monkeypatch.setenv("DASHBOARD_TOKEN", "short")
    monkeypatch.setattr("sys.argv", ["dashboard"])

    def started(*args, **kwargs):  # Fail rather than serve forever on regression
        raise AssertionError("dashboard started with a short token")

    monkeypatch.setattr(server.web, "run_app", started)
    with pytest.raises(SystemExit, match="at least 16 characters"):
        server.main()


# --- Error responses carry the same security headers ------------------------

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

        ok = await client.post("/api/session", json={"token": TOKEN})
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


# --- Power devig solves sum(p ** k) == 1 exactly -----------------------------

BOOKS = [
    [1 / 1.91, 1 / 1.91],                 # Symmetric with margin
    [1 / 1.01, 1 / 30.0],                 # Heavy favourite and longshot
    [1 / 1.25, 1 / 4.5],                  # Typical favourite
    [1 / 2.6, 1 / 3.3, 1 / 2.9],          # Three-way soccer
    [1 / 2.05, 1 / 2.05],                 # Below 1 (k < 1)
    [1 / 1.001, 1 / 600.0],               # Extreme
]


@pytest.mark.parametrize("probabilities", BOOKS)
def test_power_exponent_makes_probabilities_sum_to_one(probabilities):
    k = VigRemover._solve_power_exponent(probabilities)
    assert sum(p ** k for p in probabilities) == pytest.approx(1.0, abs=1e-9)
    fair = VigRemover().remove_vig_power(probabilities)
    assert sum(fair) == pytest.approx(1.0, abs=1e-12)
    assert fair == pytest.approx([p ** k for p in probabilities], rel=1e-9)
    assert (k > 1) == (sum(probabilities) > 1)


def test_power_takes_more_margin_from_the_longshot_than_multiplicative():
    probabilities = [1 / 1.25, 1 / 4.5]
    power = VigRemover().remove_vig_power(probabilities)
    multiplicative = VigRemover().remove_vig_multiplicative(probabilities)
    assert power[1] < multiplicative[1]
    assert power[0] > multiplicative[0]


def test_old_step_search_case_is_now_exact():
    # The previous 0.01-step search stopped after 100 steps at k <= 2 with
    # a 1e-4 tolerance it could step over; this book needs k well above 1.
    probabilities = [0.95, 0.30]
    k = VigRemover._solve_power_exponent(probabilities)
    assert sum(p ** k for p in probabilities) == pytest.approx(1.0, abs=1e-9)


@pytest.mark.parametrize("probabilities", [[0.0, 0.6], [1.0, 0.1], [], [0.5, -0.1]])
def test_power_falls_back_to_multiplicative_for_invalid_probabilities(probabilities):
    remover = VigRemover()
    assert remover.remove_vig_power(probabilities) == remover.remove_vig_multiplicative(probabilities)


def test_power_with_explicit_exponent_is_unchanged():
    probabilities = [0.55, 0.5]
    fair = VigRemover().remove_vig_power(probabilities, n=1.5)
    powered = [p ** 1.5 for p in probabilities]
    assert fair == pytest.approx([p / sum(powered) for p in powered])
