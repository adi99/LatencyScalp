"""Tests for the SportsMeld HTTP client, run against an in-process server."""

import asyncio
import time

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from src.matching.sportsmeld_client import (
    SportsMeldAuthError,
    SportsMeldClient,
    SportsMeldError,
    SportsMeldRequestError,
)


_real_sleep = asyncio.sleep


class Script:
    """Replies to successive requests from a list of (status, body, headers)."""

    def __init__(self, *replies):
        self.replies = list(replies)
        self.requests = []

    async def handle(self, request: web.Request) -> web.Response:
        self.requests.append({
            "path": request.path,
            "auth": request.headers.get("Authorization"),
            "json": await request.json(),
        })
        reply = self.replies[min(len(self.requests), len(self.replies)) - 1]
        if callable(reply):
            return await reply()
        status, body, headers = (tuple(reply) + (None,))[:3]
        if isinstance(body, str):
            return web.Response(status=status, text=body, headers=headers)
        return web.json_response(body, status=status, headers=headers)


async def serve(script: Script) -> TestServer:
    app = web.Application()
    app.router.add_post("/api/match-events", script.handle)
    app.router.add_post("/api/match", script.handle)
    server = TestServer(app)
    await server.start_server()
    return server


@pytest.fixture
def fast_sleep(monkeypatch):
    """Skip retry waits, recording how long each one was meant to be.

    Only retry-sized waits are recorded; the sub-millisecond gaps the client
    leaves between requests are not interesting.
    """
    waits = []

    async def sleep(delay, *args, **kwargs):
        if delay >= 0.01:
            waits.append(delay)
        await _real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", sleep)
    return waits


def make_client(server: TestServer, **kwargs) -> SportsMeldClient:
    kwargs.setdefault("requests_per_second", 10_000)
    return SportsMeldClient("sportsmeld_secret", base_url=str(server.make_url("")), **kwargs)


SOURCES = [{"name": "a", "events": []}, {"name": "b", "events": []}]


@pytest.mark.asyncio
async def test_match_events_posts_the_documented_request_with_the_token():
    script = Script((200, {"matched": [], "partial": [], "unmatched": {}}))
    server = await serve(script)
    client = make_client(server)
    try:
        response = await client.match_events("baseball", SOURCES)
    finally:
        await client.close()
        await server.close()

    assert response == {"matched": [], "partial": [], "unmatched": {}}
    [request] = script.requests
    assert request["path"] == "/api/match-events"
    assert request["auth"] == "Bearer sportsmeld_secret"
    assert request["json"] == {"sport": "baseball", "sources": SOURCES}
    assert client.stats["requests"] == 1


@pytest.mark.asyncio
async def test_match_names_posts_the_documented_request():
    script = Script((200, {"details": []}))
    server = await serve(script)
    client = make_client(server)
    try:
        await client.match_names("Man Utd", ["Manchester United"], "soccer")
    finally:
        await client.close()
        await server.close()

    assert script.requests[0]["path"] == "/api/match"
    assert script.requests[0]["json"] == {
        "reference": "Man Utd", "names": ["Manchester United"], "sport": "soccer",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("status,error", [(401, SportsMeldAuthError), (403, SportsMeldAuthError),
                                          (400, SportsMeldRequestError), (422, SportsMeldRequestError)])
async def test_client_errors_are_not_retried(status, error, fast_sleep):
    script = Script((status, {"detail": "nope"}))
    server = await serve(script)
    client = make_client(server, max_retries=3)
    try:
        with pytest.raises(error, match="nope"):
            await client.match_events("baseball", SOURCES)
    finally:
        await client.close()
        await server.close()

    assert len(script.requests) == 1
    assert client.stats["failures"] == 1
    assert fast_sleep == []


@pytest.mark.asyncio
async def test_rate_limit_is_retried_after_the_delay_the_api_asks_for(fast_sleep):
    script = Script(
        (429, {"detail": "slow down", "retry_after": 0.4}),
        (200, {"matched": []}),
    )
    server = await serve(script)
    client = make_client(server)
    try:
        response = await client.match_events("baseball", SOURCES)
    finally:
        await client.close()
        await server.close()

    assert response == {"matched": []}
    assert len(script.requests) == 2
    assert fast_sleep == [0.4]
    assert client.stats["rate_limited"] == 1
    assert client.stats["retries"] == 1


@pytest.mark.asyncio
async def test_retry_after_header_is_honoured_and_capped(fast_sleep):
    script = Script(
        (429, "busy", {"Retry-After": "999"}),
        (200, {"matched": []}),
    )
    server = await serve(script)
    client = make_client(server)
    try:
        await client.match_events("baseball", SOURCES)
    finally:
        await client.close()
        await server.close()

    assert fast_sleep == [30.0]


@pytest.mark.asyncio
async def test_server_errors_back_off_exponentially_then_give_up(fast_sleep):
    script = Script((503, "unavailable"))
    server = await serve(script)
    client = make_client(server, max_retries=2)
    try:
        with pytest.raises(SportsMeldError, match="failed after 3 attempts.*HTTP 503"):
            await client.match_events("baseball", SOURCES)
    finally:
        await client.close()
        await server.close()

    assert len(script.requests) == 3
    # No pointless wait after the last attempt.
    assert fast_sleep == [1.0, 2.0]
    assert client.stats["failures"] == 1


@pytest.mark.asyncio
async def test_a_transient_server_error_recovers(fast_sleep):
    script = Script((500, "oops"), (200, {"matched": []}))
    server = await serve(script)
    client = make_client(server)
    try:
        assert await client.match_events("baseball", SOURCES) == {"matched": []}
    finally:
        await client.close()
        await server.close()


@pytest.mark.asyncio
async def test_a_slow_server_times_out_and_is_reported(fast_sleep):
    async def slow():
        await _real_sleep(1)
        return web.json_response({})

    script = Script(slow)
    server = await serve(script)
    client = make_client(server, timeout_seconds=0.05, max_retries=1)
    try:
        with pytest.raises(SportsMeldError, match="failed after 2 attempts"):
            await client.match_events("baseball", SOURCES)
    finally:
        await client.close()
        await server.close()


@pytest.mark.asyncio
async def test_unreachable_server_is_reported(fast_sleep):
    client = SportsMeldClient(
        "sportsmeld_secret", base_url="http://127.0.0.1:1", max_retries=1,
        requests_per_second=10_000,
    )
    try:
        with pytest.raises(SportsMeldError, match="failed after 2 attempts"):
            await client.match_names("A", ["B"], "soccer")
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_a_non_object_response_is_an_error():
    server = await serve(Script((200, ["not", "an", "object"])))
    client = make_client(server)
    try:
        with pytest.raises(SportsMeldError, match="non-object"):
            await client.match_events("baseball", SOURCES)
    finally:
        await client.close()
        await server.close()


@pytest.mark.asyncio
async def test_an_unparseable_error_body_still_yields_a_clear_error(fast_sleep):
    server = await serve(Script((401, "<html>denied</html>")))
    client = make_client(server)
    try:
        with pytest.raises(SportsMeldAuthError, match="no detail"):
            await client.match_events("baseball", SOURCES)
    finally:
        await client.close()
        await server.close()


@pytest.mark.asyncio
async def test_requests_are_spaced_to_the_plan_rate():
    server = await serve(Script((200, {"matched": []})))
    client = make_client(server, requests_per_second=20)
    started = time.monotonic()
    try:
        for _ in range(4):
            await client.match_events("baseball", SOURCES)
    finally:
        await client.close()
        await server.close()

    # Four requests at 20/s cannot start closer together than 50 ms.
    assert time.monotonic() - started >= 0.14


@pytest.mark.asyncio
async def test_an_injected_session_is_left_open_by_close():
    server = await serve(Script((200, {"matched": []})))
    async with aiohttp.ClientSession() as session:
        client = make_client(server, session=session)
        await client.match_events("baseball", SOURCES)
        await client.close()
        assert not session.closed
    await server.close()


def test_constructor_rejects_bad_settings():
    with pytest.raises(ValueError, match="API key"):
        SportsMeldClient("")
    with pytest.raises(ValueError, match="requests_per_second"):
        SportsMeldClient("key", requests_per_second=0)


@pytest.mark.asyncio
async def test_close_without_a_session_is_a_no_op():
    await SportsMeldClient("key").close()
