"""A refused Pinnodds key or plan stops the feed instead of retrying forever."""

import asyncio

import pytest

from src.pinnacle import sse
from src.pinnacle.sse import PinnoddsAccessDenied, PinnoddsSSEClient


class _Response:
    def __init__(self, status, body):
        self.status = status
        self._body = body

    async def text(self):
        return self._body

    def close(self):
        pass


class _Session:
    def __init__(self, responses):
        self.responses = responses
        self.closed = False

    async def get(self, url, headers=None):
        return self.responses.pop(0)

    async def close(self):
        self.closed = True


def _client(monkeypatch, responses):
    session = _Session(responses)
    monkeypatch.setattr(sse.aiohttp, "ClientSession", lambda **_: session)
    client = PinnoddsSSEClient(api_key="offline-test")
    client.reconnect_delay = 0
    return client


@pytest.mark.asyncio
@pytest.mark.parametrize("status,body,code", [
    (403, '{"type":"error","error":"plan_lacks_sse"}', "plan_lacks_sse"),
    (401, '{"error":"invalid_key"}', "invalid_key"),
    (403, "<html>Forbidden</html>", "access_denied"),
])
async def test_connect_classifies_refused_access(monkeypatch, status, body, code):
    client = _client(monkeypatch, [_Response(status, body)])
    with pytest.raises(PinnoddsAccessDenied) as refused:
        await client.connect()
    assert (refused.value.status, refused.value.code) == (status, code)
    assert not client.connected


@pytest.mark.asyncio
@pytest.mark.parametrize("body,hint", [
    ('{"error":"plan_lacks_sse"}', "does not include SSE"),
    ('{"error":"invalid_key"}', "Check PINNODDS_API_KEY"),
])
async def test_run_stops_on_refused_access_after_retrying_other_errors(monkeypatch, caplog, body, hint):
    client = _client(monkeypatch, [_Response(500, "busy"), _Response(403, body)])
    await asyncio.wait_for(client.run(["soccer"]), timeout=5)
    assert client.disabled_reason == body.split('"')[3]
    assert client.get_stats()["disabled_reason"] == client.disabled_reason
    assert not client.connected
    assert hint in caplog.text
