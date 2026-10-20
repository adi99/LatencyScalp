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


def _sse_error(code):
    # Pinnodds frames SSE failures (https://pinnodds.com/docs#errors).
    return f'data: {{"type":"error","error":"{code}","message":"refused"}}\n\n'


@pytest.mark.asyncio
@pytest.mark.parametrize("status,body,code", [
    (403, _sse_error("plan_lacks_sse"), "plan_lacks_sse"),
    (401, _sse_error("unauthorized"), "unauthorized"),
    (401, _sse_error("invalid_key"), "invalid_key"),
    (403, ': keep-alive\ndata: {"type":"error","error":"plan_lacks_sse"}\n\n', "plan_lacks_sse"),
    (403, '{"type":"error","error":"plan_lacks_sse"}', "plan_lacks_sse"),
    (401, '{"error":"invalid_key"}', "invalid_key"),
    (403, "data: not json\n\n", "access_denied"),
    (403, "<html>Forbidden</html>", "access_denied"),
])
async def test_connect_classifies_refused_access(monkeypatch, status, body, code):
    client = _client(monkeypatch, [_Response(status, body)])
    with pytest.raises(PinnoddsAccessDenied) as refused:
        await client.connect()
    assert (refused.value.status, refused.value.code) == (status, code)
    assert not client.connected


@pytest.mark.asyncio
@pytest.mark.parametrize("code,hint", [
    ("plan_lacks_sse", "does not include SSE"),
    ("invalid_key", "Check PINNODDS_API_KEY"),
])
async def test_run_stops_on_refused_access_after_retrying_other_errors(monkeypatch, caplog, code, hint):
    client = _client(monkeypatch, [_Response(500, "busy"), _Response(403, _sse_error(code))])
    with pytest.raises(RuntimeError, match="Pinnodds live feed refused"):
        await asyncio.wait_for(client.run(["soccer"]), timeout=5)
    assert client.disabled_reason == code
    assert client.get_stats()["disabled_reason"] == client.disabled_reason
    assert not client.connected
    assert hint in caplog.text


@pytest.mark.asyncio
async def test_reconnects_back_off_exponentially_to_the_cap(monkeypatch):
    responses = [_Response(500, "busy") for _ in range(7)] + [_Response(403, _sse_error("invalid_key"))]
    client = _client(monkeypatch, responses)
    client.reconnect_delay = 1.0
    delays = []

    async def sleep(seconds):
        delays.append(seconds)

    monkeypatch.setattr(sse.asyncio, "sleep", sleep)
    with pytest.raises(RuntimeError, match="Pinnodds live feed refused"):
        await asyncio.wait_for(client.run(["soccer"]), timeout=5)
    assert len(delays) == 7
    assert all(cap / 2 <= delay <= cap for delay, cap in zip(delays, [1, 2, 4, 8, 16, 30, 30]))


@pytest.mark.asyncio
async def test_a_connection_that_stayed_up_resets_the_backoff(monkeypatch):
    responses = [_Response(500, "busy"), _Response(500, "busy"), _Response(200, ""),
                 _Response(500, "busy"), _Response(403, _sse_error("invalid_key"))]
    client = _client(monkeypatch, responses)
    client.reconnect_delay = 1.0
    clock = [1000.0]
    delays = []

    async def sleep(seconds):
        delays.append(seconds)

    async def listen():
        clock[0] += client.max_reconnect_delay + 1
        raise ConnectionError("Pinnodds SSE stream ended")

    monkeypatch.setattr(sse.asyncio, "sleep", sleep)
    monkeypatch.setattr(sse.time, "monotonic", lambda: clock[0])
    client.listen = listen
    with pytest.raises(RuntimeError, match="Pinnodds live feed refused"):
        await asyncio.wait_for(client.run(["soccer"]), timeout=5)
    assert len(delays) == 4
    assert all(cap / 2 <= delay <= cap for delay, cap in zip(delays, [1, 2, 1, 2]))


@pytest.mark.asyncio
async def test_stream_read_timeout_is_the_idle_limit(monkeypatch):
    created = []

    class _Recording(_Session):
        def __init__(self, **kwargs):
            super().__init__([_Response(200, "")])
            created.append(kwargs)

    monkeypatch.setattr(sse.aiohttp, "ClientSession", _Recording)
    client = PinnoddsSSEClient(api_key="offline-test", stream_idle_seconds=42)
    await client.connect()
    assert created[0]["timeout"].sock_read == 42
    assert created[0]["timeout"].total is None


class _SilentContent:
    """A stream that dropped without closing: the read times out."""

    def __aiter__(self):
        return self

    async def __anext__(self):
        raise asyncio.TimeoutError


@pytest.mark.asyncio
async def test_a_silent_stream_raises_and_is_reconnected(monkeypatch, caplog):
    silent = _Response(200, "")
    silent.content = _SilentContent()
    client = _client(monkeypatch, [silent, _Response(403, _sse_error("invalid_key"))])
    client.stream_idle_seconds = 60
    with pytest.raises(RuntimeError, match="Pinnodds live feed refused"):
        await asyncio.wait_for(client.run(["soccer"]), timeout=5)
    assert client.idle_timeout_count == 1
    assert client.get_stats()["idle_timeout_count"] == 1
    assert "sent no bytes for 60s" in caplog.text
    # It reconnected, and the next attempt's refusal stopped the feed.
    assert client.disabled_reason == "invalid_key"
