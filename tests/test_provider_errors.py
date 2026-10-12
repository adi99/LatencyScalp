"""Pinnodds and SportsMeld errors are explained with their documented causes and
reach the dashboard (engine /status and connection tests)."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

import main
from src.dashboard.product import probe
from src.matching.sportsmeld_client import SportsMeldAuthError
from src.pinnacle import sse
from src.pinnacle.sse import PinnoddsAccessDenied, PinnoddsSSEClient
from src.utils.provider_errors import (
    PINNODDS_DOCS, SPORTSMELD_DOCS, ProviderErrorLog, explain, explain_pinnodds, explain_sportsmeld,
)
from tests.test_sportsmeld_client import SOURCES, Script, make_client, serve


# --- the catalog ------------------------------------------------------------------------------


# Every row of https://pinnodds.com/docs#errors.
@pytest.mark.parametrize("status,code,title", [
    (401, "missing_key", "Pinnodds API key missing"),
    (401, "invalid_key", "Pinnodds API key not recognised"),
    (401, "unauthorized", "Pinnodds refused the live stream"),
    (403, "plan_lacks_sse", "Pinnodds plan has no live stream"),
    (429, "rate_limited", "Pinnodds rate limit reached"),
    (503, "prematch_disabled", "Pinnodds prematch feed is off"),
])
def test_every_documented_pinnodds_code_has_a_cause_and_a_fix(status, code, title):
    entry = explain_pinnodds(status, code)
    assert (entry["provider"], entry["status"], entry["code"], entry["title"]) == ("pinnodds", status, code, title)
    assert entry["cause"] and entry["action"] and entry["docs"] == PINNODDS_DOCS


@pytest.mark.parametrize("status,code", [(401, "invalid_key"), (403, "plan_lacks_sse"),
                                         (429, "rate_limited"), (503, "prematch_disabled")])
def test_a_documented_status_without_a_code_gets_its_documented_meaning(status, code):
    assert explain_pinnodds(status)["code"] == code


def test_pinnodds_unknown_status_and_no_answer_are_never_guessed():
    unknown = explain_pinnodds(502)
    assert unknown["title"] == "Pinnodds unexpected response" and "HTTP 502" in unknown["cause"]
    silent = explain_pinnodds(None, detail="ClientConnectorError")
    assert silent["title"] == "Pinnodds unreachable" and silent["code"] == "network"


# Every row of https://sportsmeld.arbitragex.pro/docs#rate-limits ("Error reference").
@pytest.mark.parametrize("status,title", [
    (400, "SportsMeld rejected the request"),
    (401, "SportsMeld token not accepted"),
    (403, "SportsMeld token not permitted"),
    (422, "SportsMeld rejected the request format"),
    (429, "SportsMeld rate limit reached"),
    (503, "SportsMeld unavailable"),
    (500, "SportsMeld internal error"),
    (502, "SportsMeld internal error"),
])
def test_every_documented_sportsmeld_status_has_a_cause_and_a_fix(status, title):
    entry = explain_sportsmeld(status)
    assert entry["title"] == title and entry["cause"] and entry["action"]
    assert entry["docs"] == SPORTSMELD_DOCS


@pytest.mark.parametrize("status,detail,cause", [
    (401, "Authentication required. Provide an API token via 'Authorization: Bearer <token>' header.",
     "No token was sent"),
    (401, "Invalid API key.", "missing, invalid or expired"),
    (403, "No active plan. Contact an administrator to activate your token.", "no active plan yet"),
    (403, "Plan does not include event matching.", "does not include event matching"),
])
def test_sportsmeld_details_narrow_the_cause(status, detail, cause):
    entry = explain_sportsmeld(status, detail)
    assert cause in entry["cause"] and entry["detail"] == detail


@pytest.mark.parametrize("detail,secret", [
    ("GET https://pinnodds.com/odds-drop?key=abc123def failed", "abc123def"),
    ("Authorization: Bearer sportsmeld_live_token", "sportsmeld_live_token"),
    ("x-api-key header ApiKey s3cr3t rejected", "s3cr3t"),
    ("token=tok-999&sport=1", "tok-999"),
])
def test_details_never_carry_keys(detail, secret):
    entry = explain("pinnodds", None, detail=detail)
    assert secret not in entry["detail"] and "[redacted]" in entry["detail"]


def test_error_log_keeps_the_latest_per_operation_and_clears_only_that_one():
    clock = iter([10.0, 20.0, 30.0])
    log = ProviderErrorLog("pinnodds", clock=lambda: next(clock))
    log.record("stream", 403, "plan_lacks_sse")
    log.record("health", 429, "rate_limited")
    log.record("health", None)
    assert [(e["where"], e["code"]) for e in log.active()] == [("health", "network"), ("stream", "plan_lacks_sse")]
    log.clear("health")  # a healthy /health does not hide the refused stream
    assert [e["where"] for e in log.active()] == ["stream"]
    assert log.count == 3


# --- where the errors come from -----------------------------------------------------------------


class _Response:
    def __init__(self, status, body):
        self.status, self._body = status, body

    async def text(self):
        return self._body

    def close(self):
        pass


class _Session:
    def __init__(self, responses):
        self.responses = responses

    async def get(self, url, headers=None):
        return self.responses.pop(0)

    async def close(self):
        pass


@pytest.mark.asyncio
async def test_a_refused_stream_is_explained_and_a_later_connection_clears_it(monkeypatch):
    responses = [_Response(403, 'data: {"type":"error","error":"plan_lacks_sse"}\n\n'), _Response(200, "")]
    monkeypatch.setattr(sse.aiohttp, "ClientSession", lambda **_: _Session(responses))
    client = PinnoddsSSEClient(api_key="k")
    with pytest.raises(PinnoddsAccessDenied):
        await client.connect()
    [entry] = client.errors.active()
    assert (entry["where"], entry["status"], entry["code"]) == ("stream", 403, "plan_lacks_sse")
    await client.connect()
    assert client.errors.active() == []


@pytest.mark.asyncio
async def test_sportsmeld_failures_are_recorded_and_cleared_by_success(monkeypatch):
    monkeypatch.setattr("src.matching.sportsmeld_client.asyncio.sleep", AsyncMock())
    script = Script((403, {"detail": "No active plan. Contact an administrator to activate your token."}),
                    (200, {"matched": [], "partial": [], "unmatched": {}}))
    server = await serve(script)
    client = make_client(server)
    try:
        with pytest.raises(SportsMeldAuthError):
            await client.match_events("baseball", SOURCES)
        [entry] = client.errors.active()
        assert (entry["where"], entry["status"]) == ("/api/match-events", 403)
        assert "no active plan yet" in entry["cause"]
        await client.match_events("baseball", SOURCES)
        assert client.errors.active() == []
    finally:
        await client.close()
        await server.close()


@pytest.mark.asyncio
async def test_a_sportsmeld_429_keeps_its_code_until_the_retry_succeeds(monkeypatch):
    monkeypatch.setattr("src.matching.sportsmeld_client.asyncio.sleep", AsyncMock())
    script = Script((429, {"detail": "Rate limit exceeded. Retry after 1 second.", "error": "rate_limited",
                           "limit_type": "second", "retry_after": 0.01}))
    server = await serve(script)
    client = make_client(server, max_retries=0)
    try:
        with pytest.raises(Exception):
            await client.match_events("baseball", SOURCES)
        [entry] = client.errors.active()
        assert (entry["status"], entry["code"]) == (429, "rate_limited")
    finally:
        await client.close()
        await server.close()


def test_engine_status_lists_both_providers_newest_first():
    pinnodds, sportsmeld = ProviderErrorLog("pinnodds", clock=lambda: 1.0), ProviderErrorLog("sportsmeld", clock=lambda: 2.0)
    pinnodds.record("stream", 403, "plan_lacks_sse")
    sportsmeld.record("/api/match-events", 401, detail="Invalid API key.")
    bot = SimpleNamespace(pinnodds_feed=SimpleNamespace(errors=pinnodds),
                          mapping_pipeline=SimpleNamespace(sportsmeld_client=SimpleNamespace(errors=sportsmeld)),
                          kalshi_client=None, polymarket=None)
    errors = main.LatencyBot._provider_errors(bot)
    assert [e["provider"] for e in errors] == ["sportsmeld", "pinnodds"]
    nothing = SimpleNamespace(pinnodds_feed=None, mapping_pipeline=None, kalshi_client=None, polymarket=None)
    assert main.LatencyBot._provider_errors(nothing) == []


# --- connection tests in the dashboard --------------------------------------------------------


def _reply(status=200, data=None):
    item = MagicMock(status=status)
    item.json = AsyncMock(return_value=data)
    item.headers = {}
    return item


def _client(monkeypatch, replies, method="get"):
    client = MagicMock()
    setattr(client, method, AsyncMock(side_effect=replies))
    session = MagicMock()
    session.__aenter__ = AsyncMock(return_value=client)
    session.__aexit__ = AsyncMock(return_value=False)
    monkeypatch.setattr("src.dashboard.product.ClientSession", lambda **kwargs: session)
    return client


@pytest.mark.asyncio
@pytest.mark.parametrize("status,body,code", [
    (401, {"error": "invalid_key"}, "invalid_key"),
    (401, {"error": "missing_key"}, "missing_key"),
    (429, {"error": "rate_limited", "window": "minute", "limit": 20, "retry_after_ms": 41052}, "rate_limited"),
    (401, None, "invalid_key"),
])
async def test_pinnodds_test_explains_a_refused_key(monkeypatch, status, body, code):
    _client(monkeypatch, [_reply(status, body)])
    result = await probe("pinnodds", {"PINNODDS_API_KEY": "secret-key"})
    assert not result["ok"] and result["error"]["code"] == code
    assert result["error"]["title"] in result["message"]
    assert "secret-key" not in str(result)


@pytest.mark.asyncio
async def test_pinnodds_test_explains_a_plan_without_the_stream(monkeypatch):
    account = {"plan": {"id": "trial", "label": "Trial", "limits": {"perMin": 20, "perDay": 100}}}
    _client(monkeypatch, [_reply(), _reply(data=account)])
    result = await probe("pinnodds", {"PINNODDS_API_KEY": "k"})
    assert result["error"]["code"] == "plan_lacks_sse"


@pytest.mark.asyncio
async def test_sportsmeld_test_explains_with_the_providers_detail(monkeypatch):
    _client(monkeypatch, [_reply(403, {"detail": "No active plan. Contact an administrator to activate your token."})],
            method="post")
    result = await probe("sportsmeld", {"SPORTSMELD_API_KEY": "sportsmeld_secret"})
    assert not result["ok"] and result["error"]["status"] == 403
    assert "no active plan yet" in result["error"]["cause"]
    assert "sportsmeld_secret" not in str(result)
