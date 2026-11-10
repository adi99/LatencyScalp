"""Provider and venue error explanations."""
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

import main
from src.dashboard.product import probe
from src.kalshi.async_client import KalshiAsyncClient
from src.matching.sportsmeld_client import SportsMeldAuthError
from src.pinnacle import sse
from src.pinnacle.sse import PinnoddsAccessDenied, PinnoddsSSEClient
from src.utils.provider_errors import (
    PINNODDS_DOCS,
    SPORTSMELD_DOCS,
    ProviderErrorLog,
    explain,
    explain_pinnodds,
    explain_sportsmeld,
    KALSHI_RATE_DOCS,
    KALSHI_WS_DOCS,
    explain_kalshi,
)
from tests.factories import make_kalshi_client, make_kalshi_websocket
from tests.matching.sportsmeld_client_helpers import SOURCES, Script, make_client, serve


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


class TestProviderErrors:
    """Pinnodds and SportsMeld errors are explained with their documented causes and
reach the dashboard (engine /status and connection tests)."""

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
    def test_every_documented_pinnodds_code_has_a_cause_and_a_fix(self, status, code, title):
        entry = explain_pinnodds(status, code)
        assert (entry["provider"], entry["status"], entry["code"], entry["title"]) == ("pinnodds", status, code, title)
        assert entry["cause"] and entry["action"] and entry["docs"] == PINNODDS_DOCS

    @pytest.mark.parametrize("status,code", [(401, "invalid_key"), (403, "plan_lacks_sse"),
                                             (429, "rate_limited"), (503, "prematch_disabled")])
    def test_a_documented_status_without_a_code_gets_its_documented_meaning(self, status, code):
        assert explain_pinnodds(status)["code"] == code

    def test_pinnodds_unknown_status_and_no_answer_are_never_guessed(self):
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
    def test_every_documented_sportsmeld_status_has_a_cause_and_a_fix(self, status, title):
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
    def test_sportsmeld_details_narrow_the_cause(self, status, detail, cause):
        entry = explain_sportsmeld(status, detail)
        assert cause in entry["cause"] and entry["detail"] == detail

    @pytest.mark.parametrize("detail,secret", [
        ("GET https://pinnodds.com/odds-drop?key=abc123def failed", "abc123def"),
        ("Authorization: Bearer sportsmeld_live_token", "sportsmeld_live_token"),
        ("x-api-key header ApiKey s3cr3t rejected", "s3cr3t"),
        ("token=tok-999&sport=1", "tok-999"),
    ])
    def test_details_never_carry_keys(self, detail, secret):
        entry = explain("pinnodds", None, detail=detail)
        assert secret not in entry["detail"] and "[redacted]" in entry["detail"]

    def test_error_log_keeps_the_latest_per_operation_and_clears_only_that_one(self):
        clock = iter([10.0, 20.0, 30.0])
        log = ProviderErrorLog("pinnodds", clock=lambda: next(clock))
        log.record("stream", 403, "plan_lacks_sse")
        log.record("health", 429, "rate_limited")
        log.record("health", None)
        assert [(e["where"], e["code"]) for e in log.active()] == [("health", "network"), ("stream", "plan_lacks_sse")]
        log.clear("health")  # a healthy /health does not hide the refused stream
        assert [e["where"] for e in log.active()] == ["stream"]
        assert log.count == 3

    @pytest.mark.asyncio
    async def test_a_refused_stream_is_explained_and_a_later_connection_clears_it(self, monkeypatch):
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
    async def test_sportsmeld_failures_are_recorded_and_cleared_by_success(self, monkeypatch):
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
    async def test_a_sportsmeld_429_keeps_its_code_until_the_retry_succeeds(self, monkeypatch):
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

    def test_engine_status_lists_both_providers_newest_first(self):
        pinnodds, sportsmeld = ProviderErrorLog("pinnodds", clock=lambda: 1.0), ProviderErrorLog("sportsmeld", clock=lambda: 2.0)
        pinnodds.record("stream", 403, "plan_lacks_sse")
        sportsmeld.record("/api/match-events", 401, detail="Invalid API key.")
        bot = SimpleNamespace(pinnodds_feed=SimpleNamespace(errors=pinnodds),
                              mapping_pipeline=SimpleNamespace(sportsmeld_client=SimpleNamespace(errors=sportsmeld)),
                              kalshi_client=None)
        errors = main.LatencyBot._provider_errors(bot)
        assert [e["provider"] for e in errors] == ["sportsmeld", "pinnodds"]
        nothing = SimpleNamespace(pinnodds_feed=None, mapping_pipeline=None, kalshi_client=None)
        assert main.LatencyBot._provider_errors(nothing) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status,body,code", [
        (401, {"error": "invalid_key"}, "invalid_key"),
        (401, {"error": "missing_key"}, "missing_key"),
        (429, {"error": "rate_limited", "window": "minute", "limit": 20, "retry_after_ms": 41052}, "rate_limited"),
        (401, None, "invalid_key"),
    ])
    async def test_pinnodds_test_explains_a_refused_key(self, monkeypatch, status, body, code):
        _client(monkeypatch, [_reply(status, body)])
        result = await probe("pinnodds", {"PINNODDS_API_KEY": "secret-key"})
        assert not result["ok"] and result["error"]["code"] == code
        assert result["error"]["title"] in result["message"]
        assert "secret-key" not in str(result)

    @pytest.mark.asyncio
    async def test_pinnodds_test_explains_a_plan_without_the_stream(self, monkeypatch):
        account = {"plan": {"id": "trial", "label": "Trial", "limits": {"perMin": 20, "perDay": 100}}}
        _client(monkeypatch, [_reply(), _reply(data=account)])
        result = await probe("pinnodds", {"PINNODDS_API_KEY": "k"})
        assert result["error"]["code"] == "plan_lacks_sse"

    @pytest.mark.asyncio
    async def test_sportsmeld_test_explains_with_the_providers_detail(self, monkeypatch):
        _client(monkeypatch, [_reply(403, {"detail": "No active plan. Contact an administrator to activate your token."})],
                method="post")
        result = await probe("sportsmeld", {"SPORTSMELD_API_KEY": "sportsmeld_secret"})
        assert not result["ok"] and result["error"]["status"] == 403
        assert "no active plan yet" in result["error"]["cause"]
        assert "sportsmeld_secret" not in str(result)


# Every live code in https://docs.kalshi.com/getting_started/quick_start_websockets#error-handling,
# plus 26 and 27 from https://docs.kalshi.com/websockets/websocket-connection.
KALSHI_WS_CODES = [1, 2, 3, 4, 5, 7, 8, 9, 10, 11, 12, 13, 14, 15, 18, 19, 20, 21, 22, 25, 26, 27]


# --- connection tests -----------------------------------------------------------------------------


def _session(monkeypatch, reply):
    client = MagicMock()
    client.get = AsyncMock(return_value=reply)
    session = MagicMock()
    session.__aenter__ = AsyncMock(return_value=client)
    session.__aexit__ = AsyncMock(return_value=False)
    monkeypatch.setattr("src.dashboard.product.ClientSession", lambda **kwargs: session)


class TestVenueErrors:
    """Kalshi errors are explained from Kalshi's error references and reach the dashboard:
its WebSocket codes and REST statuses."""

    # --- Kalshi ---------------------------------------------------------------------------------------


    @pytest.mark.parametrize("code", KALSHI_WS_CODES)
    def test_every_kalshi_websocket_code_has_a_cause_and_a_fix(self, code):
        entry = explain_kalshi(None, code, "server text")
        assert entry["provider"] == "kalshi" and entry["code"] == str(code)
        assert entry["title"].startswith("Kalshi") and "WebSocket error" not in entry["title"]
        assert entry["cause"] and entry["action"] and entry["docs"] == KALSHI_WS_DOCS

    @pytest.mark.parametrize("code", [6, 16, 17])
    def test_unlisted_kalshi_codes_get_a_generic_explanation(self, code):
        entry = explain_kalshi(None, code)
        assert entry["title"] == f"Kalshi WebSocket error {code}" and "does not list" in entry["cause"]

    def test_kalshi_websocket_codes_that_need_the_operator_say_what_to_do(self):
        assert "API key" in explain_kalshi(None, 9)["action"]
        assert "SPORTS_TO_MONITOR" in explain_kalshi(None, 25)["action"]
        assert "SPORTS_TO_MONITOR" in explain_kalshi(None, 26)["action"]
        assert "support@kalshi.com" in explain_kalshi(None, 10)["action"]

    @pytest.mark.parametrize("status,title,docs", [
        (401, "Kalshi authentication failed", KALSHI_WS_DOCS),
        (403, "Kalshi refused access", KALSHI_WS_DOCS),
        (429, "Kalshi rate limit reached", KALSHI_RATE_DOCS),
        (503, "Kalshi unavailable", KALSHI_WS_DOCS),
        (502, "Kalshi server error", KALSHI_WS_DOCS),
    ])
    def test_kalshi_rest_statuses(self, status, title, docs):
        entry = explain_kalshi(status, "auth_failed", "detail")
        assert (entry["title"], entry["docs"], entry["code"]) == (title, docs, "auth_failed")
        assert "clock" in explain_kalshi(401)["cause"]  # signed requests fail on a skewed clock

    @pytest.mark.asyncio
    async def test_kalshi_websocket_errors_are_recorded_and_cleared_by_a_subscription(self):
        websocket = make_kalshi_websocket()  # as the existing WebSocket tests build it
        websocket.channel_sids = {}
        await websocket._handle_message({"id": 3, "type": "error", "msg": {"code": 25, "msg": "buffer overflow"}})
        [entry] = websocket.errors.active()
        assert (entry["where"], entry["code"], entry["title"]) == (
            "websocket_command", "25", "Kalshi subscription overflowed")
        # Only the acknowledgement of a subscription this client asked for clears
        # it: an unsolicited "subscribed" message proves nothing about our state.
        await websocket._handle_message({"id": 99, "type": "subscribed", "msg": {"channel": "orderbook_delta", "sid": 1}})
        assert [e["code"] for e in websocket.errors.active()] == ["25"]
        sent = []
        websocket.websocket = SimpleNamespace(send=AsyncMock(side_effect=lambda message: sent.append(json.loads(message))))
        await websocket.subscribe_orderbook(["GAME"])
        [request] = sent
        await websocket._handle_message({"id": request["id"], "type": "subscribed",
                                         "msg": {"channel": "orderbook_delta", "sid": 1}})
        assert websocket.errors.active() == []

    @pytest.mark.asyncio
    async def test_a_refused_kalshi_handshake_records_its_http_status(self, monkeypatch):
        websocket = make_kalshi_websocket()
        websocket.ws_url = "wss://example.invalid"
        websocket.auth = SimpleNamespace(get_headers=lambda *_: {})
        websocket.disconnect_callbacks = []
        refused = Exception("server rejected WebSocket connection: HTTP 401")
        refused.response = SimpleNamespace(status_code=401)
        monkeypatch.setattr("src.kalshi.websocket.websockets.connect", AsyncMock(side_effect=refused))
        with pytest.raises(Exception):
            await websocket.connect()
        [entry] = websocket.errors.active()
        assert (entry["where"], entry["status"], entry["title"]) == ("websocket", 401, "Kalshi authentication failed")

    def test_kalshi_rest_errors_read_the_documented_body_shape(self):
        error = Exception("(401) Reason: Unauthorized")
        error.status = 401
        error.body = b'{"error": {"code": "authentication_error", "message": "invalid signature", "details": ""}}'
        assert KalshiAsyncClient._error_detail(error) == (401, "authentication_error", "invalid signature")
        plain = Exception("timeout")
        assert KalshiAsyncClient._error_detail(plain) == (None, None, "timeout")
        from src.utils.retry import RetryExhaustedError
        try:
            raise RetryExhaustedError("Failed after 5 retries") from error
        except RetryExhaustedError as wrapped:
            assert KalshiAsyncClient._error_detail(wrapped)[:2] == (401, "authentication_error")

    @pytest.mark.asyncio
    async def test_kalshi_rest_failures_are_recorded_per_endpoint_and_cleared_on_success(self, monkeypatch):
        client = make_kalshi_client()
        client.errors = ProviderErrorLog("kalshi")
        client.api_error_callbacks = []
        client.rate_limiter = SimpleNamespace(acquire_read=AsyncMock(), acquire_write=AsyncMock())
        failure = Exception("(429) Too Many Requests")
        failure.status = 429
        with pytest.raises(Exception):
            await client._execute_with_rate_limit(AsyncMock(side_effect=failure), bucket="read",
                                                  endpoint="get_markets", method="GET", path="/markets",
                                                  max_retries=0)
        [entry] = client.errors.active()
        assert (entry["where"], entry["status"], entry["title"]) == ("get_markets", 429, "Kalshi rate limit reached")
        await client._execute_with_rate_limit(AsyncMock(return_value={}), bucket="read", endpoint="get_markets",
                                              method="GET", path="/markets", max_retries=0)
        assert client.errors.active() == []

    @pytest.mark.asyncio
    async def test_kalshi_test_explains_a_refused_key(self, monkeypatch):
        reply = MagicMock(status=401)
        reply.json = AsyncMock(return_value={"error": {"code": "authentication_error", "message": "invalid signature"}})
        _session(monkeypatch, reply)
        monkeypatch.setattr("src.kalshi.auth.KalshiAuth", lambda *_: SimpleNamespace(get_headers=lambda *_: {}))
        result = await probe("kalshi_production", {"KALSHI_PROD_API_KEY_ID": "id", "KALSHI_PROD_PRIVATE_KEY": "pem"})
        assert not result["ok"] and result["error"]["title"] == "Kalshi authentication failed"
        assert result["error"]["code"] == "authentication_error" and result["error"]["detail"] == "invalid signature"

