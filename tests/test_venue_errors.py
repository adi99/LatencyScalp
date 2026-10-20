"""Kalshi and Polymarket errors are explained from the venues' error references and reach
the dashboard: Kalshi's WebSocket codes, Kalshi REST statuses, and Polymarket's CLOB messages."""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from polymarket.errors import RequestRejectedError

import main
from src.dashboard.product import polymarket_probe, probe
from src.kalshi.async_client import KalshiAsyncClient
from src.kalshi.websocket import KalshiWebSocket
from src.utils.provider_errors import (
    KALSHI_RATE_DOCS, KALSHI_WS_DOCS, POLYMARKET_DOCS, ProviderErrorLog, explain_kalshi, explain_polymarket,
)
from tests.test_polymarket_uncertain_and_risk_key import _client as _polymarket
from tests.factories import make_kalshi_client, make_kalshi_websocket
from tests.factories import make_kalshi_websocket

PM = "PM-t-mav"

# Every live code in https://docs.kalshi.com/getting_started/quick_start_websockets#error-handling,
# plus 26 and 27 from https://docs.kalshi.com/websockets/websocket-connection.
KALSHI_WS_CODES = [1, 2, 3, 4, 5, 7, 8, 9, 10, 11, 12, 13, 14, 15, 18, 19, 20, 21, 22, 25, 26, 27]


# --- Kalshi ---------------------------------------------------------------------------------------


@pytest.mark.parametrize("code", KALSHI_WS_CODES)
def test_every_kalshi_websocket_code_has_a_cause_and_a_fix(code):
    entry = explain_kalshi(None, code, "server text")
    assert entry["provider"] == "kalshi" and entry["code"] == str(code)
    assert entry["title"].startswith("Kalshi") and "WebSocket error" not in entry["title"]
    assert entry["cause"] and entry["action"] and entry["docs"] == KALSHI_WS_DOCS


@pytest.mark.parametrize("code", [6, 16, 17])
def test_retired_kalshi_codes_are_not_given_old_meanings(code):
    entry = explain_kalshi(None, code)
    assert entry["title"] == f"Kalshi WebSocket error {code}" and "retired" in entry["cause"]


def test_kalshi_websocket_codes_that_need_the_operator_say_what_to_do():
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
def test_kalshi_rest_statuses(status, title, docs):
    entry = explain_kalshi(status, "auth_failed", "detail")
    assert (entry["title"], entry["docs"], entry["code"]) == (title, docs, "auth_failed")
    assert "clock" in explain_kalshi(401)["cause"]  # signed requests fail on a skewed clock


@pytest.mark.asyncio
async def test_kalshi_websocket_errors_are_recorded_and_cleared_by_a_subscription():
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
async def test_a_refused_kalshi_handshake_records_its_http_status(monkeypatch):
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


def test_kalshi_rest_errors_read_the_documented_body_shape():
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
async def test_kalshi_rest_failures_are_recorded_per_endpoint_and_cleared_on_success(monkeypatch):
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


# --- Polymarket -----------------------------------------------------------------------------------


# Messages from https://docs.polymarket.com/resources/error-codes.
@pytest.mark.parametrize("message,code", [
    ("Unauthorized/Invalid api key", "invalid_api_key"),
    ("Invalid L1 Request headers", "invalid_l1_headers"),
    ("Trading is currently disabled. Check polymarket.com for updates", "trading_disabled"),
    ("Too Many Requests", "rate_limited"),
    ("Trading is currently cancel-only. New orders are not accepted, but cancels are allowed.", "cancel_only"),
    ("post-only mode: only post-only orders and cancels are allowed", "post_only_mode"),
    ("the order owner has to be the owner of the API KEY", "owner_mismatch"),
    ("the order signer address has to be the address of the API KEY", "signer_mismatch"),
    ("'0xabc' address banned", "address_banned"),
    ("'0xabc' address in closed only mode", "close_only"),
    ("invalid post-only order: order crosses book", "crosses_book"),
    ("order 1 is invalid. Price (0.123) breaks minimum tick size rule: 0.01", "tick_size"),
    ("order 1 is invalid. Size (1) lower than the minimum: 5", "below_min_order_size"),
    ("order 1 is invalid. Duplicated.", "duplicated"),
    ("order 1 crosses the book", "crosses_book"),
    ("not enough balance / allowance", "insufficient_balance"),
    ("invalid expiration", "invalid_expiration"),
    ("order match delayed due to market conditions", "match_delayed"),
    ("order couldn't be fully filled. FOK orders are fully filled or killed.", "fok_unfilled"),
    ("no orders found to match with FAK order. FAK orders are partially filled or killed if no match is found.",
     "fak_unmatched"),
    ("the market is not yet ready to process new orders", "market_not_ready"),
    ("order timed out", "order_timed_out"),
    ("there are no matching orders", "no_matching_orders"),
    ("the trade contains rounding issues", "rounding"),
    ("the price of the taker's order has a discrepancy greater than allowed with the worst maker order",
     "price_discrepancy"),
    ("No orderbook exists for the requested token id", "no_orderbook"),
    ("market not found", "market_not_found"),
    ("Invalid token id", "invalid_token_id"),
    ("Could not derive api key!", "derive_failed"),
])
def test_every_documented_polymarket_message_is_identified(message, code):
    entry = explain_polymarket(400, None, message)
    assert entry["code"] == code and entry["title"].startswith("Polymarket")
    assert entry["cause"] and entry["action"] and entry["docs"] == POLYMARKET_DOCS


@pytest.mark.parametrize("status,title", [(425, "Polymarket matching engine restarting"),
                                          (429, "Polymarket rate limit reached"),
                                          (503, "Polymarket unavailable"),
                                          (500, "Polymarket server error"),
                                          (404, "Polymarket rejected the request")])
def test_polymarket_statuses_without_a_known_message(status, title):
    assert explain_polymarket(status, None, "something new")["title"] == title


def test_routine_order_outcomes_are_counted_not_shown():
    log = ProviderErrorLog("polymarket")
    log.record("order", 400, None, "no orders found to match with FAK order")
    log.record("order", 400, None, "invalid post-only order: order crosses book")
    assert log.active() == [] and log.routine == 2
    log.record("order", 400, None, "not enough balance / allowance")
    assert [e["code"] for e in log.active()] == ["insufficient_balance"]


@pytest.mark.asyncio
async def test_a_refused_polymarket_order_is_explained():
    trading, gateway, *_ = _polymarket()
    gateway.place_order = AsyncMock(side_effect=RequestRejectedError("not enough balance / allowance", status=400))
    await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id="c1")
    [entry] = trading.errors.active()
    assert (entry["where"], entry["status"], entry["code"]) == ("order", 400, "insufficient_balance")


@pytest.mark.asyncio
async def test_a_rejection_in_the_placement_response_is_explained():
    trading, gateway, *_ = _polymarket()
    gateway.place_order = AsyncMock(return_value={"ok": False, "code": "post_only_mode",
                                                  "message": "post-only mode: only post-only orders and cancels"})
    await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id="c1")
    assert [e["code"] for e in trading.errors.active()] == ["post_only_mode"]


def test_engine_status_includes_both_venues():
    kalshi, polymarket = ProviderErrorLog("kalshi", clock=lambda: 3.0), ProviderErrorLog("polymarket", clock=lambda: 4.0)
    kalshi.record("websocket", 401)
    polymarket.record("geoblock", None, "geoblocked")
    bot = SimpleNamespace(pinnodds_feed=None, mapping_pipeline=None,
                          kalshi_client=SimpleNamespace(errors=kalshi),
                          polymarket=SimpleNamespace(trading=SimpleNamespace(errors=polymarket)))
    assert [e["provider"] for e in main.LatencyBot._provider_errors(bot)] == ["polymarket", "kalshi"]


# --- connection tests -----------------------------------------------------------------------------


def _session(monkeypatch, reply):
    client = MagicMock()
    client.get = AsyncMock(return_value=reply)
    session = MagicMock()
    session.__aenter__ = AsyncMock(return_value=client)
    session.__aexit__ = AsyncMock(return_value=False)
    monkeypatch.setattr("src.dashboard.product.ClientSession", lambda **kwargs: session)


@pytest.mark.asyncio
async def test_kalshi_test_explains_a_refused_key(monkeypatch):
    reply = MagicMock(status=401)
    reply.json = AsyncMock(return_value={"error": {"code": "authentication_error", "message": "invalid signature"}})
    _session(monkeypatch, reply)
    monkeypatch.setattr("src.kalshi.auth.KalshiAuth", lambda *_: SimpleNamespace(get_headers=lambda *_: {}))
    result = await probe("kalshi_production", {"KALSHI_PROD_API_KEY_ID": "id", "KALSHI_PROD_PRIVATE_KEY": "pem"})
    assert not result["ok"] and result["error"]["title"] == "Kalshi authentication failed"
    assert result["error"]["code"] == "authentication_error" and result["error"]["detail"] == "invalid signature"


@pytest.mark.asyncio
async def test_polymarket_test_explains_region_wallet_and_close_only():
    client = MagicMock()

    async def geo_blocked(_):
        return {"blocked": True, "country": "US"}

    import src.polymarket_venue.gateway as gateway_module
    original = gateway_module.check_geoblock
    gateway_module.check_geoblock = geo_blocked
    try:
        result = await polymarket_probe({"POLYMARKET_PRIVATE_KEY": "k"}, client, gateway_factory=lambda **_: None)
    finally:
        gateway_module.check_geoblock = original
    assert result["error"]["code"] == "geoblocked"

    class _Gateway:
        wallet = "0xabc"

        def __init__(self, **_):
            pass

        async def start(self):
            raise RequestRejectedError("Invalid L1 Request headers", status=401)

        async def close(self):
            pass

    async def geo_ok(_):
        return {"blocked": False, "country": "DE"}

    gateway_module.check_geoblock = geo_ok
    try:
        result = await polymarket_probe({"POLYMARKET_PRIVATE_KEY": "k"}, client, gateway_factory=_Gateway)
    finally:
        gateway_module.check_geoblock = original
    assert (result["error"]["status"], result["error"]["code"]) == (401, "invalid_l1_headers")
