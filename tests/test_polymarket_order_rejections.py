"""Order posts the CLOB refused are not submitted; only unknown outcomes stay uncertain."""

from unittest.mock import AsyncMock

import pytest
from polymarket.errors import (
    AutoCancelDailyLimitError, ConnectionLostError, RateLimitError, RequestRejectedError, TransportError,
)

from src.polymarket_venue.trading import _definitive_rejection
from tests.test_polymarket_uncertain_and_risk_key import _client

PM = "PM-t-mav"


@pytest.mark.parametrize("error,expected", [
    (RequestRejectedError("not enough balance / allowance", status=400), ("http_400", False)),
    (RequestRejectedError("'0xabc' address in closed only mode", status=400), ("http_400", False)),
    (RequestRejectedError("Unauthorized", status=401), ("http_401", False)),
    (RequestRejectedError("order not found", status=404), ("http_404", False)),
    (AutoCancelDailyLimitError("limit", status=400), ("http_400", False)),  # subclasses count too
    (RequestRejectedError("Too Early", status=425), ("restricted_restarting", True)),
    (RequestRejectedError("restarting", status=425, restriction="restarting"), ("restricted_restarting", True)),
    (RequestRejectedError("Too Many Requests", status=429), ("restricted_rate_limited", True)),
    (RequestRejectedError("post-only mode", status=503, restriction="post_only"), ("restricted_post_only", True)),
    (RequestRejectedError("cancel-only", status=503, restriction="cancel_only"), ("restricted_cancel_only", True)),
    (RequestRejectedError("Service Unavailable", status=503), ("unavailable", True)),
    (RequestRejectedError("order timed out", status=500), ("order_timed_out", True)),
    # A maker exit the book moved through: expected, not an account fault.
    (RequestRejectedError("invalid post-only order: order crosses book", status=400),
     ("post_only_would_cross", True)),
    (RateLimitError("slow down", retry_after=2), ("rate_limited", True)),
])
def test_refusals_are_definitive(error, expected):
    assert _definitive_rejection(error) == expected


@pytest.mark.parametrize("error", [
    RequestRejectedError("Internal Server Error", status=500),  # outcome unknown
    RequestRejectedError("Bad Gateway", status=502),
    RequestRejectedError("Request Timeout", status=408),
    TransportError("connection reset"),
    ConnectionLostError("closed", code=1006, reason=""),
    TimeoutError("network"),
    RuntimeError("anything else"),
])
def test_unknown_outcomes_are_not_definitive(error):
    assert _definitive_rejection(error) is None


@pytest.mark.asyncio
async def test_a_refused_entry_is_not_submitted_and_leaks_nothing():
    trading, gateway, _, _, _, errors = _client()
    gateway.place_order = AsyncMock(side_effect=RequestRejectedError("not enough balance / allowance", status=400))
    result = await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id="c1")
    assert result["not_submitted"] and result["rejected"] and result["error"].startswith("polymarket_http_400")
    assert trading.uncertain == {} and trading.orders == {}
    assert [e["kind"] for e in errors] == ["order_rejected"]  # an account fault reaches the kill switch
    assert trading.stats["rejected_http_400"] == 1


@pytest.mark.asyncio
async def test_exchange_restrictions_refuse_exits_without_alarming_the_kill_switch():
    trading, gateway, _, _, _, errors = _client()
    gateway.place_order = AsyncMock(
        side_effect=RequestRejectedError("post-only mode", status=503, restriction="post_only"),
    )
    result = await trading.create_order(PM, "yes", "sell", 10, yes_price=48, client_order_id="x1")
    assert result["not_submitted"] and result["error"].startswith("polymarket_restricted_post_only")
    assert trading.uncertain == {} and errors == []


@pytest.mark.asyncio
async def test_unknown_outcomes_are_still_tracked_as_uncertain():
    trading, gateway, _, _, _, errors = _client()
    gateway.place_order = AsyncMock(side_effect=RequestRejectedError("Internal Server Error", status=500))
    with pytest.raises(RequestRejectedError):
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id="c1")
    assert "c1" in trading.uncertain and errors[-1]["kind"] == "order_submission_failed"


# --- pausing for exchange restrictions -----------------------------------------

def _refuse(gateway, error):
    gateway.place_order = AsyncMock(side_effect=error)


@pytest.mark.asyncio
async def test_post_only_mode_pauses_entries_and_honours_retry_after_for_exits():
    trading, gateway, now, _, _, _ = _client()
    _refuse(gateway, RequestRejectedError("post-only mode", status=503, restriction="post_only", retry_after=79))
    await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
    calls = gateway.place_order.await_count

    # Within Retry-After nothing is sent, entries or exits.
    paused = await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
    exit_ = await trading.create_order(PM, "yes", "sell", 10, yes_price=48)
    assert paused["error"] == exit_["error"] == "polymarket_paused_restricted_post_only"
    assert paused["not_submitted"] and gateway.place_order.await_count == calls

    now[0] += 80  # past Retry-After: both may go again
    gateway.responses.append({"ok": True, "order_id": "o1", "status": "matched", "making_amount": 0,
                              "taking_amount": 0, "trade_ids": []})
    gateway.place_order = AsyncMock(side_effect=lambda **order: gateway.responses.pop(0))
    assert "order" in await trading.create_order(PM, "yes", "sell", 10, yes_price=48)
    assert trading.stats["paused_restricted_post_only"] == 1


@pytest.mark.asyncio
async def test_without_retry_after_only_entries_wait_the_default():
    trading, gateway, now, _, _, _ = _client()
    _refuse(gateway, RequestRejectedError("Too Early", status=425))  # engine restarting
    await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
    assert (await trading.create_order(PM, "yes", "buy", 10, yes_price=48))["error"] == \
        "polymarket_paused_restricted_restarting"
    exit_ = await trading.create_order(PM, "yes", "sell", 10, yes_price=48)  # exits keep trying
    assert exit_["error"].startswith("polymarket_restricted_restarting") and gateway.place_order.await_count == 2
    now[0] += 10
    await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
    assert gateway.place_order.await_count == 3  # the default 10s pause is over


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [
    RequestRejectedError("not enough balance / allowance", status=400),  # account fault: the kill switch handles it
    RequestRejectedError("order timed out", status=500),  # a burst; resubmit at once
])
async def test_other_refusals_do_not_pause(error):
    trading, gateway, _, _, _, _ = _client()
    _refuse(gateway, error)
    await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
    await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
    assert gateway.place_order.await_count == 2


@pytest.mark.asyncio
async def test_a_shorter_restriction_never_shortens_a_longer_pause():
    trading, gateway, now, _, _, _ = _client()
    _refuse(gateway, RequestRejectedError("post-only mode", status=503, restriction="post_only"))
    await trading.create_order(PM, "yes", "sell", 10, yes_price=48)  # entries paused 120s by default
    _refuse(gateway, RateLimitError("slow", retry_after=1))
    await trading.create_order(PM, "yes", "sell", 10, yes_price=48)
    now[0] += 60
    assert (await trading.create_order(PM, "yes", "buy", 10, yes_price=48))["error"] ==         "polymarket_paused_restricted_post_only"  # still named for the longer pause
    _refuse(gateway, RateLimitError("slow", retry_after=0))  # no usable Retry-After: default only
    now[0] += 61
    await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
    assert gateway.place_order.await_count == 1
