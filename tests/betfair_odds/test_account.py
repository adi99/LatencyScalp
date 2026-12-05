"""betfair-odds.com plan detection from /betfair/v1/me."""

import json
import urllib.error

import pytest

import src.betfair_odds.account as account_module
from src.betfair_odds.account import classify_betfair_account, detect_betfair_plan, fetch_betfair_account

NOW_MS = 1_800_000_000_000


def _me(tier, *, active=True, ws_active=None, capabilities=None, expires_at=NOW_MS + 86_400_000):
    body = {"tier": tier, "active": active, "expires_at": expires_at}
    if ws_active is not None:
        body["ws_active"] = ws_active
    if capabilities is not None:
        body["capabilities"] = capabilities
    return body


@pytest.mark.parametrize("tier", ["trial_demo", "Trial Demo", "full_demo", "pro_ws_demo"])
def test_the_three_day_demo_is_pro_with_websocket(tier):
    plan = classify_betfair_account(_me(tier), now_ms=NOW_MS)
    assert plan.demo and plan.websocket and plan.usable
    assert "3-day Pro + WS demo" in plan.label


def test_a_demo_whose_add_on_is_reported_off_is_not_usable():
    plan = classify_betfair_account(_me("trial_demo", ws_active=False, capabilities=["rest_live"]), now_ms=NOW_MS)
    assert plan.demo and not plan.usable


@pytest.mark.parametrize("body,usable,reason", [
    (_me("scale", ws_active=True), True, "WebSocket access"),
    (_me("pro", capabilities=["rest_live", "ws_live"]), True, "WebSocket access"),
    (_me("pro", ws_active=False, capabilities=["rest_live"]), False, "no WebSocket access"),
    (_me("trial", capabilities=["rest_live"]), False, "no WebSocket access"),
    (_me(None, active=False), False, "no active betfair-odds subscription"),
    (_me("scale", ws_active=True, expires_at=NOW_MS - 1), False, "expired"),
    (_me("scale", ws_active=True, active=False), False, "not active"),
])
def test_plans_are_usable_only_with_an_active_tier_and_websocket(body, usable, reason):
    plan = classify_betfair_account(body, now_ms=NOW_MS)
    assert plan.usable is usable and reason in plan.reason


def test_a_malformed_answer_is_not_usable():
    assert not classify_betfair_account(["scale"], now_ms=NOW_MS).usable


def test_detect_returns_none_when_the_endpoint_cannot_be_read():
    def unreachable(*_, **__):
        raise urllib.error.URLError("down")

    assert detect_betfair_plan("https://betfair-odds.example", "key", fetch=unreachable) is None


def test_fetch_sends_the_key_and_a_named_user_agent(monkeypatch):
    seen = {}

    class _Reply:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return json.dumps(_me("scale", ws_active=True)).encode()

    def urlopen(request, timeout):
        seen["url"], seen["headers"] = request.full_url, dict(request.header_items())
        return _Reply()

    monkeypatch.setattr(account_module.urllib.request, "urlopen", urlopen)
    assert fetch_betfair_account("https://betfair-odds.example/", "key")["tier"] == "scale"
    assert seen["url"] == "https://betfair-odds.example/betfair/v1/me"
    assert seen["headers"]["X-api-key"] == "key"
    assert not seen["headers"]["User-agent"].startswith("Python-urllib")
