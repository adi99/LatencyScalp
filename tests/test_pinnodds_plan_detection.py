"""The Pinnodds plan is read from the key's account (/panel/api/me) at engine start."""

import json
import urllib.error

import pytest

import config
import main
from src.pinnacle import account as account_module
from src.pinnacle.account import classify_account, detect_plan, fetch_account

NOW_MS = 1_800_000_000_000
STREAM_CAPS = {"perMin": 20, "perHour": 100, "perDay": 100}


def _account(plan_id=None, label=None, limits=None, sse=None, expires=None, status="active"):
    plan = {"id": plan_id, "label": label, "limits": limits or {}}
    if sse is not None:
        plan["features"] = {"sse": sse}
    return {"plan": plan, "status": status, "plan_expires_at": expires}


# --- classification -----------------------------------------------------------------------------


@pytest.mark.parametrize("account,plan,sse", [
    # The REST limits the server enforces decide the plan.
    (_account("stream_30d", "Stream", STREAM_CAPS), "stream", True),
    (_account("pro_sse_30d", "Pro + SSE", {"perSec": 10}), "pro_sse", True),
    (_account("scale_90d", "Scale", {"perSecond": 30}), "scale", True),
    (_account("x", "Mystery", {"perSec": 10}, sse=True), "pro_sse", True),
    (_account("x", "Mystery", STREAM_CAPS, sse=True), "stream", True),
    # Without limits, the plan id decides.
    (_account("scale"), "scale", True),
    (_account("Pro+SSE"), "pro_sse", True),
    (_account("stream_180d"), "stream", True),
    (_account("full_demo"), "pro_sse", True),
    # Plans without the drop stream.
    (_account("trial", "Trial", STREAM_CAPS), None, False),
    (_account("pro_30d", "Pro", {"perSec": 10}, sse=False), None, False),
    (_account("stream_30d", "Stream", STREAM_CAPS, sse=False), None, False),  # features win
    # A "pro..." id alone is not proof the stream is missing (Pro + SSE ids are undocumented).
    (_account("pro_30d", "Pro"), None, None),
    # Cannot be told.
    (_account("mystery"), None, None),
    (_account(), None, None),
])
def test_plans_map_onto_the_bots_plan_names(account, plan, sse):
    detection = classify_account(account, now_ms=NOW_MS)
    assert (detection.plan, detection.sse) == (plan, sse)
    assert detection.usable is (plan is not None and sse is True)


@pytest.mark.parametrize("account", [
    _account("stream_30d", limits=STREAM_CAPS, expires=NOW_MS - 1),
    _account("stream_30d", limits=STREAM_CAPS, status="expired"),
])
def test_an_expired_plan_is_not_usable(account):
    detection = classify_account(account, now_ms=NOW_MS)
    assert detection.expired and not detection.usable


def test_future_expiry_and_missing_expiry_are_fine():
    assert classify_account(_account("stream", expires=NOW_MS + 1), now_ms=NOW_MS).usable
    assert classify_account(_account("stream", expires=None), now_ms=NOW_MS).usable


@pytest.mark.parametrize("body", [None, [], "x", {}, {"plan": "stream"}])
def test_a_malformed_account_cannot_be_told(body):
    detection = classify_account(body, now_ms=NOW_MS)
    assert detection.plan is None and not detection.usable


def test_detect_plan_returns_none_when_the_account_cannot_be_read():
    def unreachable(*_, **__):
        raise urllib.error.URLError("down")

    assert detect_plan("https://pinnodds.example", "key", fetch=unreachable) is None
    assert detect_plan("https://pinnodds.example", "key",
                       fetch=lambda *_, **__: _account("scale")).plan == "scale"


def test_fetch_account_sends_the_key_and_parses_json(monkeypatch):
    seen = {}

    class _Reply:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return json.dumps(_account("stream_30d")).encode()

    def urlopen(request, timeout):
        seen["url"], seen["headers"], seen["timeout"] = request.full_url, dict(request.header_items()), timeout
        return _Reply()

    monkeypatch.setattr(account_module.urllib.request, "urlopen", urlopen)
    assert fetch_account("https://pinnodds.example/", "key", timeout_seconds=3)["plan"]["id"] == "stream_30d"
    assert seen["url"] == "https://pinnodds.example/panel/api/me" and seen["timeout"] == 3
    assert seen["headers"]["X-api-key"] == "key"
    # Cloudflare in front of pinnodds.com refuses urllib's default User-Agent.
    assert not seen["headers"]["User-agent"].startswith("Python-urllib")


# --- applying it to the configuration -----------------------------------------------------------


def _config(plan="stream", requested_rest=None):
    return type("TestConfig", (config.Config,), {
        "PINNODDS_PLAN": plan, "PINNODDS_PLAN_SOURCE": "configured",
        "PINNODDS_REST_VERIFICATION_REQUESTED": requested_rest,
        "BETFAIR_ODDS_VERIFICATION_MODE": "off",
        "PINNODDS_REST_VERIFICATION_ENABLED": config._rest_verification_enabled(requested_rest, plan),
    })


def test_a_detected_plan_replaces_the_configured_one(monkeypatch):
    monkeypatch.delenv("PINNODDS_PLAN", raising=False)
    cls = _config("stream")
    assert not cls.PINNODDS_REST_VERIFICATION_ENABLED
    detection = classify_account(_account("scale", limits={"perSec": 30}))
    assert cls.apply_pinnodds_plan_detection(detection) == ([], [])  # the default was not chosen
    assert (cls.PINNODDS_PLAN, cls.PINNODDS_PLAN_SOURCE) == ("scale", "detected")
    assert cls.PINNODDS_REST_VERIFICATION_ENABLED  # REST verification follows the plan


def test_an_explicit_plan_that_disagrees_is_overridden_with_a_warning(monkeypatch):
    monkeypatch.setenv("PINNODDS_PLAN", "scale")
    cls = _config("scale")
    detection = classify_account(_account("stream_30d", "Stream", STREAM_CAPS))
    errors, warnings = cls.apply_pinnodds_plan_detection(detection)
    assert not errors and cls.PINNODDS_PLAN == "stream"
    assert warnings and "PINNODDS_PLAN=scale does not match the key's plan Stream" in warnings[0]
    assert not cls.PINNODDS_REST_VERIFICATION_ENABLED


@pytest.mark.parametrize("account,message", [
    (_account("trial", "Trial", STREAM_CAPS), "does not include the SSE drop stream"),
    (_account("stream_30d", "Stream", STREAM_CAPS, expires=1), "has expired"),
])
def test_a_plan_the_bot_cannot_run_on_is_an_error(account, message):
    cls = _config("stream")
    errors, _ = cls.apply_pinnodds_plan_detection(classify_account(account))
    assert len(errors) == 1 and message in errors[0]
    assert cls.PINNODDS_PLAN_SOURCE == "configured"


@pytest.mark.parametrize("detection", [None, classify_account(_account("mystery"))])
def test_an_unreadable_or_unknown_plan_falls_back_to_the_setting(detection):
    cls = _config("pro_sse")
    errors, warnings = cls.apply_pinnodds_plan_detection(detection)
    assert not errors and warnings and "using PINNODDS_PLAN=pro_sse" in warnings[0]
    assert (cls.PINNODDS_PLAN, cls.PINNODDS_PLAN_SOURCE) == ("pro_sse", "configured")


# --- the engine ---------------------------------------------------------------------------------


@pytest.fixture
def engine(monkeypatch):
    from tests.main.startup_helpers import _replace_components
    _replace_components(monkeypatch)
    monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
    monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
    monkeypatch.setattr(main.Config, "OPERATING_MODE", "shadow")
    monkeypatch.setattr(main.Config, "PINNODDS_API_KEY", "key")
    monkeypatch.setattr(main.Config, "PINNODDS_PLAN", "stream")
    monkeypatch.setattr(main.Config, "PINNODDS_PLAN_SOURCE", "configured")
    monkeypatch.setattr(main.Config, "PINNODDS_PLAN_DETECTION", True)
    monkeypatch.setattr(main.Config, "PINNODDS_REST_VERIFICATION_ENABLED", False)
    return monkeypatch


def test_engine_reads_the_plan_before_building_the_rest_budget(engine):
    calls = []

    def detect(base_url, api_key):
        calls.append((base_url, api_key))
        return classify_account(_account("scale", limits={"perSec": 30}))

    engine.setattr(main, "detect_plan", detect)
    bot = main.LatencyBot()
    assert calls == [("https://pinnodds.com", "key")]
    assert main.Config.PINNODDS_PLAN == "scale"
    assert bot.pinnodds_rest_budget.plan.name == "Scale"


def test_engine_logs_a_plan_mismatch_warning(engine, caplog):
    engine.setenv("PINNODDS_PLAN", "scale")
    engine.setattr(main.Config, "PINNODDS_PLAN", "scale")
    engine.setattr(main, "detect_plan", lambda *_: classify_account(_account("stream_30d", "Stream", STREAM_CAPS)))
    main.LatencyBot()
    assert "PINNODDS_PLAN=scale does not match the key's plan Stream" in caplog.text


def test_engine_refuses_a_plan_without_the_stream(engine):
    engine.setattr(main, "detect_plan", lambda *_: classify_account(_account("trial", "Trial", STREAM_CAPS)))
    with pytest.raises(SystemExit):
        main.LatencyBot()


@pytest.mark.parametrize("setting,value", [("PINNODDS_PLAN_DETECTION", False), ("OPERATING_MODE", "replay"),
                                           ("PINNODDS_API_KEY", "")])
def test_engine_skips_detection_when_disabled_replaying_or_without_a_key(engine, setting, value):
    engine.setattr(main.Config, setting, value)
    engine.setattr(main, "detect_plan", lambda *_: pytest.fail("detection must not run"))
    main.LatencyBot()
    assert main.Config.PINNODDS_PLAN_SOURCE == "configured"


@pytest.mark.parametrize("plan_id", ["trial_demo", "full_demo", "demo"])
def test_the_three_day_demo_is_pro_sse_even_without_limits(plan_id):
    body = {"plan": {"id": plan_id, "label": "Trial · 3-day full demo"}, "status": "active",
            "plan_expires_at": NOW_MS + 86_400_000}
    detection = classify_account(body, now_ms=NOW_MS)
    assert detection.plan == "pro_sse" and detection.sse is True and detection.usable


def test_the_free_trial_still_lacks_the_stream():
    body = {"plan": {"id": "trial", "label": "Trial"}, "status": "active"}
    assert classify_account(body, now_ms=NOW_MS).sse is False
