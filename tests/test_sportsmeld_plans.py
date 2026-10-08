"""The SportsMeld pricing plan is the only source of SportsMeld API limits."""

import importlib

import pytest

import config as config_module
from src.dashboard.preferences import Preferences
from src.matching.sportsmeld_plans import PLANS, describe_plans, plan_summary, resolve_plan
from tests.test_dashboard_polymarket import Vault

KEY = "sportsmeld_test_token"


# --- the plan table -----------------------------------------------------------------

def test_published_plans_carry_their_documented_limits():
    assert resolve_plan("bettor") == PLANS["bettor"]
    assert (PLANS["bettor"].requests_per_second, PLANS["bettor"].max_sources,
            PLANS["bettor"].max_events_per_source) == (3, 2, 50)
    assert (PLANS["scout"].requests_per_second, PLANS["scout"].max_sources,
            PLANS["scout"].max_events_per_source) == (15, 5, 500)
    assert resolve_plan(" Scout ") == PLANS["scout"]
    assert plan_summary(PLANS["scout"]) == (
        "Scout: 15 requests/second, 5 sources and 500 events per source per request")
    assert describe_plans()["custom"] is None and describe_plans()["bettor"]["max_sources"] == 2


def test_a_custom_plan_takes_the_limits_sportsmeld_assigned():
    plan = resolve_plan("custom", requests_per_second="40", max_sources="10", max_events_per_source="1000")
    assert (plan.name, plan.requests_per_second, plan.max_sources, plan.max_events_per_source) == (
        "Custom", 40.0, 10, 1000)


@pytest.mark.parametrize("plan,limits,message", [
    ("gold", {}, "plan must be one of"),
    (None, {}, "plan must be one of"),
    ("custom", {}, "needs requests per second"),
    ("custom", {"requests_per_second": "40", "max_sources": "1", "max_events_per_source": "10"}, "max sources"),
    ("custom", {"requests_per_second": "40", "max_sources": "2.5", "max_events_per_source": "10"}, "max sources"),
    ("custom", {"requests_per_second": "5000", "max_sources": "2", "max_events_per_source": "10"}, "requests per second"),
    ("custom", {"requests_per_second": "4", "max_sources": "2", "max_events_per_source": "99999"}, "max events"),
    ("custom", {"requests_per_second": "x", "max_sources": "2", "max_events_per_source": "10"}, "needs requests"),
])
def test_unusable_plans_are_refused(plan, limits, message):
    with pytest.raises(ValueError, match=message):
        resolve_plan(plan, **limits)


# --- the engine's configuration -----------------------------------------------------

def _reload(monkeypatch, **env):
    for name in ("SPORTSMELD_PLAN", "SPORTSMELD_CUSTOM_REQUESTS_PER_SECOND", "SPORTSMELD_CUSTOM_MAX_SOURCES",
                 "SPORTSMELD_CUSTOM_MAX_EVENTS_PER_SOURCE"):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return importlib.reload(config_module).Config


def test_the_engine_takes_every_limit_from_the_plan(monkeypatch):
    # Old per-limit settings are ignored: only the plan decides.
    monkeypatch.setenv("SPORTSMELD_REQUESTS_PER_SECOND", "99")
    monkeypatch.setenv("SPORTSMELD_MAX_EVENTS_PER_SOURCE", "9999")
    config = _reload(monkeypatch, SPORTSMELD_PLAN="scout")
    assert (config.SPORTSMELD_REQUESTS_PER_SECOND, config.SPORTSMELD_MAX_SOURCES_PER_REQUEST,
            config.SPORTSMELD_MAX_EVENTS_PER_SOURCE, config.SPORTSMELD_PLAN_ERROR) == (15, 5, 500, None)

    config = _reload(monkeypatch, SPORTSMELD_PLAN="custom", SPORTSMELD_CUSTOM_REQUESTS_PER_SECOND="40",
                     SPORTSMELD_CUSTOM_MAX_SOURCES="3", SPORTSMELD_CUSTOM_MAX_EVENTS_PER_SOURCE="200")
    assert (config.SPORTSMELD_REQUESTS_PER_SECOND, config.SPORTSMELD_MAX_SOURCES_PER_REQUEST,
            config.SPORTSMELD_MAX_EVENTS_PER_SOURCE) == (40, 3, 200)

    config = _reload(monkeypatch)
    assert config.SPORTSMELD_PLAN == "bettor" and config.SPORTSMELD_REQUESTS_PER_SECOND == 3


def test_an_unusable_plan_stops_the_engine_from_starting(monkeypatch, capsys):
    config = _reload(monkeypatch, SPORTSMELD_PLAN="custom")
    assert "A Custom SportsMeld plan needs requests per second" in config.validate()
    assert config.SPORTSMELD_REQUESTS_PER_SECOND == 3  # paced as Bettor until fixed
    config.print_config()
    assert "SportsMeld Plan: Bettor: 3 requests/second" in capsys.readouterr().out
    _reload(monkeypatch)


# --- the dashboard: the plan is chosen with the API key --------------------------------

def _store(tmp_path):
    return Preferences(tmp_path / "settings.json", vault=Vault())


def test_saving_the_sportsmeld_connection_needs_a_plan(tmp_path):
    store = _store(tmp_path)
    with pytest.raises(ValueError, match="Supply every field"):
        store.save_credential("sportsmeld", {"SPORTSMELD_API_KEY": KEY}, "")
    with pytest.raises(ValueError, match="Choose your SportsMeld plan"):
        store.save_credential("sportsmeld", {"SPORTSMELD_API_KEY": KEY, "SPORTSMELD_PLAN": "gold"}, "")
    saved = store.save_credential("sportsmeld", {"SPORTSMELD_API_KEY": KEY, "SPORTSMELD_PLAN": "scout"}, "")
    public = store.public()
    assert public["values"]["SPORTSMELD_PLAN"] == "scout"
    assert store.credential("sportsmeld") == {"SPORTSMELD_API_KEY": KEY}  # the plan is a setting, not a secret
    assert public["sportsmeld_plans"]["scout"]["requests_per_second"] == 15
    assert public["connections"]["sportsmeld"] == ["SPORTSMELD_API_KEY", "SPORTSMELD_PLAN"]


def test_a_custom_plan_needs_valid_limits_and_other_plans_clear_them(tmp_path):
    store = _store(tmp_path)
    custom = {"SPORTSMELD_API_KEY": KEY, "SPORTSMELD_PLAN": "custom"}
    with pytest.raises(ValueError, match="needs requests per second"):
        store.save_credential("sportsmeld", custom, "")
    with pytest.raises(ValueError, match="Custom SportsMeld max sources"):
        store.save_credential("sportsmeld", {**custom, "SPORTSMELD_CUSTOM_REQUESTS_PER_SECOND": "40",
                                             "SPORTSMELD_CUSTOM_MAX_SOURCES": "1",
                                             "SPORTSMELD_CUSTOM_MAX_EVENTS_PER_SOURCE": "100"}, "")
    with pytest.raises(ValueError, match="as numbers"):
        store.save_credential("sportsmeld", {**custom, "SPORTSMELD_CUSTOM_REQUESTS_PER_SECOND": "4" * 20}, "")
    saved = store.save_credential("sportsmeld", {**custom, "SPORTSMELD_CUSTOM_REQUESTS_PER_SECOND": " 40 ",
                                                 "SPORTSMELD_CUSTOM_MAX_SOURCES": "10",
                                                 "SPORTSMELD_CUSTOM_MAX_EVENTS_PER_SOURCE": "1000"}, "")
    assert store.public()["values"]["SPORTSMELD_CUSTOM_REQUESTS_PER_SECOND"] == "40"

    store.save_credential("sportsmeld", {"SPORTSMELD_API_KEY": KEY, "SPORTSMELD_PLAN": "bettor",
                                         "SPORTSMELD_CUSTOM_MAX_SOURCES": "10"}, saved["revision"])
    values = store.public()["values"]
    assert values["SPORTSMELD_PLAN"] == "bettor"
    assert values["SPORTSMELD_CUSTOM_MAX_SOURCES"] == values["SPORTSMELD_CUSTOM_REQUESTS_PER_SECOND"] == ""


def test_the_plan_defaults_from_the_environment(tmp_path, monkeypatch):
    monkeypatch.setenv("SPORTSMELD_PLAN", "Scout")
    assert _store(tmp_path).public()["values"]["SPORTSMELD_PLAN"] == "scout"
    monkeypatch.setenv("SPORTSMELD_PLAN", "gold")
    public = _store(tmp_path).public()
    assert public["values"]["SPORTSMELD_PLAN"] == "bettor" and "SPORTSMELD_PLAN" in public["environment_errors"]


@pytest.mark.asyncio
async def test_the_connection_test_checks_the_saved_plan(tmp_path, monkeypatch):
    from aiohttp.test_utils import TestClient, TestServer

    from src.dashboard import product
    from src.dashboard.server import create_app
    from tests.dashboard_session import login

    store = _store(tmp_path)
    store.save_credential("sportsmeld", {"SPORTSMELD_API_KEY": KEY, "SPORTSMELD_PLAN": "scout"}, "")
    seen = {}

    async def fake_probe(name, values):
        seen.update(name=name, values=values)
        return {"ok": True, "message": "checked"}

    monkeypatch.setattr(product, "probe", fake_probe)
    async with TestClient(TestServer(create_app(None, "login", preferences=store))) as client:
        await login(client, "login")
        response = await client.post("/api/connections/sportsmeld/test")
        assert (await response.json())["message"] == "checked"
    assert seen["values"]["SPORTSMELD_API_KEY"] == KEY
    assert seen["values"]["SPORTSMELD_PLAN"] == "scout"
    assert seen["values"]["SPORTSMELD_CUSTOM_MAX_SOURCES"] == ""
