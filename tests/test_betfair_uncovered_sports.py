"""Sports betfair-odds does not carry (rugby, volleyball) run on Pinnodds SSE and REST.

Enforce mode keeps blocking unconfirmed entries in the sports betfair-odds
does carry; for the others there is nothing to confirm against.
"""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import config
import main
from src.betfair_odds import covers_sport
from tests.test_main_orchestration import _bot
from tests.test_pinnacle_snapshot_bootstrap import client, drain, drop  # noqa: F401  (fixture)

RUGBY, VOLLEYBALL, BASKETBALL = 7, 14, 3


@pytest.mark.parametrize("sport,expected", [
    (1, True), (6, True), ("3", True),
    (RUGBY, False), (VOLLEYBALL, False), (None, False), ("KXNFL", False), (True, False),
])
def test_covers_sport(sport, expected):
    assert covers_sport(sport) is expected


# --- Pinnodds REST structure for uncovered sports -------------------------

def _betfair_client(client):
    """Betfair-configured feed: REST only for sports betfair-odds lacks."""
    client.rest_snapshots_enabled = False
    client.rest_snapshot_sport_ids = frozenset({RUGBY, VOLLEYBALL})
    client._outcome_count_provider = lambda _event: None   # betfair-odds has no data
    return client


@pytest.mark.asyncio
async def test_uncovered_sport_bootstraps_structure_from_pinnodds_rest(client):
    client = _betfair_client(client)
    await client._process_sse_data(json.dumps(drop(sport_id=RUGBY)))
    await drain(client)
    client.session.get.assert_awaited_once()
    assert client._event_books["123"]["outcome_count"] == 3   # from the REST snapshot
    assert client.get_stats()["rest_snapshot_sport_ids"] == [RUGBY, VOLLEYBALL]


@pytest.mark.asyncio
async def test_covered_sport_stays_off_pinnodds_rest(client):
    client = _betfair_client(client)
    await client._process_sse_data(json.dumps(drop(sport_id=BASKETBALL)))
    await drain(client)
    client.session.get.assert_not_awaited()
    assert not client._bootstrap_snapshot(drop(sport_id=BASKETBALL), refresh=True)
    assert await client._fetch_moneyline_snapshot("123") is None
    assert await client._load_snapshot_attempt("123") is False
    assert await client.get_fresh_pipeline_event("123", max_age_seconds=5) is None
    client.session.get.assert_not_awaited()


@pytest.mark.asyncio
async def test_rest_policy_follows_the_events_own_sport(client):
    client = _betfair_client(client)
    assert client._rest_snapshots_for(RUGBY) and client._rest_snapshots_for(VOLLEYBALL)
    assert not client._rest_snapshots_for(BASKETBALL) and not client._rest_snapshots_for(None)
    assert client._event_sport_id("missing") is None
    client._event_books["9"] = {"sport_id": VOLLEYBALL}
    assert client._event_sport_id("9") == VOLLEYBALL
    with pytest.raises(ValueError):          # the fake board only lists event 123...
        await client._fetch_moneyline_snapshot("9")
    client.session.get.assert_awaited_once()  # ...but REST was requested for volleyball
    client.rest_snapshots_enabled = True                               # no Betfair: every sport
    assert client._rest_snapshots_for(BASKETBALL)


# --- REST entry verification default -------------------------------------

def _config(mode, requested=None, plan="pro_sse"):
    enabled = config._rest_verification_enabled(requested, mode, plan)
    return type("TestConfig", (config.Config,), {
        "PINNODDS_PLAN": plan,
        "BETFAIR_ODDS_VERIFICATION_MODE": mode,
        "PINNODDS_REST_VERIFICATION_REQUESTED": requested,
        "PINNODDS_REST_VERIFICATION_ENABLED": enabled,
    })


@pytest.mark.parametrize("mode,requested,covered,expected", [
    ("enforce", None, True, False),     # betfair-odds confirms covered sports
    ("enforce", None, False, True),     # nothing to confirm against: Pinnodds REST instead
    ("enforce", "", False, True),
    ("enforce", "false", False, False), # explicit values apply to every sport
    ("enforce", "true", True, True),
    ("observe", None, True, True),
    ("off", None, False, True),
])
def test_rest_verification_covers_sports_betfair_odds_cannot(mode, requested, covered, expected):
    assert _config(mode, requested).pinnodds_rest_verification_for(covered) is expected


@pytest.mark.parametrize("mode", ["enforce", "observe", "off"])
@pytest.mark.parametrize("requested", [None, "", "true", "false"])
@pytest.mark.parametrize("covered", [True, False])
def test_rest_verification_is_never_used_on_the_stream_plan(mode, requested, covered):
    stream = _config(mode, requested, plan="stream")
    assert stream.PINNODDS_REST_VERIFICATION_ENABLED is False
    assert stream.pinnodds_rest_verification_for(covered) is False


# --- enforcement and refresh policy in the bot ---------------------------

@pytest.mark.parametrize("sport,expected", [
    (RUGBY, True), (str(VOLLEYBALL), True), (BASKETBALL, False),
    (None, False), ("KXRUGBY", False), (True, False),   # unknown never counts as uncovered
])
def test_only_a_known_uncovered_sport_is_exempt(sport, expected):
    assert main.LatencyBot._betfair_uncovered_sport(sport) is expected


@pytest.mark.parametrize("mode,sport,enforced", [
    ("enforce", BASKETBALL, True), ("enforce", None, True),
    ("enforce", RUGBY, False), ("enforce", VOLLEYBALL, False),
    ("observe", BASKETBALL, False), ("off", BASKETBALL, False),
])
def test_enforcement_applies_only_where_betfair_odds_can_confirm(monkeypatch, mode, sport, enforced):
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", mode)
    assert main.LatencyBot._betfair_enforced(sport) is enforced


@pytest.mark.parametrize("key,sport,allowed", [
    (None, BASKETBALL, True), (None, None, True),
    ("betfair", RUGBY, True), ("betfair", BASKETBALL, False), ("betfair", None, False),
])
def test_stale_refresh_policy(monkeypatch, key, sport, allowed):
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_API_KEY", key)
    assert main.LatencyBot._pinnodds_refresh_allowed(sport) is allowed


@pytest.mark.asyncio
async def test_uncovered_sport_refreshes_a_stale_signal_from_pinnodds_rest(monkeypatch):
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_API_KEY", "betfair")
    bot = _bot()
    bot.pinnodds_feed.get_latest_pipeline_event = Mock(return_value=None)
    bot.pinnodds_feed.get_fresh_pipeline_event = AsyncMock(return_value=None)
    opportunity = SimpleNamespace(ticker="HOME", execution={
        "pinnacle_event_id": "event", "team_code": "H", "risk_context": {"sport": str(RUGBY)}})
    assert await bot._resolve_fresh_pinnacle_price(opportunity, "yes") is None
    bot.pinnodds_feed.get_fresh_pipeline_event.assert_awaited_once()
