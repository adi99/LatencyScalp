"""Incident confirmation is bounded and independent of suspended prices."""
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from tests.betfair_wire import FixtureFeed as BetfairOddsFeed
from src.betfair_odds.verifier import BetfairOddsVerifier
from src.pinnacle.sse import PinnoddsSSEClient
from src.matching.normalizer import PinnacleNormalizer


class Clock:
    now = 1000.0
    def __call__(self):
        return self.now


def setup(mode="delta"):
    clock = Clock()
    feed = BetfairOddsFeed(api_key="offline", ws_url="wss://unused", clock=clock, wall_clock=clock)
    feed._connected = True
    rows = [{"marketId": "WIN", "marketType": "MATCH_ODDS", "runnerId": i,
             "runner": name, "handicap": 0, "backOdds": 0, "layOdds": 0,
             "name": "Match Odds", "sortPriority": i,
             "backSize": 0, "laySize": 0}
            for i, name in enumerate(("Arsenal", "Chelsea", "The Draw"), 1)]
    event = {"team1": "Arsenal", "team2": "Chelsea", "sport": "soccer",
             "openTimestamp": "2026-10-02T12:00:00Z", "markets": rows, "inPlay": True}
    feed.apply_frame({"type": "snapshot", "liveMap": {"E": event}})
    def update(**fields):
        fields = {"marketId": "WIN", "status": "SUSPENDED", "suspendReason": "Goal",
                  "ts": clock() * 1000, "inPlay": True, **fields}
        if mode == "delta":
            feed.apply_frame({"type": "delta", "events": {"E": fields}})
        else:
            feed.apply_frame({"type": "update", "changed": {"E": {**event, **fields}}})
    pinnacle = {"id": "P", "sport_id": 1, "home": "Arsenal", "away": "Chelsea",
                "starts": event["openTimestamp"], "outcome_count": 3, "liveStatus": 1,
                "source": "pinnodds_sse_drop", "pinnodds_drop": {
                    "outcome": "Home", "period": 0, "from_price": 3, "to_price": 2,
                    "alerted": clock(), "received_at": clock()}}
    verifier = BetfairOddsVerifier(feed, wall_clock=clock)
    def verify(**kwargs):
        return verifier.verify(pinnacle, role="home", pinnacle_prob=.6,
                               ask_cents=40, bid_cents=39, **kwargs)
    return clock, feed, event, pinnacle, verifier, update, verify


@pytest.mark.parametrize("mode", ["delta", "full"])
def test_recent_suspension_confirms_drop_without_any_exchange_prices(mode):
    _, _, _, _, _, update, verify = setup(mode)
    update()
    result = verify()
    assert result.verified and result.reason == "verified_suspension"
    assert result.verification_kind == "incident"
    assert result.betfair_odds_prob is None and result.betfair_odds_edge is None
    assert result.suspension_reason == "Goal"


@pytest.mark.parametrize("mode", ["delta", "full"])
def test_repeated_status_and_null_resync_cannot_renew_incident(mode):
    clock, feed, _, pin, _, update, verify = setup(mode)
    update()
    clock.now += 4
    pin["pinnodds_drop"]["alerted"] = clock()
    update()
    update(ts=None)
    assert verify().reason == "suspension_expired"
    assert feed.feed_age_seconds("live") == 0


@pytest.mark.parametrize("failure", ["old_alert", "future_alert", "wrong_outcome", "price_rise",
                                      "missing_timestamp", "prematch", "nonlive", "operational", "disabled"])
def test_unrelated_or_invalid_drop_does_not_confirm(failure):
    clock, _, _, pin, verifier, update, verify = setup()
    update(suspendReason="Scout Unavailable" if failure == "operational" else "Goal",
           inPlay=False if failure == "nonlive" else True)
    drop = pin["pinnodds_drop"]
    if failure == "old_alert": drop["alerted"] -= 4
    if failure == "future_alert": drop["alerted"] += 1
    if failure == "wrong_outcome": drop["outcome"] = "Away"
    if failure == "price_rise": drop["to_price"] = 4
    if failure == "missing_timestamp": drop.pop("alerted")
    if failure == "prematch": pin["liveStatus"] = 0
    if failure == "disabled": verifier.suspension_confirmation = False
    assert not verify().verified


def test_snapshot_suspension_and_totals_suspension_do_not_confirm():
    _, feed, event, _, _, update, verify = setup()
    feed.apply_frame({"type": "snapshot", "liveMap": {"E": {
        **event, "status": "SUSPENDED", "marketId": "WIN", "ts": 1000000}}})
    assert not verify().verified
    feed.apply_frame({"type": "snapshot", "liveMap": {"E": event}})
    update(marketId="TOTAL")
    assert not verify().verified


def test_reopening_new_incident_and_identity_reset():
    clock, feed, event, pin, _, update, verify = setup()
    update()
    assert verify().verified
    update(status="OPEN", suspendReason=None)
    assert not verify().verified
    clock.now += 1
    pin["pinnodds_drop"]["alerted"] = clock()
    update()
    assert verify().verified
    feed.apply_frame({"type": "delta", "events": {"E": {
        "head": {**{k: v for k, v in event.items() if k != "markets"},
                 "openTimestamp": "2026-10-04T12:00:00Z"}}}})
    assert verify().reason == "no_betfair_odds_event"


def test_identical_head_and_heartbeats_do_not_renew_suspension():
    clock, feed, event, pin, _, update, verify = setup()
    update()
    clock.now += 4
    pin["pinnodds_drop"]["alerted"] = clock()
    update(head={k: v for k, v in event.items() if k != "markets"})
    assert verify().reason == "suspension_expired"


@pytest.mark.asyncio
async def test_soccer_alert_uses_selected_nvp_without_rest_or_other_prices(monkeypatch):
    monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: 1000.)
    client = PinnoddsSSEClient()
    client.session = SimpleNamespace(get=AsyncMock())
    client.running = client.connected = True
    calls = []
    client.on_odds_update(calls.append)
    await client._process_sse_data(json.dumps({
        "id": "P", "sport_id": 1, "home": "Arsenal", "away": "Chelsea",
        "starts": "2026-10-02T12:00:00Z", "period": 0, "sect": "Moneyline",
        "outcome": "Home", "from_price": 3, "to_price": 2,
        "alerted": 1000, "nvp": 2.1}))
    await __import__("asyncio").gather(*client.active_tasks)
    client.session.get.assert_not_awaited()
    assert len(calls) == 1
    message = client.get_latest_pipeline_event("P", max_age_seconds=3)
    normalized = await PinnacleNormalizer()._process_odds(message, "P")
    assert normalized["fair_home_prob"] == pytest.approx(1 / 2.1)
    assert normalized["fair_away_prob"] is None and normalized["fair_draw_prob"] is None
    assert normalized["is_three_way_market"] is True


@pytest.mark.asyncio
async def test_only_new_suspension_notifies_and_close_drains_callbacks():
    _, feed, _, _, _, update, _ = setup()
    callback = AsyncMock()
    feed.on_suspension(callback)
    update()
    await __import__("asyncio").gather(*feed._notification_tasks)
    callback.assert_awaited_once_with("live", "E", "WIN")
    update()
    update(ts=None)
    assert not feed._notification_tasks
    await feed.close()


@pytest.mark.parametrize("value", [0, -1, float("nan"), float("inf"), 31])
def test_suspension_window_is_bounded(value):
    with pytest.raises(ValueError):
        BetfairOddsVerifier(None, suspension_window_seconds=value)
