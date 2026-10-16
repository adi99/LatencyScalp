"""Row confirmations and market state cannot leak across markets."""
from copy import deepcopy

import pytest

from tests.betfair_wire import FixtureFeed
from tests.test_betfair_odds_verifier import _two_way, _event, _verify
from src.betfair_odds.verifier import BetfairOddsVerifier
from src.strategy.latency_report import build_latency_report


def setup():
    now = [1000.0]
    feed = FixtureFeed(api_key="offline", ws_url="wss://unused", clock=lambda: now[0], wall_clock=lambda: now[0])
    feed._connected = True
    rows = _two_way()
    event = _event("New York Yankees", "Boston Red Sox", rows)
    event["markets"] = list(event.pop("rows").values())
    feed.apply_frame({"type": "snapshot", "liveMap": {"E": event}})
    verifier = BetfairOddsVerifier(feed)
    def update(supplied, **fields):
        feed.apply_frame({"type": "delta", "events": {"E": {
            "rows": supplied, "ts": now[0] * 1000, **fields}}})
    return feed, now, rows, event, verifier, update


def test_size_update_confirms_rows_without_renewing_price_change():
    feed, now, rows, _, verifier, update = setup()
    assert feed.quote_age_seconds("live", "E", rows) is None
    for row in rows:
        row["backOdds"] += .001
    update(rows, inPlay=True, status="OPEN")
    now[0] += 6.1
    assert _verify(verifier).reason == "stale_quote"
    for row in rows:
        row["backSize"] += 10
    update(rows)
    result = _verify(verifier)
    assert result.verified and result.price_verified and not result.incident_supported
    assert result.quote_age_seconds == 0
    assert result.price_change_age_seconds == pytest.approx(6.1)
    assert result.observation_age_seconds == 0


def test_confirmation_requires_every_selected_row_and_snapshot_price_change_stays_unknown():
    feed, now, rows, _, verifier, update = setup()
    update(rows[:1])
    assert _verify(verifier).reason == "stale_quote"
    update(rows[1:])
    assert _verify(verifier).price_verified
    assert feed.price_change_age_seconds("live", "E", rows) is None
    now[0] += 6.1
    update([], marketId="1.1", inPlay=True)
    assert _verify(verifier).reason == "stale_quote"
    update(rows, ts=None)
    assert _verify(verifier).reason == "stale_quote"


@pytest.mark.parametrize("mode", ["delta", "full"])
def test_other_market_cannot_change_winner_play_state_or_confirmation(mode):
    feed, now, rows, event, verifier, update = setup()
    total = {**rows[0], "marketId": "TOTAL", "marketType": "OVER_UNDER_85"}
    update(rows, inPlay=False, status="OPEN")
    assert _verify(verifier).reason == "market_not_in_play"
    update([total], inPlay=True, status="OPEN")
    assert _verify(verifier).reason == "market_not_in_play"
    update(rows, inPlay=True)
    assert _verify(verifier).price_verified
    before = deepcopy(feed.events("live")["E"]["_market_source_times"]["1.1"])
    now[0] += 6.1
    total["backSize"] += 1
    if mode == "delta":
        update([total], inPlay=False, status="SUSPENDED")
    else:
        feed.apply_frame({"type": "update", "changed": {"E": {
            **event, "markets": rows + [total], "inPlay": False, "status": "SUSPENDED", "ts": now[0] * 1000}}})
    stored = feed.events("live")["E"]
    assert stored["_market_in_play"]["1.1"] is True
    assert stored["_market_in_play"]["TOTAL"] is False
    assert stored["_market_source_times"]["1.1"] == before
    assert _verify(verifier).reason == "stale_quote"
    update(rows)
    assert _verify(verifier).price_verified


def test_null_resync_cannot_erase_explicit_false_play_state():
    _, _, rows, _, verifier, update = setup()
    update(rows, inPlay=False)
    update(rows, inPlay=None, status=None, ts=None)
    assert _verify(verifier).reason == "market_not_in_play"


def test_ambiguous_full_retransmission_cannot_refresh_unrelated_market():
    feed, now, rows, event, verifier, update = setup()
    total = {**rows[0], "marketId": "TOTAL", "marketType": "OVER_UNDER_85"}
    update(rows)
    update([total])
    now[0] += 6.1
    feed.apply_frame({"type": "update", "changed": {"E": {
        **event, "markets": rows + [total], "ts": now[0] * 1000}}})
    assert _verify(verifier).reason == "stale_quote"
    feed.apply_frame({"type": "update", "changed": {"E": {
        **event, "markets": rows + [total], "marketId": "1.1", "ts": now[0] * 1000}}})
    assert _verify(verifier).price_verified


def test_incident_results_do_not_claim_price_confirmation():
    from tests.test_betfair_suspension_confirmation import setup as incident_setup
    _, _, _, _, _, update, verify = incident_setup()
    update()
    result = verify()
    assert result.incident_supported and not result.price_verified
    assert result.as_dict()["price_verified"] is False
    assert result.betfair_odds_prob is None and result.betfair_odds_edge is None


def test_reports_keep_incident_and_price_fill_outcomes_separate():
    signals = [{"signal_id": kind, "context": {
        "ticker": "TEST", "fair_probability": .6, "intended_quantity": 1,
        "betfair_odds_verification": {"verified": True, "verification_kind": kind}}}
        for kind in ("incident", "price")]
    events = [{"event_id": "fill", "signal_id": "incident", "client_order_id": "order",
               "stage": "fill_processed", "fill_id": "f1", "quantity": 1, "price_cents": 50,
               "observed": {}, "received": {}}]
    report = build_latency_report(signals, events)
    assert report["betfair_cohorts"]["incident"]["filled_orders"] == 1
    assert report["betfair_cohorts"]["price"]["filled_orders"] == 0
    assert report["betfair_cohorts"]["incident"]["signal_count"] == 1


def test_incident_uses_winner_play_state_even_after_other_market_update():
    from tests.test_betfair_suspension_confirmation import setup as incident_setup
    _, feed, event, _, _, update, verify = incident_setup()
    update()
    total = {**event["markets"][0], "marketId": "TOTAL", "marketType": "OVER_UNDER_25"}
    feed.apply_frame({"type": "delta", "events": {"E": {
        "rows": [total], "marketId": "TOTAL", "inPlay": False, "status": "OPEN", "ts": 1000000}}})
    assert verify().incident_supported


def test_snapshot_explicit_nonlive_market_rejects_ordinary_price_verification():
    feed, _, rows, event, verifier, update = setup()
    feed.apply_frame({"type": "snapshot", "liveMap": {"E": {**event, "inPlay": False}}})
    update(rows)
    assert _verify(verifier).reason == "market_not_in_play"
