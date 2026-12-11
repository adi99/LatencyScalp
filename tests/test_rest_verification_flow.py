"""End-to-end: an alert's Pinnodds REST copy must price the same Kalshi market.

Before entering, the engine fetches the alerted event again from Pinnodds REST
(``PinnoddsSSEClient.verify_rest_event``) and turns that copy into a fair price
through the same pipeline as the alert (``MarketMappingPipeline.
get_fresh_fair_prob_for_ticker``). Since 9 Dec 2026 every such check on the
VPS failed without a log line, so these tests drive the real client, normalizer
and matcher with real-shaped payloads to show which step returns nothing.
"""
import pytest

from src.matching.sportsmeld_matcher import MATCHED
from tests.matching.pipeline_helpers import pipeline, ready  # noqa: F401  (fixtures)
from tests.pinnacle.sse_helpers import client, drop, event, response  # noqa: F401  (fixtures)

HOME_TICKER = "KXEPLGAME-26OCT12COVNEW-NEW"
# epl_game() expires 22:00 UTC, so Kalshi's estimated kick-off is 19:00 UTC.
STARTS = "2026-10-12T19:00:00Z"
TEAMS = dict(home="Newcastle United", away="Coventry City", starts=STARTS)


def soccer_alert(client):
    """The pipeline message the client builds from a soccer drop with a no-vig price."""
    message = client._drop_to_pipeline_message(drop(
        id=555, sport_id=1, league="England - Premier League", outcome="home",
        to_price=1.8, nvp=1.9, source_updated_at=1000.0, **TEAMS))
    assert message is not None, "the drop was not turned into a pipeline message"
    return message


def soccer_rest_event(**overrides):
    return event(event_id=555, sport_id=1, league="England - Premier League",
                 periods={"num_0": {"money_line": {"home": 1.9, "away": 4.2, "draw": 3.6}}},
                 **TEAMS, **overrides)


async def matched(pipeline, message):
    """Resolve the alert's game through the (fake) SportsMeld matcher."""
    await pipeline.process(message)
    await pipeline.matcher.resolve_pending_once()
    assignment = await pipeline.process(message)
    assert assignment is not None, "the alert itself did not match the Kalshi game"
    return assignment


@pytest.mark.asyncio
async def test_rest_copy_of_a_soccer_alert_prices_the_same_market(client, ready):
    alert = soccer_alert(client)
    await matched(ready, alert)

    client.session.get.return_value = response({"events": [soccer_rest_event()]})
    snapshot = await client.verify_rest_event(alert, timeout_seconds=1.0)

    # Step 1: the REST copy is fetched and validated.
    assert snapshot is not None, f"verify_rest_event failed: {client.last_snapshot_failure}"
    # Step 2 (main._verified_rest_snapshot.fresh): same structure as the alert.
    assert snapshot["outcome_count"] == alert["outcome_count"]
    assert snapshot.get("period", 0) == alert.get("period", 0)
    # Step 3 (main._fresh_fair_prob): the copy prices the alert's Kalshi market...
    fair = await ready.get_fresh_fair_prob_for_ticker(snapshot, HOME_TICKER)
    assert fair is not None and 0 < fair < 1
    # ...without the matcher dropping the alert's match.
    state, _ = ready.matcher.lookup((await ready.normalizer.normalize(alert)))
    assert state == MATCHED


def rest_event_as_pinnodds_sends_it(**overrides):
    """/kit/v1/details names the league ``league_name`` (https://pinnodds.com/docs, GET
    /kit/v1/markets example); drop alerts name it ``league``."""
    payload = event(**overrides)
    payload["league_name"] = payload.pop("league")
    return payload


@pytest.mark.asyncio
async def test_rest_copy_keeps_the_league_pinnodds_sends_as_league_name(client, ready):
    rest = rest_event_as_pinnodds_sends_it(
        event_id=777, sport_id=11, league="CS2 - CCT South America", home="DEN", away="paiN",
        starts="2026-12-09T22:00:00Z",
        periods={"num_0": {"money_line": {"home": 1.9, "away": 1.9, "draw": None}}})

    adapted = client._event_object_to_pipeline_message(rest, strict=True)

    # Without the league the esports title (CS2) is unknown, so the normalizer
    # drops the REST copy, and every esports entry check failed without a log
    # line (DEN vs paiN, 9-10 Dec: 20 of 20 candidates).
    assert adapted["league"] == "CS2 - CCT South America"
    normalized = await ready.normalizer.normalize(adapted)
    assert normalized is not None and normalized["sport"] == "esports_cs2"


@pytest.mark.asyncio
async def test_real_shaped_rest_copy_of_a_soccer_alert_prices_the_same_market(client, ready):
    alert = soccer_alert(client)
    await matched(ready, alert)
    client.session.get.return_value = response(
        {"events": [rest_event_as_pinnodds_sends_it(**{k: v for k, v in soccer_rest_event().items()
                                                       if k not in ("league",)}, league="England - Premier League")]})

    snapshot = await client.verify_rest_event(alert, timeout_seconds=1.0)

    assert snapshot is not None, f"verify_rest_event failed: {client.last_snapshot_failure}"
    assert await ready.get_fresh_fair_prob_for_ticker(snapshot, HOME_TICKER) is not None


def test_warmup_reads_the_esports_title_from_a_rest_board_row():
    from datetime import datetime, timezone
    from src.matching.warmup import fixture_identity
    row = {"event_id": 777, "home": "DEN", "away": "paiN", "league_name": "CS2 - CCT South America",
           "starts": "2026-12-09T22:00:00Z",
           "periods": {"num_0": {"money_line": {"home": 1.9, "away": 1.9, "draw": None}}}}
    identity = fixture_identity(row, 11, datetime(2026, 12, 9, 21, 0, tzinfo=timezone.utc))
    assert identity is not None and identity["sport"] == "esports_cs2"
