"""A venue game belongs to one Pinnacle event, even when Pinnodds lists the game twice.

Pinnodds lists some games under two event ids with identical prices (e.g. Nocerina
v Turris as 1637879409 and 1637879404). SportsMeld pairs only one copy per request,
and across requests both copies would map to the same venue game.
"""

from datetime import timedelta

import pytest

from src.matching.pipeline import MarketMappingPipeline, PipelineConfig
from src.matching.sportsmeld_matcher import (
    DUPLICATE_LISTING,
    MATCHED,
    NO_MATCH,
    PENDING,
    VENUE_GAME_TAKEN,
)
from tests.sportsmeld_fakes import FakeSportsMeld
from tests.test_sportsmeld_best_practices import event
from tests.test_sportsmeld_joint_resolver import KALSHI_GAME, POLY_GAME, queue, setup
from tests.test_sportsmeld_matcher import STARTS, make_matcher, normalized

FIRST, COPY = normalized("1"), normalized("9")  # same game, two Pinnodds ids


@pytest.mark.asyncio
async def test_two_listings_in_one_batch_send_one_row_and_the_copy_defers_to_it():
    matcher, client, _, _ = make_matcher()
    assert matcher.lookup(FIRST)[0] == matcher.lookup(COPY)[0] == PENDING

    await matcher.resolve_pending_once()

    [call] = client.event_calls
    assert [row["id"] for row in call["sources"][0]["events"]] == ["1"]
    assert matcher.lookup(FIRST)[0] == MATCHED
    assert matcher.lookup(COPY)[0] == NO_MATCH
    assert matcher.duplicate_of("9") == "1" and matcher.duplicate_of("1") is None
    assert matcher.get_stats()["rejections"] == {DUPLICATE_LISTING: 1}


@pytest.mark.asyncio
async def test_a_copy_seen_after_the_game_is_matched_is_rejected_without_a_request():
    matcher, client, _, _ = make_matcher()
    matcher.lookup(FIRST)
    await matcher.resolve_pending_once()
    calls = (len(client.event_calls), len(client.name_calls))

    assert matcher.lookup(COPY)[0] == PENDING
    await matcher.resolve_pending_once()

    assert (len(client.event_calls), len(client.name_calls)) == calls
    assert matcher.lookup(COPY)[0] == NO_MATCH and matcher.duplicate_of("9") == "1"


@pytest.mark.asyncio
async def test_a_copy_matched_in_a_later_batch_cannot_take_the_venue_game():
    # The holder was matched while the copy was being asked about: the accept-time check.
    matcher, client, _, _ = make_matcher()
    matcher.lookup(COPY)
    answer = client.match_events

    async def holder_matches_meanwhile(sport, sources):
        client.match_events = answer  # only the copy's request is intercepted
        response = await answer(sport, sources)
        matcher.lookup(FIRST)
        await matcher.resolve_events("baseball", "2026-09-30", [matcher.pending_events()[-1]])
        return response

    client.match_events = holder_matches_meanwhile
    await matcher.resolve_pending_once()

    assert matcher.lookup(FIRST)[0] == MATCHED
    assert matcher.lookup(COPY)[0] == NO_MATCH and matcher.duplicate_of("9") == "1"


@pytest.mark.asyncio
async def test_a_different_game_claiming_a_taken_venue_game_is_not_trusted():
    matcher, client, _, _ = make_matcher()
    matcher.lookup(FIRST)
    await matcher.resolve_pending_once()
    # Same teams, a start 30 minutes off: another game as far as Pinnacle is concerned.
    other = normalized("5", starts=STARTS + timedelta(minutes=30))

    matcher.lookup(other)
    await matcher.resolve_pending_once()

    assert matcher.lookup(other)[0] == NO_MATCH
    assert matcher.get_stats()["rejections"] == {VENUE_GAME_TAKEN: 1}
    assert matcher.duplicate_of("5") is None  # a conflict, not a duplicate
    assert matcher.lookup(FIRST)[0] == MATCHED


@pytest.mark.asyncio
async def test_the_copy_takes_over_once_the_holder_loses_its_mapping():
    matcher, _, _, clock = make_matcher(mapping_ttl_seconds=100)
    matcher.lookup(FIRST)
    matcher.lookup(COPY)
    await matcher.resolve_pending_once()
    assert matcher.duplicate_of("9") == "1"

    clock.advance(101)  # the holder's mapping expires; its listing has stopped updating
    await matcher.resolve_pending_once()

    assert matcher.duplicate_of("9") is None
    assert matcher.lookup(COPY)[0] == PENDING
    await matcher.resolve_pending_once()
    assert matcher.lookup(COPY)[0] == MATCHED


@pytest.mark.asyncio
async def test_a_copy_of_an_unmatched_game_is_not_held_forever():
    matcher, _, _, _ = make_matcher()
    boston, boston_copy = (normalized(i, home="Boston Red Sox", away="New York Yankees") for i in ("2", "8"))
    matcher.lookup(boston)
    matcher.lookup(boston_copy)
    await matcher.resolve_pending_once()

    assert matcher.lookup(boston)[0] == NO_MATCH
    # Its holder is neither matched nor queued, so the copy is answered on its own.
    assert matcher.lookup(boston_copy)[0] == PENDING


@pytest.mark.asyncio
async def test_both_venues_send_each_game_once_and_agree_on_the_holder():
    resolver, kalshi, poly, client = setup([KALSHI_GAME], [POLY_GAME])
    queue(kalshi, poly, events=(event("1"), event("9")))

    await resolver.resolve_pending_once()

    assert len(client.event_calls) == 2  # one per venue
    assert all([row["id"] for row in call["sources"][0]["events"]] == ["1"] for call in client.event_calls)
    assert kalshi.lookup(event("1"))[0] == poly.lookup(event("1"))[0] == MATCHED
    assert kalshi.duplicate_of("9") == poly.duplicate_of("9") == "1"


@pytest.mark.asyncio
async def test_the_pipeline_and_polymarket_report_duplicates():
    from tests.test_polymarket_observer import two_way
    from tests.test_polymarket_sportsmeld_matching import catalog_of, matcher_for
    from tests.test_polymarket_sportsmeld_matching import normalized as pm_event

    pm, _ = matcher_for(catalog_of([two_way()]))
    pm.match(pm_event(event_id="p1"))
    pm.match(pm_event(event_id="p9"))
    await pm.sportsmeld.resolve_pending_once()
    assert pm.match(pm_event(event_id="p9")) == (None, DUPLICATE_LISTING)
    assert pm.match(pm_event(event_id="p1"))[1] == MATCHED

    class Kalshi:
        async def get_markets(self, **kwargs):
            return {"markets": [], "cursor": None}

    pipeline = MarketMappingPipeline(Kalshi(), PipelineConfig(), sportsmeld_client=FakeSportsMeld())
    pipeline.matcher = pm.sportsmeld
    assert pipeline.duplicate_of({"id": "p9"}) == "p1"
    assert pipeline.duplicate_of({"id": "p1"}) is None
    assert pipeline.duplicate_of({}) is None
