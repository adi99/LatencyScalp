"""Polymarket games are matched to Pinnacle events by SportsMeld, with no local fallback."""

import asyncio
import dataclasses
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from src.matching.sportsmeld_client import SportsMeldError
from src.polymarket_venue.catalog import (
    LEAGUE_SPORTS, SPORT_TAG_SLUGS, PolymarketCatalog, league_sports, parse_games,
)
from src.polymarket_venue.matcher import EVENT_PREFIX, PolymarketFixtureIndex, PolymarketMatcher
from tests.sportsmeld_fakes import Clock, FakeSportsMeld
from tests.polymarket_venue.observer_helpers import SOCCER, FakeResponse, two_way

START = datetime(2026, 10, 11, 23, 0, tzinfo=timezone.utc)  # 19:00 ET on 2026-10-11


def normalized(home="Dallas Mavericks", away="Houston Rockets", *, event_id="p1", sport="basketball",
               date="2026-10-11", three_way=False, **extra):
    return {"event_id": event_id, "sport": sport, "game_date_et": date, "starts_utc": START,
            "home_name_original": home, "away_name_original": away, "is_three_way_market": three_way,
            "fair_home_prob": 0.6, "fair_away_prob": 0.4, **extra}


def catalog_of(markets, sport="basketball"):
    catalog = PolymarketCatalog()
    catalog.load([dataclasses.replace(game, sport=sport) for game in parse_games(markets)])
    return catalog


def matcher_for(catalog, client=None):
    client = client or FakeSportsMeld()
    return PolymarketMatcher(catalog, client, batch_interval_seconds=0, clock=Clock()), client


async def resolved(matcher, event):
    """First alert queues the event; one background pass resolves it; the next alert gets it."""
    assert matcher.match(event) == (None, "pending")
    await matcher.sportsmeld.resolve_pending_once()
    return matcher.match(event)


# --- matching through SportsMeld --------------------------------------------------------

@pytest.mark.asyncio
async def test_sportsmeld_matches_the_game_and_assigns_each_teams_outcome():
    # Polymarket lists the away team first; SportsMeld's name matching assigns the roles.
    matcher, client = matcher_for(catalog_of([two_way(teams=("Rockets", "Mavericks"), tokens=("t-hou", "t-mav"))]))
    match, reason = await resolved(matcher, normalized())
    assert reason == "matched"
    assert match.game.event_id == "e1"
    assert match.outcomes["home"].asset_id == "t-mav" and match.outcomes["away"].asset_id == "t-hou"
    sources = client.event_calls[0]["sources"]
    assert [source["name"] for source in sources] == ["pinnacle", "polymarket"]
    assert sources[1]["events"] == [{"id": EVENT_PREFIX + "e1", "left": "Rockets", "right": "Mavericks",
                                     "timestamp": int(START.timestamp())}]
    assert client.event_calls[0]["sport"] == "basketball"
    assert {call["reference"] for call in client.name_calls} == {"Dallas Mavericks", "Houston Rockets"}


@pytest.mark.asyncio
async def test_three_way_games_include_the_draw():
    matcher, _ = matcher_for(catalog_of(SOCCER, sport="soccer"))
    match, reason = await resolved(matcher, normalized("Pacific FC", "Forge FC Hamilton", sport="soccer",
                                                       three_way=True))
    assert reason == "matched"
    assert {role: outcome.asset_id for role, outcome in match.outcomes.items()} == {
        "home": "t-pac", "away": "t-for", "draw": "t-draw"}


@pytest.mark.asyncio
@pytest.mark.parametrize("markets,sport,event", [
    ([two_way()], "basketball", normalized("Boston Celtics", "Miami Heat")),   # SportsMeld: no match
    ([two_way()], None, normalized()),                                         # league sport unknown
    ([two_way()], "basketball", normalized(sport="ice_hockey")),               # another sport
    ([two_way()], "basketball", normalized(date="2026-10-12", starts_utc=START + timedelta(days=1))),  # a day apart
    ([two_way()], "basketball", normalized(three_way=True)),                   # draw vs no draw
])
async def test_doubtful_or_missing_games_are_not_matched(markets, sport, event):
    matcher, _ = matcher_for(catalog_of(markets, sport=sport))
    assert await resolved(matcher, event) == (None, "no_match")


@pytest.mark.asyncio
async def test_there_is_no_fallback_while_sportsmeld_is_down():
    client = FakeSportsMeld()
    client.event_error = SportsMeldError("unavailable")
    matcher, _ = matcher_for(catalog_of([two_way()]), client)
    assert matcher.match(normalized()) == (None, "pending")
    await matcher.sportsmeld.resolve_pending_once()
    assert matcher.match(normalized()) == (None, "pending")  # still queued, nothing matched locally
    assert matcher.get_stats()["api_failures"] == 1


def test_events_wait_for_the_catalog_and_need_their_identity():
    matcher, _ = matcher_for(PolymarketCatalog())
    assert matcher.match(normalized()) == (None, "catalog_not_ready")
    matcher.catalog.load([])
    assert matcher.match({**normalized(), "game_date_et": None}) == (None, "incomplete_event")
    assert matcher.match({k: v for k, v in normalized().items() if k != "sport"}) == (None, "incomplete_event")


@pytest.mark.asyncio
async def test_a_catalog_refresh_rebuilds_fixtures_and_revalidates_mappings():
    catalog = catalog_of([two_way()])
    matcher, _ = matcher_for(catalog)
    assert (await resolved(matcher, normalized()))[1] == "matched"
    catalog.load([])  # the game left the catalog
    assert matcher.fixtures.get_fixtures("basketball", "2026-10-11") == []
    assert matcher.match(normalized()) == (None, "pending")


@pytest.mark.asyncio
async def test_a_mapping_whose_game_vanished_is_not_served():
    matcher, _ = matcher_for(catalog_of([two_way()]))
    assert (await resolved(matcher, normalized()))[1] == "matched"
    matcher.fixtures._games.clear()
    assert matcher.match(normalized()) == (None, "no_match")


@pytest.mark.asyncio
async def test_the_background_task_starts_and_stops():
    matcher, _ = matcher_for(catalog_of([two_way()]))
    await matcher.start()
    matcher.match(normalized())
    for _ in range(100):
        await asyncio.sleep(0.01)
        if matcher.match(normalized())[1] == "matched":
            break
    assert matcher.match(normalized())[1] == "matched"
    await matcher.stop()
    assert matcher.get_stats()["mapped_events"] == 1


# --- fixtures -----------------------------------------------------------------------

def test_fixtures_use_eastern_dates_and_skip_unclassified_games():
    late = two_way("late", start="2026-10-12 02:00:00+00")  # 22:00 ET the day before
    games = parse_games([two_way(), late, two_way("nosport")])
    catalog = PolymarketCatalog()
    catalog.load([dataclasses.replace(g, sport=None if g.event_id == "nosport" else "basketball") for g in games])
    index = PolymarketFixtureIndex(catalog)
    index.rebuild()
    fixtures = index.get_fixtures("basketball", "2026-10-11")
    assert sorted(f.event_ticker for f in fixtures) == [EVENT_PREFIX + "e1", EVENT_PREFIX + "late"]
    fixture = next(f for f in fixtures if f.event_ticker == EVENT_PREFIX + "e1")
    assert fixture.outcomes == (("Mavericks", "PM-t-mav"), ("Rockets", "PM-t-hou"))
    assert fixture.tie_ticker is None and fixture.start_time_exact
    assert "PM-t-mav" in index.market_metadata
    assert index.game(EVENT_PREFIX + "nosport") is None


def test_a_matcher_built_on_a_loaded_catalog_has_its_fixtures():
    matcher, _ = matcher_for(catalog_of([two_way()]))
    assert matcher.fixtures.get_fixtures("basketball", "2026-10-11")


# --- league -> sport -----------------------------------------------------------------

TAGS = {"100350": "soccer", "28": "basketball", "745": "basketball", "864": "tennis"}


@pytest.mark.parametrize("league,sport", [
    ({"sport": "epl", "series": "1", "tags": "1,82,306,100639,100350"}, "soccer"),       # sport tag
    ({"sport": "nba", "series": "2", "tags": "1,745,100639"}, "basketball"),             # league tag
    ({"sport": "atp", "series": "3", "tags": "1,864,100639,101232"}, "tennis"),
    ({"sport": "cbb", "series": "4", "tags": "1,100639"}, "basketball"),                 # override
    ({"sport": "cricipl", "series": "5", "tags": "1,517"}, None),                        # not a SportsMeld sport
    ({"sport": "mixed", "series": "6", "tags": "28,100350"}, None),                      # conflicting: skipped
    ({"sport": "noseries", "tags": "100350"}, None),
])
def test_leagues_are_classified_by_their_tags(league, sport):
    assert league_sports([league], TAGS).get(str(league.get("series"))) == sport


def test_classification_tables_cover_the_sportsmeld_sports():
    sports = {"soccer", "tennis", "basketball", "ice_hockey", "american_football", "baseball", "rugby", "volleyball"}
    assert set(SPORT_TAG_SLUGS.values()) == sports
    assert set(LEAGUE_SPORTS.values()) <= sports


def _gamma(markets, leagues, tags, *, sports_error=None):
    def get(url, params=None):
        if url.endswith("/markets/keyset"):
            return FakeResponse({"markets": markets, "next_cursor": None})
        if "/tags/slug/" in url:
            slug = url.rsplit("/", 1)[1]
            if slug not in tags:
                raise RuntimeError("tag lookup failed")
            return FakeResponse(tags[slug])
        if sports_error:
            raise sports_error
        return FakeResponse(leagues)
    return SimpleNamespace(get=Mock(side_effect=get), close=AsyncMock())


@pytest.mark.asyncio
async def test_catalog_refresh_gives_each_game_its_league_sport():
    nba = two_way(events=[{"id": "e1", "title": "Mavericks vs. Rockets", "series": [{"id": "10345"}]}])
    tags = {slug: {"id": f"tag-{slug}"} for slug in SPORT_TAG_SLUGS}
    del tags["rugby"]  # one lookup fails: retried on the next refresh
    tags["nba"] = {"id": "745"}
    session = _gamma([nba], [{"sport": "nba", "series": "10345", "tags": "1,745,100639"}], tags)
    catalog = PolymarketCatalog(session=session)
    seen = []
    catalog.on_refresh(lambda: seen.append(len(catalog.games)))
    catalog.on_refresh(Mock(side_effect=RuntimeError("listener")))  # a failing listener is logged
    await catalog.refresh()
    assert [(game.event_id, game.series_id, game.sport) for game in catalog.games] == [("e1", "10345", "basketball")]
    assert catalog.league_sport == {"10345": "basketball"} and seen == [1]
    assert "rugby" not in catalog._tag_ids
    tag_calls = sum("/tags/slug/" in call.args[0] for call in session.get.call_args_list)

    await catalog.refresh()  # resolved tags are cached; only the failed one is retried
    assert sum("/tags/slug/" in call.args[0] for call in session.get.call_args_list) == tag_calls + 1


@pytest.mark.asyncio
async def test_a_failed_league_read_keeps_the_last_classification():
    nba = two_way(events=[{"id": "e1", "title": "x", "series": [{"id": "10345"}]}])
    catalog = PolymarketCatalog(session=_gamma([nba], [], {}, sports_error=RuntimeError("gamma down")))
    catalog.league_sport = {"10345": "basketball"}
    await catalog.refresh()
    assert catalog.games[0].sport == "basketball"
    catalog._session = _gamma([nba], {"not": "a list"}, {})
    await catalog.refresh()
    assert catalog.league_sport == {} and catalog.games[0].sport is None
