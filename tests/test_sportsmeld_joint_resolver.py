"""One SportsMeld loop resolves Kalshi and Polymarket, one two-source request per venue."""

import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, Mock

import pytest

from src.matching.joint_resolver import JointEventResolver
from src.matching.sportsmeld_client import SportsMeldAuthError, SportsMeldError, SportsMeldRequestError
from src.matching.sportsmeld_matcher import MATCHED, NO_MATCH, PENDING, SportsMeldMatcher
from tests.sportsmeld_fakes import Clock, FakeSportsMeld, canon
from tests.test_sportsmeld_best_practices import START, Index, event, fixture

WINDOW = timedelta(hours=12).total_seconds()


class MultiSourceSportsMeld(FakeSportsMeld):
    """Answers ``match-events`` like SportsMeld, including its three-source behaviour.

    Rows are the same game when their teams are aliases and (if both carry
    timestamps) they start within 12 hours. With two sources a pair comes
    back ``matched``. With three or more, SportsMeld does not merge them into
    one cluster: a game in all of them comes back ``partial`` holding only
    the first two, and the rest is unmatched (seen against the live API).
    ``max_sources`` is the plan.
    """

    def __init__(self, max_sources=5):
        super().__init__()
        self.max_sources = max_sources

    async def match_events(self, sport, sources):
        self.event_calls.append({"sport": sport, "sources": sources})
        if self.event_error is not None:
            raise self.event_error
        if len(sources) > self.max_sources:
            raise SportsMeldRequestError(
                f"/api/match-events rejected the request (400): too many sources (max {self.max_sources})",
                detail=f"too many sources (max {self.max_sources})", status=400)
        anchor, others = sources[0], sources[1:]
        matched, partial = [], []
        for row in anchor["events"]:
            teams = {canon(row["left"]), canon(row["right"])}
            cluster = [{"source": anchor["name"], "id": row["id"]}]
            for source in others:
                for other in source["events"]:
                    close = "timestamp" not in row or "timestamp" not in other or (
                        abs(row["timestamp"] - other["timestamp"]) <= WINDOW)
                    if {canon(other["left"]), canon(other["right"])} == teams and close:
                        cluster.append({"source": source["name"], "id": other["id"]})
            if len(sources) > 2:
                cluster = cluster[:2]  # no three-way merge
            found = {entry["source"] for entry in cluster}
            if len(found) == len(sources):
                matched.append({"events": cluster})
            elif len(found) > 1:
                partial.append({"events": cluster, "sources_matched": sorted(found),
                                "sources_missing": sorted({s["name"] for s in sources} - found)})
        return {"sport": sport, "matched": matched, "partial": partial, "unmatched": {}}


KALSHI_GAME = fixture("KX-CHC-SD", "2026-09-30")
POLY_GAME = fixture("PMEV-chc-sd", "2026-09-30", names=("Chicago Cubs", "San Diego Padres"))
OTHER = event("2", home="Boston Red Sox", away="New York Yankees")
KALSHI_OTHER = fixture("KX-BOS-NYY", "2026-09-30", names=("Boston", "New York Y"))


def setup(kalshi_games, poly_games, *, max_sources=5):
    client = MultiSourceSportsMeld(max_sources)
    kalshi = SportsMeldMatcher(Index(kalshi_games), client, batch_interval_seconds=0, clock=Clock())
    poly = SportsMeldMatcher(Index(poly_games), client, batch_interval_seconds=0, clock=Clock(),
                             venue_source="polymarket", venue_label="Polymarket")
    resolver = JointEventResolver([kalshi, poly], batch_interval_seconds=0)
    return resolver, kalshi, poly, client


def sources_sent(client):
    return sorted([source["name"] for source in call["sources"]] for call in client.event_calls)


def queue(*matchers, events=(event(),)):
    for matcher in matchers:
        for data in events:
            assert matcher.lookup(data)[0] == PENDING


@pytest.mark.asyncio
async def test_each_venue_gets_its_own_two_source_request_for_a_game_on_both():
    resolver, kalshi, poly, client = setup([KALSHI_GAME], [POLY_GAME])
    queue(kalshi, poly)
    await resolver.resolve_pending_once()
    assert sources_sent(client) == [["pinnacle", "kalshi"], ["pinnacle", "polymarket"]]
    kalshi_state, kalshi_map = kalshi.lookup(event())
    poly_state, poly_map = poly.lookup(event())
    assert kalshi_state == poly_state == MATCHED
    assert kalshi_map.event_ticker == "KX-CHC-SD" and poly_map.event_ticker == "PMEV-chc-sd"
    # Each venue still checks its own sides: Polymarket lists the teams the other way round.
    assert poly_map.home_ticker == "PMEV-chc-sd-B" and kalshi_map.home_ticker == "KX-CHC-SD-B"


@pytest.mark.asyncio
async def test_a_three_source_request_would_lose_the_third_venue():
    # Why the resolver never sends one: SportsMeld leaves the third source unmatched.
    client = MultiSourceSportsMeld()
    response = await client.match_events("baseball", [
        {"name": "pinnacle", "events": [{"id": "1", "left": "San Diego Padres", "right": "Chicago Cubs"}]},
        {"name": "kalshi", "events": [{"id": "K", "left": "Chicago C", "right": "San Diego"}]},
        {"name": "polymarket", "events": [{"id": "P", "left": "Chicago Cubs", "right": "San Diego Padres"}]},
    ])
    assert response["matched"] == []
    assert [[row["source"] for row in cluster["events"]] for cluster in response["partial"]] == [["pinnacle", "kalshi"]]


@pytest.mark.asyncio
async def test_a_five_source_plan_still_sends_two_source_requests():
    resolver, kalshi, poly, client = setup([KALSHI_GAME, KALSHI_OTHER], [POLY_GAME], max_sources=5)
    queue(kalshi, poly, events=(event(), OTHER))
    await resolver.resolve_pending_once()
    assert all(len(call["sources"]) == 2 for call in client.event_calls)
    assert kalshi.lookup(event())[0] == poly.lookup(event())[0] == MATCHED
    assert kalshi.lookup(OTHER)[0] == MATCHED and poly.lookup(OTHER)[0] == NO_MATCH  # not on Polymarket


@pytest.mark.asyncio
async def test_a_venue_with_nothing_pending_is_left_out():
    resolver, kalshi, poly, client = setup([KALSHI_GAME], [POLY_GAME])
    queue(kalshi)
    await resolver.resolve_pending_once()
    assert sources_sent(client) == [["pinnacle", "kalshi"]]
    assert kalshi.lookup(event())[0] == MATCHED


@pytest.mark.asyncio
async def test_each_venue_chunks_its_own_games():
    many = [fixture(f"KX-{i:02d}", "2026-09-30", names=(f"Team {i}", f"Rival {i}")) for i in range(3)]
    resolver, kalshi, poly, client = setup(many + [KALSHI_GAME], [POLY_GAME])
    kalshi._max_events_per_source = poly._max_events_per_source = 2
    queue(kalshi, poly)
    await resolver.resolve_pending_once()
    # Kalshi has 4 games (2 chunks of 2), Polymarket 1.
    sizes = sorted((call["sources"][1]["name"], len(call["sources"][1]["events"])) for call in client.event_calls)
    assert sizes == [("kalshi", 2), ("kalshi", 2), ("polymarket", 1)]
    assert kalshi.lookup(event())[0] == poly.lookup(event())[0] == MATCHED


@pytest.mark.asyncio
async def test_a_too_large_slate_is_halved_for_the_venue_that_was_refused():
    resolver, kalshi, poly, client = setup([KALSHI_GAME], [POLY_GAME])
    kalshi._max_events_per_source, poly._max_events_per_source = 50, 8
    answer = client.match_events

    async def refuse_large_kalshi(sport, sources):
        if sources[1]["name"] == "kalshi" and kalshi._max_events_per_source == 50:
            raise SportsMeldRequestError("400: too many events per source",
                                         detail="too many events per source", status=400)
        return await answer(sport, sources)

    client.match_events = refuse_large_kalshi
    queue(kalshi, poly)
    await resolver.resolve_pending_once()
    assert (kalshi._max_events_per_source, poly._max_events_per_source) == (25, 8)
    assert kalshi.lookup(event())[0] == poly.lookup(event())[0] == MATCHED


@pytest.mark.asyncio
async def test_a_refused_request_rejects_both_groups_and_an_outage_keeps_them_queued():
    resolver, kalshi, poly, client = setup([KALSHI_GAME], [POLY_GAME])
    client.event_error = SportsMeldRequestError("400: Unsupported sport", detail="Unsupported sport")
    queue(kalshi, poly)
    await resolver.resolve_pending_once()
    assert kalshi.lookup(event())[0] == poly.lookup(event())[0] == NO_MATCH

    resolver, kalshi, poly, client = setup([KALSHI_GAME], [POLY_GAME])
    client.event_error = SportsMeldAuthError("401")
    queue(kalshi, poly)
    await resolver.resolve_pending_once()
    assert kalshi.is_pending("1") and poly.is_pending("1")
    assert kalshi.get_stats()["api_failures"] == poly.get_stats()["api_failures"] == 1
    assert resolver.get_stats()["consecutive_failures"] == 1


@pytest.mark.asyncio
async def test_the_resolver_runs_in_the_background_instead_of_the_matchers():
    resolver, kalshi, poly, _ = setup([KALSHI_GAME], [POLY_GAME])
    await kalshi.start()  # driven by the resolver: no task of its own
    assert kalshi._task is None
    queue(kalshi, poly)
    await resolver.start()
    await resolver.start()
    for _ in range(100):
        await asyncio.sleep(0.01)
        if kalshi.lookup(event())[0] == MATCHED and poly.lookup(event())[0] == MATCHED:
            break
    assert kalshi.lookup(event())[0] == poly.lookup(event())[0] == MATCHED
    await resolver.stop()
    await resolver.stop()


@pytest.mark.asyncio
async def test_failed_passes_back_off_and_retry(monkeypatch):
    resolver, kalshi, poly, client = setup([KALSHI_GAME], [POLY_GAME])
    client.event_error = SportsMeldError("down")
    sleeps = []
    real_sleep = asyncio.sleep

    async def sleep(delay):
        sleeps.append(delay)
        if len(sleeps) > 4:
            client.event_error = None
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", sleep)
    queue(kalshi, poly)
    await resolver.start()
    for _ in range(200):
        await real_sleep(0)
        if kalshi.lookup(event())[0] == MATCHED:
            break
    assert kalshi.lookup(event())[0] == MATCHED and 2.0 in sleeps  # backed off before retrying
    await resolver.stop()


@pytest.mark.asyncio
async def test_unexpected_errors_in_a_pass_are_contained():
    resolver, kalshi, poly, _ = setup([KALSHI_GAME], [POLY_GAME])
    resolver.resolve_pending_once = AsyncMock(side_effect=[RuntimeError("bug"), None])
    resolver._max_failure_backoff = 0.0  # retry at once in the test
    queue(kalshi)
    await resolver.start()
    for _ in range(50):
        await asyncio.sleep(0.01)
        if resolver.resolve_pending_once.await_count >= 2:
            break
    assert resolver.resolve_pending_once.await_count >= 2
    await resolver.stop()


def test_backoff_is_capped_and_a_resolver_needs_two_venues():
    resolver, *_ = setup([KALSHI_GAME], [POLY_GAME])
    resolver._consecutive_failures = 2
    assert resolver._failure_backoff() == 4.0
    resolver._consecutive_failures = 50
    assert resolver._failure_backoff() == 60.0
    resolver._max_failure_backoff = 1.0
    assert resolver._failure_backoff() == 1.0
    with pytest.raises(ValueError):
        JointEventResolver([Mock()])


# --- engine wiring ---------------------------------------------------------------------

def test_engine_resolves_both_venues_jointly_when_both_match(monkeypatch):
    import main
    from tests.test_main_polymarket_routing import _init

    monkeypatch.setattr(main.Config, "KALSHI_TRADING_ENABLED", True)
    bot, instances = _init(monkeypatch)
    resolver = bot.sportsmeld_resolver
    assert isinstance(resolver, JointEventResolver)
    assert resolver._matchers == [instances["MarketMappingPipeline"].matcher, bot.polymarket.matcher.sportsmeld]
    assert bot.polymarket.matcher.sportsmeld._driven

    monkeypatch.setattr(main.Config, "KALSHI_TRADING_ENABLED", False)
    bot, _ = _init(monkeypatch)
    assert bot.sportsmeld_resolver is None  # Polymarket only: its matcher runs alone


@pytest.mark.asyncio
async def test_run_starts_and_shutdown_stops_the_resolver(monkeypatch):
    import main
    from tests.test_main_orchestration import _bot

    bot = _bot()
    bot.sportsmeld_resolver = Mock(start=AsyncMock(), stop=AsyncMock())
    bot.load_kalshi_markets = AsyncMock()
    for name in ("_cache_cleanup_loop", "_stats_logging_loop", "_kill_switch_loop", "_restore_exit_monitor_state"):
        setattr(bot, name, AsyncMock())
    monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "standby")
    # Standby stays alive until shutdown is requested (covered by
    # test_a_standby_opens_no_drop_stream_and_spends_no_rest_budget); this
    # test exercises startup and cleanup, not that wait.
    bot._wait_for_shutdown = AsyncMock()
    await bot.run()
    bot.sportsmeld_resolver.start.assert_awaited_once()
    bot.sportsmeld_resolver.stop.assert_awaited_once()
