"""Joint SportsMeld resolution across venues."""
import asyncio
from datetime import timedelta
from unittest.mock import AsyncMock, Mock

import pytest

from src.matching.joint_resolver import JointEventResolver
from src.matching.sportsmeld_client import SportsMeldAuthError, SportsMeldError, SportsMeldRequestError
from src.matching.sportsmeld_matcher import (
    MATCHED,
    NO_MATCH,
    PENDING,
    PendingEvent,
    gather_all,
    plan_limit_exceeded,
)
from tests.sportsmeld_fakes import epl_game, mlb_game
from tests.main.orchestration_helpers import _bot
from tests.matching.sportsmeld_client_helpers import START, event, fixture
from tests.matching.sportsmeld_matcher_helpers import make_matcher, normalized
from tests.matching.joint_resolver_helpers import (
    KALSHI_GAME,
    KALSHI_OTHER,
    MultiSourceSportsMeld,
    OTHER,
    POLY_GAME,
    queue,
    setup,
)


def sources_sent(client):
    return sorted([source["name"] for source in call["sources"]] for call in client.event_calls)


class TestSportsmeldJointResolver:
    """One SportsMeld loop resolves Kalshi and Polymarket, one two-source request per venue."""

    @pytest.mark.asyncio
    async def test_each_venue_gets_its_own_two_source_request_for_a_game_on_both(self):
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
    async def test_a_three_source_request_would_lose_the_third_venue(self):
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
    async def test_a_five_source_plan_still_sends_two_source_requests(self):
        resolver, kalshi, poly, client = setup([KALSHI_GAME, KALSHI_OTHER], [POLY_GAME], max_sources=5)
        queue(kalshi, poly, events=(event(), OTHER))
        await resolver.resolve_pending_once()
        assert all(len(call["sources"]) == 2 for call in client.event_calls)
        assert kalshi.lookup(event())[0] == poly.lookup(event())[0] == MATCHED
        assert kalshi.lookup(OTHER)[0] == MATCHED and poly.lookup(OTHER)[0] == NO_MATCH  # not on Polymarket

    @pytest.mark.asyncio
    async def test_a_venue_with_nothing_pending_is_left_out(self):
        resolver, kalshi, poly, client = setup([KALSHI_GAME], [POLY_GAME])
        queue(kalshi)
        await resolver.resolve_pending_once()
        assert sources_sent(client) == [["pinnacle", "kalshi"]]
        assert kalshi.lookup(event())[0] == MATCHED

    @pytest.mark.asyncio
    async def test_each_venue_chunks_its_own_games(self):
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
    async def test_a_too_large_slate_is_halved_for_the_venue_that_was_refused(self):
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
    async def test_a_refused_request_rejects_both_groups_and_an_outage_keeps_them_queued(self):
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
    async def test_the_resolver_runs_in_the_background_instead_of_the_matchers(self):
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
    async def test_failed_passes_back_off_and_retry(self, monkeypatch):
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
    async def test_unexpected_errors_in_a_pass_are_contained(self):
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

    def test_backoff_is_capped_and_a_resolver_needs_two_venues(self):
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

    def test_engine_resolves_both_venues_jointly_when_both_match(self, monkeypatch):
        import main
        from tests.main.orchestration_helpers import _init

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
    async def test_run_starts_and_shutdown_stops_the_resolver(self, monkeypatch):
        import main
        from tests.main.orchestration_helpers import _bot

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


# FastAPI's 422 detail for a name over 500 characters, as the client stringifies it.
NAME_TOO_LONG = str([{
    "type": "string_too_long", "loc": ["body", "sources", 1, "events", 0, "left"],
    "msg": "String should have at most 500 characters", "input": "x" * 20, "ctx": {"max_length": 500},
}])


SOCCER = normalized("2", home="Newcastle United", away="Coventry City", sport="soccer",
                    date="2026-10-12", three_way=True)


# --- #6: requests run concurrently ----------------------------------------------------


class Barrier:
    """Lets callers through only once ``parties`` of them are waiting at the same time."""

    def __init__(self, parties):
        self.parties, self.waiting, self.open = parties, 0, asyncio.Event()

    async def wait(self):
        self.waiting += 1
        if self.waiting >= self.parties:
            self.open.set()
        await asyncio.wait_for(self.open.wait(), timeout=1)


class TestMatchingConcurrencyAndVenues:
    """SportsMeld error handling per its docs, concurrent resolution, and cross-venue consistency.

https://sportsmeld.arbitragex.pro/docs"""

    # --- #5: only a 400 can be a plan limit -----------------------------------------------


    @pytest.mark.parametrize("status,detail,expected", [
        (400, "too many events per source (max 50)", "events"),
        (400, "too many sources (max 2)", "sources"),
        (400, "Unsupported sport 'curling'", None),
        (422, NAME_TOO_LONG, None),                       # schema error that mentions events and "at most"
        (422, "too many sources (max 2)", None),          # whatever the wording, a 422 is never a plan limit
        (None, "too many events per source", None),
    ])
    def test_plan_limits_are_read_from_400s_only(self, status, detail, expected):
        error = SportsMeldRequestError("refused", detail=detail, status=status)
        assert plan_limit_exceeded(error) == expected

    @pytest.mark.asyncio
    async def test_a_schema_error_does_not_shrink_the_batch_size(self):
        matcher, client, _, _ = make_matcher()
        client.event_error = SportsMeldRequestError("422", detail=NAME_TOO_LONG, status=422)
        matcher.lookup(normalized())

        await matcher.resolve_pending_once()

        assert matcher._max_events_per_source == 50
        assert matcher.get_stats()["event_limit_reductions"] == 0
        assert len(client.event_calls) == 1
        assert matcher.get_stats()["rejections"] == {"request_rejected": 1}

    @pytest.mark.asyncio
    async def test_home_and_away_side_requests_are_sent_together(self):
        matcher, client, _, _ = make_matcher()
        barrier, answer = Barrier(2), client.match_names

        async def both_at_once(reference, names, sport):
            await barrier.wait()  # times out unless the other side's request is in flight
            return await answer(reference, names, sport)

        client.match_names = both_at_once
        matcher.lookup(normalized())
        await matcher.resolve_pending_once()

        assert matcher.lookup(normalized())[0] == MATCHED
        assert matcher.get_stats()["name_calls"] == 2

    @pytest.mark.asyncio
    async def test_a_slow_group_does_not_hold_up_another(self):
        matcher, client, _, _ = make_matcher({"KXMLBGAME": mlb_game(), "KXEPLGAME": epl_game()})
        slow, answer = asyncio.Event(), client.match_events

        async def baseball_is_slow(sport, sources):
            if sport == "baseball":
                await slow.wait()
            return await answer(sport, sources)

        client.match_events = baseball_is_slow
        matcher.lookup(normalized())
        matcher.lookup(SOCCER)
        task = asyncio.create_task(matcher.resolve_pending_once())

        for _ in range(100):
            await asyncio.sleep(0)
            if "2" in matcher._resolved:
                break
        assert "2" in matcher._resolved and matcher.is_pending(1)  # soccer done, baseball still waiting

        slow.set()
        await task
        assert matcher.lookup(normalized())[0] == MATCHED

    @pytest.mark.asyncio
    async def test_gather_all_waits_for_everything_and_raises_bugs_before_outages(self):
        finished = []

        async def outage():
            raise SportsMeldError("down")

        async def bug():
            raise ValueError("bug")

        async def fine():
            await asyncio.sleep(0)
            finished.append(1)
            return "ok"

        assert await gather_all([fine(), fine()]) == ["ok", "ok"]
        with pytest.raises(ValueError):
            await gather_all([outage(), bug(), fine()])
        with pytest.raises(SportsMeldError):
            await gather_all([outage(), fine()])
        assert finished == [1, 1, 1, 1]  # the failures did not cut the others short

    # --- #7: a game matched on both venues is announced once both have finished --------------


    @pytest.mark.asyncio
    async def test_joint_resolution_announces_a_game_only_after_both_venues_finished(self):
        resolver, kalshi, poly, client = setup([KALSHI_GAME], [POLY_GAME])
        heard = []

        def on_kalshi(event_id):
            heard.append(("kalshi", event_id, event_id in poly._resolved))

        kalshi.on_resolved(on_kalshi)
        poly.on_resolved(lambda event_id: heard.append(("polymarket", event_id, event_id in kalshi._resolved)))
        queue(kalshi, poly)

        await resolver.resolve_pending_once()

        # Kalshi's answer was announced when Polymarket's was already in, and vice versa.
        assert heard == [("kalshi", "1", True), ("polymarket", "1", True)]

    @pytest.mark.asyncio
    async def test_joint_resolution_still_announces_when_one_venue_has_an_outage(self):
        resolver, kalshi, poly, client = setup([KALSHI_GAME], [POLY_GAME], max_sources=2)
        heard = []
        kalshi.on_resolved(heard.append)
        answer = client.match_events

        async def polymarket_down(sport, sources):
            if sources[1]["name"] == "polymarket":
                raise SportsMeldError("down")
            return await answer(sport, sources)

        client.match_events = polymarket_down
        queue(kalshi, poly)
        await resolver.resolve_pending_once()

        assert kalshi.lookup(event())[0] == MATCHED and poly.is_pending("1")
        assert heard == ["1"]
        assert resolver.get_stats()["consecutive_failures"] == 1

    def test_a_matcher_alone_announces_at_once(self):
        matcher, _, _, _ = make_matcher()
        assert not matcher._defer_resolutions

    @pytest.mark.asyncio
    async def test_both_venues_answering_together_trigger_one_evaluation_across_venues(self):
        from unittest.mock import AsyncMock

        bot = _bot()
        bot.running = True
        alert = {"id": "e1"}
        bot._remember_pending_alert("kalshi", alert)
        bot._remember_pending_alert("polymarket", alert)
        bot._evaluate_alert = AsyncMock()

        bot._on_match_resolved("kalshi", "e1")
        bot._on_match_resolved("polymarket", "e1")  # same pass: joins the evaluation not yet started
        await asyncio.gather(*list(bot._reevaluation_tasks))

        bot._evaluate_alert.assert_awaited_once()
        evaluated = bot._evaluate_alert.await_args
        assert evaluated.kwargs == {"only_venue": None}
        assert {k: v for k, v in evaluated.args[0].items() if k != "_market_matched_at"} == alert
        payload = bot.event_recorder.capture.await_args.kwargs["payload"]
        assert payload["venue"] == "all" and payload["venues"] == ["kalshi", "polymarket"]
        assert not bot._resolved_venues and not bot._pending_alerts

    @pytest.mark.asyncio
    async def test_answers_in_different_passes_are_evaluated_separately(self):
        from unittest.mock import AsyncMock

        bot = _bot()
        bot.running = True
        bot._evaluate_alert = AsyncMock()
        for venue in ("kalshi", "polymarket"):
            bot._remember_pending_alert(venue, {"id": "e1"})
            bot._on_match_resolved(venue, "e1")
            await asyncio.gather(*list(bot._reevaluation_tasks))

        assert [call.kwargs["only_venue"] for call in bot._evaluate_alert.await_args_list] == ["kalshi", "polymarket"]

    # --- #8: every venue resolves the newest version of an event ------------------------------


    @pytest.mark.asyncio
    async def test_every_venue_sends_the_newest_version_of_an_event(self):
        resolver, kalshi, poly, client = setup([KALSHI_GAME], [POLY_GAME])
        moved = START + timedelta(minutes=30)
        assert kalshi.lookup(event())[0] == PENDING             # older version, queued first
        assert poly.lookup(event(starts=moved))[0] == PENDING   # rescheduled since

        await resolver.resolve_pending_once()

        assert len(client.event_calls) == 2  # one per venue
        assert all(call["sources"][0]["events"][0]["timestamp"] == int(moved.timestamp())
                   for call in client.event_calls)
        assert kalshi._resolved["1"].identity.starts_utc == moved
        assert kalshi.lookup(event(starts=moved))[0] == poly.lookup(event(starts=moved))[0] == MATCHED

    def test_an_older_version_never_replaces_a_newer_one(self):
        matcher, _, _, _ = make_matcher()
        matcher.lookup(normalized())
        current = matcher.pending_events()[0]
        older = PendingEvent(identity=current.identity, sport="baseball", game_date_et="2026-09-30", queued_seq=0)

        matcher.adopt_newer({"1": older})

        assert matcher.pending_events()[0] is current

    def test_queue_order_is_not_part_of_event_equality(self):
        matcher, _, _, _ = make_matcher()
        matcher.lookup(normalized())
        first = matcher.pending_events()[0]
        matcher.lookup(normalized())
        second = matcher.pending_events()[0]
        assert second.queued_seq > first.queued_seq and second == first

    @pytest.mark.asyncio
    async def test_a_refused_request_on_a_two_source_plan_is_isolated_per_venue(self):
        resolver, kalshi, poly, client = setup([KALSHI_GAME], [POLY_GAME], max_sources=2)
        answer = client.match_events

        async def refuse_polymarket(sport, sources):
            if sources[1]["name"] == "polymarket":
                client.event_calls.append({"sport": sport, "sources": sources})
                raise SportsMeldRequestError("422", detail="invalid row", status=422)
            return await answer(sport, sources)

        client.match_events = refuse_polymarket
        queue(kalshi, poly)
        await resolver.resolve_pending_once()

        assert kalshi.lookup(event())[0] == MATCHED
        assert poly.get_stats()["rejections"] == {"request_rejected": 1}
        assert resolver.get_stats()["consecutive_failures"] == 0

    @pytest.mark.asyncio
    async def test_a_programming_error_in_a_pass_is_raised_not_counted_as_an_outage(self):
        resolver, kalshi, poly, client = setup([KALSHI_GAME], [POLY_GAME])

        async def broken(sport, sources):
            raise KeyError("bug")

        client.match_events = broken
        queue(kalshi, poly)
        with pytest.raises(KeyError):
            await resolver.resolve_pending_once()
        assert kalshi.is_pending("1") and poly.is_pending("1")
