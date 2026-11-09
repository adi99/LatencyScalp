"""SportsMeld HTTP client and best practices."""
import asyncio
import time
from datetime import timedelta
from unittest.mock import AsyncMock

import aiohttp
import pytest
from aiohttp import web

from src.matching.sports import PINNODDS_SPORTSMELD_SPORTS
from src.matching.sportsmeld_client import (
    SportsMeldAuthError,
    SportsMeldClient,
    SportsMeldError,
    SportsMeldRequestError,
)
from src.matching.sportsmeld_matcher import SportsMeldMatcher, PENDING
from tests.sportsmeld_fakes import Clock, FakeSportsMeld
from tests.matching.sportsmeld_client_helpers import (
    Index,
    SOURCES,
    START,
    Script,
    event,
    fixture,
    make_client,
    serve,
)


_real_sleep = asyncio.sleep


class TestSportsmeldClient:
    """Tests for the SportsMeld HTTP client, run against an in-process server."""

    @pytest.fixture
    def fast_sleep(self, monkeypatch):
        """Skip retry waits, recording how long each one was meant to be.

    Only retry-sized waits are recorded; the sub-millisecond gaps the client
    leaves between requests are not interesting.
    """
        waits = []

        async def sleep(delay, *args, **kwargs):
            if delay >= 0.01:
                waits.append(delay)
            await _real_sleep(0)

        monkeypatch.setattr(asyncio, "sleep", sleep)
        return waits

    @pytest.mark.asyncio
    async def test_match_events_posts_the_documented_request_with_the_token(self):
        script = Script((200, {"matched": [], "partial": [], "unmatched": {}}))
        server = await serve(script)
        client = make_client(server)
        try:
            response = await client.match_events("baseball", SOURCES)
        finally:
            await client.close()
            await server.close()

        assert response == {"matched": [], "partial": [], "unmatched": {}}
        [request] = script.requests
        assert request["path"] == "/api/match-events"
        assert request["auth"] == "Bearer sportsmeld_secret"
        assert request["json"] == {"sport": "baseball", "sources": SOURCES}
        assert client.stats["requests"] == 1

    @pytest.mark.asyncio
    async def test_match_names_posts_the_documented_request(self):
        script = Script((200, {"details": []}))
        server = await serve(script)
        client = make_client(server)
        try:
            await client.match_names("Man Utd", ["Manchester United"], "soccer")
        finally:
            await client.close()
            await server.close()

        assert script.requests[0]["path"] == "/api/match"
        assert script.requests[0]["json"] == {
            "reference": "Man Utd", "names": ["Manchester United"], "sport": "soccer",
        }

    @pytest.mark.asyncio
    @pytest.mark.parametrize("sport", list(PINNODDS_SPORTSMELD_SPORTS.values()))
    async def test_documented_name_response_uses_boolean_verdict_not_confidence(self, sport):
        body = {
            "reference": "Team A", "any_match": True, "processing_time_ms": 12.4,
            "details": [{"name": "A", "match": True, "confidence": 0.1,
                         "ambiguous": False, "ambiguous_candidates": None,
                         "method": "alias_matcher", "reason_code": "abbreviation",
                         "normalized_name": "a", "qualifiers": None, "cached": False,
                         "siamese_similarity": None, "confusable_probability": None,
                         "alias_probability": None, "decision": "match"}],
        }
        script = Script((200, body))
        server = await serve(script)
        client = make_client(server)
        try:
            response = await client.match_names("Team A", ["A", "B"], sport)
        finally:
            await client.close()
            await server.close()
        assert script.requests[0]["json"]["sport"] == sport
        assert SportsMeldMatcher._single_match(response, ["A", "B"]) == 0
        response["details"][0]["ambiguous"] = True
        assert SportsMeldMatcher._single_match(response, ["A", "B"]) is None

    @pytest.mark.asyncio
    async def test_documented_event_clusters_join_by_source_and_echoed_ids(self):
        sources = [
            {"name": "pinnacle", "events": [{"id": "p1", "left": "Team A", "right": "Team B", "timestamp": 1720008000}]},
            {"name": "kalshi", "events": [{"id": "k1", "left": "B", "right": "A", "timestamp": 1720008000}]},
        ]
        body = {"sport": "soccer", "matched": [{"cluster_id": 0, "events": [
            {"source": "kalshi", "id": "k1", "left": "B", "right": "A"},
            {"source": "pinnacle", "id": "p1", "left": "Team A", "right": "Team B"},
        ]}], "partial": [], "unmatched": {"pinnacle": []},
            "stats": {"total_events": 2, "total_sources": 2, "full_matches": 1}}
        script = Script((200, body))
        server = await serve(script)
        client = make_client(server)
        try:
            response = await client.match_events("soccer", sources)
        finally:
            await client.close()
            await server.close()
        assert script.requests[0]["json"] == {"sport": "soccer", "sources": sources}
        assert list(SportsMeldMatcher._clusters(response)) == [("p1", "k1")]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status,error", [(401, SportsMeldAuthError), (403, SportsMeldAuthError),
                                              (400, SportsMeldRequestError), (422, SportsMeldRequestError)])
    async def test_client_errors_are_not_retried(self, status, error, fast_sleep):
        script = Script((status, {"detail": "nope"}))
        server = await serve(script)
        client = make_client(server, max_retries=3)
        try:
            with pytest.raises(error, match="nope"):
                await client.match_events("baseball", SOURCES)
        finally:
            await client.close()
            await server.close()

        assert len(script.requests) == 1
        assert client.stats["failures"] == 1
        assert fast_sleep == []

    @pytest.mark.asyncio
    async def test_rate_limit_is_retried_after_the_delay_the_api_asks_for(self, fast_sleep):
        script = Script(
            (429, {"detail": "slow down", "retry_after": 0.4}),
            (200, {"matched": []}),
        )
        server = await serve(script)
        client = make_client(server)
        try:
            response = await client.match_events("baseball", SOURCES)
        finally:
            await client.close()
            await server.close()

        assert response == {"matched": []}
        assert len(script.requests) == 2
        assert fast_sleep == [0.4]
        assert client.stats["rate_limited"] == 1
        assert client.stats["retries"] == 1

    @pytest.mark.asyncio
    async def test_retry_after_header_is_honoured_without_shortening_server_delay(self, fast_sleep):
        script = Script(
            (429, "busy", {"Retry-After": "999"}),
            (200, {"matched": []}),
        )
        server = await serve(script)
        client = make_client(server)
        try:
            await client.match_events("baseball", SOURCES)
        finally:
            await client.close()
            await server.close()

        assert fast_sleep == [999.0]

    @pytest.mark.parametrize("retry_after", [None, "invalid", "nan", "inf", -1])
    def test_invalid_retry_delay_uses_bounded_local_backoff(self, retry_after):
        assert SportsMeldClient._retry_delay(0, retry_after) == 1.0
        assert SportsMeldClient._retry_delay(1, retry_after) == 2.0
        assert SportsMeldClient._retry_delay(1024, retry_after) == 30.0

    @pytest.mark.asyncio
    async def test_retry_after_body_is_honoured_without_shortening_server_delay(self, fast_sleep):
        script = Script((429, {"retry_after": 60.0}), (200, {"matched": []}))
        server = await serve(script)
        client = make_client(server)
        try:
            await client.match_events("soccer", SOURCES)
        finally:
            await client.close()
            await server.close()
        assert fast_sleep == [60.0]

    @pytest.mark.asyncio
    async def test_server_errors_back_off_exponentially_then_give_up(self, fast_sleep):
        script = Script((503, "unavailable"))
        server = await serve(script)
        client = make_client(server, max_retries=2)
        try:
            with pytest.raises(SportsMeldError, match="failed after 3 attempts.*HTTP 503"):
                await client.match_events("baseball", SOURCES)
        finally:
            await client.close()
            await server.close()

        assert len(script.requests) == 3
        # No pointless wait after the last attempt.
        assert fast_sleep == [1.0, 2.0]
        assert client.stats["failures"] == 1

    @pytest.mark.asyncio
    async def test_a_transient_server_error_recovers(self, fast_sleep):
        script = Script((500, "oops"), (200, {"matched": []}))
        server = await serve(script)
        client = make_client(server)
        try:
            assert await client.match_events("baseball", SOURCES) == {"matched": []}
        finally:
            await client.close()
            await server.close()

    @pytest.mark.asyncio
    async def test_a_slow_server_times_out_and_is_reported(self, fast_sleep):
        async def slow():
            await _real_sleep(1)
            return web.json_response({})

        script = Script(slow)
        server = await serve(script)
        client = make_client(server, timeout_seconds=0.05, max_retries=1)
        try:
            with pytest.raises(SportsMeldError, match="failed after 2 attempts"):
                await client.match_events("baseball", SOURCES)
        finally:
            await client.close()
            await server.close()

    @pytest.mark.asyncio
    async def test_unreachable_server_is_reported(self, fast_sleep):
        client = SportsMeldClient(
            "sportsmeld_secret", base_url="http://127.0.0.1:1", max_retries=1,
            requests_per_second=10_000,
        )
        try:
            with pytest.raises(SportsMeldError, match="failed after 2 attempts"):
                await client.match_names("A", ["B"], "soccer")
        finally:
            await client.close()

    @pytest.mark.asyncio
    async def test_a_non_object_response_is_an_error(self):
        server = await serve(Script((200, ["not", "an", "object"])))
        client = make_client(server)
        try:
            with pytest.raises(SportsMeldError, match="non-object"):
                await client.match_events("baseball", SOURCES)
        finally:
            await client.close()
            await server.close()

    @pytest.mark.asyncio
    async def test_an_unparseable_error_body_still_yields_a_clear_error(self, fast_sleep):
        server = await serve(Script((401, "<html>denied</html>")))
        client = make_client(server)
        try:
            with pytest.raises(SportsMeldAuthError, match="no detail"):
                await client.match_events("baseball", SOURCES)
        finally:
            await client.close()
            await server.close()

    @pytest.mark.asyncio
    async def test_requests_are_spaced_to_the_plan_rate(self):
        server = await serve(Script((200, {"matched": []})))
        client = make_client(server, requests_per_second=20)
        started = time.monotonic()
        try:
            for _ in range(4):
                await client.match_events("baseball", SOURCES)
        finally:
            await client.close()
            await server.close()

        # Four requests at 20/s cannot start closer together than 50 ms.
        assert time.monotonic() - started >= 0.14

    @pytest.mark.asyncio
    async def test_an_injected_session_is_left_open_by_close(self):
        server = await serve(Script((200, {"matched": []})))
        async with aiohttp.ClientSession() as session:
            client = make_client(server, session=session)
            await client.match_events("baseball", SOURCES)
            await client.close()
            assert not session.closed
        await server.close()

    def test_constructor_rejects_bad_settings(self):
        with pytest.raises(ValueError, match="API key"):
            SportsMeldClient("")
        with pytest.raises(ValueError, match="requests_per_second"):
            SportsMeldClient("key", requests_per_second=0)

    @pytest.mark.asyncio
    async def test_close_without_a_session_is_a_no_op(self):
        await SportsMeldClient("key").close()


def matcher(fixtures):
    client = FakeSportsMeld()
    return SportsMeldMatcher(Index(fixtures), client, batch_interval_seconds=0, clock=Clock()), client


def pending(matcher_, *events):
    for data in events:
        assert matcher_.lookup(data)[0] == PENDING
    return list(matcher_._pending.values())


def _slate(count):
    """``count`` venue games and one pending event SportsMeld can match."""
    games = [fixture(f"G{i:03d}", "2026-09-30", names=(f"Team {i}", f"Rival {i}")) for i in range(count - 1)]
    return games + [fixture("CHC-SD", "2026-09-30")]


class TestSportsmeldBestPractices:
    """SportsMeld best practices (https://sportsmeld.arbitragex.pro/docs#best-practices) for both venues."""

    # --- lean slates within SportsMeld's 12-hour window ------------------------------------

    def test_only_games_that_could_match_are_sent(self):
        near_midnight = fixture("NEXT-DAY", "2026-10-01", start=START + timedelta(hours=3))  # 01:00 ET next day
        far = fixture("FAR", "2026-09-30", start=START - timedelta(hours=13))
        estimated_today = fixture("EST-TODAY", "2026-09-30", start=START + timedelta(days=2), exact=False)
        estimated_neighbour = fixture("EST-NEXT", "2026-10-01", exact=False)
        same = fixture("SAME", "2026-09-30")
        m, _ = matcher([same, near_midnight, far, estimated_today, estimated_neighbour])
        kept = {f.event_ticker for f in m._fixtures_for("baseball", "2026-09-30", pending(m, event()))}
        # Exact starts within 12h are kept from either date; an estimated start keeps the same-date rule.
        assert kept == {"SAME", "NEXT-DAY", "EST-TODAY"}

    def test_without_event_start_times_only_the_same_date_is_used(self):
        m, _ = matcher([fixture("SAME", "2026-09-30"), fixture("NEXT", "2026-10-01")])
        events = pending(m, event(starts=None))
        assert [f.event_ticker for f in m._fixtures_for("baseball", "2026-09-30", events)] == ["SAME"]
        assert [f.event_ticker for f in m._fixtures_for("baseball", "not-a-date", events)] == []

    @pytest.mark.asyncio
    async def test_a_near_midnight_game_on_the_next_eastern_date_is_matched(self):
        # Pinnacle dates the game 2026-09-30 (22:00 ET); the venue lists it on 2026-10-01.
        venue_game = fixture("KX-NEXT", "2026-10-01", start=START + timedelta(minutes=10))
        m, _ = matcher([venue_game])
        m.lookup(event())
        await m.resolve_pending_once()
        state, resolution = m.lookup(event())
        assert state == "matched" and resolution.event_ticker == "KX-NEXT"

    # --- timestamps, ids and deterministic requests --------------------------------------

    @pytest.mark.asyncio
    async def test_requests_carry_ids_exact_timestamps_and_a_stable_order(self):
        exact = fixture("B-EXACT", "2026-09-30", names=("Boston", "New York Y"))
        estimated = fixture("A-EST", "2026-09-30", exact=False)
        m, client = matcher([exact, estimated])
        m.lookup(event("2"))
        m.lookup(event("1", home="Boston Red Sox", away="New York Yankees"))
        await m.resolve_pending_once()
        pinnacle, venue = client.event_calls[0]["sources"]
        assert [row["id"] for row in pinnacle["events"]] == ["1", "2"]  # sorted, whatever the arrival order
        assert all(row["timestamp"] == int(START.timestamp()) for row in pinnacle["events"])
        assert [row["id"] for row in venue["events"]] == ["A-EST", "B-EXACT"]
        rows = {row["id"]: row for row in venue["events"]}
        assert "timestamp" not in rows["A-EST"]  # an estimated start is never sent
        assert rows["B-EXACT"]["timestamp"] == int(START.timestamp())

    # --- reporting mistakes ----------------------------------------------------------------

    @pytest.mark.asyncio
    async def test_feedback_reports_wrong_names_and_wrong_event_pairings(self):
        client = SportsMeldClient("token")
        client._post = AsyncMock(return_value={"id": 1})
        await client.submit_feedback(kind="fp", sport="soccer", name1="Arsenal", name2="Arsenal Women", notes="squad")
        client._post.assert_awaited_with("/api/feedback", {
            "match_mode": "single", "name1": "Arsenal", "name2": "Arsenal Women", "type": "fp", "sport": "soccer",
            "notes": "squad"})
        await client.submit_feedback(kind="fn", sport="baseball", event1=("San Diego Padres", "Chicago Cubs"),
                                     event2=("San Diego", "Chicago C"))
        assert client._post.await_args.args[1] == {
            "match_mode": "event", "name1": "San Diego Padres vs Chicago Cubs", "name2": "San Diego vs Chicago C",
            "event1_left": "San Diego Padres", "event1_right": "Chicago Cubs",
            "event2_left": "San Diego", "event2_right": "Chicago C", "type": "fn", "sport": "baseball"}
        with pytest.raises(ValueError):
            await client.submit_feedback(kind="maybe", sport="soccer", name1="a", name2="b")
        with pytest.raises(ValueError):
            await client.submit_feedback(kind="fp", sport="soccer", name1="only one")

    @pytest.mark.asyncio
    async def test_feedback_script(self, monkeypatch, capsys):
        import scripts.sportsmeld_feedback as script

        sent = []

        class Client:
            def __init__(self, *args, **kwargs):
                pass

            async def submit_feedback(self, **kwargs):
                sent.append(kwargs)
                if kwargs.get("notes") == "boom":
                    raise script.SportsMeldError("rejected")
                return {"status": "pending"}

            async def close(self):
                pass

        monkeypatch.setattr(script, "SportsMeldClient", Client)
        monkeypatch.setattr(script.Config, "SPORTSMELD_API_KEY", "token")
        assert await script.main(["fp", "--sport", "soccer", "--event", "A", "B", "--event", "C", "D"]) == 0
        assert sent[-1] == {"kind": "fp", "sport": "soccer", "event1": ("A", "B"), "event2": ("C", "D"), "notes": None}
        assert await script.main(["fn", "--sport", "baseball", "--names", "X", "Y", "--notes", "boom"]) == 1
        assert sent[-1]["name1"] == "X" and "Report not accepted" in capsys.readouterr().out
        with pytest.raises(SystemExit):
            script.parse_args(["fp", "--sport", "soccer", "--event", "A", "B"])  # needs two events
        monkeypatch.setattr(script.Config, "SPORTSMELD_API_KEY", None)
        assert await script.main(["fp", "--sport", "soccer", "--names", "X", "Y"]) == 1

    # --- plans: the rate limit is learned, and a too-high event limit corrects itself -------

    @pytest.mark.asyncio
    async def test_the_client_never_paces_above_the_plan(self):

        script = Script((200, {"matched": []}, {"X-RateLimit-Limit": "30"}),        # token reports more
                        (200, {"matched": []}, {"X-RateLimit-Limit": "5"}),         # a lower per-token limit
                        (200, {"matched": []}, {"X-RateLimit-Limit": "nonsense"}),
                        (200, {"matched": []}, {"X-RateLimit-Limit": "0"}),
                        (200, {"matched": []}),
                        (200, {"matched": []}, {"X-RateLimit-Limit": "20"}))        # back above the plan
        server = await serve(script)
        client = SportsMeldClient("token", base_url=str(server.make_url("")), requests_per_second=15)  # Scout
        try:
            assert client.stats["requests_per_second"] == 15
            await client.match_events("baseball", [])
            assert client.requests_per_second == 15  # the plan is the ceiling
            await client.match_events("baseball", [])
            assert client.requests_per_second == 5 and client._min_interval == pytest.approx(1 / 5)
            assert client.stats["requests_per_second"] == 5
            for _ in range(3):  # unreadable, non-positive or missing headers change nothing
                await client.match_events("baseball", [])
            assert client.requests_per_second == 5
            await client.match_events("baseball", [])
            assert client.requests_per_second == 15
        finally:
            await client.close()
            await server.close()

    @pytest.mark.asyncio
    async def test_a_limit_above_the_plan_is_halved_until_accepted_and_remembered(self, caplog):
        from src.matching.sportsmeld_client import SportsMeldRequestError

        m, client = matcher(_slate(30))
        m._max_events_per_source = 50  # configured for Scout; the plan allows 10
        answer = client.match_events

        async def plan_limit(sport, sources):
            if max(len(source["events"]) for source in sources) > 10:
                raise SportsMeldRequestError("/api/match-events rejected the request (400): too many events per source",
                                             detail="too many events per source", status=400)
            return await answer(sport, sources)

        client.match_events = plan_limit
        m.lookup(event())
        await m.resolve_pending_once()
        assert m.lookup(event())[0] == "matched"  # not marked unmatched for an hour
        assert m._max_events_per_source == 6  # 50 -> 25 -> 12 -> 6: the first size the plan accepts
        assert m.get_stats()["event_limit_reductions"] == 3
        assert "check the SportsMeld plan" in caplog.text

    @pytest.mark.asyncio
    @pytest.mark.parametrize("message,limit", [
        ("Unsupported sport 'curling'", 50),       # not about event counts (the path's "events" is ignored)
        ("too many events per source", 1),         # cannot go below one
    ])
    async def test_other_refusals_are_not_retried_smaller(self, message, limit):
        from src.matching.sportsmeld_client import SportsMeldRequestError

        m, client = matcher(_slate(3))
        m._max_events_per_source = limit
        client.match_events = AsyncMock(side_effect=SportsMeldRequestError(
            f"/api/match-events rejected the request (400): {message}", detail=message, status=400))
        m.lookup(event())
        await m.resolve_pending_once()
        assert m.lookup(event())[0] == "no_match" and client.match_events.await_count == 1
        assert m._max_events_per_source == limit
