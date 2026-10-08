"""SportsMeld best practices (https://sportsmeld.arbitragex.pro/docs#best-practices) for both venues."""

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest

from src.matching.market_index import KalshiFixture
from src.matching.sportsmeld_client import SportsMeldClient
from src.matching.sportsmeld_matcher import PENDING, SportsMeldMatcher
from tests.sportsmeld_fakes import Clock, FakeSportsMeld

START = datetime(2026, 10, 1, 2, 0, tzinfo=timezone.utc)  # 22:00 ET on 2026-09-30


def fixture(ticker, date, *, start=START, exact=True, names=("Chicago C", "San Diego")):
    return KalshiFixture(
        event_ticker=ticker, sport="baseball", series_ticker="S", game_date_et=date,
        outcomes=((names[0], f"{ticker}-A"), (names[1], f"{ticker}-B")), tie_ticker=None,
        start_time_utc=start, start_time_exact=exact,
    )


class Index:
    def __init__(self, fixtures):
        self.fixtures = fixtures
        self.market_metadata = {ticker: {} for f in fixtures for _, ticker in f.outcomes}

    def get_fixtures(self, sport, game_date_et):
        return [f for f in self.fixtures if f.game_date_et == game_date_et]


def event(event_id="1", *, starts=START, date="2026-09-30", home="San Diego Padres", away="Chicago Cubs"):
    return {"event_id": event_id, "sport": "baseball", "game_date_et": date, "starts_utc": starts,
            "home_name_original": home, "away_name_original": away, "is_three_way_market": False}


def matcher(fixtures):
    client = FakeSportsMeld()
    return SportsMeldMatcher(Index(fixtures), client, batch_interval_seconds=0, clock=Clock()), client


def pending(matcher_, *events):
    for data in events:
        assert matcher_.lookup(data)[0] == PENDING
    return list(matcher_._pending.values())


# --- lean slates within SportsMeld's 12-hour window ------------------------------------

def test_only_games_that_could_match_are_sent():
    near_midnight = fixture("NEXT-DAY", "2026-10-01", start=START + timedelta(hours=3))  # 01:00 ET next day
    far = fixture("FAR", "2026-09-30", start=START - timedelta(hours=13))
    estimated_today = fixture("EST-TODAY", "2026-09-30", start=START + timedelta(days=2), exact=False)
    estimated_neighbour = fixture("EST-NEXT", "2026-10-01", exact=False)
    same = fixture("SAME", "2026-09-30")
    m, _ = matcher([same, near_midnight, far, estimated_today, estimated_neighbour])
    kept = {f.event_ticker for f in m._fixtures_for("baseball", "2026-09-30", pending(m, event()))}
    # Exact starts within 12h are kept from either date; an estimated start keeps the same-date rule.
    assert kept == {"SAME", "NEXT-DAY", "EST-TODAY"}


def test_without_event_start_times_only_the_same_date_is_used():
    m, _ = matcher([fixture("SAME", "2026-09-30"), fixture("NEXT", "2026-10-01")])
    events = pending(m, event(starts=None))
    assert [f.event_ticker for f in m._fixtures_for("baseball", "2026-09-30", events)] == ["SAME"]
    assert [f.event_ticker for f in m._fixtures_for("baseball", "not-a-date", events)] == []


@pytest.mark.asyncio
async def test_a_near_midnight_game_on_the_next_eastern_date_is_matched():
    # Pinnacle dates the game 2026-09-30 (22:00 ET); the venue lists it on 2026-10-01.
    venue_game = fixture("KX-NEXT", "2026-10-01", start=START + timedelta(minutes=10))
    m, _ = matcher([venue_game])
    m.lookup(event())
    await m.resolve_pending_once()
    state, resolution = m.lookup(event())
    assert state == "matched" and resolution.event_ticker == "KX-NEXT"


# --- timestamps, ids and deterministic requests --------------------------------------

@pytest.mark.asyncio
async def test_requests_carry_ids_exact_timestamps_and_a_stable_order():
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
async def test_feedback_reports_wrong_names_and_wrong_event_pairings():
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
async def test_feedback_script(monkeypatch, capsys):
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
async def test_the_client_never_paces_above_the_plan():
    from tests.test_sportsmeld_client import Script, serve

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


def _slate(count):
    """``count`` venue games and one pending event SportsMeld can match."""
    games = [fixture(f"G{i:03d}", "2026-09-30", names=(f"Team {i}", f"Rival {i}")) for i in range(count - 1)]
    return games + [fixture("CHC-SD", "2026-09-30")]


@pytest.mark.asyncio
async def test_a_limit_above_the_plan_is_halved_until_accepted_and_remembered(caplog):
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
async def test_other_refusals_are_not_retried_smaller(message, limit):
    from src.matching.sportsmeld_client import SportsMeldRequestError

    m, client = matcher(_slate(3))
    m._max_events_per_source = limit
    client.match_events = AsyncMock(side_effect=SportsMeldRequestError(
        f"/api/match-events rejected the request (400): {message}", detail=message, status=400))
    m.lookup(event())
    await m.resolve_pending_once()
    assert m.lookup(event())[0] == "no_match" and client.match_events.await_count == 1
    assert m._max_events_per_source == limit
