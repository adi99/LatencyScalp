"""Tests for SportsMeld-backed matching of Pinnacle events to Kalshi games."""

import asyncio
from datetime import datetime, timezone

import pytest

from src.matching.sportsmeld_client import (
    SportsMeldAuthError,
    SportsMeldError,
    SportsMeldRequestError,
)
from src.matching.sportsmeld_matcher import (
    MATCHED,
    NO_MATCH,
    PENDING,
    SportsMeldMatcher,
    sanitize_name,
)
from tests.sportsmeld_fakes import (
    Clock,
    FakeSportsMeld,
    build_index,
    epl_game,
    market,
    mlb_game,
)

CHC_SD = "KXMLBGAME-26SEP302200CHCSD"
STARTS = datetime(2026, 10, 1, 2, 0, tzinfo=timezone.utc)


def normalized(event_id="1", *, home="San Diego Padres", away="Chicago Cubs", starts=STARTS,
               sport="baseball", date="2026-09-30", three_way=False):
    return {
        "event_id": str(event_id), "sport": sport, "game_date_et": date, "starts_utc": starts,
        "home_name_original": home, "away_name_original": away,
        "is_three_way_market": three_way,
    }


def make_matcher(markets=None, **kwargs):
    index = build_index(markets or {"KXMLBGAME": mlb_game()})
    client = FakeSportsMeld()
    clock = Clock()
    kwargs.setdefault("clock", clock)
    matcher = SportsMeldMatcher(index, client, batch_interval_seconds=0, **kwargs)
    return matcher, client, index, clock


async def resolve(matcher, event=None):
    """Queue an event, run one resolution pass, and look it up again."""
    event = event or normalized()
    state, _ = matcher.lookup(event)
    assert state == PENDING
    await matcher.resolve_pending_once()
    return matcher.lookup(event)


@pytest.mark.asyncio
async def test_new_event_is_pending_then_resolves_to_home_and_away_tickers():
    matcher, client, _, _ = make_matcher()

    state, resolution = matcher.lookup(normalized())
    assert (state, resolution) == (PENDING, None)
    assert matcher.is_pending(1)
    assert client.event_calls == []  # the hot path never calls the API

    await matcher.resolve_pending_once()
    state, resolution = matcher.lookup(normalized())

    assert state == MATCHED
    assert resolution.event_ticker == CHC_SD
    # Pinnacle's home team is San Diego, though Kalshi lists Chicago first.
    assert resolution.home_ticker == f"{CHC_SD}-SD"
    assert resolution.away_ticker == f"{CHC_SD}-CHC"
    assert resolution.tie_ticker is None
    assert not matcher.is_pending(1)
    assert matcher.get_stats()["resolved"] == 1


@pytest.mark.asyncio
async def test_home_and_away_swapped_between_feeds_are_still_assigned_by_name():
    matcher, _, _, _ = make_matcher()
    state, resolution = await resolve(matcher, normalized(home="Chicago Cubs", away="San Diego Padres"))

    assert state == MATCHED
    assert resolution.home_ticker == f"{CHC_SD}-CHC"
    assert resolution.away_ticker == f"{CHC_SD}-SD"


@pytest.mark.asyncio
async def test_request_sent_to_sportsmeld_names_the_sport_sources_and_start_times():
    matcher, client, _, _ = make_matcher()
    await resolve(matcher)

    [call] = client.event_calls
    pinnacle, kalshi = call["sources"]
    assert call["sport"] == "baseball"
    assert (pinnacle["name"], kalshi["name"]) == ("pinnacle", "kalshi")
    assert pinnacle["events"] == [
        {"id": "1", "left": "San Diego Padres", "right": "Chicago Cubs", "timestamp": int(STARTS.timestamp())}
    ]
    assert kalshi["events"] == [
        {"id": CHC_SD, "left": "Chicago C", "right": "San Diego", "timestamp": int(STARTS.timestamp())}
    ]


@pytest.mark.asyncio
async def test_three_way_soccer_event_carries_its_tie_ticker():
    matcher, _, _, _ = make_matcher({"KXEPLGAME": epl_game()})
    event = normalized(home="Newcastle United", away="Coventry City", sport="soccer",
                       date="2026-10-12", three_way=True,
                       starts=datetime(2026, 10, 12, 19, 0, tzinfo=timezone.utc))

    state, resolution = await resolve(matcher, event)

    assert state == MATCHED
    assert resolution.home_ticker == "KXEPLGAME-26OCT12COVNEW-NEW"
    assert resolution.away_ticker == "KXEPLGAME-26OCT12COVNEW-COV"
    assert resolution.tie_ticker == "KXEPLGAME-26OCT12COVNEW-TIE"


@pytest.mark.asyncio
async def test_two_way_event_is_rejected_for_a_three_way_kalshi_game():
    matcher, _, _, _ = make_matcher({"KXEPLGAME": epl_game()})
    event = normalized(home="Newcastle United", away="Coventry City", sport="soccer",
                       date="2026-10-12", three_way=False)

    state, _ = await resolve(matcher, event)

    assert state == NO_MATCH
    assert matcher.get_stats()["rejections"] == {"market_type_mismatch": 1}


@pytest.mark.asyncio
async def test_three_way_event_is_rejected_for_a_two_way_kalshi_game():
    matcher, _, _, _ = make_matcher()
    state, _ = await resolve(matcher, normalized(three_way=True))
    assert state == NO_MATCH
    assert matcher.get_stats()["rejections"] == {"market_type_mismatch": 1}


@pytest.mark.asyncio
async def test_event_with_no_kalshi_game_that_day_is_rejected_without_calling_the_api():
    matcher, client, _, _ = make_matcher()
    state, _ = await resolve(matcher, normalized(date="2026-10-05"))

    assert state == NO_MATCH
    assert client.event_calls == []
    assert matcher.get_stats()["rejections"] == {"no_kalshi_fixture": 1}


@pytest.mark.asyncio
async def test_event_sportsmeld_cannot_match_is_rejected():
    matcher, client, _, _ = make_matcher()
    state, _ = await resolve(matcher, normalized(home="Boston Red Sox", away="New York Yankees"))

    assert state == NO_MATCH
    assert matcher.get_stats()["rejections"] == {"no_match": 1}
    assert client.name_calls == []


@pytest.mark.asyncio
async def test_event_matching_two_kalshi_games_is_ambiguous_and_rejected():
    markets = mlb_game() + mlb_game("KXMLBGAME-26SEP302000BOSNYY", "BOS", "NYY", ("Boston", "New York Y"))
    matcher, client, _, _ = make_matcher({"KXMLBGAME": markets})
    client.match_everything = True

    state, _ = await resolve(matcher)

    assert state == NO_MATCH
    assert matcher.get_stats()["rejections"] == {"ambiguous_event": 1}


@pytest.mark.asyncio
async def test_malformed_clusters_in_a_response_are_ignored():
    matcher, client, _, _ = make_matcher()

    async def odd_response(sport, sources):
        return {"matched": [
            None,
            {"events": [{"source": "pinnacle", "id": "1"}]},
            {"events": [{"source": "pinnacle", "id": "1"}, {"source": "pinnacle", "id": "2"},
                        {"source": "kalshi", "id": CHC_SD}]},
            {"events": [{"source": "pinnacle", "id": "unknown"}, {"source": "kalshi", "id": CHC_SD}]},
        ]}

    client.match_events = odd_response
    state, _ = await resolve(matcher)

    assert state == NO_MATCH
    assert matcher.get_stats()["rejections"] == {"no_match": 1}


@pytest.mark.asyncio
async def test_ids_outside_the_request_are_ignored():
    matcher, client, _, _ = make_matcher()

    async def response(sport, sources):
        return {"matched": [{"events": [{"source": "pinnacle", "id": "1"},
                                        {"source": "kalshi", "id": "KXMLBGAME-SOMETHING-ELSE"}]}]}

    client.match_events = response
    state, _ = await resolve(matcher)
    assert state == NO_MATCH


class TestDoubleheaders:
    EARLY = "KXMLBGAME-26SEP301300BOSNYY"
    LATE = "KXMLBGAME-26SEP301900BOSNYY"

    def _matcher(self, **kwargs):
        markets = (
            mlb_game(self.EARLY, "BOS", "NYY", ("Boston", "New York Y"))
            + mlb_game(self.LATE, "BOS", "NYY", ("Boston", "New York Y"))
        )
        return make_matcher({"KXMLBGAME": markets}, **kwargs)

    @staticmethod
    def _event(hour_utc):
        return normalized(home="New York Yankees", away="Boston Red Sox",
                          starts=datetime(2026, 9, 30, hour_utc, 5, tzinfo=timezone.utc))

    @pytest.mark.asyncio
    async def test_the_game_closest_in_start_time_is_chosen(self):
        matcher, client, _, _ = self._matcher()

        state, late = await resolve(matcher, self._event(23))       # 19:05 ET
        assert state == MATCHED
        assert late.event_ticker == self.LATE

        matcher2, _, _, _ = self._matcher()
        state, early = await resolve(matcher2, self._event(17))     # 13:05 ET
        assert early.event_ticker == self.EARLY

        # Both games were offered as one candidate, without a time window.
        [kalshi_row] = client.event_calls[0]["sources"][1]["events"]
        assert "timestamp" not in kalshi_row

    @pytest.mark.asyncio
    async def test_equidistant_start_time_is_rejected(self):
        matcher, _, _, _ = self._matcher()
        state, _ = await resolve(matcher, self._event(20))          # 16:05 ET, 3h from each
        assert state == NO_MATCH
        assert matcher.get_stats()["rejections"] == {"ambiguous_doubleheader": 1}

    @pytest.mark.asyncio
    async def test_start_time_too_far_from_both_games_is_rejected(self):
        matcher, _, _, _ = self._matcher()
        state, _ = await resolve(matcher, self._event(15))          # 11:05 ET: 2h from the earlier game
        assert state == NO_MATCH
        assert matcher.get_stats()["rejections"] == {"ambiguous_doubleheader": 1}

    @pytest.mark.asyncio
    async def test_missing_pinnacle_start_time_is_rejected(self):
        matcher, _, _, _ = self._matcher()
        event = self._event(23)
        event["starts_utc"] = None
        state, _ = await resolve(matcher, event)
        assert state == NO_MATCH
        assert matcher.get_stats()["rejections"] == {"ambiguous_doubleheader": 1}

    @pytest.mark.asyncio
    async def test_estimated_kalshi_start_times_are_never_trusted_to_split_games(self):
        markets = (
            mlb_game("KXMLBGAME-26SEP30BOSNYYA", "BOS", "NYY", ("Boston", "New York Y"))
            + mlb_game("KXMLBGAME-26SEP30BOSNYYB", "BOS", "NYY", ("Boston", "New York Y"),
                       expected_expiration="2026-10-01T09:00:00Z")
        )
        matcher, _, _, _ = make_matcher({"KXMLBGAME": markets})
        state, _ = await resolve(matcher, self._event(23))
        assert state == NO_MATCH
        assert matcher.get_stats()["rejections"] == {"ambiguous_doubleheader": 1}


class TestSideAssignment:
    @pytest.mark.asyncio
    async def test_each_team_is_checked_separately(self):
        matcher, client, _, _ = make_matcher()
        await resolve(matcher)

        assert [call["reference"] for call in client.name_calls] == ["San Diego Padres", "Chicago Cubs"]
        assert all(call["names"] == ["Chicago C", "San Diego"] for call in client.name_calls)
        assert matcher.get_stats()["name_calls"] == 2

    @pytest.mark.asyncio
    async def test_an_ambiguous_verdict_rejects_the_event(self):
        matcher, client, _, _ = make_matcher()
        client.ambiguous_names = {"San Diego"}
        state, _ = await resolve(matcher)
        assert state == NO_MATCH
        assert matcher.get_stats()["rejections"] == {"side_assignment": 1}

    @pytest.mark.asyncio
    async def test_both_teams_resolving_to_the_same_outcome_rejects_the_event(self):
        matcher, client, _, _ = make_matcher()

        async def always_first(reference, names, sport):
            return {"details": [{"name": names[0], "match": True}, {"name": names[1], "match": False}]}

        client.match_names = always_first
        state, _ = await resolve(matcher)
        assert state == NO_MATCH
        assert matcher.get_stats()["rejections"] == {"side_assignment": 1}

    @pytest.mark.asyncio
    async def test_a_team_matching_neither_outcome_rejects_the_event(self):
        matcher, client, _, _ = make_matcher()

        async def nothing(reference, names, sport):
            return {"details": [{"name": name, "match": False} for name in names]}

        client.match_names = nothing
        state, _ = await resolve(matcher)
        assert state == NO_MATCH

    @pytest.mark.asyncio
    async def test_a_team_matching_both_outcomes_rejects_the_event(self):
        matcher, client, _, _ = make_matcher()

        async def both(reference, names, sport):
            return {"details": [{"name": name, "match": True} for name in names]}

        client.match_names = both
        state, _ = await resolve(matcher)
        assert state == NO_MATCH

    @pytest.mark.asyncio
    async def test_a_verdict_for_an_unknown_name_rejects_the_event(self):
        matcher, client, _, _ = make_matcher()

        async def stranger(reference, names, sport):
            return {"details": [{"name": "Somebody Else", "match": True}]}

        client.match_names = stranger
        state, _ = await resolve(matcher)
        assert state == NO_MATCH

    @pytest.mark.asyncio
    async def test_a_refused_name_request_rejects_the_event(self):
        matcher, client, _, _ = make_matcher()
        client.name_error = SportsMeldRequestError("bad")
        state, _ = await resolve(matcher)
        assert state == NO_MATCH
        assert matcher.get_stats()["rejections"] == {"side_request_rejected": 1}


class TestNamesAndRequests:
    def test_sanitize_name_keeps_only_characters_the_api_accepts(self):
        assert sanitize_name("  Kylian   Mbappé ") == "Kylian Mbappé"
        assert sanitize_name("St. Louis (MO) / A&M: it's") == "St. Louis (MO) / A&M: it's"
        assert sanitize_name("Team™ #1 [x]_y") == "Team 1 x y"
        assert sanitize_name(None) == ""
        assert len(sanitize_name("x" * 900)) == 500

    @pytest.mark.asyncio
    async def test_event_with_an_unusable_name_is_rejected_without_calling_the_api(self):
        matcher, client, _, _ = make_matcher()
        state, _ = await resolve(matcher, normalized(home="###"))
        assert state == NO_MATCH
        assert client.event_calls == []
        assert matcher.get_stats()["rejections"] == {"unusable_name": 1}

    @pytest.mark.asyncio
    async def test_a_refused_event_request_rejects_the_events_in_it(self):
        matcher, client, _, _ = make_matcher()
        client.event_error = SportsMeldRequestError("422")
        state, _ = await resolve(matcher)
        assert state == NO_MATCH
        assert matcher.get_stats()["rejections"] == {"request_rejected": 1}
        assert matcher.get_stats()["consecutive_failures"] == 0

    @pytest.mark.asyncio
    async def test_kalshi_games_with_lookalike_names_are_not_offered(self):
        markets = mlb_game(names=("San Diego", "san  diego"))
        matcher, client, _, _ = make_matcher({"KXMLBGAME": markets})
        state, _ = await resolve(matcher)
        assert state == NO_MATCH
        assert client.event_calls == []

    @pytest.mark.asyncio
    async def test_kalshi_fixture_without_a_start_time_is_offered_without_a_timestamp(self):
        markets = mlb_game("KXMLBGAME-26SEP30CHCSD", expected_expiration=None)
        matcher, client, _, _ = make_matcher({"KXMLBGAME": markets})
        await resolve(matcher)
        [row] = client.event_calls[0]["sources"][1]["events"]
        assert "timestamp" not in row

    @pytest.mark.asyncio
    async def test_pinnacle_event_without_a_start_time_is_sent_without_a_timestamp(self):
        matcher, client, _, _ = make_matcher()
        await resolve(matcher, normalized(starts=None))
        [row] = client.event_calls[0]["sources"][0]["events"]
        assert "timestamp" not in row

    @pytest.mark.asyncio
    async def test_naive_start_times_are_read_as_utc(self):
        matcher, client, _, _ = make_matcher()
        await resolve(matcher, normalized(starts=datetime(2026, 10, 1, 2, 0)))
        [row] = client.event_calls[0]["sources"][0]["events"]
        assert row["timestamp"] == int(STARTS.timestamp())

    @pytest.mark.asyncio
    async def test_large_slates_are_split_to_the_plan_limit(self):
        markets = mlb_game() + mlb_game("KXMLBGAME-26SEP302000BOSNYY", "BOS", "NYY", ("Boston", "New York Y"))
        matcher, client, _, _ = make_matcher({"KXMLBGAME": markets}, max_events_per_source=1)
        cubs = normalized("1")
        sox = normalized("2", home="New York Yankees", away="Boston Red Sox",
                         starts=datetime(2026, 10, 1, 0, 0, tzinfo=timezone.utc))
        matcher.lookup(cubs)
        matcher.lookup(sox)

        await matcher.resolve_pending_once()

        # Two Pinnacle chunks against two Kalshi chunks.
        assert len(client.event_calls) == 4
        assert all(len(source["events"]) == 1 for call in client.event_calls for source in call["sources"])
        assert matcher.lookup(cubs)[1].event_ticker == CHC_SD
        assert matcher.lookup(sox)[1].event_ticker == "KXMLBGAME-26SEP302000BOSNYY"


class TestCachingAndLifecycle:
    @pytest.mark.asyncio
    async def test_changed_sport_cannot_reuse_a_successful_mapping(self):
        matcher, client, _, _ = make_matcher()
        assert (await resolve(matcher))[0] == MATCHED

        changed = normalized(sport="basketball")
        assert matcher.lookup(changed) == (PENDING, None)
        await matcher.resolve_pending_once()
        assert matcher.lookup(changed) == (NO_MATCH, None)
        assert matcher.get_stats()["rejections"] == {"no_kalshi_fixture": 1}
        assert len(client.event_calls) == 1

    @pytest.mark.asyncio
    async def test_changed_sport_cannot_reuse_a_cached_rejection(self):
        matcher, _, _, _ = make_matcher()
        assert (await resolve(matcher, normalized(sport="basketball")))[0] == NO_MATCH

        assert matcher.lookup(normalized())[0] == PENDING
        await matcher.resolve_pending_once()
        assert matcher.lookup(normalized())[0] == MATCHED

    @pytest.mark.asyncio
    async def test_resolved_events_are_served_from_memory(self):
        matcher, client, _, _ = make_matcher()
        await resolve(matcher)
        calls = len(client.event_calls)

        for _ in range(5):
            assert matcher.lookup(normalized())[0] == MATCHED

        assert len(client.event_calls) == calls
        stats = matcher.get_stats()
        assert stats["hits"] == 6  # five above plus the lookup inside resolve()
        assert stats["hit_rate"] == "85.71%"

    @pytest.mark.asyncio
    async def test_mapping_expires_after_its_ttl(self):
        matcher, _, _, clock = make_matcher(mapping_ttl_seconds=100)
        await resolve(matcher)

        clock.advance(101)

        assert matcher.lookup(normalized())[0] == PENDING

    @pytest.mark.asyncio
    async def test_a_rescheduled_event_is_matched_again(self):
        matcher, client, _, _ = make_matcher()
        await resolve(matcher)

        moved = normalized(starts=datetime(2026, 10, 1, 3, 30, tzinfo=timezone.utc))
        assert matcher.lookup(moved)[0] == PENDING

    @pytest.mark.asyncio
    async def test_changed_team_roles_are_matched_again(self):
        matcher, _, _, _ = make_matcher()
        await resolve(matcher)
        flipped = normalized(home="Chicago Cubs", away="San Diego Padres")
        assert matcher.lookup(flipped)[0] == PENDING

    @pytest.mark.asyncio
    async def test_mapping_is_dropped_when_its_markets_leave_the_index(self):
        matcher, _, index, _ = make_matcher()
        await resolve(matcher)

        del index.market_metadata[f"{CHC_SD}-SD"]

        assert matcher.lookup(normalized())[0] == PENDING

    @pytest.mark.asyncio
    async def test_tie_market_leaving_the_index_drops_the_mapping(self):
        matcher, _, index, _ = make_matcher({"KXEPLGAME": epl_game()})
        event = normalized(home="Newcastle United", away="Coventry City", sport="soccer",
                           date="2026-10-12", three_way=True,
                           starts=datetime(2026, 10, 12, 19, 0, tzinfo=timezone.utc))
        await resolve(matcher, event)
        del index.market_metadata["KXEPLGAME-26OCT12COVNEW-TIE"]
        assert matcher.lookup(event)[0] == PENDING

    @pytest.mark.asyncio
    async def test_rejected_event_is_never_retried_by_time(self):
        matcher, client, _, clock = make_matcher()
        event = normalized(home="Boston Red Sox", away="New York Yankees")
        await resolve(matcher, event)
        calls = len(client.event_calls)

        assert matcher.lookup(event)[0] == NO_MATCH
        assert matcher.get_stats()["no_match_returned"] == 2  # including resolve()'s own lookup

        clock.advance(7 * 24 * 3600)
        await matcher.resolve_pending_once()
        assert matcher.lookup(event)[0] == NO_MATCH
        assert len(client.event_calls) == calls

    @pytest.mark.asyncio
    async def test_rejected_event_stays_rejected_across_a_rebuild_that_lists_nothing_new(self):
        matcher, client, _, _ = make_matcher()
        event = normalized(home="Boston Red Sox", away="New York Yankees")
        await resolve(matcher, event)
        calls = len(client.event_calls)

        matcher.on_index_refreshed()

        assert matcher.lookup(event)[0] == NO_MATCH
        assert len(client.event_calls) == calls

    @pytest.mark.asyncio
    async def test_rejection_of_an_older_version_of_an_event_does_not_stick(self):
        matcher, _, _, _ = make_matcher()
        await resolve(matcher, normalized(home="Boston Red Sox", away="New York Yankees"))
        assert matcher.lookup(normalized())[0] == PENDING

    @pytest.mark.asyncio
    async def test_rejected_event_is_retried_and_matched_once_its_game_is_listed(self):
        matcher, _, index, _ = make_matcher()
        event = normalized(home="Boston Red Sox", away="New York Yankees")
        await resolve(matcher, event)
        rebuilt = build_index({"KXMLBGAME": mlb_game() + mlb_game(
            event="KXMLBGAME-26SEP302200NYYBOS", first="NYY", second="BOS", names=("New York Y", "Boston"),
        )})
        index.market_metadata = rebuilt.market_metadata
        index.fixtures = rebuilt.fixtures

        matcher.on_index_refreshed()

        assert matcher.lookup(event)[0] == PENDING
        await matcher.resolve_pending_once()
        state, resolution = matcher.lookup(event)
        assert state == MATCHED
        assert resolution.home_ticker == "KXMLBGAME-26SEP302200NYYBOS-BOS"

    @pytest.mark.asyncio
    async def test_index_refresh_rejects_a_previously_matched_ambiguous_game(self):
        matcher, _, index, _ = make_matcher()
        assert (await resolve(matcher))[0] == MATCHED
        rebuilt = build_index({"KXMLBGAME": mlb_game() + mlb_game(
            event="KXMLBGAME-26SEP302215CHCSD",
        )})
        index.market_metadata = rebuilt.market_metadata
        index.fixtures = rebuilt.fixtures

        matcher.on_index_refreshed()

        assert matcher.lookup(normalized())[0] == PENDING
        await matcher.resolve_pending_once()
        assert matcher.lookup(normalized())[0] == NO_MATCH
        assert matcher.get_stats()["rejections"] == {"ambiguous_doubleheader": 1}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("refresh_stage", ["event", "side"])
    async def test_index_refresh_during_resolution_cannot_restore_old_mapping(self, refresh_stage):
        matcher, client, _, _ = make_matcher()
        method_name = "match_events" if refresh_stage == "event" else "match_names"
        original = getattr(client, method_name)

        async def refresh_during_call(*args):
            response = await original(*args)
            matcher.on_index_refreshed()
            return response

        setattr(client, method_name, refresh_during_call)
        matcher.lookup(normalized())
        await matcher.resolve_pending_once()

        assert matcher.get_stats()["mapped_events"] == 0
        assert matcher.is_pending(1)
        setattr(client, method_name, original)
        await matcher.resolve_pending_once()
        assert matcher.lookup(normalized())[0] == MATCHED

    @pytest.mark.asyncio
    @pytest.mark.parametrize("refresh_stage", ["event", "side"])
    async def test_obsolete_request_failure_cannot_reject_after_refresh(self, refresh_stage):
        matcher, client, _, _ = make_matcher()
        method_name = "match_events" if refresh_stage == "event" else "match_names"
        original = getattr(client, method_name)

        async def fail_after_refresh(*args):
            matcher.on_index_refreshed()
            raise SportsMeldRequestError("obsolete payload")

        setattr(client, method_name, fail_after_refresh)
        matcher.lookup(normalized())
        await matcher.resolve_pending_once()
        assert matcher.lookup(normalized())[0] == PENDING
        assert matcher.get_stats()["rejections"] == {}
        setattr(client, method_name, original)
        await matcher.resolve_pending_once()
        assert matcher.lookup(normalized())[0] == MATCHED

    @pytest.mark.asyncio
    async def test_pruning_forgets_expired_mappings_but_keeps_rejections(self):
        matcher, _, _, clock = make_matcher(mapping_ttl_seconds=100)
        await resolve(matcher)
        await resolve(matcher, normalized("2", home="Boston Red Sox", away="New York Yankees"))
        assert matcher.get_stats()["mapped_events"] == 1
        assert matcher.get_stats()["unmatched_events"] == 1

        clock.advance(101)
        await matcher.resolve_pending_once()

        stats = matcher.get_stats()
        assert (stats["mapped_events"], stats["unmatched_events"]) == (0, 1)

    @pytest.mark.asyncio
    async def test_a_newer_update_survives_resolution_of_an_older_one(self):
        matcher, client, _, _ = make_matcher()
        old = normalized()
        matcher.lookup(old)

        async def update_during_call(sport, sources):
            matcher.lookup(normalized(starts=datetime(2026, 10, 1, 3, 30, tzinfo=timezone.utc)))
            return {"matched": []}

        client.match_events = update_during_call
        await matcher.resolve_pending_once()

        # The rejection of the old identity must not erase the newer queued update.
        assert matcher.is_pending(1)


class TestApiFailures:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("error", [SportsMeldError("down"), SportsMeldAuthError("token")])
    async def test_an_outage_keeps_events_queued_and_counts_the_failure(self, error):
        matcher, client, _, _ = make_matcher()
        client.event_error = error
        matcher.lookup(normalized())

        await matcher.resolve_pending_once()

        assert matcher.is_pending(1)
        stats = matcher.get_stats()
        assert stats["api_failures"] == 1
        assert stats["consecutive_failures"] == 1
        assert matcher._failure_backoff() == 2.0

        client.event_error = None
        await matcher.resolve_pending_once()

        assert matcher.lookup(normalized())[0] == MATCHED
        assert matcher.get_stats()["consecutive_failures"] == 0

    @pytest.mark.asyncio
    async def test_an_outage_counts_once_per_pass_and_keeps_every_group_queued(self):
        markets = {"KXMLBGAME": mlb_game(), "KXEPLGAME": epl_game()}
        matcher, client, _, _ = make_matcher(markets)
        client.event_error = SportsMeldError("down")
        matcher.lookup(normalized())
        matcher.lookup(normalized("2", home="Newcastle United", away="Coventry City", sport="soccer",
                                  date="2026-10-12", three_way=True))

        await matcher.resolve_pending_once()

        assert len(client.event_calls) == 2  # groups are sent concurrently
        stats = matcher.get_stats()
        assert stats["api_failures"] == 1 and stats["consecutive_failures"] == 1
        assert matcher.is_pending(1) and matcher.is_pending(2)

    @pytest.mark.parametrize("failures", [10, 1024, 1000000])
    @pytest.mark.parametrize("cap", [0.5, 5.0, 60.0])
    def test_backoff_is_capped(self, failures, cap):
        matcher, _, _, _ = make_matcher(max_failure_backoff_seconds=cap)
        matcher._consecutive_failures = failures
        assert matcher._failure_backoff() == cap

    @pytest.mark.parametrize("failures, expected", [(0, 1.0), (1, 2.0), (2, 4.0), (3, 5.0)])
    def test_backoff_grows_exponentially_until_cap(self, failures, expected):
        matcher, _, _, _ = make_matcher(max_failure_backoff_seconds=5)
        matcher._consecutive_failures = failures
        assert matcher._failure_backoff() == expected


class TestBackgroundTask:
    @pytest.mark.asyncio
    async def test_the_task_resolves_events_that_arrive_after_it_started(self):
        matcher, _, _, _ = make_matcher()
        await matcher.start()
        await matcher.start()  # a second start is harmless
        try:
            assert matcher.lookup(normalized())[0] == PENDING
            for _ in range(100):
                if matcher.lookup(normalized())[0] == MATCHED:
                    break
                await asyncio.sleep(0.01)
            assert matcher.lookup(normalized())[0] == MATCHED
        finally:
            await matcher.stop()
        await matcher.stop()  # stopping twice is harmless

    @pytest.mark.asyncio
    async def test_the_task_resolves_events_queued_before_it_started(self):
        matcher, _, _, _ = make_matcher()
        matcher.lookup(normalized())
        await matcher.start()
        try:
            for _ in range(100):
                if matcher.lookup(normalized())[0] == MATCHED:
                    break
                await asyncio.sleep(0.01)
            assert matcher.lookup(normalized())[0] == MATCHED
        finally:
            await matcher.stop()

    @pytest.mark.asyncio
    async def test_the_task_survives_an_unexpected_error_and_backs_off(self, monkeypatch):
        matcher, _, _, _ = make_matcher()
        real_sleep = asyncio.sleep
        waits = []

        async def fast_sleep(delay, *args, **kwargs):
            waits.append(delay)
            await real_sleep(0)

        monkeypatch.setattr(asyncio, "sleep", fast_sleep)
        original = matcher.resolve_pending_once
        failures = []

        async def flaky():
            if not failures:
                failures.append(1)
                raise RuntimeError("bug")
            await original()

        matcher.resolve_pending_once = flaky
        await matcher.start()
        try:
            matcher.lookup(normalized())
            for _ in range(200):
                if matcher.lookup(normalized())[0] == MATCHED:
                    break
                await real_sleep(0.005)
            assert matcher.lookup(normalized())[0] == MATCHED
        finally:
            await matcher.stop()

        assert failures == [1]
        assert 2.0 in waits  # backed off after the failed pass

    @pytest.mark.asyncio
    async def test_the_task_backs_off_while_the_api_is_down(self, monkeypatch):
        matcher, client, _, _ = make_matcher()
        real_sleep = asyncio.sleep
        waits = []

        async def fast_sleep(delay, *args, **kwargs):
            waits.append(delay)
            await real_sleep(0)

        monkeypatch.setattr(asyncio, "sleep", fast_sleep)
        client.event_error = SportsMeldError("down")
        matcher.lookup(normalized())
        await matcher.start()
        try:
            for _ in range(200):
                if 4.0 in waits:
                    break
                await real_sleep(0.005)
            client.event_error = None
            for _ in range(200):
                if matcher.lookup(normalized())[0] == MATCHED:
                    break
                await real_sleep(0.005)
        finally:
            await matcher.stop()

        assert 2.0 in waits and 4.0 in waits  # exponential
        assert matcher.lookup(normalized())[0] == MATCHED


def test_stats_are_json_friendly_and_start_empty():
    matcher, _, _, _ = make_matcher()
    stats = matcher.get_stats()
    assert stats["hit_rate"] == "0.00%"
    assert stats["rejections"] == {}
    assert stats["pending"] == 0
