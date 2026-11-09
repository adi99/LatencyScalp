"""SportsMeld matching of Pinnacle events to venue games."""
import asyncio
from datetime import datetime, timezone, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import main
from src.matching.pipeline import MarketMappingPipeline, PipelineConfig
from src.matching.sportsmeld_client import SportsMeldAuthError, SportsMeldError, SportsMeldRequestError
from src.matching.sportsmeld_matcher import (
    MATCHED,
    NO_MATCH,
    PENDING,
    sanitize_name,
    DUPLICATE_LISTING,
    VENUE_GAME_TAKEN,
)
from tests.sportsmeld_fakes import FakeSportsMeld, build_index, epl_game, mlb_game
from tests.main.orchestration_helpers import _bot
from tests.matching.sportsmeld_client_helpers import event
from tests.matching.joint_resolver_helpers import KALSHI_GAME, POLY_GAME, queue, setup, KALSHI_OTHER, OTHER
from tests.matching.sportsmeld_matcher_helpers import STARTS, make_matcher, normalized


CHC_SD = "KXMLBGAME-26SEP302200CHCSD"


async def resolve(matcher, event=None):
    """Queue an event, run one resolution pass, and look it up again."""
    event = event or normalized()
    state, _ = matcher.lookup(event)
    assert state == PENDING
    await matcher.resolve_pending_once()
    return matcher.lookup(event)


class TestSportsmeldMatcher:
    """Tests for SportsMeld-backed matching of Pinnacle events to Kalshi games."""

    @pytest.mark.asyncio
    async def test_new_event_is_pending_then_resolves_to_home_and_away_tickers(self):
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
    async def test_home_and_away_swapped_between_feeds_are_still_assigned_by_name(self):
        matcher, _, _, _ = make_matcher()
        state, resolution = await resolve(matcher, normalized(home="Chicago Cubs", away="San Diego Padres"))

        assert state == MATCHED
        assert resolution.home_ticker == f"{CHC_SD}-CHC"
        assert resolution.away_ticker == f"{CHC_SD}-SD"

    @pytest.mark.asyncio
    async def test_request_sent_to_sportsmeld_names_the_sport_sources_and_start_times(self):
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
    async def test_three_way_soccer_event_carries_its_tie_ticker(self):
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
    async def test_two_way_event_is_rejected_for_a_three_way_kalshi_game(self):
        matcher, _, _, _ = make_matcher({"KXEPLGAME": epl_game()})
        event = normalized(home="Newcastle United", away="Coventry City", sport="soccer",
                           date="2026-10-12", three_way=False)

        state, _ = await resolve(matcher, event)

        assert state == NO_MATCH
        assert matcher.get_stats()["rejections"] == {"market_type_mismatch": 1}

    @pytest.mark.asyncio
    async def test_three_way_event_is_rejected_for_a_two_way_kalshi_game(self):
        matcher, _, _, _ = make_matcher()
        state, _ = await resolve(matcher, normalized(three_way=True))
        assert state == NO_MATCH
        assert matcher.get_stats()["rejections"] == {"market_type_mismatch": 1}

    @pytest.mark.asyncio
    async def test_event_with_no_kalshi_game_that_day_is_rejected_without_calling_the_api(self):
        matcher, client, _, _ = make_matcher()
        state, _ = await resolve(matcher, normalized(date="2026-10-05"))

        assert state == NO_MATCH
        assert client.event_calls == []
        assert matcher.get_stats()["rejections"] == {"no_kalshi_fixture": 1}

    @pytest.mark.asyncio
    async def test_event_sportsmeld_cannot_match_is_rejected(self):
        matcher, client, _, _ = make_matcher()
        state, _ = await resolve(matcher, normalized(home="Boston Red Sox", away="New York Yankees"))

        assert state == NO_MATCH
        assert matcher.get_stats()["rejections"] == {"no_match": 1}
        assert client.name_calls == []

    @pytest.mark.asyncio
    async def test_event_matching_two_kalshi_games_is_ambiguous_and_rejected(self):
        markets = mlb_game() + mlb_game("KXMLBGAME-26SEP302000BOSNYY", "BOS", "NYY", ("Boston", "New York Y"))
        matcher, client, _, _ = make_matcher({"KXMLBGAME": markets})
        client.match_everything = True

        state, _ = await resolve(matcher)

        assert state == NO_MATCH
        assert matcher.get_stats()["rejections"] == {"ambiguous_event": 1}

    @pytest.mark.asyncio
    async def test_malformed_clusters_in_a_response_are_ignored(self):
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
    async def test_ids_outside_the_request_are_ignored(self):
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

    def test_stats_are_json_friendly_and_start_empty(self):
        matcher, _, _, _ = make_matcher()
        stats = matcher.get_stats()
        assert stats["hit_rate"] == "0.00%"
        assert stats["rejections"] == {}
        assert stats["pending"] == 0


FIRST, COPY = normalized("1"), normalized("9")  # same game, two Pinnodds ids


class TestMatchingDuplicateListings:
    """A venue game belongs to one Pinnacle event, even when Pinnodds lists the game twice.

Pinnodds lists some games under two event ids with identical prices (e.g. Nocerina
v Turris as 1637879409 and 1637879404). SportsMeld pairs only one copy per request,
and across requests both copies would map to the same venue game."""

    @pytest.mark.asyncio
    async def test_two_listings_in_one_batch_send_one_row_and_the_copy_defers_to_it(self):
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
    async def test_a_copy_seen_after_the_game_is_matched_is_rejected_without_a_request(self):
        matcher, client, _, _ = make_matcher()
        matcher.lookup(FIRST)
        await matcher.resolve_pending_once()
        calls = (len(client.event_calls), len(client.name_calls))

        assert matcher.lookup(COPY)[0] == PENDING
        await matcher.resolve_pending_once()

        assert (len(client.event_calls), len(client.name_calls)) == calls
        assert matcher.lookup(COPY)[0] == NO_MATCH and matcher.duplicate_of("9") == "1"

    @pytest.mark.asyncio
    async def test_a_copy_matched_in_a_later_batch_cannot_take_the_venue_game(self):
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
    async def test_a_different_game_claiming_a_taken_venue_game_is_not_trusted(self):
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
    async def test_the_copy_takes_over_once_the_holder_loses_its_mapping(self):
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
    async def test_a_copy_of_an_unmatched_game_is_not_held_forever(self):
        matcher, _, _, _ = make_matcher()
        boston, boston_copy = (normalized(i, home="Boston Red Sox", away="New York Yankees") for i in ("2", "8"))
        matcher.lookup(boston)
        matcher.lookup(boston_copy)
        await matcher.resolve_pending_once()

        assert matcher.lookup(boston)[0] == NO_MATCH
        # Its holder is neither matched nor queued, so the copy is answered on its own.
        assert matcher.lookup(boston_copy)[0] == PENDING

    @pytest.mark.asyncio
    async def test_both_venues_send_each_game_once_and_agree_on_the_holder(self):
        resolver, kalshi, poly, client = setup([KALSHI_GAME], [POLY_GAME])
        queue(kalshi, poly, events=(event("1"), event("9")))

        await resolver.resolve_pending_once()

        assert len(client.event_calls) == 2  # one per venue
        assert all([row["id"] for row in call["sources"][0]["events"]] == ["1"] for call in client.event_calls)
        assert kalshi.lookup(event("1"))[0] == poly.lookup(event("1"))[0] == MATCHED
        assert kalshi.duplicate_of("9") == poly.duplicate_of("9") == "1"

    @pytest.mark.asyncio
    async def test_the_pipeline_and_polymarket_report_duplicates(self):
        from tests.polymarket_venue.observer_helpers import two_way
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


NYY_BOS = "KXMLBGAME-26SEP302200NYYBOS"


BOSTON = normalized("2", home="Boston Red Sox", away="New York Yankees")


def two_games():
    return {"KXMLBGAME": mlb_game() + mlb_game(
        event=NYY_BOS, first="NYY", second="BOS", names=("New York Y", "Boston"),
    )}


def rebuild(index, markets):
    rebuilt = build_index(markets)
    index.market_metadata = rebuilt.market_metadata
    index.fixtures = rebuilt.fixtures


class RefusesEvent:
    """Wraps a fake: refuses any event request that carries the given Pinnacle id."""

    def __init__(self, client, event_id):
        self.client, self.event_id = client, event_id
        self.original = client.match_events

    async def __call__(self, sport, sources):
        if any(row["id"] == self.event_id for row in sources[0]["events"]):
            self.client.event_calls.append({"sport": sport, "sources": sources})
            raise SportsMeldRequestError("422", detail="invalid row", status=422)
        return await self.original(sport, sources)


# --- New Kalshi markets get their order books followed ------------------------------


def bot_with(subscribed, indexed):
    return SimpleNamespace(
        kalshi_client=SimpleNamespace(
            stream_ws=SimpleNamespace(subscribed_tickers=set(subscribed)),
            subscribe_orderbook=AsyncMock(),
        ),
        mapping_pipeline=SimpleNamespace(market_index=SimpleNamespace(
            market_metadata={ticker: {} for ticker in indexed},
        )),
    )


class TestMatchingRefreshAndRejections:
    """Index rebuilds keep valid mappings; refused SportsMeld requests are isolated and retried."""

    # --- Rebuilds keep mappings that are still valid ---------------------------------


    @pytest.mark.asyncio
    async def test_a_rebuild_keeps_a_mapping_whose_markets_are_unchanged(self):
        matcher, client, index, _ = make_matcher()
        assert (await resolve(matcher))[0] == MATCHED
        calls = (len(client.event_calls), len(client.name_calls))

        rebuild(index, {"KXMLBGAME": mlb_game()})
        matcher.on_index_refreshed()

        state, resolution = matcher.lookup(normalized())
        assert state == MATCHED and resolution.event_ticker == CHC_SD
        assert (len(client.event_calls), len(client.name_calls)) == calls  # no SportsMeld calls
        assert matcher.get_stats()["mappings_kept_on_refresh"] == 1

    @pytest.mark.asyncio
    async def test_a_rebuild_listing_an_unrelated_game_keeps_the_mapping(self):
        matcher, _, index, _ = make_matcher()
        await resolve(matcher)

        rebuild(index, two_games())
        matcher.on_index_refreshed()

        assert matcher.lookup(normalized())[0] == MATCHED

    @pytest.mark.asyncio
    async def test_a_rebuild_that_delists_the_game_drops_the_mapping(self):
        matcher, _, index, _ = make_matcher(two_games())
        await resolve(matcher)

        rebuild(index, {"KXMLBGAME": two_games()["KXMLBGAME"][2:]})  # only NYY-BOS left
        matcher.on_index_refreshed()

        assert matcher.lookup(normalized())[0] == PENDING

    @pytest.mark.asyncio
    async def test_a_rebuild_that_changes_nothing_keeps_a_rejection_and_a_new_game_lifts_it(self):
        matcher, client, index, _ = make_matcher()
        await resolve(matcher, BOSTON)
        rebuild(index, {"KXMLBGAME": mlb_game()})
        matcher.on_index_refreshed()
        assert matcher.lookup(BOSTON)[0] == NO_MATCH

        rebuild(index, two_games())
        matcher.on_index_refreshed()
        assert matcher.lookup(BOSTON)[0] == PENDING
        await matcher.resolve_pending_once()
        assert matcher.lookup(BOSTON)[0] == MATCHED

    @pytest.mark.asyncio
    async def test_an_event_with_no_game_on_its_date_is_retried_once_one_is_listed(self):
        matcher, _, index, _ = make_matcher({"KXMLBGAME": []})
        state, _ = await resolve(matcher)
        assert state == NO_MATCH
        assert matcher.get_stats()["rejections"] == {"no_kalshi_fixture": 1}

        rebuild(index, {"KXMLBGAME": mlb_game()})
        matcher.on_index_refreshed()

        assert matcher.lookup(normalized())[0] == PENDING
        await matcher.resolve_pending_once()
        assert matcher.lookup(normalized())[0] == MATCHED

    # --- Refused requests -------------------------------------------------------------


    @pytest.mark.asyncio
    async def test_a_refused_event_request_is_retried_after_the_cooldown_only(self):
        matcher, client, _, clock = make_matcher(request_error_retry_seconds=60)
        client.event_error = SportsMeldRequestError("422")
        assert (await resolve(matcher))[0] == NO_MATCH

        clock.advance(59)
        assert matcher.lookup(normalized())[0] == NO_MATCH

        client.event_error = None
        clock.advance(2)
        assert matcher.lookup(normalized())[0] == PENDING
        await matcher.resolve_pending_once()
        assert matcher.lookup(normalized())[0] == MATCHED

    @pytest.mark.asyncio
    async def test_a_refused_side_request_is_retried_after_the_cooldown(self):
        matcher, client, _, clock = make_matcher(request_error_retry_seconds=60)
        client.name_error = SportsMeldRequestError("bad")
        assert (await resolve(matcher))[0] == NO_MATCH
        assert matcher.get_stats()["rejections"] == {"side_request_rejected": 1}

        client.name_error = None
        clock.advance(61)
        assert matcher.lookup(normalized())[0] == PENDING
        await matcher.resolve_pending_once()
        assert matcher.lookup(normalized())[0] == MATCHED

    @pytest.mark.asyncio
    async def test_a_wrong_answer_is_still_final_and_not_retried_by_time(self):
        matcher, client, _, clock = make_matcher()
        client.ambiguous_names = {"San Diego"}
        assert (await resolve(matcher))[0] == NO_MATCH
        clock.advance(24 * 3600)
        assert matcher.lookup(normalized())[0] == NO_MATCH

    @pytest.mark.asyncio
    async def test_one_refused_event_does_not_reject_the_others_sent_with_it(self):
        matcher, client, _, _ = make_matcher(two_games())
        client.match_events = RefusesEvent(client, "2")
        good = normalized()
        assert matcher.lookup(good)[0] == PENDING
        assert matcher.lookup(BOSTON)[0] == PENDING

        await matcher.resolve_pending_once()

        assert matcher.lookup(good)[0] == MATCHED
        assert matcher.lookup(BOSTON)[0] == NO_MATCH
        stats = matcher.get_stats()
        assert stats["rejections"] == {"request_rejected": 1}
        assert stats["request_splits"] == 1
        assert stats["consecutive_failures"] == 0

    @pytest.mark.asyncio
    async def test_an_outage_while_splitting_leaves_the_events_queued(self):
        matcher, client, _, _ = make_matcher(two_games())
        refuse = RefusesEvent(client, "2")
        outage = {"on": False}

        async def refuse_then_fail(sport, sources):
            if outage["on"]:
                raise SportsMeldError("down")
            outage["on"] = True
            return await refuse(sport, sources)

        client.match_events = refuse_then_fail
        matcher.lookup(normalized())
        matcher.lookup(BOSTON)

        await matcher.resolve_pending_once()

        assert matcher.is_pending(1) and matcher.is_pending(2)
        assert matcher.get_stats()["rejections"] == {}
        assert matcher.get_stats()["consecutive_failures"] == 1

    @pytest.mark.asyncio
    async def test_a_refusal_answered_for_an_old_index_is_ignored(self):
        matcher, client, _, _ = make_matcher(two_games())

        async def refresh_then_refuse(sport, sources):
            matcher.on_index_refreshed()
            raise SportsMeldRequestError("422")

        client.match_events = refresh_then_refuse
        matcher.lookup(normalized())
        matcher.lookup(BOSTON)
        await matcher.resolve_pending_once()

        assert matcher.is_pending(1) and matcher.is_pending(2)
        assert matcher.get_stats()["request_splits"] == 0

    @pytest.mark.asyncio
    async def test_a_refused_joint_request_is_isolated_per_venue(self):
        resolver, kalshi, poly, client = setup([KALSHI_GAME, KALSHI_OTHER], [POLY_GAME])
        original = client.match_events

        async def refuse_boston(sport, sources):
            if any(row["id"] == "2" for row in sources[0]["events"]):
                client.event_calls.append({"sport": sport, "sources": sources})
                raise SportsMeldRequestError("422", detail="invalid row", status=422)
            return await original(sport, sources)

        client.match_events = refuse_boston
        queue(kalshi, poly, events=(event(), OTHER))

        await resolver.resolve_pending_once()

        # The game sent alongside the refused row still matches on both venues.
        assert kalshi.lookup(event())[0] == poly.lookup(event())[0] == MATCHED
        assert kalshi.lookup(OTHER)[0] == NO_MATCH
        assert kalshi.get_stats()["rejections"] == {"request_rejected": 1}

    @pytest.mark.asyncio
    async def test_markets_added_by_a_rebuild_are_subscribed_in_batches(self):
        new = [f"KX-{i}" for i in range(150)]
        bot = bot_with(["KX-OLD"], ["KX-OLD", *new])

        await main.LatencyBot._subscribe_new_orderbooks(bot)

        batches = [call.args[0] for call in bot.kalshi_client.subscribe_orderbook.await_args_list]
        assert batches == [new[:100], new[100:]]

    @pytest.mark.asyncio
    async def test_a_rebuild_with_no_new_markets_subscribes_nothing(self):
        bot = bot_with(["KX-OLD"], ["KX-OLD"])
        await main.LatencyBot._subscribe_new_orderbooks(bot)
        bot.kalshi_client.subscribe_orderbook.assert_not_awaited()

    def test_the_bot_follows_new_markets_after_each_rebuild(self, monkeypatch):
        from tests.main.startup_helpers import _replace_components

        _replace_components(monkeypatch)
        monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
        monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
        monkeypatch.setattr(main.Config, "KALSHI_MARKET_INDEX_REFRESH_SECONDS", 120.0)

        bot = main.LatencyBot()

        pipeline_config = main.MarketMappingPipeline.call_args.kwargs["config"]
        assert pipeline_config.index_refresh_seconds == 120.0
        assert bot.mapping_pipeline.on_index_rebuilt == bot._subscribe_new_orderbooks


# --- the engine remembers pending alerts and evaluates them on the answer ---------------

ALERT = {"id": "e1", "home": "Home", "away": "Away"}


def _engine():
    bot = _bot()
    bot.running = True
    return bot


class TestMatchResolutionReevaluation:
    """An alert that found its game pending in SportsMeld is evaluated the moment the match lands."""

    # --- the matcher announces each match ------------------------------------------------

    @pytest.mark.asyncio
    async def test_listeners_hear_each_resolved_event_once_and_failures_are_contained(self):
        matcher, client, _, _ = make_matcher()
        heard = []
        matcher.on_resolved(heard.append)
        matcher.on_resolved(Mock(side_effect=RuntimeError("listener")))  # logged, never raised
        assert matcher.lookup(normalized())[0] == PENDING
        await matcher.resolve_pending_once()
        assert heard == ["1"] and matcher.lookup(normalized())[0] == MATCHED

        matcher.lookup(normalized("2", home="Nobody", away="Else"))  # SportsMeld finds no game
        await matcher.resolve_pending_once()
        assert heard == ["1"]  # only matches are announced

    @pytest.mark.asyncio
    async def test_the_polymarket_matcher_forwards_resolutions(self):
        from tests.test_polymarket_sportsmeld_matching import catalog_of, matcher_for
        from tests.polymarket_venue.observer_helpers import two_way
        from tests.test_polymarket_sportsmeld_matching import normalized as pm_event

        matcher, _ = matcher_for(catalog_of([two_way()]))
        heard = []
        matcher.on_resolved(heard.append)
        matcher.match(pm_event())
        await matcher.sportsmeld.resolve_pending_once()
        assert heard == ["p1"]

    def test_pending_alerts_are_kept_per_game_and_venue_and_bounded(self, monkeypatch):
        bot = _engine()
        bot._remember_pending_alert("kalshi", {"home": "no id"})  # nothing to key it by
        assert not bot._pending_alerts
        bot._remember_pending_alert("kalshi", ALERT)
        newer = {**ALERT, "seq": 2}
        bot._remember_pending_alert("kalshi", newer)  # the newest alert replaces the older one
        bot._remember_pending_alert("polymarket", ALERT)
        assert bot._pending_alerts == {("kalshi", "e1"): newer, ("polymarket", "e1"): ALERT}

        monkeypatch.setattr(main, "MAX_PENDING_ALERTS", 2)
        bot._remember_pending_alert("kalshi", {"id": "e2"})
        assert list(bot._pending_alerts) == [("polymarket", "e1"), ("kalshi", "e2")]  # oldest evicted

        bot._forget_pending_alerts({"id": "e2"})
        bot._forget_pending_alerts({"home": "no id"})
        assert list(bot._pending_alerts) == [("polymarket", "e1")]

    @pytest.mark.asyncio
    async def test_a_new_alert_supersedes_the_pending_one_and_is_evaluated(self):
        bot = _engine()
        bot._remember_pending_alert("kalshi", ALERT)
        bot._evaluate_alert = AsyncMock()
        await bot.handle_odds_update({**ALERT, "seq": 2})
        assert not bot._pending_alerts  # the new alert is evaluated (and re-queued if still pending)
        assert bot._evaluate_alert.await_args.args[0]["seq"] == 2

    @pytest.mark.asyncio
    async def test_the_kalshi_pending_branch_remembers_the_alert(self, monkeypatch):
        bot = _engine()
        bot.circuit_breaker.call.return_value = None
        bot.mapping_pipeline.is_match_pending.return_value = True
        bot._capture_rejection = AsyncMock()
        await bot.handle_odds_update(ALERT)
        assert ("kalshi", "e1") in bot._pending_alerts

    @pytest.mark.asyncio
    async def test_the_polymarket_pending_branch_remembers_the_alert(self):
        bot = _engine()
        bot._normalized_events = {"e1": {"event_id": "e1", "fair_home_prob": .6, "fair_away_prob": .4}}
        bot.polymarket = SimpleNamespace(matcher=SimpleNamespace(match=Mock(return_value=(None, "pending"))))
        bot._capture_rejection = AsyncMock()
        assert await bot._polymarket_candidate(ALERT, "home") is None
        assert ("polymarket", "e1") in bot._pending_alerts
        bot._capture_rejection.assert_awaited_with("polymarket_pending", event_id="e1", role="home")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("venue", ["kalshi", "polymarket"])
    async def test_the_answer_evaluates_the_pending_alert_on_that_venue_only(self, venue):
        bot = _engine()
        bot._remember_pending_alert(venue, ALERT)
        bot._evaluate_alert = AsyncMock()
        bot._on_match_resolved(venue, "e1")
        await asyncio.gather(*list(bot._reevaluation_tasks))
        bot._evaluate_alert.assert_awaited_once()
        evaluated = bot._evaluate_alert.await_args
        assert evaluated.kwargs == {"only_venue": venue}
        # The alert waited for this match, so it carries when the match landed.
        matched_at = evaluated.args[0].pop("_market_matched_at")
        assert isinstance(matched_at, float) and evaluated.args[0] == ALERT
        assert not bot._pending_alerts and not bot._reevaluation_tasks
        capture = bot.event_recorder.capture.await_args
        assert capture.args[0] == "match_resolved_reevaluation" and capture.kwargs["payload"]["venue"] == venue

    def test_answers_with_nothing_pending_or_after_shutdown_do_nothing(self):
        bot = _engine()
        bot._on_match_resolved("kalshi", "e1")  # nothing pending for it
        bot._remember_pending_alert("kalshi", ALERT)
        bot.running = False
        bot._on_match_resolved("kalshi", "e1")
        assert not bot._reevaluation_tasks and not bot._pending_alerts

    @pytest.mark.asyncio
    async def test_a_kalshi_reevaluation_skips_the_polymarket_pass_and_vice_versa(self):
        bot = _engine()
        bot.polymarket = SimpleNamespace()
        bot._evaluate_polymarket_only = AsyncMock()
        bot.circuit_breaker.call.return_value = None
        bot.mapping_pipeline.is_match_pending.return_value = False
        bot._capture_rejection = AsyncMock()

        await bot._evaluate_alert(ALERT, only_venue="kalshi")
        bot.circuit_breaker.call.assert_awaited_once()  # the Kalshi path ran
        bot._evaluate_polymarket_only.assert_not_awaited()

        bot.circuit_breaker.call.reset_mock()
        await bot._evaluate_alert(ALERT, only_venue="polymarket")
        bot.circuit_breaker.call.assert_not_awaited()  # Kalshi already decided on this alert
        bot._evaluate_polymarket_only.assert_awaited_once_with(ALERT, set())

    @pytest.mark.asyncio
    async def test_shutdown_cancels_reevaluations_in_flight(self, monkeypatch):
        bot = _bot()
        blocker = asyncio.Event()

        async def slow():
            await blocker.wait()

        task = asyncio.create_task(slow())
        bot._reevaluation_tasks = {task}
        bot.load_kalshi_markets = AsyncMock()
        for name in ("_cache_cleanup_loop", "_stats_logging_loop", "_kill_switch_loop", "_restore_exit_monitor_state"):
            setattr(bot, name, AsyncMock())
        monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "standby")
        # Standby stays alive until shutdown is requested (covered by
        # test_a_standby_opens_no_drop_stream_and_spends_no_rest_budget); this
        # test exercises startup and cleanup, not that wait.
        bot._wait_for_shutdown = AsyncMock()
        await bot.run()
        assert task.cancelled()

    # --- wiring ---------------------------------------------------------------------------

    def test_engine_listens_for_matches_on_both_venues(self, monkeypatch):
        from tests.main.orchestration_helpers import _init

        bot, instances = _init(monkeypatch)
        kalshi_listener = instances["MarketMappingPipeline"].matcher.on_resolved.call_args.args[0]
        bot._on_match_resolved = Mock()
        kalshi_listener("e1")
        bot._on_match_resolved.assert_called_with("kalshi", "e1")
        assert bot.polymarket.matcher.sportsmeld._resolution_listeners  # Polymarket's matcher too
        bot.polymarket.matcher.sportsmeld._resolution_listeners[0]("e2")
        bot._on_match_resolved.assert_called_with("polymarket", "e2")

    def test_replay_mode_keeps_its_recorded_decisions(self, monkeypatch):
        from tests.main.startup_helpers import _replace_components

        instances = _replace_components(monkeypatch)
        monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
        monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
        monkeypatch.setattr(main.Config, "OPERATING_MODE", "replay")
        main.LatencyBot()
        instances["MarketMappingPipeline"].matcher.on_resolved.assert_not_called()

    @pytest.mark.asyncio
    async def test_evaluations_record_operating_mode_and_the_alerts_sport(self):
        bot = _engine()

        async def evaluate(odds_data, *, only_venue=None):
            await bot._capture_rejection("edge_below_threshold", ticker="T")
        bot._evaluate_alert_venues = evaluate
        await bot._evaluate_alert({**ALERT, "sport_id": 3})
        recorded = bot.event_recorder.capture.await_args.kwargs["normalized"]
        assert recorded["sport"] == "basketball"
        assert recorded["operating_mode"] == main.Config.OPERATING_MODE
        # The sport is scoped to that alert's evaluation.
        await bot._capture_rejection("outside_an_alert")
        assert bot.event_recorder.capture.await_args.kwargs["normalized"]["sport"] is None
