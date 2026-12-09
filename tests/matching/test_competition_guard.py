"""Youth, reserve and women's games never take a senior men's Kalshi market.

Regression for 8 Dec 2026: Pinnacle's UEFA Youth League U19 game "Aston Villa
vs Paris Saint-Germain" (14:00 UTC) was matched to Kalshi's Champions League
game KXUCLGAME-26DEC08AVLPSG (20:00 UTC). The U19 price (Villa about 79%)
made a fake 47-cent edge against Kalshi's 27-cent senior market.
"""
from datetime import datetime, timezone

import pytest

from src.matching.sports import competition_conflict, competition_levels
from src.matching.sportsmeld_matcher import (
    COMPETITION_MISMATCH,
    MATCHED,
    NO_MATCH,
    NOT_LISTED_REASONS,
    START_TIME_MISMATCH,
)
from tests.matching.sportsmeld_matcher_helpers import make_matcher, normalized
from tests.matching.test_sportsmeld_matcher import resolve
from tests.sportsmeld_fakes import epl_game

KICK_OFF = datetime(2026, 10, 12, 19, 0, tzinfo=timezone.utc)  # epl_game expires 22:00 UTC


def premier_league_event(league, *, starts=KICK_OFF, home="Newcastle United", away="Coventry City"):
    return normalized(home=home, away=away, sport="soccer", date="2026-10-12",
                      three_way=True, starts=starts, league=league)


class TestCompetitionLevels:
    @pytest.mark.parametrize("text, levels", [
        ("UEFA - Youth League U19", {"youth"}),
        ("England - Premier League 2", {"youth"}),
        ("Italy - Primavera 1", {"youth"}),
        ("Spain - Segunda Federacion Reserves", {"reserve"}),
        ("England - Women Super League", {"women"}),
        ("Chelsea (W)", {"women"}),
        ("Spain - Liga F Femenina", {"women"}),
        ("UEFA - Champions League", set()),
        ("England - Premier League", set()),
        ("USA - WNBA", set()),
    ])
    def test_markers(self, text, levels):
        assert competition_levels(text) == frozenset(levels)


class TestCompetitionConflict:
    def test_youth_league_cannot_be_a_senior_champions_league_game(self):
        assert competition_conflict(
            "soccer", "UEFA - Youth League U19", ("Aston Villa", "Paris Saint-Germain"),
            "KXUCLGAME", ("Aston Villa", "Paris Saint-Germain"),
        ) == "youth_or_reserve_competition"

    def test_womens_league_cannot_be_a_mens_series_game(self):
        assert competition_conflict(
            "soccer", "England - Women Super League", ("Arsenal", "Chelsea"),
            "KXEPLGAME", ("Arsenal", "Chelsea"),
        ) == "women_competition"

    def test_womens_tennis_matches_a_womens_series(self):
        assert competition_conflict(
            "tennis", "ITF Women - W35 Lima", ("Ana Lopez", "Maria Ruiz"),
            "KXITFWMATCH", ("Ana Lopez", "Maria Ruiz"),
        ) is None

    def test_a_club_named_juniors_is_still_a_senior_club(self):
        assert competition_conflict(
            "soccer", "Argentina - Liga Profesional", ("Boca Juniors", "River Plate"),
            "KXUCLGAME", ("Boca Juniors", "River Plate"),
        ) is None

    def test_an_esports_junior_team_matches_its_own_kalshi_name(self):
        assert competition_conflict(
            "esports_dota2", "Dota 2 - CCT Europe", ("NAVI Junior", "Prestige"),
            "KXDOTA2GAME", ("NAVI Junior", "Prestige"),
        ) is None

    def test_a_marked_team_never_matches_an_unmarked_kalshi_name(self):
        assert competition_conflict(
            "esports_dota2", "Dota 2 - CCT Europe", ("NAVI Junior", "Prestige"),
            "KXDOTA2GAME", ("NAVI", "Prestige"),
        ) == "team_level_mismatch"


class TestMatcherRejectsOtherCompetitions:
    @pytest.mark.asyncio
    async def test_senior_league_game_is_matched(self):
        matcher, _, _, _ = make_matcher({"KXEPLGAME": epl_game()})
        state, _ = await resolve(matcher, premier_league_event("England - Premier League"))
        assert state == MATCHED

    @pytest.mark.asyncio
    @pytest.mark.parametrize("league", [
        "UEFA - Youth League U19", "England - Premier League 2", "England - Women Super League",
    ])
    async def test_youth_reserve_and_womens_games_are_not_listed(self, league):
        matcher, _, _, _ = make_matcher({"KXEPLGAME": epl_game()})
        event = premier_league_event(league)

        state, _ = await resolve(matcher, event)

        assert state == NO_MATCH
        assert matcher.get_stats()["rejections"] == {COMPETITION_MISMATCH: 1}
        # A verdict that Kalshi does not list the game, so the unmapped-event
        # kill switch is not fed by every youth fixture.
        assert matcher.rejection_reason(event["event_id"]) in NOT_LISTED_REASONS

    @pytest.mark.asyncio
    async def test_youth_rejection_leaves_the_senior_game_its_market(self):
        matcher, _, _, _ = make_matcher({"KXEPLGAME": epl_game()})
        youth = premier_league_event("UEFA - Youth League U19")
        senior = {**premier_league_event("England - Premier League"), "event_id": "2"}

        assert (await resolve(matcher, youth))[0] == NO_MATCH
        state, resolution = await resolve(matcher, senior)

        assert state == MATCHED and resolution.event_ticker == "KXEPLGAME-26OCT12COVNEW"

    @pytest.mark.asyncio
    async def test_an_unmarked_afternoon_game_is_not_the_evening_match(self):
        # Even without a league marker, a 13:00 start is not Kalshi's
        # estimated 19:00 kick-off (expected expiration 22:00 minus 3 hours).
        matcher, _, _, _ = make_matcher({"KXEPLGAME": epl_game()})
        event = premier_league_event("England - Premier League",
                                     starts=datetime(2026, 10, 12, 13, 0, tzinfo=timezone.utc))

        state, _ = await resolve(matcher, event)

        assert state == NO_MATCH
        assert matcher.get_stats()["rejections"] == {START_TIME_MISMATCH: 1}
