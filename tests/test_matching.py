"""Tests for current market matching logic."""

from datetime import datetime, timezone

import pytest

from src.matching.cache_manager import CacheEntry, CacheManager
from src.matching.matcher import MarketMatcher, MatchResult
from src.matching.side_assigner import SideAssignment, SideAssigner, validate_side_assignment


class FakeMarketIndex:
    """Minimal market index for MarketMatcher unit tests."""

    def __init__(self):
        self.tickers = [
            "KXNBA-26MAY11GSWLAL-GSW",
            "KXNBA-26MAY11GSWLAL-LAL",
        ]
        self.metadata = {
            ticker: {
                "event_ticker": "KXNBA-26MAY11GSWLAL",
                "series_ticker": "KXNBA",
                "game_date_et": "2026-05-11",
            }
            for ticker in self.tickers
        }
        self.closing_soon = False

    def lookup_by_composite_key(self, sport, away_code, home_code, game_date_et, game_number=1):
        if (sport, away_code, home_code, game_date_et, game_number) == (
            "KXNBA",
            "GSW",
            "LAL",
            "2026-05-11",
            1,
        ):
            return self.tickers
        return []

    def get_market_metadata(self, ticker):
        return self.metadata.get(ticker)

    def is_market_closing_soon(self, ticker, buffer_seconds):
        if ticker not in self.metadata:
            raise ValueError(f"Unknown ticker: {ticker}")
        return self.closing_soon


class TestMarketMatcher:
    """Test production MarketMatcher behavior."""

    def setup_method(self):
        self.index = FakeMarketIndex()
        self.matcher = MarketMatcher(self.index)

    def test_tier1_direct_lookup_matches_by_team_codes(self):
        result = self.matcher._tier1_direct_lookup(
            sport="KXNBA",
            home_cleaned="los angeles lakers",
            away_cleaned="golden state warriors",
            game_date_et="2026-05-11",
        )

        assert isinstance(result, MatchResult)
        assert result.tickers == self.index.tickers
        assert result.confidence == "high"
        assert result.tier == 1
        assert result.event_ticker == "KXNBA-26MAY11GSWLAL"

    def test_tier1_direct_lookup_rejects_unknown_teams(self):
        result = self.matcher._tier1_direct_lookup(
            sport="KXNBA",
            home_cleaned="unknown home",
            away_cleaned="golden state warriors",
            game_date_et="2026-05-11",
        )

        assert result is None

    def test_validate_ticker_teams_requires_expected_suffixes(self):
        assert self.matcher._validate_ticker_teams(
            self.index.tickers,
            {"GSW", "LAL"},
        )
        assert not self.matcher._validate_ticker_teams(
            self.index.tickers,
            {"BOS", "MIA"},
        )

    @pytest.mark.asyncio
    async def test_match_uses_tier1_and_updates_stats(self):
        normalized_event = {
            "event_id": "pinnacle-1",
            "sport": "KXNBA",
            "home_name_cleaned": "los angeles lakers",
            "away_name_cleaned": "golden state warriors",
            "game_date_et": "2026-05-11",
            "home_name_original": "Los Angeles Lakers",
            "away_name_original": "Golden State Warriors",
        }

        result = await self.matcher.match(normalized_event)
        stats = await self.matcher.get_stats()

        assert result is not None
        assert result.tier == 1
        assert result.tickers == self.index.tickers
        assert stats["total_attempts"] == 1
        assert stats["tier1_hits"] == 1

    def test_tier1_direct_lookup_uses_game_number_for_doubleheaders(self):
        class DoubleheaderIndex:
            def __init__(self):
                self.calls = []
                self.game2_tickers = [
                    "KXMLB-26JUL041900NYYBOS-NYY",
                    "KXMLB-26JUL041900NYYBOS-BOS",
                ]

            def lookup_by_composite_key(self, sport, away_code, home_code, game_date_et, game_number=1):
                self.calls.append((sport, away_code, home_code, game_date_et, game_number))
                if (sport, away_code, home_code, game_date_et, game_number) == (
                    "KXMLB",
                    "NYY",
                    "BOS",
                    "2026-07-04",
                    2,
                ):
                    return self.game2_tickers
                return []

            def get_market_metadata(self, ticker):
                return {"event_ticker": "KXMLB-26JUL041900NYYBOS"}

            def is_market_closing_soon(self, ticker, buffer_seconds):
                return False

        index = DoubleheaderIndex()
        matcher = MarketMatcher(index)

        result = matcher._tier1_direct_lookup(
            sport="KXMLB",
            home_cleaned="boston red sox",
            away_cleaned="new york yankees",
            game_date_et="2026-07-04",
            game_number=2,
        )

        assert result is not None
        assert result.tickers == index.game2_tickers
        assert all(call[-1] == 2 for call in index.calls)

    def test_tier2_fuzzy_match_filters_candidates_by_sport_and_date(self):
        class RepeatedMatchupIndex:
            def __init__(self):
                self.old_tickers = [
                    "KXMLB-26JUL03NYYBOS-NYY",
                    "KXMLB-26JUL03NYYBOS-BOS",
                ]
                self.target_tickers = [
                    "KXMLB-26JUL04NYYBOS-NYY",
                    "KXMLB-26JUL04NYYBOS-BOS",
                ]
                self.metadata = {
                    self.old_tickers[0]: {
                        "event_ticker": "KXMLB-26JUL03NYYBOS",
                        "series_ticker": "KXMLB",
                        "game_date_et": "2026-07-03",
                    },
                    self.old_tickers[1]: {
                        "event_ticker": "KXMLB-26JUL03NYYBOS",
                        "series_ticker": "KXMLB",
                        "game_date_et": "2026-07-03",
                    },
                    self.target_tickers[0]: {
                        "event_ticker": "KXMLB-26JUL04NYYBOS",
                        "series_ticker": "KXMLB",
                        "game_date_et": "2026-07-04",
                    },
                    self.target_tickers[1]: {
                        "event_ticker": "KXMLB-26JUL04NYYBOS",
                        "series_ticker": "KXMLB",
                        "game_date_et": "2026-07-04",
                    },
                    "KXNBA-26JUL04GSWLAL-GSW": {
                        "event_ticker": "KXNBA-26JUL04GSWLAL",
                        "series_ticker": "KXNBA",
                        "game_date_et": "2026-07-04",
                    },
                }

            def get_title_list(self):
                return [
                    ("New York Yankees vs Boston Red Sox KXMLB", self.old_tickers[0]),
                    ("New York Yankees vs Boston Red Sox KXMLB", self.target_tickers[0]),
                    ("Will Golden State Warriors beat Los Angeles Lakers?", "KXNBA-26JUL04GSWLAL-GSW"),
                ]

            def get_market_metadata(self, ticker):
                return self.metadata.get(ticker)

            def lookup_by_event_ticker(self, event_ticker):
                if event_ticker == "KXMLB-26JUL03NYYBOS":
                    return self.old_tickers
                if event_ticker == "KXMLB-26JUL04NYYBOS":
                    return self.target_tickers
                return ["KXNBA-26JUL04GSWLAL-GSW"]

        matcher = MarketMatcher(RepeatedMatchupIndex())

        result = matcher._tier2_fuzzy_match(
            sport="KXMLB",
            home_cleaned="boston red sox",
            away_cleaned="new york yankees",
            game_date_et="2026-07-04",
            event_id="repeat-1",
        )

        assert result is not None
        assert result.tier == 2
        assert result.event_ticker == "KXMLB-26JUL04NYYBOS"
        assert result.tickers == [
            "KXMLB-26JUL04NYYBOS-NYY",
            "KXMLB-26JUL04NYYBOS-BOS",
        ]

    def test_tennis_title_match_uses_player_names_not_team_aliases(self):
        class TennisIndex:
            def __init__(self):
                self.tickers = [
                    "KXATPMATCH-26MAY20SINALC-SIN",
                    "KXATPMATCH-26MAY20SINALC-ALC",
                ]
                self.metadata = {
                    self.tickers[0]: {
                        "event_ticker": "KXATPMATCH-26MAY20SINALC",
                        "series_ticker": "KXATPMATCH",
                        "game_date_et": "2026-05-20",
                        "title": "Will Jannik Sinner win the Sinner vs Alcaraz professional tennis match?",
                    },
                    self.tickers[1]: {
                        "event_ticker": "KXATPMATCH-26MAY20SINALC",
                        "series_ticker": "KXATPMATCH",
                        "game_date_et": "2026-05-20",
                        "title": "Will Carlos Alcaraz win the Sinner vs Alcaraz professional tennis match?",
                    },
                }

            def get_title_list(self):
                return [
                    (metadata["title"], ticker)
                    for ticker, metadata in self.metadata.items()
                ]

            def get_market_metadata(self, ticker):
                return self.metadata.get(ticker)

            def lookup_by_event_ticker(self, event_ticker):
                if event_ticker == "KXATPMATCH-26MAY20SINALC":
                    return self.tickers
                return []

            def lookup_by_composite_key(self, *args, **kwargs):
                return []

            def is_market_closing_soon(self, ticker, buffer_seconds):
                return False

        matcher = MarketMatcher(TennisIndex())

        result = matcher._tier2_fuzzy_match(
            sport="KXTENNIS",
            home_cleaned="jannik sinner",
            away_cleaned="carlos alcaraz",
            game_date_et="2026-05-20",
            event_id="tennis-1",
        )

        assert result is not None
        assert result.tier == 2
        assert result.event_ticker == "KXATPMATCH-26MAY20SINALC"
        assert result.metadata["match_type"] == "participant_title"
        assert result.metadata["player_assignments"]["home"]["ticker"] == (
            "KXATPMATCH-26MAY20SINALC-SIN"
        )
        assert result.metadata["player_assignments"]["away"]["ticker"] == (
            "KXATPMATCH-26MAY20SINALC-ALC"
        )


class TestCacheManager:
    """Test cached mapping reconstruction with fresh odds."""

    def test_cache_hit_assigns_fresh_probabilities_to_current_team_roles(self):
        manager = object.__new__(CacheManager)
        entry = CacheEntry(
            mapping={
                "team_map": {
                    "GSW": "KXNBA-26MAY11GSWLAL-GSW",
                    "LAL": "KXNBA-26MAY11GSWLAL-LAL",
                },
                # Original cached event had Lakers as Pinnacle home.
                "pinnacle_home_code": "LAL",
                "pinnacle_away_code": "GSW",
            },
            timestamp=datetime.now(timezone.utc),
            cache_key="KXNBA:GSW:LAL:2026-05-11",
            event_ticker="KXNBA-26MAY11GSWLAL",
            close_time_utc=datetime.now(timezone.utc),
        )
        normalized_flipped_event = {
            "sport": "KXNBA",
            "home_name_cleaned": "golden state warriors",
            "away_name_cleaned": "los angeles lakers",
            "fair_home_prob": 0.62,
            "fair_away_prob": 0.38,
        }

        assignment = manager._build_assignment_from_cache(
            entry,
            normalized_flipped_event,
        )

        assert assignment is not None
        assert assignment["team_assignments"]["GSW"] == {
            "ticker": "KXNBA-26MAY11GSWLAL-GSW",
            "fair_prob": 0.62,
            "pinnacle_role": "home",
        }
        assert assignment["team_assignments"]["LAL"] == {
            "ticker": "KXNBA-26MAY11GSWLAL-LAL",
            "fair_prob": 0.38,
            "pinnacle_role": "away",
        }
        assert assignment["team_codes"] == ["GSW", "LAL"]

    def test_cache_hit_rejects_mapping_missing_current_team_code(self):
        manager = object.__new__(CacheManager)
        entry = CacheEntry(
            mapping={
                "team_map": {
                    "GSW": "KXNBA-26MAY11GSWLAL-GSW",
                    "LAL": "KXNBA-26MAY11GSWLAL-LAL",
                },
                "pinnacle_home_code": "LAL",
                "pinnacle_away_code": "GSW",
            },
            timestamp=datetime.now(timezone.utc),
            cache_key="KXNBA:GSW:LAL:2026-05-11",
            event_ticker="KXNBA-26MAY11GSWLAL",
            close_time_utc=datetime.now(timezone.utc),
        )
        normalized_different_game = {
            "sport": "KXNBA",
            "home_name_cleaned": "boston celtics",
            "away_name_cleaned": "los angeles lakers",
            "fair_home_prob": 0.55,
            "fair_away_prob": 0.45,
        }

        assert manager._build_assignment_from_cache(entry, normalized_different_game) is None

    def test_cache_hit_preserves_three_way_tie_assignment_with_fresh_draw_probability(self):
        manager = object.__new__(CacheManager)
        entry = CacheEntry(
            mapping={
                "team_map": {
                    "ARS": "KXEPLGAME-26MAY16ARSCHE-ARS",
                    "CHE": "KXEPLGAME-26MAY16ARSCHE-CHE",
                    "TIE": "KXEPLGAME-26MAY16ARSCHE-TIE",
                },
                "pinnacle_home_code": "ARS",
                "pinnacle_away_code": "CHE",
            },
            timestamp=datetime.now(timezone.utc),
            cache_key="KXEPLGAME:ARS:CHE:2026-05-16:1",
            event_ticker="KXEPLGAME-26MAY16ARSCHE",
            close_time_utc=datetime.now(timezone.utc),
        )
        normalized_three_way_event = {
            "sport": "KXEPLGAME",
            "home_name_cleaned": "arsenal",
            "away_name_cleaned": "chelsea",
            "fair_home_prob": 0.41,
            "fair_away_prob": 0.34,
            "fair_draw_prob": 0.25,
            "is_three_way_market": True,
        }

        assignment = manager._build_assignment_from_cache(
            entry,
            normalized_three_way_event,
        )

        assert assignment is not None
        assert assignment["team_assignments"]["ARS"]["fair_prob"] == 0.41
        assert assignment["team_assignments"]["CHE"]["fair_prob"] == 0.34
        assert assignment["team_assignments"]["TIE"] == {
            "ticker": "KXEPLGAME-26MAY16ARSCHE-TIE",
            "fair_prob": 0.25,
            "pinnacle_role": "draw",
        }
        assert assignment["team_codes"] == ["ARS", "CHE", "TIE"]

    def test_cache_hit_rejects_three_way_mapping_without_tie_ticker(self):
        manager = object.__new__(CacheManager)
        entry = CacheEntry(
            mapping={
                "team_map": {
                    "ARS": "KXEPLGAME-26MAY16ARSCHE-ARS",
                    "CHE": "KXEPLGAME-26MAY16ARSCHE-CHE",
                },
                "pinnacle_home_code": "ARS",
                "pinnacle_away_code": "CHE",
            },
            timestamp=datetime.now(timezone.utc),
            cache_key="KXEPLGAME:ARS:CHE:2026-05-16:1",
            event_ticker="KXEPLGAME-26MAY16ARSCHE",
            close_time_utc=datetime.now(timezone.utc),
        )
        normalized_three_way_event = {
            "sport": "KXEPLGAME",
            "home_name_cleaned": "arsenal",
            "away_name_cleaned": "chelsea",
            "fair_home_prob": 0.41,
            "fair_away_prob": 0.34,
            "fair_draw_prob": 0.25,
            "is_three_way_market": True,
        }

        assert manager._build_assignment_from_cache(entry, normalized_three_way_event) is None

    def test_cache_key_includes_game_number_to_separate_doubleheaders(self):
        manager = object.__new__(CacheManager)

        game1 = {
            "sport": "KXMLB",
            "home_name_cleaned": "boston red sox",
            "away_name_cleaned": "new york yankees",
            "game_date_et": "2026-07-04",
            "game_number": 1,
        }
        game2 = {
            **game1,
            "game_number": 2,
        }

        assert manager._build_cache_key(game1) == "KXMLB:BOS:NYY:2026-07-04:1"
        assert manager._build_cache_key(game2) == "KXMLB:BOS:NYY:2026-07-04:2"

    def test_cache_key_supports_tennis_player_names_without_aliases(self):
        manager = object.__new__(CacheManager)
        normalized = {
            "sport": "KXTENNIS",
            "home_name_cleaned": "jannik sinner",
            "away_name_cleaned": "carlos alcaraz",
            "game_date_et": "2026-05-20",
            "game_number": 1,
        }

        assert manager._build_cache_key(normalized) == (
            "KXTENNIS:PLYR_CARLOSALCARAZ:PLYR_JANNIKSINNER:2026-05-20:1"
        )

    @pytest.mark.asyncio
    async def test_warm_cache_uses_same_sorted_key_format_as_live_lookup(self):
        class WarmupMarketIndex:
            def get_todays_events(self):
                return [
                    {
                        "event_ticker": "KXMLB-26JUL04NYYBOS",
                        "game_date_et": "2026-07-04",
                        "series": "KXMLB",
                        "game_number": 2,
                        "tickers": [
                            "KXMLB-26JUL04NYYBOS-NYY",
                            "KXMLB-26JUL04NYYBOS-BOS",
                        ],
                    }
                ]

            def get_market_metadata(self, ticker):
                return {"close_time_utc": datetime.now(timezone.utc)}

        manager = CacheManager(
            market_index=WarmupMarketIndex(),
            normalizer=object(),
            matcher=object(),
            assigner=object(),
        )

        await manager.warm_cache()

        live_key = manager._build_cache_key({
            "sport": "KXMLB",
            "home_name_cleaned": "boston red sox",
            "away_name_cleaned": "new york yankees",
            "game_date_et": "2026-07-04",
            "game_number": 2,
        })

        assert live_key == "KXMLB:BOS:NYY:2026-07-04:2"
        assert live_key in manager.cache
        assert "KXMLB:NYY:BOS:2026-07-04" not in manager.cache
        assert "KXMLB:NYY:BOS:2026-07-04:2" not in manager.cache


class TestSideAssignment:
    """Test side assignment validation invariants."""

    def test_neutral_site_two_way_assignment_is_valid(self):
        assignment = SideAssignment(
            team_assignments={
                "KC": {
                    "ticker": "KXNFL-26FEB08KCPHI-KC",
                    "fair_prob": 0.52,
                    "pinnacle_role": "home",
                },
                "PHI": {
                    "ticker": "KXNFL-26FEB08KCPHI-PHI",
                    "fair_prob": 0.48,
                    "pinnacle_role": "away",
                },
            },
            event_ticker="KXNFL-26FEB08KCPHI",
            is_neutral_site=True,
        )

        assert assignment.is_neutral_site is True
        assert assignment.team_codes == ["KC", "PHI"]
        assert validate_side_assignment(assignment)

    def test_three_way_assignment_is_valid_when_tie_is_present(self):
        assignment = SideAssignment(
            team_assignments={
                "ARS": {
                    "ticker": "KXEPLGAME-26MAY16ARSCHE-ARS",
                    "fair_prob": 0.41,
                    "pinnacle_role": "home",
                },
                "CHE": {
                    "ticker": "KXEPLGAME-26MAY16ARSCHE-CHE",
                    "fair_prob": 0.34,
                    "pinnacle_role": "away",
                },
                "TIE": {
                    "ticker": "KXEPLGAME-26MAY16ARSCHE-TIE",
                    "fair_prob": 0.25,
                    "pinnacle_role": "draw",
                },
            },
            event_ticker="KXEPLGAME-26MAY16ARSCHE",
        )

        assert assignment.team_codes == ["ARS", "CHE", "TIE"]
        assert validate_side_assignment(assignment)

    def test_participant_title_side_assignment_uses_matcher_mapping(self):
        match_result = MatchResult(
            tickers=[
                "KXATPMATCH-26MAY20SINALC-SIN",
                "KXATPMATCH-26MAY20SINALC-ALC",
            ],
            confidence="high",
            tier=2,
            event_ticker="KXATPMATCH-26MAY20SINALC",
            metadata={
                "match_type": "participant_title",
                "sport_family": "KXTENNIS",
                "participant_assignments": {
                    "home": {
                        "ticker": "KXATPMATCH-26MAY20SINALC-SIN",
                        "code": "PLYR_JANNIKSINNER",
                    },
                    "away": {
                        "ticker": "KXATPMATCH-26MAY20SINALC-ALC",
                        "code": "PLYR_CARLOSALCARAZ",
                    },
                },
            },
        )
        normalized_event = {
            "sport": "KXTENNIS",
            "home_name_cleaned": "jannik sinner",
            "away_name_cleaned": "carlos alcaraz",
            "fair_home_prob": 0.58,
            "fair_away_prob": 0.42,
        }

        assignment = SideAssigner().assign(match_result, normalized_event)

        assert assignment is not None
        assert assignment.get_pinnacle_home_assignment()["ticker"] == (
            "KXATPMATCH-26MAY20SINALC-SIN"
        )
        assert assignment.get_pinnacle_away_assignment()["ticker"] == (
            "KXATPMATCH-26MAY20SINALC-ALC"
        )
        assert validate_side_assignment(assignment)

    def test_mma_title_match_uses_fighter_names_not_team_aliases(self):
        class MmaIndex:
            def __init__(self):
                self.tickers = [
                    "KXUFCFIGHT-26MAY20JONESASPINALL-JONES",
                    "KXUFCFIGHT-26MAY20JONESASPINALL-ASPINALL",
                ]
                self.metadata = {
                    self.tickers[0]: {
                        "event_ticker": "KXUFCFIGHT-26MAY20JONESASPINALL",
                        "series_ticker": "KXUFCFIGHT",
                        "game_date_et": "2026-05-20",
                        "title": "Will Jon Jones beat Tom Aspinall?",
                    },
                    self.tickers[1]: {
                        "event_ticker": "KXUFCFIGHT-26MAY20JONESASPINALL",
                        "series_ticker": "KXUFCFIGHT",
                        "game_date_et": "2026-05-20",
                        "title": "Will Tom Aspinall beat Jon Jones?",
                    },
                }

            def get_title_list(self):
                return [
                    (metadata["title"], ticker)
                    for ticker, metadata in self.metadata.items()
                ]

            def get_market_metadata(self, ticker):
                return self.metadata.get(ticker)

            def lookup_by_event_ticker(self, event_ticker):
                if event_ticker == "KXUFCFIGHT-26MAY20JONESASPINALL":
                    return self.tickers
                return []

        matcher = MarketMatcher(MmaIndex())

        result = matcher._tier2_fuzzy_match(
            sport="KXUFC",
            home_cleaned="jon jones",
            away_cleaned="tom aspinall",
            game_date_et="2026-05-20",
            event_id="mma-1",
        )

        assert result is not None
        assert result.metadata["match_type"] == "participant_title"
        assert result.metadata["participant_assignments"]["home"]["ticker"] == (
            "KXUFCFIGHT-26MAY20JONESASPINALL-JONES"
        )
        assert result.metadata["participant_assignments"]["away"]["ticker"] == (
            "KXUFCFIGHT-26MAY20JONESASPINALL-ASPINALL"
        )

    def test_participant_title_match_preserves_three_way_draw_assignment(self):
        class SoccerIndex:
            def __init__(self):
                self.tickers = [
                    "KXLIGAMXGAME-26MAY20PUMTIG-PUM",
                    "KXLIGAMXGAME-26MAY20PUMTIG-TIG",
                    "KXLIGAMXGAME-26MAY20PUMTIG-TIE",
                ]
                self.metadata = {
                    self.tickers[0]: {
                        "event_ticker": "KXLIGAMXGAME-26MAY20PUMTIG",
                        "series_ticker": "KXLIGAMXGAME",
                        "game_date_et": "2026-05-20",
                        "title": "Will Pumas UNAM beat Tigres UANL?",
                    },
                    self.tickers[1]: {
                        "event_ticker": "KXLIGAMXGAME-26MAY20PUMTIG",
                        "series_ticker": "KXLIGAMXGAME",
                        "game_date_et": "2026-05-20",
                        "title": "Will Tigres UANL beat Pumas UNAM?",
                    },
                    self.tickers[2]: {
                        "event_ticker": "KXLIGAMXGAME-26MAY20PUMTIG",
                        "series_ticker": "KXLIGAMXGAME",
                        "game_date_et": "2026-05-20",
                        "title": "Will Pumas UNAM and Tigres UANL draw?",
                    },
                }

            def get_title_list(self):
                return [
                    (metadata["title"], ticker)
                    for ticker, metadata in self.metadata.items()
                ]

            def get_market_metadata(self, ticker):
                return self.metadata.get(ticker)

            def lookup_by_event_ticker(self, event_ticker):
                if event_ticker == "KXLIGAMXGAME-26MAY20PUMTIG":
                    return self.tickers
                return []

        matcher = MarketMatcher(SoccerIndex())
        match_result = matcher._tier2_fuzzy_match(
            sport="KXEPLGAME",
            home_cleaned="pumas unam",
            away_cleaned="tigres uanl",
            game_date_et="2026-05-20",
            event_id="soccer-1",
        )

        assert match_result is not None
        assert match_result.metadata["participant_assignments"]["draw"]["ticker"] == (
            "KXLIGAMXGAME-26MAY20PUMTIG-TIE"
        )

        assignment = SideAssigner().assign(
            match_result,
            {
                "sport": "KXEPLGAME",
                "home_name_cleaned": "pumas unam",
                "away_name_cleaned": "tigres uanl",
                "fair_home_prob": 0.39,
                "fair_away_prob": 0.36,
                "fair_draw_prob": 0.25,
                "is_three_way_market": True,
            },
        )

        assert assignment is not None
        assert assignment.team_assignments["TIE"] == {
            "ticker": "KXLIGAMXGAME-26MAY20PUMTIG-TIE",
            "fair_prob": 0.25,
            "pinnacle_role": "draw",
        }
        assert validate_side_assignment(assignment)

    def test_team_alias_sports_do_not_use_participant_title_before_code_validation(self):
        class AliasSportIndex:
            def get_title_list(self):
                return [
                    (
                        "Will Golden State Warriors beat Los Angeles Lakers?",
                        "KXNBAGAME-26MAY20GSWLAL-GSW",
                    ),
                    (
                        "Will Los Angeles Lakers beat Golden State Warriors?",
                        "KXNBAGAME-26MAY20GSWLAL-LAL",
                    ),
                ]

            def get_market_metadata(self, ticker):
                return {
                    "event_ticker": "KXNBAGAME-26MAY20GSWLAL",
                    "series_ticker": "KXNBAGAME",
                    "game_date_et": "2026-05-20",
                    "title": "Will Golden State Warriors beat Los Angeles Lakers?",
                }

            def lookup_by_event_ticker(self, event_ticker):
                return [
                    "KXNBAGAME-26MAY20GSWLAL-GSW",
                    "KXNBAGAME-26MAY20GSWLAL-LAL",
                ]

        matcher = MarketMatcher(AliasSportIndex())

        result = matcher._tier2_fuzzy_match(
            sport="KXNBA",
            home_cleaned="los angeles lakers",
            away_cleaned="golden state warriors",
            game_date_et="2026-05-20",
            event_id="nba-variant-series",
        )

        assert result is None
