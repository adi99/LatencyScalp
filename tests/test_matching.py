"""Tests for current market matching logic."""

import asyncio
from datetime import datetime, timezone, timedelta

import pytest

from src.matching.cache_manager import CacheEntry, CacheManager
from src.matching.matcher import MarketMatcher, MatchResult
from src.matching.side_assigner import SideAssignment, SideAssigner, validate_side_assignment
from src.matching.ticker_utils import parse_game_date_from_event_ticker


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

    def test_tier1_rejects_ambiguous_doubleheader_without_game_number(self):
        class AmbiguousDoubleheaderIndex:
            game1_tickers = [
                "KXMLB-26JUL041300NYYBOS-NYY",
                "KXMLB-26JUL041300NYYBOS-BOS",
            ]
            game2_tickers = [
                "KXMLB-26JUL041900NYYBOS-NYY",
                "KXMLB-26JUL041900NYYBOS-BOS",
            ]

            def lookup_by_composite_key(self, sport, away_code, home_code, game_date_et, game_number=1):
                if game_number != 1:
                    return []
                if (away_code, home_code) == ("NYY", "BOS"):
                    return self.game1_tickers
                if (away_code, home_code) == ("BOS", "NYY"):
                    return self.game2_tickers
                return []

            def get_market_metadata(self, ticker):
                if "1300" in ticker:
                    return {"event_ticker": "KXMLB-26JUL041300NYYBOS"}
                if "1900" in ticker:
                    return {"event_ticker": "KXMLB-26JUL041900NYYBOS"}
                return None

            def is_market_closing_soon(self, ticker, buffer_seconds):
                return False

        matcher = MarketMatcher(AmbiguousDoubleheaderIndex())
        result = matcher._tier1_direct_lookup(
            sport="KXMLB",
            home_cleaned="boston red sox",
            away_cleaned="new york yankees",
            game_date_et="2026-07-04",
            game_number=1,
        )

        assert result is None

    def test_tier1_resolves_doubleheader_by_start_time(self):
        from datetime import datetime, timezone

        class AmbiguousDoubleheaderIndex:
            game1_tickers = [
                "KXMLB-26JUL041300NYYBOS-NYY",
                "KXMLB-26JUL041300NYYBOS-BOS",
            ]
            game2_tickers = [
                "KXMLB-26JUL041900NYYBOS-NYY",
                "KXMLB-26JUL041900NYYBOS-BOS",
            ]

            def lookup_by_composite_key(self, sport, away_code, home_code, game_date_et, game_number=1):
                if game_number != 1:
                    return []
                if (away_code, home_code) == ("NYY", "BOS"):
                    return self.game1_tickers
                if (away_code, home_code) == ("BOS", "NYY"):
                    return self.game2_tickers
                return []

            def get_market_metadata(self, ticker):
                if "1300" in ticker:
                    return {"event_ticker": "KXMLB-26JUL041300NYYBOS"}
                if "1900" in ticker:
                    return {"event_ticker": "KXMLB-26JUL041900NYYBOS"}
                return None

            def is_market_closing_soon(self, ticker, buffer_seconds):
                return False

        matcher = MarketMatcher(AmbiguousDoubleheaderIndex())
        result = matcher._tier1_direct_lookup(
            sport="KXMLB",
            home_cleaned="boston red sox",
            away_cleaned="new york yankees",
            game_date_et="2026-07-04",
            game_number=1,
            pinnacle_starts_utc=datetime(2026, 7, 4, 17, 0, tzinfo=timezone.utc),
        )

        assert result is not None
        assert result.confidence == "high"
        assert result.tickers == AmbiguousDoubleheaderIndex.game1_tickers

    def test_tier1_guess_ambiguous_ordering_when_enabled(self):
        class AmbiguousDoubleheaderIndex:
            game1_tickers = [
                "KXMLB-26JUL041300NYYBOS-NYY",
                "KXMLB-26JUL041300NYYBOS-BOS",
            ]
            game2_tickers = [
                "KXMLB-26JUL041900NYYBOS-NYY",
                "KXMLB-26JUL041900NYYBOS-BOS",
            ]

            def lookup_by_composite_key(self, sport, away_code, home_code, game_date_et, game_number=1):
                if game_number != 1:
                    return []
                if (away_code, home_code) == ("NYY", "BOS"):
                    return self.game1_tickers
                if (away_code, home_code) == ("BOS", "NYY"):
                    return self.game2_tickers
                return []

            def get_market_metadata(self, ticker):
                if "1300" in ticker:
                    return {"event_ticker": "KXMLB-26JUL041300NYYBOS"}
                if "1900" in ticker:
                    return {"event_ticker": "KXMLB-26JUL041900NYYBOS"}
                return None

            def is_market_closing_soon(self, ticker, buffer_seconds):
                return False

        matcher = MarketMatcher(
            AmbiguousDoubleheaderIndex(),
            allow_tier1_ambiguous_ordering_match=True,
        )
        result = matcher._tier1_direct_lookup(
            sport="KXMLB",
            home_cleaned="boston red sox",
            away_cleaned="new york yankees",
            game_date_et="2026-07-04",
            game_number=1,
        )

        assert result is not None
        assert result.confidence == "medium"
        assert result.tickers == AmbiguousDoubleheaderIndex.game1_tickers

    def test_parse_game_date_from_event_ticker(self):
        assert parse_game_date_from_event_ticker("KXNBA-26MAY11GSWLAL") == "2026-05-11"
        assert parse_game_date_from_event_ticker("KXMLB-26JUL041840NYYBOS") == "2026-07-04"
        assert parse_game_date_from_event_ticker("invalid") is None

    def test_parse_event_start_time_et(self):
        from src.matching.ticker_utils import parse_event_start_time_et

        start = parse_event_start_time_et("KXMLB-26JUL041300NYYBOS")
        assert start is not None
        assert start.hour == 13
        assert start.minute == 0
        assert start.strftime("%Y-%m-%d") == "2026-07-04"
        assert parse_event_start_time_et("KXNBA-26MAY11GSWLAL") is None

    def test_team_codes_segment_after_date_skips_doubleheader_time(self):
        from src.matching.ticker_utils import team_codes_segment_after_date

        assert team_codes_segment_after_date("26MAY11GSWLAL") == "GSWLAL"
        assert team_codes_segment_after_date("26JUL041900NYYBOS") == "NYYBOS"

    def test_validate_ticker_teams_fails_closed_without_ticker_utils(self):
        with pytest.MonkeyPatch.context() as monkeypatch:
            import src.matching.matcher as matcher_module

            monkeypatch.setattr(matcher_module, "TICKER_UTILS_AVAILABLE", False)
            assert not self.matcher._validate_ticker_teams(
                self.index.tickers,
                {"GSW", "LAL"},
            )

    def test_probabilities_have_extreme_values_matches_side_assigner_bounds(self):
        from src.matching.side_assigner import probabilities_have_extreme_values

        assert probabilities_have_extreme_values(0.004, 0.996)
        assert not probabilities_have_extreme_values(0.01, 0.99)
        assert probabilities_have_extreme_values(0.40, 0.35, 0.25) is False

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

    def test_tier2_fuzzy_match_filters_candidates_by_game_number(self):
        class DoubleheaderIndex:
            game1_tickers = [
                "KXMLB-26JUL041300NYYBOS-NYY",
                "KXMLB-26JUL041300NYYBOS-BOS",
            ]
            game2_tickers = [
                "KXMLB-26JUL041900NYYBOS-NYY",
                "KXMLB-26JUL041900NYYBOS-BOS",
            ]
            metadata = {
                game1_tickers[0]: {
                    "event_ticker": "KXMLB-26JUL041300NYYBOS",
                    "series_ticker": "KXMLB",
                    "game_date_et": "2026-07-04",
                    "game_number": 1,
                },
                game1_tickers[1]: {
                    "event_ticker": "KXMLB-26JUL041300NYYBOS",
                    "series_ticker": "KXMLB",
                    "game_date_et": "2026-07-04",
                    "game_number": 1,
                },
                game2_tickers[0]: {
                    "event_ticker": "KXMLB-26JUL041900NYYBOS",
                    "series_ticker": "KXMLB",
                    "game_date_et": "2026-07-04",
                    "game_number": 2,
                },
                game2_tickers[1]: {
                    "event_ticker": "KXMLB-26JUL041900NYYBOS",
                    "series_ticker": "KXMLB",
                    "game_date_et": "2026-07-04",
                    "game_number": 2,
                },
            }

            def get_title_list(self):
                return [
                    ("New York Yankees vs Boston Red Sox KXMLB", self.game1_tickers[0]),
                    ("New York Yankees vs Boston Red Sox KXMLB", self.game2_tickers[0]),
                ]

            def get_market_metadata(self, ticker):
                return self.metadata.get(ticker)

            def lookup_by_event_ticker(self, event_ticker):
                if event_ticker == "KXMLB-26JUL041300NYYBOS":
                    return self.game1_tickers
                if event_ticker == "KXMLB-26JUL041900NYYBOS":
                    return self.game2_tickers
                return []

        matcher = MarketMatcher(DoubleheaderIndex())

        game2_result = matcher._tier2_fuzzy_match(
            sport="KXMLB",
            home_cleaned="boston red sox",
            away_cleaned="new york yankees",
            game_date_et="2026-07-04",
            event_id="dh-game-2",
            game_number=2,
        )

        assert game2_result is not None
        assert game2_result.event_ticker == "KXMLB-26JUL041900NYYBOS"

        game1_result = matcher._tier2_fuzzy_match(
            sport="KXMLB",
            home_cleaned="boston red sox",
            away_cleaned="new york yankees",
            game_date_et="2026-07-04",
            event_id="dh-game-1",
            game_number=1,
        )

        assert game1_result is not None
        assert game1_result.event_ticker == "KXMLB-26JUL041300NYYBOS"

    def test_validate_market_freshness_fails_closed_on_unexpected_errors(self):
        class BrokenFreshnessIndex(FakeMarketIndex):
            def is_market_closing_soon(self, ticker, buffer_seconds):
                raise RuntimeError("index corrupted")

        matcher = MarketMatcher(BrokenFreshnessIndex())
        result = MatchResult(
            tickers=matcher.market_index.tickers,
            confidence="high",
            tier=1,
            event_ticker="KXNBA-26MAY11GSWLAL",
        )

        validated = matcher._validate_market_freshness(result, "event-1")
        assert validated is None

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
                "pinnacle_home_code": "LAL",
                "pinnacle_away_code": "GSW",
            },
            timestamp=datetime.now(timezone.utc),
            cache_key="KXNBA:GSW:LAL:2026-05-11",
            event_ticker="KXNBA-26MAY11GSWLAL",
            close_time_utc=datetime.now(timezone.utc),
            match_metadata={
                "confidence": "high",
                "tier": 1,
                "match_score": 100.0,
            },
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
        assert assignment["confidence"] == "high"
        assert assignment["tier"] == 1
        assert assignment["match_score"] == 100.0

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
        from src.matching.individual_sports import participant_cache_code

        manager = object.__new__(CacheManager)
        normalized = {
            "sport": "KXTENNIS",
            "home_name_cleaned": "jannik sinner",
            "away_name_cleaned": "carlos alcaraz",
            "game_date_et": "2026-05-20",
            "game_number": 1,
        }

        carlos_code = participant_cache_code("carlos alcaraz")
        jannik_code = participant_cache_code("jannik sinner")
        team1, team2 = sorted([carlos_code, jannik_code])

        assert manager._build_cache_key(normalized) == (
            f"KXTENNIS:{team1}:{team2}:2026-05-20:1"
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

        assert result is not None
        assert result.tier == 2
        assert result.event_ticker == "KXNBAGAME-26MAY20GSWLAL"


class TestKalshiMarketIndexRefreshSafety:
    """Ensure index rebuilds do not expose empty lookups to concurrent readers."""

    @staticmethod
    def _sample_market(ticker: str, event_ticker: str, title: str) -> dict:
        return {
            "ticker": ticker,
            "event_ticker": event_ticker,
            "title": title,
            "close_time": "2026-05-11T23:30:00Z",
            "status": "open",
        }

    @pytest.mark.asyncio
    async def test_build_index_keeps_old_data_visible_until_swap(self):
        from src.matching.market_index import KalshiMarketIndex

        class FakeClient:
            def __init__(self, responses):
                self.responses = responses
                self.calls = 0

            async def get_markets(self, **kwargs):
                response = self.responses[self.calls]
                self.calls += 1
                return response

        old_market = self._sample_market(
            "KXNBA-26MAY11GSWLAL-GSW",
            "KXNBA-26MAY11GSWLAL",
            "Golden State at Los Angeles Winner?",
        )
        new_market = self._sample_market(
            "KXNBA-26MAY12BOSMIA-BOS",
            "KXNBA-26MAY12BOSMIA",
            "Boston at Miami Winner?",
        )

        client = FakeClient(
            [
                {"markets": [old_market], "cursor": None},
                {"markets": [new_market], "cursor": None},
            ]
        )
        index = KalshiMarketIndex(client)

        original_supported = __import__(
            "src.matching.market_index", fromlist=["SUPPORTED_SERIES"]
        ).SUPPORTED_SERIES
        try:
            __import__("src.matching.market_index", fromlist=["SUPPORTED_SERIES"])
            import src.matching.market_index as market_index_module

            market_index_module.SUPPORTED_SERIES = ["KXNBA"]

            await index.build_index()
            assert index.lookup_by_composite_key(
                "KXNBA", "GSW", "LAL", "2026-05-11"
            )

            swap_seen = asyncio.Event()
            allow_swap = asyncio.Event()

            original_build_staging = index._build_staging_index

            async def delayed_staging():
                staging = await original_build_staging()
                swap_seen.set()
                await allow_swap.wait()
                return staging

            index._build_staging_index = delayed_staging

            build_task = asyncio.create_task(index.build_index())
            await swap_seen.wait()

            # Old index must remain readable while rebuild is in flight.
            assert index.lookup_by_composite_key(
                "KXNBA", "GSW", "LAL", "2026-05-11"
            )
            assert index.get_market_metadata("KXNBA-26MAY11GSWLAL-GSW") is not None

            allow_swap.set()
            await build_task

            assert index.lookup_by_composite_key(
                "KXNBA", "GSW", "LAL", "2026-05-11"
            ) == []
            assert index.lookup_by_composite_key(
                "KXNBA", "BOS", "MIA", "2026-05-12"
            )
        finally:
            market_index_module.SUPPORTED_SERIES = original_supported

    @pytest.mark.asyncio
    async def test_failed_build_preserves_existing_index(self):
        from src.matching.market_index import KalshiMarketIndex

        class FakeClient:
            async def get_markets(self, **kwargs):
                return {
                    "markets": [
                        TestKalshiMarketIndexRefreshSafety._sample_market(
                            "KXNBA-26MAY11GSWLAL-GSW",
                            "KXNBA-26MAY11GSWLAL",
                            "Golden State at Los Angeles Winner?",
                        )
                    ],
                    "cursor": None,
                }

        index = KalshiMarketIndex(FakeClient())
        import src.matching.market_index as market_index_module

        original_supported = market_index_module.SUPPORTED_SERIES
        try:
            market_index_module.SUPPORTED_SERIES = ["KXNBA"]
            await index.build_index()

            async def failing_staging():
                raise RuntimeError("simulated fetch failure")

            index._build_staging_index = failing_staging

            with pytest.raises(RuntimeError, match="simulated fetch failure"):
                await index.build_index()

            assert index.lookup_by_composite_key(
                "KXNBA", "GSW", "LAL", "2026-05-11"
            )
            assert index.get_market_metadata("KXNBA-26MAY11GSWLAL-GSW") is not None
        finally:
            market_index_module.SUPPORTED_SERIES = original_supported

    @pytest.mark.asyncio
    async def test_refresh_close_times_skips_during_rebuild(self):
        from src.matching.market_index import KalshiMarketIndex

        index = KalshiMarketIndex(kalshi_client=object())
        index.refresh_in_progress = True

        refreshed = await index.refresh_close_times(["KXNBA-26MAY11GSWLAL-GSW"])

        assert refreshed == 0


class TestCacheManagerConcurrency:
    """Ensure cache operations are safe under concurrent SSE callbacks."""

    @pytest.mark.asyncio
    async def test_concurrent_get_or_create_runs_pipeline_once(self):
        pipeline_calls = 0

        class FakeNormalizer:
            async def normalize(self, event):
                return {
                    "sport": "KXNBA",
                    "home_name_cleaned": "los angeles lakers",
                    "away_name_cleaned": "golden state warriors",
                    "game_date_et": "2026-05-11",
                    "game_number": 1,
                    "fair_home_prob": 0.55,
                    "fair_away_prob": 0.45,
                    "event_id": event.get("id"),
                }

        class FakeAssigner:
            pass

        class FakeMatcher:
            pass

        manager = CacheManager(
            market_index=object(),
            normalizer=FakeNormalizer(),
            matcher=FakeMatcher(),
            assigner=FakeAssigner(),
        )

        async def fake_pipeline(normalized):
            nonlocal pipeline_calls
            pipeline_calls += 1
            await asyncio.sleep(0.05)
            return {
                "team_assignments": {
                    "LAL": {
                        "ticker": "KXNBA-26MAY11GSWLAL-LAL",
                        "fair_prob": normalized["fair_home_prob"],
                        "pinnacle_role": "home",
                    },
                    "GSW": {
                        "ticker": "KXNBA-26MAY11GSWLAL-GSW",
                        "fair_prob": normalized["fair_away_prob"],
                        "pinnacle_role": "away",
                    },
                },
                "event_ticker": "KXNBA-26MAY11GSWLAL",
            }

        manager._run_pipeline_from_normalized = fake_pipeline
        manager._add_to_cache_unlocked = lambda key, assignment, normalized: manager.cache.__setitem__(
            key,
            CacheEntry(
                mapping={
                    "team_map": {
                        "LAL": "KXNBA-26MAY11GSWLAL-LAL",
                        "GSW": "KXNBA-26MAY11GSWLAL-GSW",
                    },
                    "pinnacle_home_code": "LAL",
                    "pinnacle_away_code": "GSW",
                },
                timestamp=datetime.now(timezone.utc),
                cache_key=key,
                event_ticker="KXNBA-26MAY11GSWLAL",
                close_time_utc=datetime.now(timezone.utc),
            ),
        )

        event = {"id": "evt-1", "home": "LAL", "away": "GSW"}
        results = await asyncio.gather(
            manager.get_or_create(event),
            manager.get_or_create(event),
            manager.get_or_create(event),
        )

        assert pipeline_calls == 1
        assert all(result is not None for result in results)
        assert len(manager.cache) == 1


class TestStaleCloseTimeGuard:
    """Ensure stale close times fail closed instead of silently warning."""

    def test_is_market_closing_soon_rejects_stale_index(self):
        from src.matching.market_index import KalshiMarketIndex, StaleCloseTimeError

        index = KalshiMarketIndex(kalshi_client=object())
        index.last_refresh = datetime.now(timezone.utc) - timedelta(hours=5)
        index.market_metadata = {
            "KXNBA-26MAY11GSWLAL-GSW": {
                "close_time_utc": datetime.now(timezone.utc) + timedelta(hours=2),
            }
        }

        with pytest.raises(StaleCloseTimeError):
            index.is_market_closing_soon("KXNBA-26MAY11GSWLAL-GSW")

    def test_stale_close_time_trusted_during_index_rebuild(self):
        from src.matching.market_index import KalshiMarketIndex

        ticker = "KXNBA-26MAY11GSWLAL-GSW"
        index = KalshiMarketIndex(kalshi_client=object())
        index.last_refresh = datetime.now(timezone.utc) - timedelta(hours=5)
        index.refresh_in_progress = True
        index.market_metadata = {
            ticker: {
                "close_time_utc": datetime.now(timezone.utc) + timedelta(hours=2),
            }
        }

        assert not index.is_market_closing_soon(ticker, buffer_seconds=60)

    @pytest.mark.asyncio
    async def test_check_market_closing_soon_allows_stale_during_rebuild(self):
        from src.matching.market_index import KalshiMarketIndex

        ticker = "KXNBA-26MAY11GSWLAL-GSW"
        index = KalshiMarketIndex(kalshi_client=object())
        index.last_refresh = datetime.now(timezone.utc) - timedelta(hours=5)
        index.refresh_in_progress = True
        index.market_metadata = {
            ticker: {
                "close_time_utc": datetime.now(timezone.utc) + timedelta(hours=2),
            }
        }

        assert not await index.check_market_closing_soon(ticker, buffer_seconds=60)

    @pytest.mark.asyncio
    async def test_check_market_closing_soon_refreshes_stale_ticker(self):
        from src.matching.market_index import KalshiMarketIndex

        ticker = "KXNBA-26MAY11GSWLAL-GSW"
        index = KalshiMarketIndex(kalshi_client=object())
        index.last_refresh = datetime.now(timezone.utc) - timedelta(hours=5)
        index.market_metadata = {
            ticker: {
                "close_time_utc": datetime.now(timezone.utc) + timedelta(hours=2),
            }
        }

        async def fake_refresh_close_times(tickers):
            for item in tickers:
                index.market_metadata[item]["close_time_refreshed_at"] = datetime.now(
                    timezone.utc
                )
            return len(tickers)

        index.refresh_close_times = fake_refresh_close_times

        assert not await index.check_market_closing_soon(ticker, buffer_seconds=60)


class TestPipelineAsyncMonitoring:
    """Ensure pipeline monitoring helpers await async stage stats."""

    @pytest.mark.asyncio
    async def test_get_stats_returns_resolved_dicts_not_coroutines(self):
        from src.matching.pipeline import MarketMappingPipeline

        pipeline = MarketMappingPipeline.__new__(MarketMappingPipeline)
        pipeline._initialized = True

        class FakeIndex:
            last_refresh = datetime.now(timezone.utc)

            def get_stats(self):
                return {"total_markets": 1}

        pipeline.market_index = FakeIndex()
        pipeline.assigner = type("Assigner", (), {"get_stats": lambda self: {"total_assignments": 2}})()
        pipeline.cache_manager = type(
            "CacheManager",
            (),
            {
                "_refresh_lock": asyncio.Lock(),
                "get_stats": lambda self: {"cache_hits": 3},
            },
        )()

        class FakeNormalizer:
            async def get_stats(self):
                return {"total_processed": 4}

        class FakeMatcher:
            async def get_stats(self):
                return {"total_attempts": 5}

            async def get_unmapped_events(self):
                return [{"event_id": "evt-1"}]

        pipeline.normalizer = FakeNormalizer()
        pipeline.matcher = FakeMatcher()
        pipeline.get_circuit_breaker_state = lambda: {"state": "CLOSED"}
        pipeline.is_market_index_stale = lambda: False
        pipeline.get_market_index_age = lambda: 1.0

        stats = await pipeline.get_stats()

        assert stats["normalizer"] == {"total_processed": 4}
        assert stats["matcher"] == {"total_attempts": 5}
        assert not asyncio.iscoroutine(stats["normalizer"])
        assert not asyncio.iscoroutine(stats["matcher"])

    @pytest.mark.asyncio
    async def test_get_unmapped_events_returns_list_not_coroutine(self):
        from src.matching.pipeline import MarketMappingPipeline

        pipeline = MarketMappingPipeline.__new__(MarketMappingPipeline)
        pipeline._initialized = True

        class FakeMatcher:
            async def get_unmapped_events(self):
                return [
                    {"event_id": "evt-1", "sport": "KXNBA"},
                    {"event_id": "evt-2", "sport": "KXNBA"},
                ]

        pipeline.matcher = FakeMatcher()

        unmapped = await pipeline.get_unmapped_events(limit=1)

        assert unmapped == [{"event_id": "evt-1", "sport": "KXNBA"}]
        assert not asyncio.iscoroutine(unmapped)


class TestCacheInvalidationAndMetadata:
    """Cache invalidation and match metadata persistence."""

    def test_invalidate_by_pinnacle_event_id(self):
        manager = object.__new__(CacheManager)
        manager._cache_lock = __import__("threading").RLock()
        manager._event_id_to_cache_key = {}
        manager.cache = {}
        manager.stats = {"cache_evictions": 0}

        entry = CacheEntry(
            mapping={"team_map": {"GSW": "T1", "LAL": "T2"}},
            timestamp=datetime.now(timezone.utc),
            cache_key="KXNBA:GSW:LAL:2026-05-11:1",
            event_ticker="EVT",
            close_time_utc=datetime.now(timezone.utc),
            pinnacle_event_id="12345",
        )
        manager.cache[entry.cache_key] = entry
        manager._event_id_to_cache_key["12345"] = entry.cache_key

        assert manager.invalidate_by_pinnacle_event_id("12345") is True
        assert manager.cache == {}
        assert manager._event_id_to_cache_key == {}

    def test_add_to_cache_unlocked_stores_match_metadata(self):
        manager = object.__new__(CacheManager)
        manager._event_id_to_cache_key = {}
        manager.cache = {}
        manager.market_index = type(
            "Index",
            (),
            {
                "get_market_metadata": lambda self, ticker: {
                    "close_time_utc": datetime.now(timezone.utc)
                }
            },
        )()

        assignment = {
            "team_assignments": {
                "GSW": {"ticker": "T1", "pinnacle_role": "away"},
                "LAL": {"ticker": "T2", "pinnacle_role": "home"},
            },
            "event_ticker": "EVT",
            "confidence": "high",
            "tier": 2,
            "match_score": 91.5,
        }
        normalized = {"event_id": "999"}

        manager._add_to_cache_unlocked("KXNBA:GSW:LAL:2026-05-11:1", assignment, normalized)

        entry = manager.cache["KXNBA:GSW:LAL:2026-05-11:1"]
        assert entry.match_metadata == {
            "confidence": "high",
            "tier": 2,
            "match_score": 91.5,
        }
        assert manager._event_id_to_cache_key["999"] == "KXNBA:GSW:LAL:2026-05-11:1"


class TestParticipantCacheCode:
    def test_distinct_long_names_do_not_collide(self):
        from src.matching.individual_sports import participant_cache_code

        name_a = "alexander zverev the first champion"
        name_b = "alexander zverev the second champion"
        code_a = participant_cache_code(name_a)
        code_b = participant_cache_code(name_b)

        assert code_a is not None
        assert code_b is not None
        assert code_a != code_b

    def test_legacy_participant_code_is_available_for_lookup(self):
        from src.matching.individual_sports import (
            legacy_player_cache_code,
            participant_cache_code,
            participant_code_aliases,
        )

        name = "carlos alcaraz"
        assert legacy_player_cache_code(name) == "PLYR_CARLOSALCARAZ"
        assert participant_cache_code(name).startswith("PLYR_CARLOSALCARAZ_")
        assert participant_code_aliases(name) == (
            participant_cache_code(name),
            "PLYR_CARLOSALCARAZ",
        )


class TestParticipantCacheLegacyLookup:
    def test_cache_lookup_keys_include_legacy_participant_format(self):
        from src.matching.cache_manager import CacheManager

        manager = object.__new__(CacheManager)
        normalized = {
            "sport": "KXTENNIS",
            "home_name_cleaned": "jannik sinner",
            "away_name_cleaned": "carlos alcaraz",
            "game_date_et": "2026-05-20",
            "game_number": 1,
        }

        keys = manager._cache_lookup_keys(normalized)

        assert keys == [
            manager._build_cache_key(normalized),
            manager._build_cache_key(normalized, legacy_participant_codes=True),
        ]
        assert keys[0] != keys[1]

    def test_build_assignment_from_cache_accepts_legacy_team_map_keys(self):
        from datetime import datetime, timezone

        from src.matching.cache_manager import CacheEntry, CacheManager

        manager = object.__new__(CacheManager)
        entry = CacheEntry(
            mapping={
                "team_map": {
                    "PLYR_JANNIKSINNER": "KXTENNIS-EVENT-JAN",
                    "PLYR_CARLOSALCARAZ": "KXTENNIS-EVENT-CAR",
                }
            },
            timestamp=datetime.now(timezone.utc),
            cache_key="legacy-key",
            event_ticker="KXTENNIS-EVENT",
            close_time_utc=datetime.now(timezone.utc),
        )
        normalized = {
            "sport": "KXTENNIS",
            "home_name_cleaned": "jannik sinner",
            "away_name_cleaned": "carlos alcaraz",
            "fair_home_prob": 0.55,
            "fair_away_prob": 0.45,
            "is_three_way_market": False,
        }

        assignment = manager._build_assignment_from_cache(entry, normalized)

        assert assignment is not None
        assert assignment["team_assignments"]["PLYR_JANNIKSINNER"]["ticker"] == "KXTENNIS-EVENT-JAN"


class TestMarketIndexPaginationDedup:
    @pytest.mark.asyncio
    async def test_fetch_dedupes_tickers_across_pages_for_series(self):
        from src.matching.market_index import KalshiMarketIndex

        market = {
            "ticker": "KXNBA-26MAY11GSWLAL-GSW",
            "event_ticker": "KXNBA-26MAY11GSWLAL",
            "title": "Golden State at Los Angeles Winner?",
            "close_time": "2026-05-11T23:30:00Z",
        }

        class FakeClient:
            def __init__(self):
                self.calls = 0

            async def get_markets(self, **kwargs):
                self.calls += 1
                if self.calls == 1:
                    return {"markets": [market], "cursor": "page-2"}
                return {"markets": [market], "cursor": None}

        index = KalshiMarketIndex(FakeClient())
        seen: set[str] = set()
        markets = await index._fetch_all_markets_for_series("KXNBA", seen)

        assert len(markets) == 1
        assert seen == {"KXNBA-26MAY11GSWLAL-GSW"}


class TestTier2CircuitBreaker:
    @pytest.mark.asyncio
    async def test_concurrent_failure_increments_are_not_lost(self):
        matcher = MarketMatcher(market_index=object())
        matcher._tier2_max_consecutive_failures = 5

        async def record_failures(count: int) -> None:
            for _ in range(count):
                async with matcher._tier2_circuit_lock:
                    matcher._tier2_consecutive_failures += 1
                    if (
                        matcher._tier2_consecutive_failures
                        >= matcher._tier2_max_consecutive_failures
                    ):
                        matcher._tier2_circuit_open = True

        await asyncio.gather(record_failures(3), record_failures(3))

        async with matcher._tier2_circuit_lock:
            assert matcher._tier2_consecutive_failures == 6
            assert matcher._tier2_circuit_open is True

    @pytest.mark.asyncio
    async def test_reset_clears_circuit_state(self):
        matcher = MarketMatcher(market_index=object())
        async with matcher._tier2_circuit_lock:
            matcher._tier2_circuit_open = True
            matcher._tier2_consecutive_failures = 9

        await matcher.reset_tier2_circuit_breaker()

        async with matcher._tier2_circuit_lock:
            assert matcher._tier2_circuit_open is False
            assert matcher._tier2_consecutive_failures == 0
