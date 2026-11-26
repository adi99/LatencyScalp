"""Esports: title routing, local matching (SportsMeld does not support it), and the feed path."""
import json
import os
import time
from datetime import datetime, timedelta, timezone

import pytest

import config
from src.matching.esports_matcher import EsportsResolver, TeamAliases, team_key
from src.matching.normalizer import PinnacleNormalizer
from src.matching.sports import (
    DEFAULT_SPORTS_TO_MONITOR, ESPORTS_TITLE_TAGS, PINNODDS_SPORTS, esports_title, matching_sport,
    sport_for_series,
)
from src.matching.sportsmeld_matcher import (
    MATCHED, NO_MATCH, PENDING, START_TIME_MISMATCH, VENUE_GAME_CONTESTED,
)
from src.matching.warmup import fixture_identity
from src.pinnacle.moneyline import full_match_moneyline
from src.pinnacle.sse import PinnoddsSSEClient
from tests.matching.test_normalizer import complete, drop, feed, latest
from tests.sportsmeld_fakes import market
from tests.matching.sportsmeld_matcher_helpers import make_matcher

# A real pair: Pinnacle's "MEIA NOITE vs ALKA" at 21:00 UTC on 21 Nov 2026 is
# Kalshi's KXCS2GAME-26NOV211600MEIALKAA (4:00 PM EST).
CS2_GAME = "KXCS2GAME-26NOV211600MEIALKAA"
STARTS = datetime(2026, 11, 21, 21, 0, tzinfo=timezone.utc)


def cs2_game(event=CS2_GAME, names=("MEIA NOITE", "ALKA"), suffixes=("MEI", "ALKAA")):
    expiration = "2026-11-22T02:00:00Z"
    return [market(f"{event}-{suffix}", event, name, close_time="2026-11-25T02:00:00Z",
                   expected_expiration=expiration)
            for name, suffix in zip(names, suffixes)]


def esport(event_id="7", *, home="MEIA NOITE", away="ALKA", starts=STARTS, sport="esports_cs2",
           date="2026-11-21"):
    return {
        "event_id": str(event_id), "sport": sport, "game_date_et": date, "starts_utc": starts,
        "home_name_original": home, "away_name_original": away, "is_three_way_market": False,
    }


async def resolve(matcher, event):
    assert matcher.lookup(event)[0] == PENDING
    await matcher.resolve_pending_once()
    return matcher.lookup(event)


class TestEsportsRouting:
    def test_titles_are_read_from_the_league_name(self):
        assert esports_title("CS2 - CCT South America Challengers") == "esports_cs2"
        assert esports_title("Counter-Strike - BLAST Premier") == "esports_cs2"
        assert esports_title("Dota 2 - PGL Wallachia") == "esports_dota2"
        assert esports_title("League of Legends - LCK") == "esports_lol"
        assert esports_title("valorant") == "esports_valorant"

    @pytest.mark.parametrize("league", [None, "", "FIFA - eAdriatic League", "Rainbow Six - Europe", 7])
    def test_an_unknown_or_missing_title_is_never_guessed(self, league):
        assert esports_title(league) is None
        assert matching_sport("esports", {"league": league}) is None

    def test_other_sports_are_matched_under_their_own_name(self):
        assert matching_sport("tennis", {"league": "CS2 - x"}) == "tennis"

    def test_kalshi_series_are_whole_match_markets_per_title(self):
        assert sport_for_series("KXCS2GAME") == "esports_cs2"
        assert sport_for_series("KXDOTA2GAME") == "esports_dota2"
        assert sport_for_series("KXLOLGAME") == "esports_lol"
        assert sport_for_series("KXVALORANTGAME") == "esports_valorant"

    def test_esports_can_be_monitored_but_is_not_on_by_default(self):
        assert PINNODDS_SPORTS[11] == "esports"
        assert "esports" not in DEFAULT_SPORTS_TO_MONITOR.split(",")
        settings = type("TestConfig", (config.Config,), {"SPORTS_TO_MONITOR": ["soccer", "esports"]})
        assert settings._sportsmeld_sport_errors() == []
        golf = type("TestConfig", (config.Config,), {"SPORTS_TO_MONITOR": ["golf"]})
        assert golf._sportsmeld_sport_errors()

    def test_a_complete_esports_book_with_a_null_draw_is_two_way(self):
        event = {"periods": {"num_0": {"money_line": {"home": 1.83, "away": 2.0, "draw": None}}}}
        assert full_match_moneyline(event, sport_id=11)[0] == 2

    def test_a_priced_draw_still_makes_it_three_way(self):
        event = {"periods": {"num_0": {"money_line": {"home": 2.5, "away": 2.5, "draw": 4.0}}}}
        assert full_match_moneyline(event, sport_id=11)[0] == 3


class TestEsportsNormalization:
    @staticmethod
    def message(league="CS2 - CCT South America Challengers"):
        return {"id": 1640836465, "sport_id": 11, "home": "MEIA NOITE", "away": "ALKA",
                "starts": "2026-11-21T21:00:00Z", "period": 0, "league": league,
                "moneyline": {"home": -121, "away": 100}}

    @pytest.mark.asyncio
    async def test_the_title_becomes_the_sport_and_the_league_is_kept(self):
        normalized = await PinnacleNormalizer().normalize(self.message())
        assert normalized["sport"] == "esports_cs2"
        assert normalized["league"] == "CS2 - CCT South America Challengers"
        assert normalized["game_date_et"] == "2026-11-21"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("league", [None, "Rainbow Six - Europe"])
    async def test_an_esports_event_without_a_supported_title_is_filtered(self, league):
        normalizer = PinnacleNormalizer()
        assert await normalizer.normalize(self.message(league)) is None
        stats = await normalizer.get_stats()
        assert stats["unsupported_sport"] == 1

    def test_warmup_discovers_esports_under_their_title(self):
        now = STARTS - timedelta(hours=1)
        row = {"event_id": 7, "home": "MEIA NOITE", "away": "ALKA", "starts": "2026-11-21T21:00:00Z",
               "league": "CS2 - CCT South America Challengers",
               "periods": {"num_0": {"money_line": {"home": 1.83, "away": 2.0, "draw": None}}}}
        assert fixture_identity(row, 11, now)["sport"] == "esports_cs2"
        assert fixture_identity({**row, "league": None}, 11, now) is None


class TestLeagueReachesThePipeline:
    @pytest.fixture
    def client(self, monkeypatch):
        monkeypatch.setattr("src.pinnacle.sse.time.time", lambda: 1000.0)
        return PinnoddsSSEClient(sse_url="https://test.invalid/unused")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["full", "raw", "nvp"])
    async def test_every_message_path_carries_the_league(self, client, kind):
        await feed(client, kind, league="CS2 - CCT South America Challengers")
        assert latest(client)["league"] == "CS2 - CCT South America Challengers"

    @pytest.mark.asyncio
    async def test_drops_without_a_league_keep_the_known_one_and_still_update_prices(self, client):
        await feed(client, "raw", league="CS2 - CCT South America Challengers")
        later = time.time() + 2
        await client._process_sse_data(json.dumps(
            [drop(alerted=later, to_price=2.4), drop("away", alerted=later, to_price=1.7)]))
        event = latest(client)
        assert event["league"] == "CS2 - CCT South America Challengers"
        assert event["moneyline"] == {"home": 140, "away": -143}

    def test_the_league_is_not_game_identity(self):
        assert "league" not in PinnoddsSSEClient.GAME_IDENTITY_FIELDS
        assert PinnoddsSSEClient._league({"league": " "}, {"league": "Dota 2 - x"}) == {"league": "Dota 2 - x"}
        assert PinnoddsSSEClient._league({}, None) == {}


class TestTeamNames:
    @pytest.mark.parametrize("pinnacle,kalshi", [
        ("G2 Esports", "G2"), ("Team Liquid", "Liquid"), ("Rounds GG", "RoundsGG"),
        ("Grêmio e-Sports", "Gremio Esports"), ("MEIA NOITE", "Meia Noite"), ("Hermine Esports Club", "Hermine"),
    ])
    def test_spelling_differences_between_feeds_are_ignored(self, pinnacle, kalshi):
        assert team_key(pinnacle) == team_key(kalshi)

    @pytest.mark.parametrize("first,second", [
        ("MOUZ", "MOUZ NXT"), ("NAVI", "NAVI Junior"), ("RED Canids", "RED Canids Academy"),
        ("INOX Division", "ex-INOX Division"), ("Spirit Academy", "Spirit Academy Green"),
        ("Natus Vincere", "NAVI"),
    ])
    def test_different_squads_and_abbreviations_never_match(self, first, second):
        assert team_key(first) != team_key(second)

    def test_a_name_of_only_generic_words_keeps_them(self):
        assert team_key("Team Gaming") == "teamgaming"

    def test_a_trailing_title_word_is_ignored_only_in_its_title(self):
        # Kalshi lists Pinnacle's "DENDELE" as "DENDELE CS" in its CS2 markets.
        cs2, dota = ESPORTS_TITLE_TAGS["esports_cs2"], ESPORTS_TITLE_TAGS["esports_dota2"]
        assert team_key("DENDELE CS", cs2) == team_key("DENDELE", cs2) == "dendele"
        assert team_key("DENDELE CS", dota) == "dendelecs"
        assert team_key("DENDELE CS") == "dendelecs"

    def test_a_title_word_that_is_the_whole_name_is_kept(self):
        assert team_key("CS", ESPORTS_TITLE_TAGS["esports_cs2"]) == "cs"

    def test_only_the_last_word_is_a_title_tag(self):
        cs2 = ESPORTS_TITLE_TAGS["esports_cs2"]
        assert team_key("CS Rangers", cs2) == "csrangers"


class TestTeamAliases:
    def write(self, tmp_path, data):
        path = tmp_path / "aliases.json"
        path.write_text(json.dumps(data), encoding="utf-8")
        return path

    def test_names_in_one_group_share_a_canonical_name(self, tmp_path):
        aliases = TeamAliases(self.write(tmp_path, {"version": 1, "teams": [["Natus Vincere", "NAVI"]]}))
        assert aliases.canonical(team_key("NAVI")) == aliases.canonical(team_key("Natus Vincere"))
        assert aliases.canonical(team_key("NAVI Junior")) == "navijunior"

    @pytest.mark.parametrize("data", [
        {"version": 2, "teams": []},
        {"version": 1, "teams": [["Only one"]]},
        {"version": 1, "teams": [["A team", "B team"], ["B team", "C team"]]},  # joins different teams
        {"version": 1, "teams": [["Natus Vincere", "!!!"]]},
    ])
    def test_an_invalid_file_is_ignored_as_a_whole(self, tmp_path, data):
        aliases = TeamAliases(self.write(tmp_path, data))
        assert aliases.canonical("a") == "a" and aliases.canonical("b") == "b"

    def test_a_missing_file_means_no_aliases(self, tmp_path):
        assert TeamAliases(tmp_path / "absent.json").canonical("navi") == "navi"
        assert TeamAliases(None).canonical("navi") == "navi"

    def test_edits_apply_without_a_restart(self, tmp_path):
        path = self.write(tmp_path, {"version": 1, "teams": []})
        aliases = TeamAliases(path)
        assert aliases.canonical("navi") == "navi"
        path.write_text(json.dumps({"version": 1, "teams": [["Natus Vincere", "NAVI"]]}), encoding="utf-8")
        os.utime(path, ns=(path.stat().st_atime_ns, path.stat().st_mtime_ns + 1_000_000))
        assert aliases.canonical("navi") == "natusvincere"


class TestEsportsMatching:
    @pytest.mark.asyncio
    async def test_a_real_cs2_match_is_matched_without_calling_sportsmeld(self):
        matcher, client, _, _ = make_matcher({"KXCS2GAME": cs2_game()})
        state, resolution = await resolve(matcher, esport())
        assert state == MATCHED
        assert (resolution.home_ticker, resolution.away_ticker) == (f"{CS2_GAME}-MEI", f"{CS2_GAME}-ALKAA")
        assert client.event_calls == [] and client.name_calls == []

    @pytest.mark.asyncio
    async def test_sides_are_assigned_by_name_not_by_kalshi_order(self):
        matcher, _, _, _ = make_matcher({"KXCS2GAME": cs2_game()})
        state, resolution = await resolve(matcher, esport(home="ALKA", away="MEIA NOITE"))
        assert state == MATCHED
        assert (resolution.home_ticker, resolution.away_ticker) == (f"{CS2_GAME}-ALKAA", f"{CS2_GAME}-MEI")

    @pytest.mark.asyncio
    async def test_generic_word_differences_still_match(self):
        game = "KXCS2GAME-26NOV211600G2LIQ"
        matcher, _, _, _ = make_matcher({"KXCS2GAME": cs2_game(game, ("G2", "Liquid"), ("G2", "LIQ"))})
        state, _ = await resolve(matcher, esport(home="G2 Esports", away="Team Liquid"))
        assert state == MATCHED

    @pytest.mark.asyncio
    async def test_an_academy_squad_is_never_the_main_team(self):
        game = "KXCS2GAME-26NOV211600MOUZNXTALKAA"
        matcher, _, _, _ = make_matcher({"KXCS2GAME": cs2_game(game, ("MOUZ NXT", "ALKA"), ("MOUZ", "ALKAA"))})
        state, _ = await resolve(matcher, esport(home="MOUZ", away="ALKA"))
        assert state == NO_MATCH
        assert matcher.get_stats()["rejections"] == {"no_match": 1}

    @pytest.mark.asyncio
    async def test_only_one_team_matching_is_no_match(self):
        matcher, _, _, _ = make_matcher({"KXCS2GAME": cs2_game()})
        state, _ = await resolve(matcher, esport(away="Rush"))
        assert state == NO_MATCH

    @pytest.mark.asyncio
    async def test_the_same_teams_meeting_hours_later_are_another_match(self):
        # Same teams, same day, five hours later: not the listed match.
        matcher, _, _, _ = make_matcher({"KXCS2GAME": cs2_game()})
        state, _ = await resolve(matcher, esport(starts=STARTS + timedelta(hours=5)))
        assert state == NO_MATCH
        stats = matcher.get_stats()
        assert stats["esports"]["start_mismatches"] == 1
        # The names matched, so this is not reported as a name problem.
        assert stats["esports"]["name_mismatches"] == 0
        assert stats["rejections"] == {START_TIME_MISMATCH: 1}

    @pytest.mark.asyncio
    async def test_kalshis_title_suffix_on_a_team_name_still_matches(self):
        # A real pair: Pinnacle's "9z vs DENDELE" at 08:00 UTC on 25 Nov 2026 is
        # Kalshi's KXCS2GAME-26NOV250300DEN9Z, whose outcome is "DENDELE CS".
        game = "KXCS2GAME-26NOV250300DEN9Z"
        matcher, _, _, _ = make_matcher({"KXCS2GAME": cs2_game(game, ("DENDELE CS", "9z"), ("DEN", "9Z"))})
        state, resolution = await resolve(matcher, esport(
            home="9z", away="DENDELE", starts=datetime(2026, 11, 25, 8, 0, tzinfo=timezone.utc),
            date="2026-11-25"))
        assert state == MATCHED
        assert (resolution.home_ticker, resolution.away_ticker) == (f"{game}-9Z", f"{game}-DEN")

    @pytest.mark.asyncio
    async def test_an_esports_no_match_is_logged_for_the_operator(self, caplog):
        matcher, _, _, _ = make_matcher({"KXCS2GAME": cs2_game()})
        with caplog.at_level("INFO"):
            await resolve(matcher, esport(away="Rush"))
        assert "no_match" in caplog.text and "ESPORTS_TEAM_ALIASES_FILE" in caplog.text

    @pytest.mark.asyncio
    async def test_a_dota_event_is_never_compared_with_cs2_games(self):
        matcher, _, _, _ = make_matcher({"KXCS2GAME": cs2_game()})
        state, _ = await resolve(matcher, esport(sport="esports_dota2"))
        assert state == NO_MATCH
        assert matcher.get_stats()["rejections"] == {"no_kalshi_fixture": 1}

    @pytest.mark.asyncio
    async def test_outcome_names_that_normalize_alike_are_never_assigned(self):
        game = "KXCS2GAME-26NOV211600XXE"
        matcher, _, _, _ = make_matcher({"KXCS2GAME": cs2_game(game, ("Team X", "X Esports"), ("X", "XE"))})
        state, _ = await resolve(matcher, esport(home="Team X", away="X Esports"))
        assert state == NO_MATCH

    @pytest.mark.asyncio
    async def test_an_abbreviation_matches_only_through_the_alias_file(self, tmp_path):
        game = "KXCS2GAME-26NOV211600NAVIALKAA"
        markets = {"KXCS2GAME": cs2_game(game, ("Natus Vincere", "ALKA"), ("NAVI", "ALKAA"))}
        matcher, _, _, _ = make_matcher(markets)
        assert (await resolve(matcher, esport(home="NAVI")))[0] == NO_MATCH

        path = tmp_path / "aliases.json"
        path.write_text(json.dumps({"version": 1, "teams": [["Natus Vincere", "NAVI"]]}), encoding="utf-8")
        matcher, _, _, _ = make_matcher(markets, esports_aliases=TeamAliases(path))
        state, resolution = await resolve(matcher, esport(home="NAVI"))
        assert state == MATCHED and resolution.home_ticker == f"{game}-NAVI"

    @staticmethod
    def write_aliases(path, teams):
        existed = path.exists()
        old = path.stat().st_mtime_ns if existed else 0
        path.write_text(json.dumps({"version": 1, "teams": teams}), encoding="utf-8")
        # Coarse file clocks can leave the timestamp unchanged; force a new one.
        os.utime(path, ns=(path.stat().st_atime_ns, max(path.stat().st_mtime_ns, old + 1_000_000)))

    @pytest.mark.asyncio
    async def test_an_added_alias_rematches_a_rejected_game_without_a_restart(self, tmp_path):
        game = "KXCS2GAME-26NOV211600NAVIALKAA"
        markets = {"KXCS2GAME": cs2_game(game, ("Natus Vincere", "ALKA"), ("NAVI", "ALKAA"))}
        path = tmp_path / "aliases.json"
        self.write_aliases(path, [])
        matcher, _, _, _ = make_matcher(markets, esports_aliases=TeamAliases(path))
        assert (await resolve(matcher, esport(home="NAVI")))[0] == NO_MATCH

        self.write_aliases(path, [["Natus Vincere", "NAVI"]])
        assert matcher.check_alias_changes() is True

        state, resolution = await resolve(matcher, esport(home="NAVI"))
        assert state == MATCHED and resolution.home_ticker == f"{game}-NAVI"

    @pytest.mark.asyncio
    async def test_a_removed_alias_withdraws_the_mapping_it_made(self, tmp_path):
        game = "KXCS2GAME-26NOV211600NAVIALKAA"
        markets = {"KXCS2GAME": cs2_game(game, ("Natus Vincere", "ALKA"), ("NAVI", "ALKAA"))}
        path = tmp_path / "aliases.json"
        self.write_aliases(path, [["Natus Vincere", "NAVI"]])
        matcher, _, _, _ = make_matcher(markets, esports_aliases=TeamAliases(path))
        assert (await resolve(matcher, esport(home="NAVI")))[0] == MATCHED

        # The alias was wrong. An index rebuild alone used to keep the mapping.
        self.write_aliases(path, [])
        matcher.on_index_refreshed()
        assert matcher.check_alias_changes() is True
        assert (await resolve(matcher, esport(home="NAVI")))[0] == NO_MATCH

    @pytest.mark.asyncio
    async def test_unchanged_aliases_keep_every_verdict(self, tmp_path):
        path = tmp_path / "aliases.json"
        self.write_aliases(path, [])
        matcher, _, _, _ = make_matcher({"KXCS2GAME": cs2_game()}, esports_aliases=TeamAliases(path))
        assert (await resolve(matcher, esport()))[0] == MATCHED
        assert matcher.check_alias_changes() is False
        assert matcher.lookup(esport())[0] == MATCHED

    @pytest.mark.asyncio
    async def test_two_pinnacle_games_claiming_one_match_both_lose_it(self):
        matcher, _, _, _ = make_matcher({"KXCS2GAME": cs2_game()})
        first, other = esport("7"), esport("8", starts=STARTS + timedelta(minutes=30))
        matcher.lookup(first)
        matcher.lookup(other)
        await matcher.resolve_pending_once()
        assert matcher.lookup(first)[0] == matcher.lookup(other)[0] == NO_MATCH
        assert matcher.get_stats()["rejections"] == {VENUE_GAME_CONTESTED: 2}

    def test_the_resolver_reports_why_nothing_matched(self):
        resolver = EsportsResolver(max_start_delta_seconds=5400)
        assert resolver.get_stats() == {"event_checks": 0, "name_mismatches": 0, "start_mismatches": 0}


# --- Rejections for match review -----------------------------------------------


@pytest.mark.asyncio
async def test_the_matcher_lists_esports_rejections_with_their_candidate_games():
    game = "KXCS2GAME-26NOV211600NAVIALKAA"
    matcher, _, _, _ = make_matcher({"KXCS2GAME": cs2_game(game, ("Natus Vincere", "ALKA"), ("NAVI", "ALKAA"))})
    await resolve(matcher, esport("7", home="NAVI"))
    await resolve(matcher, esport("8", starts=STARTS + timedelta(hours=5), home="Natus Vincere"))
    rows = {row["event_id"]: row for row in matcher.review_rejections()}
    assert rows["7"]["reason"] == "no_match" and rows["7"]["home"] == "NAVI"
    assert rows["7"]["candidates"] == [{"event_ticker": game, "outcomes": ["Natus Vincere", "ALKA"],
                                        "start_time_utc": rows["7"]["candidates"][0]["start_time_utc"], "start_time_exact": True}]
    assert rows["8"]["reason"] == "start_time_mismatch"
