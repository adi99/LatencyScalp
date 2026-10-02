"""betfair-odds cross-check: matching, market choice, no-vig pricing, edge rule."""

import pytest

from src.betfair_odds.feed import _row_key
from src.betfair_odds.verifier import (
    BetfairOddsVerifier, VerificationResult, clean_name, is_draw, name_similarity,
)


class _Feed:
    def __init__(self, boards=None, age=1.0, stale=False):
        self.boards = boards or {}
        self.age = age
        self.stale = stale

    def events(self, feed):
        return self.boards.get(feed, {})

    def feed_age_seconds(self, feed):
        return self.age

    def is_stale(self, feed):
        return self.stale


def _row(market, runner, runner_id, back, lay, *, market_type="MATCH_ODDS", size=100, handicap=0):
    return {"marketId": market, "marketType": market_type, "runner": runner,
            "runnerId": runner_id, "handicap": handicap,
            "backOdds": back, "backSize": size, "layOdds": lay, "laySize": size}


def _event(team1, team2, rows, *, sport="baseball", opens="2026-10-02T23:05:00Z", **extra):
    return {"team1": team1, "team2": team2, "sport": sport, "openTimestamp": opens,
            "rows": {_row_key(row): row for row in rows}, **extra}


def _pinnacle(**changes):
    event = {"id": "pin-1", "sport_id": 6, "home": "New York Yankees",
             "away": "Boston Red Sox", "starts": "2026-10-02T23:05:00Z",
             "liveStatus": 0, "outcome_count": 2}
    event.update(changes)
    return event


def _two_way(home_back=1.60, home_lay=1.62, away_back=2.62, away_lay=2.66, **kwargs):
    return [_row("1.1", "New York Yankees", 1, home_back, home_lay, **kwargs),
            _row("1.1", "Boston Red Sox", 2, away_back, away_lay, **kwargs)]


def _verifier(boards, **kwargs):
    feed_kwargs = {key: kwargs.pop(key) for key in ("age", "stale") if key in kwargs}
    return BetfairOddsVerifier(_Feed(boards, **feed_kwargs), **kwargs)


def _verify(verifier, pinnacle=None, *, role="home", prob=0.62, ask=55, bid=54):
    return verifier.verify(pinnacle or _pinnacle(), role=role, pinnacle_prob=prob,
                           ask_cents=ask, bid_cents=bid)


def test_names_normalize_and_compare():
    assert clean_name("Atlético Madrid FC") == "atletico madrid"
    assert clean_name("St. Louis Cardinals") == "saint louis cardinals"
    assert name_similarity("Arsenal", "Arsenal FC") == 1.0
    assert name_similarity("Boston", "Boston Red Sox") == 0.9
    assert name_similarity("Novak Djokovic", "Djokovic N.") >= 0.8
    assert name_similarity("Manchester United", "Manchester City") < 0.75
    assert name_similarity("Serena Williams", "Venus Williams") < 0.75
    assert name_similarity("Williams S.", "Venus Williams") < 0.75
    assert name_similarity("LA Lakers", "Los Angeles Lakers") >= 0.85
    assert name_similarity("NY Yankees", "New York Yankees") >= 0.85
    assert name_similarity("Borussia Dortmund", "Borussia Dortmun") > 0.75
    assert name_similarity("Inter", "Juventus") < 0.75
    assert name_similarity("", "Arsenal") == 0.0
    assert is_draw("The Draw") and not is_draw("Drawsko")


def test_betfair_odds_confirming_the_edge_verifies():
    verifier = _verifier({"live": {"E1": _event("New York Yankees", "Boston Red Sox", _two_way())}})
    result = _verify(verifier)
    # No-vig mid: 0.6203 / (0.6203 + 0.3788) = 0.6209; minus ask 55 and spread 1.
    assert result.verified and result.reason == "verified"
    assert result.betfair_odds_prob == pytest.approx(0.6209, abs=1e-3)
    assert result.betfair_odds_edge == pytest.approx(0.6209 - 0.56, abs=1e-3)
    assert result.divergence == pytest.approx(0.6209 - 0.62, abs=1e-3)
    assert result.as_dict()["betfair_odds_event_id"] == "E1"
    assert verifier.get_stats() == {"matched_events": 1, "outcomes": {"verified": 1}}


def test_betfair_odds_contradicting_the_edge_is_rejected():
    verifier = _verifier({"live": {"E1": _event("New York Yankees", "Boston Red Sox", _two_way())}})
    result = _verify(verifier, ask=62, bid=61)
    assert not result.verified and result.reason == "betfair_odds_disagrees"
    assert result.betfair_odds_edge < 0


def test_away_side_and_swapped_team_order_match_by_runner_name():
    rows = _two_way()
    verifier = _verifier({"live": {"E1": _event("Boston Red Sox", "New York Yankees", rows)}})
    result = _verify(verifier, role="away", prob=0.38, ask=30, bid=29)
    assert result.verified
    assert result.betfair_odds_prob == pytest.approx(0.3791, abs=1e-3)


def test_three_way_soccer_uses_match_odds_with_draw():
    rows = [_row("1.9", "Arsenal", 1, 2.0, 2.02), _row("1.9", "Chelsea", 2, 3.9, 3.95),
            _row("1.9", "The Draw", 3, 3.6, 3.65),
            _row("1.8", "Arsenal", 1, 1.9, 1.91, market_type="DRAW_NO_BET")]
    event = _event("Arsenal", "Chelsea", rows, sport="soccer")
    pinnacle = _pinnacle(sport_id=1, home="Arsenal", away="Chelsea", outcome_count=3)
    verifier = _verifier({"live": {"E": event}})
    draw = _verify(verifier, pinnacle, role="draw", prob=0.27, ask=20, bid=19)
    assert draw.verified and draw.market_id == "1.9"
    assert _verify(verifier, pinnacle, prob=0.5, ask=40, bid=39).verified


def test_two_way_prefers_money_line_and_rejects_three_way_match_odds():
    hockey_regulation = [_row("1.2", "New York Yankees", 1, 2.0, 2.02),
                         _row("1.2", "Boston Red Sox", 2, 3.4, 3.45),
                         _row("1.2", "The Draw", 3, 4.0, 4.1)]
    verifier = _verifier({"live": {"E": _event(
        "New York Yankees", "Boston Red Sox", hockey_regulation)}})
    assert _verify(verifier).reason == "no_comparable_market"

    money_line = _two_way(market_type="MONEY_LINE")
    for row in money_line:
        row["marketId"] = "1.3"
    verifier = _verifier({"live": {"E": _event(
        "New York Yankees", "Boston Red Sox", hockey_regulation + money_line)}})
    result = _verify(verifier)
    assert result.market_type == "MONEY_LINE" and result.market_id == "1.3"


def test_duplicate_comparable_markets_and_handicaps_are_not_guessed():
    rows = _two_way() + [dict(row, marketId="1.5") for row in _two_way()]
    verifier = _verifier({"live": {"E": _event("New York Yankees", "Boston Red Sox", rows)}})
    assert _verify(verifier).reason == "no_comparable_market"
    handicapped = _two_way(handicap=-1.5)
    verifier = _verifier({"live": {"E": _event("New York Yankees", "Boston Red Sox", handicapped)}})
    assert _verify(verifier).reason == "no_comparable_market"


@pytest.mark.parametrize("rows,reason", [
    (_two_way(home_back=0), "incomplete_book"),
    (_two_way(home_lay=1.5), "incomplete_book"),
    (_two_way(size=5), "thin_book"),
    (_two_way(home_back=1.5, home_lay=1.7), "wide_book"),
])
def test_unusable_books_are_unverified(rows, reason):
    verifier = _verifier({"live": {"E": _event("New York Yankees", "Boston Red Sox", rows)}})
    assert _verify(verifier).reason == reason


@pytest.mark.parametrize("changes,reason", [
    ({"sport_id": 7}, "unsupported_sport"),
    ({"home": "Chicago Cubs", "away": "Detroit Tigers"}, "no_betfair_odds_event"),
    ({"starts": "2026-10-03T23:05:00Z"}, "no_betfair_odds_event"),
    ({"starts": None}, "no_betfair_odds_event"),
])
def test_unmatched_pinnacle_events(changes, reason):
    verifier = _verifier({"live": {"E1": _event("New York Yankees", "Boston Red Sox", _two_way())}})
    assert _verify(verifier, _pinnacle(**changes)).reason == reason


def test_ambiguous_events_and_runners_are_rejected():
    twin = _event("New York Yankees", "Boston Red Sox", _two_way())
    verifier = _verifier({"live": {"E1": twin, "E2": dict(twin)}})
    assert _verify(verifier).reason == "ambiguous_event"

    rows = [_row("1.1", "New York Yankees", 1, 1.6, 1.62),
            _row("1.1", "New York Yankees", 2, 2.6, 2.66)]
    verifier = _verifier({"live": {"E": _event("New York Yankees", "Boston Red Sox", rows)}})
    assert _verify(verifier).reason == "runner_not_found"
    assert _verify(verifier, role="mystery").reason == "unknown_outcome"


def test_only_the_live_feed_is_searched_and_matches_are_cached():
    board = {"L": _event("New York Yankees", "Boston Red Sox", _two_way())}
    feed = _Feed({"live": board, "prematch": {"P": dict(board["L"])}})
    verifier = BetfairOddsVerifier(feed)
    live = _pinnacle(liveStatus=1)
    assert _verify(verifier, live).feed == "live"
    assert _verify(BetfairOddsVerifier(_Feed({"prematch": {"P": dict(board["L"])}})),
                   live).reason == "no_betfair_odds_event"
    board["L"]["team1"] = "renamed"  # cached match is reused while the event exists
    assert _verify(verifier, live).verified
    del board["L"]
    assert _verify(verifier, live).reason == "no_betfair_odds_event"


@pytest.mark.parametrize("kwargs,reason", [
    ({"age": None}, "stale_feed"),
    ({"age": 60.0}, "stale_feed"),
    ({"stale": True}, "stale_feed"),
])
def test_stale_feeds_are_unverified(kwargs, reason):
    verifier = _verifier(
        {"live": {"E": _event("New York Yankees", "Boston Red Sox", _two_way())}}, **kwargs)
    assert _verify(verifier).reason == reason


def test_suspended_event_missing_event_and_bad_kalshi_quote():
    event = _event("New York Yankees", "Boston Red Sox", _two_way(), status="SUSPENDED")
    verifier = _verifier({"live": {"E": event}})
    assert _verify(verifier).reason == "suspended"
    event["status"] = "OPEN"
    assert _verify(verifier, bid=None).reason == "no_kalshi_quote"
    assert _verify(verifier, bid=56).reason == "no_kalshi_quote"

    class _Vanishing(_Feed):
        def events(self, feed):
            self.calls = getattr(self, "calls", 0) + 1
            return super().events(feed) if self.calls == 1 else {}

    vanishing = BetfairOddsVerifier(_Vanishing(
        {"live": {"E": _event("New York Yankees", "Boston Red Sox", _two_way())}}))
    assert _verify(vanishing).reason == "no_betfair_odds_event"


def test_min_edge_is_configurable():
    verifier = _verifier({"live": {"E": _event("New York Yankees", "Boston Red Sox", _two_way())}},
                         min_edge=0.10)
    assert _verify(verifier).reason == "betfair_odds_disagrees"
    assert VerificationResult(False, "x").as_dict() == {"verified": False, "reason": "x"}


def test_other_sports_bad_times_and_missing_draw_are_unmatched():
    other_sport = _event("New York Yankees", "Boston Red Sox", _two_way(), sport="tennis")
    bad_time = _event("New York Yankees", "Boston Red Sox", _two_way(), opens="not a time")
    verifier = _verifier({"live": {"T": other_sport, "B": bad_time}})
    assert _verify(verifier).reason == "no_betfair_odds_event"

    rows = [_row("1.9", "Arsenal", 1, 2.0, 2.02), _row("1.9", "Chelsea", 2, 3.9, 3.95),
            _row("1.9", "Draw", 3, 3.6, 3.65)]
    verifier = _verifier({"live": {"E": _event("Arsenal", "Chelsea", rows, sport="soccer")}})
    pinnacle = _pinnacle(sport_id=1, home="Arsenal", away="Chelsea", outcome_count=3)
    assert _verify(verifier, pinnacle, role="draw", prob=.27, ask=20, bid=19).verified
    assert BetfairOddsVerifier._runner(rows[:2], "draw", None) is None


def test_negative_min_edge_tolerates_a_book_still_catching_up():
    board = {"live": {"E": _event("New York Yankees", "Boston Red Sox", _two_way())}}
    # betfair-odds 0.6209 vs ask 62 + 1c spread: edge -0.0091, slightly behind Kalshi.
    assert _verify(_verifier(board, min_edge=0.0), ask=62, bid=61).contradicts
    lenient = _verify(_verifier(board, min_edge=-0.02), ask=62, bid=61)
    assert lenient.verified and lenient.betfair_odds_edge == pytest.approx(-0.0091, abs=1e-3)
    # A clear disagreement (edge about -0.05) still blocks.
    assert _verify(_verifier(board, min_edge=-0.02), ask=65, bid=63).contradicts
