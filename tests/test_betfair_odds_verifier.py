"""betfair-odds cross-check: matching, market choice, no-vig pricing, edge rule."""

import pytest

from src.betfair_odds.feed import _row_key
from src.betfair_odds.verifier import (
    BetfairOddsVerifier, VerificationResult, clean_name, is_draw, name_similarity,
)
from tests.factories import make_bot


class _Feed:
    def __init__(self, boards=None, age=1.0, stale=False):
        self.boards = boards or {}
        self.age = age
        self.stale = stale

    def events(self, feed):
        return self.boards.get(feed, {})

    def feed_age_seconds(self, feed):
        return self.age

    def observation_age_seconds(self, feed, event_id, rows):
        return self.age

    def quote_age_seconds(self, feed, event_id, rows):
        return self.age

    def is_stale(self, feed):
        return self.stale


def _row(market, runner, runner_id, back, lay, *, market_type="MATCH_ODDS", size=100, handicap=0):
    return {"marketId": market, "marketType": market_type, "runner": runner,
            "runnerId": runner_id, "handicap": handicap, "name": "Match Odds", "sortPriority": runner_id,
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
    assert result.betfair_odds_edge == pytest.approx(0.6209 - 0.56 - 0.033978, abs=1e-3)
    assert result.divergence == pytest.approx(0.6209 - 0.62, abs=1e-3)
    assert result.as_dict()["betfair_odds_event_id"] == "E1"
    assert verifier.get_stats()["matched_events"] == 1
    assert verifier.get_stats()["outcomes"] == {"verified": 1}
    assert verifier.get_stats()["verification_ms"]["samples"] == 1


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


def test_only_the_live_feed_is_searched_and_matches_are_revalidated():
    board = {"L": _event("New York Yankees", "Boston Red Sox", _two_way())}
    feed = _Feed({"live": board, "prematch": {"P": dict(board["L"])}})
    verifier = BetfairOddsVerifier(feed)
    live = _pinnacle(liveStatus=1)
    assert _verify(verifier, live).feed == "live"
    assert _verify(BetfairOddsVerifier(_Feed({"prematch": {"P": dict(board["L"])}})),
                   live).reason == "no_betfair_odds_event"
    board["L"]["team1"] = "renamed"
    assert _verify(verifier, live).reason == "no_betfair_odds_event"
    assert verifier.get_stats()["matched_events"] == 0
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
    event = _event("New York Yankees", "Boston Red Sox", _two_way(), _market_status={"1.1": "SUSPENDED"})
    verifier = _verifier({"live": {"E": event}})
    assert _verify(verifier).reason == "suspended"
    event["_market_status"]["1.1"] = "OPEN"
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
    assert VerificationResult(False, "x").as_dict() == {
        "verified": False, "reason": "x", "price_verified": False, "incident_supported": False}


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
    lenient = _verify(_verifier(board, min_edge=-0.02), ask=59, bid=58)
    assert lenient.verified and lenient.betfair_odds_edge == pytest.approx(-0.0127, abs=1e-3)
    # A clear disagreement remains blocked after fees.
    assert _verify(_verifier(board, min_edge=-0.02), ask=65, bid=63).contradicts


@pytest.mark.parametrize("rate", [0, .02, .05])
@pytest.mark.parametrize("three_way", [False, True])
def test_commission_adjusts_both_sides_and_normalizes(rate, three_way):
    rows = _two_way()
    if three_way:
        rows.append(_row("1.1", "Draw", 3, 4.0, 4.1))
    verifier = BetfairOddsVerifier(_Feed(), commission_rate=rate)
    probabilities = [verifier._no_vig_probability(rows, row)[0] for row in rows]
    mids = [(1 / (1 + (r["backOdds"] - 1) * (1 - rate))
             + (1 - rate) / (r["layOdds"] - rate)) / 2 for r in rows]
    assert probabilities == pytest.approx([p / sum(mids) for p in mids])
    assert sum(probabilities) == pytest.approx(1)


@pytest.mark.parametrize("rate", [-.01, 1, float("nan"), float("inf")])
def test_invalid_commission_rejected(rate):
    with pytest.raises(ValueError, match="commission_rate"):
        BetfairOddsVerifier(_Feed(), commission_rate=rate)


def test_positive_gross_edge_can_fail_after_fees_and_rounding():
    verifier = _verifier({"live": {"E": _event("New York Yankees", "Boston Red Sox", _two_way())}})
    result = verifier.verify(_pinnacle(), role="home", pinnacle_prob=.62,
                             ask_cents=58, bid_cents=57, size=1)
    assert result.betfair_odds_gross_edge > 0
    assert result.kalshi_round_trip_fee_per_contract == pytest.approx(.04)
    assert result.betfair_odds_edge < 0
    assert result.contradicts


@pytest.mark.parametrize("size", [1, 100])
def test_market_fee_calculator_matches_pinnacle_entry_math(size):
    from main import LatencyBot
    from src.utils.liquidity_filter import FeeCalculator
    verifier = _verifier({"live": {"E": _event("New York Yankees", "Boston Red Sox", _two_way())}})
    from src.utils.fee_schedule import MarketFee
    calculator = FeeCalculator(fee_precision=.0001,
                               fee_lookup=lambda ticker: MarketFee("quadratic", 2) if ticker == "TEST" else None)
    bot = make_bot()
    bot.fee_calculator = calculator
    result = verifier.verify(_pinnacle(), role="home", pinnacle_prob=.62,
                             ask_cents=55, bid_cents=54, size=size, ticker="TEST",
                             fee_calculator=calculator)
    gross, _, net = bot._fee_adjusted_exit_edge(
        result.betfair_odds_prob, 55, 54, "yes", size=size, ticker="TEST")
    assert result.betfair_odds_gross_edge == pytest.approx(gross)
    assert result.betfair_odds_edge == pytest.approx(net)


@pytest.mark.parametrize("left,right", [
    ("Arsenal", "Arsenal Women"),
    ("Arsenal", "Arsenal (W)"),
    ("Arsenal", "Arsenal U21"),
    ("Arsenal U19", "Arsenal U21"),
    ("Arsenal", "Arsenal Youth"),
    ("Arsenal", "Arsenal Reserves"),
    ("Arsenal", "Arsenal II"),
    ("Arsenal II", "Arsenal III"),
    ("Arsenal", "Arsenal Academy"),
    ("Arsenal Men", "Arsenal Women"),
    ("Arsenal Women U21", "Arsenal Women U19"),
    ("Arsenal Women U21", "Arsenal U21"),
])
def test_distinct_squad_qualifiers_never_match(left, right):
    assert name_similarity(left, right) == 0
    assert name_similarity(right, left) == 0


@pytest.mark.parametrize("left,right", [
    ("Arsenal Women's FC", "Arsenal Women"),
    ("Arsenal Ladies", "Arsenal (W)"),
    ("Arsenal WFC", "Arsenal Womens"),
    ("Arsenal U-21", "Arsenal Under 21"),
    ("Arsenal U 21", "Arsenal Under-21"),
    ("Arsenal Reserve", "Arsenal Reserves"),
    ("Arsenal Junior", "Arsenal Youth"),
    ("NY Yankees U21", "New York Yankees Under 21"),
    ("Williams W.", "Williams W"),
])
def test_equivalent_squad_spellings_and_initials_match(left, right):
    assert name_similarity(left, right) >= .75
    assert name_similarity(right, left) >= .75


@pytest.mark.parametrize("suffix", [" Women", " U21", " Reserves"])
@pytest.mark.parametrize("qualified_event", [True, False])
def test_wrong_squad_cannot_supply_verification(suffix, qualified_event):
    rows = _two_way()
    for row in rows:
        row["runner"] += suffix
    event = _event("New York Yankees" + (suffix if qualified_event else ""),
                   "Boston Red Sox" + (suffix if qualified_event else ""), rows)
    verifier = _verifier({"live": {"WRONG_SQUAD": event}})
    result = _verify(verifier)
    assert not result.verified
    assert result.betfair_odds_prob is None
    assert result.reason == ("no_betfair_odds_event" if qualified_event else "runner_not_found")


def test_matching_qualified_fixture_still_verifies():
    rows = _two_way()
    for row in rows:
        row["runner"] += " Under-21"
    event = _event("New York Yankees Under 21", "Boston Red Sox Under 21", rows)
    verifier = _verifier({"live": {"YOUTH": event}})
    result = _verify(verifier, _pinnacle(home="New York Yankees U21", away="Boston Red Sox U21"))
    assert result.verified


@pytest.mark.parametrize("field,value", [
    ("team1", "Chicago Cubs"), ("team2", "Detroit Tigers"),
    ("sport", "tennis"), ("openTimestamp", "2026-10-04T23:05:00Z"),
])
def test_previously_matched_event_identity_changes_are_rejected(field, value):
    event = _event("New York Yankees", "Boston Red Sox", _two_way())
    verifier = _verifier({"live": {"E": event}})
    assert _verify(verifier).verified
    event[field] = value
    assert _verify(verifier).reason == "no_betfair_odds_event"
    assert verifier.get_stats()["matched_events"] == 0


@pytest.mark.parametrize("field,value", [
    ("home", "Chicago Cubs"), ("away", "Detroit Tigers"),
    ("sport_id", 2), ("starts", "2026-10-04T23:05:00Z"),
])
def test_same_pinnacle_id_with_changed_identity_is_revalidated(field, value):
    verifier = _verifier({"live": {"E": _event("New York Yankees", "Boston Red Sox", _two_way())}})
    assert _verify(verifier).verified
    assert _verify(verifier, _pinnacle(**{field: value})).reason == "no_betfair_odds_event"


def test_new_competing_candidate_invalidates_match_and_removal_recovers():
    event = _event("New York Yankees", "Boston Red Sox", _two_way())
    board = {"E": event}
    verifier = _verifier({"live": board})
    assert _verify(verifier).verified
    board["COMPETITOR"] = dict(event)
    assert _verify(verifier).reason == "ambiguous_event"
    assert verifier.get_stats()["matched_events"] == 0
    del board["E"]
    result = _verify(verifier)
    assert result.verified and result.betfair_odds_event_id == "COMPETITOR"


@pytest.mark.parametrize("field", ["backSize", "laySize"])
@pytest.mark.parametrize("value", [float("nan"), "NaN", float("inf"), "-Infinity",
                                    -1, None, "", "invalid", True, [], {}])
@pytest.mark.parametrize("runner_index", [0, 1])
def test_invalid_liquidity_on_any_runner_is_unverified(field, value, runner_index):
    rows = _two_way()
    rows[runner_index][field] = value
    verifier = _verifier({"live": {"E": _event("New York Yankees", "Boston Red Sox", rows)}})
    result = _verify(verifier)
    assert not result.verified and result.reason == "invalid_liquidity"
    assert result.betfair_odds_prob is None


@pytest.mark.parametrize("size,reason", [(0, "thin_book"), (19.99, "thin_book"),
                                        (20, "verified"), ("20", "verified")])
def test_valid_liquidity_still_respects_minimum(size, reason):
    verifier = _verifier({"live": {"E": _event("New York Yankees", "Boston Red Sox", _two_way(size=size))}})
    assert _verify(verifier).reason == reason


@pytest.mark.asyncio
async def test_reconnect_snapshot_with_reused_event_id_revalidates_match():
    from tests.test_betfair_odds_feed import _feed, _Socket
    import asyncio
    def snapshot(changes):
        event = _event("New York Yankees", "Boston Red Sox", _two_way())
        event["markets"] = list(event.pop("rows").values())
        event.update(changes)
        return {"type": "snapshot", "liveMap": {"E": event}}
    first_release, second_release = asyncio.Event(), asyncio.Event()
    feed = _feed([_Socket([snapshot({})], first_release),
                  _Socket([snapshot({"openTimestamp": "2026-10-04T23:05:00Z"})], second_release)])
    verifier = BetfairOddsVerifier(feed)
    for release, expected in [(first_release, "stale_quote"), (second_release, "no_betfair_odds_event")]:
        task = asyncio.create_task(feed.stream_once())
        try:
            await asyncio.sleep(0)
            assert _verify(verifier).reason == expected
        finally:
            release.set()
            await task


@pytest.mark.parametrize("quote_age", [None, 5.001, 600, float("nan"), float("inf"), -1])
def test_unusable_quote_age_cannot_verify_even_with_live_socket(quote_age):
    feed = _Feed({"live": {"E": _event("New York Yankees", "Boston Red Sox", _two_way())}})
    feed.quote_age_seconds = lambda *_: quote_age
    result = _verify(BetfairOddsVerifier(feed, max_quote_age_seconds=5))
    assert result.reason == "stale_quote" and not result.verified


def test_real_feed_verification_expires_and_recovers_after_all_runner_updates():
    from tests.betfair_wire import FixtureFeed as BetfairOddsFeed
    now = [100.0]
    feed = BetfairOddsFeed(api_key="offline", ws_url="wss://unused.invalid", clock=lambda: now[0], wall_clock=lambda: now[0])
    feed._connected = True
    event = _event("New York Yankees", "Boston Red Sox", _two_way())
    event["markets"] = list(event.pop("rows").values())
    feed.apply_frame({"type": "snapshot", "liveMap": {"E": event}})
    # A snapshot is only an observation. A timestamped price change is evidence.
    for row in event["markets"]:
        row["backOdds"] += .001
    feed.apply_frame({"type": "delta", "events": {"E": {"rows": event["markets"], "ts": now[0] * 1000}}})
    verifier = BetfairOddsVerifier(feed, max_quote_age_seconds=5)
    now[0] += 5
    assert _verify(verifier).verified
    now[0] += .001
    feed.apply_frame({"type": "update", "changed": {}})
    expired = _verify(verifier)
    assert expired.reason == "stale_quote"
    assert expired.quote_age_seconds == pytest.approx(5.001)
    event["markets"][0]["backOdds"] += .001
    feed.apply_frame({"type": "delta", "events": {"E": {"rows": event["markets"][:1], "ts": now[0] * 1000}}})
    assert _verify(verifier).reason == "stale_quote"
    event["markets"][1]["backOdds"] += .001
    feed.apply_frame({"type": "delta", "events": {"E": {"rows": event["markets"][1:], "ts": now[0] * 1000}}})
    result = _verify(verifier)
    assert result.verified and result.quote_age_seconds == 0


@pytest.mark.parametrize("ask,bid,verified", [(46, 45, False), (44, 43, True)])
def test_default_threshold_rejects_fee_adjusted_losses(ask, bid, verified):
    rows = _two_way(home_back=2, home_lay=2.02, away_back=2, away_lay=2.02)
    verifier = _verifier({"live": {"E": _event("New York Yankees", "Boston Red Sox", rows)}})
    result = verifier.verify(_pinnacle(), role="home", pinnacle_prob=.6,
                             ask_cents=ask, bid_cents=bid, size=1)
    assert result.betfair_odds_gross_edge > 0
    assert result.kalshi_round_trip_fee_per_contract == pytest.approx(.04)
    assert result.verified is verified
    assert (result.betfair_odds_edge >= 0) is verified



def test_verifier_never_confirms_partial_snapshot_before_ambiguity_arrives():
    from tests.betfair_wire import FixtureFeed as BetfairOddsFeed
    feed = BetfairOddsFeed(api_key="offline", ws_url="wss://unused.invalid")
    feed._connected = True
    event = _event("New York Yankees", "Boston Red Sox", _two_way())
    event["markets"] = list(event.pop("rows").values())
    verifier = BetfairOddsVerifier(feed)
    feed.apply_frame({"type": "snapshot", "seq": 0, "final": False, "meta": {"event_count": 2}, "liveMap": {"E1": event}})
    assert not _verify(verifier).verified
    feed.apply_frame({"type": "snapshot", "seq": 1, "final": True, "liveMap": {"E2": event}})
    assert _verify(verifier).reason == "ambiguous_event"


def test_new_delta_event_verifies_then_head_date_change_invalidates_match():
    from tests.betfair_wire import FixtureFeed as BetfairOddsFeed
    feed = BetfairOddsFeed(api_key="offline", ws_url="wss://unused.invalid")
    feed._connected = True
    feed.apply_frame({"type": "snapshot", "liveMap": {}})
    head = _event("New York Yankees", "Boston Red Sox", _two_way())
    rows = list(head.pop("rows").values())
    feed.apply_frame({"type": "delta", "events": {"E": {"new": True, "head": head, "rows": rows, "ts": feed.wall_clock() * 1000}}})
    verifier = BetfairOddsVerifier(feed)
    assert _verify(verifier).verified
    feed.apply_frame({"type": "delta", "events": {"E": {
        "head": {**head, "openTimestamp": "2026-10-04T23:05:00Z"}, "rows": rows}}})
    assert _verify(verifier).reason == "no_betfair_odds_event"


@pytest.mark.parametrize("suffix", ["B", "C", "W", "M", "(B)", "(W)"])
@pytest.mark.parametrize("context", [None, "team"])
def test_short_team_suffixes_are_distinct(suffix, context):
    assert name_similarity("Arsenal", "Arsenal " + suffix, entity_type=context) == 0
    assert name_similarity("Arsenal " + suffix, "Arsenal", entity_type=context) == 0


@pytest.mark.parametrize("left,right", [("Arsenal B", "Arsenal II"),
    ("Arsenal W", "Arsenal Women"), ("Arsenal W U21", "Arsenal Women Under-21")])
def test_short_and_long_team_qualifiers_agree(left, right):
    assert name_similarity(left, right, entity_type="team") == 1


@pytest.mark.parametrize("left,right", [("Ben Shelton", "Shelton B."),
                                         ("Yibing Wu", "Wu Y.")])
def test_tennis_initials_remain_valid(left, right):
    assert name_similarity(left, right, entity_type="player") >= .75
    assert name_similarity(right, left, entity_type="player") >= .75
    assert name_similarity("Shelton", "Shelton B.", entity_type="player") == 0


@pytest.mark.parametrize("suffix", [" B", " W"])
@pytest.mark.parametrize("qualified_event", [True, False])
def test_short_squad_suffix_cannot_verify_other_team(suffix, qualified_event):
    rows = _two_way()
    for row in rows:
        row["runner"] += suffix
    verifier = _verifier({"live": {"E": _event(
        "New York Yankees" + (suffix if qualified_event else ""),
        "Boston Red Sox" + (suffix if qualified_event else ""), rows)}})
    result = _verify(verifier)
    assert not result.verified
    assert result.reason == ("no_betfair_odds_event" if qualified_event else "runner_not_found")


def test_tennis_context_reaches_event_and_runner_matching():
    rows = [_row("1.1", "Shelton B.", 1, 1.6, 1.62),
            _row("1.1", "Paul T.", 2, 2.62, 2.66)]
    event = _event("Shelton B.", "Paul T.", rows, sport="tennis")
    verifier = _verifier({"live": {"E": event}})
    assert _verify(verifier, _pinnacle(sport_id=2, home="Ben Shelton", away="Tommy Paul")).verified


def test_exact_break_even_passes_with_real_rounded_fees():
    rows = _two_way(home_back=2, home_lay=2.02, away_back=2, away_lay=2.02)
    verifier = _verifier({"live": {"E": _event("New York Yankees", "Boston Red Sox", rows)}})
    result = verifier.verify(_pinnacle(), role="home", pinnacle_prob=.6,
                             ask_cents=45, bid_cents=44, size=1)
    assert result.betfair_odds_prob == .5
    assert result.kalshi_round_trip_fee_per_contract == .04
    assert abs(result.betfair_odds_edge) < 1e-12
    assert result.verified


@pytest.mark.parametrize("threshold", [0, .05])
@pytest.mark.parametrize("offset,allowed", [(-1e-14, True), (-1e-10, False), (-.0001, False), (0, True), (1e-10, True)])
def test_threshold_tolerance_is_absolute_and_tightly_bounded(threshold, offset, allowed):
    from types import SimpleNamespace
    verifier = _verifier({"live": {"E": _event("New York Yankees", "Boston Red Sox", _two_way())}}, min_edge=threshold)
    result = verifier.verify(_pinnacle(), role="home", pinnacle_prob=.62,
        ask_cents=55, bid_cents=54, size=1,
        fee_calculator=SimpleNamespace(adjust_edge_for_fees=lambda **_: threshold + offset))
    assert result.verified is allowed


@pytest.mark.parametrize("mode", ["delta", "full"])
def test_market_status_isolated_and_preserved_through_other_updates(mode):
    from tests.betfair_wire import FixtureFeed as BetfairOddsFeed
    feed = BetfairOddsFeed(api_key="offline", ws_url="wss://unused.invalid")
    feed._connected = True
    rows = _two_way()
    total = _row("TOTAL", "Over 8.5", 3, 2, 2.02, market_type="OVER_UNDER_85")
    event = _event("New York Yankees", "Boston Red Sox", rows + [total])
    event["markets"] = list(event.pop("rows").values())
    feed.apply_frame({"type": "snapshot", "liveMap": {"E": event}})
    for row in rows:
        row["backOdds"] += .001
    feed.apply_frame({"type": "delta", "events": {"E": {"rows": rows, "ts": feed.wall_clock() * 1000}}})
    event["markets"] = rows + [total]
    verifier = BetfairOddsVerifier(feed)
    def update(changed, status):
        if mode == "delta":
            feed.apply_frame({"type": "delta", "events": {"E": {
                "rows": changed, "status": status, "ts": feed.wall_clock() * 1000}}})
        else:
            replacement = {_row_key(row): row for row in changed}
            event["markets"] = [replacement.get(_row_key(row), row) for row in event["markets"]]
            feed.apply_frame({"type": "update", "changed": {"E": {
                **event, "status": status, "ts": feed.wall_clock() * 1000}}})
    # Status is scoped even when winner rows are still priced.
    update([{**total, "backSize": 99}], "SUSPENDED")
    assert _verify(verifier).verified
    update([{**rows[0], "backSize": 98}], "SUSPENDED")
    assert _verify(verifier).reason == "suspended"
    update([{**total, "backSize": 97}], "OPEN")
    assert _verify(verifier).reason == "suspended"
    update([], None)  # resync must not clear the winner's suspension
    assert _verify(verifier).reason == "suspended"
    update([{**rows[0], "backSize": 96}], "OPEN")
    assert _verify(verifier).verified
    update([{**rows[0], "backSize": 95}], "CLOSED")
    assert _verify(verifier).reason == "market_not_open"


def test_unassignable_full_frame_status_does_not_guess_market():
    from tests.betfair_wire import FixtureFeed as BetfairOddsFeed
    feed = BetfairOddsFeed(api_key="offline", ws_url="wss://unused.invalid")
    feed._connected = True
    event = _event("New York Yankees", "Boston Red Sox", _two_way())
    event["markets"] = list(event.pop("rows").values()) + [
        _row("TOTAL", "Over", 3, 2, 2.02, market_type="OVER_UNDER_85")]
    feed.apply_frame({"type": "snapshot", "liveMap": {"E": {**event, "status": "SUSPENDED"}}})
    assert _verify(BetfairOddsVerifier(feed)).reason == "market_status_unknown"
    feed.apply_frame({"type": "snapshot", "liveMap": {"E": event}})
    assert _verify(BetfairOddsVerifier(feed)).reason == "stale_quote"
