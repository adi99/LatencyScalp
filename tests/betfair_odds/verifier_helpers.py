"""Shared builders for the Betfair odds verifier tests.

Other test modules import these too (tests/test_current_price_evidence.py), so
they live here rather than inside a test module.
"""
from src.betfair_odds.feed import _row_key
from src.betfair_odds.verifier import BetfairOddsVerifier
from tests.betfair_wire import FixtureFeed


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


def price_board():
    """A live two-way baseball board on a fixture feed, and an ``update`` that sends a delta."""
    now = [1000.0]
    feed = FixtureFeed(api_key="offline", ws_url="wss://unused", clock=lambda: now[0], wall_clock=lambda: now[0])
    feed._connected = True
    rows = _two_way()
    event = _event("New York Yankees", "Boston Red Sox", rows)
    event["markets"] = list(event.pop("rows").values())
    feed.apply_frame({"type": "snapshot", "liveMap": {"E": event}})
    verifier = BetfairOddsVerifier(feed)
    def update(supplied, **fields):
        feed.apply_frame({"type": "delta", "events": {"E": {
            "rows": supplied, "ts": now[0] * 1000, **fields}}})
    return feed, now, rows, event, verifier, update


class Clock:
    now = 1000.0
    def __call__(self):
        return self.now


def suspension_board(mode="delta"):
    """A live soccer MATCH_ODDS board, a Pinnacle home drop, and helpers to suspend and verify."""
    clock = Clock()
    feed = FixtureFeed(api_key="offline", ws_url="wss://unused", clock=clock, wall_clock=clock)
    feed._connected = True
    rows = [{"marketId": "WIN", "marketType": "MATCH_ODDS", "runnerId": i,
             "runner": name, "handicap": 0, "backOdds": 0, "layOdds": 0,
             "name": "Match Odds", "sortPriority": i,
             "backSize": 0, "laySize": 0}
            for i, name in enumerate(("Arsenal", "Chelsea", "The Draw"), 1)]
    event = {"team1": "Arsenal", "team2": "Chelsea", "sport": "soccer",
             "openTimestamp": "2026-10-02T12:00:00Z", "markets": rows, "inPlay": True}
    feed.apply_frame({"type": "snapshot", "liveMap": {"E": event}})
    def update(**fields):
        fields = {"marketId": "WIN", "status": "SUSPENDED", "suspendReason": "Goal",
                  "ts": clock() * 1000, "inPlay": True, **fields}
        if mode == "delta":
            feed.apply_frame({"type": "delta", "events": {"E": fields}})
        else:
            feed.apply_frame({"type": "update", "changed": {"E": {**event, **fields}}})
    pinnacle = {"id": "P", "sport_id": 1, "home": "Arsenal", "away": "Chelsea",
                "starts": event["openTimestamp"], "outcome_count": 3, "liveStatus": 1,
                "source": "pinnodds_sse_drop", "pinnodds_drop": {
                    "outcome": "Home", "period": 0, "from_price": 3, "to_price": 2,
                    "alerted": clock(), "received_at": clock()}}
    verifier = BetfairOddsVerifier(feed, wall_clock=clock)
    def verify(**kwargs):
        return verifier.verify(pinnacle, role="home", pinnacle_prob=.6,
                               ask_cents=40, bid_cents=39, **kwargs)
    return clock, feed, event, pinnacle, verifier, update, verify
