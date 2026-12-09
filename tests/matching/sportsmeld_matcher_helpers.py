"""Shared builders for test_sportsmeld_matcher.py (sportsMeld matching of Pinnacle events to venue games); other test modules use them too."""
from datetime import datetime, timezone

from src.matching.sportsmeld_matcher import MATCHED, SportsMeldMatcher
from tests.sportsmeld_fakes import Clock, FakeSportsMeld, build_index, mlb_game


STARTS = datetime(2026, 10, 1, 2, 0, tzinfo=timezone.utc)


def normalized(event_id="1", *, home="San Diego Padres", away="Chicago Cubs", starts=STARTS,
               sport="baseball", date="2026-09-30", three_way=False, league=None):
    event = {
        "event_id": str(event_id), "sport": sport, "game_date_et": date, "starts_utc": starts,
        "home_name_original": home, "away_name_original": away,
        "is_three_way_market": three_way,
    }
    if league is not None:
        event["league"] = league
    return event


def make_matcher(markets=None, **kwargs):
    index = build_index(markets or {"KXMLBGAME": mlb_game()})
    client = FakeSportsMeld()
    clock = Clock()
    kwargs.setdefault("clock", clock)
    matcher = SportsMeldMatcher(index, client, batch_interval_seconds=0, **kwargs)
    return matcher, client, index, clock
