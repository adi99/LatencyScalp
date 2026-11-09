"""Shared builders for test_joint_resolver.py (joint SportsMeld resolution across venues); other test modules use them too."""
from datetime import timedelta

from src.matching.joint_resolver import JointEventResolver
from src.matching.sportsmeld_client import SportsMeldRequestError
from src.matching.sportsmeld_matcher import PENDING, SportsMeldMatcher
from tests.matching.sportsmeld_client_helpers import Index, event, fixture
from tests.sportsmeld_fakes import Clock, FakeSportsMeld, canon


WINDOW = timedelta(hours=12).total_seconds()


class MultiSourceSportsMeld(FakeSportsMeld):
    """Answers ``match-events`` like SportsMeld, including its three-source behaviour.

    Rows are the same game when their teams are aliases and (if both carry
    timestamps) they start within 12 hours. With two sources a pair comes
    back ``matched``. With three or more, SportsMeld does not merge them into
    one cluster: a game in all of them comes back ``partial`` holding only
    the first two, and the rest is unmatched (seen against the live API).
    ``max_sources`` is the plan.
    """

    def __init__(self, max_sources=5):
        super().__init__()
        self.max_sources = max_sources

    async def match_events(self, sport, sources):
        self.event_calls.append({"sport": sport, "sources": sources})
        if self.event_error is not None:
            raise self.event_error
        if len(sources) > self.max_sources:
            raise SportsMeldRequestError(
                f"/api/match-events rejected the request (400): too many sources (max {self.max_sources})",
                detail=f"too many sources (max {self.max_sources})", status=400)
        anchor, others = sources[0], sources[1:]
        matched, partial = [], []
        for row in anchor["events"]:
            teams = {canon(row["left"]), canon(row["right"])}
            cluster = [{"source": anchor["name"], "id": row["id"]}]
            for source in others:
                for other in source["events"]:
                    close = "timestamp" not in row or "timestamp" not in other or (
                        abs(row["timestamp"] - other["timestamp"]) <= WINDOW)
                    if {canon(other["left"]), canon(other["right"])} == teams and close:
                        cluster.append({"source": source["name"], "id": other["id"]})
            if len(sources) > 2:
                cluster = cluster[:2]  # no three-way merge
            found = {entry["source"] for entry in cluster}
            if len(found) == len(sources):
                matched.append({"events": cluster})
            elif len(found) > 1:
                partial.append({"events": cluster, "sources_matched": sorted(found),
                                "sources_missing": sorted({s["name"] for s in sources} - found)})
        return {"sport": sport, "matched": matched, "partial": partial, "unmatched": {}}


KALSHI_GAME = fixture("KX-CHC-SD", "2026-09-30")


POLY_GAME = fixture("PMEV-chc-sd", "2026-09-30", names=("Chicago Cubs", "San Diego Padres"))


OTHER = event("2", home="Boston Red Sox", away="New York Yankees")


KALSHI_OTHER = fixture("KX-BOS-NYY", "2026-09-30", names=("Boston", "New York Y"))


def setup(kalshi_games, poly_games, *, max_sources=5):
    client = MultiSourceSportsMeld(max_sources)
    kalshi = SportsMeldMatcher(Index(kalshi_games), client, batch_interval_seconds=0, clock=Clock())
    poly = SportsMeldMatcher(Index(poly_games), client, batch_interval_seconds=0, clock=Clock(),
                             venue_source="polymarket", venue_label="Polymarket")
    resolver = JointEventResolver([kalshi, poly], batch_interval_seconds=0)
    return resolver, kalshi, poly, client


def queue(*matchers, events=(event(),)):
    for matcher in matchers:
        for data in events:
            assert matcher.lookup(data)[0] == PENDING
