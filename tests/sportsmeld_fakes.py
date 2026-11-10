"""Shared fakes for the SportsMeld matching tests."""

from collections import defaultdict
from typing import Any, Dict, List, Optional

from src.matching.market_index import KalshiMarketIndex
from src.matching.sportsmeld_client import SportsMeldError

# Names each side calls the same team, in the shape of Kalshi vs Pinnacle.
ALIASES = {
    "chicago cubs": "chicago",
    "chicago c": "chicago",
    "san diego padres": "san diego",
    "san diego": "san diego",
    "boston red sox": "boston",
    "boston": "boston",
    "new york yankees": "new york",
    "new york y": "new york",
    "newcastle united": "newcastle",
    "newcastle": "newcastle",
    "coventry city": "coventry",
    "coventry": "coventry",
    # More aliases used by matcher tests.
    "dallas mavericks": "mavericks",
    "houston rockets": "rockets",
    "pacific fc": "pacific",
    "forge fc hamilton": "forge",
    "forge fc": "forge",
}


def canon(name: str) -> str:
    return ALIASES.get(name.casefold(), name.casefold())


class FakeSportsMeld:
    """Answers like SportsMeld would for the alias table above."""

    def __init__(self) -> None:
        self.event_calls: List[Dict[str, Any]] = []
        self.name_calls: List[Dict[str, Any]] = []
        self.event_error: Optional[Exception] = None
        self.name_error: Optional[Exception] = None
        # Names for which match_names answers "ambiguous".
        self.ambiguous_names: set = set()
        # Force every event to match every candidate (SportsMeld being loose).
        self.match_everything = False
        self.closed = False
        self.stats: Dict[str, int] = {"requests": 0, "rate_limited": 0, "retries": 0, "failures": 0}

    async def match_events(self, sport: str, sources: List[Dict[str, Any]]) -> Dict[str, Any]:
        self.event_calls.append({"sport": sport, "sources": sources})
        if self.event_error is not None:
            raise self.event_error
        first, second = sources
        matched = []
        for left_row in first["events"]:
            for right_row in second["events"]:
                same = self.match_everything or (
                    {canon(left_row["left"]), canon(left_row["right"])}
                    == {canon(right_row["left"]), canon(right_row["right"])}
                )
                if same:
                    matched.append({
                        "cluster_id": len(matched),
                        "events": [
                            {"source": first["name"], "id": left_row["id"]},
                            {"source": second["name"], "id": right_row["id"]},
                        ],
                    })
        return {"sport": sport, "matched": matched, "partial": [], "unmatched": {}}

    async def match_names(self, reference: str, names: List[str], sport: str) -> Dict[str, Any]:
        self.name_calls.append({"reference": reference, "names": names, "sport": sport})
        if self.name_error is not None:
            raise self.name_error
        return {
            "reference": reference,
            "details": [
                {
                    "name": name,
                    "match": canon(name) == canon(reference),
                    "ambiguous": name in self.ambiguous_names,
                }
                for name in names
            ],
        }

    async def close(self) -> None:
        self.closed = True


def market(
    ticker: str,
    event_ticker: str,
    outcome: str,
    *,
    close_time: str = "2026-10-04T02:00:00Z",
    expected_expiration: Optional[str] = "2026-10-01T05:00:00Z",
    volume: Optional[str] = "436108.23",
) -> Dict[str, Any]:
    """A Kalshi market row in the shape the API returns."""
    row = {
        "ticker": ticker,
        "event_ticker": event_ticker,
        "title": f"{outcome} wins",
        "close_time": close_time,
        "yes_sub_title": outcome,
        "status": "active",
    }
    if expected_expiration is not None:
        row["expected_expiration_time"] = expected_expiration
    if volume is not None:
        row["volume_24h_fp"] = volume
    return row


# Real rows, trimmed from the Kalshi API.
def mlb_game(event: str = "KXMLBGAME-26SEP302200CHCSD", first="CHC", second="SD",
             names=("Chicago C", "San Diego"), **kwargs) -> List[Dict[str, Any]]:
    return [
        market(f"{event}-{first}", event, names[0], **kwargs),
        market(f"{event}-{second}", event, names[1], **kwargs),
    ]


def epl_game(event: str = "KXEPLGAME-26OCT12COVNEW", **overrides) -> List[Dict[str, Any]]:
    kwargs = dict(close_time="2026-10-14T19:00:00Z", expected_expiration="2026-10-12T22:00:00Z", **overrides)
    return [
        market(f"{event}-TIE", event, "Tie", **kwargs),
        market(f"{event}-NEW", event, "Newcastle", **kwargs),
        market(f"{event}-COV", event, "Coventry", **kwargs),
    ]


def build_index(markets_by_series: Dict[str, List[Dict[str, Any]]]) -> KalshiMarketIndex:
    """A market index holding exactly the given markets, built without any network call."""
    index = KalshiMarketIndex(kalshi_client=object())
    event_lookup: Dict[str, List[str]] = defaultdict(list)
    metadata: Dict[str, dict] = {}
    for series, markets in markets_by_series.items():
        index._process_markets(markets, series, event_lookup, metadata)
    index.event_lookup = event_lookup
    index.market_metadata = metadata
    index.fixtures = index._build_fixtures(event_lookup, metadata)
    return index


def pinnodds_message(
    event_id: Any = 1,
    *,
    sport_id: int = 6,
    home: str = "San Diego Padres",
    away: str = "Chicago Cubs",
    starts: str = "2026-10-01T02:00:00Z",
    moneyline: Optional[Dict[str, float]] = None,
) -> Dict[str, Any]:
    """A raw Pinnodds moneyline update."""
    return {
        "id": event_id,
        "sport_id": sport_id,
        "home": home,
        "away": away,
        "starts": starts,
        "period": 0,
        "liveStatus": 0,
        "moneyline": moneyline or {"home": -120, "away": 105},
    }


class Clock:
    """A hand-advanced monotonic clock."""

    def __init__(self, now: float = 1000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


__all__ = [
    "ALIASES", "Clock", "FakeSportsMeld", "SportsMeldError", "build_index",
    "epl_game", "market", "mlb_game", "pinnodds_message",
]
