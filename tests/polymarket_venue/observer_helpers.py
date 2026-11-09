"""Shared builders for test_observer.py (polymarket observer, venue layer and venue choice); other test modules use them too."""
import json
from datetime import datetime, timezone
from unittest.mock import AsyncMock

from src.polymarket_venue.catalog import PolymarketCatalog, parse_games
from src.polymarket_venue.market_stream import PolymarketBooks
from src.polymarket_venue.matcher import PolymarketMatch
from src.polymarket_venue.observer import PolymarketLagObserver


START = datetime(2026, 10, 11, 23, 0, tzinfo=timezone.utc)


FEES = {"feesEnabled": True, "feeSchedule": {"exponent": 1, "rate": 0.05, "takerOnly": True}}


def two_way(event_id="e1", teams=("Mavericks", "Rockets"), tokens=("t-mav", "t-hou"), start="2026-10-11 23:00:00+00",
            **extra):
    return {
        "question": f"{teams[0]} vs. {teams[1]}", "conditionId": f"c-{event_id}", "slug": event_id,
        "outcomes": json.dumps(list(teams)), "clobTokenIds": json.dumps(list(tokens)),
        "gameStartTime": start, "secondsDelay": 1, "orderPriceMinTickSize": 0.01, "orderMinSize": 5,
        "negRisk": False, "events": [{"id": event_id, "title": f"{teams[0]} vs. {teams[1]}", "gameId": 7}],
        **FEES, **extra,
    }


def yes_no(event_id, title, token, question):
    return {
        "question": question, "groupItemTitle": title, "conditionId": f"c-{token}", "slug": token,
        "outcomes": '["Yes", "No"]', "clobTokenIds": json.dumps([token, token + "-no"]),
        "gameStartTime": "2026-10-11T23:00:00Z", "secondsDelay": 1, "negRisk": True,
        "events": [{"id": event_id, "title": "Pacific FC vs. Forge FC"}], **FEES,
    }


SOCCER = [
    yes_no("s1", "Pacific FC", "t-pac", "Will Pacific FC win on 2026-10-11?"),
    yes_no("s1", "Draw (Pacific FC vs. Forge FC)", "t-draw", "Will Pacific FC vs. Forge FC end in a draw?"),
    yes_no("s1", "Forge FC", "t-for", "Will Forge FC win on 2026-10-11?"),
]


def normalized(home="Dallas Mavericks", away="Houston Rockets", *, three_way=False, event_id="p1", **probs):
    data = {
        "event_id": event_id, "sport": "basketball", "starts_utc": START,
        "home_name_original": home, "away_name_original": away, "is_three_way_market": three_way,
        "fair_home_prob": 0.6, "fair_away_prob": 0.4,
    }
    data.update(probs)
    return data


def loaded_catalog(markets):
    catalog = PolymarketCatalog()
    catalog.load(parse_games(markets))
    return catalog


class StubMatcher:
    """Stands in for the SportsMeld matcher (tested in test_polymarket_sportsmeld_matching).

    The observer only consumes ``match()``; here a team matches the outcome
    whose name it contains, which is enough to drive the recording logic.
    """

    def __init__(self, catalog):
        self.catalog = catalog
        self.start, self.stop = AsyncMock(), AsyncMock()

    def match(self, data):
        if not self.catalog.ready.is_set():
            return None, "catalog_not_ready"
        for game in self.catalog.games:
            def find(name):
                return next((o for o in game.teams if o.name.lower() in str(name).lower()), None)
            home, away = find(data["home_name_original"]), find(data["away_name_original"])
            if home is None or away is None or home is away:
                continue
            has_draw = any(o.is_draw for o in game.outcomes)
            if has_draw != bool(data.get("is_three_way_market")):
                return None, "market_type_mismatch"
            outcomes = {"home": home, "away": away}
            if has_draw:
                outcomes["draw"] = next(o for o in game.outcomes if o.is_draw)
            return PolymarketMatch(game=game, outcomes=outcomes), "matched"
        return None, "no_match"


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def raise_for_status(self):
        return None

    async def json(self):
        return self.payload


# --------------------------------------------------------------------------- observer
class FakeStream:
    def __init__(self):
        self.books = PolymarketBooks()
        self.subscribe = AsyncMock()
        self.start = AsyncMock()
        self.stop = AsyncMock()
        self.reconnects = 0


def make_observer(tmp_path, markets, kalshi_quote=None, **kwargs):
    catalog = loaded_catalog(markets)
    catalog.start, catalog.stop = AsyncMock(), AsyncMock()
    stream = FakeStream()
    observer = PolymarketLagObserver(
        catalog, stream, StubMatcher(catalog), output_path=tmp_path / "obs" / "out.jsonl",
        min_edge=0.05, max_spread=0.03, convergence=0.02, window_seconds=0.2, reference_size=10,
        kalshi_quote=kalshi_quote, **kwargs,
    )
    return observer, stream


def book(stream, asset, bid, ask, size=50):
    stream.books.apply({"event_type": "book", "asset_id": asset,
                        "bids": [{"price": str(bid), "size": str(size)}],
                        "asks": [{"price": str(ask), "size": str(size)}]})
