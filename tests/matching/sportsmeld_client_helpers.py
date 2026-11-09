"""Shared builders for test_sportsmeld_client.py (sportsMeld HTTP client and best practices); other test modules use them too."""
from datetime import datetime, timezone

from aiohttp import web
from aiohttp.test_utils import TestServer

from src.matching.market_index import KalshiFixture
from src.matching.sportsmeld_client import SportsMeldClient


class Script:
    """Replies to successive requests from a list of (status, body, headers)."""

    def __init__(self, *replies):
        self.replies = list(replies)
        self.requests = []

    async def handle(self, request: web.Request) -> web.Response:
        self.requests.append({
            "path": request.path,
            "auth": request.headers.get("Authorization"),
            "json": await request.json(),
        })
        reply = self.replies[min(len(self.requests), len(self.replies)) - 1]
        if callable(reply):
            return await reply()
        status, body, headers = (tuple(reply) + (None,))[:3]
        if isinstance(body, str):
            return web.Response(status=status, text=body, headers=headers)
        return web.json_response(body, status=status, headers=headers)


async def serve(script: Script) -> TestServer:
    app = web.Application()
    app.router.add_post("/api/match-events", script.handle)
    app.router.add_post("/api/match", script.handle)
    server = TestServer(app)
    await server.start_server()
    return server


def make_client(server: TestServer, **kwargs) -> SportsMeldClient:
    kwargs.setdefault("requests_per_second", 10_000)
    return SportsMeldClient("sportsmeld_secret", base_url=str(server.make_url("")), **kwargs)


SOURCES = [{"name": "a", "events": []}, {"name": "b", "events": []}]


START = datetime(2026, 10, 1, 2, 0, tzinfo=timezone.utc)  # 22:00 ET on 2026-09-30


def fixture(ticker, date, *, start=START, exact=True, names=("Chicago C", "San Diego")):
    return KalshiFixture(
        event_ticker=ticker, sport="baseball", series_ticker="S", game_date_et=date,
        outcomes=((names[0], f"{ticker}-A"), (names[1], f"{ticker}-B")), tie_ticker=None,
        start_time_utc=start, start_time_exact=exact,
    )


class Index:
    def __init__(self, fixtures):
        self.fixtures = fixtures
        self.market_metadata = {ticker: {} for f in fixtures for _, ticker in f.outcomes}

    def get_fixtures(self, sport, game_date_et):
        return [f for f in self.fixtures if f.game_date_et == game_date_et]


def event(event_id="1", *, starts=START, date="2026-09-30", home="San Diego Padres", away="Chicago Cubs"):
    return {"event_id": event_id, "sport": "baseball", "game_date_et": date, "starts_utc": starts,
            "home_name_original": home, "away_name_original": away, "is_three_way_market": False}
