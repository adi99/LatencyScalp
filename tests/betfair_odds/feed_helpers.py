"""Shared builders for test_feed.py (betfair-odds feed: stream cache, wire protocol and lifecycle); other test modules use them too."""
import json
from datetime import datetime, timezone

from tests.betfair_wire import FixtureFeed as BetfairOddsFeed


class _Clock:
    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now


class _Socket:
    """Scripted socket: yields frames, then optionally waits for a release."""

    def __init__(self, frames, hold=None, handshake=True):
        if handshake:
            frames = [{"type": "authenticated"}, {"type": "subscribed", "feed": "live", "mode": "delta", "sports": []}] + frames
        self.frames = [json.dumps(frame) for frame in frames]
        self.hold = hold
        self.sent = []

    async def send(self, text):
        self.sent.append(json.loads(text))

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self.frames and self.hold is not None:
            await self.hold.wait()
            self.hold = None
        if self.frames:
            return self.frames.pop(0)
        raise StopAsyncIteration

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


def _feed(sockets=(), **kwargs):
    queue = list(sockets)
    calls = []

    def connect(url, **options):
        calls.append((url, options))
        item = queue.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    options = dict(api_key="key", ws_url="wss://bf.test/stream", clock=_Clock(), connect=connect,
                   jitter=lambda low, high: high)
    options.update(kwargs)
    feed = BetfairOddsFeed(**options)
    feed.calls = calls
    return feed


def row(price=2.0):
    return dict(marketId="1.1", runnerId=1, handicap=0, name="Match Odds",
                runner="A", marketType="MATCH_ODDS", sortPriority=1,
                backOdds=price, backSize=10, layOdds=price + .02, laySize=10)


def frame(kind="snapshot", revision=(10, 0), price=2.0, **extra):
    meta = dict(feed="live", seq=revision[0], delta_seq=revision[1], stale=False,
                age_ms=0, snapshot_age_ms=0, event_count=1,
                receivedAt=datetime.fromtimestamp(1000, timezone.utc).isoformat())
    event = dict(team1="A", team2="B", sport="soccer", markets=[row(price)])
    payload = {"snapshot": {"liveMap": {"E": event}},
               "update": {"changed": {"E": event}, "removed": []},
               "delta": {"events": {"E": {"rows": [row(price)]}}, "removed": []}}[kind]
    return dict(type=kind, feed="live", meta=meta, **payload, **extra)
