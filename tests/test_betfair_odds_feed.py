"""betfair-odds stream cache: frames, connection-based freshness, reconnects."""

import asyncio
import json

import pytest

from src.betfair_odds.feed import BetfairOddsFeed, _parse_removed_row


class _Clock:
    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now


def _row(runner_id, back=2.0, market="1.1"):
    return {"marketId": market, "marketType": "MATCH_ODDS", "runner": f"R{runner_id}",
            "runnerId": runner_id, "handicap": 0, "backOdds": back, "backSize": 50,
            "layOdds": back + 0.02, "laySize": 50}


def _event(**changes):
    event = {"team1": "A", "team2": "B", "sport": "soccer",
             "openTimestamp": "2026-10-02T19:00:00Z", "markets": [_row(1), _row(2, 3.0)]}
    event.update(changes)
    return event


class _Socket:
    """Scripted socket: yields frames, then optionally waits for a release."""

    def __init__(self, frames, hold=None):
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

    options = dict(api_key="key", ws_url="wss://bf.test/stream", clock=_Clock(), connect=connect)
    options.update(kwargs)
    feed = BetfairOddsFeed(**options)
    feed.calls = calls
    return feed


def test_removed_row_parsing():
    assert _parse_removed_row("1.2 307109 -100") == ("1.2", 307109, -100.0)
    assert _parse_removed_row("bad") is None
    assert _parse_removed_row("1.2 x 0") is None


def test_snapshot_update_delta_stale_and_removals():
    feed = _feed()
    feed.apply_frame({"type": "snapshot", "feed": "live",
                      "liveMap": {"E1": _event(), "E2": _event(team1="C"), "X": "junk"}})
    assert set(feed.events("live")) == {"E1", "E2"}
    assert len(feed.events("live")["E1"]["rows"]) == 2

    feed.apply_frame({"type": "update", "feed": "live",
                      "changed": {"E2": _event(team1="D"), "Y": None}, "removed": ["E1"]})
    assert set(feed.events("live")) == {"E2"} and feed.events("live")["E2"]["team1"] == "D"

    feed.apply_frame({"type": "delta", "feed": "live", "events": {"E2": {
        "rows": [_row(1, back=1.5)], "removedRows": ["1.1 2 0", "garbage"],
        "status": "SUSPENDED", "inPlay": True, "ts": 1}, "NEW": None}})
    rows = feed.events("live")["E2"]["rows"]
    assert list(rows) == [("1.1", 1, 0.0)] and rows[("1.1", 1, 0.0)]["backOdds"] == 1.5
    assert feed.events("live")["E2"]["status"] == "SUSPENDED"
    # An event first seen in a delta has no team names to match on.
    assert feed.events("live")["NEW"] == {"rows": {}}

    feed.apply_frame({"type": "stale", "feed": "live"})
    assert feed.is_stale("live")
    feed.apply_frame({"type": "mystery", "feed": "live"})
    assert feed.is_stale("live")
    feed.apply_frame({"type": "update", "changed": {}, "meta": {"stale": False}})
    assert not feed.is_stale("live") and feed.stats["frames"] == 4


def test_books_are_trusted_only_while_connected_and_after_a_snapshot():
    feed = _feed()
    feed._connected = True
    feed._alive_at = feed.clock()
    assert feed.feed_age_seconds("live") is None  # no snapshot yet
    feed._connected = False
    feed.apply_frame({"type": "snapshot", "feed": "live", "liveMap": {}})
    assert feed.feed_age_seconds("live") is None  # not connected
    feed._connected = True
    assert feed.feed_age_seconds("live") == 0.0
    feed.clock.now += 20
    assert feed.feed_age_seconds("live") == 20.0


@pytest.mark.asyncio
async def test_session_subscribes_pongs_and_applies_frames_on_one_socket():
    release = asyncio.Event()
    socket = _Socket([
        {"type": "snapshot", "feed": "live", "liveMap": {"E": _event()}},
        # Only the in-play feed is used; anything else is ignored.
        {"type": "snapshot", "feed": "prematch", "liveMap": {"P": _event(team1="Pre")}},
        {"type": "ping"},
        {"type": "error", "code": "internal"},
        {"type": "update", "feed": "live", "changed": {"E": _event(team1="Z")}},
    ], hold=release)
    feed = _feed([socket], mode="delta")
    feed._events["live"] = {"OLD": {"rows": {}}}
    session = asyncio.create_task(feed.stream_once())
    for _ in range(20):
        await asyncio.sleep(0)
    assert feed.calls == [("wss://bf.test/stream", {"ping_interval": None})]
    assert socket.sent == [
        {"action": "authenticate", "apiKey": "key"},
        {"action": "subscribe", "feeds": ["live"], "mode": "delta"},
        {"action": "pong"},
    ]
    assert list(feed.events("live")) == ["E"] and feed.events("live")["E"]["team1"] == "Z"
    assert feed.events("prematch") == {} and feed.feed_age_seconds("prematch") is None
    assert feed.feed_age_seconds("live") == 0.0
    assert feed.get_stats()["connected"] is True and feed.stats["errors"] == 1

    release.set()
    await session
    # Once the socket is gone nothing is trusted, though the books remain.
    assert feed.feed_age_seconds("live") is None and feed.events("live")


@pytest.mark.asyncio
async def test_pings_keep_a_quiet_feed_fresh():
    """Prices can sit unchanged (e.g. a stoppage); server pings still prove liveness."""
    release = asyncio.Event()
    socket = _Socket([{"type": "snapshot", "feed": "live", "liveMap": {}}], hold=release)
    feed = _feed([socket])
    session = asyncio.create_task(feed.stream_once())
    for _ in range(10):
        await asyncio.sleep(0)
    feed.clock.now += 40
    assert feed.feed_age_seconds("live") == 40
    socket.frames.append(json.dumps({"type": "ping"}))
    release.set()
    await session
    assert socket.sent[-1] == {"action": "pong"}
    assert feed._alive_at == feed.clock.now


@pytest.mark.asyncio
async def test_stream_loop_reconnects_with_backoff_then_stops_on_fatal_error(monkeypatch):
    feed = _feed([OSError("refused"), _Socket([]),
                  _Socket([{"type": "error", "code": "ws_addon_inactive"}])])
    sleeps = []

    async def no_sleep(delay):
        sleeps.append(delay)

    monkeypatch.setattr("src.betfair_odds.feed.asyncio.sleep", no_sleep)
    await asyncio.wait_for(feed._stream_loop(), 1)
    assert feed.disabled == "ws_addon_inactive"
    assert sleeps == [1.0, 1.0] and feed.stats["reconnects"] == 2
    await feed._stream_loop()  # already disabled: returns at once
    assert feed.get_stats()["disabled"] == "ws_addon_inactive"


@pytest.mark.asyncio
async def test_backoff_grows_and_caps(monkeypatch):
    feed = _feed([OSError("x")] * 7 + [_Socket([{"type": "error", "code": "invalid_key"}])])
    sleeps = []

    async def no_sleep(delay):
        sleeps.append(delay)

    monkeypatch.setattr("src.betfair_odds.feed.asyncio.sleep", no_sleep)
    await asyncio.wait_for(feed._stream_loop(), 1)
    assert sleeps == [1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0]


@pytest.mark.asyncio
async def test_start_close_and_stats():
    release = asyncio.Event()
    feed = _feed([_Socket([{"type": "snapshot", "feed": "live", "liveMap": {"E": _event()}}],
                          hold=release)])
    await feed.start()
    for _ in range(10):
        await asyncio.sleep(0)
    stats = feed.get_stats()
    assert stats["connected"] is True
    assert stats["feeds"] == {"live": {"events": 1, "age_seconds": 0.0, "stale": False}}
    await feed.close()
    assert feed._task is None and feed.get_stats()["connected"] is False
    await feed.close()
