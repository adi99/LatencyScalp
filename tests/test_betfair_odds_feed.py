"""betfair-odds stream cache: frames, connection-based freshness, reconnects."""

import asyncio
import json

import pytest

from src.betfair_odds.feed import _parse_removed_row
from tests.betfair_wire import FixtureFeed as BetfairOddsFeed


class _Clock:
    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now


def _row(runner_id, back=2.0, market="1.1"):
    return {"marketId": market, "marketType": "MATCH_ODDS", "runner": f"R{runner_id}", "name": "Match Odds", "sortPriority": runner_id,
            "runnerId": runner_id, "handicap": 0, "backOdds": back, "backSize": 50,
            "layOdds": back + 0.02, "laySize": 50}


def _event(**changes):
    event = {"team1": "A", "team2": "B", "sport": "soccer",
             "openTimestamp": "2026-10-02T19:00:00Z", "markets": [_row(1), _row(2, 3.0)]}
    event.update(changes)
    return event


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


def test_removed_row_parsing():
    assert _parse_removed_row("1.2 307109 -100") == ("1.2", 307109, -100.0)
    assert _parse_removed_row("bad") is None
    assert _parse_removed_row("1.2 x 0") is None


def test_snapshot_update_delta_stale_and_removals():
    feed = _feed()
    feed.apply_frame({"type": "snapshot", "feed": "live",
                      "liveMap": {"E1": _event(), "E2": _event(team1="C")}})
    assert set(feed.events("live")) == {"E1", "E2"}
    assert len(feed.events("live")["E1"]["rows"]) == 2

    feed.apply_frame({"type": "update", "feed": "live",
                      "changed": {"E2": _event(team1="D")}, "removed": ["E1"]})
    assert set(feed.events("live")) == {"E2"} and feed.events("live")["E2"]["team1"] == "D"

    feed.apply_frame({"type": "delta", "feed": "live", "events": {"E2": {
        "rows": [_row(1, back=1.5)], "removedRows": ["1.1 2 0"],
        "status": "SUSPENDED", "inPlay": True, "ts": 1}, "NEW": {"new": True, "head": {}, "rows": []}}})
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
        {"type": "update", "feed": "live", "changed": {"E": _event(team1="Z")}},
    ], hold=release)
    feed = _feed([socket], mode="delta")
    feed._events["live"] = {"OLD": {"rows": {}}}
    session = asyncio.create_task(feed.stream_once())
    for _ in range(20):
        await asyncio.sleep(0)
    assert feed.calls == [("wss://bf.test/stream", {"ping_interval": None, "max_size": 8388608,
                                                "open_timeout": 8, "close_timeout": 2})]
    assert socket.sent == [
        {"action": "authenticate", "apiKey": "key"},
        {"action": "subscribe", "feeds": ["live"], "mode": "delta"},
        {"action": "pong"},
    ]
    assert list(feed.events("live")) == ["E"] and feed.events("live")["E"]["team1"] == "Z"
    assert feed.events("prematch") == {} and feed.feed_age_seconds("prematch") is None
    assert feed.feed_age_seconds("live") == 0.0
    assert feed.get_stats()["connected"] is True and feed.stats["errors"] == 0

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
    assert sleeps == [1.0, 2.0] and feed.stats["reconnects"] == 2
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
    assert stats["feeds"]["live"]["events"] == 1
    assert stats["feeds"]["live"]["age_seconds"] == 0.0
    assert stats["feeds"]["live"]["stale"] is False
    assert stats["feeds"]["live"]["revision"] == (1, 0)
    await feed.close()
    assert feed._task is None and feed.get_stats()["connected"] is False
    await feed.close()



def test_quote_age_ignores_unrelated_events_and_partial_deltas():
    feed = _feed()
    feed._connected = True
    feed.apply_frame({"type": "snapshot", "liveMap": {"E": _event(), "OTHER": _event()}})
    rows = lambda: list(feed.events("live")["E"]["rows"].values())
    assert feed.observation_age_seconds("live", "E", rows()) == 0
    feed.clock.now += 600
    feed.apply_frame({"type": "update", "changed": {"OTHER": _event()}})
    assert feed.feed_age_seconds("live") == 0
    assert feed.observation_age_seconds("live", "E", rows()) == 600
    feed.apply_frame({"type": "delta", "events": {"E": {"rows": [_row(1, back=1.9)]}}})
    assert feed.observation_age_seconds("live", "E", rows()) == 600
    feed.apply_frame({"type": "delta", "events": {"E": {"status": "OPEN"}}})
    assert feed.observation_age_seconds("live", "E", rows()) == 600
    feed.apply_frame({"type": "delta", "events": {"E": {"rows": [_row(2, back=3.0)]}}})
    assert feed.observation_age_seconds("live", "E", rows()) == 0
    feed.clock.now += 7
    feed.apply_frame({"type": "update", "changed": {"E": _event()}})
    assert feed.observation_age_seconds("live", "E", rows()) == 0
    feed.apply_frame({"type": "delta", "events": {"E": {"removedRows": ["1.1 1 0"]}}})
    assert ("1.1", 1, 0.0) not in feed._quote_times["live"]["E"]
    feed.apply_frame({"type": "update", "removed": ["E"]})
    assert "E" not in feed._quote_times["live"]


@pytest.mark.asyncio
async def test_actual_heartbeat_does_not_refresh_runner_observations():
    class AdvancingSocket(_Socket):
        async def __anext__(self):
            if self.frames and json.loads(self.frames[0]).get("type") == "ping":
                feed.clock.now += 600
            return await super().__anext__()
    release = asyncio.Event()
    socket = AdvancingSocket([{"type": "snapshot", "liveMap": {"E": _event()}},
                              {"type": "ping"}], hold=release)
    feed = _feed([socket])
    session = asyncio.create_task(feed.stream_once())
    try:
        await asyncio.sleep(0)
        rows = list(feed.events("live")["E"]["rows"].values())
        assert feed.feed_age_seconds("live") == 0
        assert feed.observation_age_seconds("live", "E", rows) == 600
    finally:
        release.set()
        await session


@pytest.mark.asyncio
async def test_quote_observations_are_cleared_on_reconnect():
    hold = asyncio.Event()
    feed = _feed([_Socket([{"type": "snapshot", "liveMap": {"OLD": _event()}}]),
                  _Socket([{"type": "snapshot", "liveMap": {"NEW": _event()}}], hold=hold)])
    await feed.stream_once()
    old_rows = list(feed.events("live")["OLD"]["rows"].values())
    task = asyncio.create_task(feed.stream_once())
    try:
        await asyncio.sleep(0)
        assert feed.observation_age_seconds("live", "OLD", old_rows) is None
        assert "OLD" not in feed._quote_times["live"]
    finally:
        hold.set()
        await task



def test_chunked_snapshot_publishes_atomically_and_keeps_receipt_times():
    feed = _feed()
    feed._connected = True
    feed.apply_frame({"type": "snapshot", "liveMap": {"OLD": _event()}})
    old_board = feed.events("live")
    feed.apply_frame({"type": "snapshot", "seq": 0, "final": False,
                      "meta": {"event_count": 2}, "liveMap": {"A": _event()}})
    assert feed.events("live") is old_board
    assert feed.feed_age_seconds("live") is None
    feed.clock.now += 3
    feed.apply_frame({"type": "snapshot", "seq": 1, "final": True,
                      "liveMap": {"B": _event()}})
    assert set(feed.events("live")) == {"A", "B"}
    assert feed.feed_age_seconds("live") == 0
    assert feed.observation_age_seconds("live", "A", list(feed.events("live")["A"]["rows"].values())) == 3
    assert feed.observation_age_seconds("live", "B", list(feed.events("live")["B"]["rows"].values())) == 0
    assert not feed._pending_snapshots


def test_single_snapshot_replaces_abandoned_chunks_and_removes_old_events():
    feed = _feed()
    feed._connected = True
    feed.apply_frame({"type": "snapshot", "final": False, "liveMap": {"PARTIAL": _event()}})
    assert feed.events("live") == {}
    assert feed.feed_age_seconds("live") is None
    feed.apply_frame({"type": "snapshot", "liveMap": {"COMPLETE": _event()}})
    assert set(feed.events("live")) == {"COMPLETE"}
    assert feed.feed_age_seconds("live") == 0


@pytest.mark.asyncio
async def test_disconnect_discards_partial_snapshot_before_next_connection():
    hold = asyncio.Event()
    feed = _feed([_Socket([{"type": "snapshot", "final": False, "liveMap": {"PARTIAL": _event()}}]),
                  _Socket([{"type": "snapshot", "final": True, "liveMap": {"NEW": _event()}}], hold=hold)])
    await feed.stream_once()
    assert not feed._pending_snapshots
    task = asyncio.create_task(feed.stream_once())
    try:
        await asyncio.sleep(0)
        assert set(feed.events("live")) == {"NEW"}
    finally:
        hold.set()
        await task


@pytest.mark.parametrize("kind", ["update", "delta"])
def test_interleaved_changes_during_snapshot_require_resync(kind):
    feed = _feed()
    feed.apply_frame({"type": "snapshot", "final": False, "liveMap": {}})
    with pytest.raises(ConnectionError, match="before snapshot completion"):
        feed.apply_frame({"type": kind})
    assert feed.feed_age_seconds("live") is None


def test_delta_head_replaces_identity_without_refreshing_rows():
    feed = _feed()
    feed._connected = True
    feed.apply_frame({"type": "snapshot", "liveMap": {"E": _event(tournament="OLD")}})
    feed.clock.now += 10
    head = {"team1": "New A", "team2": "New B", "sport": "tennis", "openTimestamp": "2026-10-04T19:00:00Z"}
    feed.apply_frame({"type": "delta", "events": {"E": {"head": head, "rows": []}}})
    event = feed.events("live")["E"]
    assert {key: value for key, value in event.items() if key not in {"rows", "_market_status"}} == head
    assert len(event["rows"]) == 2
    assert feed.observation_age_seconds("live", "E", list(event["rows"].values())) == 10


def test_new_delta_resets_existing_rows_metadata_and_quote_times():
    feed = _feed()
    feed._connected = True
    feed.apply_frame({"type": "snapshot", "liveMap": {"E": _event(status="SUSPENDED", tournament="OLD")}})
    feed.clock.now += 10
    feed.apply_frame({"type": "delta", "events": {"E": {
        "new": True, "head": {"team1": "C", "team2": "D", "sport": "tennis"},
        "rows": [_row(1, back=1.8)]}}})
    event = feed.events("live")["E"]
    assert event["team1"] == "C" and "status" not in event and "tournament" not in event
    assert list(event["rows"]) == [("1.1", 1, 0.0)]
    assert list(feed._quote_times["live"]["E"]) == [("1.1", 1, 0.0)]
    assert feed.observation_age_seconds("live", "E", list(event["rows"].values())) == 0
    feed.apply_frame({"type": "delta", "events": {"E": {"new": True, "head": {}, "rows": []}}})
    assert feed.events("live")["E"] == {"rows": {}}
    assert feed._quote_times["live"]["E"] == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("limit,payload_size,accepted", [
    (8 * 1024 * 1024, 3 * 1024 * 1024, True),
    (8 * 1024 * 1024, 9 * 1024 * 1024, False),
    (1024 * 1024, 2 * 1024 * 1024, False),
])
async def test_real_websocket_enforces_bounded_message_size(limit, payload_size, accepted):
    import websockets
    async def server(socket):
        await socket.recv()  # authenticate
        await socket.send(json.dumps({"type": "authenticated"}))
        await socket.recv()  # subscribe
        await socket.send(json.dumps({"type": "subscribed", "feed": "live", "mode": "delta", "sports": []}))
        await socket.send(json.dumps({"type": "snapshot", "liveMap": {}}))
        await socket.send(json.dumps({"type": "update", "changed": {
            "BIG": _event(tournament="x" * payload_size)}}))
        await socket.wait_closed()
    async with websockets.serve(server, "127.0.0.1", 0, compression=None) as listener:
        port = listener.sockets[0].getsockname()[1]
        feed = BetfairOddsFeed(api_key="offline", ws_url=f"ws://127.0.0.1:{port}", max_message_bytes=limit)
        task = asyncio.create_task(feed.stream_once())
        try:
            if accepted:
                async def received():
                    while "BIG" not in feed.events("live"):
                        if task.done():
                            await task
                            pytest.fail("stream ended before the large update")
                        await asyncio.sleep(.01)
                await asyncio.wait_for(received(), 10)
                assert feed.feed_age_seconds("live") is not None
            else:
                with pytest.raises(websockets.exceptions.ConnectionClosedError) as error:
                    await asyncio.wait_for(task, 10)
                assert error.value.sent.code == 1009
                assert "BIG" not in feed.events("live")
                assert feed.feed_age_seconds("live") is None
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize("limit", [0, -1, None, True, 1.5, 67108865])
def test_message_limit_cannot_be_unbounded(limit):
    with pytest.raises(ValueError, match="max_message_bytes"):
        _feed(max_message_bytes=limit)


def test_full_retransmissions_and_resyncs_do_not_refresh_source_prices():
    clock = _Clock()
    feed = _feed(clock=clock, wall_clock=clock)
    feed._connected = True
    feed.apply_frame({"type": "snapshot", "liveMap": {"E": _event()}})
    rows = lambda: list(feed.events("live")["E"]["rows"].values())
    assert feed.observation_age_seconds("live", "E", rows()) == 0
    assert feed.quote_age_seconds("live", "E", rows()) is None
    changed = _event(markets=[_row(1, 1.9), _row(2, 2.9)], ts=99_000)
    feed.apply_frame({"type": "update", "changed": {"E": changed}})
    assert feed.quote_age_seconds("live", "E", rows()) == 1
    clock.now += 600
    feed.apply_frame({"type": "update", "changed": {"E": {**changed, "ts": clock() * 1000}}})
    assert feed.price_change_age_seconds("live", "E", rows()) == 601
    assert feed.quote_age_seconds("live", "E", rows()) == 0
    assert feed.observation_age_seconds("live", "E", rows()) == 0
    # A liquidity-only change and a null-ts resync are observations, not price changes.
    changed["markets"][0]["backSize"] = 99
    feed.apply_frame({"type": "update", "changed": {"E": {**changed, "ts": None}}})
    assert feed.price_change_age_seconds("live", "E", rows()) == 601
    assert feed.quote_age_seconds("live", "E", rows()) is None
    changed["markets"][0]["backOdds"] = 1.8
    feed.apply_frame({"type": "update", "changed": {"E": {**changed, "ts": None}}})
    assert feed.quote_age_seconds("live", "E", rows()) is None


@pytest.mark.parametrize("timestamp", [None, True, "NaN", float("inf"), 101_000, -1])
def test_missing_invalid_or_future_source_timestamp_never_becomes_fresh(timestamp):
    clock = _Clock()
    feed = _feed(clock=clock, wall_clock=clock)
    feed._connected = True
    feed.apply_frame({"type": "snapshot", "liveMap": {}})
    frame = {"type": "delta", "events": {"E": {
        "new": True, "head": {"team1": "A"}, "rows": [_row(1)], "ts": timestamp}}}
    if timestamp is not None and timestamp != 101_000:
        with pytest.raises(ConnectionError):
            feed.apply_frame(frame)
        assert feed.is_stale("live") and not feed.events("live")
        return
    feed.apply_frame(frame)
    rows = list(feed.events("live")["E"]["rows"].values())
    assert feed.quote_age_seconds("live", "E", rows) is None


def test_full_multimarket_timestamp_cannot_be_assigned_to_winner_prices():
    clock = _Clock()
    feed = _feed(clock=clock, wall_clock=clock)
    feed._connected = True
    feed.apply_frame({"type": "snapshot", "liveMap": {}})
    feed.apply_frame({"type": "update", "changed": {"E": _event(
        markets=[_row(1), _row(2, market="TOTAL")], ts=100_000)}})
    assert feed.quote_age_seconds("live", "E", list(feed.events("live")["E"]["rows"].values())) is None
