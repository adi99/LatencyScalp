"""betfair-odds feed: stream cache, wire protocol and lifecycle."""
import asyncio
import json
from copy import deepcopy
from datetime import datetime, timezone

import pytest

from src.betfair_odds.feed import (
    _parse_removed_row,
    BetfairOddsFeed,
)
from src.betfair_odds.session import SessionError, run_session
from src.betfair_odds.verifier import BetfairOddsVerifier
from tests.betfair_wire import FixtureFeed
from tests.betfair_odds.feed_helpers import _Clock, _Socket, _feed, frame, row


def _row(runner_id, back=2.0, market="1.1"):
    return {"marketId": market, "marketType": "MATCH_ODDS", "runner": f"R{runner_id}", "name": "Match Odds", "sortPriority": runner_id,
            "runnerId": runner_id, "handicap": 0, "backOdds": back, "backSize": 50,
            "layOdds": back + 0.02, "laySize": 50}


def _event(**changes):
    event = {"team1": "A", "team2": "B", "sport": "soccer",
             "openTimestamp": "2026-10-02T19:00:00Z", "markets": [_row(1), _row(2, 3.0)]}
    event.update(changes)
    return event


class TestBetfairOddsFeed:
    """betfair-odds stream cache: frames, connection-based freshness, reconnects."""

    def test_removed_row_parsing(self):
        assert _parse_removed_row("1.2 307109 -100") == ("1.2", 307109, -100.0)
        assert _parse_removed_row("bad") is None
        assert _parse_removed_row("1.2 x 0") is None

    def test_snapshot_update_delta_stale_and_removals(self):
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

    def test_books_are_trusted_only_while_connected_and_after_a_snapshot(self):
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
    async def test_session_subscribes_pongs_and_applies_frames_on_one_socket(self):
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
    async def test_pings_keep_a_quiet_feed_fresh(self):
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
    async def test_stream_loop_reconnects_with_backoff_then_stops_on_fatal_error(self, monkeypatch):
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
    async def test_backoff_grows_and_caps(self, monkeypatch):
        feed = _feed([OSError("x")] * 7 + [_Socket([{"type": "error", "code": "invalid_key"}])])
        sleeps = []

        async def no_sleep(delay):
            sleeps.append(delay)

        monkeypatch.setattr("src.betfair_odds.feed.asyncio.sleep", no_sleep)
        await asyncio.wait_for(feed._stream_loop(), 1)
        assert sleeps == [1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0]

    @pytest.mark.asyncio
    async def test_start_close_and_stats(self):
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

    def test_quote_age_ignores_unrelated_events_and_partial_deltas(self):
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
    async def test_actual_heartbeat_does_not_refresh_runner_observations(self):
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
    async def test_quote_observations_are_cleared_on_reconnect(self):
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

    def test_chunked_snapshot_publishes_atomically_and_keeps_receipt_times(self):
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

    def test_single_snapshot_replaces_abandoned_chunks_and_removes_old_events(self):
        feed = _feed()
        feed._connected = True
        feed.apply_frame({"type": "snapshot", "final": False, "liveMap": {"PARTIAL": _event()}})
        assert feed.events("live") == {}
        assert feed.feed_age_seconds("live") is None
        feed.apply_frame({"type": "snapshot", "liveMap": {"COMPLETE": _event()}})
        assert set(feed.events("live")) == {"COMPLETE"}
        assert feed.feed_age_seconds("live") == 0

    @pytest.mark.asyncio
    async def test_disconnect_discards_partial_snapshot_before_next_connection(self):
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
    def test_interleaved_changes_during_snapshot_require_resync(self, kind):
        feed = _feed()
        feed.apply_frame({"type": "snapshot", "final": False, "liveMap": {}})
        with pytest.raises(ConnectionError, match="before snapshot completion"):
            feed.apply_frame({"type": kind})
        assert feed.feed_age_seconds("live") is None

    def test_delta_head_replaces_identity_without_refreshing_rows(self):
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

    def test_new_delta_resets_existing_rows_metadata_and_quote_times(self):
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
    async def test_real_websocket_enforces_bounded_message_size(self, limit, payload_size, accepted):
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
            feed = FixtureFeed(api_key="offline", ws_url=f"ws://127.0.0.1:{port}", max_message_bytes=limit)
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
    def test_message_limit_cannot_be_unbounded(self, limit):
        with pytest.raises(ValueError, match="max_message_bytes"):
            _feed(max_message_bytes=limit)

    def test_full_retransmissions_and_resyncs_do_not_refresh_source_prices(self):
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
    def test_missing_invalid_or_future_source_timestamp_never_becomes_fresh(self, timestamp):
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

    def test_full_multimarket_timestamp_cannot_be_assigned_to_winner_prices(self):
        clock = _Clock()
        feed = _feed(clock=clock, wall_clock=clock)
        feed._connected = True
        feed.apply_frame({"type": "snapshot", "liveMap": {}})
        feed.apply_frame({"type": "update", "changed": {"E": _event(
            markets=[_row(1), _row(2, market="TOTAL")], ts=100_000)}})
        assert feed.quote_age_seconds("live", "E", list(feed.events("live")["E"]["rows"].values())) is None


class Clock:
    now = 1000.0

    def __call__(self):
        return self.now


def ready():
    clock = Clock()
    feed = BetfairOddsFeed(api_key="offline", ws_url="wss://unused.invalid", clock=clock, wall_clock=clock)
    feed._connected = True
    feed.apply_frame(frame())
    return feed, clock


class TestBetfairProtocol:
    """Wire-contract regressions using the production feed without fixture repair."""

    def test_delta_copies_modified_maps_without_copying_untouched_rows(self):
        feed, _ = ready()
        snapshot = frame(revision=(11, 0))
        snapshot["liveMap"]["E"].update(status="OPEN", inPlay=True)
        snapshot["liveMap"]["E"]["markets"].append(_row(2, back=3.0))
        feed.apply_frame(snapshot)
        previous = feed.events("live")["E"]
        previous_one = previous["rows"][("1.1", 1, 0)]
        previous_two = previous["rows"][("1.1", 2, 0)]

        delta = frame("delta", (11, 1), price=1.7)
        delta["events"]["E"].update(status="SUSPENDED", inPlay=False)
        feed.apply_frame(delta)
        current = feed.events("live")["E"]

        assert previous["rows"][("1.1", 1, 0)] is previous_one
        assert previous_one["backOdds"] == 2.0
        assert previous["_market_status"] == {"1.1": "OPEN"}
        assert previous["_market_in_play"] == {"1.1": True}
        assert current["rows"][("1.1", 2, 0)] is previous_two
        assert current["rows"][("1.1", 1, 0)]["backOdds"] == 1.7
        assert current["_market_status"] == {"1.1": "SUSPENDED"}
        assert current["_market_in_play"] == {"1.1": False}

    @pytest.mark.asyncio
    async def test_buffered_betfair_frames_yield_before_the_session_finishes(self):
        feed = BetfairOddsFeed(api_key="offline", ws_url="wss://unused.invalid", clock=Clock(), wall_clock=Clock())
        frames = [frame(), *(frame("delta", (10, seq)) for seq in range(1, 64))]
        task = asyncio.create_task(run_session(feed, _Socket(frames)))

        await asyncio.sleep(0)
        frames_in_first_turn = feed.stats["frames"]
        await task

        assert 0 < frames_in_first_turn < len(frames)
        assert feed.stats["frames"] == len(frames)
        assert feed._revisions["live"] == (10, 63)

    @pytest.mark.parametrize("revision", [(10, 0), (9, 900)])
    def test_old_or_duplicate_does_not_replace_prices_or_refresh_evidence(self, revision):
        feed, clock = ready()
        old = deepcopy(feed.events("live"))
        clock.now += 4
        feed.apply_frame(frame("delta", revision, price=1.5))
        assert feed.events("live") == old
        assert feed.board_age_seconds("live") == 4
        assert feed._revisions["live"] == (10, 0)
        assert feed.stats["ignored_revisions"] == 1

    @pytest.mark.parametrize("kind", ["delta", "update"])
    @pytest.mark.parametrize("revision", [(10, 2), (11, 2)])
    def test_uncertain_continuity_invalidates_without_mutation_and_requires_snapshot(self, kind, revision):
        feed, _ = ready()
        old = deepcopy(feed.events("live"))
        with pytest.raises(ConnectionError):
            feed.apply_frame(frame(kind, revision, price=1.5))
        assert feed.events("live") == old and feed.is_stale("live")
        assert feed.feed_age_seconds("live") is None
        with pytest.raises(ConnectionError):
            feed.apply_frame(frame("delta", (10, 1)))
        feed.apply_frame(frame(revision=(15, 20), price=1.6))
        assert not feed.is_stale("live") and feed._revisions["live"] == (15, 20)

    def test_unchanged_snapshot_numbers_may_be_skipped_at_reset_boundary(self):
        feed, _ = ready()
        feed.apply_frame(frame("delta", (10, 1)))
        feed.apply_frame(frame("delta", (14, 0)))
        feed.apply_frame(frame("delta", (14, 1)))
        assert not feed.is_stale("live")

    @pytest.mark.parametrize("field,value", [
        ("backOdds", "INVALID"), ("layOdds", float("nan")), ("backSize", float("inf")),
        ("laySize", -1), ("runnerId", True), ("runnerId", 1.5), ("marketId", None),
        ("handicap", float("nan")), ("sortPriority", 0), ("runner", []),
    ])
    @pytest.mark.parametrize("kind", ["snapshot", "delta", "update"])
    def test_bad_late_row_rejects_entire_frame(self, kind, field, value):
        feed, _ = ready()
        old = deepcopy(feed.events("live"))
        update = frame(kind, (11, 0), price=1.7)
        payload = update[{"snapshot": "liveMap", "update": "changed", "delta": "events"}[kind]]
        bad = {**row(), field: value}
        payload["BAD"] = ({"new": True, "head": {}, "rows": [bad]} if kind == "delta" else {"markets": [bad]})
        with pytest.raises(ConnectionError):
            feed.apply_frame(update)
        assert feed.events("live") == old
        assert feed._revisions["live"] == (10, 0)
        assert feed.is_stale("live")

    @pytest.mark.parametrize("field", ["meta", "feed", "events", "removed"])
    def test_missing_required_frame_fields_cannot_clear_stale(self, field):
        feed, _ = ready()
        feed.apply_frame({"type": "stale", "feed": "live", "stale": True})
        update = frame("delta", (10, 1))
        del update[field]
        with pytest.raises(ConnectionError):
            feed.apply_frame(update)
        assert feed.is_stale("live")

    @pytest.mark.parametrize("field,value", [
        ("seq", True), ("delta_seq", -1), ("stale", "false"), ("age_ms", None),
        ("snapshot_age_ms", float("nan")), ("receivedAt", "bad"), ("event_count", -1),
    ])
    def test_bad_metadata_fails_closed(self, field, value):
        feed, _ = ready()
        update = frame("delta", (10, 1))
        update["meta"][field] = value
        with pytest.raises(ConnectionError):
            feed.apply_frame(update)
        assert feed.is_stale("live")

    @pytest.mark.parametrize("change", [
        {"rows": {}}, {"rows": [row(), row()]}, {"rows": [], "removedRows": ["1.1 1 nan"]},
        {"rows": [], "removedRows": ["garbage"]}, {"rows": [], "head": []},
        {"rows": [], "head": {"_source_times": {}}}, {"rows": [], "inPlay": "true"},
    ])
    def test_bad_event_shapes_are_controlled_rejections(self, change):
        feed, _ = ready()
        update = frame("delta", (10, 1))
        update["events"]["E"] = change
        with pytest.raises(ConnectionError):
            feed.apply_frame(update)
        assert feed.is_stale("live")

    @pytest.mark.parametrize("revision,chunk", [((11, 1), 1), ((12, 0), 1), ((11, 0), 2), ((11, 0), 0)])
    def test_snapshot_chunk_revision_and_order_must_match(self, revision, chunk):
        feed, _ = ready()
        old = deepcopy(feed.events("live"))
        feed.apply_frame(frame(revision=(11, 0), seq=0, final=False))
        update = frame(revision=revision, seq=chunk, final=True)
        update["liveMap"] = {}
        with pytest.raises(ConnectionError):
            feed.apply_frame(update)
        assert feed.events("live") == old and feed.is_stale("live")
        assert not feed._pending_snapshots

    def test_snapshot_chunks_age_from_original_evidence_and_publish_together(self):
        feed, clock = ready()
        feed.apply_frame(frame(revision=(11, 0), seq=0, final=False, price=1.5))
        assert feed.is_stale("live")
        assert feed.events("live")["E"]["rows"][("1.1", 1, 0)]["backOdds"] == 2
        clock.now += 31
        last = frame(revision=(11, 0), seq=1, final=True)
        last["liveMap"] = {}
        feed.apply_frame(last)
        assert feed.events("live")["E"]["rows"][("1.1", 1, 0)]["backOdds"] == 1.5
        assert feed.is_stale("live") and feed.snapshot_age_seconds("live") == 31

    def test_data_ages_expire_independently_of_transport_and_deltas_cannot_reset_heartbeat(self):
        feed, clock = ready()
        clock.now += 29
        update = frame("delta", (10, 1))
        update["meta"]["receivedAt"] = datetime.fromtimestamp(clock(), timezone.utc).isoformat()
        feed.apply_frame(update)
        assert feed.board_age_seconds("live") == 0
        assert feed.snapshot_age_seconds("live") == 29
        clock.now += 1
        feed._alive_at = clock()  # same transport bookkeeping as a ping
        assert feed.feed_age_seconds("live") == 0 and feed.is_stale("live")
        update = frame("delta", (11, 0))
        update["meta"]["receivedAt"] = datetime.fromtimestamp(clock(), timezone.utc).isoformat()
        feed.apply_frame(update)
        assert not feed.is_stale("live")

    @pytest.mark.parametrize("field", ["age_ms", "snapshot_age_ms"])
    def test_reported_age_overrides_false_stale_flag(self, field):
        feed, _ = ready()
        update = frame("delta", (10, 1))
        update["meta"][field] = 30000
        feed.apply_frame(update)
        assert feed.is_stale("live")

    @pytest.mark.parametrize("value", ["INVALID", {}, [], True, float("nan"), float("inf")])
    def test_verifier_malformed_prices_return_controlled_rejection(self, value):
        bad = {**row(), "backOdds": value}
        assert BetfairOddsVerifier(None)._no_vig_probability([bad], bad) == (None, "incomplete_book")

    @pytest.mark.asyncio
    async def test_bad_later_event_does_not_emit_suspension_notification(self):
        feed, _ = ready()
        observed = []
        async def callback(*args):
            observed.append(args)
        feed.on_suspension(callback)
        update = frame("delta", (10, 1))
        update["events"]["E"].update(status="SUSPENDED", ts=1000000)
        update["events"]["BAD"] = {"rows": "bad"}
        with pytest.raises(ConnectionError):
            feed.apply_frame(update)
        assert not observed and not feed._notification_tasks

    @pytest.mark.parametrize("value", [None, [], {"type": []}, {"type": "delta", "feed": {}}])
    def test_malformed_envelope_is_a_controlled_rejection(self, value):
        feed, _ = ready()
        with pytest.raises(ConnectionError):
            feed.apply_frame(value)
        assert feed.is_stale("live")

    def test_snapshot_event_count_catches_truncated_complete_snapshot(self):
        feed, _ = ready()
        old = deepcopy(feed.events("live"))
        update = frame(revision=(11, 0))
        update["meta"]["event_count"] = 2
        with pytest.raises(ConnectionError, match="event count"):
            feed.apply_frame(update)
        assert feed.events("live") == old and feed.is_stale("live")

    @pytest.mark.asyncio
    async def test_gap_ends_session_and_reconnect_resets_revision_baseline(self):
        sockets = iter([
            _Socket([frame(), frame("delta", (10, 2))]),
            _Socket([frame(revision=(1, 0), price=1.6)]),
        ])
        clock = Clock()
        feed = BetfairOddsFeed(api_key="offline", ws_url="wss://unused.invalid",
                               connect=lambda *args, **kwargs: next(sockets), clock=clock, wall_clock=clock)
        with pytest.raises(ConnectionError):
            await feed.stream_once()
        assert not feed._connected and feed.is_stale("live")
        await feed.stream_once()
        assert feed._revisions["live"] == (1, 0)
        assert feed.events("live")["E"]["rows"][("1.1", 1, 0)]["backOdds"] == 1.6


AUTH = {"type": "authenticated"}


ACK = {"type": "subscribed", "feed": "live", "mode": "delta", "sports": []}


def feed_for(socket, **options):
    clock = Clock()
    return BetfairOddsFeed(api_key="offline", ws_url="wss://unused.invalid",
        connect=lambda *args, **kwargs: socket, clock=clock, wall_clock=clock,
        auth_timeout=.04, subscription_timeout=.04, snapshot_timeout=.04, receive_timeout=.08,
        **options)


class TestBetfairLifecycle:
    """Offline acknowledgement, timeout, recovery and bounded-callback contracts."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("messages,reason,actions", [
        ([], "authenticating_timeout", ["authenticate"]),
        ([AUTH], "subscribing_timeout", ["authenticate", "subscribe"]),
        ([AUTH, ACK], "snapshot_timeout", ["authenticate", "subscribe"]),
        ([AUTH, ACK, frame(seq=0, final=False)], "snapshot_timeout", ["authenticate", "subscribe"]),
        ([AUTH, ACK, frame()], "receive_timeout", ["authenticate", "subscribe"]),
    ])
    async def test_phase_deadlines_and_receive_watchdog(self, messages, reason, actions):
        socket = _Socket(messages, hold=asyncio.Event(), handshake=False)
        feed = feed_for(socket)
        with pytest.raises(SessionError, match=reason):
            await asyncio.wait_for(feed.stream_once(), 1)
        assert [message["action"] for message in socket.sent] == actions
        assert feed.is_stale("live") and feed.feed_age_seconds("live") is None
        assert not feed._pending_snapshots

    @pytest.mark.asyncio
    async def test_pings_do_not_extend_authentication_deadline(self):
        class Pings(_Socket):
            async def __anext__(self):
                await asyncio.sleep(.005)
                return json.dumps({"type": "ping"})
        socket = Pings([], handshake=False)
        feed = feed_for(socket)
        with pytest.raises(SessionError, match="authenticating_timeout"):
            await asyncio.wait_for(feed.stream_once(), 1)
        assert all(message["action"] != "subscribe" for message in socket.sent)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("messages", [
        [frame()], [ACK], [AUTH, frame()],
        [AUTH, {**ACK, "mode": "full"}], [AUTH, {**ACK, "sports": ["soccer"]}],
    ])
    async def test_data_or_wrong_ack_cannot_establish_subscription(self, messages):
        feed = feed_for(_Socket(messages, handshake=False))
        with pytest.raises(ConnectionError):
            await feed.stream_once()
        assert not feed.events("live") and feed.is_stale("live")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("code,reason,disabled", [
        ("no_betfair_plan", "permission_rejected", True),
        ("unknown_mode", "permission_rejected", True),
        ("too_many_connections", "connection_cap", False),
        ("auth_unavailable", "subscription_rejected", False),
    ])
    async def test_open_socket_subscription_rejection_is_handled_immediately(self, code, reason, disabled):
        socket = _Socket([AUTH, {"type": "error", "code": code}], hold=asyncio.Event(), handshake=False)
        feed = feed_for(socket)
        with pytest.raises(SessionError, match=reason):
            await asyncio.wait_for(feed.stream_once(), 1)
        assert bool(feed.disabled) is disabled
        assert feed.is_stale("live")

    @pytest.mark.asyncio
    async def test_start_close_are_idempotent_and_restartable(self):
        calls = []
        def connect(*args, **kwargs):
            calls.append(1)
            return _Socket([AUTH, ACK, frame()], hold=asyncio.Event(), handshake=False)
        feed = feed_for(None)
        feed._connect = connect
        await asyncio.gather(feed.start(), feed.start(), feed.start())
        await asyncio.sleep(0)
        task = feed._task
        assert len(calls) == 1
        await asyncio.gather(feed.close(), feed.close())
        assert task.done() and feed._task is None and feed.is_stale("live")
        await feed.start()
        await asyncio.sleep(0)
        assert len(calls) == 2
        await feed.close()

    @pytest.mark.asyncio
    async def test_connection_cap_backoff_and_stable_session_reset(self, monkeypatch):
        feed = feed_for(None, jitter=lambda low, high: high)
        calls = 0
        async def session():
            nonlocal calls
            calls += 1
            feed._last_session_stable = calls == 3
            if calls == 1:
                raise SessionError("connection_cap")
            if calls == 4:
                feed.disabled = "invalid_key"
        feed.stream_once = session
        sleeps = []
        async def sleep(delay):
            sleeps.append(delay)
        monkeypatch.setattr("src.betfair_odds.feed.asyncio.sleep", sleep)
        await feed._stream_loop()
        assert sleeps == [60, 2, 1]
        assert feed.reconnect_reasons["connection_cap"] == 1

    @pytest.mark.asyncio
    async def test_suspension_notification_burst_has_bounded_tasks_and_queue(self):
        feed = feed_for(None)
        blocked = asyncio.Event()
        async def callback(*args):
            await blocked.wait()
        feed.on_suspension(callback)
        for index in range(1000):
            feed._deferred_notifications.append(("live", str(index), "WIN"))
            feed._schedule_notifications()
        await asyncio.sleep(0)
        assert len(feed._notification_tasks) <= 4
        assert len(feed._pending_notifications) <= 128
        assert feed.stats["notification_overflow"] > 0
        await feed.close()
        assert not feed._notification_tasks and not feed._pending_notifications

    @pytest.mark.asyncio
    async def test_filtered_handshake_and_global_revision_gaps(self):
        update = frame("delta", (15, 30))
        snapshot = frame()
        snapshot["meta"]["event_count"] = 100  # global count, subset contains one
        socket = _Socket([AUTH, {**ACK, "sports": ["soccer"]}, snapshot, update], handshake=False)
        feed = feed_for(socket, sports=["soccer"])
        await feed.stream_once()
        assert socket.sent[1]["sports"] == ["soccer"]
        assert feed.stats["frames"] == 2 and feed.stats["filtered_revision_skips"] == 1
        assert feed._revisions["live"] == (15, 30)

    @pytest.mark.asyncio
    async def test_empty_monitored_sports_does_not_open_unfiltered_socket(self):
        feed = feed_for(None, sports=[])
        await feed.start()
        assert feed._task is None and feed.disabled == "no_monitored_sports"

    @pytest.mark.asyncio
    async def test_transport_measurements_and_provider_backlog(self):
        update = frame("delta", (10, 1))
        update["events"]["E"]["ts"] = 999900
        socket = _Socket([AUTH, ACK, frame(), {"type": "ping", "buffered_max_bytes": 1234}, update], handshake=False)
        feed = feed_for(socket)
        await feed.stream_once()
        stats = feed.get_stats()
        assert stats["latency_ms"]["source_to_provider"]["p50"] == pytest.approx(100)
        assert stats["latency_ms"]["provider_to_local"]["p50"] == 0
        assert stats["latency_ms"]["source_to_local"]["p50"] == pytest.approx(100)
        assert stats["latency_ms"]["frame_application"]["samples"] == 2
        assert stats["provider_backlog_bytes"] == 1234

    def test_negative_cross_host_latency_counted_as_clock_skew_not_zero(self):
        feed = feed_for(None)
        update = frame("delta", (10, 1))
        update["events"]["E"]["ts"] = 1000100
        feed.record_transport_timing(update, 999.9)
        assert feed.get_stats()["clock_skew_samples"]["source_to_provider"] == 1
        assert feed.get_stats()["latency_ms"]["source_to_provider"]["samples"] == 0

    @pytest.mark.asyncio
    async def test_watchdog_invalidates_before_slow_close_handshake(self):
        closing, release = asyncio.Event(), asyncio.Event()
        class SlowClose(_Socket):
            async def __aexit__(self, *exc):
                closing.set()
                await release.wait()
        socket = SlowClose([AUTH, ACK, frame()], hold=asyncio.Event(), handshake=False)
        feed = feed_for(socket)
        task = asyncio.create_task(feed.stream_once())
        try:
            await asyncio.wait_for(closing.wait(), 1)
            assert feed.is_stale("live") and feed.feed_age_seconds("live") is None
            assert not task.done()
        finally:
            release.set()
        with pytest.raises(SessionError, match="receive_timeout"):
            await task


class TestDeltaSourceTimesTouchOnlyChangedRows:
    """Deltas compare only the rows they carry, with the same result as a full scan."""

    @staticmethod
    def _full_scan_feed(clock):
        feed = _feed(clock=clock, wall_clock=clock)
        record = feed._record_source_times
        feed._record_source_times = lambda event, previous, change, touched=None: record(event, previous, change)
        return feed

    @staticmethod
    def _delta(rng, now):
        markets = ["1.1", "1.2", "1.3"]
        picked = {(rng.randint(1, 4), rng.choice(markets)) for _ in range(rng.randint(0, 3))}
        change = {"rows": [_row(runner, rng.choice([1.5, 2.0, 2.5]), market) for runner, market in sorted(picked)]}
        for item in change["rows"]:
            if rng.random() < 0.3:
                item["backSize"] = rng.randint(1, 99)
        if rng.random() < 0.25:
            change["removedRows"] = [f"{rng.choice(markets)} {rng.randint(1, 4)} 0"]
        if rng.random() < 0.3:
            change["marketId"] = rng.choice(markets)
        choice = rng.random()
        if choice < 0.6:
            change["ts"] = (now - rng.randint(0, 5)) * 1000
        elif choice < 0.7:
            change["ts"] = None
        if rng.random() < 0.2:
            change["status"] = rng.choice(["OPEN", "SUSPENDED"])
        return change

    @pytest.mark.parametrize("seed", range(25))
    def test_random_deltas_match_full_scan(self, seed):
        import random
        rng = random.Random(seed)
        clock = _Clock()
        fast, full = _feed(clock=clock, wall_clock=clock), self._full_scan_feed(clock)
        snapshot = {"type": "snapshot", "liveMap": {"E": _event(markets=[
            _row(runner, 2.0, market) for runner in (1, 2, 3) for market in ("1.1", "1.2")])}}
        for feed in (fast, full):
            feed._connected = True
            feed.apply_frame(deepcopy(snapshot))
        for _ in range(60):
            clock.now += rng.choice([0, 0.5, 1])
            change = self._delta(rng, clock.now)
            for feed in (fast, full):
                feed.apply_frame({"type": "delta", "events": {"E": deepcopy(change)}})
            assert fast.events("live") == full.events("live")
            assert fast._quote_times == full._quote_times
            rows = list(fast.events("live")["E"]["rows"].values())
            for name in ("quote_age_seconds", "price_change_age_seconds", "observation_age_seconds"):
                assert getattr(fast, name)("live", "E", rows) == getattr(full, name)("live", "E", rows)

    def test_large_event_delta_cost_does_not_scale_with_rows(self):
        import time as _time
        clock = _Clock()
        feed = _feed(clock=clock, wall_clock=clock)
        feed._connected = True
        markets = [_row(runner, 2.0, f"1.{market}") for market in range(200) for runner in range(1, 4)]
        feed.apply_frame({"type": "snapshot", "liveMap": {"E": _event(markets=markets)}})
        record = feed._record_source_times
        spent = []

        def timed(*args):
            started = _time.perf_counter()
            record(*args)
            spent.append(_time.perf_counter() - started)
        feed._record_source_times = timed
        for step in range(200):
            feed.apply_frame({"type": "delta", "events": {"E": {
                "rows": [_row(1, 2.0 + step / 1000, "1.7")], "ts": clock.now * 1000}}})
        # Scanning all 600 rows took ~2 ms per delta; touched rows take ~0.2 ms.
        assert sorted(spent)[len(spent) // 2] < 0.001
