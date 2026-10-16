"""Offline acknowledgement, timeout, recovery and bounded-callback contracts."""
import asyncio
import json

import pytest

from src.betfair_odds.feed import BetfairOddsFeed
from src.betfair_odds.session import SessionError
from tests.test_betfair_protocol import Clock, frame
from tests.test_betfair_odds_feed import _Socket


AUTH = {"type": "authenticated"}
ACK = {"type": "subscribed", "feed": "live", "mode": "delta", "sports": []}


def feed_for(socket, **options):
    clock = Clock()
    return BetfairOddsFeed(api_key="offline", ws_url="wss://unused.invalid",
        connect=lambda *args, **kwargs: socket, clock=clock, wall_clock=clock,
        auth_timeout=.04, subscription_timeout=.04, snapshot_timeout=.04, receive_timeout=.08,
        **options)


@pytest.mark.asyncio
@pytest.mark.parametrize("messages,reason,actions", [
    ([], "authenticating_timeout", ["authenticate"]),
    ([AUTH], "subscribing_timeout", ["authenticate", "subscribe"]),
    ([AUTH, ACK], "snapshot_timeout", ["authenticate", "subscribe"]),
    ([AUTH, ACK, frame(seq=0, final=False)], "snapshot_timeout", ["authenticate", "subscribe"]),
    ([AUTH, ACK, frame()], "receive_timeout", ["authenticate", "subscribe"]),
])
async def test_phase_deadlines_and_receive_watchdog(messages, reason, actions):
    socket = _Socket(messages, hold=asyncio.Event(), handshake=False)
    feed = feed_for(socket)
    with pytest.raises(SessionError, match=reason):
        await asyncio.wait_for(feed.stream_once(), 1)
    assert [message["action"] for message in socket.sent] == actions
    assert feed.is_stale("live") and feed.feed_age_seconds("live") is None
    assert not feed._pending_snapshots


@pytest.mark.asyncio
async def test_pings_do_not_extend_authentication_deadline():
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
async def test_data_or_wrong_ack_cannot_establish_subscription(messages):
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
async def test_open_socket_subscription_rejection_is_handled_immediately(code, reason, disabled):
    socket = _Socket([AUTH, {"type": "error", "code": code}], hold=asyncio.Event(), handshake=False)
    feed = feed_for(socket)
    with pytest.raises(SessionError, match=reason):
        await asyncio.wait_for(feed.stream_once(), 1)
    assert bool(feed.disabled) is disabled
    assert feed.is_stale("live")


@pytest.mark.asyncio
async def test_start_close_are_idempotent_and_restartable():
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
async def test_connection_cap_backoff_and_stable_session_reset(monkeypatch):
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
async def test_suspension_notification_burst_has_bounded_tasks_and_queue():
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
async def test_filtered_handshake_and_global_revision_gaps():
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
async def test_empty_monitored_sports_does_not_open_unfiltered_socket():
    feed = feed_for(None, sports=[])
    await feed.start()
    assert feed._task is None and feed.disabled == "no_monitored_sports"


@pytest.mark.asyncio
async def test_transport_measurements_and_provider_backlog():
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


def test_negative_cross_host_latency_counted_as_clock_skew_not_zero():
    feed = feed_for(None)
    update = frame("delta", (10, 1))
    update["events"]["E"]["ts"] = 1000100
    feed.record_transport_timing(update, 999.9)
    assert feed.get_stats()["clock_skew_samples"]["source_to_provider"] == 1
    assert feed.get_stats()["latency_ms"]["source_to_provider"]["samples"] == 0


@pytest.mark.asyncio
async def test_watchdog_invalidates_before_slow_close_handshake():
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
