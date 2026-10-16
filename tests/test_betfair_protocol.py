"""Wire-contract regressions using the production feed without fixture repair."""
from copy import deepcopy
from datetime import datetime, timezone

import pytest

from src.betfair_odds.feed import BetfairOddsFeed
from src.betfair_odds.verifier import BetfairOddsVerifier


class Clock:
    now = 1000.0

    def __call__(self):
        return self.now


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


def ready():
    clock = Clock()
    feed = BetfairOddsFeed(api_key="offline", ws_url="wss://unused.invalid", clock=clock, wall_clock=clock)
    feed._connected = True
    feed.apply_frame(frame())
    return feed, clock


@pytest.mark.parametrize("revision", [(10, 0), (9, 900)])
def test_old_or_duplicate_does_not_replace_prices_or_refresh_evidence(revision):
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
def test_uncertain_continuity_invalidates_without_mutation_and_requires_snapshot(kind, revision):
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


def test_unchanged_snapshot_numbers_may_be_skipped_at_reset_boundary():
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
def test_bad_late_row_rejects_entire_frame(kind, field, value):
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
def test_missing_required_frame_fields_cannot_clear_stale(field):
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
def test_bad_metadata_fails_closed(field, value):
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
def test_bad_event_shapes_are_controlled_rejections(change):
    feed, _ = ready()
    update = frame("delta", (10, 1))
    update["events"]["E"] = change
    with pytest.raises(ConnectionError):
        feed.apply_frame(update)
    assert feed.is_stale("live")


@pytest.mark.parametrize("revision,chunk", [((11, 1), 1), ((12, 0), 1), ((11, 0), 2), ((11, 0), 0)])
def test_snapshot_chunk_revision_and_order_must_match(revision, chunk):
    feed, _ = ready()
    old = deepcopy(feed.events("live"))
    feed.apply_frame(frame(revision=(11, 0), seq=0, final=False))
    update = frame(revision=revision, seq=chunk, final=True)
    update["liveMap"] = {}
    with pytest.raises(ConnectionError):
        feed.apply_frame(update)
    assert feed.events("live") == old and feed.is_stale("live")
    assert not feed._pending_snapshots


def test_snapshot_chunks_age_from_original_evidence_and_publish_together():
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


def test_data_ages_expire_independently_of_transport_and_deltas_cannot_reset_heartbeat():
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
def test_reported_age_overrides_false_stale_flag(field):
    feed, _ = ready()
    update = frame("delta", (10, 1))
    update["meta"][field] = 30000
    feed.apply_frame(update)
    assert feed.is_stale("live")


@pytest.mark.parametrize("value", ["INVALID", {}, [], True, float("nan"), float("inf")])
def test_verifier_malformed_prices_return_controlled_rejection(value):
    bad = {**row(), "backOdds": value}
    assert BetfairOddsVerifier(None)._no_vig_probability([bad], bad) == (None, "incomplete_book")


@pytest.mark.asyncio
async def test_bad_later_event_does_not_emit_suspension_notification():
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
def test_malformed_envelope_is_a_controlled_rejection(value):
    feed, _ = ready()
    with pytest.raises(ConnectionError):
        feed.apply_frame(value)
    assert feed.is_stale("live")


def test_snapshot_event_count_catches_truncated_complete_snapshot():
    feed, _ = ready()
    old = deepcopy(feed.events("live"))
    update = frame(revision=(11, 0))
    update["meta"]["event_count"] = 2
    with pytest.raises(ConnectionError, match="event count"):
        feed.apply_frame(update)
    assert feed.events("live") == old and feed.is_stale("live")


@pytest.mark.asyncio
async def test_gap_ends_session_and_reconnect_resets_revision_baseline():
    from tests.test_betfair_odds_feed import _Socket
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
