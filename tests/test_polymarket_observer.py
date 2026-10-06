"""Polymarket Phase 0 (read-only lag observer) and the venue layer."""

import asyncio
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest

from src.polymarket_venue import catalog as catalog_module
from src.polymarket_venue import observer as observer_module
from src.polymarket_venue.catalog import PolymarketCatalog, parse_games, parse_start
from src.polymarket_venue.market_stream import PolymarketBooks, PolymarketMarketStream
from src.polymarket_venue.matcher import PolymarketMatcher, name_score
from src.polymarket_venue.observer import PolymarketLagObserver
from src.venues import BookTop, KalshiVenue, OrderRequest, net_scalp_edge
from src.venues.fees import FREE, QuadraticFeeModel, polymarket_fee_model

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


# --------------------------------------------------------------------------- catalog
def test_parse_games_reads_two_way_and_three_way_shapes():
    games = {game.event_id: game for game in parse_games([two_way(), *SOCCER])}
    nba, soccer = games["e1"], games["s1"]
    assert [(o.name, o.asset_id) for o in nba.outcomes] == [("Mavericks", "t-mav"), ("Rockets", "t-hou")]
    assert nba.game_id == 7 and nba.start == START and not nba.has_draw
    assert nba.outcomes[0].seconds_delay == 1 and nba.outcomes[0].fee.rate == 0.05
    assert soccer.neg_risk and soccer.has_draw
    assert [(o.name, o.asset_id, o.is_draw) for o in soccer.outcomes] == [
        ("Pacific FC", "t-pac", False), ("Draw", "t-draw", True), ("Forge FC", "t-for", False)]
    assert [o.name for o in soccer.teams] == ["Pacific FC", "Forge FC"]


def test_parse_games_skips_untradeable_and_malformed_markets():
    v2 = two_way("v2", version="v2", positionIds=["p-a", "p-b"])
    markets = [
        "not a market", two_way("closed", closed=True), two_way("off", acceptingOrders=False),
        two_way("nostart", start=""), two_way("bad", tokens=("only-one",)),
        {**two_way("lists"), "outcomes": "not json", "clobTokenIds": 5},
        {**yes_no("s2", "", "t-x", "q")},
        yes_no("s3", "Lonely FC", "t-l", "Will Lonely FC win?"),  # one team only
        v2,
    ]
    games = parse_games(markets)
    assert [game.event_id for game in games] == ["v2"]
    assert [o.asset_id for o in games[0].outcomes] == ["p-a", "p-b"]


@pytest.mark.parametrize("value,expected", [
    ("2026-10-11 23:00:00+00", START), ("2026-10-11T23:00:00Z", START),
    ("2026-10-11T23:00:00", START), ("", None), (None, None), ("garbage", None),
])
def test_parse_start_formats(value, expected):
    assert parse_start(value) == expected


def test_games_near_respects_tolerance_across_hours():
    catalog = loaded_catalog([two_way(), two_way("late", start="2026-10-12 02:00:00+00")])
    assert [g.event_id for g in catalog.games_near(START + timedelta(minutes=20), timedelta(minutes=30))] == ["e1"]
    assert catalog.games_near(START.replace(tzinfo=None), timedelta(minutes=5))[0].event_id == "e1"
    assert catalog.games_near(START + timedelta(hours=1), timedelta(minutes=30)) == []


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


@pytest.mark.asyncio
async def test_catalog_pages_through_gamma_and_refreshes():
    pages = [{"markets": [two_way()], "next_cursor": "abc"}, {"markets": [two_way("e2")], "next_cursor": None}]
    session = SimpleNamespace(get=Mock(side_effect=[FakeResponse(page) for page in pages]), close=AsyncMock())
    catalog = PolymarketCatalog(session=session)
    await catalog.refresh()
    assert {game.event_id for game in catalog.games} == {"e1", "e2"}
    assert catalog.ready.is_set()
    first, second = session.get.call_args_list
    assert first.kwargs["params"]["sports_market_types"] == "moneyline"
    assert "after_cursor" not in first.kwargs["params"]
    assert second.kwargs["params"]["after_cursor"] == "abc"


@pytest.mark.asyncio
async def test_catalog_stops_at_page_cap_and_keeps_catalog_on_failure(monkeypatch):
    session = SimpleNamespace(get=Mock(return_value=FakeResponse({"markets": [], "next_cursor": "more"})),
                              close=AsyncMock())
    catalog = PolymarketCatalog(session=session, max_pages=2, refresh_seconds=0)
    assert await catalog.fetch_markets() == []
    assert session.get.call_count == 2

    calls = []

    async def failing_refresh():
        calls.append(1)
        if len(calls) > 1:
            raise asyncio.CancelledError
        raise RuntimeError("down")

    catalog.refresh = failing_refresh
    await catalog.start()
    await asyncio.gather(catalog._task, return_exceptions=True)
    assert catalog.refresh_failures == 1
    catalog._task = None
    owned = PolymarketCatalog()
    owned._session = SimpleNamespace(close=AsyncMock())
    await owned.stop()
    owned._session is None


@pytest.mark.asyncio
async def test_catalog_builds_its_own_http_session():
    catalog = PolymarketCatalog()
    session = catalog._http()
    assert catalog._http() is session
    await catalog.stop()
    assert catalog._session is None


# --------------------------------------------------------------------------- fees
def test_polymarket_fee_matches_documented_examples():
    model = polymarket_fee_model(FEES)
    assert model.order_fee(0.5, 100) == pytest.approx(1.25)
    assert model.order_fee(0.3, 100) == pytest.approx(1.05)
    assert model.order_fee(0.99, 0.001) == pytest.approx(0.00001)  # minimum fee
    assert model.order_fee(0.5, 100, maker=True) == 0
    assert model.per_contract(0.5, size=100) == pytest.approx(0.0125)
    assert model.per_contract(0.5, size=0) == 0
    assert model.order_fee(1.0, 10) == 0 and model.order_fee(0.5, 0) == 0


def test_fee_model_parsing_and_kalshi_rounding():
    assert polymarket_fee_model({"feesEnabled": False}) is FREE
    assert FREE.order_fee(0.5, 10) == 0
    assert polymarket_fee_model({"feesEnabled": True}) is None
    assert polymarket_fee_model({"feeSchedule": {"rate": "x"}}) is None
    assert polymarket_fee_model({"feeSchedule": {"rate": 2}}) is None
    both = polymarket_fee_model({"feeSchedule": {"rate": 0.04, "takerOnly": False}})
    assert both.maker_share == 1.0
    kalshi = QuadraticFeeModel(rate=0.07, rounding="cent_up")
    assert kalshi.order_fee(0.5, 1) == pytest.approx(0.02)  # 0.0175 rounds up to the cent


def test_net_scalp_edge_mirrors_entry_rule():
    top = BookTop(bid=0.47, ask=0.48, ready=True)
    assert net_scalp_edge(0.6, top, fee=lambda price: 0) == pytest.approx(0.11)
    assert net_scalp_edge(0.6, BookTop(bid=None, ask=0.5), fee=lambda price: 0) is None
    assert BookTop(bid=0.4, ask=0.45).spread == pytest.approx(0.05)
    assert BookTop(bid=None, ask=0.45).spread is None
    assert BookTop(bid=0.4, ask=0.45).as_dict()["ask"] == 0.45


# --------------------------------------------------------------------------- matcher
def test_name_score_tokens():
    assert name_score("dallas mavericks", "dallas mavericks") == 1.0
    assert name_score("dallas mavericks", "mavericks") == 0.9
    assert name_score("pacific fc", "fc") == 0.0  # a generic token alone never identifies a team
    assert name_score("fc", "fc united") == 0.9
    assert name_score("", "x") == 0.0
    assert name_score("real madrid", "real sociedad") == pytest.approx(1 / 3)


def test_matcher_assigns_roles_even_when_polymarket_lists_away_first():
    catalog = loaded_catalog([two_way(teams=("Rockets", "Mavericks"), tokens=("t-hou", "t-mav"))])
    match, reason = PolymarketMatcher(catalog).match(normalized())
    assert reason == "matched"
    assert match.outcomes["home"].asset_id == "t-mav" and match.outcomes["away"].asset_id == "t-hou"


def test_matcher_three_way_includes_draw():
    catalog = loaded_catalog(SOCCER)
    match, reason = PolymarketMatcher(catalog).match(
        normalized("Pacific FC", "Forge FC Hamilton", three_way=True, fair_draw_prob=0.25))
    assert reason == "matched" and match.outcomes["draw"].asset_id == "t-draw"


@pytest.mark.parametrize("markets,data,reason", [
    ([two_way()], normalized("Boston Celtics", "Miami Heat"), "no_match"),
    ([two_way(), two_way("dup")], normalized(), "ambiguous_match"),
    ([two_way()], normalized(three_way=True), "outcome_structure_mismatch"),
    ([two_way()], {**normalized(), "starts_utc": None}, "missing_start_time"),
    ([two_way()], {**normalized(), "starts_utc": "2026-10-11T23:00:00Z"}, "matched"),
    ([two_way()], {**normalized(), "starts_utc": START.replace(tzinfo=None)}, "matched"),
    ([two_way(teams=("Mavericks", "Mavericks"), tokens=("a", "b"))], normalized("Mavericks", "Mavericks"), "no_match"),
])
def test_matcher_fails_closed(markets, data, reason):
    assert PolymarketMatcher(loaded_catalog(markets)).match(data)[1] == reason


def test_matcher_waits_for_catalog_and_caches_per_refresh(monkeypatch):
    catalog = PolymarketCatalog()
    matcher = PolymarketMatcher(catalog)
    assert matcher.match(normalized()) == (None, "catalog_not_ready")
    catalog.load(parse_games([two_way()]))
    first = matcher.match(normalized())
    monkeypatch.setattr(matcher, "_resolve", Mock(side_effect=AssertionError("cached")))
    assert matcher.match(normalized()) == first
    monkeypatch.setattr("src.polymarket_venue.matcher.len", lambda _: 20001, raising=False)
    matcher._resolve = Mock(return_value=(None, "no_match"))
    assert matcher.match(normalized(event_id="other")) == (None, "no_match")
    assert "p1" not in matcher._cache


# --------------------------------------------------------------------------- books and stream
def test_books_apply_snapshot_deltas_and_disconnects():
    now = [10.0]
    books = PolymarketBooks(clock=lambda: now[0])
    seen = []
    books.on_update(seen.append)
    books.on_update(Mock(side_effect=RuntimeError("listener")))
    books.apply({"event_type": "price_change", "price_changes": [{"asset_id": "a", "price": "0.5", "size": "1"}]})
    assert not books.top("a").ready  # deltas before the snapshot are ignored
    books.apply({"event_type": "book", "asset_id": "a", "bids": [{"price": "0.40", "size": "10"}, "junk",
                 {"price": "nan", "size": "1"}], "asks": [{"price": "0.45", "size": "5"}, {"price": "x", "size": "1"}]})
    books.apply({"event_type": "book"})
    now[0] = 11.0
    assert books.top("a") == BookTop(bid=0.40, ask=0.45, bid_size=10, ask_size=5, ready=True, age_seconds=1.0)
    books.apply({"event_type": "price_change", "price_changes": [
        {"asset_id": "a", "price": "0.45", "size": "0", "side": "SELL"},
        {"asset_id": "a", "price": "0.47", "size": "3", "side": "SELL"},
        {"asset_id": "a", "price": "0.41", "size": "2", "side": "BUY"},
    ]})
    assert (books.top("a").bid, books.top("a").ask) == (0.41, 0.47)
    books.apply({"event_type": "tick_size_change", "asset_id": "a", "new_tick_size": "0.001"})
    assert books.tick_size["a"] == 0.001
    books.mark_unready()
    assert not books.top("a").ready
    assert seen == ["a", "a", "a"]
    assert books.top("missing") == BookTop(bid=None, ask=None)


@pytest.mark.asyncio
async def test_stream_parses_frames_and_caps_subscriptions():
    stream = PolymarketMarketStream(max_assets=2)
    stream.handle_text("PONG")
    stream.handle_text("not json")
    stream.handle_text(json.dumps([{"event_type": "book", "asset_id": "a", "bids": [], "asks": []}, "x"]))
    assert stream.books.top("a").ready
    assert await stream.subscribe(["a", "b", "a", "c"]) == ["a", "b"]
    assert stream.rejected_assets == 1
    ws = SimpleNamespace(send_str=AsyncMock(side_effect=[None, RuntimeError("closed")]), close=AsyncMock())
    stream._ws, stream.connected = ws, True
    stream.max_assets = 10
    assert await stream.subscribe(["d"]) == ["d"]
    assert json.loads(ws.send_str.call_args.args[0]) == {"assets_ids": ["d"], "operation": "subscribe"}
    assert await stream.subscribe(["e"]) == ["e"]  # send failure is resent on reconnect
    await stream.stop()
    assert stream._ws is None


class FakeWS:
    def __init__(self, frames):
        self.frames = list(frames)
        self.sent = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def send_str(self, text):
        self.sent.append(text)

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self.frames:
            raise StopAsyncIteration
        return self.frames.pop(0)


@pytest.mark.asyncio
async def test_stream_connects_resubscribes_and_reconnects(monkeypatch):
    import aiohttp

    frame = lambda kind, data=None: SimpleNamespace(type=kind, data=data)  # noqa: E731
    sockets = [
        FakeWS([frame(aiohttp.WSMsgType.TEXT, json.dumps({"event_type": "book", "asset_id": "a"})),
                frame(aiohttp.WSMsgType.BINARY), frame(aiohttp.WSMsgType.CLOSED)]),
    ]
    connects = []

    def ws_connect(url, **kwargs):
        connects.append(url)
        if len(connects) == 2:
            raise RuntimeError("refused")
        if len(connects) > 2:
            raise asyncio.CancelledError
        return sockets[0]

    session = SimpleNamespace(ws_connect=ws_connect, close=AsyncMock())
    stream = PolymarketMarketStream(session=session, reconnect_delay_seconds=0)
    await stream.subscribe(["a"])
    await stream.start()
    await asyncio.gather(stream._task, return_exceptions=True)
    assert json.loads(sockets[0].sent[0]) == {"assets_ids": ["a"], "type": "market"}
    assert stream.reconnects == 2 and not stream.connected
    assert not stream.books.top("a").ready
    stream._task = None
    await stream.stop()


@pytest.mark.asyncio
async def test_stream_pings_and_creates_session(monkeypatch):
    sleeps = []

    async def fake_sleep(seconds):
        sleeps.append(seconds)
        if len(sleeps) > 1:
            raise asyncio.CancelledError

    monkeypatch.setattr("src.polymarket_venue.market_stream.asyncio.sleep", fake_sleep)
    ws = SimpleNamespace(send_str=AsyncMock())
    with pytest.raises(asyncio.CancelledError):
        await PolymarketMarketStream._ping(ws)
    ws.send_str.assert_awaited_once_with("PING")

    import aiohttp

    created = []

    class Session:
        def __init__(self):
            created.append(self)

        def ws_connect(self, *args, **kwargs):
            raise asyncio.CancelledError

        async def close(self):
            pass

    monkeypatch.setattr(aiohttp, "ClientSession", Session)
    stream = PolymarketMarketStream()
    await stream.subscribe(["a"])
    with pytest.raises(asyncio.CancelledError):
        await stream._run()
    assert created and stream._session is created[0]
    await stream.stop()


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
        catalog, stream, PolymarketMatcher(catalog), output_path=tmp_path / "obs" / "out.jsonl",
        min_edge=0.05, max_spread=0.03, convergence=0.02, window_seconds=0.2, reference_size=10,
        kalshi_quote=kalshi_quote, **kwargs,
    )
    return observer, stream


def book(stream, asset, bid, ask, size=50):
    stream.books.apply({"event_type": "book", "asset_id": asset,
                        "bids": [{"price": str(bid), "size": str(size)}],
                        "asks": [{"price": str(ask), "size": str(size)}]})


def records(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


@pytest.mark.asyncio
async def test_observer_records_lag_delay_survival_and_kalshi_comparison(tmp_path, monkeypatch):
    monkeypatch.setattr(observer_module, "CHECKPOINTS", (0.05, 0.15, 5))
    market = two_way(secondsDelay=0.1)
    kalshi_top = BookTop(bid=0.50, ask=0.51, bid_size=5, ask_size=5, ready=True)
    kalshi_quote = Mock(side_effect=lambda event, role: ("KX-MAV", kalshi_top, lambda p: 0.0)
                        if role == "home" else None)
    observer, stream = make_observer(tmp_path, [market], kalshi_quote=kalshi_quote)
    book(stream, "t-mav", 0.47, 0.48)
    book(stream, "t-hou", 0.50, 0.52)
    await observer.start()
    event = {"_latency_alert": {"alert_id": "alert-1"}, "pinnodds_nvp_side": "home", "received_at": 1.0}
    observer.on_normalized(event, normalized())
    await asyncio.sleep(0.02)
    # Polymarket reprices: the 0.48 ask is lifted and the ask moves to 0.58.
    stream.books.apply({"event_type": "price_change", "price_changes": [
        {"asset_id": "t-mav", "price": "0.48", "size": "0", "side": "SELL"},
        {"asset_id": "t-mav", "price": "0.60", "size": "5", "side": "SELL"},
        {"asset_id": "t-mav", "price": "0.59", "size": "5", "side": "BUY"},
    ]})
    await asyncio.gather(*observer._active)
    await observer.stop()

    out = records(tmp_path / "obs" / "out.jsonl")
    observation = next(r for r in out if r["type"] == "observation")
    home, away = observation["outcomes"]["home"], observation["outcomes"]["away"]
    assert observation["alert_id"] == "alert-1" and observation["polymarket"]["event_id"] == "e1"
    assert home["tradeable_at_receipt"] and not away["tradeable_at_receipt"]
    assert home["first_ask_change_ms"] is not None and home["gap_closed_ms"] is not None
    assert home["converged_ms"] is not None
    assert home["survived_delay"] is False and home["ask_at_delay"] == 0.60
    assert away["survived_delay"] is None
    assert [s["t"] <= 0.2 for s in home["samples"]] and len(home["samples"]) == 4
    assert home["kalshi"]["ticker"] == "KX-MAV" and home["kalshi"]["tradeable_at_receipt"]
    assert len(home["kalshi"]["samples"]) == 4 and "kalshi" not in away
    stats = out[-1]
    assert stats["type"] == "stats" and stats["matched"] == 1 and stats["tradeable_at_receipt"] == 1
    assert observer._watchers == {}
    stream.subscribe.assert_awaited_once()


@pytest.mark.asyncio
async def test_observer_survives_delay_when_ask_holds_and_handles_zero_delay(tmp_path, monkeypatch):
    monkeypatch.setattr(observer_module, "CHECKPOINTS", (0.05,))
    observer, stream = make_observer(tmp_path, [two_way(secondsDelay=0)])
    book(stream, "t-mav", 0.47, 0.48)
    observer.output_path.parent.mkdir(parents=True)
    observer._writer = asyncio.create_task(observer._write_loop())
    observer.on_normalized({}, normalized(fair_away_prob=None))
    await asyncio.gather(*observer._active)
    await observer._queue.join()
    home = records(tmp_path / "obs" / "out.jsonl")[0]["outcomes"]["home"]
    assert home["survived_delay"] is True and home["gap_closed_ms"] is None
    observer._writer.cancel()


@pytest.mark.asyncio
async def test_observer_skips_unmatched_and_limits_capacity(tmp_path):
    observer, stream = make_observer(tmp_path, [two_way()], max_active=0)
    observer.on_normalized({}, normalized("Nobody", "Else", event_id="other"))
    observer.on_normalized({}, normalized())
    assert observer.stats["no_match"] == 1 and observer.stats["dropped_capacity"] == 1
    observer.matcher.match = Mock(side_effect=RuntimeError("boom"))
    observer.on_normalized({}, normalized())
    assert observer.stats["observer_errors"] == 1


@pytest.mark.asyncio
async def test_observer_marks_unready_books_and_interruptions(tmp_path, monkeypatch):
    monkeypatch.setattr(observer_module, "CHECKPOINTS", (0.05,))
    observer, stream = make_observer(tmp_path, [two_way()], kalshi_quote=Mock(side_effect=RuntimeError("k")))
    book(stream, "t-mav", 0.47, 0.48)
    observer.on_normalized({}, normalized(fair_away_prob=None))
    await asyncio.sleep(0.01)
    stream.books.mark_unready()
    await asyncio.gather(*observer._active)
    home = observer._queue.get_nowait()["outcomes"]["home"]
    assert home["stream_interrupted"] and "kalshi" not in home
    observer.on_normalized({}, normalized(fair_home_prob=None, fair_away_prob=None))
    await asyncio.gather(*observer._active)
    assert observer._queue.empty()
    observer.on_normalized({}, normalized(fair_away_prob=None))  # book not ready
    await asyncio.gather(*observer._active)
    assert observer.stats["book_not_ready"] == 1


@pytest.mark.asyncio
async def test_observer_failures_are_contained(tmp_path, monkeypatch):
    observer, stream = make_observer(tmp_path, [two_way()])
    stream.subscribe.side_effect = RuntimeError("down")
    observer.on_normalized({}, normalized())
    await asyncio.gather(*observer._active)
    assert observer.stats["observer_errors"] == 1
    observer._on_book_update("none")
    observer._watch("a", Mock(side_effect=RuntimeError("watcher")))
    observer._on_book_update("a")
    observer._unwatch("a", lambda: None)
    observer._queue = asyncio.Queue(maxsize=1)
    observer._enqueue({})
    observer._enqueue({})
    assert observer.stats["dropped_records"] == 1
    observer._queue.get_nowait()
    observer._queue.task_done()
    observer.output_path = tmp_path  # a directory: appending fails
    observer._writer = asyncio.create_task(observer._write_loop())
    observer._enqueue({"type": "x"})
    await observer._queue.join()
    assert observer.stats["write_failures"] == 1
    observer._writer.cancel()


@pytest.mark.asyncio
async def test_observer_stop_cancels_active_and_logs_stats(tmp_path, monkeypatch):
    observer, stream = make_observer(tmp_path, [two_way()])
    observer._active.add(asyncio.create_task(asyncio.sleep(10)))
    sleeps = []

    async def fake_sleep(seconds):
        sleeps.append(seconds)
        if len(sleeps) > 1:
            raise asyncio.CancelledError

    monkeypatch.setattr(observer_module.asyncio, "sleep", fake_sleep)
    with pytest.raises(asyncio.CancelledError):
        await observer._stats_loop()
    assert observer._queue.qsize() == 1
    observer._writer = asyncio.get_running_loop().create_future()  # never drains
    observer._queue.put_nowait({})
    real_wait_for = asyncio.wait_for
    monkeypatch.setattr(observer_module.asyncio, "wait_for",
                        lambda awaitable, timeout: real_wait_for(awaitable, 0.01))
    await observer.stop()
    stream.stop.assert_awaited_once()


def test_observer_without_fees_or_kalshi(tmp_path):
    observer, _ = make_observer(tmp_path, [two_way(feesEnabled=True, feeSchedule=None)])
    outcome = observer.catalog.games[0].outcomes[0]
    assert observer._poly_fee(outcome) is None
    assert observer._kalshi_sample("p1", "home", 0.5, 0) is None
    observer.kalshi_quote = Mock(return_value=None)
    assert observer._kalshi_sample("p1", "home", 0.5, 0) is None


# --------------------------------------------------------------------------- Kalshi venue
def test_kalshi_venue_converts_cents_and_delegates():
    books = SimpleNamespace(
        get_best_bid_ask=Mock(return_value=(40, 45)), get_depth=Mock(side_effect=[7, 3]),
        is_ready=Mock(return_value=True), get_age_seconds=Mock(return_value=0.2),
    )
    fees = SimpleNamespace(order_fee=Mock(return_value=0.18))
    client = SimpleNamespace(
        create_order=AsyncMock(return_value={"ok": 1}), cancel_order=AsyncMock(return_value={}),
        get_positions=AsyncMock(return_value={}), get_balance=AsyncMock(return_value={}),
        subscribe_orderbook=AsyncMock(), on_orderbook_update=Mock(), on_fill=Mock(), close=AsyncMock(),
    )
    venue = KalshiVenue(client, books, fees)
    top = venue.book_top("T")
    assert top == BookTop(bid=0.40, ask=0.45, bid_size=3, ask_size=7, ready=True, age_seconds=0.2)
    books.get_depth.assert_any_call("T", "no", 55)
    assert venue.is_book_ready("T")
    assert venue.order_fee("T", 0.45, 10) == 0.18
    fees.order_fee.assert_called_once_with(10, 45.0, is_maker=False, ticker="T")
    books.get_best_bid_ask.return_value = (None, None)
    assert venue.book_top("T", "no") == BookTop(bid=None, ask=None, ready=True, age_seconds=0.2)


@pytest.mark.asyncio
async def test_kalshi_venue_orders_and_account_calls():
    client = MagicMock()
    for name in ("create_order", "cancel_order", "get_positions", "get_balance", "subscribe_orderbook", "close"):
        setattr(client, name, AsyncMock(return_value={"name": name}))
    venue = KalshiVenue(client, MagicMock(), MagicMock())
    await venue.place_order(OrderRequest("T", "yes", "buy", 0.45, 3, "cid"))
    assert client.create_order.call_args.kwargs == {
        "ticker": "T", "side": "yes", "action": "buy", "count": 3, "yes_price": 45,
        "client_order_id": "cid", "time_in_force": "immediate_or_cancel", "post_only": False,
    }
    await venue.place_order(OrderRequest("T", "YES", "sell", 0.5, 1, "c2", time_in_force="gtc", post_only=True))
    assert client.create_order.call_args.kwargs["time_in_force"] == "good_till_canceled"
    with pytest.raises(ValueError):
        await venue.place_order(OrderRequest("T", "no", "buy", 0.5, 1, "c3"))
    assert await venue.cancel_order("o") == {"name": "cancel_order"}
    assert await venue.get_positions() == {"name": "get_positions"}
    assert await venue.get_balance() == {"name": "get_balance"}
    await venue.subscribe_books(["T"])
    client.subscribe_orderbook.assert_awaited_once_with(["T"])
    callback = Mock()
    venue.on_book_update(callback)
    venue.on_fill(callback)
    client.on_orderbook_update.assert_called_once_with(callback)
    client.on_fill.assert_called_once_with(callback)
    await venue.close()
    client.close.assert_awaited_once()


def test_build_lag_observer_uses_config(tmp_path):
    from config import Config
    from src.polymarket_venue import build_lag_observer

    quote = Mock()
    observer = build_lag_observer(Config, kalshi_quote=quote)
    assert observer.kalshi_quote is quote
    assert observer.min_edge == Config.MIN_EDGE_THRESHOLD
    assert observer.convergence == Config.CONVERGENCE_THRESHOLD_CENTS / 100
    assert observer.catalog.base_url == Config.POLYMARKET_GAMMA_URL
    assert catalog_module.DEFAULT_GAMMA_URL == Config.POLYMARKET_GAMMA_URL
