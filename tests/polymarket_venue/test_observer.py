"""Polymarket observer, venue layer and venue choice."""
import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import config
import main
from src.dashboard.preferences import Preferences
from src.polymarket_venue import catalog as catalog_module, observer as observer_module
from src.polymarket_venue.catalog import PolymarketCatalog, parse_games, parse_start
from src.polymarket_venue.market_stream import PolymarketBooks, PolymarketMarketStream
from src.venues import BookTop, KalshiVenue, net_scalp_edge
from src.venues.disabled import DisabledKalshiClient
from src.venues.fees import FREE, QuadraticFeeModel, polymarket_fee_model
from src.venues.router import VenueRoutingClient
from tests.dashboard.product_helpers import Vault
from tests.main.startup_helpers import _replace_components
from tests.main.orchestration_helpers import _bot
from tests.polymarket_venue.observer_helpers import (
    FEES,
    FakeResponse,
    SOCCER,
    START,
    book,
    make_observer,
    normalized,
    two_way,
    yes_no,
)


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


def records(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


class TestPolymarketObserver:
    """Polymarket Phase 0 (read-only lag observer) and the venue layer."""

    # --------------------------------------------------------------------------- catalog
    def test_parse_games_reads_two_way_and_three_way_shapes(self):
        games = {game.event_id: game for game in parse_games([two_way(), *SOCCER])}
        nba, soccer = games["e1"], games["s1"]
        assert [(o.name, o.asset_id) for o in nba.outcomes] == [("Mavericks", "t-mav"), ("Rockets", "t-hou")]
        assert nba.game_id == 7 and nba.start == START and not any(o.is_draw for o in nba.outcomes)
        assert nba.outcomes[0].seconds_delay == 1 and nba.outcomes[0].fee.rate == 0.05
        assert soccer.neg_risk and any(o.is_draw for o in soccer.outcomes)
        assert [(o.name, o.asset_id, o.is_draw) for o in soccer.outcomes] == [
            ("Pacific FC", "t-pac", False), ("Draw", "t-draw", True), ("Forge FC", "t-for", False)]
        assert [o.name for o in soccer.teams] == ["Pacific FC", "Forge FC"]

    def test_parse_games_skips_untradeable_and_malformed_markets(self):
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
    def test_parse_start_formats(self, value, expected):
        assert parse_start(value) == expected

    @pytest.mark.asyncio
    async def test_catalog_pages_through_gamma_and_refreshes(self):
        pages = iter([{"markets": [two_way()], "next_cursor": "abc"}, {"markets": [two_way("e2")], "next_cursor": None}])

        def gamma(url, params=None):
            if url.endswith("/markets/keyset"):
                return FakeResponse(next(pages))
            if "/tags/slug/" in url:
                return FakeResponse({"id": url.rsplit("/", 1)[1]})
            return FakeResponse([])  # /sports: no leagues

        session = SimpleNamespace(get=Mock(side_effect=gamma), close=AsyncMock())
        catalog = PolymarketCatalog(session=session)
        await catalog.refresh()
        assert {game.event_id for game in catalog.games} == {"e1", "e2"}
        assert catalog.ready.is_set()
        first, second = [call for call in session.get.call_args_list if call.args[0].endswith("/markets/keyset")]
        assert first.kwargs["params"]["sports_market_types"] == "moneyline"
        assert "after_cursor" not in first.kwargs["params"]
        assert second.kwargs["params"]["after_cursor"] == "abc"

    @pytest.mark.asyncio
    async def test_catalog_stops_at_page_cap_and_keeps_catalog_on_failure(self, monkeypatch):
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
    async def test_catalog_builds_its_own_http_session(self):
        catalog = PolymarketCatalog()
        session = catalog._http()
        assert catalog._http() is session
        await catalog.stop()
        assert catalog._session is None

    # --------------------------------------------------------------------------- fees
    def test_polymarket_fee_matches_documented_examples(self):
        model = polymarket_fee_model(FEES)
        assert model.order_fee(0.5, 100) == pytest.approx(1.25)
        assert model.order_fee(0.3, 100) == pytest.approx(1.05)
        assert model.order_fee(0.99, 0.001) == 0  # below 0.00001 USDC rounds to zero
        assert model.order_fee(0.5, 0.0008) == pytest.approx(0.00001)  # smallest fee charged
        assert model.order_fee(0.5, 100, maker=True) == 0
        assert model.order_fee(1.0, 10) == 0 and model.order_fee(0.5, 0) == 0

    def test_fee_model_parsing_and_kalshi_rounding(self):
        assert polymarket_fee_model({"feesEnabled": False}) is FREE
        assert FREE.order_fee(0.5, 10) == 0
        assert polymarket_fee_model({"feesEnabled": True}) is None
        assert polymarket_fee_model({"feeSchedule": {"rate": "x"}}) is None
        assert polymarket_fee_model({"feeSchedule": {"rate": 2}}) is None
        both = polymarket_fee_model({"feeSchedule": {"rate": 0.04, "takerOnly": False}})
        assert both.maker_share == 1.0
        kalshi = QuadraticFeeModel(rate=0.07, rounding="cent_up")
        assert kalshi.order_fee(0.5, 1) == pytest.approx(0.02)  # 0.0175 rounds up to the cent

    def test_net_scalp_edge_mirrors_entry_rule(self):
        top = BookTop(bid=0.47, ask=0.48, ready=True)
        assert net_scalp_edge(0.6, top, fee=lambda price: 0) == pytest.approx(0.11)
        assert net_scalp_edge(0.6, BookTop(bid=None, ask=0.5), fee=lambda price: 0) is None
        assert BookTop(bid=0.4, ask=0.45).spread == pytest.approx(0.05)
        assert BookTop(bid=None, ask=0.45).spread is None
        assert BookTop(bid=0.4, ask=0.45).as_dict()["ask"] == 0.45

    # --------------------------------------------------------------------------- books and stream
    def test_books_apply_snapshot_deltas_and_disconnects(self):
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
    async def test_stream_parses_frames_and_caps_subscriptions(self):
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

    @pytest.mark.asyncio
    async def test_stream_connects_resubscribes_and_reconnects(self, monkeypatch):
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
        assert json.loads(sockets[0].sent[0]) == {"assets_ids": ["a"], "type": "market",
                                                  "custom_feature_enabled": True}
        assert stream.reconnects == 2 and not stream.connected
        assert not stream.books.top("a").ready
        stream._task = None
        await stream.stop()

    @pytest.mark.asyncio
    async def test_stream_pings_and_creates_session(self, monkeypatch):
        sleeps = []

        async def fake_sleep(seconds):
            sleeps.append(seconds)
            if len(sleeps) > 1:
                raise asyncio.CancelledError

        monkeypatch.setattr("src.polymarket_venue.market_stream.asyncio.sleep", fake_sleep)
        ws = SimpleNamespace(send_str=AsyncMock())
        with pytest.raises(asyncio.CancelledError):
            await PolymarketMarketStream()._keepalive(ws)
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

    @pytest.mark.asyncio
    async def test_observer_records_lag_delay_survival_and_kalshi_comparison(self, tmp_path, monkeypatch):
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
    async def test_observer_survives_delay_when_ask_holds_and_handles_zero_delay(self, tmp_path, monkeypatch):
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
    async def test_observer_skips_unmatched_and_limits_capacity(self, tmp_path):
        observer, stream = make_observer(tmp_path, [two_way()], max_active=0)
        observer.on_normalized({}, normalized("Nobody", "Else", event_id="other"))
        observer.on_normalized({}, normalized())
        assert observer.stats["no_match"] == 1 and observer.stats["dropped_capacity"] == 1
        observer.matcher.match = Mock(side_effect=RuntimeError("boom"))
        observer.on_normalized({}, normalized())
        assert observer.stats["observer_errors"] == 1

    @pytest.mark.asyncio
    async def test_observer_observes_each_alert_once(self, tmp_path, monkeypatch):
        monkeypatch.setattr(observer_module, "MAX_REMEMBERED_ALERTS", 2)
        observer, stream = make_observer(tmp_path, [two_way()])
        observer._observe = AsyncMock()

        def alert(alert_id):
            return {"_latency_alert": {"alert_id": alert_id}}

        observer.on_normalized(alert("a1"), normalized())
        observer.on_normalized(alert("a1"), normalized())  # re-processed: e.g. re-evaluated after its match
        assert observer._observe.await_count + len(observer._active) == 1
        assert observer.stats["duplicate_alert"] == 1

        observer.on_normalized(alert("a2"), normalized())
        observer.on_normalized(alert("a3"), normalized())  # evicts a1 from the bounded memory
        observer.on_normalized(alert("a1"), normalized())
        observer.on_normalized({}, normalized())  # no alert id: never de-duplicated
        observer.on_normalized({}, normalized())
        await asyncio.gather(*observer._active)
        assert observer._observe.await_count == 6
        assert list(observer._observed_alerts) == [("a3", "p1"), ("a1", "p1")]

    @pytest.mark.asyncio
    async def test_observer_marks_unready_books_and_interruptions(self, tmp_path, monkeypatch):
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
    async def test_observer_failures_are_contained(self, tmp_path, monkeypatch):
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
    async def test_observer_stop_cancels_active_and_logs_stats(self, tmp_path, monkeypatch):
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

    def test_observer_without_fees_or_kalshi(self, tmp_path):
        observer, _ = make_observer(tmp_path, [two_way(feesEnabled=True, feeSchedule=None)])
        outcome = observer.catalog.games[0].outcomes[0]
        assert observer._poly_fee(outcome) is None
        assert observer._kalshi_sample("p1", "home", 0.5, 0) is None
        observer.kalshi_quote = Mock(return_value=None)
        assert observer._kalshi_sample("p1", "home", 0.5, 0) is None

    # --------------------------------------------------------------------------- Kalshi venue
    def test_kalshi_venue_converts_cents_and_delegates(self):
        books = SimpleNamespace(
            get_best_bid_ask=Mock(return_value=(40, 45)), get_depth=Mock(side_effect=[7, 3]),
            is_ready=Mock(return_value=True), get_age_seconds=Mock(return_value=0.2),
        )
        fees = SimpleNamespace(order_fee=Mock(return_value=0.18))
        venue = KalshiVenue(books, fees)
        top = venue.book_top("T")
        assert top == BookTop(bid=0.40, ask=0.45, bid_size=3, ask_size=7, ready=True, age_seconds=0.2)
        books.get_depth.assert_any_call("T", "no", 55)
        assert venue.order_fee("T", 0.45, 10) == 0.18
        fees.order_fee.assert_called_once_with(10, 45.0, is_maker=False, ticker="T")
        books.get_best_bid_ask.return_value = (None, None)
        assert venue.book_top("T", "no") == BookTop(bid=None, ask=None, ready=True, age_seconds=0.2)

    def test_build_lag_observer_uses_config(self, tmp_path):
        from config import Config
        from src.polymarket_venue import build_lag_observer

        quote = Mock()
        client = SimpleNamespace(stats={})
        observer = build_lag_observer(Config, kalshi_quote=quote, sportsmeld_client=client)
        assert observer.matcher.client is client  # shares the Kalshi pipeline's SportsMeld client
        assert observer.kalshi_quote is quote
        assert observer.min_edge == Config.MIN_EDGE_THRESHOLD
        assert observer.convergence == Config.CONVERGENCE_THRESHOLD_CENTS / 100
        assert observer.catalog.base_url == Config.POLYMARKET_GAMMA_URL
        assert catalog_module.DEFAULT_GAMMA_URL == Config.POLYMARKET_GAMMA_URL


def _variant(**values):
    return type("TestConfig", (config.Config,), values)


KEY_A, KEY_B, WALLET = "0x" + "1" * 64, "0x" + "2" * 64, "0x" + "a" * 40


class TestTradingVenues:
    """Venue choice: Kalshi only, Polymarket only, or both."""

    @pytest.mark.parametrize("requested,expected", [
        (None, "kalshi"), ("", "kalshi"), (" Polymarket ", "polymarket"), ("both", "both"),
    ])
    def test_trading_venues_resolution(self, requested, expected):
        assert config._trading_venues(requested) == expected

    def test_polymarket_only_needs_sportsmeld_but_no_kalshi_credentials(self):
        polymarket_only = _variant(
            TRADING_VENUES="polymarket", KALSHI_TRADING_ENABLED=False, POLYMARKET_TRADING_ENABLED=True,
            OPERATING_MODE="shadow", KALSHI_API_KEY_ID=None, KALSHI_PRIVATE_KEY_PATH_RAW=None,
            SPORTSMELD_API_KEY=None, PINNODDS_API_KEY="real-pinnodds-key",
        )
        errors = polymarket_only.validate()
        assert not any("KALSHI" in e for e in errors), errors
        assert "SPORTSMELD_API_KEY is required" in errors  # SportsMeld matches Polymarket games too
        observer_only = _variant(TRADING_VENUES="kalshi", KALSHI_TRADING_ENABLED=False, POLYMARKET_TRADING_ENABLED=False,
                                 POLYMARKET_OBSERVER_ENABLED=True, OPERATING_MODE="shadow", SPORTSMELD_API_KEY=None)
        assert "SPORTSMELD_API_KEY is required" in observer_only.validate()
        replay = _variant(TRADING_VENUES="polymarket", KALSHI_TRADING_ENABLED=False, POLYMARKET_TRADING_ENABLED=True,
                          OPERATING_MODE="replay", SPORTSMELD_API_KEY=None)
        assert "SPORTSMELD_API_KEY is required" not in replay.validate()
        kalshi = _variant(TRADING_VENUES="kalshi", KALSHI_TRADING_ENABLED=True, OPERATING_MODE="shadow",
                          KALSHI_API_KEY_ID=None, SPORTSMELD_API_KEY=None)
        assert {"KALSHI_API_KEY_ID is required", "SPORTSMELD_API_KEY is required"} <= set(kalshi.validate())
        assert "TRADING_VENUES must be kalshi, polymarket, or both" in _variant(TRADING_VENUES="betfair").validate()

    def test_print_config_names_the_venues(self, capsys):
        _variant(TRADING_VENUES="both").print_config()
        assert "Trading Venues: both" in capsys.readouterr().out

    def test_polymarket_only_bot_uses_a_disabled_kalshi_client(self, monkeypatch):
        instances = _replace_components(monkeypatch)
        monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
        monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
        monkeypatch.setattr(main.Config, "OPERATING_MODE", "shadow")
        monkeypatch.setattr(main.Config, "KALSHI_TRADING_ENABLED", False)
        monkeypatch.setattr(main.Config, "POLYMARKET_TRADING_ENABLED", True)
        bot = main.LatencyBot()
        assert isinstance(bot.kalshi_client, DisabledKalshiClient)
        main.KalshiAsyncClient.assert_not_called()
        client = main.TradeExecutor.call_args.kwargs["kalshi_client"]
        client = getattr(client, "_real", client)  # shadow paper trading wraps the routing client
        assert isinstance(client, VenueRoutingClient) and client.kalshi is bot.kalshi_client
        assert instances["MarketMappingPipeline"] is bot.mapping_pipeline

    @pytest.mark.asyncio
    async def test_polymarket_only_alerts_skip_kalshi_mapping(self, monkeypatch):
        monkeypatch.setattr(main.Config, "KALSHI_TRADING_ENABLED", False)
        bot = _bot()
        bot.polymarket = object()
        bot._normalized_events = main.OrderedDict()
        bot.polymarket_observer = None
        bot.mapping_pipeline.normalizer = SimpleNamespace(normalize=AsyncMock(side_effect=[{"event_id": "ev"}, None]))
        bot._evaluate_polymarket_only = AsyncMock()
        await bot.handle_odds_update({"id": "ev", "home": "A", "away": "B"})
        await bot.handle_odds_update({"id": "ev2", "home": "A", "away": "B"})
        bot.mapping_pipeline.process.assert_not_awaited()
        bot.kill_switch.record_unmapped_event.assert_not_called()
        assert list(bot._normalized_events) == ["ev"]
        assert bot._evaluate_polymarket_only.await_count == 2

    @pytest.mark.asyncio
    async def test_polymarket_only_run_skips_kalshi_market_loading(self, monkeypatch):
        monkeypatch.setattr(main.Config, "KALSHI_TRADING_ENABLED", False)
        monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "standby")
        bot = _bot()
        # Standby stays alive until shutdown is requested (covered by
        # test_a_standby_opens_no_drop_stream_and_spends_no_rest_budget); this
        # test exercises startup and cleanup, not that wait.
        bot._wait_for_shutdown = AsyncMock()
        bot.load_kalshi_markets = AsyncMock()
        for loop in ("_cache_cleanup_loop", "_stats_logging_loop", "_kill_switch_loop",
                     "_restore_exit_monitor_state"):
            setattr(bot, loop, AsyncMock())
        await bot.run()
        await asyncio.sleep(0)
        bot.load_kalshi_markets.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_disabled_kalshi_client_is_an_idle_empty_account(self):
        client = DisabledKalshiClient("books")
        assert client.orderbook_manager == "books" and client.connected and client.stream_ws.websocket
        client.on_fill(print)
        client.stream_ws.on_disconnect(print)
        await client.subscribe_orderbook(["KX"])
        await client.connect()
        await client.close()
        client.block_new_entries()
        with pytest.raises(AttributeError):
            client.nonexistent
        assert client.get_rate_limit_stats() == {}
        await client.market_cache.cleanup()
        assert client.market_cache.get_stats() == {}
        assert (await client.get_markets())["markets"] == []
        assert (await client.get_exchange_status())["trading_active"] is True
        assert (await client.get_exchange_schedule())["schedule"]["maintenance_windows"] == []
        assert (await client.get_positions())["positions"] == []
        assert (await client.get_orders(status="open"))["orders"] == []
        assert (await client.get_fills(limit=5))["fills"] == []
        assert await client.get_balance() == {"balance": 0, "portfolio_value": 0}
        assert "as_of_time" in await client.get_user_data_timestamp()
        assert (await client.get_queue_positions(market_tickers=[]))["queue_positions"] == []
        assert (await client.cancel_all_resting_orders())["failed"] == []
        assert (await client.create_order("KX", "yes"))["not_submitted"] is True
        assert (await client.queue_order({}))["not_submitted"] is True
        assert (await client.get_order("o"))["order"]["status"] == "unknown"
        with pytest.raises(RuntimeError):
            await client.cancel_order("o")

    def test_dashboard_venue_setting(self, tmp_path, monkeypatch):
        store = Preferences(tmp_path / "settings.json", vault=Vault())
        monkeypatch.delenv("TRADING_VENUES", raising=False)
        # The old on/off switch is not read: unset means Kalshi.
        monkeypatch.setenv("POLYMARKET_TRADING_ENABLED", "true")
        assert store.public()["values"]["TRADING_VENUES"] == "kalshi"
        saved = store.save({"TRADING_VENUES": "polymarket"}, "")
        assert store.public()["values"]["TRADING_VENUES"] == "polymarket"
        with pytest.raises(ValueError):
            store.save({"TRADING_VENUES": "betfair"}, saved["revision"])

    def test_polymarket_api_credentials_must_be_complete(self):
        def errors(**creds):
            values = dict(POLYMARKET_TRADING_ENABLED=True, OPERATING_MODE="shadow", POLYMARKET_API_KEY=None,
                          POLYMARKET_API_SECRET=None, POLYMARKET_API_PASSPHRASE=None)
            return _variant(**{**values, **creds})._validate_polymarket_trading()

        assert errors() == []
        assert errors(POLYMARKET_API_KEY="k", POLYMARKET_API_SECRET="s", POLYMARKET_API_PASSPHRASE="p") == []
        assert any("together" in e for e in errors(POLYMARKET_API_KEY="k"))

    @pytest.mark.asyncio
    async def test_gateway_passes_existing_api_credentials_to_the_sdk(self, monkeypatch):
        import polymarket
        from src.polymarket_venue.gateway import SdkPolymarketGateway

        created = {}

        class Client:
            @classmethod
            async def create(cls, **kwargs):
                created.update(kwargs)
                return cls()

        class Creds:
            def __init__(self, **kwargs):
                self.values = kwargs

        monkeypatch.setattr(polymarket, "AsyncSecureClient", Client)
        monkeypatch.setattr(polymarket, "ApiKeyCreds", Creds)
        gateway = SdkPolymarketGateway(private_key="0xkey", api_credentials={"key": "k", "secret": "s", "passphrase": "p"})
        await gateway.start()
        assert created["credentials"].values == {"key": "k", "secret": "s", "passphrase": "p"}
        assert gateway._private_key == "" and gateway._api_credentials is None
        created.clear()
        await SdkPolymarketGateway(private_key="0xkey").start()
        assert "credentials" not in created and created["private_key"] == "0xkey"

    def test_live_venue_builds_gateway_with_api_credentials(self):
        from src.polymarket_venue import venue as venue_module

        config = SimpleNamespace(
            POLYMARKET_GAMMA_URL="https://gamma.example", POLYMARKET_CATALOG_REFRESH_SECONDS=900,
            POLYMARKET_MARKET_WS_URL="wss://ws.example", SPORTSMELD_API_KEY="sm-key", SPORTSMELD_BASE_URL="https://sportsmeld.example", SPORTSMELD_REQUESTS_PER_SECOND=3, SPORTSMELD_TIMEOUT_SECONDS=10, SPORTSMELD_MAX_EVENTS_PER_SOURCE=50, SPORTSMELD_BATCH_INTERVAL_SECONDS=1,
            POLYMARKET_MAX_GAME_HOURS=5, POLYMARKET_MIN_DAILY_VOLUME_USD=1000, MIN_DAILY_VOLUME=10,
            SUBMISSIONS_ENABLED=True, POLYMARKET_PRIVATE_KEY="0x" + "1" * 64, POLYMARKET_WALLET_ADDRESS=None,
            POLYMARKET_API_KEY="k", POLYMARKET_API_SECRET="s", POLYMARKET_API_PASSPHRASE="p",
            POLYMARKET_FILL_CONFIRMATION="CONFIRMED", POLYMARKET_SETTLE_GRACE_SECONDS=30,
            POLYMARKET_SETTLEMENT_ALERT_SECONDS=120,
        )
        venue = venue_module.build_polymarket_venue(config, kalshi_index=SimpleNamespace(), kalshi_books=SimpleNamespace())
        assert venue.trading.gateway._api_credentials == {"key": "k", "secret": "s", "passphrase": "p"}

    @pytest.mark.parametrize("private,session,wallet,expected", [
        (KEY_A, None, None, []),
        (None, KEY_B, WALLET, []),
        (KEY_A, KEY_B, WALLET, []),
        (None, None, None, ["needs POLYMARKET_PRIVATE_KEY or POLYMARKET_SESSION_KEY"]),
        (None, KEY_B, None, ["needs POLYMARKET_WALLET_ADDRESS"]),
        ("your-key", None, None, ["POLYMARKET_PRIVATE_KEY still contains an example placeholder"]),
        (None, "replace-me", WALLET, ["POLYMARKET_SESSION_KEY still contains an example placeholder"]),
    ])
    def test_live_polymarket_accepts_either_key(self, private, session, wallet, expected):
        errors = _variant(
            POLYMARKET_TRADING_ENABLED=True, OPERATING_MODE="live", POLYMARKET_PRIVATE_KEY=private,
            POLYMARKET_SESSION_KEY=session, POLYMARKET_WALLET_ADDRESS=wallet,
            POLYMARKET_API_KEY=None, POLYMARKET_API_SECRET=None, POLYMARKET_API_PASSPHRASE=None,
        )._validate_polymarket_trading()
        assert len(errors) == len(expected)
        assert all(any(part in error for error in errors) for part in expected)

    @pytest.mark.parametrize("private,session,shown", [
        (KEY_A, None, "signing with wallet private key"), (KEY_A, KEY_B, "signing with session key"),
        (None, None, "Polymarket Trading: on\n"),
    ])
    def test_print_config_names_the_signing_key(self, capsys, private, session, shown):
        _variant(POLYMARKET_TRADING_ENABLED=True, POLYMARKET_PRIVATE_KEY=private,
                 POLYMARKET_SESSION_KEY=session).print_config()
        output = capsys.readouterr().out
        assert shown in output and KEY_A not in output and KEY_B not in output

    @pytest.mark.parametrize("private,session,expected", [
        # Either key trades for the saved wallet (a legacy Proxy/Safe wallet for the private key).
        (KEY_A, None, (KEY_A, "wallet private key", WALLET)),
        (KEY_A, KEY_B, (KEY_B, "session key", WALLET)),
        (None, KEY_B, (KEY_B, "session key", WALLET)),
    ])
    def test_signing_key_prefers_the_session_key(self, private, session, expected):
        from src.polymarket_venue.venue import signing_key

        config = SimpleNamespace(POLYMARKET_PRIVATE_KEY=private, POLYMARKET_SESSION_KEY=session,
                                 POLYMARKET_WALLET_ADDRESS=WALLET)
        assert signing_key(config) == expected
        # Settings without a session key field; no saved wallet means the key's own Deposit Wallet.
        legacy = SimpleNamespace(POLYMARKET_PRIVATE_KEY=KEY_A, POLYMARKET_WALLET_ADDRESS=None)
        assert signing_key(legacy) == (KEY_A, "wallet private key", None)

    @pytest.mark.asyncio
    async def test_connection_probe_with_a_session_key(self):
        from src.dashboard import product
        from tests.dashboard.queries_helpers import Client, Gateway

        allowed = Client({"blocked": False, "country": "IN"})
        no_wallet = await product.polymarket_probe({"POLYMARKET_SESSION_KEY": KEY_B}, allowed,
                                                   lambda **kw: Gateway(**kw))
        assert not no_wallet["ok"] and "Deposit Wallet address" in no_wallet["message"]
        seen = {}

        def factory(**kwargs):
            seen.update(kwargs)
            return Gateway(**kwargs)

        ok = await product.polymarket_probe(
            {"POLYMARKET_SESSION_KEY": KEY_B, "POLYMARKET_PRIVATE_KEY": KEY_A, "POLYMARKET_WALLET_ADDRESS": WALLET},
            allowed, factory)
        assert ok["ok"] and seen == {"private_key": KEY_B, "wallet": WALLET}

    @pytest.mark.asyncio
    async def test_private_key_probe_tests_the_saved_wallet(self):
        from src.dashboard import product
        from tests.dashboard.queries_helpers import Client, Gateway

        seen = {}

        def factory(**kwargs):
            seen.update(kwargs)
            return Gateway(**kwargs)

        result = await product.polymarket_probe(
            {"POLYMARKET_PRIVATE_KEY": KEY_A, "POLYMARKET_WALLET_ADDRESS": WALLET},
            Client({"blocked": False, "country": "IN"}), factory)
        assert result["ok"] and seen == {"private_key": KEY_A, "wallet": WALLET}
        seen.clear()
        result = await product.polymarket_probe(
            {"POLYMARKET_PRIVATE_KEY": KEY_A, "POLYMARKET_WALLET_ADDRESS": ""},
            Client({"blocked": False, "country": "IN"}), factory)
        assert result["ok"] and seen == {"private_key": KEY_A, "wallet": None}  # its own Deposit Wallet

    def test_live_gateway_trades_for_the_saved_wallet_with_either_key(self):
        from src.polymarket_venue import venue as venue_module

        config = SimpleNamespace(
            POLYMARKET_GAMMA_URL="https://gamma.example", POLYMARKET_CATALOG_REFRESH_SECONDS=900,
            POLYMARKET_MARKET_WS_URL="wss://ws.example", SPORTSMELD_API_KEY="sm-key", SPORTSMELD_BASE_URL="https://sportsmeld.example", SPORTSMELD_REQUESTS_PER_SECOND=3, SPORTSMELD_TIMEOUT_SECONDS=10, SPORTSMELD_MAX_EVENTS_PER_SOURCE=50, SPORTSMELD_BATCH_INTERVAL_SECONDS=1,
            POLYMARKET_MAX_GAME_HOURS=5, POLYMARKET_MIN_DAILY_VOLUME_USD=1000, MIN_DAILY_VOLUME=10,
            SUBMISSIONS_ENABLED=True, POLYMARKET_PRIVATE_KEY=KEY_A, POLYMARKET_SESSION_KEY=None,
            POLYMARKET_WALLET_ADDRESS=WALLET, POLYMARKET_API_KEY=None, POLYMARKET_API_SECRET=None,
            POLYMARKET_API_PASSPHRASE=None, POLYMARKET_FILL_CONFIRMATION="CONFIRMED",
            POLYMARKET_SETTLE_GRACE_SECONDS=30, POLYMARKET_SETTLEMENT_ALERT_SECONDS=120,
        )
        gateway = venue_module.build_polymarket_venue(
            config, kalshi_index=SimpleNamespace(), kalshi_books=SimpleNamespace()).trading.gateway
        assert gateway._wallet == WALLET  # e.g. a legacy Proxy or Safe wallet
        config.POLYMARKET_WALLET_ADDRESS = None
        gateway = venue_module.build_polymarket_venue(
            config, kalshi_index=SimpleNamespace(), kalshi_books=SimpleNamespace()).trading.gateway
        assert gateway._wallet is None  # the key's own Deposit Wallet
        config.POLYMARKET_WALLET_ADDRESS = WALLET
        config.POLYMARKET_SESSION_KEY = KEY_B
        gateway = venue_module.build_polymarket_venue(
            config, kalshi_index=SimpleNamespace(), kalshi_books=SimpleNamespace()).trading.gateway
        assert gateway._wallet == WALLET
