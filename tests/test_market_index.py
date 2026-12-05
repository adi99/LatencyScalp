"""Tests for the Kalshi market index that feeds SportsMeld matching."""

import asyncio
from datetime import datetime, timedelta, timezone

import pytest

import src.matching.market_index as market_index_module
from src.matching.market_index import (
    EXPECTED_GAME_DURATION,
    KalshiFixture,
    KalshiMarketIndex,
    StaleCloseTimeError,
)
from src.matching.ticker_utils import (
    extract_ticker_suffix,
    parse_event_start_time_et,
    parse_game_date_from_event_ticker,
)
from src.matching.market_index import parse_contract_count
from src.utils.timestamps import parse_timestamp
from tests.sportsmeld_fakes import build_index, epl_game, market, mlb_game


class TestTickerUtils:
    def test_parse_game_date_from_event_ticker(self):
        assert parse_game_date_from_event_ticker("KXNBAGAME-26MAY11GSWLAL") == "2026-05-11"
        assert parse_game_date_from_event_ticker("KXMLBGAME-26JUL041840NYYBOS") == "2026-07-04"

    @pytest.mark.parametrize("ticker", ["KXNBA", "KXNBA-26MAY", "KXNBA-26XXX11AB", "KXNBA-XXMAY11AB",
                                        "KXNBA-26FEB30AB", ""])
    def test_parse_game_date_rejects_malformed_tickers(self, ticker):
        assert parse_game_date_from_event_ticker(ticker) is None

    def test_parse_event_start_time_et(self):
        start = parse_event_start_time_et("KXMLBGAME-26SEP302200CHCSD")
        assert (start.year, start.month, start.day, start.hour, start.minute) == (2026, 9, 30, 22, 0)
        assert start.utcoffset() == timedelta(hours=-4)

    @pytest.mark.parametrize("ticker", ["KXNBAGAME-26MAY11GSWLAL", "KXNBA", "KXMLB-26FEB302200AB",
                                        "KXMLB-26MAY112599AB"])
    def test_parse_event_start_time_is_none_without_a_valid_time(self, ticker):
        assert parse_event_start_time_et(ticker) is None

    @pytest.mark.parametrize("ticker,suffix", [
        ("KXNBAGAME-26MAY11GSWMEM-GSW", "GSW"),
        ("KXEPLGAME-26OCT12COVNEW-TIE", "TIE"),
        ("KXNBAGAME-26MAY11GSWMEM", None),
        ("KXNBAGAME-26MAY11GSWMEM-", None),
        ("KXNBAGAME-26MAY11GSWMEM-G$W", None),
        ("", None),
    ])
    def test_extract_ticker_suffix(self, ticker, suffix):
        assert extract_ticker_suffix(ticker) == suffix


class TestParsing:
    def test_timestamps_are_read_from_strings_and_datetimes_alike(self):
        expected = datetime(2026, 10, 4, 2, 0, tzinfo=timezone.utc)
        assert parse_timestamp("2026-10-04T02:00:00Z") == expected
        assert parse_timestamp("2026-10-04T02:00:00+00:00") == expected
        assert parse_timestamp(expected) == expected
        # An offset is honoured and normalised to UTC.
        assert parse_timestamp("2026-10-03T22:00:00-04:00") == expected

    def test_naive_timestamps_are_read_as_utc(self):
        assert parse_timestamp("2026-10-04T02:00:00") == datetime(2026, 10, 4, 2, 0, tzinfo=timezone.utc)
        assert parse_timestamp(datetime(2026, 10, 4, 2, 0)) == datetime(2026, 10, 4, 2, 0, tzinfo=timezone.utc)

    @pytest.mark.parametrize("value", ["", "not-a-time", None, 12345, {}])
    def test_unusable_timestamps_raise_value_error(self, value):
        with pytest.raises(ValueError):
            parse_timestamp(value)

    @pytest.mark.parametrize("value,count", [
        ("436108.23", 436108.23), ("0.00", 0.0), (12, 12.0), (7.5, 7.5),
        (None, 0.0), ("", 0.0), ("abc", 0.0), ("-5.00", 0.0), ("nan", 0.0), ("inf", 0.0), ([], 0.0),
    ])
    def test_contract_counts_fail_to_zero_rather_than_to_liquid(self, value, count):
        assert parse_contract_count(value) == count


class TestVolume:
    def test_volume_is_stored_in_contracts_from_volume_24h_fp(self):
        index = build_index({"KXMLBGAME": mlb_game()})
        meta = index.get_market_metadata("KXMLBGAME-26SEP302200CHCSD-SD")
        assert meta["volume_24h"] == 436108.23

    def test_missing_or_malformed_volume_is_stored_as_zero(self):
        markets = mlb_game()
        markets[0].pop("volume_24h_fp", None)
        markets[1]["volume_24h_fp"] = "garbage"
        index = build_index({"KXMLBGAME": markets})
        assert index.get_market_metadata("KXMLBGAME-26SEP302200CHCSD-CHC")["volume_24h"] == 0.0
        assert index.get_market_metadata("KXMLBGAME-26SEP302200CHCSD-SD")["volume_24h"] == 0.0

    def test_indexed_volume_reaches_the_liquidity_filter_as_contracts(self):
        from src.utils.liquidity_filter import LiquidityFilter

        busy = build_index({"KXMLBGAME": mlb_game(volume="436108.23")}).get_market_metadata(
            "KXMLBGAME-26SEP302200CHCSD-SD"
        )
        quiet = build_index({"KXEPLGAME": epl_game(volume="70.00")}).get_market_metadata(
            "KXEPLGAME-26OCT12COVNEW-NEW"
        )
        book = {"yes": [
            {"price": 50, "type": "bid", "size": 500},
            {"price": 51, "type": "ask", "size": 500},
        ]}
        liquidity = LiquidityFilter(min_daily_volume=10000, min_orderbook_depth=50,
                                    min_spread_levels=1, max_bid_ask_spread=0.05)

        busy_result = liquidity.check_liquidity({"ticker": "A", "volume_24h": busy["volume_24h"]}, book)
        quiet_result = liquidity.check_liquidity({"ticker": "B", "volume_24h": quiet["volume_24h"]}, book)

        assert busy_result.is_liquid, busy_result.rejection_reason
        assert not quiet_result.is_liquid
        assert "Low volume" in quiet_result.rejection_reason
        assert "contracts" in quiet_result.rejection_reason


class TestRealSdkObjects:
    """The Kalshi SDK returns datetimes, not ISO strings; the index must read both."""

    @staticmethod
    def _sdk_markets(rows):
        response_module = pytest.importorskip("kalshi_python_async.models.get_markets_response")
        from src.kalshi.async_client import KalshiAsyncClient

        full = []
        for row in rows:
            full.append({
                "market_type": "binary", "no_sub_title": "x", "created_time": "2026-09-28T01:45:53Z",
                "updated_time": "2026-09-28T01:55:00Z", "open_time": "2026-09-28T01:55:00Z",
                "latest_expiration_time": "2026-10-04T02:00:00Z", "expiration_time": "2026-10-04T02:00:00Z",
                "settlement_timer_seconds": 120, "can_close_early": True, "rules_primary": "x",
                "rules_secondary": "y", "expiration_value": "", "result": "",
                "early_close_condition": "x", "strike_type": "structured",
                "price_level_structure": "linear_cent", "price_ranges": [],
                "notional_value_dollars": "1.0000", "last_price_dollars": "0.5000",
                "previous_price_dollars": "0.5000", "previous_yes_bid_dollars": "0.5000",
                "previous_yes_ask_dollars": "0.5000", "yes_bid_dollars": "0.5000",
                "yes_ask_dollars": "0.5000", "no_bid_dollars": "0.5000", "no_ask_dollars": "0.5000",
                "yes_bid_size_fp": "1.00", "yes_ask_size_fp": "1.00", "liquidity_dollars": "0.0000",
                "open_interest_fp": "1.00", "volume_fp": "1.00", "exchange_index": 0,
                **row,
            })
        response = response_module.GetMarketsResponse.from_dict({"markets": full, "cursor": ""})
        return KalshiAsyncClient._extract_list_payload(response, "markets", "market")

    def test_sdk_markets_carry_datetimes_that_the_index_accepts(self):
        markets = self._sdk_markets(mlb_game())
        assert isinstance(markets[0]["close_time"], datetime)  # the trap this guards against

        index = KalshiMarketIndex(kalshi_client=object())
        from collections import defaultdict
        events, metadata = defaultdict(list), {}
        processed = index._process_markets(markets, "KXMLBGAME", events, metadata)

        assert processed == 2
        assert metadata["KXMLBGAME-26SEP302200CHCSD-SD"]["volume_24h"] == 436108.23
        assert metadata["KXMLBGAME-26SEP302200CHCSD-SD"]["outcome_name"] == "San Diego"
        fixtures = index._build_fixtures(events, metadata)
        assert len(fixtures[("baseball", "2026-09-30")]) == 1

    def test_expected_expiration_datetime_gives_a_start_time(self):
        markets = self._sdk_markets(mlb_game("KXMLBGAME-NODATE"))
        start, exact = KalshiMarketIndex._estimate_start_time(
            "KXMLBGAME-NODATE", markets[0]["expected_expiration_time"]
        )
        assert not exact
        assert start == datetime(2026, 10, 1, 2, 0, tzinfo=timezone.utc)

    @pytest.mark.asyncio
    async def test_close_time_refresh_accepts_sdk_datetimes(self):
        [sdk_market] = self._sdk_markets(mlb_game()[:1])

        class Client:
            async def get_market(self, ticker):
                return sdk_market

        index = build_index({"KXMLBGAME": mlb_game()})
        index.client = Client()
        assert await index.refresh_close_times(["KXMLBGAME-26SEP302200CHCSD-CHC"]) == 1
        refreshed = index.market_metadata["KXMLBGAME-26SEP302200CHCSD-CHC"]["close_time_utc"]
        assert refreshed == datetime(2026, 10, 4, 2, 0, tzinfo=timezone.utc)


class TestVolumeRefresh:
    @pytest.fixture(autouse=True)
    def _only_mlb_series(self, monkeypatch):
        monkeypatch.setattr(market_index_module, "SUPPORTED_SERIES", ["KXMLBGAME"])

    @staticmethod
    def _index(responses):
        class Client:
            def __init__(self):
                self.calls = 0

            async def get_markets(self, **kwargs):
                response = responses[min(self.calls, len(responses) - 1)]
                self.calls += 1
                if isinstance(response, Exception):
                    raise response
                return response

        index = build_index({"KXMLBGAME": mlb_game(volume="10.00")})
        index.client = Client()
        return index

    @pytest.mark.asyncio
    async def test_refresh_updates_volume_in_place_without_rebuilding(self):
        index = self._index([{"markets": mlb_game(volume="55000.50"), "cursor": None}])
        before = dict(index.market_metadata["KXMLBGAME-26SEP302200CHCSD-SD"])

        updated = await index.refresh_volumes()

        after = index.market_metadata["KXMLBGAME-26SEP302200CHCSD-SD"]
        assert updated == 2
        assert after["volume_24h"] == 55000.50
        assert {k: v for k, v in after.items() if k != "volume_24h"} == {
            k: v for k, v in before.items() if k != "volume_24h"
        }
        assert index.metrics["total_builds"] == 0

    @pytest.mark.asyncio
    async def test_refresh_leaves_build_metrics_alone(self):
        index = self._index([{"markets": mlb_game(), "cursor": "more"}, {"markets": mlb_game(), "cursor": None}])
        index.metrics["pagination_stats"]["total_pages_fetched"] = 7

        for _ in range(3):
            await index.refresh_volumes()

        assert index.metrics["pagination_stats"]["total_pages_fetched"] == 7
        assert index.metrics["pagination_stats"]["series_with_pagination"] == []

    @pytest.mark.asyncio
    async def test_markets_not_in_the_index_are_ignored(self):
        stranger = mlb_game("KXMLBGAME-26OCT012000BOSNYY", "BOS", "NYY", ("Boston", "New York Y"), volume="999.00")
        index = self._index([{"markets": stranger, "cursor": None}])

        assert await index.refresh_volumes() == 0
        assert "KXMLBGAME-26OCT012000BOSNYY-BOS" not in index.market_metadata

    @pytest.mark.asyncio
    async def test_a_failing_series_keeps_its_previous_volumes(self):
        index = self._index([RuntimeError("kalshi down")])

        assert await index.refresh_volumes() == 0
        assert index.market_metadata["KXMLBGAME-26SEP302200CHCSD-SD"]["volume_24h"] == 10.0

    @pytest.mark.asyncio
    async def test_a_vanished_volume_field_zeroes_the_market_rather_than_keeping_it_liquid(self):
        index = self._index([{"markets": mlb_game(volume=None), "cursor": None}])
        await index.refresh_volumes()
        assert index.market_metadata["KXMLBGAME-26SEP302200CHCSD-SD"]["volume_24h"] == 0.0

    @pytest.mark.asyncio
    async def test_refresh_is_skipped_during_an_index_rebuild(self):
        index = self._index([{"markets": mlb_game(volume="55000.50"), "cursor": None}])
        index.refresh_in_progress = True

        assert await index.refresh_volumes() == 0
        assert index.client.calls == 0


class TestFixtures:
    def test_two_way_game_becomes_one_fixture_with_named_outcomes(self):
        index = build_index({"KXMLBGAME": mlb_game()})

        [fixture] = index.get_fixtures("baseball", "2026-09-30")

        assert fixture.event_ticker == "KXMLBGAME-26SEP302200CHCSD"
        assert fixture.sport == "baseball"
        assert fixture.outcome_names == ("Chicago C", "San Diego")
        assert fixture.outcomes == (
            ("Chicago C", "KXMLBGAME-26SEP302200CHCSD-CHC"),
            ("San Diego", "KXMLBGAME-26SEP302200CHCSD-SD"),
        )
        assert fixture.tie_ticker is None
        # HHMM in the event ticker makes the start exact: 22:00 EDT is 02:00 UTC.
        assert fixture.start_time_exact
        assert fixture.start_time_utc == datetime(2026, 10, 1, 2, 0, tzinfo=timezone.utc)

    def test_three_way_game_keeps_its_tie_market_apart_from_the_participants(self):
        index = build_index({"KXEPLGAME": epl_game()})

        [fixture] = index.get_fixtures("soccer", "2026-10-12")

        assert set(fixture.outcome_names) == {"Newcastle", "Coventry"}
        assert fixture.tie_ticker == "KXEPLGAME-26OCT12COVNEW-TIE"
        # No HHMM in the ticker: start is expected end minus the assumed duration.
        assert not fixture.start_time_exact
        assert fixture.start_time_utc == datetime(2026, 10, 12, 22, 0, tzinfo=timezone.utc) - EXPECTED_GAME_DURATION

    def test_tie_is_recognised_by_ticker_suffix_when_the_name_is_odd(self):
        event = "KXEPLGAME-26OCT12COVNEW"
        markets = epl_game(event)
        markets[0]["yes_sub_title"] = "Result: Level"
        index = build_index({"KXEPLGAME": markets})

        assert index.get_fixtures("soccer", "2026-10-12")[0].tie_ticker == f"{event}-TIE"

    def test_fixtures_are_keyed_by_sport_and_date(self):
        index = build_index({
            "KXMLBGAME": mlb_game() + mlb_game("KXMLBGAME-26OCT012000BOSNYY", "BOS", "NYY",
                                               ("Boston", "New York Y")),
        })

        assert len(index.get_fixtures("baseball", "2026-09-30")) == 1
        assert len(index.get_fixtures("baseball", "2026-10-01")) == 1
        assert index.get_fixtures("baseball", "2026-10-02") == []
        assert index.get_fixtures("soccer", "2026-09-30") == []

    def test_get_fixtures_returns_a_snapshot(self):
        index = build_index({"KXMLBGAME": mlb_game()})
        index.get_fixtures("baseball", "2026-09-30").clear()
        assert len(index.get_fixtures("baseball", "2026-09-30")) == 1

    @pytest.mark.parametrize("series", ["KXMLBSPREAD", "KXMLBTOTAL", "KXMLBPLAYER", "KXNFLCHAMP"])
    def test_series_other_than_game_winners_never_become_fixtures(self, series):
        index = build_index({series: mlb_game()})
        assert index.fixtures == {}
        assert len(index.market_metadata) == 2  # still indexed for metadata

    def test_event_with_three_participants_is_left_out(self):
        markets = mlb_game() + [market("KXMLBGAME-26SEP302200CHCSD-X", "KXMLBGAME-26SEP302200CHCSD", "Third")]
        assert build_index({"KXMLBGAME": markets}).fixtures == {}

    def test_event_with_one_participant_is_left_out(self):
        assert build_index({"KXMLBGAME": mlb_game()[:1]}).fixtures == {}

    def test_event_with_two_tie_markets_is_left_out(self):
        markets = epl_game() + [market("KXEPLGAME-26OCT12COVNEW-DRAW", "KXEPLGAME-26OCT12COVNEW", "Draw")]
        assert build_index({"KXEPLGAME": markets}).fixtures == {}

    def test_event_with_identical_or_blank_outcome_names_is_left_out(self):
        same = mlb_game(names=("San Diego", "san diego"))
        blank = mlb_game(names=("Chicago C", ""))
        assert build_index({"KXMLBGAME": same}).fixtures == {}
        assert build_index({"KXMLBGAME": blank}).fixtures == {}

    def test_start_time_falls_back_when_the_ticker_has_no_date(self):
        markets = mlb_game("KXMLBGAME-NODATE")
        index = build_index({"KXMLBGAME": markets})
        meta = index.get_market_metadata("KXMLBGAME-NODATE-CHC")
        # 05:00Z minus 3h is 02:00Z, which is 22:00 the previous day in ET.
        assert meta["game_date_et"] == "2026-09-30"

    def test_start_time_falls_back_to_close_time_without_any_other_source(self):
        markets = mlb_game("KXMLBGAME-NODATE", expected_expiration=None)
        meta = build_index({"KXMLBGAME": markets}).get_market_metadata("KXMLBGAME-NODATE-CHC")
        assert meta["start_time_utc"] is None
        assert meta["game_date_et"] == "2026-10-03"

    @pytest.mark.parametrize("value", ["garbage", "", None])
    def test_unusable_expected_expiration_yields_no_start_time(self, value):
        result = KalshiMarketIndex._estimate_start_time("KXMLBGAME-NODATE", value)
        assert result == (None, False)

    def test_naive_expected_expiration_is_read_as_utc(self):
        start, exact = KalshiMarketIndex._estimate_start_time("KXMLBGAME-NODATE", "2026-10-01T05:00:00")
        assert start == datetime(2026, 10, 1, 2, 0, tzinfo=timezone.utc)
        assert not exact

    def test_market_with_invalid_close_time_is_skipped(self):
        markets = mlb_game()
        markets[0]["close_time"] = "not-a-time"
        index = build_index({"KXMLBGAME": markets})
        assert list(index.market_metadata) == ["KXMLBGAME-26SEP302200CHCSD-SD"]

    def test_market_missing_a_field_is_skipped(self):
        markets = mlb_game()
        del markets[0]["event_ticker"]
        index = build_index({"KXMLBGAME": markets})
        assert list(index.market_metadata) == ["KXMLBGAME-26SEP302200CHCSD-SD"]

    def test_stats_report_fixtures_and_events(self):
        index = build_index({"KXMLBGAME": mlb_game(), "KXEPLGAME": epl_game()})
        stats = index.get_stats()
        assert stats["fixtures"] == 2
        assert stats["events"] == 2
        assert stats["total_markets"] == 5
        assert "composite_keys" not in stats

    def test_market_metadata_exposes_outcome_and_start(self):
        index = build_index({"KXMLBGAME": mlb_game()})
        meta = index.get_market_metadata("KXMLBGAME-26SEP302200CHCSD-SD")
        assert meta["outcome_name"] == "San Diego"
        assert meta["series_ticker"] == "KXMLBGAME"
        assert index.get_market_metadata("missing") is None
        assert index.event_lookup["KXMLBGAME-26SEP302200CHCSD"] == [
            "KXMLBGAME-26SEP302200CHCSD-CHC", "KXMLBGAME-26SEP302200CHCSD-SD",
        ]

    def test_fixture_is_hashable_and_immutable(self):
        fixture = build_index({"KXMLBGAME": mlb_game()}).get_fixtures("baseball", "2026-09-30")[0]
        assert isinstance(fixture, KalshiFixture)
        with pytest.raises(Exception):
            fixture.sport = "soccer"


class TestKalshiMarketIndexRefreshSafety:
    """Ensure index rebuilds do not expose empty lookups to concurrent readers."""

    @pytest.fixture(autouse=True)
    def _only_mlb_series(self, monkeypatch):
        monkeypatch.setattr(market_index_module, "SUPPORTED_SERIES", ["KXMLBGAME"])

    class FakeClient:
        def __init__(self, responses):
            self.responses = responses
            self.calls = 0

        async def get_markets(self, **kwargs):
            response = self.responses[min(self.calls, len(self.responses) - 1)]
            self.calls += 1
            return response

    @pytest.mark.asyncio
    async def test_build_index_keeps_old_data_visible_until_swap(self):
        old = mlb_game()
        new = mlb_game("KXMLBGAME-26OCT012000BOSNYY", "BOS", "NYY", ("Boston", "New York Y"))
        client = self.FakeClient([
            {"markets": old, "cursor": None},
            {"markets": new, "cursor": None},
        ])
        index = KalshiMarketIndex(client)

        await index.build_index()
        assert index.get_fixtures("baseball", "2026-09-30")

        swap_seen = asyncio.Event()
        allow_swap = asyncio.Event()
        original_build_staging = index._build_staging_index

        async def delayed_staging():
            staging = await original_build_staging()
            swap_seen.set()
            await allow_swap.wait()
            return staging

        index._build_staging_index = delayed_staging
        build_task = asyncio.create_task(index.build_index())
        await swap_seen.wait()

        # The old index must stay readable while the rebuild is in flight.
        assert index.get_fixtures("baseball", "2026-09-30")
        assert index.get_market_metadata("KXMLBGAME-26SEP302200CHCSD-SD") is not None

        allow_swap.set()
        await build_task

        assert index.get_fixtures("baseball", "2026-09-30") == []
        assert index.get_fixtures("baseball", "2026-10-01")

    @pytest.mark.asyncio
    async def test_failed_build_preserves_existing_index(self):
        index = KalshiMarketIndex(self.FakeClient([{"markets": mlb_game(), "cursor": None}]))
        await index.build_index()

        async def failing_staging():
            raise RuntimeError("simulated fetch failure")

        index._build_staging_index = failing_staging

        with pytest.raises(RuntimeError, match="simulated fetch failure"):
            await index.build_index()

        assert index.get_fixtures("baseball", "2026-09-30")
        assert index.get_market_metadata("KXMLBGAME-26SEP302200CHCSD-SD") is not None

    @pytest.mark.asyncio
    async def test_concurrent_build_is_skipped(self):
        index = KalshiMarketIndex(self.FakeClient([{"markets": mlb_game(), "cursor": None}]))
        index.refresh_in_progress = True

        await index.build_index()

        assert index.metrics["total_builds"] == 0

    @pytest.mark.asyncio
    async def test_one_failing_series_does_not_stop_the_build(self, monkeypatch):
        monkeypatch.setattr(market_index_module, "SUPPORTED_SERIES", ["KXBROKEN", "KXMLBGAME"])

        class Client:
            async def get_markets(self, series_ticker=None, **kwargs):
                if series_ticker == "KXBROKEN":
                    raise RuntimeError("boom")
                return {"markets": mlb_game(), "cursor": None}

        index = KalshiMarketIndex(Client())
        await index.build_index()

        assert index.metrics["markets_by_series"] == {"KXBROKEN": 0, "KXMLBGAME": 2}
        assert index.get_fixtures("baseball", "2026-09-30")

    @pytest.mark.asyncio
    async def test_a_series_that_fails_on_rebuild_keeps_its_previous_markets(self, monkeypatch):
        monkeypatch.setattr(market_index_module, "SUPPORTED_SERIES", ["KXMLBGAME", "KXEPLGAME"])
        failing = set()

        class Client:
            async def get_markets(self, series_ticker=None, **kwargs):
                if series_ticker in failing:
                    raise RuntimeError("timeout")
                markets = mlb_game() if series_ticker == "KXMLBGAME" else epl_game()
                return {"markets": markets, "cursor": None}

        index = KalshiMarketIndex(Client())
        await index.build_index()
        failing.add("KXMLBGAME")

        await index.build_index()

        assert index.metrics["markets_by_series"] == {"KXMLBGAME": 2, "KXEPLGAME": 3}
        assert index.metrics["series_with_zero_markets"] == []
        assert index.get_market_metadata("KXMLBGAME-26SEP302200CHCSD-SD") is not None
        assert index.get_fixtures("baseball", "2026-09-30")
        assert index.get_fixtures("soccer", "2026-10-12")

    @pytest.mark.asyncio
    async def test_refresh_close_times_skips_during_rebuild(self):
        index = KalshiMarketIndex(kalshi_client=object())
        index.refresh_in_progress = True
        assert await index.refresh_close_times(["KXMLBGAME-26SEP302200CHCSD-SD"]) == 0


class TestStaleCloseTimeGuard:
    """Ensure stale close times fail closed instead of silently warning."""

    TICKER = "KXNBAGAME-26MAY11GSWLAL-GSW"

    def _index(self, **state):
        index = KalshiMarketIndex(kalshi_client=object())
        index.last_refresh = datetime.now(timezone.utc) - timedelta(hours=5)
        index.market_metadata = {
            self.TICKER: {"close_time_utc": datetime.now(timezone.utc) + timedelta(hours=2)}
        }
        for name, value in state.items():
            setattr(index, name, value)
        return index

    def test_is_market_closing_soon_rejects_stale_index(self):
        with pytest.raises(StaleCloseTimeError):
            self._index().is_market_closing_soon(self.TICKER)

    def test_stale_close_time_trusted_during_index_rebuild(self):
        index = self._index(refresh_in_progress=True)
        assert not index.is_market_closing_soon(self.TICKER, buffer_seconds=60)

    @pytest.mark.asyncio
    async def test_check_market_closing_soon_allows_stale_during_rebuild(self):
        index = self._index(refresh_in_progress=True)
        assert not await index.check_market_closing_soon(self.TICKER, buffer_seconds=60)

    @pytest.mark.asyncio
    async def test_check_market_closing_soon_refreshes_stale_ticker(self):
        index = self._index()

        async def fake_refresh_close_times(tickers):
            for item in tickers:
                index.market_metadata[item]["close_time_refreshed_at"] = datetime.now(timezone.utc)
            return len(tickers)

        index.refresh_close_times = fake_refresh_close_times
        assert not await index.check_market_closing_soon(self.TICKER, buffer_seconds=60)

    @pytest.mark.asyncio
    async def test_check_market_closing_soon_raises_when_refresh_fails(self):
        index = self._index()

        async def refresh_nothing(tickers):
            return 0

        index.refresh_close_times = refresh_nothing
        with pytest.raises(StaleCloseTimeError):
            await index.check_market_closing_soon(self.TICKER)


class TestMarketIndexPaginationDedup:
    @pytest.mark.asyncio
    async def test_fetch_dedupes_tickers_across_pages_for_series(self):
        row = mlb_game()[0]

        class FakeClient:
            def __init__(self):
                self.calls = 0

            async def get_markets(self, **kwargs):
                self.calls += 1
                return {"markets": [row], "cursor": "page-2" if self.calls == 1 else None}

        index = KalshiMarketIndex(FakeClient())
        seen: set = set()
        markets = await index._fetch_all_markets_for_series("KXMLBGAME", seen)

        assert len(markets) == 1
        assert seen == {"KXMLBGAME-26SEP302200CHCSD-CHC"}


class TestIndexScope:
    """The index follows only monitored sports and games starting soon."""

    @staticmethod
    def game(series: str, starts_in: timedelta, *, timed: bool = True):
        start = datetime.now(timezone.utc) + starts_in
        token = start.astimezone(market_index_module.ET).strftime("%y%b%d%H%M" if timed else "%y%b%d").upper()
        event = f"{series}-{token}AB"
        end = (start + EXPECTED_GAME_DURATION).strftime("%Y-%m-%dT%H:%M:%SZ")
        close = (start + timedelta(days=14)).strftime("%Y-%m-%dT%H:%M:%SZ")
        return [market(f"{event}-{side}", event, f"Team {side}", close_time=close, expected_expiration=end)
                for side in ("A", "B")]

    class Client:
        def __init__(self, rows_by_series):
            self.rows_by_series = rows_by_series
            self.requested = []

        async def get_markets(self, series_ticker=None, **kwargs):
            self.requested.append(series_ticker)
            return {"markets": self.rows_by_series.get(series_ticker, []), "cursor": None}

    @pytest.mark.asyncio
    async def test_only_monitored_sports_are_fetched(self, monkeypatch):
        monkeypatch.setattr(market_index_module, "SUPPORTED_SERIES",
                            ["KXMLBGAME", "KXEPLGAME", "KXCS2GAME", "KXDOTA2GAME"])
        client = self.Client({})
        index = KalshiMarketIndex(client, sports=["soccer", "esports"])

        await index.build_index()

        assert client.requested == ["KXEPLGAME", "KXCS2GAME", "KXDOTA2GAME"]

    def test_every_supported_series_without_a_sport_filter(self):
        index = KalshiMarketIndex(object())
        assert index.indexed_series() == list(market_index_module.SUPPORTED_SERIES)

    @pytest.mark.asyncio
    async def test_games_past_the_horizon_wait_for_a_later_rebuild(self, monkeypatch):
        monkeypatch.setattr(market_index_module, "SUPPORTED_SERIES", ["KXMLBGAME"])
        started = self.game("KXMLBGAME", timedelta(hours=-2))
        tonight = self.game("KXMLBGAME", timedelta(hours=6))
        next_week = self.game("KXMLBGAME", timedelta(days=7))
        index = KalshiMarketIndex(self.Client({"KXMLBGAME": started + tonight + next_week}),
                                  horizon_hours=24)

        await index.build_index()

        assert set(index.market_metadata) == {row["ticker"] for row in started + tonight}
        assert index.metrics["markets_beyond_horizon"] == 2
        assert index.metrics["markets_by_series"] == {"KXMLBGAME": 4}

    @pytest.mark.asyncio
    async def test_untimed_tickers_use_the_expected_expiration(self, monkeypatch):
        monkeypatch.setattr(market_index_module, "SUPPORTED_SERIES", ["KXEPLGAME"])
        soon = self.game("KXEPLGAME", timedelta(hours=3), timed=False)
        later = self.game("KXEPLGAME", timedelta(days=10), timed=False)
        index = KalshiMarketIndex(self.Client({"KXEPLGAME": soon + later}), horizon_hours=24)

        await index.build_index()

        assert set(index.market_metadata) == {row["ticker"] for row in soon}

    @pytest.mark.asyncio
    async def test_a_zero_horizon_indexes_every_open_game(self, monkeypatch):
        monkeypatch.setattr(market_index_module, "SUPPORTED_SERIES", ["KXMLBGAME"])
        rows = self.game("KXMLBGAME", timedelta(days=30))
        index = KalshiMarketIndex(self.Client({"KXMLBGAME": rows}), horizon_hours=0)

        await index.build_index()

        assert len(index.market_metadata) == 2


def test_futures_and_college_basketball_are_not_followed():
    from src.matching.sports import HEAD_TO_HEAD_SERIES, series_sports

    assert not {"KXNBA", "KXWNBA", "KXNHL", "KXMLB"} & set(HEAD_TO_HEAD_SERIES)
    assert not {"KXCBB", "KXCBBGAME", "KXNCAAMBGAME", "KXNCAAWBGAME"} & set(HEAD_TO_HEAD_SERIES)
    assert series_sports(["Soccer", "esports", ""]) == {
        "soccer", "esports_cs2", "esports_dota2", "esports_lol", "esports_valorant",
    }
