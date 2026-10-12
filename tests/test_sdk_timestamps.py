"""Kalshi's SDK returns datetimes where its JSON carries ISO strings.

Each test here feeds a real SDK model object through code that used to assume
strings. See src/utils/timestamps.py.
"""

from datetime import datetime, timezone

import pytest

from src.kalshi.async_client import KalshiAsyncClient
from src.strategy.executor import TradeExecutor
from src.utils.timestamps import parse_timestamp
from tests.factories import make_kalshi_client

models = pytest.importorskip("kalshi_python_async.models")

MOMENT = datetime(2026, 9, 30, 22, 0, tzinfo=timezone.utc)


class TestParseTimestamp:
    def test_strings_and_datetimes_are_read_alike(self):
        assert parse_timestamp("2026-09-30T22:00:00Z") == MOMENT
        assert parse_timestamp("2026-09-30T22:00:00+00:00") == MOMENT
        assert parse_timestamp(MOMENT) == MOMENT

    def test_offsets_are_normalised_to_utc(self):
        assert parse_timestamp("2026-09-30T18:00:00-04:00") == MOMENT
        assert parse_timestamp("2026-09-30T18:00:00-04:00").utcoffset().total_seconds() == 0

    def test_naive_values_are_read_as_utc(self):
        assert parse_timestamp("2026-09-30T22:00:00") == MOMENT
        assert parse_timestamp(datetime(2026, 9, 30, 22, 0)) == MOMENT

    def test_naive_local_times_keep_their_python_meaning_when_asked(self):
        naive = datetime(2026, 9, 30, 22, 0)
        assert parse_timestamp(naive, naive_is_local=True).timestamp() == naive.timestamp()
        assert parse_timestamp("2026-09-30T22:00:00", naive_is_local=True).timestamp() == naive.timestamp()
        # An aware value is unaffected by the flag.
        assert parse_timestamp("2026-09-30T22:00:00Z", naive_is_local=True) == MOMENT

    @pytest.mark.parametrize("value", ["", "not-a-time", None, 12345, 1.5, {}, []])
    def test_anything_else_raises_value_error(self, value):
        with pytest.raises(ValueError):
            parse_timestamp(value)


def _client_returning(response):
    """A client whose SDK call returns ``response``, with everything else inert."""
    client = make_kalshi_client()
    client._update_activity = lambda: None

    async def execute(_call, **_kwargs):
        return response

    client._execute_with_rate_limit = execute
    client.client = type("Sdk", (), {"get_user_data_timestamp": staticmethod(lambda: None)})()
    return client


class TestUserDataTimestamp:
    """This watermark gates live reconciliation; failing here blocks all entries."""

    @pytest.mark.asyncio
    async def test_sdk_datetime_is_returned_as_an_iso_string(self):
        response = models.GetUserDataTimestampResponse.from_dict({"as_of_time": "2026-09-30T22:00:00Z"})
        assert isinstance(response.as_of_time, datetime)  # the trap this guards against

        result = await _client_returning(response).get_user_data_timestamp()

        assert result == {"as_of_time": "2026-09-30T22:00:00+00:00"}
        # ...and the executor can turn what the client returns into an epoch time.
        assert TradeExecutor._parse_user_data_timestamp(result) == MOMENT.timestamp()

    @pytest.mark.asyncio
    async def test_a_string_payload_passes_through_unchanged(self):
        result = await _client_returning({"as_of_time": "2026-09-30T22:00:00Z"}).get_user_data_timestamp()
        assert result == {"as_of_time": "2026-09-30T22:00:00Z"}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("payload", [{}, {"as_of_time": ""}, {"as_of_time": "  "}, {"as_of_time": None}, {"as_of_time": 5}])
    async def test_a_missing_or_blank_watermark_is_still_an_error(self, payload):
        with pytest.raises(RuntimeError, match="missing as_of_time"):
            await _client_returning(payload).get_user_data_timestamp()


class TestUserEventTime:
    def test_a_datetime_event_time_is_read_when_there_is_no_epoch_field(self):
        assert TradeExecutor._event_timestamp_seconds({"created_time": MOMENT}) == MOMENT.timestamp()
        assert TradeExecutor._event_timestamp_seconds({"created_time": "2026-09-30T22:00:00Z"}) == MOMENT.timestamp()

    def test_an_epoch_field_still_takes_precedence(self):
        update = {"ts": 1_700_000_000, "created_time": MOMENT}
        assert TradeExecutor._event_timestamp_seconds(update) == 1_700_000_000

    def test_unusable_event_times_read_as_zero(self):
        assert TradeExecutor._event_timestamp_seconds({"created_time": "garbage"}) == 0.0
        assert TradeExecutor._event_timestamp_seconds({}) == 0.0


class TestOwnLedgerTimes:
    """Times the bot wrote itself may be naive local; they must not shift by the UTC offset."""

    def test_a_naive_local_order_time_is_not_shifted(self):
        naive = datetime(2026, 9, 30, 22, 0)
        expected = naive.timestamp()
        assert TradeExecutor._order_timestamp_seconds({"created_at": naive}, fallback=-1.0) == expected
        assert TradeExecutor._order_timestamp_seconds({"created_time": naive.isoformat()}, fallback=-1.0) == expected
        assert TradeExecutor._event_timestamp_seconds({"created_time": naive}) == expected


class TestOrderAndPositionTimes:
    def test_an_order_time_datetime_is_read_not_replaced_by_now(self):
        order = {"created_time": MOMENT}
        assert TradeExecutor._order_timestamp_seconds(order, fallback=-1.0) == MOMENT.timestamp()

    def test_an_order_time_from_a_real_sdk_order_is_read(self):
        order = models.Order.model_construct(created_time=MOMENT).to_dict()
        assert isinstance(order["created_time"], datetime)
        assert TradeExecutor._order_timestamp_seconds(order, fallback=-1.0) == MOMENT.timestamp()

    def test_strings_epochs_and_unusable_values_behave_as_before(self):
        read = TradeExecutor._order_timestamp_seconds
        assert read({"created_time": "2026-09-30T22:00:00Z"}, fallback=-1.0) == MOMENT.timestamp()
        assert read({"created_time": MOMENT.timestamp()}, fallback=-1.0) == MOMENT.timestamp()
        assert read({"created_time": MOMENT.timestamp() * 1000}, fallback=-1.0) == pytest.approx(MOMENT.timestamp())
        assert read({"created_time": "garbage"}, fallback=-1.0) == -1.0
        assert read({}, fallback=-1.0) == -1.0

    def test_a_restored_position_keeps_its_real_last_update_as_its_entry_time(self):
        position = models.MarketPosition.from_dict({
            "ticker": "KXMLBGAME-26SEP302200CHCSD-SD",
            "exchange_index": 0,
            "total_traded_dollars": "5.0000",
            "position_fp": "10.00",
            "market_exposure_dollars": "5.0000",
            "realized_pnl_dollars": "0.0000",
            "fees_paid_dollars": "0.0000",
            "last_updated_ts": "2026-09-30T22:00:00Z",
        }).to_dict()
        assert isinstance(position["last_updated_ts"], datetime)

        restored = TradeExecutor._extract_exchange_position(position)

        # Not the epoch, which would read as infinitely old and force an immediate exit.
        assert restored["entry_time"] == MOMENT
