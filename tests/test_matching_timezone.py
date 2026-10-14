"""Event dates must use actual timezone rules and fail without timezone data."""

from zoneinfo import ZoneInfoNotFoundError
from unittest.mock import Mock

import pytest

from src.matching.normalizer import PinnacleNormalizer


@pytest.mark.parametrize("timestamp,expected", [
    ("2026-03-01T04:30:00Z", "2026-02-28"),
    ("2026-03-08T04:30:00Z", "2026-03-07"),
    ("2026-03-09T04:30:00Z", "2026-03-09"),
    ("2026-11-01T04:30:00Z", "2026-11-01"),
    ("2026-11-02T04:30:00Z", "2026-11-01"),
    ("2026-11-30T04:30:00Z", "2026-11-29"),
])
def test_eastern_game_dates_around_dst_transitions(timestamp, expected):
    normalizer = PinnacleNormalizer()
    _, date = normalizer._parse_timestamp_sync(timestamp)
    assert date == expected


def test_normalizer_requires_timezone_data_at_startup(monkeypatch):
    monkeypatch.setattr("src.matching.normalizer.ZoneInfo", Mock(side_effect=ZoneInfoNotFoundError("missing")))
    with pytest.raises(RuntimeError, match="America/New_York.*install tzdata"):
        PinnacleNormalizer()


@pytest.mark.parametrize("zone", ["America/New_York", "America/Los_Angeles"])
def test_timestamp_conversion_never_substitutes_an_approximate_zone(monkeypatch, zone):
    monkeypatch.setattr("src.matching.normalizer.ZoneInfo", Mock(side_effect=ZoneInfoNotFoundError("missing")))
    with pytest.raises(RuntimeError, match="Timezone data unavailable"):
        PinnacleNormalizer._parse_timestamp_sync("2026-03-01T04:30:00Z", zone)


def test_custom_timezone_uses_its_own_calendar_date():
    _, date = PinnacleNormalizer._parse_timestamp_sync("2026-05-12T06:30:00Z", "America/Los_Angeles")
    assert date == "2026-05-11"
