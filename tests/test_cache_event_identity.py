"""Cache aliases must not bypass the matcher's event/start disambiguation."""

import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest

from src.matching.cache_manager import CacheManager
from src.matching.matcher import MarketMatcher
from src.matching.side_assigner import SideAssigner


EARLY = "KXMLB-35JUL041300NYYBOS"
LATE = "KXMLB-35JUL041900BOSNYY"
START = datetime(2035, 7, 4, 17, tzinfo=timezone.utc)


class DoubleheaderIndex:
    """Both same-date games have the default game-1 alias, in opposite orders."""

    def lookup_by_composite_key(self, sport, away, home, date, game_number=1):
        event = {("NYY", "BOS"): EARLY, ("BOS", "NYY"): LATE}.get((away, home))
        return [f"{event}-BOS", f"{event}-NYY"] if event else []

    def get_market_metadata(self, ticker):
        return {
            "event_ticker": ticker.rsplit("-", 1)[0],
            "close_time_utc": datetime.now(timezone.utc) + timedelta(days=1),
            "series_ticker": "KXMLB",
            "game_date_et": "2035-07-04",
        }

    def is_market_closing_soon(self, ticker, buffer_seconds):
        return False

    def get_todays_events(self):
        return [{
            "event_ticker": EARLY,
            "game_date_et": "2035-07-04",
            "series": "KXMLB",
            "tickers": [f"{EARLY}-BOS", f"{EARLY}-NYY"],
        }]


class PassthroughNormalizer:
    async def normalize(self, event):
        return dict(event)


def make_manager():
    index = DoubleheaderIndex()
    matcher = MarketMatcher(index)
    matcher.match = AsyncMock(wraps=matcher.match)
    manager = CacheManager(index, PassthroughNormalizer(), matcher, SideAssigner())
    # Failed matching is tested without writing an unmapped-event log.
    manager._log_unmapped_event_from_normalized = AsyncMock()
    return manager


def event(**changes):
    return {
        "event_id": "early",
        "sport": "KXMLB",
        "home_name_cleaned": "boston red sox",
        "away_name_cleaned": "new york yankees",
        "game_date_et": "2035-07-04",
        "starts_utc": START,
        "fair_home_prob": 0.55,
        "fair_away_prob": 0.45,
        "is_three_way_market": False,
        **changes,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("changes,expected", [
    ({"event_id": "late", "starts_utc": START + timedelta(hours=6)}, LATE),
    ({"event_id": "new-source-id"}, EARLY),
    ({"starts_utc": START + timedelta(hours=6)}, LATE),
    ({"starts_utc": START + timedelta(minutes=1)}, EARLY),
])
async def test_alias_collision_rematches_event_id_or_start_change(changes, expected):
    manager = make_manager()
    first = event()
    second = event(**changes)
    assert manager._build_cache_key(first) == manager._build_cache_key(second)
    assert (await manager.get_or_create(first))["event_ticker"] == EARLY

    result = await manager.get_or_create(second)

    assert result["event_ticker"] == expected
    assert manager.matcher.match.await_count == 2
    assert manager.stats["cache_hits"] == 0
    entry = manager.cache[manager._build_cache_key(second)]
    assert entry.pinnacle_event_id == second["event_id"]
    assert entry.pinnacle_starts_utc == second["starts_utc"]
    if second["event_id"] != first["event_id"]:
        assert not manager.invalidate_by_pinnacle_event_id(first["event_id"])
        assert manager.invalidate_by_pinnacle_event_id(second["event_id"])


@pytest.mark.asyncio
async def test_same_identity_keeps_cache_hit_with_new_odds_and_flipped_roles():
    manager = make_manager()
    await manager.get_or_create(event())
    result = await manager.get_or_create(event(
        home_name_cleaned="new york yankees",
        away_name_cleaned="boston red sox",
        fair_home_prob=0.7,
        fair_away_prob=0.3,
        starts_utc=START.astimezone(timezone(timedelta(hours=-4))),
    ))

    assert result["event_ticker"] == EARLY
    assert result["team_assignments"]["NYY"]["fair_prob"] == 0.7
    assert result["team_assignments"]["NYY"]["pinnacle_role"] == "home"
    assert result["team_assignments"]["BOS"]["fair_prob"] == 0.3
    assert manager.matcher.match.await_count == 1
    assert manager.stats["cache_hits"] == 1


@pytest.mark.asyncio
async def test_warmed_mapping_without_source_identity_is_rematched():
    manager = make_manager()
    await manager.warm_cache()
    assert manager.cache[manager._build_cache_key(event())].event_ticker == EARLY

    result = await manager.get_or_create(event(
        event_id="late", starts_utc=START + timedelta(hours=6),
    ))

    assert result["event_ticker"] == LATE
    assert manager.matcher.match.await_count == 1
    assert manager.stats["cache_hits"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", ["pinnacle_event_id", "pinnacle_starts_utc"])
async def test_legacy_entry_with_incomplete_identity_is_rematched(missing):
    manager = make_manager()
    await manager.get_or_create(event())
    entry = manager.cache[manager._build_cache_key(event())]
    setattr(entry, missing, None)
    assert (await manager.get_or_create(event()))["event_ticker"] == EARLY
    assert manager.matcher.match.await_count == 2


@pytest.mark.asyncio
async def test_identity_mismatch_returns_none_when_rematch_fails():
    manager = make_manager()
    await manager.get_or_create(event())
    manager.matcher.match = AsyncMock(return_value=None)

    assert await manager.get_or_create(event(event_id="unknown")) is None
    manager.matcher.match.assert_awaited_once()
    assert not manager.cache


@pytest.mark.asyncio
@pytest.mark.parametrize("changes,expected_calls,expected_ticker", [
    ({}, 1, EARLY),
    ({"event_id": "other"}, 2, EARLY),
    ({"starts_utc": START + timedelta(hours=6)}, 2, LATE),
    ({"event_id": "late", "starts_utc": START + timedelta(hours=6)}, 2, LATE),
    ({"fair_home_prob": 0.65, "fair_away_prob": 0.35}, 2, EARLY),
    ({"home_name_cleaned": "new york yankees", "away_name_cleaned": "boston red sox"}, 2, EARLY),
])
async def test_inflight_only_shares_identical_assignment_inputs(changes, expected_calls, expected_ticker):
    manager = make_manager()
    release = asyncio.Event()
    pipeline = manager._run_pipeline_from_normalized

    async def blocked_pipeline(normalized):
        await release.wait()
        return await pipeline(normalized)

    manager._run_pipeline_from_normalized = blocked_pipeline
    second = event(**changes)
    tasks = [asyncio.create_task(manager.get_or_create(item)) for item in (event(), second)]
    try:
        # Give both requests a turn to register; no wall-clock sleeps or live calls.
        await asyncio.sleep(0)
        assert len(manager._inflight) == expected_calls
    finally:
        release.set()
        first_result, second_result = await asyncio.gather(*tasks)

    assert first_result["event_ticker"] == EARLY
    assert second_result["event_ticker"] == expected_ticker
    second_home = "BOS" if second["home_name_cleaned"] == "boston red sox" else "NYY"
    assert second_result["team_assignments"][second_home]["fair_prob"] == second["fair_home_prob"]
    assert second_result["team_assignments"][second_home]["pinnacle_role"] == "home"
    assert manager.matcher.match.await_count == expected_calls
    assert not manager._inflight


def test_cache_serialization_preserves_validated_start():
    manager = make_manager()
    normalized = event()
    key = manager._build_cache_key(normalized)
    manager._add_to_cache(key, {
        "event_ticker": EARLY,
        "team_assignments": {
            "BOS": {"ticker": f"{EARLY}-BOS", "pinnacle_role": "home"},
            "NYY": {"ticker": f"{EARLY}-NYY", "pinnacle_role": "away"},
        },
    }, normalized)
    assert manager.cache[key].to_dict()["pinnacle_starts_utc"] == START.isoformat()
