from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, Mock

import pytest

from src.matching.warmup import MarketWarmup, fixture_identity
from tests.matching.sportsmeld_matcher_helpers import make_matcher, normalized, MATCHED

NOW = datetime(2026, 10, 1, 2, tzinfo=timezone.utc)


def row(**changes):
    return dict(event_id=1, home="San Diego Padres", away="Chicago Cubs",
                starts=NOW.isoformat(), periods={"num_0": {"money_line": {"home": 2, "away": 2}}},
                **changes)


def test_identity_uses_hot_path_eastern_date_without_prices():
    result = fixture_identity(row(), 3, NOW)
    assert result["game_date_et"] == "2026-09-30"
    assert "fair_home_prob" not in result
    assert "received_at" not in result


@pytest.mark.parametrize("changes", [dict(special="prop"), dict(event_id=True),
    dict(home=[]), dict(starts="bad"), dict(starts="2026-10-01T02:00:00"),
    dict(periods={}), dict(starts=(NOW + timedelta(days=2)).isoformat())])
def test_bad_or_distant_fixture_rejected(changes):
    data = row()
    data.update(changes)
    assert fixture_identity(data, 3, NOW) is None


@pytest.mark.asyncio
async def test_first_signal_hits_prewarmed_mapping_and_identity_change_invalidates():
    matcher, client, _, _ = make_matcher()
    matcher.warm(normalized())
    await matcher.resolve_pending_once()
    before = len(client.event_calls)
    assert matcher.lookup(normalized())[0] == MATCHED
    assert len(client.event_calls) == before
    changed = normalized(home="Different team")
    assert matcher.lookup(changed)[0] != MATCHED
    matcher.warm(normalized())  # late REST response cannot undo the alert
    assert next(iter(matcher._pending.values())).identity.home_name == "Different team"


@pytest.mark.asyncio
async def test_stream_runs_once_and_close_is_idempotent():
    warmer = MarketWarmup(base_url="https://example.test", api_key="", budget=None,
                          sports=[], matchers=[], recurring=False)
    warmer.pass_once = AsyncMock()
    await warmer.start()
    task = warmer.task
    await warmer.start()
    assert warmer.task is task
    await task
    warmer.pass_once.assert_awaited_once()
    await warmer.stop()
    await warmer.stop()


@pytest.mark.asyncio
async def test_discovery_queues_only_fresh_valid_rows_and_never_emits_odds():
    matcher = Mock()
    matcher.is_pending.return_value = False
    warmer = MarketWarmup(base_url="https://example.test", api_key="", budget=None,
                          sports=[3], matchers=[matcher])
    current = row()
    current["starts"] = datetime.now(timezone.utc).isoformat()
    warmer.boards[0].refresh = AsyncMock(return_value=True)
    warmer.boards[0].events = [current, {**current, "home": None}]
    warmer.boards[1].refresh = AsyncMock(return_value=False)
    warmer.boards[1].events = [{**current, "event_id": 2}]  # withheld prior data
    await warmer.pass_once()
    matcher.warm.assert_called_once()
    assert matcher.warm.call_args.args[0]["event_id"] == "1"
    assert not matcher.lookup.called
    assert warmer.stats["queued"] == 1
    await warmer.stop()
