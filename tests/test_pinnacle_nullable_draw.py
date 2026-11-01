"""Saved provider nullable-draw shape and complete bootstrap/verification paths."""
from copy import deepcopy
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from src.pinnacle.moneyline import SnapshotValidationError, full_match_moneyline
from src.pinnacle.sport_board import PinnoddsSportBoard
from src.pinnacle.sse import PinnoddsSSEClient
from tests.test_pinnacle_snapshot_bootstrap import response, drain


def saved_tennis_snapshot():
    # The shape/prices from the captured MCP response, copied here so tests
    # need no account, network, local run artifacts, or renewed quota.
    return {
        'event_id': 1639374222, 'sport_id': 2, 'starts': '2026-10-28T07:00:00Z',
        'league': 'ITF Women Istanbul - R1', 'home': 'Lia Karatancheva', 'away': 'Nastasja Schunk',
        'event_type': 'live', 'periods': {'0': {'description': 'Game', 'status': 'open',
            'money_line': {'home': 3.29, 'away': 1.354, 'draw': None}}},
    }


def alert(snapshot, **extra):
    return {k: snapshot[k] for k in ('event_id', 'sport_id', 'starts', 'home', 'away')} | {
        'alerted': 1000, 'sect': 'Moneyline', 'period': 0, 'outcome': 'home',
        'to_price': 3.7, 'nvp': 4.0738, **extra,
    }


@pytest.fixture
def feed(monkeypatch):
    monkeypatch.setattr('src.pinnacle.sse.time.time', lambda: 1000.)
    value = PinnoddsSSEClient(api_key='offline', rest_snapshots_enabled=True)
    value.running = value.connected = True
    value.session = SimpleNamespace(get=AsyncMock(), close=AsyncMock())
    return value


def test_saved_tennis_snapshot_is_accepted_without_mutating_provider_data(feed):
    snapshot = saved_tennis_snapshot()
    original = deepcopy(snapshot)
    adapted = feed._event_object_to_pipeline_message(snapshot, strict=True)
    assert adapted['outcome_count'] == 2 and set(adapted['moneyline']) == {'home', 'away'}
    assert snapshot == original and snapshot['periods']['0']['money_line']['draw'] is None


@pytest.mark.asyncio
async def test_saved_snapshot_bootstraps_and_replays_only_original_fresh_nvp(feed):
    snapshot = saved_tennis_snapshot()
    feed.session.get.return_value = response({'events': [snapshot]})
    received = []
    feed.on_odds_update(received.append)
    await feed._process_sse_data(json.dumps(alert(snapshot)))
    await drain(feed)
    assert len(received) == 1
    assert received[0]['outcome_count'] == 2
    assert received[0]['source_updated_at'] == 1000
    assert feed.snapshot_requests == 1 and feed.snapshot_failures == 0
    assert feed.get_latest_pipeline_event(str(snapshot['event_id']), max_age_seconds=5)


@pytest.mark.asyncio
async def test_saved_snapshot_verifies_current_price_without_publishing_new_signal(feed):
    snapshot = saved_tennis_snapshot()
    feed.session.get.return_value = response({'events': [snapshot]})
    callback = Mock()
    feed.on_odds_update(callback)
    verified = await feed.verify_rest_event(alert(snapshot), timeout_seconds=2)
    assert verified['source_updated_at'] is None
    assert verified['source'] == 'pinnodds_rest_verification'
    assert verified['outcome_count'] == 2
    assert verified['observation_received_at'] == 1000
    callback.assert_not_called()


@pytest.mark.parametrize('sport', [1, 2, 3, 4, 5, 6, 7, 14])
@pytest.mark.parametrize('evidence', ['declared_three_way', 'cached_three_way'])
def test_no_three_way_evidence_can_be_downgraded(feed, sport, evidence):
    snapshot = saved_tennis_snapshot() | {'sport_id': sport}
    if evidence == 'declared_three_way':
        snapshot['outcome_count'] = 3
    else:
        previous = deepcopy(snapshot)
        previous['periods']['0']['money_line']['draw'] = 4
        feed._replace_event_book(feed._event_object_to_pipeline_message(previous))
    with pytest.raises(SnapshotValidationError, match='snapshot_required_draw_missing'):
        feed._event_object_to_pipeline_message(snapshot, strict=True)


@pytest.mark.parametrize('bad', ['', 'not-a-price', 0, 1, False, float('nan'), float('inf')])
def test_non_null_invalid_draw_is_never_treated_as_unused(feed, bad):
    snapshot = saved_tennis_snapshot()
    snapshot['periods']['0']['money_line']['draw'] = bad
    assert feed._event_object_to_pipeline_message(snapshot) is None


@pytest.mark.parametrize('sport', [3, 4, 5, 6, 7, 15])
def test_ambiguous_sports_still_require_two_way_evidence(feed, sport):
    snapshot = saved_tennis_snapshot() | {'sport_id': sport}
    with pytest.raises(SnapshotValidationError, match='snapshot_null_draw_structure_unknown'):
        feed._event_object_to_pipeline_message(snapshot, strict=True)
    snapshot['outcome_count'] = 2
    assert feed._event_object_to_pipeline_message(snapshot, strict=True)['outcome_count'] == 2


def test_cached_same_game_two_way_structure_is_usable_but_not_reused_across_identity_changes(feed):
    snapshot = saved_tennis_snapshot() | {'sport_id': 3}
    initial = deepcopy(snapshot)
    initial['periods']['0']['money_line'].pop('draw')
    feed._replace_event_book(feed._event_object_to_pipeline_message(initial))
    assert feed._event_object_to_pipeline_message(snapshot, strict=True)['outcome_count'] == 2
    snapshot['home'] = 'Different team'
    assert feed._event_object_to_pipeline_message(snapshot) is None


@pytest.mark.parametrize('count,accepted', [(2, True), (3, False), (None, False), (True, False)])
def test_ambiguous_sport_can_use_existing_verified_structure_cache(feed, count, accepted):
    snapshot = saved_tennis_snapshot() | {'sport_id': 3}
    feed._outcome_count_provider = lambda _: count
    assert (feed._event_object_to_pipeline_message(snapshot) is not None) is accepted


def test_cached_three_way_takes_precedence_over_external_two_way_claim(feed):
    snapshot = saved_tennis_snapshot() | {'sport_id': 3}
    original = deepcopy(snapshot)
    original['periods']['0']['money_line']['draw'] = 4
    feed._replace_event_book(feed._event_object_to_pipeline_message(original))
    feed._outcome_count_provider = lambda _: 2
    assert feed._event_object_to_pipeline_message(snapshot) is None


@pytest.mark.parametrize('headers,reason', [
    ({'X-Data-Status': 'stale'}, 'snapshot_board_not_fresh'),
    ({'X-Data-Age-Ms': 'invalid'}, 'snapshot_board_not_fresh'),
    ({'X-Data-Board': 'prematch'}, 'snapshot_board_not_fresh'),
])
@pytest.mark.asyncio
async def test_bootstrap_reports_safe_specific_rejection_reasons(feed, headers, reason, caplog):
    snapshot = saved_tennis_snapshot()
    feed.session.get.return_value = response({'events': [snapshot]}, **headers)
    await feed._process_sse_data(json.dumps(alert(snapshot)))
    await drain(feed)
    stats = feed.get_stats()
    assert stats['snapshot_failure_reasons'][reason] == 2
    assert stats['last_snapshot_failure']['operation'] == 'bootstrap'
    assert reason in caplog.text
    assert 'offline' not in caplog.text
    stats['last_snapshot_failure']['reason'] = 'changed'
    assert feed.last_snapshot_failure['reason'] == reason  # Read-only projection.


@pytest.mark.asyncio
async def test_invalid_draw_reports_shape_without_echoing_untrusted_value(feed, caplog):
    snapshot = saved_tennis_snapshot()
    snapshot['periods']['0']['money_line']['draw'] = 'untrusted-sensitive-response-value'
    feed.session.get.return_value = response({'events': [snapshot]})
    await feed._process_sse_data(json.dumps(alert(snapshot)))
    await drain(feed)
    assert feed.last_snapshot_failure['reason'] == 'snapshot_draw_price_invalid'
    assert feed.last_snapshot_failure['evidence']['draw_state'] == 'invalid'
    assert 'untrusted-sensitive-response-value' not in caplog.text
    assert 'untrusted-sensitive-response-value' not in json.dumps(feed.get_stats())


@pytest.mark.asyncio
async def test_stream_board_classifies_nullable_two_way_and_retains_three_way_history():
    from tests.test_pinnodds_volleyball_board import _board, _Response
    snapshot = saved_tennis_snapshot()
    snapshot['periods']['num_0'] = snapshot['periods'].pop('0')
    three = deepcopy(snapshot)
    three['periods']['num_0']['money_line']['draw'] = 4
    board, _, _ = _board([_Response(payload={'events': [snapshot]}),
        _Response(payload={'events': [three]}), _Response(payload={'events': [snapshot]})],
        plan='stream', sport_id=2, min_refresh_gap_seconds=0)
    assert await board.refresh()
    assert board.outcome_count(snapshot['event_id']) == 2
    assert await board.refresh()
    assert board.outcome_count(snapshot['event_id']) == 3
    assert await board.refresh()
    assert board.outcome_count(snapshot['event_id']) == 3


def test_missing_opponent_cannot_be_bootstrapped_from_sport(feed):
    snapshot = saved_tennis_snapshot()
    snapshot['periods']['0']['money_line']['away'] = None
    assert feed._event_object_to_pipeline_message(snapshot) is None
