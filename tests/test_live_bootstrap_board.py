from copy import deepcopy

from scripts.verify_live_bootstrap_board import validate_events
from src.pinnacle.sse import PinnoddsSSEClient


def snapshot(event_id=1):
    return {'event_id': event_id, 'sport_id': 2, 'home': 'A', 'away': 'B',
            'starts': '2026-10-28T08:00:00Z', 'event_type': 'live',
            'periods': {'num_0': {'money_line': {'home': 1.9, 'away': 2, 'draw': None}}}}


def test_live_board_check_separates_valid_snapshots_from_unavailable_lines():
    first, second, third = snapshot(), snapshot(2), snapshot(3)
    second['periods'] = {'num_1': {'money_line': {'home': 1.8, 'away': 2.1}}}
    third['periods'] = {'num_0': {'totals': {}}}
    events = [first, second, third]
    original = deepcopy(events)
    feed = PinnoddsSSEClient(rest_snapshots_enabled=False)
    counts, rows = validate_events(events, received_at=1000, sport_id=2, feed=feed)
    assert counts['snapshots_accepted'] == counts['nullable_draw_accepted'] == 1
    assert counts['snapshot_full_match_period_missing'] == counts['snapshot_moneyline_missing'] == 1
    assert rows[0]['source_updated_at'] is None
    assert events == original
    assert not feed._event_books  # Validation cannot publish fresh trading signals.
    assert feed.snapshot_requests == 0


def test_live_board_check_keeps_three_way_draw_requirement():
    event = snapshot() | {'sport_id': 1}
    feed = PinnoddsSSEClient(rest_snapshots_enabled=False)
    counts, rows = validate_events([event], received_at=1000, sport_id=1, feed=feed)
    assert counts['snapshot_required_draw_missing'] == 1
    assert not rows[0]['accepted']


def test_live_board_check_rejects_wrong_sport_and_ignores_special_markets():
    feed = PinnoddsSSEClient(rest_snapshots_enabled=False)
    feed._subscribed_sport_ids = {2}
    other = snapshot() | {'sport_id': 3, 'outcome_count': 2}
    special = snapshot(3) | {'special': 'Draw No Bet'}
    counts, rows = validate_events([other, special, None], received_at=1000, sport_id=2, feed=feed)
    assert counts['snapshot_sport_not_subscribed'] == 1
    assert counts['special_market_skipped'] == counts['invalid_event_shape'] == 1
    assert len(rows) == 1 and not rows[0]['accepted']
