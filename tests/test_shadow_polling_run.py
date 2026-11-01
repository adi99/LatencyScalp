from scripts.shadow_polling_run import RequestBudget, adapt_drop


def test_session_budget_covers_polls_snapshots_and_health():
    budget = RequestBudget(3, clock=lambda: 0)
    assert budget.try_acquire(category='mcp_drop_poll')
    assert budget.try_acquire()
    assert budget.try_acquire(health=True)
    assert not budget.try_acquire()
    assert budget.report()['categories'] == {'mcp_drop_poll': 1, 'snapshot_or_verification': 1, 'health': 1}
    assert budget.report()['remaining'] == 0


def test_rolling_minute_reserves_a_health_request_and_recovers():
    now = [0]
    budget = RequestBudget(100, per_minute=4, clock=lambda: now[0])
    assert all(budget.try_acquire() for _ in range(3))
    assert not budget.try_acquire()
    assert budget.try_acquire(health=True)
    assert not budget.try_acquire(health=True)
    now[0] = 60.1
    assert budget.try_acquire(category='mcp_drop_poll')
    budget.note_rate_limited(10)
    now[0] = 80
    assert not budget.try_acquire()  # A bounded trial stops after a 429.


def test_poll_adapter_preserves_age_and_does_not_invent_structure():
    row = {'event_id': 1, 'sport': 'Tennis', 'home': 'A', 'away': 'B', 'side': 'home',
           'from': 2, 'to': 1.9, 'age_s': 3, 'nvp': 2.1, 'is_live': True}
    item = adapt_drop(row, received_at=1000, request_seconds=.4)
    assert item['sport_id'] == 2
    assert item['age_s'] == 3.4 and item['received_at'] == 1000
    assert 'outcome_count' not in item and 'source_updated_at' not in item
    assert item['diagnostic_transport'] == 'mcp_poll'
    assert row['age_s'] == 3
    assert adapt_drop(dict(row, age_s=True), received_at=1000, request_seconds=.4) is None


def test_budget_supports_the_production_health_status_interface():
    from src.pinnacle.health import PinnoddsHealthMonitor
    budget = RequestBudget(10, clock=lambda: 0)
    monitor = PinnoddsHealthMonitor(base_url='https://example.invalid', api_key='', budget=budget,
        max_write_age_seconds=5, data_silence_seconds=lambda: None)
    status = monitor.status()
    assert status['rest_denied'] == 0
    assert status['rest_blocked_seconds'] == 0
    assert status['rest_used']['cap'] == 10
