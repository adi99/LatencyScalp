"""Shared builders for test_latency_report.py (latency report milestones and stage breakdown); other test modules use them too."""




CLOCK = 'clock-a'


def _context(**overrides):
    context = {
        'signal_id': 's1', 'clock_session_id': CLOCK, 'fair_probability': .65,
        'intended_quantity': 10, 'source_updated_at': 1000.0,
        'received': {'wall_time': 1000.2, 'monotonic_ns': 1_000_000_000},
        'decision_completed': {'wall_time': 1000.215, 'monotonic_ns': 1_015_000_000},
    }
    context.update(overrides)
    return {'signal_id': 's1', 'context': context}
