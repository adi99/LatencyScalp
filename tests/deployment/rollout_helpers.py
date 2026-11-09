"""Shared builders for test_rollout.py (rollout and latency deployment gates); other test modules use them too."""




def evidence():
    dist = lambda value: {'samples': 30, 'p50': value, 'p95': value}
    return {
        'trading_venues': 'kalshi',
        'ready': True, 'reconciliation': {'status': 'completed'},
        'clock_sync': {'source': 'test-ntp', 'synchronized': True, 'observed_at': 1000, 'offset_ms': 2},
        'latency_timing': {
            'run_id': 'baseline', 'mode': 'live', 'signal_count': 30,
            'submitted_orders': 30, 'confirmed_orders': 30, 'outcomes': {},
            'latency_ms': {'dispatch_to_decision': dist(100), 'queue_to_http': dist(20),
                           'alert_to_gap_closed': dist(2000), 'alert_to_first_fill': dist(400)},
        },
        'execution_quality': {
            'net_execution_open_positions': 0, 'net_execution_pending_orders': 0,
            'net_execution_by_venue': {'kalshi': {
                'closed_positions': 30, 'incomplete_positions': 0, 'net_pnl_dollars': 30,
                'quantity': 300, 'net_per_share': .1, 'lower_bound_net_per_share': .08}},
            'ack_latency_ms': {'count': 30, 'p95': 200},
            'cancellation_latency_ms': {'count': 30, 'p95': 300},
            'markouts_cents': {'1000': {'count': 30, 'mean': 1.5}},
        },
    }
