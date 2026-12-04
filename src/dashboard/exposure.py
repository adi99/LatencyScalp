"""Read-only projection of explicit exit-monitor and order state."""
import time


def exit_evidence(monitor, position, orders):
    key = f"{position['ticker']}:{position['side']}"
    matching = [o for o in orders if o.get('ticker') == position['ticker'] and o.get('side') == position['side']]
    uncertain = sum(1 for o in matching if o.get('submission_uncertain'))
    pending = getattr(monitor, 'pending_exit_orders', {}).get(key)
    order_id = pending[0] if isinstance(pending, tuple) else pending
    maker = getattr(monitor, 'maker_exit_orders', {}).get(key)
    order = next((o for o in matching if o.get('client_order_id') == order_id), {})
    check = getattr(monitor, '_dashboard_exit_checks', {}).get(key, {})
    urgent_reader = getattr(type(monitor), 'urgent_exit_status', None)
    urgent = urgent_reader(monitor, position) if urgent_reader else None
    if order_id and order_id in getattr(monitor, 'maker_cancel_requested', set()):
        state = 'Cancel pending'
    elif order_id and float(order.get('filled_size', order.get('filled_quantity')) or 0) > 0:
        state = 'Partial exit'
    elif maker and order_id == maker:
        state = 'Maker sell resting' if order.get('status') in ('resting', 'open') else 'Maker sell pending'
    elif pending:
        state = 'Exit order pending'
    elif time.time() - check.get('observed_at', 0) <= 5 and check.get('reason') in ('exit_liquidity_unavailable', 'exit_liquidity_empty'):
        state = 'Waiting for liquidity'
    elif urgent:
        state = 'Urgent exit required'
    elif key in getattr(monitor, 'position_targets', {}):
        state = 'Monitoring'
    else:
        state = 'Unavailable (not registered with exit monitor)'
    result = {'exit_state': state, 'uncertain_orders': uncertain}
    if urgent:
        result['urgent_exit_status'] = urgent
    target = getattr(monitor, 'position_targets', {}).get(key, {})
    verified = target.get('verified_target')
    if verified:
        entry_time = position.get('entry_time')
        remaining = verified['valid_until_monotonic'] - time.monotonic()
        if target.get('fair_value_status') != 'verified_price':
            remaining = min(remaining, 0)
        result['verified_target'] = {
            'cents': verified['cents'], 'valid_until': time.time() + remaining,
            'position_id': position.get('position_id') or position.get('client_order_id'),
            'entry_time': entry_time.isoformat() if hasattr(entry_time, 'isoformat') else entry_time,
        }
    return result
