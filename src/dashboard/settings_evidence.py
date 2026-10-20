"""Allowlisted configuration evidence: never credentials or account identifiers."""
from .preferences import FIELDS, CHOICES, SPORTS, validate

SAFE_FIELDS = (set(FIELDS) - {'KALSHI_SUBACCOUNT'}) | set(CHOICES) | {'SPORTS_TO_MONITOR'}
DESCRIPTIONS = {
    'MIN_EDGE_THRESHOLD': 'Minimum estimated net advantage required before entering a trade.',
    'MAX_TOTAL_EXPOSURE': 'Starting balance for paper trading; paper equity adds its realized P&L. Funded accounts use reported equity.',
    'MAX_DAILY_LOSS': 'Stops new entries when the daily loss limit is reached.',
    'MAX_EVENT_EXPOSURE': 'Caps capital exposed to one event across the portfolio.',
    'MAX_SPORT_EXPOSURE': 'Caps capital exposed to one sport.',
    'MAX_HOLD_TIME_SECONDS': 'Time held before the exit policy attempts to close the position; liquidity can delay fills.',
    'MAX_LOSS_CENTS': 'Adverse price movement that triggers the stop-loss exit policy.',
    'PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS': 'How long a REST verification request may wait.',
    'PINNODDS_ENTRY_MAX_AGE_SECONDS': 'Rejects entry decisions based on older Pinnacle prices.',
    'POLYMARKET_MIN_DAILY_VOLUME_USD': 'Minimum reported daily market volume for entry eligibility.',
    'POLYMARKET_MAX_GAME_HOURS': 'Blocks new entries after this many hours from game start.',
    'KALSHI_SUBACCOUNT': 'Account routing identifier. Changing accounts requires resolving existing exposure.',
}


def safe_values(values):
    result = {}
    for key in SAFE_FIELDS:
        if key not in values:
            continue
        value = values[key]
        if key in CHOICES and isinstance(value, bool):
            value = str(value).lower()
        try:
            result.update(validate({key: value}))
        except (ValueError, TypeError):
            pass
    return result


def loaded_values(config):
    return safe_values({key: getattr(config, key, None) for key in SAFE_FIELDS})


def restart_evidence(status):
    if not status:
        return {'positions': None, 'orders': None, 'uncertain_orders': None, 'trading_mode': 'unknown'}
    return {'positions': len(status['positions']) if isinstance(status.get('positions'), list) else None,
            'orders': len(status['orders']) if isinstance(status.get('orders'), list) else None,
            'uncertain_orders': status.get('risk', {}).get('uncertain_orders'),
            'trading_mode': status.get('trading_mode', 'unknown')}
