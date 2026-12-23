"""Allowlisted configuration evidence: never credentials or account identifiers."""
from .preferences import FIELDS, CHOICES, SPORTS, validate

SAFE_FIELDS = (set(FIELDS) - {'KALSHI_SUBACCOUNT'}) | set(CHOICES) | {'SPORTS_TO_MONITOR'}
DESCRIPTIONS = {
    'MIN_EDGE_THRESHOLD': 'Minimum estimated net advantage required before entering a trade.',
    'MIN_OPPORTUNITY_SCORE': 'Minimum ranking score (edge, liquidity, size and urgency) a queued entry needs to be sent. A 2c entry in a normal market scores about 0.4.',
    'MAX_ENTRY_BANKROLL_FRACTION': 'Caps a Kelly buy (full, half or quarter) at this share of available cash, including the entry fee.',
    'FIXED_ENTRY_CASH_FRACTION': 'The share of available cash to use for one buy, including the entry fee. Cash, liquidity and exposure limits can reduce the order.',
    'MAX_TOTAL_EXPOSURE': 'Starting balance for paper trading; paper equity adds its realized P&L. Funded accounts use reported equity.',
    'MAX_DAILY_LOSS': 'Stops new entries when the daily loss limit is reached.',
    'MAX_EVENT_EXPOSURE': 'Caps capital exposed to one event across the portfolio.',
    'MAX_SPORT_EXPOSURE': 'Caps capital exposed to one sport.',
    'MAX_HOLD_TIME_SECONDS': "After this, a position is sold unless Pinnacle's live price still shows an edge over the Kalshi bid; then it is held up to 5 minutes. Liquidity can delay fills.",
    'MAX_LOSS_CENTS': 'Adverse price movement that triggers the stop-loss exit policy.',
    'PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS': 'How long a REST verification request may wait.',
    'PINNODDS_ENTRY_MAX_AGE_SECONDS': 'Rejects entry decisions based on older Pinnacle prices. Exits of held positions also ignore older ones.',
    'KALSHI_MARKET_HORIZON_HOURS': 'Follows Kalshi order books only for games starting within this many hours; 0 follows every open game. Fewer books keep the price feed current.',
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
