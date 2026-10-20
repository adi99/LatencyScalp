"""Serializable venue account evidence, independent of sizing allocations."""
from decimal import Decimal, InvalidOperation


def venue_bankroll(balance, mode, trading_venues, as_of):
    if mode != 'live' or not isinstance(balance, dict):
        return []
    enabled = ('kalshi', 'polymarket') if trading_venues == 'both' else (trading_venues,)
    # Kalshi-only runs use the Kalshi client directly, without the venue
    # router, so their balance has no per-venue breakdown. Never guess a
    # Polymarket balance from an aggregate without explicit venue identity.
    rows = balance.get('venues')
    if not isinstance(rows, dict):
        rows = {'kalshi': balance} if trading_venues == 'kalshi' else {}
    result = []
    for venue in enabled:
        row = rows.get(venue)
        if venue not in ('kalshi', 'polymarket') or not isinstance(row, dict):
            continue
        try:
            cash = Decimal(str(row['balance'])) / 100
            holdings = Decimal(str(row['portfolio_value'])) / 100
        except (KeyError, InvalidOperation, ValueError, TypeError):
            continue
        if not all(value.is_finite() and value >= 0 for value in (cash, holdings)):
            continue
        result.append({'venue': venue, 'mode': mode, 'cash': str(cash),
                       'holdings': str(holdings), 'equity': str(cash + holdings), 'as_of': as_of})
    return result
