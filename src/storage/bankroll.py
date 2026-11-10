"""Serializable Kalshi account evidence, independent of sizing allocations."""
from decimal import Decimal, InvalidOperation


def venue_bankroll(balance, mode, as_of):
    """The live Kalshi account's cash, holdings and equity, as one dashboard point."""
    if mode != 'live' or not isinstance(balance, dict):
        return []
    try:
        cash = Decimal(str(balance['balance'])) / 100
        holdings = Decimal(str(balance['portfolio_value'])) / 100
    except (KeyError, InvalidOperation, ValueError, TypeError):
        return []
    if not all(value.is_finite() and value >= 0 for value in (cash, holdings)):
        return []
    return [{'venue': 'kalshi', 'mode': mode, 'cash': str(cash),
             'holdings': str(holdings), 'equity': str(cash + holdings), 'as_of': as_of}]
