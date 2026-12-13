"""Validate exchange fixed-point values without truncating fractional units."""
from decimal import Decimal, InvalidOperation


def quantity(value, *, signed=False):
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise ValueError(f'Invalid contract quantity: {value!r}') from None
    if not result.is_finite() or (not signed and result < 0) or result != result.quantize(Decimal('.01')):
        raise ValueError(f'Invalid contract quantity: {value!r}')
    return float(result)


def cents(value, *, dollars=True):
    try:
        result = Decimal(str(value)) * (100 if dollars else 1)
    except (InvalidOperation, ValueError):
        raise ValueError(f'Invalid price: {value!r}') from None
    if not result.is_finite() or not 0 <= result <= 100 or result != result.quantize(Decimal('.01')):
        raise ValueError(f'Invalid price: {value!r}')
    return float(result)


def contract_sum(*values):
    return float(sum((Decimal(str(value)) for value in values), Decimal(0)).quantize(Decimal('.01')))


def spread_in_cents(bid: float, ask: float) -> float:
    """Subtract Kalshi quotes at their hundredth-of-a-cent precision."""
    return round(ask - bid, 2)
