"""Pinnodds price-drop evidence attached to the contracts opened by a signal."""

import math
from decimal import Decimal, InvalidOperation


def drop_percent(alert):
    """Calculate the percentage decrease in decimal odds across an alert."""
    if not isinstance(alert, dict):
        return None
    try:
        before = float(alert.get("from_price", alert.get("from")))
        after = float(alert.get("to_price", alert.get("to")))
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(before) or not 1 < after < before:
        return None
    return (before - after) / before * 100


def valid_drop_percent(value):
    return value if type(value) in (int, float) and 0 < value < 100 else None


def lot_drop_percent(lots, contracts):
    """Contract-weighted entry drops for the oldest lots covered by the quantity."""
    if not isinstance(lots, list):
        return None
    try:
        requested = Decimal(str(contracts))
        if not requested.is_finite() or requested <= 0:
            return None
        remaining = requested
        weighted = Decimal(0)
        for lot in lots:
            if not isinstance(lot, dict):
                return None
            drop = valid_drop_percent(lot.get("pinnodds_drop_pct"))
            size = Decimal(str(lot.get("size")))
            if drop is None or not size.is_finite() or size <= 0:
                return None
            used = min(remaining, size)
            weighted += used * Decimal(str(drop))
            remaining -= used
            if remaining == 0:
                return float(weighted / requested)
    except (InvalidOperation, ValueError):
        return None
    return None
