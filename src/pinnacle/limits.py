"""Pinnacle max-stake ("limit") reading and per-sport minimum parsing.

Pinnodds ``/odds-drop`` alerts carry ``limit``: Pinnacle's maximum stake on
the alerted selection at the new price (https://pinnodds.com/docs). A drop on
a market Pinnacle takes size on is stronger evidence than the same drop on a
small-limit market. The denomination is the feed's; it is compared only with
thresholds configured in the same units.
"""

import math
from typing import Any, Mapping, Optional

from .sports import resolve_pinnodds_sports


def pinnacle_stake_limit(message: Optional[Mapping[str, Any]]) -> Optional[float]:
    """Return the triggering alert's ``limit``, or None when absent or invalid.

    REST snapshot books carry no drop alert and therefore no limit.
    """
    drop = (message or {}).get("pinnodds_drop")
    if not isinstance(drop, Mapping):
        return None
    value = drop.get("limit")
    if value is None or isinstance(value, bool):
        return None
    try:
        limit = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(limit) or limit < 0:
        return None
    return limit


def parse_sport_limits(value: Optional[str]) -> dict[int, float]:
    """Parse ``"soccer:2000,tennis:500"`` into Pinnodds sport id -> minimum.

    Sport names accept the same aliases and numeric ids as SPORTS_TO_MONITOR.
    Raises ValueError for malformed entries, unknown sports, or amounts that
    are not finite and non-negative.
    """
    limits: dict[int, float] = {}
    for item in (value or "").split(","):
        if not item.strip():
            continue
        name, separator, amount = item.partition(":")
        if not separator:
            raise ValueError(f"expected sport:limit, got {item.strip()!r}")
        (sport_id,) = resolve_pinnodds_sports([name])
        minimum = float(amount)
        if not math.isfinite(minimum) or minimum < 0:
            raise ValueError(f"limit for {name.strip()!r} must be finite and non-negative")
        limits[sport_id] = minimum
    return limits
