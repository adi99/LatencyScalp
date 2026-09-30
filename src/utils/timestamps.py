"""Timestamp parsing shared by everything that reads Kalshi data."""

from datetime import datetime, timezone
from typing import Any


def parse_timestamp(value: Any, *, naive_is_local: bool = False) -> datetime:
    """
    Read a timestamp as an aware UTC datetime.

    Kalshi's REST and WebSocket JSON carry ISO strings ("2026-10-04T02:00:00Z"),
    but the SDK response models the REST client returns hold ``datetime``
    objects, so code that reads exchange data must accept both.

    Kalshi's own timestamps always carry a timezone. A value without one is
    read as UTC, unless ``naive_is_local`` is set: the bot's own ledger records
    some naive local times, and those keep the meaning Python gives them.

    Raises:
        ValueError: If the value is neither a datetime nor an ISO timestamp string
    """
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        raise ValueError(f"Unusable timestamp: {value!r}")
    if parsed.tzinfo is None and not naive_is_local:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)  # a naive value is read as local time
