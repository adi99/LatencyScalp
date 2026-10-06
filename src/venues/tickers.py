"""Venue identity carried in the market ticker.

The executor, ledger, position manager and exit monitor key everything by a
market ticker string. Polymarket outcomes are addressed as ``PM-<asset_id>``
(the CLOB token or V2 position that pays if the outcome wins), so every
existing component can hold them unchanged and the venue of any ledger row is
recoverable from its ticker alone. Kalshi tickers never start with ``PM-``.
"""

from __future__ import annotations

import re

POLYMARKET_PREFIX = "PM-"
# Polymarket order IDs are 32-byte order hashes ("0x" + 64 hex digits); Kalshi
# order IDs are UUIDs. The format alone tells the venue of an order restored
# from the ledger, before this process has seen it.
_POLYMARKET_ORDER_ID = re.compile(r"0x[0-9a-fA-F]{64}")
KALSHI = "kalshi"
POLYMARKET = "polymarket"


def polymarket_ticker(asset_id: str) -> str:
    asset_id = str(asset_id or "").strip()
    if not asset_id:
        raise ValueError("Polymarket asset id is required")
    return POLYMARKET_PREFIX + asset_id


def is_polymarket_ticker(ticker: object) -> bool:
    return isinstance(ticker, str) and ticker.startswith(POLYMARKET_PREFIX) and len(ticker) > len(POLYMARKET_PREFIX)


def asset_id_for(ticker: str) -> str:
    if not is_polymarket_ticker(ticker):
        raise ValueError(f"Not a Polymarket ticker: {ticker!r}")
    return ticker[len(POLYMARKET_PREFIX):]


def is_polymarket_order_id(order_id: object) -> bool:
    return isinstance(order_id, str) and _POLYMARKET_ORDER_ID.fullmatch(order_id) is not None


def venue_for_ticker(ticker: object) -> str:
    return POLYMARKET if is_polymarket_ticker(ticker) else KALSHI
