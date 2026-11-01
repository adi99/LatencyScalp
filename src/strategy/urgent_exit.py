"""Durable liquidation requirements, independent of transient exit quotes."""
import math
import time


def requirement(previous, reason, size, held):
    """Expand a requirement; only confirmed closes may reduce its quantity."""
    previous = previous or {}
    remaining = min(held, max(float(previous.get('remaining', 0)), size))
    if remaining <= 0:
        return None
    # A stop or operator exit takes precedence over an earlier lot timeout.
    original_reason = previous.get('reason')
    return {
        'reason': reason if not original_reason or original_reason == 'timeout' else original_reason,
        'remaining': remaining,
        'started_at': previous.get('started_at', time.time()),
    }


def entry_block_reason(positions, ticker, exposure_limit):
    exposure = 0.0
    for position in positions:
        state = position.get('urgent_exit') or {}
        remaining = min(float(state.get('remaining', 0)), position['size'])
        if remaining <= 0:
            continue
        if position['ticker'] == ticker:
            return 'urgent_exit_in_progress'
        # Premium at risk, not the mark at a possibly nonexistent bid.
        exposure += remaining * position['entry_price'] / 100
    if exposure > 0 and exposure >= exposure_limit:
        return 'urgent_exit_exposure_limit'
    return None


def bounded_bid_plan(book, ticker, side, bid, size, slippage_cents):
    """Return a marketable limit and quantity from same-contract bids only.

    The bound is relative to the current best bid on each attempt. It is not
    a guarantee of maximum loss relative to entry or the original stop price.
    """
    floor = max(0, bid - slippage_cents)
    snapshot_reader = getattr(book, 'get_orderbook_snapshot', None)
    snapshot = snapshot_reader(ticker) if callable(snapshot_reader) else None
    if isinstance(snapshot, dict) and isinstance(snapshot.get(side), list):
        levels = {}
        for row in snapshot[side]:
            if row.get('type') != 'bid':
                continue
            price, depth = row.get('price'), row.get('size')
            if any(isinstance(x, bool) or not isinstance(x, (int, float))
                   or not math.isfinite(x) for x in (price, depth)):
                raise ValueError('Invalid exit bid level')
            if 0 < price and floor <= price <= bid and depth > 0:
                if price in levels:
                    raise ValueError('Duplicate exit bid level')
                levels[price] = depth
        quantity, limit = 0.0, bid
        for price, depth in sorted(levels.items(), reverse=True):
            take = min(depth, max(0, size - quantity))
            if take > 0:
                quantity += take
                limit = price
            if quantity >= size:
                break
    else:
        depth = book.get_depth(ticker, side, bid)
        if isinstance(depth, bool) or not isinstance(depth, (int, float)) or not math.isfinite(depth):
            raise ValueError('Invalid exit bid depth')
        quantity, limit = min(size, max(0, depth)), bid
    return limit, math.floor(round(quantity * 100, 8)) / 100
