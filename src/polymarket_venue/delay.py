"""Conservative local execution budgets, not forecasts of future liquidity."""
import math
import time
from collections import deque


def seconds_delay(value):
    if isinstance(value, bool):
        return None
    try:
        result = float(value)
    except (ValueError, TypeError, OverflowError):
        return None
    return result if math.isfinite(result) and result >= 0 else None


class DelayBudget:
    def __init__(self, metadata=lambda ticker: {}, *, request_floor=1.0, queue_floor=.1, clock=time.monotonic,
                 delay_floor=0.0):
        if any(seconds_delay(x) is None for x in (request_floor, queue_floor, delay_floor)):
            raise ValueError('Execution latency floors must be finite and nonnegative')
        self.metadata = metadata
        self.request_floor, self.queue_floor = request_floor, queue_floor
        # Shadow mode's assumed minimum matching delay; a known market delay
        # above it still applies. Unknown delays stay unknown.
        self.delay_floor = delay_floor
        self.clock = clock
        self.requests, self.queues = deque(maxlen=512), deque(maxlen=512)

    def record(self, queue=None, request=None):
        for value, samples in ((queue, self.queues), (request, self.requests)):
            if seconds_delay(value) is not None:
                samples.append((self.clock(), float(value)))

    def tail(self, samples, floor):
        now = self.clock()
        values = sorted(value for stamp, value in samples if now - stamp <= 600)
        return max(floor, values[math.ceil(.99 * len(values)) - 1]) if values else floor

    def effective_delay(self, delay):
        delay = seconds_delay(delay)
        return None if delay is None else max(delay, self.delay_floor)

    def horizon(self, delay, elapsed=0, *, queue_complete=False):
        delay = self.effective_delay(delay)
        if delay is None:
            return None
        queue = elapsed if queue_complete else max(elapsed, self.tail(self.queues, self.queue_floor))
        return queue + self.tail(self.requests, self.request_floor) + delay

    def check(self, ticker, elapsed, lifetime, *, queue_complete=False):
        market_delay = seconds_delay((self.metadata(ticker) or {}).get('seconds_delay'))
        delay = self.effective_delay(market_delay)
        horizon = self.horizon(delay, elapsed, queue_complete=queue_complete)
        details = {'seconds_delay': delay, 'market_seconds_delay': market_delay,
                   'delay_floor_seconds': self.delay_floor, 'elapsed_seconds': elapsed,
                   'request_tail_seconds': self.tail(self.requests, self.request_floor),
                   'queue_tail_seconds': self.tail(self.queues, self.queue_floor),
                   'execution_horizon_seconds': horizon, 'signal_lifetime_seconds': lifetime,
                   'queue_complete': queue_complete}
        reason = ('polymarket_delay_unknown' if delay is None else
                  'polymarket_delay_exceeds_signal_lifetime' if horizon >= lifetime else None)
        return reason, details
