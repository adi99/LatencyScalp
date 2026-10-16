"""Bounded monotonic runtime measurements; no I/O or trading decisions."""
import asyncio
import math
import time
from collections import deque


class TimingWindow:
    def __init__(self, capacity=1000):
        self.samples = deque(maxlen=capacity)

    def add(self, milliseconds):
        if math.isfinite(milliseconds) and milliseconds >= 0:
            self.samples.append(milliseconds)

    def report(self):
        values = sorted(self.samples)
        return {'samples': len(values), **{
            f'p{p}': values[max(0, math.ceil(len(values) * p / 100) - 1)] if values else None
            for p in (50, 95, 99)}}


class EventLoopLag(TimingWindow):
    async def run(self, interval=.1):
        while True:
            expected = time.monotonic() + interval
            await asyncio.sleep(interval)
            self.add(max(0, time.monotonic() - expected) * 1000)
