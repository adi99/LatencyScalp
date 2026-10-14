"""Isolated lower-threshold SSE measurement. No strategy or order submission imports."""
import asyncio
from collections import deque
import json
import math
import time
import aiohttp


class DropExperiment:
    def __init__(self, min_drop=1.0, baseline=5.0):
        if not all(math.isfinite(v) for v in (min_drop, baseline)) or not 1 <= min_drop < baseline:
            raise ValueError('Require 1 <= min_drop < baseline')
        self.min_drop, self.baseline = min_drop, baseline
        self.frames = self.bytes = self.baseline_signals = self.additional_signals = self.invalid = 0
        self.processing_ms = deque(maxlen=10000)
        self.started = time.monotonic()

    def consume(self, payload):
        start = time.perf_counter()
        self.frames += 1
        self.bytes += len(payload.encode('utf8'))
        try:
            rows = json.loads(payload)
            if isinstance(rows, dict):
                if rows.get('type') == 'error':
                    raise ConnectionError('Pinnodds rejected the shadow stream')
                if rows.get('type') == 'connected':
                    return
                raise ValueError('Expected drop array')
            if not isinstance(rows, list):
                raise ValueError('Expected drop array')
            for row in rows:
                try:
                    before, after = float(row['from_price']), float(row['to_price'])
                    if not (math.isfinite(before) and math.isfinite(after) and before > after > 1):
                        raise ValueError('Invalid prices')
                    drop = 100 * (before - after) / before
                    if drop >= self.baseline:
                        self.baseline_signals += 1
                    elif drop >= self.min_drop:
                        self.additional_signals += 1
                except (TypeError, ValueError, KeyError):
                    self.invalid += 1
        except (TypeError, ValueError):
            self.invalid += 1
        finally:
            self.processing_ms.append((time.perf_counter() - start) * 1000)

    def report(self, execution_quality=None):
        samples = sorted(self.processing_ms)
        elapsed = max(time.monotonic() - self.started, .000001)
        return {'shadow_only': True, 'promotion_allowed': False,
                'min_drop': self.min_drop, 'baseline_min_drop': self.baseline,
                'frames': self.frames, 'bytes': self.bytes, 'elapsed_seconds': elapsed,
                'frames_per_second': self.frames / elapsed,
                'baseline_signals': self.baseline_signals, 'additional_signals': self.additional_signals,
                'invalid_records': self.invalid,
                'processing_p95_ms': samples[math.ceil(len(samples) * .95) - 1] if samples else None,
                'processing_sample_count': len(samples),
                'realized_execution_quality_context': execution_quality,
                'additional_signal_realized_quality': None,
                'limitations': 'Counts are feed candidates, not tradable opportunities. Processing measures this collector only. '
                              'Shadow signals have no realized fills; execution context is not causal evidence for them. '
                              'Require matched venue quotes, markouts and measured strategy load before any promotion.'}


async def collect(experiment, api_key, seconds, recording):
    """One bounded connection, no auto-reconnect or trading-side effects."""
    if not api_key or not math.isfinite(seconds) or not 0 < seconds <= 86400:
        raise ValueError('Dedicated API key and duration in (0, 86400] required')
    try:
        async with asyncio.timeout(seconds) as deadline:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=None, sock_connect=10, sock_read=60),
                                             read_bufsize=8 * 1024 * 1024) as session:
                async with session.get('https://pinnodds.com/odds-drop',
                                       params={'min_drop': experiment.min_drop},
                                       headers={'x-api-key': api_key}, allow_redirects=False) as response:
                    if response.status != 200:
                        raise ConnectionError('Shadow SSE connection rejected')
                    lines = []
                    size = 0
                    async for raw in response.content:
                        line = raw.decode('utf8').rstrip('\r\n')
                        size += len(raw)
                        if size > 8 * 1024 * 1024:
                            raise ValueError('Shadow SSE frame exceeds 8 MiB')
                        if not line:
                            if lines:
                                payload = '\n'.join(lines)
                                experiment.consume(payload)
                                recording.write(json.dumps({'received_at': time.time(), 'payload': json.loads(payload)}) + '\n')
                            lines, size = [], 0
                        elif line.startswith('data:'):
                            lines.append(line[5:].lstrip(' '))
                    raise ConnectionError('Shadow SSE disconnected; run is incomplete')
    except TimeoutError:
        # Only the experiment deadline is a successful bounded completion.
        if not deadline.expired():
            raise
