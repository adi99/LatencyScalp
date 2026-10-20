"""Persist execution-quality samples so a stopped run can still qualify a latency baseline.

Samples are written in the background, like latency observations. A sample that
cannot be queued or written makes the run's evidence incomplete: the recorder
then writes a ``gap`` marker, and a run with a gap never qualifies a baseline.
"""
from __future__ import annotations

import asyncio
import time
from typing import Any, Dict, Optional

from ..utils.logger import get_logger

logger = get_logger(__name__)

GAP_KIND = 'gap'
BATCH_SIZE = 500


class ExecutionSampleRecorder:
    def __init__(self, ledger, *, run_id: str, mode: str, dashboard_revision: Optional[str],
                 trading_venues: str, maxsize: int = 4096):
        self.ledger = ledger
        self.run = {'run_id': run_id, 'mode': mode, 'dashboard_revision': dashboard_revision,
                    'trading_venues': trading_venues}
        self.queue: asyncio.Queue = asyncio.Queue(maxsize=maxsize)
        self.worker: Optional[asyncio.Task] = None
        self.failures = 0
        self._gap_recorded = False

    def __call__(self, kind: str, sample_id: str, details: Dict[str, Any]) -> None:
        sample = {'sample_id': sample_id, 'run_id': self.run['run_id'], 'kind': kind,
                  'details': {**self.run, **details, 'observed_at': time.time()}}
        try:
            self.queue.put_nowait(sample)
        except asyncio.QueueFull:
            self.failures += 1
            logger.warning('Execution sample queue full; run %s cannot qualify a latency baseline',
                           self.run['run_id'])

    async def start(self) -> None:
        if self.worker is None:
            self.worker = asyncio.create_task(self._publish())

    async def stop(self) -> None:
        if self.worker is None:
            return
        # Bounded drain: telemetry must not hold shutdown indefinitely.
        try:
            await asyncio.wait_for(self.queue.join(), timeout=2)
        except asyncio.TimeoutError:
            self.failures += 1
        self.worker.cancel()
        await asyncio.gather(self.worker, return_exceptions=True)
        self.worker = None
        await self._record_gap()

    async def _publish(self) -> None:
        while True:
            # Everything queued goes in one transaction, so a backlog drains fast.
            batch = [await self.queue.get()]
            while len(batch) < BATCH_SIZE and not self.queue.empty():
                batch.append(self.queue.get_nowait())
            try:
                await self.ledger.record_execution_samples(batch)
            except Exception:
                self.failures += len(batch)
                logger.exception('Could not persist %d execution samples', len(batch))
            finally:
                for _ in batch:
                    self.queue.task_done()
            await self._record_gap()

    async def _record_gap(self) -> None:
        """Mark the run incomplete once; a failed marker is retried on the next sample."""
        if not self.failures or self._gap_recorded:
            return
        try:
            await self.ledger.record_execution_samples([{
                'sample_id': f"{GAP_KIND}:{self.run['run_id']}", 'run_id': self.run['run_id'], 'kind': GAP_KIND,
                'details': {**self.run, 'failures': self.failures, 'observed_at': time.time()}}])
            self._gap_recorded = True
        except Exception:
            logger.exception('Could not record the execution-sample gap for run %s', self.run['run_id'])
