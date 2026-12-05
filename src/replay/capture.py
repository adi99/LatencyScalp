"""Append-only normalized event capture for deterministic strategy replay."""

from __future__ import annotations

import asyncio
import hashlib
import json
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

from src.storage.ledger import TransactionalLedger, json_safe
from src.utils.logger import get_logger

logger = get_logger(__name__)

_SECRET_MARKERS = ("KEY", "TOKEN", "PASSWORD", "SECRET", "PRIVATE")


def safe_configuration_snapshot(config: Any) -> Dict[str, Any]:
    """Return deterministic non-secret uppercase configuration values."""
    snapshot = {}
    for name in sorted(name for name in dir(config) if name.isupper()):
        if any(marker in name for marker in _SECRET_MARKERS):
            continue
        value = getattr(config, name)
        if callable(value):
            continue
        snapshot[name] = json_safe(value)
    return snapshot


def configuration_fingerprint(config: Any) -> tuple[str, Dict[str, Any]]:
    snapshot = safe_configuration_snapshot(config)
    encoded = json.dumps(snapshot, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest(), snapshot


def git_commit_sha(project_root: Path) -> str:
    try:
        return subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=project_root,
            check=True, capture_output=True, text=True, timeout=5,
        ).stdout.strip()
    except Exception:
        return "unknown"


class DeterministicEventRecorder:
    """Records normalized events in observed order without blocking callers.

    ``capture`` only enqueues: a single writer task commits events in ordered
    batches, so the strategy hot path never waits on the database. The queue
    is bounded; an event that does not fit is dropped and counted, and the
    session is marked incomplete in the log rather than presented as a full
    capture. ``drain`` flushes what is queued, within a time limit.
    """

    def __init__(
        self, ledger: TransactionalLedger, *, capture_session_id: str,
        config_version: str, code_commit_sha: str, enabled: bool = True,
        max_queue: int = 50_000, batch_size: int = 500,
    ):
        self.ledger = ledger
        self.capture_session_id = capture_session_id
        self.config_version = config_version
        self.code_commit_sha = code_commit_sha
        self.enabled = enabled
        self.batch_size = batch_size
        self._counter = 0
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=max_queue)
        self._writer: Optional[asyncio.Task] = None
        self.dropped_events = 0
        self.write_failures = 0
        self._incomplete_recorded = False
        if enabled:
            ledger.configure_capture(capture_session_id, config_version, code_commit_sha)

    def _event_id(self, source: str, event_type: str) -> str:
        self._counter += 1
        return f"{source}:{event_type}:{self._counter:020d}"

    def _enqueue(
        self, event_type: str, *, source: str, payload: Dict[str, Any],
        normalized: Optional[Dict[str, Any]] = None,
        event_id: Optional[str] = None, wall_time: Optional[datetime] = None,
        monotonic_ns: Optional[int] = None,
    ) -> bool:
        if not self.enabled:
            return False
        # Clocks are taken when the event is observed, not when it is written.
        event = {
            "capture_session_id": self.capture_session_id,
            "event_id": event_id or self._event_id(source, event_type),
            "event_type": event_type, "source": source,
            "payload": payload, "normalized": normalized if normalized is not None else payload,
            "config_version": self.config_version,
            "code_commit_sha": self.code_commit_sha,
            "wall_time": wall_time or datetime.now(timezone.utc),
            "monotonic_ns": monotonic_ns if monotonic_ns is not None else time.monotonic_ns(),
        }
        try:
            self._queue.put_nowait(event)
        except asyncio.QueueFull:
            self.dropped_events += 1
            if self.dropped_events == 1 or self.dropped_events % 1000 == 0:
                logger.warning(
                    "Event capture queue full; %s events dropped, capture session %s "
                    "is incomplete", self.dropped_events, self.capture_session_id,
                )
            return False
        self._ensure_writer()
        return True

    def _ensure_writer(self) -> None:
        if self._writer is not None and not self._writer.done():
            return
        try:
            self._writer = asyncio.get_running_loop().create_task(self._write_loop())
        except RuntimeError:
            logger.exception("Could not start deterministic event capture writer")

    async def capture(self, event_type: str, **kwargs: Any) -> bool:
        """Queue an event; True when it was accepted for the capture log."""
        return self._enqueue(event_type, **kwargs)

    def capture_nowait(self, event_type: str, **kwargs: Any) -> None:
        self._enqueue(event_type, **kwargs)

    async def _write_loop(self) -> None:
        while True:
            batch = [await self._queue.get()]
            while len(batch) < self.batch_size and not self._queue.empty():
                batch.append(self._queue.get_nowait())
            try:
                await self.ledger.append_captured_events(batch)
            except asyncio.CancelledError:
                raise
            except Exception:
                self.write_failures += len(batch)
                logger.exception("Deterministic event capture failed for %s events", len(batch))
            finally:
                for _ in batch:
                    self._queue.task_done()

    async def record_session(self, config_snapshot: Dict[str, Any], mode: str) -> None:
        await self.capture(
            "capture_session", source="runtime",
            payload={"mode": mode, "configuration": config_snapshot},
            normalized={"mode": mode, "configuration": config_snapshot},
            event_id="session:metadata",
        )
        if config_snapshot.get("KALSHI_ORDERBOOK_CAPTURE_ENABLED") is False:
            await self.capture(
                "capture_incomplete", source="runtime", event_id="session:orderbook_capture_disabled",
                payload={"reason": "Kalshi order book recording disabled"},
            )

    async def drain(self, timeout: float = 10.0) -> bool:
        """Flush queued events; return True if everything was written.

        Bounded so shutdown always proceeds to release the writer lease. On
        timeout or loss the capture is marked incomplete for replay.
        """
        complete = True
        if self._writer is not None and not self._writer.done():
            try:
                await asyncio.wait_for(self._queue.join(), timeout=timeout)
            except asyncio.TimeoutError:
                complete = False
                logger.critical(
                    "Event capture drain timed out after %.1fs with %s events unwritten; "
                    "capture session %s is incomplete",
                    timeout, self._queue.qsize(), self.capture_session_id,
                )
        unwritten = self._queue.qsize()
        if self.dropped_events or self.write_failures or unwritten:
            complete = False
            await self._record_incomplete(unwritten)
        if self._writer is not None:
            self._writer.cancel()
            await asyncio.gather(self._writer, return_exceptions=True)
            self._writer = None
        return complete

    async def _record_incomplete(self, unwritten: int) -> None:
        """Persist a marker so replay can tell this capture has holes."""
        if not self.enabled or self._incomplete_recorded:
            return
        self._incomplete_recorded = True
        details = {"dropped_events": self.dropped_events,
                   "write_failures": self.write_failures, "unwritten_events": unwritten}
        try:
            await self.ledger.append_captured_events([{
                "capture_session_id": self.capture_session_id,
                "event_id": "session:incomplete", "event_type": "capture_incomplete",
                "source": "runtime", "payload": details, "normalized": details,
                "config_version": self.config_version, "code_commit_sha": self.code_commit_sha,
                "wall_time": datetime.now(timezone.utc), "monotonic_ns": time.monotonic_ns(),
            }])
        except Exception:
            logger.exception("Could not record incomplete capture marker")
