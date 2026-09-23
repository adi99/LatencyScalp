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
    """Records normalized events in observed order without blocking sync callbacks."""

    def __init__(
        self, ledger: TransactionalLedger, *, capture_session_id: str,
        config_version: str, code_commit_sha: str, enabled: bool = True,
    ):
        self.ledger = ledger
        self.capture_session_id = capture_session_id
        self.config_version = config_version
        self.code_commit_sha = code_commit_sha
        self.enabled = enabled
        self._counter = 0
        self._lock = asyncio.Lock()
        self._tasks: set[asyncio.Task] = set()
        if enabled:
            ledger.configure_capture(capture_session_id, config_version, code_commit_sha)

    def _event_id(self, source: str, event_type: str) -> str:
        self._counter += 1
        return f"{source}:{event_type}:{self._counter:020d}"

    async def capture(
        self, event_type: str, *, source: str, payload: Dict[str, Any],
        normalized: Optional[Dict[str, Any]] = None,
        event_id: Optional[str] = None, wall_time: Optional[datetime] = None,
        monotonic_ns: Optional[int] = None,
    ) -> bool:
        if not self.enabled:
            return False
        async with self._lock:
            event_id = event_id or self._event_id(source, event_type)
            return await self.ledger.append_captured_event({
                "capture_session_id": self.capture_session_id,
                "event_id": event_id, "event_type": event_type, "source": source,
                "payload": payload, "normalized": normalized if normalized is not None else payload,
                "config_version": self.config_version,
                "code_commit_sha": self.code_commit_sha,
                "wall_time": wall_time or datetime.now(timezone.utc),
                "monotonic_ns": monotonic_ns if monotonic_ns is not None else time.monotonic_ns(),
            })

    def capture_nowait(self, event_type: str, **kwargs: Any) -> None:
        if not self.enabled:
            return
        try:
            task = asyncio.create_task(self.capture(event_type, **kwargs))
        except RuntimeError:
            logger.exception("Could not schedule deterministic event capture")
            return
        self._tasks.add(task)
        task.add_done_callback(self._capture_done)

    def _capture_done(self, task: asyncio.Task) -> None:
        self._tasks.discard(task)
        try:
            task.result()
        except asyncio.CancelledError:
            pass
        except Exception:
            logger.exception("Deterministic event capture failed")

    async def record_session(self, config_snapshot: Dict[str, Any], mode: str) -> None:
        await self.capture(
            "capture_session", source="runtime",
            payload={"mode": mode, "configuration": config_snapshot},
            normalized={"mode": mode, "configuration": config_snapshot},
            event_id="session:metadata",
        )

    async def drain(self) -> None:
        if self._tasks:
            await asyncio.gather(*tuple(self._tasks), return_exceptions=True)
