"""Staged deployment with persistent last-known-good rollback state."""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Dict, Optional


class DeploymentStage(str, Enum):
    REPLAY = "replay"
    SHADOW = "shadow"
    DEMO = "demo"
    TINY_PRODUCTION = "tiny_production"
    PRODUCTION = "production"


_STAGES = tuple(DeploymentStage)
_DIGEST = re.compile(r"^[a-zA-Z0-9._/-]+@sha256:[a-f0-9]{64}$")


class RollbackTriggered(RuntimeError):
    """A candidate failed migration or health gates and was rolled back."""


@dataclass(frozen=True)
class RolloutState:
    stage: Optional[str] = None
    image: Optional[str] = None
    promoted_at: Optional[str] = None
    rollback_at: Optional[str] = None
    failed_candidate: Optional[str] = None


def healthy_snapshot(snapshot: Dict[str, Any], stage: DeploymentStage) -> bool:
    """Require readiness and an explicitly healthy reconciliation result."""
    if stage == DeploymentStage.REPLAY:
        return bool(snapshot.get("smoke_ok"))
    reconciliation = snapshot.get("reconciliation") or {}
    if reconciliation.get("status") not in {"completed", "recoverable_drift"}:
        return False
    if reconciliation.get("discrepancy_count", 0):
        return False
    return bool(snapshot.get("ready"))


class RolloutManager:
    """Promote only one stage at a time and roll back unhealthy candidates."""

    def __init__(self, state_path: Path, *, required_healthy_checks: int = 3) -> None:
        if required_healthy_checks <= 0:
            raise ValueError("required_healthy_checks must be positive")
        self.state_path = Path(state_path)
        self.required_healthy_checks = required_healthy_checks

    def load(self) -> RolloutState:
        if not self.state_path.exists():
            return RolloutState()
        return RolloutState(**json.loads(self.state_path.read_text(encoding="utf-8")))

    def _write(self, state: RolloutState) -> None:
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.state_path.with_suffix(f"{self.state_path.suffix}.tmp")
        temporary.write_text(
            json.dumps(asdict(state), indent=2, sort_keys=True), encoding="utf-8"
        )
        temporary.replace(self.state_path)

    @staticmethod
    def _validate_transition(current: RolloutState, target: DeploymentStage) -> None:
        target_index = _STAGES.index(target)
        if current.stage is None:
            if target != DeploymentStage.REPLAY:
                raise ValueError("A new deployment must begin in replay")
            return
        current_stage = DeploymentStage(current.stage)
        current_index = _STAGES.index(current_stage)
        if target_index not in {current_index, current_index + 1}:
            raise ValueError("Deployments must advance one stage at a time")

    def promote(
        self,
        target: DeploymentStage,
        candidate_image: str,
        *,
        migrate: Callable[[], None],
        deploy: Callable[[str, DeploymentStage], None],
        probe: Callable[[], Dict[str, Any]],
        rollback: Callable[[str, DeploymentStage], None],
    ) -> RolloutState:
        if not _DIGEST.fullmatch(candidate_image):
            raise ValueError("candidate image must be pinned as repository@sha256:digest")
        previous = self.load()
        self._validate_transition(previous, target)
        try:
            migrate()
            deploy(candidate_image, target)
            for _ in range(self.required_healthy_checks):
                if not healthy_snapshot(probe(), target):
                    raise RuntimeError("health or reconciliation gate failed")
        except Exception as exc:
            if previous.image and previous.stage:
                rollback(previous.image, DeploymentStage(previous.stage))
            self._write(RolloutState(
                stage=previous.stage,
                image=previous.image,
                promoted_at=previous.promoted_at,
                rollback_at=datetime.now(timezone.utc).isoformat(),
                failed_candidate=candidate_image,
            ))
            raise RollbackTriggered(str(exc)) from exc
        promoted = RolloutState(
            stage=target.value,
            image=candidate_image,
            promoted_at=datetime.now(timezone.utc).isoformat(),
        )
        self._write(promoted)
        return promoted
