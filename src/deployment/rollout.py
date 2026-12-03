"""Staged deployment with persistent last-known-good rollback state."""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Dict, Optional
from .latency_gates import LatencyBudgets


class DeploymentStage(str, Enum):
    REPLAY = "replay"
    SHADOW = "shadow"
    PRODUCTION = "production"


_STAGES = tuple(DeploymentStage)
_LEGACY_LIVE_STAGE = "tiny_production"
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


@dataclass(frozen=True)
class LatencyValidationPolicy:
    """Explicit evidence gate; thresholds must reflect measured bot targets."""
    min_signals: int = 1
    min_fill_samples: int = 1
    max_uncertain_fraction: float = 0.0
    max_alert_to_fill_p95_ms: Optional[float] = None

    def __post_init__(self):
        if self.min_signals < 1 or self.min_fill_samples < 1:
            raise ValueError('Evidence sample requirements must be positive')
        if not 0 <= self.max_uncertain_fraction <= 1:
            raise ValueError('Uncertain fraction must be between zero and one')
        if self.max_alert_to_fill_p95_ms is not None and self.max_alert_to_fill_p95_ms <= 0:
            raise ValueError('Latency budget must be positive')

    def accepts(self, report: Dict[str, Any], stage: DeploymentStage) -> bool:
        if report.get('signal_count', 0) < self.min_signals:
            return False
        if (report.get('evidence_incomplete') or report.get('incomplete_signals') or
                report.get('dropped_events') or report.get('persistence_failures')):
            return False
        expected_mode = 'live' if stage == DeploymentStage.PRODUCTION else stage.value
        modes = report.get('modes') or [report.get('mode')]
        if modes != [expected_mode]:
            return False
        if stage == DeploymentStage.SHADOW:
            return report.get('outcomes', {}).get('shadow', 0) > 0 and report.get('submitted_orders', 0) == 0
        submitted = report.get('submitted_orders', 0)
        if not submitted:
            return False
        if report.get('confirmed_orders', 0) != submitted:
            return False
        outcomes = report.get('outcomes', {})
        if (outcomes.get('uncertain', 0) + outcomes.get('pending', 0)) / submitted > self.max_uncertain_fraction:
            return False
        samples = report.get('latency_ms', {}).get('alert_to_first_fill', {})
        if samples.get('samples', 0) < self.min_fill_samples:
            return False
        p95 = samples.get('p95')
        return p95 is not None and (self.max_alert_to_fill_p95_ms is None or p95 <= self.max_alert_to_fill_p95_ms)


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
    """Promote through replay and production with an optional shadow stage."""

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
        current_stage = (DeploymentStage.PRODUCTION if current.stage == _LEGACY_LIVE_STAGE
                         else DeploymentStage(current.stage))
        if current_stage == DeploymentStage.REPLAY and target == DeploymentStage.PRODUCTION:
            return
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
        rollback: Callable[[str, DeploymentStage | str], None],
        latency_policy: Optional[LatencyValidationPolicy] = None,
        latency_budgets: Optional[LatencyBudgets] = None,
    ) -> RolloutState:
        if not _DIGEST.fullmatch(candidate_image):
            raise ValueError("candidate image must be pinned as repository@sha256:digest")
        previous = self.load()
        self._validate_transition(previous, target)
        if target == DeploymentStage.PRODUCTION and (
                latency_policy is None or latency_budgets is None):
            raise ValueError('Production promotion requires calibrated latency budgets and evidence policy')
        try:
            migrate()
            deploy(candidate_image, target)
            for _ in range(self.required_healthy_checks):
                snapshot = probe()
                if not healthy_snapshot(snapshot, target):
                    raise RuntimeError("health or reconciliation gate failed")
                if latency_policy is not None and target != DeploymentStage.REPLAY:
                    if not latency_policy.accepts(snapshot.get('latency_timing') or {}, target):
                        raise RuntimeError('latency evidence gate failed')
                if latency_budgets is not None and target != DeploymentStage.REPLAY:
                    failures = latency_budgets.failures(snapshot, shadow=target == DeploymentStage.SHADOW)
                    if failures:
                        raise RuntimeError('latency budget gate failed: ' + '; '.join(failures))
        except Exception as exc:
            if previous.image and previous.stage:
                # Old images still expect their original stage on rollback.
                previous_stage = (previous.stage if previous.stage == _LEGACY_LIVE_STAGE
                                  else DeploymentStage(previous.stage))
                rollback(previous.image, previous_stage)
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
