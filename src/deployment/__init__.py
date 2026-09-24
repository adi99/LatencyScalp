"""Staged, health-gated deployment primitives."""

from .rollout import (
    DeploymentStage,
    RollbackTriggered,
    RolloutManager,
    RolloutState,
    healthy_snapshot,
)

__all__ = [
    "DeploymentStage", "RollbackTriggered", "RolloutManager", "RolloutState",
    "healthy_snapshot",
]
