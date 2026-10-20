from pathlib import Path

import pytest

from src.deployment import (
    DeploymentStage,
    RollbackTriggered,
    RolloutManager,
    healthy_snapshot,
)


IMAGE_A = "registry.example/bot@sha256:" + "a" * 64
IMAGE_B = "registry.example/bot@sha256:" + "b" * 64


def _healthy():
    return {
        "ready": True,
        "reconciliation": {"status": "completed", "discrepancy_count": 0},
    }


def test_health_gates_replay_and_connected_stages():
    assert healthy_snapshot({"smoke_ok": True}, DeploymentStage.REPLAY)
    assert not healthy_snapshot({}, DeploymentStage.REPLAY)
    assert healthy_snapshot(_healthy(), DeploymentStage.SHADOW)
    assert healthy_snapshot(
        {"ready": True, "reconciliation": {"status": "recoverable_drift"}},
        DeploymentStage.TINY_PRODUCTION,
    )
    for snapshot in (
        {"ready": False, "reconciliation": {"status": "completed"}},
        {"ready": True, "reconciliation": {"status": "failed"}},
        {"ready": True, "reconciliation": {"status": "completed", "discrepancy_count": 1}},
    ):
        assert not healthy_snapshot(snapshot, DeploymentStage.SHADOW)


def test_rollout_persists_promotion_and_requires_order(tmp_path: Path):
    events = []
    manager = RolloutManager(tmp_path / "state.json", required_healthy_checks=2)
    state = manager.promote(
        DeploymentStage.REPLAY,
        IMAGE_A,
        migrate=lambda: events.append("migrate"),
        deploy=lambda image, stage: events.append((image, stage)),
        probe=lambda: {"smoke_ok": True},
        rollback=lambda image, stage: events.append(("rollback", image, stage)),
    )
    assert state == manager.load()
    assert state.stage == "replay"
    assert events.count("migrate") == 1

    with pytest.raises(ValueError, match="one stage"):
        manager.promote(
            DeploymentStage.TINY_PRODUCTION, IMAGE_B, migrate=lambda: None,
            deploy=lambda *_: None, probe=_healthy, rollback=lambda *_: None,
        )
    with pytest.raises(ValueError, match="pinned"):
        manager.promote(
            DeploymentStage.SHADOW, "registry.example/bot:latest", migrate=lambda: None,
            deploy=lambda *_: None, probe=_healthy, rollback=lambda *_: None,
        )


def test_failed_gate_automatically_rolls_back_last_known_good(tmp_path: Path):
    manager = RolloutManager(tmp_path / "state.json", required_healthy_checks=1)
    manager.promote(
        DeploymentStage.REPLAY, IMAGE_A, migrate=lambda: None,
        deploy=lambda *_: None, probe=lambda: {"smoke_ok": True}, rollback=lambda *_: None,
    )
    rollbacks = []
    with pytest.raises(RollbackTriggered, match="gate failed"):
        manager.promote(
            DeploymentStage.SHADOW, IMAGE_B, migrate=lambda: None,
            deploy=lambda *_: None, probe=lambda: {},
            rollback=lambda image, stage: rollbacks.append((image, stage)),
        )
    state = manager.load()
    assert rollbacks == [(IMAGE_A, DeploymentStage.REPLAY)]
    assert state.image == IMAGE_A
    assert state.failed_candidate == IMAGE_B
    assert state.rollback_at


def test_rollout_constructor_and_initial_stage_validation(tmp_path: Path):
    with pytest.raises(ValueError, match="positive"):
        RolloutManager(tmp_path / "state.json", required_healthy_checks=0)
    manager = RolloutManager(tmp_path / "state.json")
    with pytest.raises(ValueError, match="begin in replay"):
        manager.promote(
            DeploymentStage.SHADOW, IMAGE_A, migrate=lambda: None,
            deploy=lambda *_: None, probe=_healthy, rollback=lambda *_: None,
        )
