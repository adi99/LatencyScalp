"""Promote an immutable image through a health-gated deployment stage."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.deployment import DeploymentStage, RolloutManager, LatencyValidationPolicy
from src.deployment.latency_gates import LatencyBudgets


def _run_compose(compose_file: Path, environment: dict, *arguments: str) -> None:
    subprocess.run(
        ["docker", "compose", "-f", str(compose_file), *arguments],
        cwd=PROJECT_ROOT,
        env=environment,
        check=True,
    )


def _probe(url: str) -> dict:
    from src.utils.secrets import SecretResolver
    token = os.getenv('CONTROL_PLANE_TOKEN') or SecretResolver('file').value('CONTROL_PLANE_TOKEN')
    if not token:
        raise RuntimeError('Configure CONTROL_PLANE_TOKEN or CONTROL_PLANE_TOKEN_FILE for deployment probes')
    request = urllib.request.Request(url, headers={'Authorization': 'Bearer ' + token})
    with urllib.request.urlopen(request, timeout=5) as response:
        return json.loads(response.read().decode("utf-8"))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=[stage.value for stage in DeploymentStage])
    parser.add_argument("image", help="Immutable repository@sha256:digest reference")
    parser.add_argument("--compose-file", type=Path, default=PROJECT_ROOT / "compose.production.yml")
    parser.add_argument("--state-file", type=Path, default=PROJECT_ROOT / ".deploy" / "state.json")
    parser.add_argument("--status-url", default="http://127.0.0.1:9090/status")
    parser.add_argument("--healthy-checks", type=int, default=3)
    parser.add_argument("--health-interval", type=float, default=5.0)
    parser.add_argument('--require-latency-evidence', action='store_true')
    parser.add_argument('--latency-min-signals', type=int, default=1)
    parser.add_argument('--latency-min-fills', type=int, default=1)
    parser.add_argument('--latency-max-uncertain-fraction', type=float, default=0.0)
    parser.add_argument('--latency-max-p95-ms', type=float)
    parser.add_argument('--latency-budgets', type=Path, help='Calibrated LatencyBudgets JSON')
    parser.add_argument('--clock-evidence', type=Path, help='Fresh JSON written by the host time-sync monitor')
    args = parser.parse_args()
    manager = RolloutManager(args.state_file, required_healthy_checks=args.healthy_checks)
    environment = dict(os.environ)
    latency_policy = LatencyValidationPolicy(
        min_signals=args.latency_min_signals, min_fill_samples=args.latency_min_fills,
        max_uncertain_fraction=args.latency_max_uncertain_fraction,
        max_alert_to_fill_p95_ms=args.latency_max_p95_ms,
    ) if args.require_latency_evidence or args.latency_budgets else None
    budgets = LatencyBudgets(**json.loads(args.latency_budgets.read_text())) if args.latency_budgets else None
    if args.stage in ('tiny_production', 'production') and not budgets:
        parser.error('Production requires --latency-budgets and --clock-evidence')
    if budgets and not args.clock_evidence:
        parser.error('--latency-budgets requires --clock-evidence')

    def env_for(image: str, stage: DeploymentStage) -> dict:
        values = dict(environment)
        values["BOT_IMAGE"] = image
        values["DEPLOYMENT_STAGE"] = stage.value
        values["OPERATING_MODE"] = {
            "replay": "replay", "shadow": "shadow",
            "tiny_production": "live", "production": "live",
        }[stage.value]
        return values

    target = DeploymentStage(args.stage)
    active_environment = env_for(args.image, target)

    def migrate() -> None:
        _run_compose(
            args.compose_file, active_environment, "run", "--rm", "kalshi-bot",
            "python", "scripts/migrate.py",
        )

    def deploy(image: str, stage: DeploymentStage) -> None:
        _run_compose(args.compose_file, env_for(image, stage), "up", "-d", "--wait")

    def probe() -> dict:
        snapshot = _probe(args.status_url)
        if args.clock_evidence:
            snapshot['clock_sync'] = json.loads(args.clock_evidence.read_text())
        time.sleep(max(args.health_interval, 0))
        return snapshot

    def rollback(image: str, stage: DeploymentStage) -> None:
        _run_compose(args.compose_file, env_for(image, stage), "up", "-d", "--wait")

    state = manager.promote(
        target, args.image, migrate=migrate, deploy=deploy, probe=probe,
        rollback=rollback,
        latency_policy=latency_policy,
        latency_budgets=budgets,
    )
    print(json.dumps({"stage": state.stage, "image": state.image}, sort_keys=True))


if __name__ == "__main__":
    main()
