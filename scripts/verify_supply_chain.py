"""Fail CI when runtime dependencies or container bases are mutable."""

from __future__ import annotations

import re
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
DIGEST = re.compile(r"^[^\s]+@sha256:[a-f0-9]{64}$")


def verify() -> None:
    requirements = (ROOT / "requirements.txt").read_text(encoding="utf-8")
    if "kalshi-python-async==3.30.0" not in requirements.splitlines():
        raise SystemExit("Kalshi SDK must remain pinned to the tested 3.30.0 release")

    lock_lines = (ROOT / "requirements.lock").read_text(encoding="utf-8").splitlines()
    packages = [line for line in lock_lines if line and not line[0].isspace() and not line.startswith("#")]
    if not packages or any("==" not in line for line in packages):
        raise SystemExit("requirements.lock contains an unpinned dependency")
    if not any("--hash=sha256:" in line for line in lock_lines):
        raise SystemExit("requirements.lock must contain SHA-256 hashes")

    docker_from = next(
        line.split(maxsplit=1)[1]
        for line in (ROOT / "Dockerfile").read_text(encoding="utf-8").splitlines()
        if line.startswith("FROM ")
    )
    if not DIGEST.fullmatch(docker_from):
        raise SystemExit("Dockerfile base image must be pinned by digest")

    for filename in ("docker-compose.yml", "compose.production.yml"):
        for line in (ROOT / filename).read_text(encoding="utf-8").splitlines():
            stripped = line.strip()
            if stripped.startswith("image: postgres:") and not DIGEST.fullmatch(
                stripped.removeprefix("image: ")
            ):
                raise SystemExit(f"{filename} database image must be pinned by digest")


if __name__ == "__main__":
    verify()
    print("Supply-chain policy checks passed")
