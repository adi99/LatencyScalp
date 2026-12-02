"""Offline startup smoke test used by CI and staged deployment gates."""

from __future__ import annotations

import asyncio
import importlib.metadata
import json
import os
import sys
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


async def smoke() -> dict:
    with tempfile.TemporaryDirectory(prefix="latencyscalp-smoke-") as directory:
        os.environ.update({
            "OPERATING_MODE": "replay",
            "DEPLOYMENT_STAGE": "replay",
            "INSTANCE_ROLE": "standby",
            "SECRET_PROVIDER": "environment",
            "REPLAY_CAPTURE_SESSION_ID": "startup-smoke",
            "REPLAY_STRATEGY_FACTORY": "scripts.startup_smoke:smoke",
        })
        from config import Config
        from src.storage import TransactionalLedger

        errors = Config.validate()
        if errors:
            raise RuntimeError(f"startup configuration failed: {errors}")
        # Exercise the schema without opening the real project ledger.
        ledger = TransactionalLedger(f"sqlite+aiosqlite:///{Path(directory, 'ledger.db').as_posix()}")
        await ledger.initialize()
        await ledger.close()
        sdk_version = importlib.metadata.version("kalshi-python-async")
        if sdk_version != "3.30.0":
            raise RuntimeError(f"unexpected Kalshi SDK version: {sdk_version}")
        return {"smoke_ok": True, "kalshi_sdk": sdk_version, "schema": "ready"}


if __name__ == "__main__":
    print(json.dumps(asyncio.run(smoke()), sort_keys=True))
