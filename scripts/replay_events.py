"""Replay a durable capture through application-supplied live handlers.

The factory is an import path (``package.module:function``).  It receives the
simulated clock and must return either a bot accepted by ``ReplayRunner.from_bot``
or a mapping of event-type names to the same callbacks used in production.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import importlib
import inspect
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.replay import ReplayRunner, SimulatedClock
from src.storage import TransactionalLedger


def _load_factory(import_path: str):
    module_name, separator, function_name = import_path.partition(":")
    if not separator:
        raise ValueError("Factory must use package.module:function syntax")
    return getattr(importlib.import_module(module_name), function_name)


async def replay(database_url: str, session_id: str, factory_path: str) -> dict:
    ledger = TransactionalLedger(database_url)
    await ledger.initialize()
    try:
        events = await ledger.list_captured_events(session_id)
        if not events:
            raise RuntimeError(f"No captured events found for session {session_id!r}")
        clock = SimulatedClock()
        target = _load_factory(factory_path)(clock=clock)
        if inspect.isawaitable(target):
            target = await target
        runner = (
            ReplayRunner(target, clock=clock)
            if isinstance(target, dict)
            else ReplayRunner.from_bot(target, clock=clock)
        )
        # Ledger retention may have removed the session's oldest events;
        # replay then starts partway through (src/storage/retention.py).
        trimmed = await ledger.capture_trim(session_id)
        if trimmed:
            print(f"Warning: retention removed {trimmed['trimmed_events']} earlier events of this "
                  f"session (through {trimmed['trimmed_through']}); replay starts partway through.",
                  file=sys.stderr)
        processed = await runner.run(events)
        orders = list(getattr(getattr(target, "executor", None), "deterministic_orders", []))
        canonical = json.dumps(orders, sort_keys=True, separators=(",", ":"))
        return {
            "session_id": session_id,
            "processed_events": processed,
            "capture_incomplete": runner.capture_incomplete,
            "capture_trimmed": trimmed,
            "orders": orders,
            "orders_sha256": hashlib.sha256(canonical.encode("utf-8")).hexdigest(),
        }
    finally:
        await ledger.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database-url", required=True)
    parser.add_argument("--session-id", required=True)
    parser.add_argument("--factory", required=True)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    result = asyncio.run(replay(args.database_url, args.session_id, args.factory))
    rendered = json.dumps(result, indent=2, sort_keys=True)
    if args.output:
        args.output.write_text(rendered + "\n", encoding="utf-8")
    else:
        print(rendered)


if __name__ == "__main__":
    main()
