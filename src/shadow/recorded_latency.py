"""Paper-order round trip measured on this machine.

Shadow mode reads the acknowledgement latencies the newest live run persisted
in the live ledger (``execution_samples``, ``kind='ack'``) and uses a percentile
of them as the Kalshi round trip. With fewer than ``MIN_SAMPLES`` it falls back
to the configured ``SHADOW_KALSHI_LATENCY_MS``. Run once at startup; the value
then stays fixed (the existing lognormal jitter still applies per order).

The live ledger is opened read-only (``mode=ro``) and never created or written.
"""
from __future__ import annotations

import json
import math
import sqlite3
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from ..strategy.execution_quality import _percentile
from ..utils.logger import get_logger

logger = get_logger(__name__)

MIN_SAMPLES = 20
# Runs whose acknowledgement times reflect a real exchange round trip.
RECORDED_MODES = ("live", "demo")
# Kalshi is the only venue. Samples from retired venues (Polymarket's ``PM-``
# tickers, in ledgers from older versions) are not Kalshi round trips.
RETIRED_PREFIXES = ("PM-",)


def _ledger_path(ledger_url: str) -> Path:
    from ..storage.sqlite import sqlite_database_path
    return Path(sqlite_database_path(ledger_url)).expanduser()


def recorded_ack_samples(ledger_url: str) -> Tuple[Optional[str], List[float]]:
    """The newest live run's Kalshi acknowledgement latencies, in ms.

    Returns ``(run_id, samples)``, or ``(None, [])`` when the ledger, the table
    or a recorded run is missing. Never creates the ledger.
    """
    path = _ledger_path(ledger_url)
    if not path.is_file():
        return None, []
    # mode=ro cannot create a missing database or write to an existing one.
    db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.5)
    try:
        db.execute("PRAGMA query_only=ON")
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='execution_samples'").fetchone() is None:
            return None, []
        modes = ",".join("?" for _ in RECORDED_MODES)
        latest = db.execute(
            "SELECT run_id FROM execution_samples WHERE kind='ack' "
            f"AND json_extract(details, '$.mode') IN ({modes}) ORDER BY sequence DESC LIMIT 1",
            RECORDED_MODES).fetchone()
        if latest is None:
            return None, []
        run_id = latest[0]
        rows = db.execute("SELECT details FROM execution_samples WHERE run_id=? AND kind='ack' ORDER BY sequence",
                          (run_id,)).fetchall()
    finally:
        db.close()
    samples = []
    for (raw,) in rows:
        try:
            details = json.loads(raw) if isinstance(raw, str) else raw
            ticker = str(details.get("ticker") or "")
            value = float(details["latency_ms"])
        except (TypeError, ValueError, KeyError, AttributeError):
            continue
        if ticker.startswith(RETIRED_PREFIXES) or not math.isfinite(value) or value < 0:
            continue
        samples.append(value)
    return run_id, samples


def resolve_paper_latency(*, configured_ms: float, ledger_url: str, percentile: float,
                          min_samples: int = MIN_SAMPLES) -> Dict[str, Any]:
    """Effective paper round trip per venue, and where each value came from."""
    result: Dict[str, Any] = {
        "latency_ms": {"kalshi": float(configured_ms)},
        "source": {"kalshi": "configured"},
        "percentile": float(percentile),
        "samples": {"kalshi": 0},
        "recorded_run_id": None,
    }
    try:
        run_id, samples = recorded_ack_samples(ledger_url)
    except (sqlite3.Error, ValueError) as exc:
        logger.warning("Could not read recorded ack latencies from the live ledger (%s); "
                       "paper Kalshi round trip uses configured %.1f ms", exc, configured_ms)
        return result
    result["samples"]["kalshi"] = len(samples)
    result["recorded_run_id"] = run_id
    if len(samples) < min_samples:
        logger.warning("Paper Kalshi round trip: %.1f ms (configured; recorded run %s has %d ack samples, "
                       "fewer than %d)", configured_ms, run_id or "none", len(samples), min_samples)
        return result
    value = _percentile(samples, percentile / 100.0)
    result["latency_ms"]["kalshi"] = value
    result["source"]["kalshi"] = "recorded"
    logger.info("Paper Kalshi round trip: %.1f ms (recorded p%g of %d ack samples from run %s)",
                value, percentile, len(samples), run_id)
    return result
