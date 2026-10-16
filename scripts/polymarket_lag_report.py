"""Summarize the Polymarket lag observer's records: is Polymarket worth trading?

Read-only: reads the JSON lines written when POLYMARKET_OBSERVER_ENABLED=true
(default ./data/polymarket_observations.jsonl) and never contacts an exchange.

Each record is one Pinnodds alert matched to a Polymarket game; each outcome in
it is counted once. The decisive numbers:

- ``tradeable at receipt``: the bot's entry rule (net edge after spread and
  round-trip taker fees >= MIN_EDGE_THRESHOLD, spread <= MAX_BID_ASK_SPREAD)
  held on Polymarket when the alert arrived.
- ``survived sports delay``: of those, how often the receipt ask was still
  offered after the market's ``secondsDelay``, the time Polymarket holds a
  marketable sports order before matching it. This approximates how often an
  order sent at receipt could still fill; it ignores network time and queue
  position, so treat it as an upper bound.
- ``gap closed`` percentiles: how long the edge lasted.

Where the Kalshi market for the same outcome was known, the same rule is
reported for Kalshi at receipt for comparison.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections import Counter
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

DEFAULT_PATH = Path("data/polymarket_observations.jsonl")


def read_records(path: Path) -> List[Dict[str, Any]]:
    records = []
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                records.append(json.loads(line))
            except ValueError:
                continue
    return records


def percentile(values: List[float], fraction: float) -> Optional[float]:
    if not values:
        return None
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, max(0, math.ceil(fraction * len(ordered)) - 1))]


def _rate(part: int, whole: int) -> str:
    return f"{part}/{whole} ({part / whole:.1%})" if whole else "0/0"


def summarize(records: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
    outcomes = 0
    ready = tradeable = survived = delay_known = 0
    kalshi_compared = kalshi_tradeable = both_tradeable = 0
    gap_closed: List[float] = []
    first_change: List[float] = []
    edges: List[float] = []
    delays: Counter = Counter()
    sports: Counter = Counter()
    stats: Dict[str, Any] = {}
    observations = 0
    execution_known = execution_survived = 0
    for record in records:
        if record.get("type") == "stats":
            stats = record
            continue
        if record.get("type") != "observation":
            continue
        observations += 1
        sports[record.get("sport") or "unknown"] += 1
        for track in (record.get("outcomes") or {}).values():
            outcomes += 1
            receipt = (track.get("samples") or [{}])[0]
            ready += bool(receipt.get("ready"))
            delays[track.get("seconds_delay")] += 1
            if receipt.get("edge") is not None:
                edges.append(receipt["edge"])
            if track.get("first_ask_change_ms") is not None:
                first_change.append(track["first_ask_change_ms"])
            if track.get("tradeable_at_receipt"):
                tradeable += 1
                if track.get('survived_execution_horizon') is not None:
                    execution_known += 1
                    execution_survived += bool(track['survived_execution_horizon'])
                if track.get("gap_closed_ms") is not None:
                    gap_closed.append(track["gap_closed_ms"])
                if track.get("survived_delay") is not None:
                    delay_known += 1
                    survived += bool(track["survived_delay"])
            kalshi = track.get("kalshi")
            if kalshi:
                kalshi_compared += 1
                kalshi_tradeable += bool(kalshi.get("tradeable_at_receipt"))
                both_tradeable += bool(kalshi.get("tradeable_at_receipt") and track.get("tradeable_at_receipt"))
    return {
        "observations": observations, "outcomes": outcomes, "book_ready_at_receipt": ready,
        "execution_horizon_known": execution_known, "survived_execution_horizon": execution_survived,
        "tradeable_at_receipt": tradeable, "survived_delay": survived, "delay_known": delay_known,
        "gap_closed_ms": {p: percentile(gap_closed, p / 100) for p in (50, 90)},
        "gap_open_at_window_end": tradeable - len(gap_closed),
        "first_ask_change_ms": {p: percentile(first_change, p / 100) for p in (50, 90)},
        "receipt_edge": {p: percentile(edges, p / 100) for p in (50, 90, 99)},
        "seconds_delay": dict(delays), "sports": dict(sports),
        "kalshi_compared": kalshi_compared, "kalshi_tradeable": kalshi_tradeable,
        "both_tradeable": both_tradeable, "observer_stats": stats,
    }


def render(summary: Dict[str, Any]) -> str:
    s = summary
    stats = s["observer_stats"]
    lines = ["Polymarket lag observation", "=" * 40]
    if stats:
        alerts = stats.get("alerts", 0)
        lines.append(f"Alerts seen:              {alerts}")
        lines.append(f"Matched to Polymarket:    {_rate(stats.get('matched', 0), alerts)}")
        reasons = {k: v for k, v in stats.items()
                   if k in {"no_match", "ambiguous_match", "outcome_structure_mismatch",
                            "catalog_not_ready", "missing_start_time", "dropped_capacity"} and v}
        if reasons:
            lines.append(f"Not observed:             {reasons}")
    lines += [
        f"Observations / outcomes:  {s['observations']} / {s['outcomes']}",
        f"Book ready at receipt:    {_rate(s['book_ready_at_receipt'], s['outcomes'])}",
        f"Tradeable at receipt:     {_rate(s['tradeable_at_receipt'], s['outcomes'])}",
        f"Survived sports delay:    {_rate(s['survived_delay'], s['delay_known'])}",
        f"Survived full horizon:    {_rate(s['survived_execution_horizon'], s['execution_horizon_known'])} (observational, not fills)",
        f"Gap closed p50 / p90 ms:  {s['gap_closed_ms'][50]} / {s['gap_closed_ms'][90]}"
        f"  (still open at window end: {s['gap_open_at_window_end']})",
        f"First ask move p50/p90 ms:{s['first_ask_change_ms'][50]} / {s['first_ask_change_ms'][90]}",
        f"Receipt edge p50/p90/p99: {s['receipt_edge'][50]} / {s['receipt_edge'][90]} / {s['receipt_edge'][99]}",
        f"Sports delay (s) counts:  {s['seconds_delay']}",
        f"Sports:                   {s['sports']}",
    ]
    if s["kalshi_compared"]:
        lines += [
            "",
            "Same outcome on Kalshi (at receipt)",
            f"Tradeable on Kalshi:      {_rate(s['kalshi_tradeable'], s['kalshi_compared'])}",
            f"Tradeable on both:        {_rate(s['both_tradeable'], s['kalshi_compared'])}",
        ]
    if not s["tradeable_at_receipt"]:
        lines += ["", "No Polymarket outcome met the entry rule at receipt."]
    return "\n".join(lines)


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("path", nargs="?", type=Path, default=DEFAULT_PATH)
    parser.add_argument("--json", action="store_true", help="print the summary as JSON")
    args = parser.parse_args(argv)
    if not args.path.is_file():
        print(f"No observations at {args.path}. Set POLYMARKET_OBSERVER_ENABLED=true and run "
              "the bot in shadow mode first.", file=sys.stderr)
        return 1
    summary = summarize(read_records(args.path))
    print(json.dumps(summary, indent=2, default=str) if args.json else render(summary))
    return 0


if __name__ == "__main__":
    sys.exit(main())
