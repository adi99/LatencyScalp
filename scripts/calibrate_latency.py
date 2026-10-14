"""Derive explicit deployment budgets from a saved /status and clock evidence."""
import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.deployment.latency_gates import LatencyBudgets

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--snapshot', type=Path, required=True)
    parser.add_argument('--clock-evidence', type=Path, required=True)
    parser.add_argument('--minimum-samples', type=int, default=20)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    snapshot = json.loads(args.snapshot.read_text())
    snapshot['clock_sync'] = json.loads(args.clock_evidence.read_text())
    budgets = LatencyBudgets.calibrate(snapshot, minimum_samples=args.minimum_samples)
    args.output.write_text(json.dumps(budgets.to_dict(), indent=2) + '\n')
