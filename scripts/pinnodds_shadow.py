"""Measure 1%-floor SSE candidates separately from trading; offline replay is the default."""
import argparse
import asyncio
import json
import os
from pathlib import Path
import sys
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.pinnacle.shadow_experiment import DropExperiment, collect
from src.dashboard.process import ProcessLock


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument('--replay', type=Path, help='JSONL records with payload field')
    source.add_argument('--dedicated-account', action='store_true', help='Live collection: key belongs to an account unused by any other SSE consumer')
    parser.add_argument('--seconds', type=float, default=300)
    parser.add_argument('--min-drop', type=float, default=1)
    parser.add_argument('--baseline', type=float, default=5)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--execution-status', type=Path, help='Real engine status export, comparison context only')
    args = parser.parse_args()
    load_dotenv(ROOT / '.env')
    experiment = DropExperiment(args.min_drop, args.baseline)
    context = json.loads(args.execution_status.read_text())['execution_quality'] if args.execution_status else None
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('x', encoding='utf8') as output:
        if args.replay:
            with args.replay.open(encoding='utf8') as records:
                for line in records:
                    experiment.consume(json.dumps(json.loads(line)['payload']))
        else:
            key = os.getenv('PINNODDS_SHADOW_API_KEY', '')
            if not key or key == os.getenv('PINNODDS_API_KEY'):
                raise ValueError('Set PINNODDS_SHADOW_API_KEY to a separate, dedicated account key')
            lock = ProcessLock(ROOT / 'data' / 'pinnodds-shadow.lock')
            try:
                if not lock.acquire():
                    raise RuntimeError('A shadow collector already owns this workspace')
                with args.output.with_suffix('.frames.jsonl').open('x', encoding='utf8') as recording:
                    asyncio.run(collect(experiment, key, args.seconds, recording))
            finally:
                lock.close()
        json.dump(experiment.report(context), output, indent=2)


if __name__ == '__main__':
    main()
