"""Read-only latency report; never constructs a trading client or reads .env."""

import argparse
import asyncio
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.storage import TransactionalLedger
from src.strategy.latency_report import build_latency_report


async def report(args):
    ledger = TransactionalLedger(args.database_url)
    try:
        signals, events = await ledger.latency_evidence(
            limit_signals=args.limit_signals, run_id=args.run_id)
        result = build_latency_report(signals, events)
        result['run_ids'] = sorted({row['context'].get('run_id', '') for row in signals})
        result['modes'] = sorted({row['context'].get('mode') or 'unknown' for row in signals})
        encoded = json.dumps(result, indent=2, default=str)
        if args.output:
            Path(args.output).write_text(encoded + '\n', encoding='utf-8')
        else:
            print(encoded)
    finally:
        await ledger.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--database-url', required=True)
    parser.add_argument('--run-id')
    parser.add_argument('--limit-signals', type=int, default=512)
    parser.add_argument('--output')
    asyncio.run(report(parser.parse_args()))
