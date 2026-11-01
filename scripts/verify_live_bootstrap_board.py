"""Spend one Pinnodds request on a live board and validate snapshot structure.

Read-only validation: no trading engine, orders, retries, or synthetic source
timestamps. A fresh board is not evidence of each price's publication time.
"""
import argparse
import asyncio
from collections import Counter
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def validate_events(events, *, received_at, sport_id, feed):
    from src.pinnacle.moneyline import SnapshotValidationError
    from src.pinnacle.sport_board import PinnoddsSportBoard
    counts, rows = Counter(), []
    for event in events:
        if not isinstance(event, dict):
            counts['invalid_event_shape'] += 1
            continue
        if event.get('special') or event.get('special_category'):
            counts['special_market_skipped'] += 1
            continue
        counts['events_checked'] += 1
        board_count = PinnoddsSportBoard._event_outcome_count(event, sport_id=sport_id)
        periods = event.get('periods') or {}
        period = periods.get('num_0', periods.get('0', {})) if isinstance(periods, dict) else {}
        prices = period.get('money_line', period.get('moneyline', {})) if isinstance(period, dict) else {}
        null_draw = isinstance(prices, dict) and 'draw' in prices and prices['draw'] is None
        if null_draw:
            counts['nullable_draw_events'] += 1
        row = dict(event_id=event.get('event_id', event.get('id')), nullable_draw=null_draw,
                   board_outcome_count=board_count)
        try:
            # The observation retains unknown per-price source times. This
            # exercises the production snapshot adapter, not alert dispatch.
            snapshot = {**event, 'source_updated_at': None, 'received_at': received_at}
            adapted = feed._event_object_to_pipeline_message(snapshot, strict=True)
            row.update(accepted=True, outcome_count=adapted['outcome_count'],
                       source_updated_at=adapted['source_updated_at'])
            counts['snapshots_accepted'] += 1
            if null_draw:
                counts['nullable_draw_accepted'] += 1
            if board_count != adapted['outcome_count']:
                counts['board_snapshot_disagreements'] += 1
        except SnapshotValidationError as error:
            row.update(accepted=False, reason=error.reason, evidence=error.evidence)
            counts[error.reason] += 1
        rows.append(row)
    return dict(counts), rows


async def run(args):
    import aiohttp
    from scripts.pinnodds_mcp_probe import PinnoddsMCP
    from src.pinnacle.sse import PinnoddsSSEClient
    from src.utils.logger import register_secrets

    args.output.mkdir(parents=True, exist_ok=False)
    credentials = PinnoddsMCP()  # Credential resolution only: no MCP request.
    register_secrets(credentials._token)
    report = dict(mode='read-only shadow bootstrap validation', requests=1, retry_enabled=False,
        started_at=datetime.now(timezone.utc).isoformat(), sport_id=args.sport_id,
        real_order_client_created=False, strategy_run=False, source_timestamps_fabricated=False)
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as session:
        async with session.get('https://pinnodds.com/kit/v1/markets',
            params={'sport_id': args.sport_id, 'event_type': 'live'},
            headers={'x-api-key': credentials._token, 'Accept': 'application/json'},
            allow_redirects=False) as response:
            report['http_status'] = response.status
            try:
                age = float(response.headers.get('X-Data-Age-Ms', 'nan'))
            except (ValueError, TypeError):
                age = float('nan')
            report['board_evidence'] = dict(fresh=response.headers.get('X-Data-Status') == 'fresh',
                live=response.headers.get('X-Data-Board') == 'live', age_ms=age if math.isfinite(age) else None)
            if response.status == 200:
                data = await response.json()
                received = time.time()
                (args.output / 'raw-board.json').write_text(json.dumps(data, indent=2), encoding='utf-8')
                valid = (report['board_evidence']['fresh'] and report['board_evidence']['live']
                         and math.isfinite(age) and 0 <= age <= args.max_age * 1000)
                report['board_freshness_passed'] = valid
                if valid and isinstance(data, dict) and isinstance(data.get('events'), list):
                    feed = PinnoddsSSEClient(rest_snapshots_enabled=False)
                    feed._subscribed_sport_ids = {args.sport_id}
                    report['counts'], report['events'] = validate_events(data['events'],
                        received_at=received, sport_id=args.sport_id, feed=feed)
                else:
                    report['blocked_reason'] = 'board_not_fresh_or_unexpected_envelope'
            else:
                # Do not retry or echo an arbitrary provider error body.
                report['blocked_reason'] = 'provider_request_rejected'
    report['finished_at'] = datetime.now(timezone.utc).isoformat()
    (args.output / 'report.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
    print(json.dumps({k: v for k, v in report.items() if k != 'events'}, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--sport-id', type=int, default=2)
    parser.add_argument('--max-age', type=float, default=5)
    args = parser.parse_args()
    if args.sport_id <= 0 or not math.isfinite(args.max_age) or args.max_age <= 0:
        parser.error('Sport ID and maximum board age must be positive')
    asyncio.run(run(args))


if __name__ == '__main__':
    main()
