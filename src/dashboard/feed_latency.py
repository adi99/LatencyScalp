"""Read Pinnodds feed and Betfair entry timing comparisons from the active ledger."""

import json
import math
from contextlib import closing
from datetime import datetime, timedelta, timezone
from statistics import median

from .queries import CAPTURED_DATA, captured_field

SAMPLE_LIMIT = 500
RECENT_LIMIT = 10
WINDOW_HOURS = 24


def report(reader):
    samples = []
    betfair = []
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=WINDOW_HOURS)).strftime('%Y-%m-%d %H:%M:%S')
    if reader.path.is_file():
        with closing(reader.connect()) as db:
            if db.execute("SELECT 1 FROM sqlite_master WHERE name = 'captured_events' AND type = 'table'").fetchone():
                rows = db.execute(
                    f"""SELECT sequence, {CAPTURED_DATA} AS comparison
                        FROM captured_events
                        WHERE event_type = 'pinnodds_ws_pair' AND wall_time >= ?
                        ORDER BY wall_time DESC, sequence DESC
                        LIMIT ?""", (cutoff, SAMPLE_LIMIT),
                )
                for row in rows:
                    comparison = json.loads(row['comparison'])
                    lead = comparison.get('websocket_lead_ms')
                    if type(lead) in (float, int) and math.isfinite(lead):
                        samples.append({**comparison, 'id': row['sequence']})
                if db.execute("SELECT 1 FROM sqlite_master WHERE name = 'orders' AND type = 'table'").fetchone():
                    rows = db.execute(
                        f"""SELECT {CAPTURED_DATA} AS comparison
                            FROM captured_events
                            JOIN orders ON orders.client_order_id = {captured_field('client_order_id')}
                            WHERE event_type = 'betfair_entry_timing' AND wall_time >= ?
                                AND orders.action = 'buy' AND orders.filled_quantity > 0
                            ORDER BY wall_time DESC, sequence DESC
                            LIMIT ?""", (cutoff, SAMPLE_LIMIT),
                    )
                    betfair = [json.loads(row['comparison']) for row in rows]

    leads = [sample['websocket_lead_ms'] for sample in samples]
    return {
        'sample_count': len(leads),
        'window_hours': WINDOW_HOURS,
        'sample_limit': SAMPLE_LIMIT,
        'median_websocket_lead_ms': median(leads) if leads else None,
        'websocket_first_count': sum(lead > 0 for lead in leads),
        'sse_first_count': sum(lead < 0 for lead in leads),
        'recent': samples[:RECENT_LIMIT],
        'betfair': _betfair_summary(betfair),
    }


def _betfair_summary(samples):
    later = [sample for sample in samples if sample['result'] == 'later']
    delays = [sample['delay_ms'] for sample in later]
    return {
        'sample_count': len(samples),
        'at_alert_count': sum(sample['result'] == 'at_alert' for sample in samples),
        'later_count': len(later),
        'not_usable_count': sum(sample['result'] == 'not_usable' for sample in samples),
        'unknown_count': sum(sample['result'] == 'unknown' for sample in samples),
        'later_kalshi_gone_count': sum(sample['kalshi_price_available'] is False for sample in later),
        'later_kalshi_unknown_count': sum(sample['kalshi_price_available'] is None for sample in later),
        'median_later_delay_ms': median(delays) if delays else None,
        'recent': samples[:RECENT_LIMIT],
    }
