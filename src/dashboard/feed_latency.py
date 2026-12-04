"""Read a bounded window of WebSocket and SSE comparisons from the active ledger."""

import json
import math
from contextlib import closing
from datetime import datetime, timedelta, timezone
from statistics import median

from .queries import CAPTURED_DATA

SAMPLE_LIMIT = 500
RECENT_LIMIT = 10
WINDOW_HOURS = 24


def report(reader):
    samples = []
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

    leads = [sample['websocket_lead_ms'] for sample in samples]
    return {
        'sample_count': len(leads),
        'window_hours': WINDOW_HOURS,
        'sample_limit': SAMPLE_LIMIT,
        'median_websocket_lead_ms': median(leads) if leads else None,
        'websocket_first_count': sum(lead > 0 for lead in leads),
        'sse_first_count': sum(lead < 0 for lead in leads),
        'recent': samples[:RECENT_LIMIT],
    }
