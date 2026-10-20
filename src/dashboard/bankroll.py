"""Daily venue bankroll from persisted reconciliation evidence; never backfill."""
import json
from datetime import datetime, timedelta, timezone


def daily_bankroll(db, now=None):
    now = now or datetime.now(timezone.utc)
    start = (now.date() - timedelta(days=89)).isoformat()
    end = now.date().isoformat()
    # Select the latest reported account timestamp per UTC day, venue and mode.
    # JSON extraction limits the result to account evidence, not full reconciliations.
    rows = db.execute("""
        WITH evidence AS (
            SELECT r.id, j.value AS point,
                   date(json_extract(j.value, '$.as_of')) AS day,
                   julianday(json_extract(j.value, '$.as_of')) AS observed,
                   json_extract(j.value, '$.mode') AS mode,
                   json_extract(j.value, '$.venue') AS venue
            FROM reconciliation_runs r, json_each(r.summary, '$.venue_bankroll') j
        ), ranked AS (
            SELECT *, row_number() OVER (PARTITION BY day, mode, venue
                      ORDER BY observed DESC, id DESC) AS rank
            FROM evidence WHERE day BETWEEN ? AND ?
              AND mode = 'live' AND venue IN ('kalshi', 'polymarket')
        ) SELECT point, day FROM ranked WHERE rank=1 ORDER BY day, mode, venue
    """, (start, end))
    return {'start': start, 'end': end, 'points': [dict(json.loads(row['point']), day=row['day']) for row in rows]}
