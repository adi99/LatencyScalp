"""Explain engine evidence without inventing timestamps or overriding entry guards."""
import time
import math


def book_evidence(manager, max_age_seconds, now=None):
    """Summarize confirmed ages without presenting monotonic values as UTC."""
    now = time.time() if now is None else now
    kalshi = vars(manager).get('kalshi', manager)
    pm = vars(manager).get('polymarket')
    snapshots = getattr(kalshi, 'snapshot_received', {})
    groups = {'kalshi': list(snapshots) if isinstance(snapshots, dict) else []}
    if pm is not None:
        books = pm.books
        groups['polymarket'] = ['PM-' + asset for asset in set(books.updated_at) | books.ready]
    result = {}
    for venue, markets in groups.items():
        ages, stale = [], 0
        for ticker in markets:
            age = getattr(manager, 'get_age_seconds', lambda _: None)(ticker)
            known = isinstance(age, (int, float)) and math.isfinite(age) and age >= 0
            if known:
                ages.append(age)
            if not manager.is_ready(ticker) or not known or age > max_age_seconds:
                stale += 1
        result[venue] = {'markets': len(markets), 'stale': stale,
                         'oldest_confirmed_at': now - max(ages) if ages else None,
                         'max_age_seconds': max_age_seconds}
    return result


def readiness(status):
    observed = time.time()
    if not status:
        return [{'code': 'engine', 'state': 'unknown', 'evidence_at': None,
                 'observed_at': observed, 'detail': 'Engine unavailable',
                 'action': 'Restore the engine and wait for reconciliation before resuming entries.'}]
    feeds, risk = status.get('feeds', {}), status.get('risk', {})
    health = feeds.get('pinnodds_health') or {}
    reconciliation = status.get('reconciliation') or {}
    rows = []
    def add(code, state, evidence, detail, action, **extra):
        rows.append(dict(code=code, state=state, evidence_at=evidence, observed_at=observed,
                         detail=detail, action=action, **extra))
    add('upstream_health', health.get('state', 'unknown'), health.get('last_successful_at'),
        'Pinnodds /health freshness evidence', 'Restore successful /health checks; a connected stream is insufficient.',
        last_attempted_at=health.get('last_attempted_at'))
    add('reconciliation', 'healthy' if reconciliation.get('status') == 'completed' else 'blocked',
        reconciliation.get('timestamp'), str(reconciliation.get('status', 'No reconciliation evidence')),
        'Wait for reconciliation; investigate ledger/exchange discrepancies before resuming.')
    venues = ('kalshi', 'polymarket') if status.get('trading_venues') == 'both' else (status.get('trading_venues', 'kalshi'),)
    for venue in venues:
        books = status.get('book_evidence', {}).get(venue, {})
        add('books_' + venue, 'unknown' if not books.get('markets') else ('blocked' if books.get('stale') else 'healthy'),
            books.get('oldest_confirmed_at'),
            f"{venue}: {books.get('stale', 'unknown')} stale/unsynchronized of {books.get('markets', 'unknown')} books",
            'Reconnect the venue feed and receive snapshots. Affected markets remain blocked by the per-order freshness guard.')
        cash = risk.get('venue_cash', {}).get(venue, {})
        amount = cash.get('available')
        add('cash_' + venue, 'unknown' if amount is None else ('healthy' if amount > 0 else 'blocked'),
            cash.get('observed_at'), f'{venue}: available cash {amount if amount is not None else "unknown"}',
            'Refresh the venue balance and resolve reservations; positive cash still needs to cover order size and fees.')
    reason = risk.get('block_reason')
    add('unresolved_orders', 'blocked' if reason or risk.get('blocked_markets') or risk.get('uncertain_orders') else ('healthy' if risk else 'unknown'), risk.get('observed_at'),
        str(reason or f"Uncertain orders: {risk.get('uncertain_orders', 'unknown')}; blocked markets: {risk.get('blocked_markets', 'unknown')}"),
        'Reconcile uncertain submissions and fills using their original order IDs; never blindly resubmit.')
    suspension = risk.get('execution_quality_suspension_reason')
    add('execution_quality', 'blocked' if suspension else ('healthy' if risk else 'unknown'), risk.get('observed_at'),
        str(suspension or 'No execution-quality suspension reported'),
        'Review latency and realized markouts; clear the suspension only after its cause is corrected.')
    for reason in status.get('not_ready_reasons', []):
        add(str(reason), 'blocked', None, str(reason), 'Inspect Operations and the relevant evidence above before resuming.')
    return rows
