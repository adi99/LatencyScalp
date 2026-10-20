"""Incident observations and diagnostic export built from allowlisted evidence."""
import re
from datetime import datetime, timezone
from .settings_evidence import safe_values


def observations(status):
    rows = []
    def add(venue, code, healthy, good, bad):
        rows.append({'venue': venue, 'code': code, 'state': 'unknown' if healthy is None else 'healthy' if healthy else 'blocked',
                     'effect': 'Evidence unavailable; recovery is unconfirmed.' if healthy is None else good if healthy else bad})
    add('engine', 'connection', bool(status), 'Engine status received.', 'Engine unavailable; trading and recovery state cannot be confirmed.')
    source = (status or {}).get('feeds', {}).get('pinnodds_connected')
    add('engine', 'source_feed', source if isinstance(source, bool) else None,
        'Source feed connected; price age is still checked before entry.', 'Source feed disconnected; fresh fair-value evidence unavailable.')
    for venue in ('kalshi', 'polymarket'):
        enabled = status and status.get('trading_venues') in (venue, 'both')
        feed = (status.get('feeds') or {}).get(venue + '_connected') if enabled else None
        if enabled and venue == 'polymarket':
            feed = status.get('polymarket_feed_connected')
        books = (status.get('book_evidence') or {}).get(venue, {}) if enabled else {}
        add(venue, 'feed', feed if isinstance(feed, bool) else None, 'Feed connected; books and reconciliation still require verification.', 'Feed disconnected; fresh venue data unavailable.')
        add(venue, 'books', not bool(books['stale']) if books.get('markets') and 'stale' in books else None,
            'Observed books synchronized.', 'Stale or unsynchronized books; affected markets cannot admit new entries.')
    add('engine', 'entries', status.get('ready') is True and status.get('trading_mode') == 'active' if status else None,
        'Engine reports ready and active; per-order checks still apply.', 'New entries are not enabled or readiness checks are not passing.')
    reconciliation = (status or {}).get('reconciliation') or {}
    add('engine', 'reconciliation', reconciliation.get('status') == 'completed' if reconciliation.get('status') else None,
        'Reconciliation completed.', 'Reconciliation incomplete or discrepancies remain; inspect Operations before resuming.')
    uncertain = (status or {}).get('risk', {}).get('uncertain_orders')
    add('engine', 'uncertain_orders', uncertain == 0 if isinstance(uncertain, (int, float)) else None,
        'No uncertain orders reported.', 'Uncertain submissions require reconciliation; do not blindly resubmit.')
    return rows


def revision(value):
    return value if isinstance(value, str) and re.fullmatch(r'[a-fA-F0-9]{1,64}', value) else None


def timestamp(value):
    try:
        return datetime.fromisoformat(value).isoformat()
    except (ValueError, TypeError):
        return None


def safe_commands(commands):
    from uuid import UUID
    result = []
    for c in commands:
        try:
            identifier = str(UUID(c.get('id', '')))
        except (ValueError, TypeError, AttributeError):
            continue
        def stamp(value):
            try:
                return datetime.fromisoformat(value).isoformat()
            except (ValueError, TypeError):
                return None
        result.append({'id': identifier,
                       'action': c.get('action') if c.get('action') in ('start', 'pause', 'resume', 'shutdown', 'emergency_exit') else 'unknown',
                       'mode': c.get('mode') if c.get('mode') in ('shadow', 'live') else 'unknown',
                       'state': c.get('state') if c.get('state') in ('requested', 'running', 'completed', 'failed', 'superseded', 'interrupted', 'needs_attention', 'escalated') else 'unknown',
                       'revision': revision(c.get('revision')), 'created_at': stamp(c.get('created_at')), 'updated_at': stamp(c.get('updated_at'))})
    return result


def diagnostic_bundle(settings, incidents, commands):
    history = []
    for row in settings.get('history', [])[-100:]:
        changes = []
        for change in row.get('changes', []):
            key = change.get('key')
            before = safe_values({key: change.get('before')})
            after = safe_values({key: change.get('after')})
            if before or after:
                changes.append({'key': key, 'before': before.get(key), 'after': after.get(key), 'reset': change.get('reset') is True})
        history.append({'time': timestamp(row.get('time')), 'revision': revision(row.get('revision')), 'previous_revision': revision(row.get('previous_revision')),
                        'changes': changes, 'credentials_changed': row.get('credentials_changed') is True})
    return {'format': 'latencyscalp-diagnostics-v1', 'generated_at': datetime.now(timezone.utc).isoformat(),
            'coverage': 'Latest 200 incident transitions, current observations, 50 commands and 100 configuration revisions. Incident times are dashboard observation times; gaps while the service was stopped are not reconstructed.',
            'omitted': ['Credentials and connection values', 'Account identifiers, positions and balances', 'Raw provider errors, command messages and filesystem paths', 'Raw engine logs and environment variables'],
            'saved_revision': revision(settings.get('revision')), 'settings': safe_values(settings.get('values', {})),
            'configuration_history': history, 'incident_log': incidents,
            'commands': safe_commands(commands)}
