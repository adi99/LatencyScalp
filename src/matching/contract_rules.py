"""Explicit, expiring attestations of payout-rule equivalence.

Entity matching cannot establish contract semantics. No rules are inferred
from names, sport or a period number. A reviewer must describe both contracts
and bind that review to the precise source fixture and venue rules document.
"""
import hashlib
import json
import math
import time
from pathlib import Path
from urllib.parse import urlparse

DIMENSIONS = ('period', 'overtime', 'draw', 'retirement', 'postponement', 'cancellation')


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                     separators=(',', ':')).encode()).hexdigest()


def source_identity(event):
    return {key: str(event.get(key, '')) for key in
            ('sport_id', 'home', 'away', 'starts', 'period', 'outcome_count')}


def rules_document(metadata):
    document = metadata.get('settlement_rules')
    if not isinstance(document, dict) or not any(
            isinstance(document.get(k), str) and document[k].strip()
            for k in ('description', 'rules_primary', 'rules_secondary')):
        return None
    return document


def reference_url(value):
    try:
        return isinstance(value, str) and urlparse(value).scheme == 'https' and bool(urlparse(value).hostname)
    except ValueError:
        return False


class ContractRuleBook:
    def __init__(self, path, clock=time.time):
        self.path, self.clock = Path(path), clock
        self._stamp, self._rows = None, {}

    def _load(self):
        try:
            stat = self.path.stat()
            if stat.st_size > 1024 * 1024:
                raise ValueError('Rules file too large')
            stamp = (stat.st_mtime_ns, stat.st_size)
            if stamp == self._stamp:
                return
            data = json.loads(self.path.read_text(encoding='utf-8'))
            if data.get('version') != 1 or not isinstance(data.get('reviews'), list):
                raise ValueError('Invalid rule review schema')
            rows = {}
            for row in data['reviews']:
                key = (str(row['pinnacle_event_id']), row['ticker'])
                if key in rows:
                    raise ValueError('Duplicate rule review')
                rows[key] = row
            self._rows, self._stamp = rows, stamp
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            self._rows, self._stamp = {}, None

    def check(self, event, ticker, metadata):
        self._load()
        event_id = str(event.get('id') or event.get('event_id') or '')
        row = self._rows.get((event_id, ticker))
        document = rules_document(metadata)
        result = dict(verified=False, reason='contract_rules_unverified',
                      pinnacle_identity_sha256=digest(source_identity(event)),
                      venue_rules_sha256=digest(document) if document is not None else None)
        if not row:
            return result
        for field in ('reviewed_at', 'expires_at'):
            value = row.get(field)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
                return result
        now = self.clock()
        if not row['reviewed_at'] <= now < row['expires_at'] or row['expires_at'] - row['reviewed_at'] > 7 * 86400:
            return {**result, 'reason': 'contract_rules_review_expired'}
        if (document is None or row.get('venue_rules_sha256') != digest(document)
                or row.get('pinnacle_identity_sha256') != digest(source_identity(event))):
            return {**result, 'reason': 'contract_rules_changed'}
        if any(not reference_url(row.get(k))
               for k in ('pinnacle_reference', 'venue_reference')):
            return result
        profiles = [row.get('pinnacle_rules'), row.get('venue_rules')]
        if any(not isinstance(p, dict) or set(p) != set(DIMENSIONS)
               or any(not isinstance(p[k], str) or not p[k].strip()
                      or p[k].strip().lower() in ('unknown', 'same', 'todo', 'unverified') for k in DIMENSIONS)
               for p in profiles):
            return result
        if profiles[0] != profiles[1]:
            return {**result, 'reason': 'contract_rules_mismatch'}
        if (isinstance(event.get('period'), bool) or event.get('period') not in (0, '0') or profiles[0]['period'] != 'full_game'
                or event.get('outcome_count') not in (2, 3)
                or profiles[0]['draw'] not in ('not_possible', 'separate_outcome', 'refund_stake', 'pays_no', 'split_payout_50')
                or ((profiles[0]['draw'] == 'separate_outcome') != (event['outcome_count'] == 3))
                or profiles[0]['overtime'] not in ('included', 'excluded', 'not_applicable')):
            return {**result, 'reason': 'contract_rules_scope_unknown'}
        return dict(verified=True, reason='contract_rules_compatible',
                    betfair_compatible=(row.get('betfair_rules') == profiles[0]
                        and reference_url(row.get('betfair_reference'))),
                    review_sha256=digest(row), expires_at=row['expires_at'])
