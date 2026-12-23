"""Validate complete full-match moneylines, including nullable unused draws.

A bare drop or sport name never establishes market structure. Complete priced
snapshots for no-draw match-winner sports can contain a null serializer slot.
Three-way evidence always takes precedence over that compatibility rule.
"""
import math


# Pinnodds tennis, basketball, American football, baseball, esports and
# volleyball: the full-match moneyline is two-way, overtime and extra innings
# included, as are Kalshi's game-winner markets. Their snapshots carry an
# empty (null) draw slot, which is not a missing price. A priced draw (a
# best-of-two esports match) still makes the game three-way.
# Ice hockey (4) stays ambiguous: hockey is also priced three-way on regulation
# time, and there a null draw means a missing price. Add it only after checking
# real Pinnodds hockey snapshots. Rugby (7) and others have real draws.
NO_DRAW_MATCH_WINNER_SPORTS = frozenset({2, 3, 5, 6, 11, 14})


class SnapshotValidationError(ValueError):
    def __init__(self, reason, **evidence):
        self.reason = reason
        self.evidence = evidence
        super().__init__(reason)


def priced(value):
    if isinstance(value, bool):
        return False
    try:
        return math.isfinite(float(value)) and float(value) > 1
    except (TypeError, ValueError, OverflowError):
        return False


def full_match_moneyline(event, *, sport_id=None, previous_count=None):
    """Return (outcome count, prices) or a rejection code with safe evidence.

    The returned prices are a new dict. Only an unused *null* draw is omitted;
    malformed non-null prices and missing required draw prices are rejected.
    """
    periods = event.get('periods')
    if not isinstance(periods, dict):
        raise SnapshotValidationError('snapshot_periods_missing')
    period = periods.get('num_0')
    if not isinstance(period, dict):
        raise SnapshotValidationError('snapshot_full_match_period_missing')
    moneyline = period.get('money_line')
    if not isinstance(moneyline, dict):
        raise SnapshotValidationError('snapshot_moneyline_missing')
    evidence = dict(home_priced=priced(moneyline.get('home')),
                    away_priced=priced(moneyline.get('away')),
                    draw_state=('absent' if 'draw' not in moneyline else 'null'
                                if moneyline['draw'] is None else 'priced'
                                if priced(moneyline['draw']) else 'invalid'))
    if not evidence['home_priced'] or not evidence['away_priced']:
        raise SnapshotValidationError('snapshot_home_or_away_price_invalid', **evidence)
    declared = event.get('outcome_count')
    if declared is not None and (isinstance(declared, bool) or declared not in (2, 3)):
        raise SnapshotValidationError('snapshot_outcome_count_invalid', **evidence)
    # Soccer and a previously priced draw can never be downgraded by null or
    # omitted data. A conflicting explicit two-way claim cannot override them.
    three_way = sport_id == 1 or declared == 3 or previous_count == 3
    if evidence['draw_state'] == 'invalid':
        raise SnapshotValidationError('snapshot_draw_price_invalid', **evidence)
    if evidence['draw_state'] == 'priced':
        if declared == 2:
            raise SnapshotValidationError('snapshot_outcome_count_conflict', **evidence)
        return 3, dict(moneyline)
    if three_way:
        raise SnapshotValidationError('snapshot_required_draw_missing', **evidence)
    if evidence['draw_state'] == 'null' and not (
            declared == 2 or previous_count == 2 or sport_id in NO_DRAW_MATCH_WINNER_SPORTS):
        raise SnapshotValidationError('snapshot_null_draw_structure_unknown', **evidence)
    return 2, {key: value for key, value in moneyline.items() if key != 'draw'}
