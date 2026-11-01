"""Net returns of completely closed positions, shared by live and saved evidence.

Partial sells are not independent winning trades. A position qualifies only
when all its entry quantity is accounted for, including losing/settlement exits.
Unknown actual fees and truncated histories cannot establish profitability.
"""
import math
from collections import defaultdict


def finite(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def execution_cohort(sport, age, spread, depth_ratio, horizon):
    """Versioned conditions known BEFORE submission; unknowns never qualify."""
    if sport is None or any(not finite(v) or v < 0 for v in (age, spread, depth_ratio, horizon)):
        return None
    def bucket(value, boundaries):
        return sum(value > boundary for boundary in boundaries)
    return ['v1', str(sport), bucket(age, (1, 3, 5)), bucket(spread, (1, 2, 3)),
            bucket(depth_ratio, (.1, .25, .5)), bucket(horizon, (1, 3, 5))]


def observed_cap(summary, minimum_samples=20):
    """Incomplete exits cannot erase a bound from fully accounted closes."""
    bound = summary.get('lower_bound_net_per_share')
    if not finite(bound):
        return None
    if summary.get('closed_positions', 0) >= minimum_samples:
        return bound
    # Even a small losing sample must not improve the configured estimate.
    return min(0.0, bound) if bound < 0 else None


def cohort_evidence(rows, venue, cohort, minimum_samples=20):
    # Select entire positions, never just their profitable/cohort-matching legs.
    groups = defaultdict(list)
    for row in rows:
        if row.get('venue') == venue:
            groups[row.get('position_id')].append(row)
    matching = [row for parts in groups.values()
                if cohort is not None and all(p.get('execution_cohort') == cohort for p in parts)
                for row in parts]
    summary = summarize_exits(matching)[venue]
    return dict(summary, qualified=(cohort is not None
                and summary['closed_positions'] >= minimum_samples
                and summary['incomplete_positions'] == 0
                and finite(summary['lower_bound_net_per_share'])))


def summarize_exits(rows):
    groups = defaultdict(list)
    seen = set()
    for row in rows:
        key = row.get('fill_id')
        if not key or key in seen:
            continue
        seen.add(key)
        groups[(row.get('venue'), row.get('position_id'))].append(row)
    by_venue = defaultdict(list)
    incomplete = defaultdict(int)
    for (venue, identity), parts in groups.items():
        if venue not in ('kalshi', 'polymarket'):
            continue
        expected = parts[-1].get('entry_quantity')
        quantity = sum(p.get('quantity', 0) for p in parts if finite(p.get('quantity')))
        complete = (identity and finite(expected) and expected > 0
                    and parts[-1].get('position_closed') is True
                    and abs(quantity - expected) < 1e-6
                    and all(p.get('fees_known') is True and finite(p.get('net_pnl_dollars'))
                            and finite(p.get('quantity')) and p['quantity'] > 0 for p in parts))
        if not complete:
            incomplete[venue] += 1
            continue
        net = sum(p['net_pnl_dollars'] for p in parts)
        by_venue[venue].append((net, quantity))
    result = {}
    for venue in ('kalshi', 'polymarket'):
        trades = by_venue[venue]
        returns = [net / size for net, size in trades]
        count = len(returns)
        mean = sum(returns) / count if count else None
        variance = sum((r - mean) ** 2 for r in returns) / (count - 1) if count > 1 else None
        lower = mean - 1.96 * math.sqrt(variance / count) if variance is not None else None
        dollars, quantity = sum(n for n, _ in trades), sum(q for _, q in trades)
        result[venue] = dict(closed_positions=count, incomplete_positions=incomplete[venue],
                             net_pnl_dollars=dollars, quantity=quantity,
                             net_per_share=dollars / quantity if quantity else None,
                             mean_position_net_per_share=mean,
                             lower_bound_net_per_share=lower)
    return result


def profitability_failures(snapshot, minimum_samples):
    # Require explicit venue selection. Inferring it from profitable samples
    # would silently omit an enabled venue that has no successful exits.
    selected = snapshot.get('trading_venues')
    venues = ('kalshi', 'polymarket') if selected == 'both' else (selected,)
    if selected not in ('kalshi', 'polymarket', 'both'):
        return ['net execution: enabled venues missing']
    evidence = (snapshot.get('execution_quality') or {}).get('net_execution_by_venue') or {}
    failures = []
    quality = snapshot.get('execution_quality') or {}
    # Otherwise profitable closes could hide losing positions that have not
    # exited yet. Pause entries and let exits finish before baseline capture.
    if any(quality.get(key) != 0 for key in ('net_execution_open_positions', 'net_execution_pending_orders')):
        failures.append('net execution: a flat portfolio and no pending orders are required')
    for venue in venues:
        row = evidence.get(venue) or {}
        count = row.get('closed_positions')
        if not finite(count) or count < minimum_samples:
            failures.append(f'{venue} net execution: insufficient completely closed positions with known fees')
        elif row.get('incomplete_positions') != 0:
            failures.append(f'{venue} net execution: incomplete exit accounting')
        elif any(not finite(row.get(k)) or row[k] <= 0 for k in
                 ('net_pnl_dollars', 'quantity', 'net_per_share', 'lower_bound_net_per_share')):
            failures.append(f'{venue} net execution: nonpositive or uncertain returns after both fees')
    return failures
