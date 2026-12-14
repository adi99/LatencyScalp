"""Execution grouping helpers.

The scenario model that estimated each entry's expected value and refused
entries below MIN_PROFIT_AFTER_FEES was removed on 14 Dec 2026, with its
EXECUTION_* settings: its configured odds rejected every 6-15c gap.
"""


def verification_cohort(context):
    context = context or {}
    if context.get('verification_cohort') in ('price', 'incident', 'mixed', 'unverified_or_unavailable'):
        return context['verification_cohort']
    evidence = context.get('price_evidence') or {}
    if evidence.get('verified') is True and evidence.get('source') in ('pinnodds_rest', 'pinnodds_sse'):
        return 'price'
    verification = context.get('betfair_odds_verification') or {}
    kind = verification.get('verification_kind')
    return kind if verification.get('verified') and kind in ('price', 'incident') else 'unverified_or_unavailable'
