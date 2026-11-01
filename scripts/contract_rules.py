"""Prepare or check a rule review from saved source/venue JSON; never authorizes it."""
import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.matching.contract_rules import ContractRuleBook, DIMENSIONS, digest, source_identity, rules_document


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('draft', 'check'))
    parser.add_argument('--event', type=Path, required=True, help='Saved Pinnodds pipeline fixture')
    parser.add_argument('--market', type=Path, required=True, help='Saved raw venue market or indexed metadata')
    parser.add_argument('--ticker', required=True, help='Exact Kalshi ticker or PM-asset ticker')
    parser.add_argument('--output', type=Path, help='New draft file; never overwritten')
    parser.add_argument('--reviews', type=Path, default=Path('data/contract-rules.json'))
    args = parser.parse_args(argv)
    event = json.loads(args.event.read_text(encoding='utf-8'))
    market = json.loads(args.market.read_text(encoding='utf-8'))
    market = market.get('market', market)
    if 'settlement_rules' not in market:
        keys = ('description', 'resolutionSource', 'question', 'groupItemTitle', 'outcomes', 'conditionId', 'slug') if args.ticker.startswith('PM-') else (
            'rules_primary', 'rules_secondary', 'title', 'yes_sub_title')
        market['settlement_rules'] = {k: str(market.get(k) or '') for k in keys}
    document = rules_document(market)
    if document is None:
        parser.error('The venue market has no payout-rule text; it cannot be reviewed from this data')
    if not event.get('id') and not event.get('event_id'):
        parser.error('The source fixture must have an event id')
    if args.mode == 'check':
        result = ContractRuleBook(args.reviews).check(event, args.ticker, market)
        print(json.dumps(result, indent=2))
        return 0 if result['verified'] else 1
    if args.output is None:
        parser.error('--output is required for a draft')
    now = time.time()
    row = dict(pinnacle_event_id=str(event.get('id') or event.get('event_id')), ticker=args.ticker,
               pinnacle_identity_sha256=digest(source_identity(event)), venue_rules_sha256=digest(document),
               pinnacle_reference=None, venue_reference=None, reviewed_at=now, expires_at=now + 86400,
               pinnacle_rules={k: 'unknown' for k in DIMENSIONS}, venue_rules={k: 'unknown' for k in DIMENSIONS})
    with args.output.open('x', encoding='utf-8') as output:
        json.dump(dict(version=1, reviews=[row]), output, indent=2)
        output.write('\n')
    print('Draft written. Unknown rule dimensions and missing references block trading until reviewed.')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
