# Contract Rules

The bot requires a manual review confirming that Pinnacle and Kalshi pay out the same way for overtime, draws, retirements, and postponements. **No entry without a current review.**

Reviews are stored in `data/contract-rules.json` and reloaded automatically when changed.

## Review Requirements

A valid review needs:
- Matching Pinnacle event ID and Kalshi ticker
- Valid for ≤7 days from `reviewed_at`
- Matching identity hashes (unchanged rules)
- Both contracts have HTTPS references
- Six dimensions filled: `period`, `overtime`, `draw`, `retirement`, `postponement`, `cancellation`
- Rules must be identical between exchanges

**Failure reasons:** Shows in **Analytics → Skipped entries**
- `contract_rules_unverified`: No review exists
- `contract_rules_review_expired`: Review expired
- `contract_rules_changed`: Rules text changed
- `contract_rules_mismatch`: Payout terms differ

## Creating a Review

1. Save Pinnodds event and Kalshi market JSON
2. Draft review:
```bash
python scripts/contract_rules.py draft --event event.json --market market.json --ticker TICKER --output draft.json
```
3. Read both contracts, fill in all six rule dimensions
4. Merge into `data/contract-rules.json`
5. Validate:
```bash
python scripts/contract_rules.py check --event event.json --market market.json --ticker TICKER
```

Each Kalshi market needs its own review (3 reviews for a three-way game).