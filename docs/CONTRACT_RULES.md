# Contract rule reviews

SportsMeld can tell that a Pinnacle event and a Kalshi market are the same game, not whether they pay out the same way: overtime, draws, retirements and postponements can be treated differently. The bot never infers payout rules. A person reviews both contracts and records the review, and **no entry is made without a current review**.

Reviews live in `CONTRACT_RULES_FILE` (`data/contract-rules.json`). The file is reloaded when it changes; an unreadable or invalid file blocks every entry.

## When it is checked

A review is looked up for the exact Pinnacle event id and Kalshi ticker when an alert is evaluated, when a queued entry is validated, immediately before submission, and before a fair value is used as an exit target (stops and timeouts never wait for it). A Betfair price counts as current evidence only if the review also records Betfair's rules as identical (`betfair_rules` and an `https` `betfair_reference`).

## What a valid review needs

| Condition | Reason when it fails |
| --- | --- |
| A review exists for this event id and ticker | `contract_rules_unverified` |
| `reviewed_at` ≤ now < `expires_at`, lasting at most 7 days | `contract_rules_review_expired` |
| The Pinnacle identity hash and Kalshi rule-text hash still match | `contract_rules_changed` |
| Both references are `https` URLs, and both rule profiles fill all six dimensions (`period`, `overtime`, `draw`, `retirement`, `postponement`, `cancellation`) with real values | `contract_rules_unverified` |
| The two profiles are identical | `contract_rules_mismatch` |
| The scope is priceable: full game, 2 or 3 outcomes, `draw` is `separate_outcome` exactly when there are three | `contract_rules_scope_unknown` |

If Kalshi edits the market's rules or title, or Pinnodds reschedules or renames the event, the hash stops matching and the review must be redone. Failures show in **Analytics → Skipped entries**.

## File format

```json
{
  "version": 1,
  "reviews": [
    {
      "pinnacle_event_id": "1637879409",
      "ticker": "KXMLBGAME-26SEP302200CHCSD-SD",
      "pinnacle_identity_sha256": "…",
      "venue_rules_sha256": "…",
      "pinnacle_reference": "https://…",
      "venue_reference": "https://…",
      "reviewed_at": 1790000000,
      "expires_at": 1790086400,
      "pinnacle_rules": {"period": "full_game", "overtime": "included", "draw": "not_possible",
                         "retirement": "…", "postponement": "…", "cancellation": "…"},
      "venue_rules":    {"period": "full_game", "overtime": "included", "draw": "not_possible",
                         "retirement": "…", "postponement": "…", "cancellation": "…"}
    }
  ]
}
```

## Writing a review

`scripts/contract_rules.py` prepares and checks reviews; it never approves one.

1. Save the Pinnodds event and the Kalshi market as JSON.
2. Draft a review (hashes filled in, rules `unknown`, expiring after a day):

   ```bash
   python scripts/contract_rules.py draft --event event.json --market market.json --ticker KXMLBGAME-26SEP302200CHCSD-SD --output draft.json
   ```

3. Read both contracts, fill in all six dimensions for each side and the two references, and merge the row into `data/contract-rules.json`.
4. Check it; the command exits non-zero with the reason unless the review passes:

   ```bash
   python scripts/contract_rules.py check --event event.json --market market.json --ticker KXMLBGAME-26SEP302200CHCSD-SD
   ```

A review covers one Kalshi market, so a two-way game needs two reviews and a three-way game three.
