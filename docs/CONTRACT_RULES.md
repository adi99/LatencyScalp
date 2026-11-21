# Contract rule reviews

SportsMeld can tell that a Pinnacle event and a Kalshi market are the same game. It cannot tell whether they pay out the same way. A moneyline that excludes overtime and a Kalshi market that includes it can disagree on the winner. So can contracts that treat a retirement, a postponement or a draw differently. The bot never infers payout rules from names, sports or period numbers. A person reviews both contracts and records the review, and **no entry is made without a current review**.

The reviews live in `CONTRACT_RULES_FILE` (default `data/contract-rules.json`). The code is in `src/matching/contract_rules.py`.

## Where the check applies

A review is looked up for the exact pair of Pinnacle event id and Kalshi market ticker. It is checked:

- when an alert is evaluated (a failure is recorded as a rejected strategy evaluation with the reason below),
- when a queued entry is validated, and again immediately before it is submitted,
- before a fresh fair value is used as a verified exit target. Stop-loss and timeout exits never wait for it.

A Betfair price counts as current price evidence ([SIGNAL_VERIFICATION.md](SIGNAL_VERIFICATION.md)) only when the review also records Betfair's rules as identical (`betfair_rules` and an `https` `betfair_reference`).

## What a valid review needs

Every condition must hold, otherwise the entry is blocked:

| Condition | Reason when it fails |
| --- | --- |
| A review exists for this event id and ticker | `contract_rules_unverified` |
| `reviewed_at` ≤ now < `expires_at` (Unix seconds), and the review lasts at most 7 days | `contract_rules_review_expired` |
| `pinnacle_identity_sha256` still matches the event's `sport_id`, `home`, `away`, `starts`, `period` and `outcome_count`, and `venue_rules_sha256` still matches the Kalshi market's rule text | `contract_rules_changed` |
| `pinnacle_reference` and `venue_reference` are `https` URLs | `contract_rules_unverified` |
| `pinnacle_rules` and `venue_rules` each describe all six dimensions (`period`, `overtime`, `draw`, `retirement`, `postponement`, `cancellation`), none blank or `unknown`, `same`, `todo` or `unverified` | `contract_rules_unverified` |
| The two descriptions are identical | `contract_rules_mismatch` |
| The scope is one the bot can price: the event is full game (`period` 0) with 2 or 3 outcomes; `period` is `full_game`; `overtime` is `included`, `excluded` or `not_applicable`; `draw` is `not_possible`, `separate_outcome`, `refund_stake`, `pays_no` or `split_payout_50`, and is `separate_outcome` exactly when the event has three outcomes | `contract_rules_scope_unknown` |

A passing review returns `contract_rules_compatible`. The failure reasons appear in Analytics' skipped entries: always for the check just before submission, and for evaluations while `EVENT_CAPTURE_ENABLED` is on.

The Kalshi rule text is the market's `rules_primary`, `rules_secondary`, `title` and `yes_sub_title`, as stored by the market index. If Kalshi edits any of them, or Pinnodds reschedules or renames the event, the hash stops matching and the review must be redone.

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

The file is re-read whenever its size or modification time changes, so edits apply without a restart. An unreadable or invalid file blocks every entry rather than allowing any: a wrong `version`, a missing field, two reviews for the same event and ticker, or a file over 1 MiB.

## Writing a review

`scripts/contract_rules.py` prepares and checks reviews from saved JSON. It never approves one.

1. Save the Pinnodds event as the pipeline sees it (for example from a captured event) and the Kalshi market (the raw API response or indexed metadata).
2. Draft a review. The hashes are filled in, both rule profiles are `unknown`, and the review expires after a day. The output file must not already exist.

   ```bash
   python scripts/contract_rules.py draft --event event.json --market market.json --ticker KXMLBGAME-26SEP302200CHCSD-SD --output draft.json
   ```

3. Read both contracts. Fill in all six dimensions for each side and the two `https` references, then merge the row into `data/contract-rules.json`.
4. Check it against the saved data. The command exits non-zero and prints the reason unless the review passes.

   ```bash
   python scripts/contract_rules.py check --event event.json --market market.json --ticker KXMLBGAME-26SEP302200CHCSD-SD
   ```

A review covers one Kalshi market. A game needs one review per ticker it may trade, so a two-way game needs two and a three-way game needs three.