# Strategy

## Edge Calculation

The bot buys at the ask and sells at the bid, so it subtracts spread and both fees:

```text
net edge = fair probability − ask − spread − entry fee − exit fee
enter if:  net edge ≥ 0.05 (MIN_EDGE_THRESHOLD)  AND  spread ≤ 0.03 (MAX_BID_ASK_SPREAD)
```

**Example:** 100 contracts, Pinnacle fair 65%, Kalshi 51¢/52¢
- Realizable edge: 12¢
- Fees: −3.37¢ per contract
- **Net edge: 8.63¢** ✓ Buy at 52¢

Near 50¢, Kalshi must lag Pinnacle by ~10¢ to clear the threshold.

## Matching Games

[SportsMeld](https://sportsmeld.arbitragex.pro/docs) matches Pinnacle games to Kalshi markets. Only game-winner markets are traded.

**Validation:**
- Odds must sum between 0.98–1.10
- No ambiguous matches, doubleheaders, or >90min start time differences
- Mappings last 24 hours

**Esports:** CS2, Dota 2, LoL, Valorant matched locally by team name. Add aliases in **Setup → Match review** for abbreviations.

## Entry Requirements

Before buying, the bot checks:
- Verified match and fresh WebSocket book (<2s old)
- Net edge ≥ 5¢ per contract after fees
- Current verified price (Pinnodds REST or Betfair, <1s old)
- Contract rule review (see [CONTRACT_RULES.md](CONTRACT_RULES.md))
- Price age <5s (`PINNODDS_ENTRY_MAX_AGE_SECONDS`)
- Sufficient depth and volume
- Exposure room within limits

**Sizing:** Quarter-Kelly, capped by cash, ask depth, bid depth ratio, and exposure limits.

## Exit Triggers

Positions sell when (in order):
1. **Stop loss:** Bid drops 5¢ below entry
2. **Timeout:** Held 60 seconds
3. **Convergence:** Kalshi reaches Pinnacle target with profit
4. **Break-even:** Small profit after 5s hold
5. **Edge gone:** Fair value no longer beats the bid

**Urgent exits** (stop/timeout/manual) survive restarts and retry until filled.

## Shadow Mode (Paper Trading)

Simulates real trading with live feeds:
- Uses measured latency from previous live runs (or 20ms default)
- Walks the live book for fills
- Uses real fees and spreads
- Separate ledger: `data/ledger-shadow.db`

Shadow P&L is an estimate—validate with small live runs before scaling.