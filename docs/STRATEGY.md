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

[SportsMeld](https://sportsmeld.arbitragex.pro/docs) matches Pinnacle games to Kalshi markets. Only game-winner markets are traded. In 3-way soccer games the draw market (Kalshi "Tie", settled on 90 minutes plus stoppage time) is traded like each team: the bot buys its YES when the ask is at least the minimum net edge below Pinnacle's no-vig draw probability.

**Validation:**
- Odds must sum between 0.98–1.10
- No ambiguous matches, doubleheaders, or >90min start time differences
- Mappings last 24 hours

**Esports:** CS2, Dota 2, LoL, Valorant matched locally by team name. Add aliases in **Setup → Match review** for abbreviations.

## Entry Requirements

Before buying, the bot checks:
- Verified match and fresh WebSocket book (<2s old)
- Net edge ≥ 5¢ per contract after fees
- Current Pinnodds price (REST verification when enabled, otherwise SSE, at most 1s old)
- Price age <5s (`PINNODDS_ENTRY_MAX_AGE_SECONDS`)
- Sufficient depth and volume
- Exposure room within limits
- One entry per game: no buy on either side of a game within 120 s of the last buy fill, or while it has an open position or buy (fixed, not a setting). A buy that ends unfilled leaves the game free
- Esports only: no entry after a game's Pinnacle market reopens (an alert after 5 minutes with none, such as a break between maps) until alerts have flowed for 120 s without a 60 s pause, at most 20 minutes, since its first prices can still carry the view from before the break (fixed). Time this bot was disconnected does not count as silence

## Entry Sizing

Choose a mode under **Setup → Settings → Strategy settings → Entry sizing**.

| Mode | How it sizes a buy |
| --- | --- |
| **Quarter-Kelly** (default) | Bets a quarter of the Kelly stake: `edge ÷ (1 − price) ÷ 4` of available cash. **Max bankroll per entry (%)** sets an additional spending cap. |
| **Half-Kelly** | The same, with half the Kelly stake (`÷ 2`). |
| **Full Kelly** | The whole Kelly stake (`÷ 1`): four times quarter-Kelly before caps, with the largest swings. |
| **Fixed cash percentage** | Uses **Cash per entry (%)** of available cash as the budget for one buy, including its entry fee. |

Whichever mode trades, every entry records the size full, half and quarter Kelly would have bought under the same exposure, cash and per-minute caps (`kelly_sizes` in the entry's risk context, next to `sizing_mode`). A run can then be compared across the three: each trade's per-contract result times each size. Liquidity caps (half the bid depth) are applied only to the traded size, so a recorded size can exceed what the book allowed.

For example, with **$600 available cash** and **$400 in open contracts**, a **3%** fixed setting budgets **$18** for one buy, including the fee. The engine rounds down to whole contracts. Market depth, cash in the relevant Kalshi exchange shard, and exposure limits may reduce the order or leave too little room for one contract. The entry checks above apply in both modes.

Choose **Save for next restart** to store the change. The new settings apply when the engine next starts. See [Entry sizing settings](CONFIGURATION.md#entry-sizing) for defaults and accepted values.

### Cash on the Dashboard

- **Home → Available cash** shows live Kalshi cash available for entries after the bot accounts for pending buys. It excludes the value of open contracts.
- **Home → Kalshi cash history** charts the latest Kalshi-reported cash balance for each recorded UTC day. The current **Available cash** figure can be lower when the bot has cash reserved for orders. The chart uses exchange execution timestamps when available and marks movements its recorded fills cannot explain.
- **Trades → Positions** shows open holdings and exit status. The dashboard reports estimated unrealized P&L separately from cash.

## Exit Triggers

Positions sell when (in order):
1. **Stop loss:** Bid drops 5¢ below the bid at entry, or the book shows no bid for 5 seconds (`EMPTY_BID_STOP_GRACE_SECONDS`). The trigger is logged.
2. **Timeout:** Held 60 seconds (`MAX_HOLD_TIME_SECONDS`), unless Pinnacle still shows an edge over the bid after the spread; then held until the edge is gone or the Kalshi book has been unusable for 5 seconds, never past 5 minutes
3. **Convergence:** Kalshi reaches Pinnacle target with profit
4. **Break-even:** Small profit after 5s hold, only when Pinnacle shows no more edge or has no price
5. **Edge gone:** Fair value no longer beats the bid after the spread. The spread counts up to `MAX_BID_ASK_SPREAD`, so sellers pulling their quotes do not trigger it

**Pinnacle's price while holding:** exits use the verified price (at most 1s old) or else the newest one at most `PINNODDS_ENTRY_MAX_AGE_SECONDS` old, from the alert stream or a REST copy of the held game. The stream carries price drops only, so the REST copy is refreshed in the background once a second per held game and shared by every exit check. A board read before the latest alert never overrides that alert.

**Urgent exits** (stop/timeout/manual) survive restarts and retry until filled.

## Shadow Mode (Paper Trading)

Simulates real trading with live feeds:
- Uses measured latency from previous live runs (or 20ms default)
- Walks the live book for fills
- Uses real fees and spreads
- Separate ledger: `data/ledger-shadow.db`

Shadow P&L is an estimate—validate with small live runs before scaling.
