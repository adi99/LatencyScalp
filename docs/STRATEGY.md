# Strategy

How LatencyScalp prices, matches, enters and exits trades.

## Edge and fees

The bot buys at the ask and expects to sell at the bid after Kalshi reprices, so it subtracts the spread and both fees:

```text
realizable edge = fair probability − ask − (ask − bid)
net edge        = realizable edge − entry fee − exit fee     (per contract)
enter only if     net edge ≥ MIN_EDGE_THRESHOLD  and  ask − bid ≤ MAX_BID_ASK_SPREAD
```

Kalshi's taker fee is `M × 0.07 × contracts × P × (1 − P)`, rounded up per order (M is the series' fee multiplier, read from Kalshi). Markets with `flat` fees are not entered. The fee peaks at 50¢ (1.75¢ per contract each way).

### Worked example

100 contracts, default settings:

| | A: rejected | B: accepted | C: rejected |
| --- | ---: | ---: | ---: |
| Pinnacle fair probability | 60% | 65% | 66% |
| Kalshi YES bid / ask | 51¢ / 52¢ | 51¢ / 52¢ | 49¢ / 53¢ |
| Realizable edge | 7¢ | 12¢ | 9¢ |
| Fees per contract | −3.45¢ | −3.37¢ | −3.40¢ |
| **Net edge per contract** | **3.55¢** | **8.63¢** | **5.60¢** |
| Decision | Below 5¢ threshold | **Buy 52¢ limit** | Spread 4¢ > 3¢ cap |

Near 50¢, Kalshi's ask must lag Pinnacle's fair value by roughly 9.5–11.5¢ to clear the threshold. Small orders are checked again with rounded fees: one contract pays 2¢ each way.

The strategy is long-only: entries buy YES at the ask and exits sell YES at the bid.

## Matching

Pinnodds and Kalshi name games differently, so [SportsMeld](https://sportsmeld.arbitragex.pro/docs) matches each Pinnacle game to its Kalshi game and outcomes. Only game-winner markets are traded; MMA, boxing and golf are filtered out.

- Each Pinnacle book is validated first: decimal odds only, and books whose implied probabilities sum outside 0.98–1.10 are rejected before vig removal.
- SportsMeld is never called on the hot path. A new game's first alert is held until the background match lands, then evaluated against fresh books.
- Doubtful answers are rejected, never guessed: no match, several candidates, doubleheaders, starts more than 90 minutes apart (`start_time_mismatch`), or one Kalshi game claimed by two Pinnacle games (`venue_game_contested`).
- Mappings last 24 hours and are refreshed by market-index rebuilds; rejections are remembered for a day.

### Three-way devig robustness

On three-way (home/draw/away) books, devig methods can disagree by a point or more. An entry must clear `MIN_EDGE_THRESHOLD` under both `DEVIG_METHOD_THREE_WAY` and `DEVIG_CHECK_METHOD_THREE_WAY`, or it is rejected as `devig_sensitive_edge`. Single-outcome soccer alerts priced from Pinnodds' `nvp` cannot be checked this way.

### Esports

With `esports` in `SPORTS_TO_MONITOR`, CS2, Dota 2, League of Legends and Valorant are matched locally against Kalshi's whole-match series. Team names must be equal after ignoring case, accents, punctuation and words such as esports, gaming, team and club; nothing is fuzzy-matched, so academy squads never match the main team.

Abbreviations and renamed teams match only through `ESPORTS_TEAM_ALIASES_FILE`. When the log shows `no_match` for a game Kalshi lists, add an alias, or pair the names in the dashboard's **Setup → Match review**. Aliases apply within seconds, without a restart. Check that both names are the same squad: a wrong alias trades the wrong team.

Betfair does not carry esports, so entries need Pinnodds REST verification; on the Stream plan every esports entry is rejected as `current_price_unverified`. Each market also needs a [contract-rule review](CONTRACT_RULES.md). Run esports in shadow first.

## Pinnacle price age

An entry may use no Pinnacle price older than `PINNODDS_ENTRY_MAX_AGE_SECONDS` (5), checked at evaluation and before sending. Freshness comes from Pinnodds' own timestamps, never receipt time. Tune it with **Analytics → Performance by Pinnacle price age** and **Markouts**: if older prices do worse, lower it.

Two optional filters, off by default: `PINNACLE_MIN_LIMIT` rejects alerts on markets where Pinnacle takes little money (confirm the feed sends `limit` first), and `PINNACLE_MIN_NVP_MOVE` rejects drops where Pinnacle only widened its margin.

## Entries

Before an entry is queued, the bot requires a verified match, trusted close-time metadata, a fresh WebSocket book, net edge above `MIN_EDGE_THRESHOLD`, acceptable volume, depth and spread, positive expected profit after fees, a current verified price ([SIGNAL_VERIFICATION.md](SIGNAL_VERIFICATION.md)), a contract-rule review and exposure room. Queued entries are checked again immediately before every submission.

Entries are IOC limit buys at the ask, sized by `KELLY_FRACTION` × edge ÷ (1 − price) of the bankroll. The bankroll is the Kalshi account's equity, read at startup and on every reconciliation (shadow uses `MAX_TOTAL_EXPOSURE`). Size is then capped by cash on the market's shard, contracts at the ask, `MAX_ENTRY_TO_BID_DEPTH_RATIO` of the bid depth, and the exposure limits.

## Exits

Each open position is checked on every book update, through its own exit queue. Triggers, in order:

1. **Stop loss:** the bid fell `MAX_LOSS_CENTS` below the entry bid. An empty bid side counts only after `EMPTY_BID_STOP_GRACE_SECONDS`.
2. **Timeout:** held for `MAX_HOLD_TIME_SECONDS`.
3. **Convergence:** Kalshi's mid reached the Pinnacle target and selling clears `MIN_NET_PROFIT_DOLLARS` after the exit fee.
4. **Break-even:** a small profit after both fees, after `BREAK_EVEN_MIN_HOLD_SECONDS`.
5. **Edge gone:** the live fair value no longer leaves upside over the bid.

### Maker exits

With `MAKER_EXITS_ENABLED=true`, convergence and break-even exits first rest a post-only sell at or inside the ask for `MAKER_EXIT_TIMEOUT_SECONDS`, then sell the rest at the bid. A resting maker exit is cancelled when the bid falls or a stop, timeout or operator exit applies. Confirm maker fill rates in a small live run.

### Urgent exits

Stop-loss, timeout and operator exits are committed as urgent and survive restarts. Each attempt sells the visible bid depth within `URGENT_EXIT_MAX_SLIPPAGE_CENTS` of the best bid; missing liquidity is retried, never counted as an exit. While an urgent exit is unresolved its market takes no entries, and above `MAX_URGENT_EXIT_EXPOSURE` no market does.

## Shadow paper trading

Shadow mode trades exactly as live does against a simulated exchange (`src/shadow/paper_exchange.py`); Kalshi supplies market data only and no order is sent.

- Each order's round trip is sampled around the latest live run's measured acknowledgement time (or `SHADOW_KALSHI_LATENCY_MS` until 20 samples exist), so a price move meanwhile costs the fill.
- Taker orders walk the live book within their limit. Maker sells fill only from public trades after the queue ahead.
- Fees are the real per-market fees. Paper equity is `MAX_TOTAL_EXPOSURE` plus the shadow ledger's realized P&L.
- Shadow writes only to `SHADOW_LEDGER_DATABASE_URL` (`data/ledger-shadow.db`).

Paper orders don't move the real book, and latency is modeled, not measured. Treat shadow P&L as an estimate and confirm it with small live runs before sizing up.
