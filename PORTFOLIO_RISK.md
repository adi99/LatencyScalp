# Portfolio-level risk controls

Per-market edge and position checks are necessary but not sufficient: many small,
individually valid positions can still create one large game, league, time-window, or
strategy exposure. `PortfolioRiskEngine` is therefore called inside the position
manager's global reservation lock before an entry becomes pending.

## Admission sequence

For each buy candidate the engine:

1. blocks entries during a consecutive-loss cooldown;
2. scales requested contracts for observed volatility and current drawdown;
3. calculates filled plus pending exposure by event, sport, league, start-time bucket,
   strategy, and correlation group;
4. caps size against each dimension and the rolling turnover budget;
5. applies a liquidity loss multiplier based on visible depth and spread;
6. enforces fee, settlement-pending, and unresolved-market budgets; and
7. returns an approved size or a stable rejection reason.

The ordinary per-ticker Kelly, total-capital, correlated-exposure, and pending-order
checks still run afterward. Exits are never blocked by the entry admission engine.

## Exposure semantics

`gross` is premium capital at risk. `net` is directional YES premium minus NO premium
within a reporting dimension. `netted_loss` is stricter: a payout credit is recognized
only when all outcomes in an explicitly exhaustive group are held. Correlated markets
that are not mutually exclusive receive no credit.

The liquidity-adjusted estimate multiplies premium at risk when displayed dollar depth
is insufficient and adds a spread penalty. Missing depth is treated conservatively as a
2x loss multiplier. This is a risk estimate, not a price forecast or VaR model.

## Required order metadata

`execution_context` may contain:

- `event_id`, `sport`, `league`, `start_time`, and `strategy_id`;
- `correlation_group` for outcomes driven by the same game result;
- `outcome_group`, `outcome`, and `outcome_count` for exhaustive netting;
- `book_depth_dollars`, `spread_cents`, and `volatility`;
- `settlement_pending` or `unresolved` when the market cannot be treated as ordinary
  open exposure;
- `estimated_fee_per_contract`, which sizes the order to the remaining fee budget
  (a legacy `estimated_fee_dollars` total is spread over the requested size).

`LatencyBot` fills in `event_id` and `correlation_group` (the Kalshi event ticker),
`sport` (the Pinnodds sport id), `league` (the Kalshi series ticker), `start_time`, the
exhaustive outcome group for YES entries, and `spread_cents` plus `book_depth_dollars`
(dollar size at the same contract's best bid, where losses are realized) read at
execution time. `volatility` is not estimated yet, so the volatility multiplier is
inactive.

Missing event IDs are conservatively derived from the market ticker. Missing leagues
fall back to sport, and missing strategy IDs use `latency_scalp`. Unknown liquidity is
penalized rather than assumed deep.

## Durability and operations

Portfolio rolling turnover, fee spend, equity peak, drawdown, loss streak, and cooldown
deadline are committed atomically with fills in `daily_accounting.portfolio_state`.
Startup migration adds this nullable JSON column to older ledgers, and restart recovery
restores the state before trading becomes ready.

The control-plane status payload exposes `portfolio_risk`, including all dimension
buckets and current budget state. Alerting should track concentration near 80%, any
non-zero unresolved/settlement exposure near market close, drawdown, and cooldown time.
Configuration values are deployment-scaled during `tiny_production`.
