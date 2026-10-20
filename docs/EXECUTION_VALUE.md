# Directional venue selection and execution benchmarks

For each source alert and outcome, the bot compares available Kalshi and
Polymarket candidates and evaluates only the selected venue. A late mapping
response cannot submit the same alert to a second venue. The in-memory selection
cache is bounded to 5,000 alert/outcome keys; existing durable intent, duplicate
prevention and portfolio controls remain in force. Selection is not a reservation
or a promise of execution: if the chosen venue fails subsequent checks, the bot
does not automatically submit the other candidate.

Comparison uses a $100 reference entry budget, capped to visible ask depth and
the configured fraction of visible exit bid depth. Actual position sizing still
uses capital/risk limits. Ranking uses estimated net dollars at that reference
size; queued opportunities use estimated net dollars at their actual sized
quantity. This is an experiment, not a calibrated return forecast.

The taker model estimates a future executable bid conditional on filling:

```
survival = convergence_probability * exp(-decay_per_second * execution_horizon)
expected_exit_bid = current_bid + max(0, fair_price - entry_ask) * survival
conditional_net = quantity * (expected_exit_bid - entry_ask)
                  - entry_fee - exit_fee - quantity * risk_buffer
expected_net = fill_probability * conditional_net
```

Prices in the formula are dollars. The implementation uses cents at its book
boundary. Today's bid already incorporates spread, so spread is not subtracted
again. Future liquidity is uncertain: current bid depth limits size but cannot
guarantee an exit. Both fees use the market's fee model and taker treatment;
missing Polymarket delay prevents admission. Polymarket's horizon includes elapsed
processing/queue time, its rolling request/queue tail estimates and exchange
delay. Kalshi uses elapsed processing time plus a configurable request-tail
allowance. The estimate is repeated at actual size and before submission; a
refreshed source quote does not reset the original receipt clock when available.

Defaults are deliberately explicit assumptions: fill probability 0.5,
convergence probability 0.5, decay 0.1 per second, risk buffer 0.5 cents/share,
and Kalshi request-tail allowance 1 second. Override `EXECUTION_*` settings in
`.env` only after measuring fills; per-venue `KALSHI_EXECUTION_FILL_PROBABILITY` and
`POLYMARKET_EXECUTION_FILL_PROBABILITY` allow different measured fill rates.
Do not interpret these priors as measured probabilities. Calibrate on comparable
actual fills and rejected/unfilled submissions, separating sports, delays,
order sizes and incident-supported versus price-verified cohorts. No online
auto-fitting is enabled. The new admission gate can reject trades that passed
the previous full-convergence estimate.

Durable fill trade records now include `verification_cohort` for both buys and
exits. Positions accumulating entries from different cohorts become `mixed`;
their exits must not be credited entirely to either price or incident verification.
Older records without this field remain unknown. Aggregate daily P&L is explicitly
separate from this cohort attribution.

The [Polymarket fee contract](https://docs.polymarket.com/trading/fees) currently
lists sports taker rate 0.05. At that rate, buying 100 shares at $0.50 and selling
at $0.54 costs $2.492 in combined fees, leaving $1.508 before execution shortfall
and operating costs. Actual market parameters override category examples.

Complementary cross-venue arbitrage is not enabled. Name matching provides no
proof of identical overtime, postponement, cancellation or settlement treatment,
and two submitted legs are not atomic. No new maker-entry path is enabled. The
estimate assumes taker exits even when an existing maker-exit policy is used;
maker fee savings are not credited before evidence supports fill probability,
missed-fill cost and adverse selection.

## Hosting comparison

Capture status snapshots over comparable matches and workloads in each candidate
region, then run:

```
python scripts/compare_latency.py baseline.json candidate.json --output comparison.json
```

Include a `benchmark_context` object with region, machine type, source event IDs,
UTC window, sports, strategy/config revision and operating mode. Reports preserve
these labels, venue breakdowns, Betfair cohorts, execution-quality markouts and
daily realized net P&L with operating mode. Daily P&L is cumulative, not a matched
cohort return: compare differences over the same window and separately review
ledger fills, fees and exits. Never treat paper fills as actual execution evidence.

Compare p50/p95/p99 and sample counts for receipt-to-decision,
decision-to-submit, attempt-to-response, submission-to-first-fill and
submission-to-terminal-resolution. The last includes reconciled cancellations
and unfilled outcomes; a timeout alone is not definitive. Retain unknown and
incomplete submissions rather than dropping them from the comparison. Local
durations use same-session monotonic clocks; cross-host times include clock skew.
Actual-filled-entry markouts are midpoint observations, not realized exit returns.

Profile signing and SDK preparation, connection reuse and cold metadata calls
under the same load before changing protocols. Compare cold and warm sessions,
and include rate limits, delay and partial-fill outcomes. This change supplies
measurement support; it does not run regional trading trials or choose a host.
