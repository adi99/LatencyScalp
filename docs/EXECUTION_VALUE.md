# Directional venue selection and execution benchmarks

For each source alert and outcome, the bot compares available Kalshi and
Polymarket candidates and evaluates only the selected venue. A late mapping
response cannot submit the same alert to a second venue. The in-memory selection
cache is bounded to 5,000 alert/outcome keys; existing durable intent, duplicate
prevention and portfolio controls remain in force. Selection is not a reservation
or a promise of execution: if the chosen venue fails subsequent checks, the bot
does not automatically submit the other candidate.

Comparison uses each venue's feasible position size, accounting for Kelly
sizing, available venue cash, exposure capacity, visible ask depth and the
configured fraction of visible exit bid depth. Candidates must pass the edge,
fee, book and liquidity checks before ranking; Polymarket's minimum order size
also applies. Ranking uses estimated net dollars at that feasible size.
Admission still rechecks the live state and reserves capital atomically.
This is an experiment, not a calibrated return forecast.

A rejected evaluation may retry on its already selected venue while no order
has been admitted. Concurrent evaluations are serialized per alert/outcome.
Once queued, or if admission raises with an uncertain outcome, the selection
cannot retry or switch venues. This permits a delayed verification signal to
unblock a previously rejected entry without submitting the alert on both venues.

The taker model prices four outcomes conditional on filling:

```
survival = convergence_probability * exp(-decay_per_second * execution_horizon)
ordinary = 1 - reversal_probability - failed_exit_probability
convergence: probability ordinary * survival; bid current_bid + max(0, fair_price - entry_ask)
unchanged:   probability ordinary * (1 - survival); bid current_bid
reversal:    probability reversal_probability; bid max(0.01 cents, current_bid - reversal_loss)
failed exit: probability failed_exit_probability; zero proceeds (lose the premium)
conditional_net = sum(probability * net_after_both_fees_for_that_outcome)
                  - quantity * risk_buffer
expected_net = fill_probability * conditional_net
```

Prices in the formula are dollars. The implementation uses cents at its book
boundary. Today's bid already incorporates spread, so spread is not subtracted
again. Future liquidity is uncertain: current bid depth limits size but cannot
guarantee an exit. Each scenario charges its own rounded entry/exit fees; failed
liquidation retains the entry fee and assumes no exit proceeds or exit order.
Fees use the market's fee model and taker treatment;
missing Polymarket delay prevents admission. Polymarket's horizon includes elapsed
processing/queue time, its rolling request/queue tail estimates and exchange
delay. Kalshi uses elapsed processing time plus a configurable request-tail
allowance. The estimate is repeated at actual size and before submission; a
refreshed source quote does not reset the original receipt clock when available.

Defaults are deliberately explicit assumptions: fill probability 0.5,
convergence probability 0.5, decay 0.1 per second, risk buffer 0.5 cents/share,
and Kalshi request-tail allowance 1 second. Conditional-on-fill reversal risk is
25%, with a 5-cent bid drop, and failed-liquidation risk is 2%, with the whole
premium lost. These are configurable stress assumptions, not measured rates.
Override `EXECUTION_*` settings in
`.env` only after measuring fills; per-venue `KALSHI_EXECUTION_FILL_PROBABILITY` and
`POLYMARKET_EXECUTION_FILL_PROBABILITY` allow different measured fill rates.
Do not interpret these priors as measured probabilities. Calibrate on comparable
actual fills and rejected/unfilled submissions, separating sports, delays,
order sizes and incident-supported versus price-verified cohorts. No online
auto-fitting of scenario probabilities is enabled. After at least 20 completely
closed positions with known fees on a venue, the model can only tighten its
estimate using that venue's observed net return per share minus 1.96 standard
errors across positions. This broad historical cap is a conservative diagnostic,
not a forecast for a different sport, price or execution environment. An incomplete
exit does not discard the bound from completed positions. Negative bounds from
smaller samples also tighten the estimate; they never raise it.

Normal `production` admission additionally requires at least 20 fully closed,
fee-accounted positions in a comparable execution cohort on that venue. Cohorts
use source sport ID, source-price age (1/3/5-second boundaries), spread
(1/2/3 cents), order quantity relative to bid depth (10/25/50%), and estimated
execution horizon (1/3/5 seconds). Unknown inputs, mixed-cohort positions and
incomplete histories cannot establish qualification. Actual net returns conditional
on fills cap the configured estimate; the lower of venue and cohort bounds wins.
The cohort is checked again immediately before submission and saved with the
position and its realized exits. This does not fit or validate the scenario
probabilities, nor does it remove adverse selection or sampling uncertainty.

Shadow and `tiny_production` runs can collect samples without a qualified cohort.
Production entries with insufficient evidence are rejected, while exits continue.
On live startup, the latest 500 exit records (the execution-quality window) from
the preceding 24 hours are restored from the ledger. Only live records are loaded;
records expire for cohort admission after 24 hours. Restored evidence constrains
admission but is not republished or counted as this run's baseline evidence.
Old records lacking cohort metadata cannot qualify a cohort. A truncated position
history is incomplete, not a profitable completed sample. Collect new tiny-stage
evidence before promoting a previously unmeasured cohort to production.
The new admission gate can reject trades that passed
the previous full-convergence estimate.

Production baseline qualification separately requires at least 20 completely
closed positions on **each enabled venue**, positive net dollars and net dollars
per share after both actual fees, and a positive lower bound as above. Partial
sells count as one position, losses and settlement exits remain included, and
missing fee evidence or incomplete exit histories block qualification. A positive
gross midpoint markout alone cannot qualify a baseline. The normal approximation
does not prove profitability under heavy tails or changing market conditions.
Sell evidence is committed atomically with the fill and rebuilt identically for
running and stopped-run baselines. Old baselines without it must be recaptured.
Capture also requires a flat portfolio and no pending orders, so profitable
closed trades cannot conceal trapped losing positions or unconfirmed matches.
Pause new entries, let exits and reconciliation finish, then capture the baseline.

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
