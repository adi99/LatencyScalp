# Execution value and benchmarks

Every entry candidate is sized first: Kelly sizing, the Kalshi account's cash, exposure room, visible ask depth and the allowed share of exit bid depth. It must pass the edge, fee, book and liquidity checks, and its estimated net dollars at that size rank it against other queued opportunities. Admission rechecks live state and reserves capital atomically. The estimate is a model, not a calibrated forecast.

## The model

The taker model prices four outcomes, conditional on filling (prices in dollars):

```text
survival = convergence_probability * exp(-decay_per_second * execution_horizon)
ordinary = 1 - reversal_probability - failed_exit_probability
convergence: probability ordinary * survival;       bid current_bid + max(0, fair_price - entry_ask)
unchanged:   probability ordinary * (1 - survival); bid current_bid
reversal:    probability reversal_probability;      bid max(0.01, current_bid - reversal_loss)
failed exit: probability failed_exit_probability;   no proceeds (premium lost)
conditional_net = sum(probability * net_after_both_fees) - quantity * risk_buffer
expected_net    = fill_probability * conditional_net
```

The current bid already includes the spread, so the spread is not subtracted again. Bid depth limits size but cannot guarantee an exit. Each outcome pays its own rounded entry and exit fees at the market's taker rate; a failed exit keeps the entry fee and has no exit order. The execution horizon is elapsed processing time plus a request-tail allowance. The estimate is repeated at actual size and again before submission, and a refreshed quote does not reset the original receipt clock.

Defaults are stress assumptions, not measured rates: fill probability 0.5, convergence probability 0.5, decay 0.1 per second, risk buffer 0.5¢ per share, request-tail allowance 1 second, reversal 25% with a 5¢ bid drop, failed exit 2%. Change the `EXECUTION_*` settings only after measuring fills; `KALSHI_EXECUTION_FILL_PROBABILITY` overrides `EXECUTION_FILL_PROBABILITY` with a measured Kalshi fill rate. Calibrate on comparable fills and unfilled submissions, separated by sport, delay, size and verification cohort. Nothing is fitted automatically.

Maker entries are not enabled, and the estimate assumes taker exits even when maker exits are on: maker fee savings are not credited until fills show they are real.

## Evidence from completed positions

After at least 20 fully closed positions with known fees, the estimate is capped by their observed net return per share minus 1.96 standard errors. Evidence can only lower the estimate, never raise it, including negative bounds from smaller samples.

`production` admission also requires at least 20 fully closed, fee-accounted positions in a comparable cohort, defined by source sport, source-price age (1/3/5 s), spread (1/2/3¢), size relative to bid depth (10/25/50%) and estimated execution horizon (1/3/5 s). Unknown inputs, positions mixing cohorts and incomplete histories cannot qualify a cohort. The lower of the overall and cohort bounds applies. The cohort is checked again before submission and saved with the position and its exits; buys and exits record `verification_cohort`, and positions built from different cohorts become `mixed`.

Shadow and `tiny_production` runs collect samples without a qualified cohort. In production, entries without enough evidence are rejected while exits continue. On live startup, up to the latest 500 live exit records from the previous 24 hours are restored; records older than 24 hours no longer count. Collect tiny-stage evidence before trading a new cohort in production.

A production latency baseline ([LATENCY.md](LATENCY.md#calibrated-budgets)) needs at least 20 fully closed positions with positive net dollars and net dollars per share after both actual fees, and a positive lower bound. Partial sells count as one position, losses and settlements are included, and missing fees or incomplete exits block it. A positive gross markout alone does not qualify. Capture also requires a flat portfolio and no pending orders: pause entries, let exits and reconciliation finish, then capture.

## Hosting comparison

Capture `/status` snapshots over comparable matches in each candidate region, add a `benchmark_context` object (region, machine type, source event IDs, UTC window, sports, config revision, mode), then:

```bash
python scripts/compare_latency.py baseline.json candidate.json --output comparison.json
```

Compare P50/P95/P99 and sample counts for receipt-to-decision, decision-to-submit, attempt-to-response, submission-to-first-fill and submission-to-terminal-resolution (which includes reconciled cancels and unfilled orders). Keep unknown and incomplete submissions in the comparison. Daily P&L in the report is cumulative, not a matched return: compare over the same window and review the ledger's fills, fees and exits separately. Paper fills are never execution evidence, and fill markouts are midpoint observations, not realized returns. Before changing protocols, profile signing, connection reuse and cold metadata calls under the same load.