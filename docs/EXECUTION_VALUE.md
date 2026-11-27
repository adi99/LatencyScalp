# Execution value

Every entry candidate is sized first (Kelly, cash, exposure room, ask depth, exit bid depth), must pass the edge, fee, book and liquidity checks, and is ranked by its estimated net dollars at that size. The estimate is a model, not a calibrated forecast.

## The model

Four outcomes, conditional on a fill (prices in dollars):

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

Each outcome pays its own entry and exit fees; the spread is already in the bid. The estimate is repeated at actual size and again before submission.

Defaults are stress assumptions, not measured rates: fill 0.5, convergence 0.5, decay 0.1 per second, risk buffer 0.5¢ per share, request tail 1 s, reversal 25% with a 5¢ drop, failed exit 2%. Change the `EXECUTION_*` settings only after measuring fills; nothing is fitted automatically. Maker fee savings are never credited.

## Evidence from completed positions

- After 20 fully closed positions with known fees, the estimate is capped by their observed net return per share minus 1.96 standard errors. Evidence can only lower it.
- `production` entries also need 20 such positions in a comparable cohort (sport, price age, spread, size relative to depth, execution horizon); entries without enough evidence are rejected while exits continue. Collect it at the `tiny_production` stage first.
- A production latency baseline ([LATENCY.md](LATENCY.md#calibrated-budgets)) needs 20 fully closed positions with positive net results after both fees. Gross markouts alone don't qualify. Capture it with a flat portfolio and no pending orders.

## Comparing hosts

Capture `/status` snapshots over comparable matches in each region, add a `benchmark_context` (region, machine, events, time window, settings, mode), then:

```bash
python scripts/compare_latency.py baseline.json candidate.json --output comparison.json
```

Compare percentiles and sample counts, keep incomplete submissions in, and review the ledger's fills, fees and exits separately. Paper fills are never execution evidence.
