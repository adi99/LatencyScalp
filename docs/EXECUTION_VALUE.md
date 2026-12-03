# Execution Value Model

Each entry is ranked by estimated net profit at its sized quantity. This is a stress model with conservative assumptions, not a calibrated forecast.

## Model Outcomes

Four scenarios after a fill:

```text
survival = convergence_probability * exp(-decay_per_second * execution_horizon)
ordinary = 1 - reversal_probability - failed_exit_probability

1. Convergence (ordinary * survival):  bid + max(0, fair_price - entry_ask)
2. Unchanged (ordinary * (1-survival)): current_bid
3. Reversal (reversal_probability):     max(0.01, bid - reversal_loss)
4. Failed exit (failed_exit_probability): total loss

expected_net = fill_probability * sum(probability * net_after_fees) - risk_buffer
```

**Default assumptions (conservative):**
- Fill probability: 0.5
- Convergence: 0.5
- Decay: 0.1/second
- Risk buffer: 0.5¢/share
- Reversal: 25% with 5¢ drop
- Failed exit: 2%

Change `EXECUTION_*` settings only after measuring actual fills. Maker fee savings are never credited.

## Evidence-Based Caps

After 20 fully closed positions with known fees:
- Estimate capped at observed net return per share minus 1.96 standard errors
- Evidence can only lower the estimate, never raise it

The engine also calculates a cap from comparable positions based on sport, price age, spread, depth ratio, and horizon. While evidence accumulates, the configured execution model remains in use. Available adverse evidence can reduce or block entries, including before 20 observations.

## Comparing Hosts

Capture `/status` snapshots from each region:

```bash
python scripts/compare_latency.py baseline.json candidate.json --output comparison.json
```

Compare percentiles, sample counts, and review ledger fills/fees separately. Paper fills are not execution evidence.
