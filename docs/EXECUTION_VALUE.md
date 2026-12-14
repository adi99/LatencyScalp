# Execution Value Model (removed)

Until 14 Dec 2026 every entry also had to pass an execution value check: a
scenario model (Kalshi catches up / does not move / reverses / exit fails)
estimated the expected profit per contract after fees, and refused the entry
below `MIN_PROFIT_AFTER_FEES` (`execution_value_insufficient`, and again before
sending as `execution_value_expired`).

Its probabilities were configured guesses (`EXECUTION_FILL_PROBABILITY`,
`EXECUTION_CONVERGENCE_PROBABILITY`, `EXECUTION_DECAY_PER_SECOND`,
`EXECUTION_REVERSAL_PROBABILITY`, `EXECUTION_REVERSAL_LOSS_CENTS`,
`EXECUTION_FAILED_EXIT_PROBABILITY`, `EXECUTION_RISK_BUFFER_CENTS`,
`EXECUTION_REQUEST_TAIL_SECONDS`) that were never measured from fills. With
them the model gave about a 32% chance of a winning outcome and refused every
gap the strategy found; a 15c gap at 59/60c came out at -2.4c per contract.

The model and all of those settings were removed, in paper trading and
production alike. Setting any of them in the environment has no effect. An
entry is now decided by the net edge minimum (`MIN_EDGE_THRESHOLD`, after the
spread and both fees), the current-price check, sizing against cash, bid
depth and 24-hour volume, fees at the order's size, order-book checks and the
hard risk limits.

Each entry still records its execution cohort (sport, Pinnacle price age,
spread, size to bid depth, delay since the alert) under
`risk_context.execution_value`, so closed positions can be grouped by the
conditions known before submission.

## Comparing Hosts

Capture `/status` snapshots from each region:

```bash
python scripts/compare_latency.py baseline.json candidate.json --output comparison.json
```

Compare percentiles, sample counts, and review ledger fills/fees separately. Paper fills are not execution evidence.
