# LatencyScalp
It is used for Latency scalping in Kalshi

## Safe shutdown

Ctrl+C, SIGTERM, and kill-switch shutdown block new entries and discard unsent
buys. Already-submitted orders are reconciled while the Kalshi stream and exit
monitor remain active. Shutdown does not flush fresh buys.

If positions or uncertain orders remain, the bot stays in exit-only mode until
they are resolved. Stops and timeouts can sell partial visible bid liquidity;
missing liquidity is reported and retried, not treated as a successful exit.
Repeated shutdown-incomplete warnings require operator attention. Force-killing
the process stops tracking and can leave exchange exposure unmanaged.

`TradeExecutor.stop()`, `shutdown()`, and `emergency_stop()` return a report.
Callers must keep the event loop, exchange stream, and exit monitor alive when
`safe_to_disconnect` is false; the main bot implements this lifecycle.
