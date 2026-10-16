"""Benchmark Kalshi order-book best-price lookups and delta application.

    python scripts/benchmark_orderbook.py [--levels 10 100 1000] [--repeat 20000]

Prints the mean time per call in microseconds. Offline; no credentials needed.
"""

import argparse
import random
import sys
import timeit
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.kalshi.websocket import KalshiOrderbookManager  # noqa: E402

TICKER = "BENCH"


def _book(levels: int) -> KalshiOrderbookManager:
    """A ready book with ``levels`` price levels per side, on a 0.01-cent grid."""
    manager = KalshiOrderbookManager()
    manager.set_resync_callback(lambda ticker: None)
    step = 49.0 / levels
    prices = [round(1 + i * step, 2) for i in range(levels)]
    manager.update_orderbook({
        "type": "orderbook_snapshot", "sid": 1, "seq": 1,
        "msg": {
            "market_ticker": TICKER,
            "yes_dollars_fp": [[f"{p / 100:.4f}", "10.00"] for p in prices],
            "no_dollars_fp": [[f"{p / 100:.4f}", "10.00"] for p in prices],
        },
    })
    assert manager.is_ready(TICKER)
    return manager


def _deltas(manager: KalshiOrderbookManager, count: int):
    """Deltas that add and remove depth, often at the best price."""
    rng = random.Random(7)
    prices = sorted(manager.orderbooks[TICKER]["yes"])
    seq = 1
    for _ in range(count):
        seq += 1
        price = prices[-1] if rng.random() < .5 else rng.choice(prices)
        size = "5.00" if rng.random() < .5 else "-5.00"
        yield {"type": "orderbook_delta", "sid": 1, "seq": seq, "msg": {
            "market_ticker": TICKER, "price_dollars": f"{price / 100:.4f}",
            "delta_fp": size, "side": "yes"}}


def run(levels, repeat):
    print(f"{'levels':>7} {'best bid+ask (us)':>18} {'delta + best (us)':>18}")
    for count in levels:
        manager = _book(count)
        lookup = timeit.timeit(lambda: manager.get_best_bid_ask(TICKER), number=repeat)
        deltas = list(_deltas(manager, repeat))
        it = iter(deltas)

        def apply_and_read():
            manager.update_orderbook(next(it))
            manager.get_best_bid_ask(TICKER)

        applied = timeit.timeit(apply_and_read, number=repeat)
        print(f"{count:>7} {lookup / repeat * 1e6:>18.3f} {applied / repeat * 1e6:>18.3f}")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--levels", type=int, nargs="+", default=[10, 100, 1000, 4900])
    parser.add_argument("--repeat", type=int, default=20000)
    args = parser.parse_args()
    run(args.levels, args.repeat)


if __name__ == "__main__":
    main()
