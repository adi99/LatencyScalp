"""Shared builders for test_latency_tracker.py (latencyTracker on Kalshi and Polymarket); other test modules use them too."""

from src.kalshi.websocket import KalshiOrderbookManager
from src.strategy.latency_tracker import LatencyTracker, alert_context
from src.utils.liquidity_filter import FeeCalculator


def snapshot(seq=1, yes=50, no=48):
    return {'type': 'orderbook_snapshot', 'sid': 1, 'seq': seq,
            'msg': {'market_ticker': 'TEST',
                    'yes_dollars_fp': [[f'{yes / 100:.4f}', '100.00']],
                    'no_dollars_fp': [[f'{(100 - no) / 100:.4f}', '100.00']]}}


def delta(seq, price, quantity='100.00', side='yes'):
    return {'type': 'orderbook_delta', 'sid': 1, 'seq': seq,
            'sending_ts_ms': 1000000,
            'msg': {'market_ticker': 'TEST', 'price_dollars': f'{price / 100:.4f}',
                    'delta_fp': quantity, 'side': side, 'ts_ms': 999999}}


def tracker(**kwargs):
    books = KalshiOrderbookManager()
    books.update_orderbook(snapshot())
    return LatencyTracker(books, FeeCalculator(), min_edge=.05, min_profit=.01,
                          convergence_cents=2, **kwargs)


def begin(t, side='yes', fair=.65, **kwargs):
    alert = alert_context({'id': 'event', 'moneyline': {'home': -200, 'away': 180},
                           'alert_id': 'original', 'received_at': 100,
                           'alert_received_monotonic_ns': 1})
    return t.begin(alert, ticker='TEST', side=side, fair_prob=fair,
                   size=10, price=52, **kwargs)


def apply(t, update):
    t.books.update_orderbook(update)
    t.on_orderbook_update(update)
