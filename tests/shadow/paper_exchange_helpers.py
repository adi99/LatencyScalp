"""Shared builders for test_paper_exchange.py (shadow paper exchange and confirmation risk); other test modules use them too."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

from src.shadow.paper_exchange import PaperExchange, PaperTradingClient
from src.utils.liquidity_filter import FeeCalculator


KX = "KX-GAME"


class Book:
    """Books as both venues' managers report them: YES bids and implied asks, in cents."""

    def __init__(self):
        self.levels = {}
        self.ready = True

    def set(self, ticker, *, asks=(), bids=()):
        self.levels[ticker] = {"yes": [{"price": p, "type": "ask", "size": s} for p, s in asks]
                               + [{"price": p, "type": "bid", "size": s} for p, s in bids]}

    def get_orderbook_snapshot(self, ticker):
        return self.levels.get(ticker) if self.ready else None

    def is_ready(self, ticker):
        return self.ready and ticker in self.levels


def exchange(book, *, latency=0.0, on_sleep=None):
    async def sleep(seconds):
        if on_sleep:
            on_sleep()
        if seconds >= 60:
            await asyncio.Event().wait()  # long waits (expiry) never end on their own here
        await asyncio.sleep(0)
    paper = PaperExchange(book, fee_calculator=FeeCalculator(fee_coefficient=0.07),
                          latency_seconds=lambda ticker: latency,
                          sleep=sleep, clock=lambda: 1000.0)
    fills, updates = [], []
    paper.fill_callbacks.append(lambda update: fills.append(update["msg"]))
    paper.order_callbacks.append(lambda update: updates.append(update["msg"]))
    return paper, fills, updates


def client(paper, real=None):
    return PaperTradingClient(real or SimpleNamespace(get_market=AsyncMock(return_value={"ticker": KX})), paper)


async def executor_drill(directory):
    """A stop-loss exit run through the real executor and ledger against the paper exchange.

    Synthetic books; the client cannot reach a real venue. Each order is waited
    on until it has actually finished rather than for a fixed time.
    """
    import time
    from src.shadow.paper_exchange import TERMINAL
    from src.storage.ledger import TransactionalLedger
    from src.strategy.executor import TradeExecutor
    from src.strategy.position_manager import PositionManager
    from src.strategy.urgent_exit import bounded_bid_plan

    book = Book()
    paper = PaperExchange(book, fee_calculator=FeeCalculator(fee_coefficient=.07),
                          latency_seconds=lambda _: .01, latency_jitter=0)
    # No real venue object is available to receive an order, even on a bug.
    paper_client = PaperTradingClient(SimpleNamespace(orderbook_manager=book), paper)
    manager = PositionManager(1000, 1000)
    ledger = TransactionalLedger('sqlite+aiosqlite:///' + (directory / 'paper-ledger.db').as_posix())
    await ledger.initialize()
    executor = TradeExecutor(paper_client, manager, ledger, submissions_enabled=False, paper_trading=True,
                             metrics_file=str(directory / 'paper-metrics.json'))
    steps = []

    async def settled(key):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            await asyncio.sleep(.01)
            if (not paper._tasks and key not in manager.pending_orders
                    and all(order.status in TERMINAL for order in paper.orders.values())):
                return
        raise AssertionError(f"Paper order {key} did not finish")

    async def submit(key, action, size, price):
        order_id = await executor.execute_trade(
            ticker='DRILL-GAME', side='yes', action=action, price=price, size=size,
            edge=.2 if action == 'buy' else 0, sizing_edge=.2 if action == 'buy' else None,
            client_order_id=key, pinnacle_price=.75 if action == 'buy' else 0,
            close_reason='stop_loss' if action == 'sell' else None)
        if order_id:
            queue = executor.exit_queue if action == 'sell' and executor.exit_queue is not None else executor.order_queue
            request = queue.get_nowait()
            try:
                await executor._process_order(request)
            finally:
                queue.task_done()
        await settled(key)
        positions = await manager.get_all_positions()
        steps.append({'held_after': sum(p['size'] for p in positions),
                      'urgent_remaining': sum((p.get('urgent_exit') or {}).get('remaining', 0) for p in positions)})

    try:
        book.set('DRILL-GAME', bids=[(51, 100)], asks=[(52, 100)])
        await submit('entry', 'buy', 10, 52)
        await executor.persist_exit_requirement('DRILL-GAME', 'yes', 'stop_loss', 10)
        book.set('DRILL-GAME', bids=[(48, 3), (47, 3), (45, 100)], asks=[(50, 100)])
        limit, size = bounded_bid_plan(book, 'DRILL-GAME', 'yes', 48, 10, 2)
        await submit('partial-exit', 'sell', size, limit)
        book.set('DRILL-GAME', bids=[], asks=[(50, 100)])
        await submit('empty-book-exit', 'sell', 4, 46)
        book.set('DRILL-GAME', bids=[(54, 10)], asks=[(55, 100)])
        await submit('recovered-price-exit', 'sell', 4, 54)
        await executor.metrics_tracker._maybe_write(force=True)
        return {'steps': steps, 'realized_net_dollars': await ledger.realized_pnl_total(),
                'completed_metric_slices': len(executor.metrics_tracker.trades),
                'metrics_net_dollars': sum(t.pnl or 0 for t in executor.metrics_tracker.trades)}
    finally:
        await paper.close()
        await ledger.close()
