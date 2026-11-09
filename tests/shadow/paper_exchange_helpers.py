"""Shared builders for test_paper_exchange.py (shadow paper exchange and confirmation risk); other test modules use them too."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

from src.shadow.paper_exchange import PaperExchange, PaperTradingClient
from src.utils.liquidity_filter import FeeCalculator


KX, PM = "KX-GAME", "PM-123"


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


def exchange(book, *, latency=0.0, delay=None, on_sleep=None):
    async def sleep(seconds):
        if on_sleep:
            on_sleep()
        if seconds >= 60:
            await asyncio.Event().wait()  # long waits (expiry) never end on their own here
        await asyncio.sleep(0)
    paper = PaperExchange(book, fee_calculator=FeeCalculator(fee_coefficient=0.07),
                          latency_seconds=lambda ticker: latency, sports_delay=lambda ticker: delay,
                          sleep=sleep, clock=lambda: 1000.0)
    # Matching-only fixtures explicitly opt out of confirmation simulation.
    paper.confirmation_seconds = 0
    paper.confirmation_failure_probability = 0
    fills, updates = [], []
    paper.fill_callbacks.append(lambda update: fills.append(update["msg"]))
    paper.order_callbacks.append(lambda update: updates.append(update["msg"]))
    return paper, fills, updates


def client(paper, real=None):
    return PaperTradingClient(real or SimpleNamespace(get_market=AsyncMock(return_value={"ticker": KX})), paper)
