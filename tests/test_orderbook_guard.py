import time

from src.utils.orderbook_guard import OrderbookGuard


class _OrderbookManager:
    def __init__(self):
        self.ready = True
        self.age = 0.5
        self.best = {
            ("TEST", "yes"): (50, 52),
            ("TEST", "no"): (48, 50),
        }
        self.depth = {
            ("TEST", "no", 48): 25,
            ("TEST", "yes", 50): 25,
        }

    def is_ready(self, ticker):
        return self.ready

    def get_age_seconds(self, ticker):
        return self.age

    def get_best_bid_ask(self, ticker, side):
        return self.best.get((ticker, side), (None, None))

    def get_depth(self, ticker, side, price):
        return self.depth.get((ticker, side, price), 0)


def _guard(**overrides):
    kwargs = {
        "max_age_seconds": 2.0,
        "max_spread_dollars": 0.05,
        "min_depth": 10,
        "market_close_buffer_seconds": 300,
    }
    kwargs.update(overrides)
    return OrderbookGuard(**kwargs)


def test_entry_requires_snapshot():
    manager = _OrderbookManager()
    manager.ready = False

    result = _guard().validate(
        orderbook_manager=manager,
        ticker="TEST",
        side="yes",
        action="buy",
        price=52,
        size=1,
    )

    assert not result.ok
    assert "snapshot" in result.reason


def test_entry_rejects_stale_book():
    manager = _OrderbookManager()
    manager.age = 2.5

    result = _guard().validate(
        orderbook_manager=manager,
        ticker="TEST",
        side="yes",
        action="buy",
        price=52,
        size=1,
    )

    assert not result.ok
    assert "stale" in result.reason


def test_entry_rejects_crossed_book():
    manager = _OrderbookManager()
    manager.best[("TEST", "yes")] = (53, 52)

    result = _guard().validate(
        orderbook_manager=manager,
        ticker="TEST",
        side="yes",
        action="buy",
        price=52,
        size=1,
    )

    assert not result.ok
    assert "Crossed" in result.reason


def test_entry_requires_depth_at_intended_price():
    manager = _OrderbookManager()
    manager.depth[("TEST", "no", 48)] = 5

    result = _guard().validate(
        orderbook_manager=manager,
        ticker="TEST",
        side="yes",
        action="buy",
        price=52,
        size=10,
    )

    assert not result.ok
    assert "Insufficient depth" in result.reason


def test_exit_uses_bid_side_depth_at_intended_price():
    manager = _OrderbookManager()

    result = _guard().validate(
        orderbook_manager=manager,
        ticker="TEST",
        side="yes",
        action="sell",
        price=50,
        size=10,
    )

    assert result.ok
    assert result.depth == 25


def test_market_close_buffer_rejects_trade():
    class _Index:
        def is_market_closing_soon(self, ticker, buffer_seconds):
            assert ticker == "TEST"
            assert buffer_seconds == 300
            return True

    manager = _OrderbookManager()

    result = _guard(market_index=_Index()).validate(
        orderbook_manager=manager,
        ticker="TEST",
        side="yes",
        action="buy",
        price=52,
        size=1,
    )

    assert not result.ok
    assert "safety buffer" in result.reason
