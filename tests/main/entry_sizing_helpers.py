"""Shared builders for test_entry_sizing.py (entry sizing, risk context and routing admission); other test modules use them too."""
from unittest.mock import Mock




ASK, BID = 45, 40


def _book(bot, *, ask_depth=1000, bid_depth=1000, bid=BID):
    """YES 40/45: ask depth is the NO bids at 55c, bid depth the YES bids at 40c."""
    def depth(ticker, side, price):
        if (side, price) == ("no", 100 - ASK):
            return ask_depth
        if (side, price) == ("yes", bid):
            return bid_depth
        return 0
    bot.orderbook_manager.get_depth = Mock(side_effect=depth)
    bot.orderbook_manager.get_best_bid = Mock(return_value=bid)
