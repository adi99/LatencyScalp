"""Shared builders for test_entry_signals.py (entry signals: price evidence, verification, devig and edge); other test modules use them too."""
from unittest.mock import AsyncMock, Mock

import main
from tests.main.orchestration_helpers import _bot


def _evaluating_bot(monkeypatch):
    bot = _bot()
    bot.opportunity_scorer = None
    bot._capture_strategy_evaluation = AsyncMock()
    bot._validate_entry_orderbook = Mock(return_value=True)
    liquidity = Mock(return_value=(True, "ok"))
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees", liquidity)
    monkeypatch.setattr(main.Config, "MIN_EDGE_THRESHOLD", .05)
    return bot, liquidity
