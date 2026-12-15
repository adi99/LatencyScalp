"""One entry per game: a fixed 120-second cooldown after each entry, and no
new buy in a game while a position or buy in it is open."""
from unittest.mock import patch

import pytest

from src.strategy.executor import TradeExecutor, entry_game
from tests.storage.ledger_helpers import _buy, _decisions, _executor_unsent_order_cleanup


FIRE = "KXCS2GAME-26DEC150900FIREMOUZN-FIRE"
MOUZ = "KXCS2GAME-26DEC150900FIREMOUZN-MOUZN"
OTHER = "KXCS2GAME-26DEC151200AAABBB-AAA"


def test_both_teams_of_a_match_share_one_game():
    assert entry_game(FIRE) == entry_game(MOUZ) == "KXCS2GAME-26DEC150900FIREMOUZN"
    assert entry_game(OTHER) != entry_game(FIRE)
    assert entry_game("PLAIN") == "PLAIN"


@pytest.fixture
def cooldown(monkeypatch):
    monkeypatch.setattr(TradeExecutor, "ENTRY_COOLDOWN_SECONDS", 120.0)


@pytest.mark.asyncio
async def test_a_second_buy_in_the_same_game_waits_120_seconds(cooldown):
    executor = await _executor_unsent_order_cleanup()
    clock = [1000.0]
    with patch("src.strategy.executor.time.monotonic", side_effect=lambda: clock[0]):
        assert await _buy(executor, "first", ticker=FIRE) is not None
        executor.position_manager.pending_orders.clear()  # the first order has finished
        clock[0] += 30
        assert await _buy(executor, "again", ticker=FIRE) is None
        assert await _buy(executor, "opponent", ticker=MOUZ) is None
        assert await _buy(executor, "elsewhere", ticker=OTHER) is not None
        clock[0] += 91  # 121 s after the first entry
        executor.position_manager.pending_orders.clear()
        assert await _buy(executor, "later", ticker=FIRE) is not None
    decisions = await _decisions(executor)
    assert decisions["again:entry-cooldown"]["reason"] == "entry_cooldown"
    assert decisions["again:entry-cooldown"]["details"]["stage"] == "submission"
    assert decisions["opponent:entry-cooldown"]["reason"] == "entry_cooldown"
    assert executor.order_rejection_count == 0  # never counted toward the kill switch
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_no_buy_while_the_game_still_has_an_open_position(cooldown):
    executor = await _executor_unsent_order_cleanup()
    executor.position_manager.positions["held"] = {"ticker": FIRE, "side": "yes", "size": 10}
    assert await _buy(executor, "add", ticker=MOUZ) is None
    assert (await _decisions(executor))["add:entry-cooldown"]["reason"] == "game_position_open"
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_a_refused_entry_does_not_start_the_cooldown(cooldown):
    executor = await _executor_unsent_order_cleanup()
    executor.block_market(FIRE, "market_settled")
    assert await _buy(executor, "blocked", ticker=FIRE) is None
    executor.position_manager.pending_orders.clear()
    assert await _buy(executor, "other-side", ticker=MOUZ) is not None
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_sells_are_never_held_back(cooldown):
    executor = await _executor_unsent_order_cleanup()
    executor.position_manager.positions["held"] = {"ticker": FIRE, "side": "yes", "size": 10}
    assert executor._entry_cooldown_reason(entry_game(FIRE)) == "game_position_open"
    called = []

    async def admitted(*args, **kwargs):
        called.append(kwargs.get("action") or args[2])
        return "exit-1"

    executor._admit_trade = admitted
    assert await executor.execute_trade(ticker=FIRE, side="yes", action="sell", price=50, size=10, edge=0) == "exit-1"
    assert called == ["sell"]
    await executor.ledger.close()
