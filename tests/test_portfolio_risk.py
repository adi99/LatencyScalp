import time

import pytest

from src.strategy.portfolio_risk import PortfolioRiskEngine, PortfolioRiskLimits
from src.strategy.position_manager import PositionManager


def limits(**overrides):
    values = {
        "max_event_exposure": 100,
        "max_sport_exposure": 200,
        "max_league_exposure": 150,
        "max_start_bucket_exposure": 180,
        "max_correlated_exposure": 90,
        "max_liquidity_adjusted_loss": 300,
        "max_settlement_exposure": 50,
        "max_unresolved_exposure": 40,
        "max_turnover": 500,
        "max_fee_budget": 25,
        "volatility_target": 0.20,
        "minimum_size_multiplier": 0.10,
        "max_drawdown": 100,
        "drawdown_floor_multiplier": 0.25,
        "consecutive_loss_limit": 3,
        "cooldown_seconds": 60,
        "default_strategy_budget": 120,
    }
    values.update(overrides)
    return PortfolioRiskLimits(**values)


def proposal(**context):
    return {
        "ticker": "KXNBA-26SEP27-LALBOS-LAL",
        "side": "yes",
        "action": "buy",
        "size": 100,
        "price": 50,
        "risk_context": {
            "sport": "basketball",
            "league": "NBA",
            "event_id": "LALBOS",
            "start_time": time.time() + 1800,
            "strategy_id": "latency_scalp",
            "book_depth_dollars": 100,
            **context,
        },
    }


def test_snapshot_reports_dimensions_and_mutually_exclusive_netting():
    engine = PortfolioRiskEngine(limits())
    positions = [
        {**proposal(outcome_group="game", outcome="LAL", outcome_count=2), "size": 10, "price": 60},
        {
            **proposal(outcome_group="game", outcome="BOS", outcome_count=2),
            "side": "no", "size": 10, "price": 50,
        },
    ]
    snapshot = engine.snapshot(positions, [], now=time.time())
    assert snapshot["gross"] == 11
    assert snapshot["guaranteed_payout"] == 10
    assert snapshot["netted_loss"] == 1
    assert snapshot["by"]["event"]["LALBOS"]["gross"] == 11
    assert snapshot["by"]["league"]["NBA"]["net"] == 1
    assert snapshot["by"]["start_time"]["0-1h"]["gross"] == 11


def test_volatility_and_drawdown_reduce_position_size():
    engine = PortfolioRiskEngine(limits(max_event_exposure=1000, max_correlated_exposure=1000))
    volatile = engine.assess_entry(
        positions=[], pending_orders=[], proposal=proposal(volatility=0.40), now=100
    )
    assert volatile.approved_size == 50
    assert volatile.size_multiplier == 0.5

    engine.record_realized_pnl(100, now=101)
    engine.record_realized_pnl(-50, now=102)
    drawdown = engine.assess_entry(
        positions=[], pending_orders=[], proposal=proposal(volatility=0.10), now=103
    )
    assert drawdown.approved_size == 50


def test_consecutive_losses_trigger_and_wins_reset_cooldown_counter():
    engine = PortfolioRiskEngine(limits(consecutive_loss_limit=2, cooldown_seconds=10))
    engine.record_realized_pnl(-1, now=100)
    engine.record_realized_pnl(-1, now=101)
    blocked = engine.assess_entry(positions=[], pending_orders=[], proposal=proposal(), now=102)
    assert blocked.reason == "consecutive_loss_cooldown"
    assert engine.snapshot([], [], now=102)["cooldown_remaining_seconds"] == 9
    engine.record_realized_pnl(2, now=103)
    assert engine.snapshot([], [], now=112)["consecutive_losses"] == 0


def test_turnover_fee_strategy_and_exposure_limits_fail_closed():
    engine = PortfolioRiskEngine(
        limits(max_turnover=5, max_fee_budget=1), strategy_budgets={"latency_scalp": 4}
    )
    engine.record_fill(3, 0.999, now=100)
    # 0.2c per contract: the 0.1c left in the budget cannot fund even one.
    fee_block = engine.assess_entry(
        positions=[], pending_orders=[],
        proposal=proposal(estimated_fee_per_contract=0.002), now=101,
    )
    assert fee_block.reason == "fee_budget"

    engine = PortfolioRiskEngine(
        limits(max_turnover=5, max_fee_budget=10), strategy_budgets={"latency_scalp": 100}
    )
    engine.record_fill(4, now=100)
    turnover_sized = engine.assess_entry(
        positions=[], pending_orders=[], proposal=proposal(), now=101
    )
    assert turnover_sized.approved_size == 2
    assert engine.snapshot([], [], now=101)["turnover"] == 4


def test_settlement_unresolved_liquidity_and_concentration_caps():
    engine = PortfolioRiskEngine(limits(max_liquidity_adjusted_loss=20))
    shallow = engine.assess_entry(
        positions=[], pending_orders=[],
        proposal=proposal(book_depth_dollars=1, settlement_pending=True, unresolved=True),
    )
    assert 0 < shallow.approved_size < 100

    occupied = [{**proposal(), "size": 180, "price": 50}]
    blocked = engine.assess_entry(
        positions=occupied, pending_orders=[], proposal=proposal()
    )
    assert blocked.reason == "portfolio_limit"


def test_time_buckets_and_invalid_orders():
    now = 1_000_000
    assert PortfolioRiskEngine.start_bucket(None, now) == "unknown"
    assert PortfolioRiskEngine.start_bucket("bad", now) == "unknown"
    assert PortfolioRiskEngine.start_bucket(now - 1, now) == "started"
    assert PortfolioRiskEngine.start_bucket(now + 3601, now) == "1-6h"
    assert PortfolioRiskEngine.start_bucket(now + 21601, now) == "6-24h"
    assert PortfolioRiskEngine.start_bucket(now + 86401, now) == "24h+"
    engine = PortfolioRiskEngine(limits())
    assert engine.assess_entry(
        positions=[], pending_orders=[], proposal={"size": 0, "price": 50}
    ).reason == "invalid_order"


@pytest.mark.asyncio
async def test_position_manager_enforces_and_persists_portfolio_context():
    engine = PortfolioRiskEngine(limits(max_event_exposure=5, max_correlated_exposure=5))
    manager = PositionManager(100, 100, portfolio_risk=engine)
    approved = await manager.reserve_pending_order(
        client_order_id="order-1", ticker="KXNBA-GAME-LAL", side="yes",
        action="buy", size=50, price=50, edge=0.20,
        risk_context=proposal()["risk_context"],
    )
    assert 0 < approved <= 10
    pending = await manager.get_pending_orders()
    assert pending[0]["risk_context"]["league"] == "NBA"
    snapshot = await manager.get_portfolio_risk_snapshot()
    assert snapshot["by"]["league"]["NBA"]["gross"] > 0

    await manager.mark_market_risk_state(
        "KXNBA-GAME-LAL", settlement_pending=True, unresolved=True
    )
    marked = await manager.get_portfolio_risk_snapshot()
    assert marked["settlement_exposure"] > 0
    assert marked["unresolved_exposure"] > 0

    durable = await manager.export_durable_state()
    restored_engine = PortfolioRiskEngine(limits())
    restored = PositionManager(100, 100, portfolio_risk=restored_engine)
    await restored.restore_durable_state(durable)
    assert (await restored.get_portfolio_risk_snapshot())["gross"] == snapshot["gross"]


def test_portfolio_rolling_state_round_trips_and_prunes():
    engine = PortfolioRiskEngine(limits(turnover_window_seconds=10))
    engine.record_fill(5, 0.5, now=time.time())
    engine.record_realized_pnl(-2, now=time.time())
    state = engine.export_state()
    restored = PortfolioRiskEngine(limits(turnover_window_seconds=10))
    restored.restore_state(state)
    snapshot = restored.snapshot([], [])
    assert snapshot["turnover"] == 5
    assert snapshot["fee_spend"] == 0.5
    assert snapshot["consecutive_losses"] == 1


@pytest.mark.asyncio
async def test_pending_fee_budget_survives_restart_and_partial_fill_then_cancel():
    manager = PositionManager(1000, 1000, portfolio_risk=PortfolioRiskEngine(limits(max_fee_budget=1)))

    async def reserve(key, size):
        return await manager.reserve_pending_order(
            client_order_id=key, ticker="KXNBA-GAME-A", side="yes", action="buy",
            size=size, price=50, edge=.2,
            risk_context={"estimated_fee_per_contract": .02},
        )

    assert await reserve("first", 50) == 50
    assert await reserve("second", 50) == 0
    saved = await manager.export_durable_state()
    manager = PositionManager(1000, 1000, portfolio_risk=PortfolioRiskEngine(limits(max_fee_budget=1)))
    await manager.restore_durable_state(saved)
    assert await reserve("after-restart", 1) == 0
    await manager.deduct_fees_from_daily_pnl(.4, ticker="KXNBA-GAME-A")
    await manager.release_pending_order("first", filled_size=20)
    snapshot = await manager.get_portfolio_risk_snapshot()
    assert snapshot["fee_spend"] == pytest.approx(.4)
    assert snapshot["fee_reserved"] == pytest.approx(.6)
    assert await reserve("while-pending", 1) == 0
    await manager.release_pending_order("first")
    assert await reserve("after-cancel", 50) == 30


def test_fee_reservations_include_generator_input_and_exclude_sells():
    engine = PortfolioRiskEngine(limits(max_fee_budget=1))
    pending = {**proposal(estimated_fee_per_contract=.02), "size": 40}
    decision = engine.assess_entry(
        positions=[], pending_orders=iter([pending, {**pending, "action": "sell"}]),
        proposal=proposal(estimated_fee_per_contract=.02),
    )
    assert decision.approved_size == 10


@pytest.mark.asyncio
async def test_fee_negative_exits_trigger_cooldown_and_net_drawdown():
    manager = PositionManager(1000, 1000, portfolio_risk=PortfolioRiskEngine(limits()))
    for _ in range(3):
        await manager.add_position("KXNBA-GAME-A", "yes", 10, 50, .1, entry_fee=.18)
        await manager.deduct_fees_from_daily_pnl(.18, ticker="KXNBA-GAME-A")
        await manager.deduct_fees_from_daily_pnl(.18, ticker="KXNBA-GAME-A")
        await manager.close_position("KXNBA-GAME-A", 51, side="yes", exit_fee=.18)
    snapshot = await manager.get_portfolio_risk_snapshot()
    assert manager.daily_pnl == pytest.approx(-.78)
    assert snapshot["consecutive_losses"] == 3
    assert snapshot["drawdown"] == pytest.approx(.78)
    assert snapshot["cooldown_remaining_seconds"] > 0
    restored = PositionManager(1000, 1000, portfolio_risk=PortfolioRiskEngine(limits()))
    await restored.restore_durable_state(await manager.export_durable_state())
    decision = restored.portfolio_risk.assess_entry(positions=[], pending_orders=[], proposal=proposal())
    assert decision.reason == "consecutive_loss_cooldown"
    assert (await restored.get_portfolio_risk_snapshot())["drawdown"] == pytest.approx(.78)


@pytest.mark.asyncio
async def test_partial_exits_allocate_entry_fees_once_and_net_win_resets_streak():
    manager = PositionManager(1000, 1000, portfolio_risk=PortfolioRiskEngine(limits()))
    await manager.add_position("KXNBA-GAME-A", "yes", 10, 50, .1, entry_fee=.18)
    await manager.deduct_fees_from_daily_pnl(.18)
    assert (await manager.get_portfolio_risk_snapshot())["drawdown"] == pytest.approx(.18)
    assert (await manager.get_portfolio_risk_snapshot())["consecutive_losses"] == 0
    # 4 shares earn 4c gross but lose 9.2c after 7.2c entry + 6c exit fees.
    await manager.deduct_fees_from_daily_pnl(.06)
    await manager.close_position("KXNBA-GAME-A", 51, size=4, side="yes", exit_fee=.06)
    assert (await manager.get_portfolio_risk_snapshot())["consecutive_losses"] == 1
    assert float((await manager.get_position("KXNBA-GAME-A", "yes"))["remaining_entry_fees"]) == pytest.approx(.108)
    await manager.deduct_fees_from_daily_pnl(.1)
    await manager.close_position("KXNBA-GAME-A", 60, side="yes", exit_fee=.1)
    snapshot = await manager.get_portfolio_risk_snapshot()
    assert snapshot["consecutive_losses"] == 0
    assert snapshot["drawdown"] == 0
    assert manager.portfolio_risk.export_state()["equity"] == pytest.approx(manager.daily_pnl)
    assert manager.daily_pnl == pytest.approx(.30)
