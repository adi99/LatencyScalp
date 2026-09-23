import pytest

from src.strategy.position_manager import PositionManager


@pytest.mark.asyncio
async def test_binary_kelly_uses_probability_edge_without_low_price_overbet():
    manager = PositionManager(
        max_position_size=1000,
        max_total_exposure=100,
        max_correlated_exposure=100,
    )

    # p=0.10, q=0.15: quarter-Kelly premium fraction is
    # 0.25 * (q-p)/(1-p) = 0.013888..., or 13 whole 10-cent contracts.
    size = await manager.calculate_position_size(
        ticker="KXTEST-KELLY",
        edge=0.05,
        price=10,
        kelly_fraction=0.25,
    )

    assert size == 13


@pytest.mark.asyncio
async def test_daily_pnl_survives_process_restart(tmp_path):
    state_path = tmp_path / "daily-pnl.json"
    manager = PositionManager(
        max_position_size=100,
        max_total_exposure=100,
        max_correlated_exposure=100,
        daily_pnl_state_path=str(state_path),
    )
    await manager.deduct_fees_from_daily_pnl(12.34)

    restarted = PositionManager(
        max_position_size=100,
        max_total_exposure=100,
        max_correlated_exposure=100,
        daily_pnl_state_path=str(state_path),
    )

    assert restarted.daily_pnl == pytest.approx(-12.34)


def test_corrupt_daily_pnl_state_fails_closed(tmp_path):
    state_path = tmp_path / "daily-pnl.json"
    state_path.write_text("not-json", encoding="utf-8")

    with pytest.raises(RuntimeError, match="Cannot safely restore daily P&L"):
        PositionManager(
            max_position_size=100,
            max_total_exposure=100,
            max_correlated_exposure=100,
            daily_pnl_state_path=str(state_path),
        )


@pytest.mark.asyncio
async def test_daily_pnl_mutation_rolls_back_when_persistence_fails(monkeypatch, tmp_path):
    manager = PositionManager(
        max_position_size=100,
        max_total_exposure=100,
        max_correlated_exposure=100,
        daily_pnl_state_path=str(tmp_path / "daily-pnl.json"),
    )

    def fail_persistence():
        raise OSError("disk unavailable")

    monkeypatch.setattr(manager, "_persist_daily_pnl_state", fail_persistence)

    with pytest.raises(OSError, match="disk unavailable"):
        await manager.deduct_fees_from_daily_pnl(1.25)

    assert manager.daily_pnl == 0.0


@pytest.mark.asyncio
async def test_pending_buy_reservation_blocks_same_ticker_overbuy():
    manager = PositionManager(
        max_position_size=10,
        max_total_exposure=100,
        max_correlated_exposure=100,
    )

    approved = await manager.reserve_pending_order(
        client_order_id="order-1",
        ticker="KXNBA-26MAY11GSWLAL-GSW",
        side="yes",
        action="buy",
        size=10,
        price=50,
        edge=1.0,
        max_pending_orders=10,
        kelly_fraction=1.0,
    )

    assert approved == 10
    assert await manager.calculate_position_size(
        ticker="KXNBA-26MAY11GSWLAL-GSW",
        edge=1.0,
        price=50,
        kelly_fraction=1.0,
    ) == 0
    assert await manager.get_total_exposure() == 5


@pytest.mark.asyncio
async def test_pending_buy_reservation_counts_against_correlated_exposure():
    manager = PositionManager(
        max_position_size=100,
        max_total_exposure=100,
        max_correlated_exposure=5,
    )

    approved = await manager.reserve_pending_order(
        client_order_id="order-1",
        ticker="KXNBA-26MAY11GSWLAL-GSW",
        side="yes",
        action="buy",
        size=10,
        price=50,
        edge=1.0,
        max_pending_orders=10,
        kelly_fraction=1.0,
    )

    assert approved == 10
    assert await manager.calculate_position_size(
        ticker="KXNBA-26MAY11GSWLAL-LAL",
        edge=1.0,
        price=50,
        kelly_fraction=1.0,
    ) == 0


@pytest.mark.asyncio
async def test_max_pending_buy_orders_is_enforced():
    manager = PositionManager(
        max_position_size=100,
        max_total_exposure=100,
        max_correlated_exposure=100,
    )

    first = await manager.reserve_pending_order(
        client_order_id="order-1",
        ticker="KXNBA-26MAY11GSWLAL-GSW",
        side="yes",
        action="buy",
        size=1,
        price=50,
        edge=1.0,
        max_pending_orders=1,
        kelly_fraction=1.0,
    )
    second = await manager.reserve_pending_order(
        client_order_id="order-2",
        ticker="KXNBA-26MAY11BOSNYK-BOS",
        side="yes",
        action="buy",
        size=1,
        price=50,
        edge=1.0,
        max_pending_orders=1,
        kelly_fraction=1.0,
    )

    assert first == 1
    assert second == 0


@pytest.mark.asyncio
async def test_partial_fill_reduces_pending_exposure():
    manager = PositionManager(
        max_position_size=100,
        max_total_exposure=100,
        max_correlated_exposure=100,
    )

    await manager.reserve_pending_order(
        client_order_id="order-1",
        ticker="KXNBA-26MAY11GSWLAL-GSW",
        side="yes",
        action="buy",
        size=10,
        price=50,
        edge=1.0,
        max_pending_orders=10,
        kelly_fraction=1.0,
    )

    await manager.release_pending_order("order-1", filled_size=4)

    pending = await manager.get_pending_orders()
    assert pending[0]["size"] == 6
    assert pending[0]["exposure"] == 3
    assert await manager.get_total_exposure() == 3


@pytest.mark.asyncio
async def test_sell_reservation_cannot_exceed_held_side_position():
    manager = PositionManager(
        max_position_size=100,
        max_total_exposure=100,
        max_correlated_exposure=100,
    )
    await manager.add_position(
        ticker="KXTEST-MARKET",
        side="yes",
        size=3,
        price=50,
        edge=0.05,
    )

    approved = await manager.reserve_pending_order(
        client_order_id="exit-1",
        ticker="KXTEST-MARKET",
        side="yes",
        action="sell",
        size=10,
        price=51,
        edge=0.0,
    )

    assert approved == 3
    pending = await manager.get_pending_orders()
    assert pending[0]["size"] == 3
    assert pending[0]["exposure"] == 0.0


@pytest.mark.asyncio
async def test_second_pending_sell_is_rejected_after_position_fully_reserved():
    manager = PositionManager(
        max_position_size=100,
        max_total_exposure=100,
        max_correlated_exposure=100,
    )
    await manager.add_position(
        ticker="KXTEST-MARKET",
        side="no",
        size=2,
        price=45,
        edge=0.04,
    )

    first = await manager.reserve_pending_order(
        client_order_id="exit-1",
        ticker="KXTEST-MARKET",
        side="no",
        action="sell",
        size=2,
        price=46,
        edge=0.0,
    )
    second = await manager.reserve_pending_order(
        client_order_id="exit-2",
        ticker="KXTEST-MARKET",
        side="no",
        action="sell",
        size=1,
        price=46,
        edge=0.0,
    )

    assert first == 2
    assert second == 0


@pytest.mark.asyncio
async def test_opposite_sides_same_ticker_are_tracked_separately():
    manager = PositionManager(
        max_position_size=100,
        max_total_exposure=100,
        max_correlated_exposure=100,
    )

    await manager.add_position(
        ticker="KXTEST-MARKET",
        side="yes",
        size=3,
        price=40,
        edge=0.05,
    )
    await manager.add_position(
        ticker="KXTEST-MARKET",
        side="no",
        size=2,
        price=45,
        edge=0.04,
    )

    yes_position = await manager.get_position("KXTEST-MARKET", side="yes")
    no_position = await manager.get_position("KXTEST-MARKET", side="no")
    ambiguous_position = await manager.get_position("KXTEST-MARKET")

    assert yes_position["side"] == "yes"
    assert yes_position["size"] == 3
    assert no_position["side"] == "no"
    assert no_position["size"] == 2
    assert ambiguous_position is None


@pytest.mark.asyncio
async def test_oversized_close_is_capped_to_held_size():
    manager = PositionManager(
        max_position_size=100,
        max_total_exposure=100,
        max_correlated_exposure=100,
    )

    await manager.add_position(
        ticker="KXTEST-MARKET",
        side="yes",
        size=3,
        price=40,
        edge=0.05,
    )

    pnl = await manager.close_position(
        ticker="KXTEST-MARKET",
        side="yes",
        exit_price=60,
        size=10,
    )

    assert pnl == pytest.approx(0.60)
    assert await manager.get_position("KXTEST-MARKET", side="yes") is None
    assert manager.daily_pnl == pytest.approx(0.60)


@pytest.mark.asyncio
async def test_partial_close_pnl_not_double_counted_in_statistics():
    manager = PositionManager(
        max_position_size=100,
        max_total_exposure=100,
        max_correlated_exposure=100,
    )

    await manager.add_position(
        ticker="KXTEST-MARKET",
        side="yes",
        size=10,
        price=40,
        edge=0.05,
    )
    await manager.record_trade(
        ticker="KXTEST-MARKET",
        side="yes",
        action="buy",
        size=10,
        price=40,
        edge=0.05,
    )

    pnl = await manager.close_position(
        ticker="KXTEST-MARKET",
        side="yes",
        exit_price=60,
        size=4,
    )
    await manager.record_trade(
        ticker="KXTEST-MARKET",
        side="yes",
        action="sell",
        size=4,
        price=60,
        edge=0.0,
    )

    position = await manager.get_position("KXTEST-MARKET", side="yes")
    stats = await manager.get_statistics()

    assert pnl == pytest.approx(0.80)
    assert position["realized_pnl"] == pytest.approx(0.80)
    assert manager.daily_pnl == pytest.approx(0.80)
    assert stats["total_pnl"] == pytest.approx(0.80)
