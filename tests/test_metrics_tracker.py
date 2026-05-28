import pytest

from src.utils.metrics_tracker import MetricsTracker


@pytest.mark.asyncio
async def test_no_side_pnl_uses_no_contract_price_space(tmp_path):
    tracker = MetricsTracker(
        metrics_file=str(tmp_path / "metrics.json"),
        batch_size=100,
        batch_interval=3600,
    )

    await tracker.record_trade_entry(
        trade_id="trade-no-1",
        market_ticker="KXTEST-MARKET-NO",
        side="no",
        entry_price=35,
        quantity=10,
        edge=0.05,
        pinnacle_price=0.45,
        kalshi_price=0.35,
    )
    await tracker.record_trade_exit(
        trade_id="trade-no-1",
        exit_price=45,
        fees_paid=0.20,
        close_reason="convergence",
    )

    trade = tracker.trades[0]
    assert trade.pnl == pytest.approx(0.80)
    assert trade.win is True


@pytest.mark.asyncio
async def test_no_side_lower_exit_price_is_loss(tmp_path):
    tracker = MetricsTracker(
        metrics_file=str(tmp_path / "metrics.json"),
        batch_size=100,
        batch_interval=3600,
    )

    await tracker.record_trade_entry(
        trade_id="trade-no-1",
        market_ticker="KXTEST-MARKET-NO",
        side="no",
        entry_price=45,
        quantity=10,
        edge=0.05,
        pinnacle_price=0.55,
        kalshi_price=0.45,
    )
    await tracker.record_trade_exit(
        trade_id="trade-no-1",
        exit_price=35,
        fees_paid=0.20,
        close_reason="stop_loss",
    )

    trade = tracker.trades[0]
    assert trade.pnl == pytest.approx(-1.20)
    assert trade.win is False
