"""Polymarket trading client: recovery polling, account reads and order edge cases."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import AsyncMock, Mock

import pytest

from src.polymarket_venue.catalog import parse_games
from src.polymarket_venue.market_index import PolymarketMarketIndex
from src.polymarket_venue.trading import PolymarketTradingClient
from tests.test_polymarket_trading_e2e import FakeGateway, accepted, market, trade

PM = "PM-t-mav"


def client(**kwargs):
    index = PolymarketMarketIndex()
    game = parse_games([market()])[0]
    index.register(game, game.outcomes[0], event_ticker="PIN-1")
    now = [1_000_000.0]
    gateway = FakeGateway()
    trading = PolymarketTradingClient(gateway, index, clock=lambda: now[0], **kwargs)
    fills, updates, errors = [], [], []
    trading.on_fill(fills.append)
    trading.on_order_update(updates.append)
    trading.on_api_error(errors.append)
    return trading, gateway, now, fills, updates, errors


def stamped(trade_row, epoch):
    return {**trade_row, "matched_at": datetime.fromtimestamp(epoch, timezone.utc)}


@pytest.mark.asyncio
async def test_poll_finishes_a_delayed_order_from_trades_when_the_stream_is_silent():
    trading, gateway, now, fills, updates, _ = client()
    gateway.responses.append(accepted("o1", status="delayed", making="0", taking="0", trade_ids=()))
    await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id="c1")
    await trading.poll_once()  # inside the sports delay: nothing to do yet
    assert not trading.orders["o1"]["done"]
    now[0] += 5
    gateway.trades_list = [stamped(trade("t1", "o1", size="7"), now[0] - 1)]
    await trading.poll_once()
    assert [fill["msg"]["count_fp"] for fill in fills] == ["7.00"]
    assert not updates  # the CLOB forgot it: trades get a grace period before it finishes
    now[0] += trading.settle_grace_seconds
    await trading.poll_once()
    assert fills[0]["msg"]["client_order_id"] == "c1" and fills[0]["msg"]["fee_cost"]
    assert updates[-1]["msg"]["status"] == "canceled" and updates[-1]["msg"]["fill_count_fp"] == "7.00"
    assert (await trading.get_order("o1"))["order"]["status"] == "canceled"


@pytest.mark.asyncio
async def test_poll_uses_the_remote_order_and_settles_stuck_trades():
    trading, gateway, now, fills, updates, errors = client(settlement_alert_seconds=60)
    gateway.responses.append(accepted("o2", status="delayed", making="0", taking="0", trade_ids=()))
    await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
    now[0] += 10
    gateway.get_order = AsyncMock(return_value={"status": "LIVE"})
    await trading.poll_once()
    assert not trading.orders["o2"]["done"]
    gateway.get_order = AsyncMock(return_value={"status": "MATCHED", "size_matched": "10"})
    gateway.trades_list = [stamped(trade("t2", "o2", status="MINED"), now[0])]
    await trading.poll_once()
    assert trading.orders["o2"]["done"] and not fills
    now[0] += 61
    await trading.poll_once()
    assert errors and errors[0]["kind"] == "settlement_delayed"
    gateway.trades_list = [stamped(trade("t2", "o2"), now[0] - 61)]
    await trading.poll_once()
    assert len(fills) == 1 and updates[-1]["msg"]["status"] == "executed"


@pytest.mark.asyncio
@pytest.mark.parametrize("observed", ["0", "9.5"])
@pytest.mark.parametrize("late_status", ["CONFIRMED", "FAILED"])
async def test_poll_preserves_known_matches_until_missing_trades_arrive(observed, late_status):
    trading, gateway, now, fills, updates, errors = client(settlement_alert_seconds=30)
    gateway.responses.append(accepted("o3", taking="10", trade_ids=("t3",)))
    await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
    if Decimal(observed):
        trading.record_trade(stamped(trade("t3", "o3", size=observed), now[0]))
    assert not trading.orders["o3"]["finished"]
    now[0] += 31
    await trading.poll_once()
    await trading.poll_once()
    assert not trading.orders["o3"]["finished"]
    assert trading.orders["o3"]["matched"] == Decimal("10")
    assert not updates
    assert (await trading.get_order("o3"))["order"]["status"] == "pending"
    assert len(errors) == 1 and errors[0]["kind"] == "settlement_delayed"

    missing = str(Decimal("10") - Decimal(observed))
    gateway.trades_list = [stamped(trade("late", "o3", size=missing, status=late_status), now[0] - 31)]
    await trading.poll_once()
    expected = Decimal("10") if late_status == "CONFIRMED" else Decimal(observed)
    assert trading.orders["o3"]["finished"]
    assert trading.orders["o3"]["matched"] == Decimal("10")
    assert Decimal(updates[-1]["msg"]["fill_count_fp"]) == expected
    assert sum(Decimal(fill["msg"]["count_fp"]) for fill in fills) == expected


@pytest.mark.asyncio
async def test_failed_trade_after_delivery_alerts_and_maker_fills_are_recognised():
    trading, gateway, now, fills, _, errors = client(fill_status="MINED")
    gateway.responses.append(accepted("o4", trade_ids=("t4",)))
    await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
    trading.record_trade(stamped(trade("t4", "o4", status="MINED"), now[0]))
    trading.record_trade(stamped(trade("t4", "o4", status="FAILED"), now[0]))
    assert len(fills) == 1 and errors[-1]["kind"] == "delivered_trade_failed"
    maker = {**trade("t5", "someone-else", side="BUY"), "trader_side": "MAKER", "maker_orders": [
        {"order_id": "m1", "maker_address": "0xme", "matched_amount": "3", "price": "0.47",
         "side": "SELL", "asset_id": "t-mav"},
        {"order_id": "m2", "maker_address": "0xother", "matched_amount": "3", "price": "0.47", "side": "SELL"}]}
    trading.record_trade(stamped(maker, now[0]))
    assert fills[-1]["msg"]["trade_id"] == "t5:m1" and fills[-1]["msg"]["is_taker"] is False
    assert fills[-1]["msg"]["fee_cost"] == "0" and fills[-1]["msg"]["outcome_side"] == "no"


@pytest.mark.asyncio
async def test_account_reads_use_kalshi_shapes():
    trading, gateway, now, _, _, _ = client()
    gateway.positions_list = [
        {"asset_id": "t-mav", "current_size": Decimal("10"), "entry_cost_usdc": Decimal("0"),
         "avg_price": Decimal("0.5"), "current_value": Decimal("6"), "last_event_at": None},
        {"asset_id": "dust", "current_size": Decimal("0.004")},
        {"asset_id": "flat", "current_size": Decimal("0")},
    ]
    positions = (await trading.get_positions())["positions"]
    assert positions == [{"ticker": PM, "position_fp": "10.00", "market_exposure_dollars": "5.0",
                          "last_updated_ts": 0, "venue": "polymarket", "current_value_dollars": "6"}]
    assert (await trading.get_positions("PM-other"))["positions"] == []
    balance = await trading.get_balance()
    assert balance == {"balance": 10000.0, "portfolio_value": 600.0}
    gateway.open = [{"id": "r1", "asset_id": "t-mav", "side": "SELL", "original_size": "5", "size_matched": "2",
                     "price": "0.6", "created_at": datetime.now(timezone.utc)}]
    gateway.responses.append(accepted("o6", status="delayed", making="0", taking="0", trade_ids=()))
    await trading.create_order(PM, "yes", "buy", 10, yes_price=48, client_order_id="c6")
    orders = (await trading.get_orders())["orders"]
    assert orders[0]["remaining_count_fp"] == "3.00" and orders[0]["book_side"] == "ask"
    assert orders[1]["client_order_id"] == "c6" and orders[1]["status"] == "pending"
    gateway.trades_list = [stamped(trade("t6", "o6"), now[0]), stamped(trade("t7", "o6", status="MATCHED"), now[0])]
    fills = (await trading.get_fills(limit=10))["fills"]
    assert [fill["trade_id"] for fill in fills] == ["t6"]
    assert (await trading.get_fills(order_id="other"))["fills"] == []
    assert (await trading.get_order("unknown"))["order"]["status"] == "unknown"
    gateway.get_order = AsyncMock(return_value={"id": "r1", "asset_id": "t-mav", "side": "SELL",
                                                "original_size": "5", "size_matched": "0", "price": "0.6"})
    assert (await trading.get_order("r1"))["order"]["status"] == "resting"
    cancelled = await trading.cancel_order("o6")
    assert cancelled["order"]["order_id"] == "o6" and trading.orders["o6"]["done"]
    assert (await trading.cancel_order("zzz"))["order"]["status"] == "pending"
    assert (await trading.cancel_all_resting_orders()) == {"cancelled": ["x"], "failed": [{"order_id": "y", "error": "gone"}]}
    as_of = datetime.fromisoformat((await trading.get_user_data_timestamp())["as_of_time"]).timestamp()
    assert as_of < now[0]
    assert trading.get_rate_limit_stats() == dict(trading.stats)


@pytest.mark.asyncio
async def test_order_guards_and_uncertain_submissions():
    trading, gateway, _, _, _, errors = client()
    assert (await trading.create_order(PM, "no", "buy", 10, yes_price=48))["error"] == "yes_only_entries"
    assert (await trading.create_order(PM, "no", "sell", 10, yes_price=48))["error"] == "yes_only_orders"
    assert (await trading.create_order(PM, "yes", "hold", 10, yes_price=48))["not_submitted"]
    # Only maker exits rest: post-only buys and non-expiring post-only sells are refused.
    assert (await trading.create_order(PM, "yes", "buy", 10, yes_price=48, post_only=True,
                                       expiration_ts=1))["error"] == "polymarket_post_only_must_be_expiring_sell"
    assert (await trading.create_order(PM, "yes", "sell", 10, yes_price=48, post_only=True))["error"] == \
        "polymarket_post_only_must_be_expiring_sell"
    assert (await trading.create_order(PM, "yes", "buy", 10.001, yes_price=48))["not_submitted"]
    assert (await trading.create_order(PM, "yes", "buy", 10, yes_price=48.5))["error"].startswith("polymarket_price_off_tick")
    assert (await trading.create_order(PM, "yes", "buy", 10, no_price=100))["error"] == "polymarket_price_out_of_range"
    assert (await trading.create_order("PM-unknown", "yes", "buy", 10, yes_price=48))["error"] == \
        "polymarket_market_not_indexed"
    trading.order_submission_validator = AsyncMock(return_value="stale_signal")
    assert (await trading.create_order(PM, "yes", "buy", 10, yes_price=48))["error"] == "stale_signal"
    trading.order_submission_validator = None
    tracker = Mock(prepare_attempt=AsyncMock(side_effect=RuntimeError("disk")))
    trading.latency_tracker = tracker
    assert (await trading.create_order(PM, "yes", "buy", 10, yes_price=48))["error"] == "latency_intent_persistence_failed"
    tracker.prepare_attempt = AsyncMock()

    class UserInputError(Exception):
        pass

    gateway.place_order = AsyncMock(side_effect=UserInputError("bad tick"))
    assert (await trading.create_order(PM, "yes", "buy", 10, yes_price=48))["error"].startswith("polymarket_invalid_order")
    gateway.place_order = AsyncMock(side_effect=TimeoutError("network"))
    with pytest.raises(TimeoutError):
        await trading.create_order(PM, "yes", "buy", 10, yes_price=48)
    assert errors[-1]["kind"] == "order_submission_failed"
    tracker.stage.assert_any_call(None, "http_attempt_failed", attempt=1, error_type="TimeoutError")
