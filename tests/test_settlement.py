"""Positions that reach their market's settlement are booked at the payout, once."""

import asyncio
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import main
from src.strategy.settlement import (
    REDEEM_RETRY_SECONDS, KalshiSettlements, PolymarketSettlements, SettlementMonitor, SettlementStatus,
    resolved_position_row,
)
from tests.test_main_orchestration import _bot
from tests.test_polymarket_trading_e2e import NOW, accepted, stack, trade, until  # noqa: F401 (fixture)

PM = "PM-t-mav"


# --- end to end: a sub-minimum Polymarket remainder held to resolution ------------

def _row(**values):
    return {"asset_id": "t-mav", "condition_id": "c1", "outcome_index": 0, "current_size": Decimal("3"),
            "entry_cost_usdc": Decimal("1.44"), "avg_price": Decimal("0.48"), "current_value": Decimal("3"),
            "last_event_at": NOW, "redeemable": False, "status": "OPEN", **values}


@pytest.mark.asyncio
async def test_a_resolved_remainder_is_booked_once_redeemed_and_reconciles(stack):  # noqa: F811
    # An entry fills only 3 of 10 shares, below the market's 5-share minimum.
    stack.gateway.responses.append(accepted("o1", taking="3", trade_ids=("t1",)))
    await stack.executor.execute_trade(ticker=PM, side="yes", action="buy", price=48, size=10, edge=0.08,
                                       sizing_edge=0.08, pinnacle_price=0.6, kalshi_price=0.48)
    await until(lambda: stack.gateway.posted)
    stack.trading.handle_user_event({"type": "trade", "payload": trade("t1", "o1", size="3")})
    await until(lambda: "t1" in stack.executor.processed_fill_ids)
    assert (await stack.manager.get_position(PM, "yes"))["size"] == 3
    # Its remainder is cancelled; once the trades API has had its grace, it finishes.
    while stack.trading._tasks:
        await asyncio.gather(*list(stack.trading._tasks))
    stack.gateway.trades_list = [trade("t1", "o1", size="3")]
    await stack.trading.poll_once()
    await until(lambda: stack.trading.orders["o1"]["finished"])
    await until(lambda: not stack.executor.pending_client_order_ids)

    # The market resolves YES; the Data API reports the shares as redeemable.
    stack.gateway.positions_list = [_row(redeemable=True, status="REDEEMABLE")]
    stack.gateway.trades_list = [trade("t1", "o1", size="3")]
    stack.gateway.resolutions = AsyncMock(return_value=[
        {"condition_id": "c1", "status": "resolved", "payouts": (Decimal("1"), Decimal("0"))}])
    stack.gateway.redeem = AsyncMock(return_value={"transaction_hash": "0xabc"})
    stack.gateway.can_redeem = True
    monitor = SettlementMonitor(stack.executor, stack.manager,
                                polymarket=PolymarketSettlements(stack.gateway, stack.trading.market_index))
    stack.executor.settlement_probe = monitor.is_settling

    # Before booking, the ledger still holds 3 the exchange no longer counts: settling, not divergence.
    summary = await stack.executor.run_continuous_reconciliation_once()
    settling = [row for row in summary["discrepancies"] if row["kind"] == "position_settling"]
    assert summary["status"] != "unsafe_divergence" and settling and settling[0]["ledger_size"] == 3

    # Booked once at $1 a share: realized P&L (1.00 - 0.48) x 3, no fee.
    daily_before = stack.manager.daily_pnl
    assert await monitor.sweep_once() == 1
    assert await stack.manager.get_position(PM, "yes") is None
    assert f"settlement:{PM}:yes" in stack.executor.processed_fill_ids
    assert stack.manager.daily_pnl - daily_before == pytest.approx(1.56, abs=0.01)
    stack.gateway.redeem.assert_awaited_once_with("c1")
    assert monitor.booked_tickers() == {PM}

    # Nothing is booked or redeemed twice; the book reconciles cleanly.
    assert await monitor.sweep_once() == 0
    assert await stack.executor.book_settlement(PM, "yes", 100, source="replay") is None
    stack.gateway.redeem.assert_awaited_once()
    summary = await stack.executor.run_continuous_reconciliation_once()
    assert not [row for row in summary["discrepancies"] if row["classification"] == "unsafe_divergence"]


@pytest.mark.asyncio
async def test_no_contracts_settle_at_the_complement_and_bad_payouts_are_refused(stack):  # noqa: F811
    await stack.manager.add_position(ticker="KX-1", side="no", size=4, price=30, edge=0.1)
    assert await stack.executor.book_settlement("KX-1", "no", 0, source="kalshi finalized result=no") == 4
    assert await stack.manager.get_position("KX-1", "no") is None
    assert stack.manager.daily_pnl == pytest.approx((100 - 30) * 4 / 100, abs=0.01)
    with pytest.raises(ValueError):
        await stack.executor.book_settlement("KX-1", "maybe", 100, source="x")
    with pytest.raises(ValueError):
        await stack.executor.book_settlement("KX-1", "yes", 101, source="x")


# --- venue resolvers ------------------------------------------------------------


@pytest.mark.asyncio
async def test_booking_settlement_does_not_make_unredeemed_payout_spendable(stack):  # noqa: F811
    await stack.manager.add_position(PM, "yes", 3, 48, .1)
    stack.manager.set_venue_cash({"polymarket": 10.0})
    await stack.executor.book_settlement(PM, "yes", 100, source="polymarket resolved")
    assert await stack.manager.get_position(PM, "yes") is None
    assert stack.manager._venue_cash_available_unlocked("polymarket") == 10.0
    # Only the exchange balance confirms the redemption proceeds arrived.
    stack.manager.set_venue_cash({"polymarket": 13.0})
    assert stack.manager._venue_cash_available_unlocked("polymarket") == 13.0

@pytest.mark.asyncio
@pytest.mark.parametrize("market,expected", [
    ({"status": "active"}, SettlementStatus(False, None, "kalshi active")),
    ({}, SettlementStatus(False, None, "kalshi unknown")),
    ({"status": "determined", "settlement_value_dollars": "1.0000"}, SettlementStatus(True, None, "kalshi determined")),
    ({"status": "disputed"}, SettlementStatus(True, None, "kalshi disputed")),
    ({"status": "finalized", "result": "yes", "settlement_value_dollars": "1.0000"},
     SettlementStatus(True, 100.0, "kalshi finalized result=yes")),
    ({"status": "finalized", "result": "no", "settlement_value_dollars": "0"},
     SettlementStatus(True, 0.0, "kalshi finalized result=no")),
    ({"status": "finalized", "result": "scalar", "settlement_value_dollars": "0.5000"},
     SettlementStatus(True, 50.0, "kalshi finalized result=scalar")),
    ({"status": "finalized", "settlement_value_dollars": None}, SettlementStatus(True, None, "kalshi finalized")),
    ({"status": "finalized", "settlement_value_dollars": "7"}, SettlementStatus(True, None, "kalshi finalized")),
    ({"status": "finalized", "settlement_value_dollars": "n/a"}, SettlementStatus(True, None, "kalshi finalized")),
])
async def test_kalshi_pays_only_once_finalized(market, expected):
    client = SimpleNamespace(get_market=AsyncMock(return_value=market))
    assert await KalshiSettlements(client).status("KX-1") == expected
    client.get_market.assert_awaited_once_with("KX-1", use_cache=False)


class Index:
    def __init__(self, metadata=None):
        self.metadata = metadata or {}

    def get_market_metadata(self, ticker):
        return self.metadata.get(ticker)


def _gateway(*, resolutions=(), positions=(), can_redeem=True):
    return SimpleNamespace(resolutions=AsyncMock(return_value=list(resolutions)),
                           positions=AsyncMock(return_value=list(positions)),
                           redeem=AsyncMock(return_value={}), can_redeem=can_redeem)


@pytest.mark.asyncio
async def test_polymarket_pays_the_outcomes_resolution_payout():
    index = Index({PM: {"condition_id": "c1", "outcome_index": 1}})
    gateway = _gateway(resolutions=[{"condition_id": "c1", "status": "resolved",
                                     "payouts": (Decimal("0.5"), Decimal("0.5"))}])
    assert await PolymarketSettlements(gateway, index).status(PM) == SettlementStatus(
        True, 50.0, "polymarket resolved payouts=[Decimal('0.5'), Decimal('0.5')]")
    gateway.positions.assert_not_awaited()  # the index already knows the condition


@pytest.mark.asyncio
@pytest.mark.parametrize("resolution,rows,settling", [
    ({"condition_id": "c1", "status": "proposed"}, [], True),
    ({"condition_id": "c1", "status": "active"}, [], False),
    ({}, [], False),
    ({"condition_id": "c1", "status": "resolved", "payouts": None}, [], True),
    ({"condition_id": "c1", "status": "resolved", "payouts": ("bad", "0")}, [], True),
])
async def test_polymarket_settling_without_a_final_payout(resolution, rows, settling):
    index = Index({PM: {"condition_id": "c1", "outcome_index": 0}})
    result = await PolymarketSettlements(_gateway(resolutions=[resolution] if resolution else []), index).status(PM)
    assert result.settling is settling and result.yes_payout_cents is None


@pytest.mark.asyncio
async def test_a_restored_position_is_located_through_its_data_api_row():
    gateway = _gateway(positions=[_row(asset_id="other"), _row(redeemable=True)])  # held-only: no catalog ids
    result = await PolymarketSettlements(gateway, Index({PM: {"held_only": True}})).status(PM)
    assert result.settling and result.yes_payout_cents is None  # redeemable row, resolution not yet readable
    gateway.resolutions.assert_awaited_once_with(["c1"])
    unknown = await PolymarketSettlements(_gateway(), Index()).status(PM)
    assert unknown == SettlementStatus(False, None, "polymarket condition unknown")


@pytest.mark.asyncio
async def test_only_booked_winning_resolved_unheld_conditions_are_redeemed():
    now = [0.0]
    rows = [
        _row(redeemable=True, status="REDEEMABLE"),                                          # redeem
        _row(asset_id="t-hou", condition_id="c2", redeemable=True, current_value=Decimal(0)),  # lost
        _row(asset_id="t-x", condition_id="c3", redeemable=True),                             # not booked by us
        _row(asset_id="t-held", condition_id="c4", redeemable=True),                          # still held
        _row(asset_id="t-open", condition_id="c5"),                                            # unresolved
        _row(asset_id="t-bad", condition_id="c6", redeemable=True, current_value="?"),        # unreadable value
        _row(asset_id="t-none", condition_id="", redeemable=True),                            # no condition
    ]
    gateway = _gateway(positions=rows)
    settlements = PolymarketSettlements(gateway, Index(), clock=lambda: now[0])
    booked = {PM, "PM-t-hou", "PM-t-held", "PM-t-open", "PM-t-bad", "PM-t-none"}
    assert await settlements.redeem(booked, {"PM-t-held"}) == 1
    gateway.redeem.assert_awaited_once_with("c1")
    assert await settlements.redeem(booked, set()) == 1  # c4 no longer held; c1 already redeemed
    assert await PolymarketSettlements(_gateway(positions=rows, can_redeem=False), Index()).redeem(booked, set()) == 0


@pytest.mark.asyncio
async def test_failed_redemptions_back_off_then_retry():
    now = [0.0]
    gateway = _gateway(positions=[_row(redeemable=True)])
    gateway.redeem = AsyncMock(side_effect=RuntimeError("relayer down"))
    settlements = PolymarketSettlements(gateway, Index(), clock=lambda: now[0])
    assert await settlements.redeem({PM}, set()) == 0
    assert await settlements.redeem({PM}, set()) == 0
    assert gateway.redeem.await_count == 1  # within the back-off
    now[0] += REDEEM_RETRY_SECONDS
    gateway.redeem = AsyncMock(return_value={})
    assert await settlements.redeem({PM}, set()) == 1


def test_resolved_rows():
    assert resolved_position_row({"redeemable": True})
    assert resolved_position_row({"status": "REDEEMABLE"})
    assert resolved_position_row({"status": "redeemable_lost"})
    assert not resolved_position_row({"status": "OPEN", "redeemable": False})


# --- the monitor ----------------------------------------------------------------------

def _monitor(statuses, positions=(), **kwargs):
    resolver = SimpleNamespace(status=AsyncMock(side_effect=lambda ticker: statuses[ticker]))
    executor = SimpleNamespace(book_settlement=AsyncMock(return_value=3), processed_fill_ids=set())
    manager = SimpleNamespace(get_all_positions=AsyncMock(return_value=list(positions)))
    now = [0.0]
    monitor = SettlementMonitor(executor, manager, kalshi=resolver, polymarket=resolver,
                                clock=lambda: now[0], **kwargs)
    return monitor, resolver, executor, now


@pytest.mark.asyncio
async def test_status_is_cached_briefly_and_probes_report_settling():
    monitor, resolver, _, now = _monitor({"KX-1": SettlementStatus(True), "KX-2": SettlementStatus(False),
                                          "KX-3": SettlementStatus(False, 100.0)})
    assert await monitor.is_settling("KX-1") and not await monitor.is_settling("KX-2")
    assert await monitor.is_settling("KX-3")  # final payout known
    await monitor.is_settling("KX-1")
    assert resolver.status.await_count == 3
    now[0] += 16
    await monitor.is_settling("KX-1")
    assert resolver.status.await_count == 4
    no_venue = SettlementMonitor(SimpleNamespace(), SimpleNamespace())
    assert await no_venue.status("KX-1") == SettlementStatus(False, None, "no resolver for venue")


@pytest.mark.asyncio
async def test_sweep_books_final_payouts_and_survives_failures():
    statuses = {"KX-1": SettlementStatus(True, 100.0, "kalshi finalized result=yes"),
                "KX-2": SettlementStatus(True), "KX-3": SettlementStatus(True, 0.0, "x")}
    positions = [{"ticker": "KX-1", "side": "yes", "size": 3}, {"ticker": "KX-2", "side": "yes", "size": 1},
                 {"ticker": "KX-3", "side": "yes", "size": 2}, {"ticker": "KX-4", "side": "yes", "size": 0}]
    monitor, _, executor, _ = _monitor(statuses, positions)
    monitor.polymarket = SimpleNamespace(status=monitor.kalshi.status, redeem=AsyncMock(side_effect=RuntimeError))
    executor.book_settlement = AsyncMock(side_effect=[3, RuntimeError("ledger busy")])
    assert await monitor.sweep_once() == 1 and monitor.booked == 1
    executor.book_settlement.assert_any_await("KX-1", "yes", 100.0, source="kalshi finalized result=yes",
                                              exit_monitor=None)
    monitor.polymarket.redeem.assert_awaited_once()  # its failure is logged, not raised


def test_booked_tickers_come_from_the_ledgers_settlement_fill_ids():
    monitor, _, executor, _ = _monitor({})
    executor.processed_fill_ids = {"settlement:PM-123:yes", "settlement:KX-A-B:no", "t1", 7}
    assert monitor.booked_tickers() == {"PM-123", "KX-A-B"}


@pytest.mark.asyncio
async def test_lifecycle_events_wake_the_sweep_and_the_loop_stops_cleanly():
    monitor, resolver, executor, _ = _monitor({"KX-1": SettlementStatus(True, 100.0, "x")},
                                              [{"ticker": "KX-1", "side": "yes", "size": 3}],
                                              interval_seconds=3600)
    monitor._cache["KX-1"] = (0.0, SettlementStatus(False))
    monitor.on_market_update({"msg": {"market_ticker": "KX-1", "event_type": "active"}})  # not a settlement
    assert "KX-1" in monitor._cache and not monitor._wake.is_set()
    monitor.on_market_update({"type": "market_lifecycle", "msg": {"market_ticker": "KX-1", "event_type": "determined"}})
    assert "KX-1" not in monitor._cache and monitor._wake.is_set()
    monitor.start()
    monitor.start()  # idempotent
    await until(lambda: executor.book_settlement.await_count)
    monitor.sweep_once = AsyncMock(side_effect=RuntimeError("boom"))
    monitor.on_market_update({"ticker": "KX-1", "type": "finalized"})
    await asyncio.sleep(0.05)  # a failing sweep is logged; the loop keeps running
    assert monitor._task is not None and not monitor._task.done()
    await monitor.stop()
    await monitor.stop()
    assert monitor._task is None


@pytest.mark.asyncio
async def test_the_loop_also_sweeps_on_its_interval():
    monitor, _, executor, _ = _monitor({"KX-1": SettlementStatus(True, 0.0, "x")},
                                       [{"ticker": "KX-1", "side": "yes", "size": 1}], interval_seconds=0.01)
    monitor.start()
    await until(lambda: executor.book_settlement.await_count)
    await monitor.stop()


@pytest.mark.asyncio
async def test_reconciliation_probe_failures_are_not_settlement():
    from src.strategy.executor_reconciliation import ReconciliationMixin

    holder = SimpleNamespace(settlement_probe=None)  # no settlement monitor wired in
    assert await ReconciliationMixin._market_settling(holder, "KX-1") is False
    holder.settlement_probe = AsyncMock(side_effect=RuntimeError("down"))
    assert await ReconciliationMixin._market_settling(holder, "KX-1") is False
    holder.settlement_probe = AsyncMock(return_value=True)
    assert await ReconciliationMixin._market_settling(holder, "KX-1") is True


# --- engine wiring ----------------------------------------------------------------------

def test_engine_wires_the_monitor_into_reconciliation_and_kalshi_lifecycle(monkeypatch):
    from tests.test_main_polymarket_routing import _init

    bot, instances = _init(monkeypatch)
    monitor = bot.settlement_monitor
    assert bot.executor.settlement_probe == monitor.is_settling
    instances["KalshiAsyncClient"].on_market_update.assert_any_call(monitor.on_market_update)
    assert isinstance(monitor.kalshi, KalshiSettlements) and monitor.polymarket is None  # shadow: no gateway
    assert monitor.exit_monitor is bot.exit_monitor


def test_live_polymarket_gets_a_resolver(monkeypatch):
    from tests.test_main_polymarket_routing import _init

    real = main.build_polymarket_venue

    def live_venue(*args, **kwargs):
        venue = real(*args, **kwargs)
        venue.live = True
        return venue

    monkeypatch.setattr(main, "build_polymarket_venue", live_venue)
    monkeypatch.setattr(main.Config, "KALSHI_TRADING_ENABLED", False)
    bot, _ = _init(monkeypatch)
    assert isinstance(bot.settlement_monitor.polymarket, PolymarketSettlements)
    assert bot.settlement_monitor.kalshi is None


@pytest.mark.asyncio
async def test_run_starts_and_shutdown_stops_the_monitor(monkeypatch):
    bot = _bot()
    bot.settlement_monitor = SimpleNamespace(start=Mock(), stop=AsyncMock())
    bot.load_kalshi_markets = AsyncMock()
    for name in ("_cache_cleanup_loop", "_stats_logging_loop", "_kill_switch_loop",
                 "_restore_exit_monitor_state", "_restore_polymarket_markets"):
        setattr(bot, name, AsyncMock())
    monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "writer")
    await bot.run()
    await asyncio.sleep(0)
    bot.settlement_monitor.start.assert_called_once()
    bot.settlement_monitor.stop.assert_awaited_once()


# --- relayer key configuration ------------------------------------------------------

def test_relayer_key_and_address_are_set_together():
    import config

    def variant(**values):
        return type("TestConfig", (config.Config,), {"POLYMARKET_TRADING_ENABLED": True, "OPERATING_MODE": "shadow",
                                                    **values})._validate_polymarket_trading()

    assert not [e for e in variant(POLYMARKET_RELAYER_API_KEY=None, POLYMARKET_RELAYER_API_KEY_ADDRESS=None)
                if "RELAYER" in e]
    assert not [e for e in variant(POLYMARKET_RELAYER_API_KEY="k", POLYMARKET_RELAYER_API_KEY_ADDRESS="0x1")
                if "RELAYER" in e]
    assert [e for e in variant(POLYMARKET_RELAYER_API_KEY="k", POLYMARKET_RELAYER_API_KEY_ADDRESS=None)
            if "RELAYER" in e]


def _live_config(**values):
    base = dict(
        POLYMARKET_GAMMA_URL="https://gamma.example", POLYMARKET_CATALOG_REFRESH_SECONDS=900,
        POLYMARKET_MARKET_WS_URL="wss://ws.example", SPORTSMELD_API_KEY="sm-key", SPORTSMELD_BASE_URL="https://sportsmeld.example", SPORTSMELD_REQUESTS_PER_SECOND=3, SPORTSMELD_TIMEOUT_SECONDS=10, SPORTSMELD_MAX_EVENTS_PER_SOURCE=50, SPORTSMELD_BATCH_INTERVAL_SECONDS=1,
        POLYMARKET_MAX_GAME_HOURS=5, POLYMARKET_MIN_DAILY_VOLUME_USD=1000, MIN_DAILY_VOLUME=10,
        SUBMISSIONS_ENABLED=True, POLYMARKET_PRIVATE_KEY="0x" + "a" * 64, POLYMARKET_SESSION_KEY=None,
        POLYMARKET_WALLET_ADDRESS=None, POLYMARKET_API_KEY=None, POLYMARKET_API_SECRET=None,
        POLYMARKET_API_PASSPHRASE=None, POLYMARKET_FILL_CONFIRMATION="CONFIRMED",
        POLYMARKET_SETTLE_GRACE_SECONDS=30, POLYMARKET_SETTLEMENT_ALERT_SECONDS=120,
        POLYMARKET_RELAYER_API_KEY="rk", POLYMARKET_RELAYER_API_KEY_ADDRESS="0x" + "b" * 40,
    )
    return SimpleNamespace(**{**base, **values})


def test_only_the_owner_key_gets_the_relayer_key():
    from src.polymarket_venue.venue import build_polymarket_venue

    def gateway(config):
        return build_polymarket_venue(config, kalshi_index=SimpleNamespace(),
                                      kalshi_books=SimpleNamespace()).trading.gateway

    owner = gateway(_live_config())
    assert owner._relayer_key == {"key": "rk", "address": "0x" + "b" * 40} and owner.can_redeem
    session = gateway(_live_config(POLYMARKET_SESSION_KEY="0x" + "c" * 64, POLYMARKET_WALLET_ADDRESS="0x" + "d" * 40))
    assert session._relayer_key is None and not session.can_redeem
    assert gateway(_live_config(POLYMARKET_RELAYER_API_KEY=None))._relayer_key is None


@pytest.mark.asyncio
async def test_gateway_resolutions_redemption_and_redeem_capability():
    from src.polymarket_venue.gateway import SdkPolymarketGateway

    handle = SimpleNamespace(wait=AsyncMock(return_value={"transaction_hash": "0xabc"}))
    client = SimpleNamespace(
        get_resolutions=AsyncMock(return_value=[{"condition_id": "c1", "status": "resolved"}]),
        redeem_positions=AsyncMock(return_value=handle), wallet_type="DEPOSIT_WALLET",
    )
    gateway = SdkPolymarketGateway(private_key="k", client=client, relayer_key=None)
    await gateway.start()
    assert not gateway.can_redeem  # a smart wallet without a relayer key
    assert await gateway.resolutions(["c1"]) == [{"condition_id": "c1", "status": "resolved"}]
    assert await gateway.resolutions([]) == []
    assert await gateway.redeem("c1") == {"transaction_hash": "0xabc"}
    client.redeem_positions.assert_awaited_once_with(condition_id="c1")
    handle.wait = AsyncMock(return_value=None)
    assert await gateway.redeem("c1") == {}
    eoa = SdkPolymarketGateway(private_key="k", client=SimpleNamespace(wallet_type="EOA"))
    await eoa.start()
    assert eoa.can_redeem  # pays its own gas


@pytest.mark.asyncio
async def test_gateway_passes_the_relayer_key_to_the_sdk(monkeypatch):
    import polymarket

    from src.polymarket_venue.gateway import SdkPolymarketGateway

    created = {}

    async def create(**kwargs):
        created.update(kwargs)
        return SimpleNamespace(wallet_type="DEPOSIT_WALLET")

    monkeypatch.setattr(polymarket.AsyncSecureClient, "create", create)
    gateway = SdkPolymarketGateway(private_key="0x" + "a" * 64, relayer_key={"key": "rk", "address": "0x" + "b" * 40})
    await gateway.start()
    assert isinstance(created["api_key"], polymarket.RelayerApiKey) and gateway.can_redeem
    assert gateway._relayer_key is None  # not kept after start


def test_dashboard_relayer_fields_are_optional_but_paired(tmp_path):
    from src.dashboard.preferences import Preferences
    from tests.test_dashboard_polymarket import KEY, Vault

    store = Preferences(tmp_path / "settings.json", vault=Vault())
    saved = store.save_credential("polymarket", {
        "POLYMARKET_PRIVATE_KEY": KEY, "POLYMARKET_RELAYER_API_KEY": "rk",
        "POLYMARKET_RELAYER_API_KEY_ADDRESS": "0x" + "b" * 40}, "")
    assert store.credential("polymarket")["POLYMARKET_RELAYER_API_KEY"] == "rk"
    with pytest.raises(ValueError, match="relayer"):
        store.save_credential("polymarket", {"POLYMARKET_PRIVATE_KEY": KEY, "POLYMARKET_RELAYER_API_KEY": "rk"},
                              saved["revision"])
