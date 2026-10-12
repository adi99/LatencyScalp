"""Pinnacle price age: the entry limit, its recording, and Analytics by age and skip reason.

https://pinnodds.com/blog/why-do-positive-ev-bets-disappear-when-i-click-them
"""

from datetime import datetime, timezone
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
import pytest_asyncio
from sqlalchemy import insert

import main
from src.dashboard import analytics
from src.dashboard.queries import LedgerReader
from src.storage.ledger import TransactionalLedger, fills, strategy_decisions, trade_records
from tests.test_main_latency_integration import _queued, _tracker
from tests.test_main_orchestration import _bot
from tests.test_pinnacle_signal_quality import _alert, _evaluate
from tests.factories import make_executor


# --- Step 2: the entry limit -------------------------------------------------


def test_entry_limit_is_capped_by_the_opportunity_life_and_validated(monkeypatch):
    monkeypatch.setattr(main.Config, "OPPORTUNITY_TTL_SECONDS", 5.0)
    monkeypatch.setattr(main.Config, "PINNODDS_STALENESS_SECONDS", 15.0)
    monkeypatch.setattr(main.Config, "PINNODDS_ENTRY_MAX_AGE_SECONDS", 2.5)
    assert main.Config.entry_reference_max_age() == 2.5
    monkeypatch.setattr(main.Config, "PINNODDS_ENTRY_MAX_AGE_SECONDS", 10.0)
    assert main.Config.entry_reference_max_age() == 5.0

    for bad in (0.0, 16.0):  # must be positive and not beyond what the cache keeps
        monkeypatch.setattr(main.Config, "PINNODDS_ENTRY_MAX_AGE_SECONDS", bad)
        assert any("PINNODDS_ENTRY_MAX_AGE_SECONDS" in e for e in main.Config.validate())


def test_reference_age_is_measured_from_the_oldest_price():
    assert main.LatencyBot._pinnacle_reference_age({"source_updated_at": time.time() - 3}) == pytest.approx(3, abs=.1)
    assert main.LatencyBot._pinnacle_reference_age({"source_updated_at": time.time() + 5}) == 0  # clock skew
    assert main.LatencyBot._pinnacle_reference_age({}) is None
    assert main.LatencyBot._pinnacle_reference_age({"source_updated_at": "x"}) is None


@pytest.mark.asyncio
async def test_an_entry_priced_from_an_old_pinnacle_price_is_skipped(monkeypatch):
    monkeypatch.setattr(main.Config, "PINNODDS_ENTRY_MAX_AGE_SECONDS", 2.5)
    old = {**_alert(1.6, "a2"), "source_updated_at": time.time() - 4}
    bot, reasons = await _evaluate(old, monkeypatch, min_move=0.0)
    bot.executor.execute_trade.assert_not_awaited()
    assert "stale_pinnacle_reference" in reasons


@pytest.mark.asyncio
async def test_a_fresh_price_is_traded_and_its_age_recorded_on_every_evaluation(monkeypatch):
    monkeypatch.setattr(main.Config, "PINNODDS_ENTRY_MAX_AGE_SECONDS", 2.5)
    fresh = {**_alert(1.6, "a2"), "source_updated_at": time.time() - 1}
    bot, reasons = await _evaluate(fresh, monkeypatch, min_move=0.0)
    bot.executor.execute_trade.assert_awaited_once()
    assert "stale_pinnacle_reference" not in reasons
    fields = main.LatencyBot._pinnacle_signal_fields(fresh)
    assert fields["pinnacle_reference_age_seconds"] == pytest.approx(1, abs=.5)
    assert fields["pinnacle_entry_max_age_seconds"] == 2.5


@pytest.mark.asyncio
async def test_the_submission_check_uses_the_entry_limit_and_records_the_age(monkeypatch):
    monkeypatch.setattr(main.Config, "PINNODDS_ENTRY_MAX_AGE_SECONDS", 2.5)
    bot = _bot()
    bot.latency_tracker = _tracker()
    event = {"id": "event", "source_updated_at": time.time() - 2}
    bot.pinnodds_feed.get_latest_pipeline_event = Mock(return_value=event)
    queued = _queued(bot, latency_signal={"signal_id": "sig", "approved_entry_price_cents": 45})
    assert await bot._validate_queued_entry(queued) is None
    assert {c.kwargs["max_age_seconds"] for c in bot.pinnodds_feed.get_latest_pipeline_event.call_args_list} == {2.5}
    # Kept on the order's context, which the position and its exits inherit.
    assert queued["execution_context"]["pinnacle_reference_age_seconds"] == pytest.approx(2, abs=.5)


# --- Step 3: carrying the age to exits and recording skips ---------------------


@pytest.mark.asyncio
async def test_a_refused_entry_is_recorded_once_with_its_reason(monkeypatch):
    from src.strategy.executor import TradeExecutor
    executor = make_executor()
    executor.trade_metadata = {"c1": {"operating_mode": "shadow", "execution_context": {
        "sport": "basketball", "pinnacle_reference_age_seconds": 6.2}}}
    executor.ledger = SimpleNamespace(record_decision=AsyncMock())
    executor._entry_submission_reason = AsyncMock(return_value="stale_pinnacle_signal")
    order = {"client_order_id": "c1", "ticker": "HOME", "side": "yes", "action": "buy"}

    assert await executor._validate_entry_submission(order) == "stale_pinnacle_signal"
    decision_id, decision, reason, details = executor.ledger.record_decision.await_args.args
    assert (decision_id, decision, reason) == ("c1:entry-skipped", "rejected", "stale_pinnacle_signal")
    assert details == {"stage": "submission", "ticker": "HOME", "sport": "basketball",
                       "operating_mode": "shadow", "pinnacle_reference_age_seconds": 6.2}

    # Bookkeeping never changes the outcome; sells and accepted entries record nothing.
    executor.ledger.record_decision = AsyncMock(side_effect=RuntimeError("db down"))
    assert await executor._validate_entry_submission(order) == "stale_pinnacle_signal"
    executor.ledger.record_decision = AsyncMock()
    assert await executor._validate_entry_submission({**order, "action": "sell"}) == "stale_pinnacle_signal"
    executor._entry_submission_reason = AsyncMock(return_value=None)
    assert await executor._validate_entry_submission(order) is None
    executor.ledger.record_decision.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_entry_price_age_reaches_the_exit_trade_record():
    from sqlalchemy import select
    from tests.test_aggregate_position_metrics import setup
    from tests.test_terminal_order_reconciliation import _fill

    e, monitor, _ = await setup()

    async def fill(key, action, context=None):
        m = dict(client_order_id=key, order_id=key, ticker='TEST', side='yes', action=action, price=50,
                 quantity=5, filled_size=0, fees_paid=0., pinnacle_price=.70, edge=.2, exit_monitor=monitor,
                 **({'execution_context': context} if context else {}))
        e._store_order_metadata(key, m)
        e.order_metadata_by_order_id[key] = m
        update = _fill(m, trade_id='fill-' + key, size=5)
        update.update(order_id=key, yes_price_dollars='0.50', fee_cost='.10')
        await e.handle_fill_update(update)

    try:
        await fill('entry', 'buy', {'sport': 'basketball', 'pinnacle_reference_age_seconds': 1.7})
        await fill('exit', 'sell')
        async with e.ledger.engine.connect() as connection:
            details = (await connection.execute(select(trade_records.c.details).where(
                trade_records.c.exchange_fill_id == 'fill-exit'))).scalar_one()
        assert details['pinnacle_reference_age_seconds'] == 1.7 and details['sport'] == 'basketball'
    finally:
        await e.ledger.close()


@pytest.mark.parametrize("age,bucket", [
    (0.3, "Under 1 s"), (1.0, "1–2.5 s"), (2.4, "1–2.5 s"), (4.9, "2.5–5 s"),
    (7, "5–15 s"), (20, "15 s or more"), (None, "Unknown"), ("x", "Unknown"),
])
def test_age_buckets(age, bucket):
    assert analytics.reference_age_bucket(age) == bucket


@pytest_asyncio.fixture
async def reader(tmp_path):
    path = tmp_path / "ages.db"
    ledger = TransactionalLedger("sqlite+aiosqlite:///" + path.as_posix())
    await ledger.initialize()
    now = datetime.now(timezone.utc)
    exits = [("f0", 0.5, "2"), ("f1", 0.8, "1"), ("f2", 6.0, "-3"), ("f3", None, "1")]
    async with ledger.engine.begin() as connection:
        for fill_id, age, pnl in exits:
            await connection.execute(insert(fills).values(
                exchange_fill_id=fill_id, event_id="e" + fill_id, client_order_id="o" + fill_id, ticker="KXNBA-A",
                side="yes", action="sell", size=10, price_cents=55, fee=.1, raw_payload={}, processed_at=now))
            details = {"operating_mode": "live", "sport": "basketball",
                       "exit_accounting": {"net_pnl": pnl, "position_closed": True, "reason": "convergence"}}
            if age is not None:
                details["pinnacle_reference_age_seconds"] = age
            await connection.execute(insert(trade_records).values(
                exchange_fill_id=fill_id, details=details, created_at=now))
        for i, reason in enumerate(["stale_pinnacle_signal", "stale_pinnacle_signal", "entry_edge_expired"]):
            await connection.execute(insert(strategy_decisions).values(
                decision_id=f"c{i}:entry-skipped", decision="rejected", reason=reason, created_at=now,
                details={"stage": "submission", "ticker": "KXNBA-A", "sport": "basketball",
                         "operating_mode": "live"}))
        # Rejections from other stages (e.g. YES-only) are not entry skips.
        await connection.execute(insert(strategy_decisions).values(
            decision_id="c9:yes-only", decision="rejected", reason="yes_only_entries", created_at=now,
            details={"ticker": "KXNBA-A"}))
    await ledger.close()
    return LedgerReader(path)


@pytest.mark.asyncio
async def test_analytics_groups_exit_pnl_by_price_age_and_counts_skips(reader):
    day = datetime.now(timezone.utc).date().isoformat()
    result = analytics.report(reader, analytics.filters({"start": day, "end": day}))
    by_age = {row["bucket"]: row for row in result["by_reference_age"]}
    assert [row["bucket"] for row in result["by_reference_age"]] == ["Under 1 s", "5–15 s", "Unknown"]
    assert by_age["Under 1 s"]["net_pnl"] == "3" and by_age["Under 1 s"]["exit_fills"] == 2
    assert by_age["5–15 s"]["net_pnl"] == "-3" and by_age["Unknown"]["exit_fills"] == 1
    assert result["skips"] == [
        {"stage": "submission", "reason": "stale_pinnacle_signal", "count": 2},
        {"stage": "submission", "reason": "entry_edge_expired", "count": 1},
    ]
    csv = analytics.export(reader, analytics.filters({"start": day, "end": day}))
    assert csv.splitlines()[0].endswith(",reference_age_seconds") and ",6.0" in csv
