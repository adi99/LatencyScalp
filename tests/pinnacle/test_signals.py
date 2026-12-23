"""Pinnodds signal quality, source age and stake limits."""

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock, AsyncMock
import time

from sqlalchemy import insert
import pytest
import pytest_asyncio

from src.dashboard import analytics
from src.dashboard.queries import LedgerReader
from src.pinnacle.limits import parse_sport_limits, pinnacle_stake_limit
from src.pinnacle.nvp import NvpMoveTracker, nvp_probability
from src.storage.ledger import TransactionalLedger, fills, strategy_decisions, trade_records
from src.strategy.latency_tracker import alert_context
from src.strategy.opportunity_scorer import Opportunity, OpportunityScorer
from tests.factories import make_executor
from tests.main.orchestration_helpers import _bot
from tests.main.startup_helpers import _queued, _tracker
import config
import main


def _alert(nvp, alert_id, *, event="E1", outcome="Home", limit=5000):
    return {"id": event, "sport_id": 6, "alert_id": alert_id,
            "pinnodds_drop": {"outcome": outcome, "nvp": nvp, "limit": limit}}


# --- no-vig move tracking -------------------------------------------------

@pytest.mark.parametrize("drop,expected", [
    ({"nvp": 2.0}, 0.5),
    ({"nvp": "4"}, 0.25),
    ({"nvp": 1.0}, None),
    ({"nvp": 0.5}, None),
    ({"nvp": True}, None),
    ({"nvp": None}, None),
    ({"nvp": "x"}, None),
    ({"nvp": [2]}, None),
    ({"nvp": float("inf")}, None),
    ({}, None),
    ("not-a-drop", None),
])
def test_nvp_probability_accepts_only_valid_decimal_odds(drop, expected):
    assert nvp_probability(drop) == expected


def test_first_alert_has_no_baseline_and_later_alerts_report_signed_moves():
    tracker = NvpMoveTracker()
    assert tracker.observe(_alert(2.0, "a1")) is None          # 50%: nothing to compare
    assert tracker.observe(_alert(1.6, "a2")) == pytest.approx(0.125)   # 50% -> 62.5%
    assert tracker.observe(_alert(1.6, "a3")) == pytest.approx(0.0)     # margin-only drop
    assert tracker.observe(_alert(2.0, "a4")) == pytest.approx(-0.125)  # fair price fell


def test_selections_are_tracked_per_event_and_outcome():
    tracker = NvpMoveTracker()
    tracker.observe(_alert(2.0, "a1", outcome="Home"))
    assert tracker.observe(_alert(2.5, "a2", outcome="away")) is None
    assert tracker.observe(_alert(2.0, "a3", event="E2")) is None
    assert tracker.observe(_alert(1.6, "a4", outcome=" HOME ")) == pytest.approx(0.125)


def test_reprocessing_the_same_alert_reports_its_original_move():
    tracker = NvpMoveTracker()
    tracker.observe(_alert(2.0, "a1"))
    assert tracker.observe(_alert(1.6, "a2")) == pytest.approx(0.125)
    assert tracker.observe(_alert(1.6, "a2")) == pytest.approx(0.125)  # e.g. a retried cached alert
    first = NvpMoveTracker()
    first.observe(_alert(2.0, "a1"))
    assert first.observe(_alert(2.0, "a1")) is None


def test_alerts_without_usable_identity_or_nvp_are_ignored():
    tracker = NvpMoveTracker()
    assert tracker.observe(None) is None
    assert tracker.observe({"id": "E1"}) is None
    assert tracker.observe(_alert(None, "a1")) is None
    assert tracker.observe(_alert(2.0, "a1", event="")) is None
    assert tracker.observe(_alert(2.0, "a1", outcome="")) is None
    assert tracker.observe({"event_id": "E1", "pinnodds_drop": {"outcome": "home", "nvp": 2,
                                                                "alert_id": "d1"}}) is None
    assert tracker.observe({"event_id": "E1", "pinnodds_drop": {"outcome": "home", "nvp": 1.6,
                                                                "alert_id": "d2"}}) == pytest.approx(0.125)


def test_history_without_alert_ids_still_compares_consecutive_alerts():
    tracker = NvpMoveTracker()
    tracker.observe(_alert(2.0, None))
    assert tracker.observe(_alert(1.6, None)) == pytest.approx(0.125)


def test_history_is_bounded_oldest_selection_first():
    tracker = NvpMoveTracker(max_selections=2)
    tracker.observe(_alert(2.0, "a1", event="E1"))
    tracker.observe(_alert(2.0, "a2", event="E2"))
    tracker.observe(_alert(2.0, "a3", event="E3"))
    assert tracker.observe(_alert(1.6, "a4", event="E1")) is None   # evicted
    assert tracker.observe(_alert(1.6, "a5", event="E3")) == pytest.approx(0.125)


def test_bot_attaches_the_move_before_evaluation_and_latency_context():
    bot = _bot()
    bot.nvp_tracker = None
    assert bot._observe_nvp_move(_alert(2.0, "a1")) == _alert(2.0, "a1")  # no tracker configured
    bot.nvp_tracker = NvpMoveTracker()
    assert bot._observe_nvp_move(_alert(2.0, "a1"))["_pinnacle_nvp_move"] is None
    observed = bot._observe_nvp_move(_alert(1.6, "a2"))
    assert observed["_pinnacle_nvp_move"] == pytest.approx(0.125)
    assert alert_context(observed)["pinnacle_nvp_move"] == pytest.approx(0.125)
    assert alert_context({"id": "E1"})["pinnacle_nvp_move"] is None


@pytest.mark.asyncio
async def test_handle_odds_update_records_history_even_when_unmapped():
    bot = _bot()
    bot.nvp_tracker = NvpMoveTracker()
    bot.circuit_breaker.call.return_value = None
    bot.mapping_pipeline.is_match_pending.return_value = True
    await bot.handle_odds_update(_alert(2.0, "a1"))
    assert bot.nvp_tracker.observe(_alert(1.6, "a2")) == pytest.approx(0.125)


async def _evaluate(odds, monkeypatch, *, min_move):
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_LIMIT", 0.0)
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_LIMIT_BY_SPORT", "")
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_NVP_MOVE", min_move)
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees",
                        lambda **_: (True, None))
    bot = _bot()
    bot._ticker_pinnacle_role = {"HOME": "home"}
    bot.orderbook_manager.get_best_bid = Mock(return_value=40)
    await bot._evaluate_side_entry(
        ticker="HOME", side="yes", label="YES (Home)", fair_prob=.7, ask=45,
        edge=.2, edge_raw=.2, exit_price=60, market={"ticker": "HOME", "volume_24h": 1},
        orderbook={}, market_metadata={"event_ticker": "EVT"}, calculation={},
        odds_data=odds, team_code="HOM", outcome_count=2,
    )
    reasons = [call.kwargs["payload"].get("reason") for call in bot.event_recorder.capture.await_args_list]
    return bot, reasons


@pytest.mark.asyncio
@pytest.mark.parametrize("move", [0.0, 0.0049, -0.03])
async def test_known_small_or_reversed_nvp_moves_are_skipped(move, monkeypatch):
    bot, reasons = await _evaluate({**_alert(1.6, "a2"), "_pinnacle_nvp_move": move},
                                   monkeypatch, min_move=0.005)
    bot.executor.execute_trade.assert_not_awaited()
    assert "pinnacle_nvp_unmoved" in reasons


@pytest.mark.asyncio
@pytest.mark.parametrize("odds,min_move", [
    ({**_alert(1.6, "a2"), "_pinnacle_nvp_move": 0.005}, 0.005),   # at the minimum
    ({**_alert(1.6, "a2"), "_pinnacle_nvp_move": None}, 0.005),    # first alert: no baseline
    ({**_alert(1.6, "a2"), "_pinnacle_nvp_move": 0.0}, 0.0),       # filter disabled
])
async def test_moved_unknown_or_disabled_nvp_checks_allow_entry(odds, min_move, monkeypatch):
    bot, reasons = await _evaluate(odds, monkeypatch, min_move=min_move)
    bot.executor.execute_trade.assert_awaited_once()
    assert "pinnacle_nvp_unmoved" not in reasons


# --- limit-aware ranking --------------------------------------------------

def _opportunity(ticker, score, limit):
    opportunity = Opportunity(ticker=ticker, side="yes", action="buy", price=50, size=10,
                              edge=.1, pinnacle_limit=limit)
    opportunity.total_score = score
    return opportunity


def _ranked(weight, *opportunities):
    scorer = OpportunityScorer(min_total_score=0, limit_rank_weight=weight)
    for opportunity in opportunities:
        scorer.add_opportunity(opportunity)
    return [o.ticker for o in scorer.get_best_opportunities(limit=10)]


def test_without_weight_queue_order_is_total_score_alone():
    assert _ranked(0.0, _opportunity("SMALL", .80, 100), _opportunity("BIG", .75, 20000)) == ["SMALL", "BIG"]


def test_bigger_limit_moves_ahead_of_a_slightly_better_score():
    assert _ranked(0.2, _opportunity("SMALL", .80, 100), _opportunity("BIG", .75, 20000)) == ["BIG", "SMALL"]


def test_limit_bonus_does_not_overturn_a_large_score_gap_or_reward_unknown_limits():
    assert _ranked(0.2, _opportunity("STRONG", .95, 1000), _opportunity("BIG", .70, 20000)) == ["STRONG", "BIG"]
    assert _ranked(0.2, _opportunity("UNKNOWN", .80, None), _opportunity("KNOWN", .70, 500)) == ["KNOWN", "UNKNOWN"]
    assert _ranked(0.2, _opportunity("A", .80, None), _opportunity("B", .70, None)) == ["A", "B"]


def test_rank_score_is_relative_to_the_largest_queued_limit_and_keeps_total_score():
    scorer = OpportunityScorer(min_total_score=0, limit_rank_weight=0.2)
    big, half = _opportunity("BIG", .5, 10000), _opportunity("HALF", .5, 5000)
    scorer.add_opportunity(big)
    scorer.add_opportunity(half)
    assert scorer.rank_score(big) == pytest.approx(.7)
    assert scorer.rank_score(half) == pytest.approx(.6)
    assert big.total_score == .5 and half.total_score == .5
    scorer.pop_best_opportunities(limit=1)
    assert scorer.rank_score(half) == pytest.approx(.7)   # now the largest remaining


def test_scored_opportunity_carries_the_limit_without_changing_admission():
    scorer = OpportunityScorer(min_edge_threshold=.01, min_total_score=0.99, limit_rank_weight=1.0)
    market = {"volume_24h": 100000}
    assert scorer.score_opportunity("T", "yes", "buy", 50, 10, .2, market, {},
                                    pinnacle_limit=20000) is None
    scorer.min_total_score = 0
    opportunity = scorer.score_opportunity("T", "yes", "buy", 50, 10, .2, market, {},
                                           pinnacle_limit=20000)
    assert opportunity.pinnacle_limit == 20000
    assert scorer.score_opportunity("T", "yes", "buy", 50, 10, .2, market, {}).pinnacle_limit is None


@pytest.mark.asyncio
async def test_entry_path_passes_the_alert_limit_to_the_scorer(monkeypatch):
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_LIMIT", 0.0)
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_LIMIT_BY_SPORT", "")
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_NVP_MOVE", 0.0)
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees",
                        lambda **_: (True, None))
    bot = _bot()
    bot._ticker_pinnacle_role = {"HOME": "home"}
    bot.orderbook_manager.get_best_bid = Mock(return_value=40)
    bot.opportunity_scorer = Mock()
    bot.opportunity_scorer.score_opportunity.return_value = None
    await bot._evaluate_side_entry(
        ticker="HOME", side="yes", label="YES (Home)", fair_prob=.7, ask=45,
        edge=.2, edge_raw=.2, exit_price=60, market={"ticker": "HOME", "volume_24h": 1},
        orderbook={}, market_metadata={"event_ticker": "EVT"}, calculation={},
        odds_data=_alert(1.6, "a2", limit=7777), team_code="HOM", outcome_count=2,
    )
    assert bot.opportunity_scorer.score_opportunity.call_args.kwargs["pinnacle_limit"] == 7777.0


# Pinnacle price age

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
        "sport": "basketball", "pinnacle_reference_age_seconds": 6.2,
        "latency_signal": {"alert_id": "original-alert"}}}}
    executor.ledger = SimpleNamespace(record_decision=AsyncMock())
    executor._entry_submission_reason = AsyncMock(return_value="stale_pinnacle_signal")
    order = {"client_order_id": "c1", "ticker": "HOME", "side": "yes", "action": "buy"}

    assert await executor._validate_entry_submission(order) == "stale_pinnacle_signal"
    decision_id, decision, reason, details = executor.ledger.record_decision.await_args.args
    assert (decision_id, decision, reason) == ("c1:entry-skipped", "rejected", "stale_pinnacle_signal")
    assert details == {"stage": "submission", "ticker": "HOME", "sport": "basketball",
                       "operating_mode": "shadow", "pinnacle_reference_age_seconds": 6.2,
                       "alert_id": "original-alert"}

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
    from tests.storage.ledger_helpers import setup
    from tests.strategy.executor.reconciliation_helpers import _fill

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
        # The executor refusing an entry (older builds recorded no stage) is
        # an entry not sent; refusing an exit is not.
        await connection.execute(insert(strategy_decisions).values(
            decision_id="c9:yes-only", decision="rejected", reason="yes_only_entries", created_at=now,
            details={"ticker": "KXNBA-A"}))
        await connection.execute(insert(strategy_decisions).values(
            decision_id="c10:yes-only", decision="rejected", reason="yes_only_orders", created_at=now,
            details={"ticker": "KXNBA-A", "action": "sell"}))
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
        {"stage": "submission", "reason": "yes_only_entries", "count": 1},
    ]
    csv = analytics.export(reader, analytics.filters({"start": day, "end": day}))
    assert csv.splitlines()[0].endswith(",reference_age_seconds") and ",6.0" in csv


# Pinnacle limit

SOCCER, TENNIS, BASEBALL = 1, 2, 6


def _odds(limit=5000, sport_id=BASEBALL, **drop):
    return {"id": "event", "sport_id": sport_id, "home": "Yankees", "away": "Red Sox",
            "starts": "2026-10-02T23:05:00Z", "outcome_count": 2,
            "pinnodds_drop": {"outcome": "home", "limit": limit, **drop}}


def _variant(**values):
    return type("TestConfig", (config.Config,), values)


@pytest.mark.parametrize("message,expected", [
    (_odds(5000), 5000.0),
    (_odds("2500.5"), 2500.5),
    (_odds(0), 0.0),
    (_odds(None), None),
    (_odds(True), None),
    (_odds("lots"), None),
    (_odds([1]), None),
    (_odds(float("nan")), None),
    (_odds(float("inf")), None),
    (_odds(-1), None),
    ({"id": "event"}, None),                      # REST snapshot: no drop alert
    ({"pinnodds_drop": "not-a-dict"}, None),
    (None, None),
])
def test_stake_limit_is_read_only_from_a_valid_alert_value(message, expected):
    assert pinnacle_stake_limit(message) == expected


def test_sport_limits_accept_aliases_ids_and_blank_entries():
    assert parse_sport_limits("") == {}
    assert parse_sport_limits(None) == {}
    assert parse_sport_limits(" soccer:2000, ,tennis:500,6:0 ") == {SOCCER: 2000.0, TENNIS: 500.0, BASEBALL: 0.0}


@pytest.mark.parametrize("value,message", [
    ("soccer", "expected sport:limit"),
    ("cricketish:100", "Unknown Pinnodds sport"),
    ("soccer:many", "could not convert"),
    ("soccer:-1", "finite and non-negative"),
    ("soccer:nan", "finite and non-negative"),
])
def test_sport_limits_reject_malformed_values(value, message):
    with pytest.raises(ValueError, match=message):
        parse_sport_limits(value)


def test_minimum_limit_uses_sport_override_then_global_and_fails_closed():
    cls = _variant(PINNACLE_MIN_LIMIT=1000.0, PINNACLE_MIN_LIMIT_BY_SPORT="soccer:3000")
    assert cls.pinnacle_min_limit(SOCCER) == 3000.0
    assert cls.pinnacle_min_limit(TENNIS) == 1000.0
    assert cls.pinnacle_min_limit(None) == 1000.0
    broken = _variant(PINNACLE_MIN_LIMIT=0.0, PINNACLE_MIN_LIMIT_BY_SPORT="soccer")
    assert broken.pinnacle_min_limit(TENNIS) == float("inf")


def test_minimum_limit_settings_are_validated():
    assert _variant(PINNACLE_MIN_LIMIT=0.0, PINNACLE_MIN_LIMIT_BY_SPORT="")._validate_pinnacle_limits() == []
    assert _variant(PINNACLE_LIMIT_RANK_WEIGHT=1.5, PINNACLE_MIN_NVP_MOVE=1.0)._validate_pinnacle_limits() == [
        "PINNACLE_LIMIT_RANK_WEIGHT must be between 0 and 1",
        "PINNACLE_MIN_NVP_MOVE must be at least 0 and below 1",
    ]
    assert _variant(PINNACLE_LIMIT_RANK_WEIGHT=-0.1,
                    PINNACLE_MIN_NVP_MOVE=float("nan"))._validate_pinnacle_limits() == [
        "PINNACLE_LIMIT_RANK_WEIGHT must be between 0 and 1",
        "PINNACLE_MIN_NVP_MOVE must be at least 0 and below 1",
    ]
    assert _variant(PINNACLE_MIN_LIMIT=500.0,
                    PINNACLE_MIN_LIMIT_BY_SPORT="tennis:200")._validate_pinnacle_limits() == []
    errors = _variant(PINNACLE_MIN_LIMIT=float("nan"),
                      PINNACLE_MIN_LIMIT_BY_SPORT="soccer:-5")._validate_pinnacle_limits()
    assert errors == [
        "PINNACLE_MIN_LIMIT must be finite and non-negative",
        "PINNACLE_MIN_LIMIT_BY_SPORT is invalid: limit for 'soccer' must be finite and non-negative",
    ]
    assert _variant(PINNACLE_MIN_LIMIT=-1.0, PINNACLE_MIN_LIMIT_BY_SPORT="")._validate_pinnacle_limits() == [
        "PINNACLE_MIN_LIMIT must be finite and non-negative",
    ]


def test_default_configuration_records_limits_without_filtering():
    assert config.Config.PINNACLE_MIN_LIMIT == 0
    assert config.Config.pinnacle_min_limit(SOCCER) == 0


def test_latency_signal_context_records_the_alert_limit():
    assert alert_context(_odds(7500))["pinnacle_limit"] == 7500.0
    assert alert_context({"id": "event"})["pinnacle_limit"] is None


def test_evaluation_fields_include_limit_outcome_and_minimum(monkeypatch):
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_LIMIT", 250.0)
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_LIMIT_BY_SPORT", "")
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_NVP_MOVE", 0.01)
    monkeypatch.setattr(main.Config, "PINNODDS_ENTRY_MAX_AGE_SECONDS", 5.0)
    monkeypatch.setattr(main.Config, "OPPORTUNITY_TTL_SECONDS", 5.0)
    assert main.LatencyBot._pinnacle_signal_fields({**_odds(900), "_pinnacle_nvp_move": 0.02}) == {
        "pinnacle_limit": 900.0, "pinnacle_limit_outcome": "home", "pinnacle_min_limit": 250.0,
        "pinnacle_nvp_move": 0.02, "pinnacle_min_nvp_move": 0.01,
        "pinnacle_reference_age_seconds": None, "pinnacle_entry_max_age_seconds": 5.0,
    }
    assert main.LatencyBot._pinnacle_signal_fields(None) == {
        "pinnacle_limit": None, "pinnacle_limit_outcome": None, "pinnacle_min_limit": 250.0,
        "pinnacle_nvp_move": None, "pinnacle_min_nvp_move": 0.01,
        "pinnacle_reference_age_seconds": None, "pinnacle_entry_max_age_seconds": 5.0,
    }


async def _evaluate_with_limit(odds, monkeypatch, *, minimum, by_sport=""):
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_LIMIT", minimum)
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_LIMIT_BY_SPORT", by_sport)
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_NVP_MOVE", 0.0)
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees",
                        lambda **_: (True, None))
    bot = _bot()
    bot._ticker_pinnacle_role = {"HOME": "home"}
    bot.orderbook_manager.get_best_bid = Mock(return_value=40)
    await bot._evaluate_side_entry(
        ticker="HOME", side="yes", label="YES (Yankees)", fair_prob=.7, ask=45,
        edge=.2, edge_raw=.2, exit_price=60, market={"ticker": "HOME", "volume_24h": 1},
        orderbook={}, market_metadata={"event_ticker": "EVT"}, calculation={},
        odds_data=odds, team_code="NYY", outcome_count=2,
    )
    payloads = [call.kwargs["payload"] for call in bot.event_recorder.capture.await_args_list]
    return bot, payloads


@pytest.mark.asyncio
@pytest.mark.parametrize("odds", [_odds(None), {"id": "event", "sport_id": BASEBALL}, _odds(10)])
async def test_disabled_filter_never_blocks_an_entry(odds, monkeypatch):
    bot, _ = await _evaluate_with_limit(odds, monkeypatch, minimum=0.0)
    bot.executor.execute_trade.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("limit,reason", [
    (999.99, "pinnacle_limit_below_minimum"),
    (None, "pinnacle_limit_missing"),
    ("garbage", "pinnacle_limit_missing"),
])
async def test_enabled_filter_rejects_low_or_unknown_limits(limit, reason, monkeypatch):
    bot, payloads = await _evaluate_with_limit(_odds(limit), monkeypatch, minimum=1000.0)
    bot.executor.execute_trade.assert_not_awaited()
    rejected = [p for p in payloads if p.get("reason") == reason]
    assert len(rejected) == 1
    assert rejected[0]["pinnacle_min_limit"] == 1000.0
    assert rejected[0]["pinnacle_limit_outcome"] == "home"


@pytest.mark.asyncio
async def test_enabled_filter_admits_limits_at_or_above_the_minimum(monkeypatch):
    bot, _ = await _evaluate_with_limit(_odds(1000), monkeypatch, minimum=1000.0)
    bot.executor.execute_trade.assert_awaited_once()


@pytest.mark.asyncio
async def test_sport_override_replaces_the_global_minimum(monkeypatch):
    low_bar, _ = await _evaluate_with_limit(_odds(600), monkeypatch, minimum=1000.0, by_sport="baseball:500")
    low_bar.executor.execute_trade.assert_awaited_once()
    high_bar, _ = await _evaluate_with_limit(_odds(600, sport_id=SOCCER), monkeypatch,
                                  minimum=100.0, by_sport="soccer:2000")
    high_bar.executor.execute_trade.assert_not_awaited()


# --- Pinnacle market reopening (a break between maps, a suspension) -------

def _cs2(alert_id, *, event="E1", sport=11):
    return {**_alert(1.6, alert_id, event=event), "sport_id": sport}


def _alerts(bot, *times, **kwargs):
    for at in times:
        bot._note_pinnacle_activity(_cs2("a", **kwargs), now=at)


def _blocked(bot, at, **kwargs):
    return bot._pinnacle_reopen_block(_cs2("a", **kwargs), now=at) is not None


def test_a_game_alerting_after_five_silent_minutes_has_reopened():
    bot = _bot()
    _alerts(bot, 1000)
    assert not _blocked(bot, 1000)  # first sight is no reopen
    _alerts(bot, 1299)
    assert not _blocked(bot, 1299)  # never silent long enough
    _alerts(bot, 1600)
    evidence = bot._pinnacle_reopen_block(_cs2("a"), now=1610)
    assert evidence["seconds_since_reopen"] == 10 and evidence["silent_seconds_before_reopen"] == 301
    assert not _blocked(bot, 1610, event="OTHER")
    _alerts(bot, *range(1630, 1721, 30))
    assert _blocked(bot, 1719) and not _blocked(bot, 1720)  # 120 s of steady alerts


def test_a_lone_alert_during_the_break_does_not_use_the_wait_up():
    # The map starts 150 s after a stray alert; the wait restarts with it.
    bot = _bot()
    _alerts(bot, 0, 400, 550)
    assert _blocked(bot, 560)
    _alerts(bot, 580, 610, 640, 669)
    assert _blocked(bot, 669) and not _blocked(bot, 670)


def test_a_settled_game_is_not_blocked_again_by_an_ordinary_pause():
    bot = _bot()
    _alerts(bot, 0, 400, *range(430, 551, 30))
    _alerts(bot, 640)  # 90 s pause in the running map
    assert not _blocked(bot, 640)


def test_a_sparse_game_is_released_after_twenty_minutes():
    bot = _bot()
    times = range(400, 1700, 90)  # never 120 s without a pause
    for at in times:
        _alerts(bot, *( [0, at] if at == 400 else [at]))
        assert _blocked(bot, at) is (at - 400 < main.LatencyBot.PINNACLE_REOPEN_MAX_SECONDS)


@pytest.mark.parametrize("sport", [1, 2, 3, 6])
def test_a_quiet_game_in_other_sports_is_never_blocked(sport):
    bot = _bot()
    _alerts(bot, 0, 360, sport=sport)
    assert not _blocked(bot, 360, sport=sport)


def test_time_disconnected_is_not_silence():
    bot = _bot()
    _alerts(bot, 0)
    bot.pinnodds_feed.connected_monotonic = 390.0  # back after an outage
    _alerts(bot, 400)
    assert not _blocked(bot, 400)
    _alerts(bot, 750)  # silent for 350 s on the new connection
    assert _blocked(bot, 750)


@pytest.mark.asyncio
async def test_no_entry_in_a_game_whose_pinnacle_market_just_reopened(monkeypatch):
    bot, reasons = await _evaluate(_cs2("a2"), monkeypatch, min_move=0.0)
    bot.executor.execute_trade.assert_awaited_once()  # the same entry, without a reopen, trades
    monkeypatch.setattr(main.time, "monotonic", lambda: 5000.0)
    blocked = _bot()
    _alerts(blocked, 4390, 4990)
    monkeypatch.setattr("tests.pinnacle.test_signals._bot", lambda: blocked)
    bot, reasons = await _evaluate(_cs2("a2"), monkeypatch, min_move=0.0)
    bot.executor.execute_trade.assert_not_awaited()
    assert "pinnacle_reopened_recently" in reasons


def test_the_reopen_refusal_is_a_signal_check_in_the_funnel():
    from src.dashboard.analytics import funnel_step
    assert funnel_step("pinnacle_reopened_recently") == "signal"
