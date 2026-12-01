"""Analytics reports: markout curves and the opportunity funnel."""
import sqlite3
from datetime import datetime, timezone

import pytest
import pytest_asyncio
from sqlalchemy import insert

from src.dashboard import analytics
from src.dashboard.queries import LedgerReader
from src.storage.ledger import TransactionalLedger, fills, orders, strategy_decisions, trade_records


# --- Markouts ---------------------------------------------------------------


def _sample(fill, horizon, value, *, action="buy", sport="basketball", age=0.5, mode="shadow", after=None):
    details = {"run_id": "run", "mode": mode, "ticker": "T", "horizon_ms": horizon, "markout_cents": value,
               "adverse": value < 0, "fill_id": fill, "sport": sport, "action": action, "quantity": 1,
               "reference_age_seconds": age, "after_entry_fee_cents": after}
    return {"sample_id": f"markout:{fill}:{horizon}", "run_id": "run", "kind": "markout",
            "details": {k: v for k, v in details.items() if v is not None or k == "after_entry_fee_cents"}}


@pytest_asyncio.fixture
async def markout_reader(tmp_path):
    path = tmp_path / "markouts.db"
    ledger = TransactionalLedger("sqlite+aiosqlite:///" + path.as_posix())
    await ledger.initialize()
    samples = []
    for horizon in (100, 1000, 5000, 30000):
        # Fresh basketball entries gained; a stale hockey entry lost.
        samples += [_sample("b1", horizon, 2.0, after=0.25), _sample("b2", horizon, 4.0, after=2.25),
                    _sample("h1", horizon, -3.0, sport="ice_hockey", age=7.0),
                    _sample("x1", horizon, 1.0, action="sell"),
                    _sample("live1", horizon, 9.0, mode="live")]
    # Recorded before the side was stored: counted, never guessed.
    legacy = {"sample_id": "markout:old:1000", "run_id": "run", "kind": "markout",
              "details": {"run_id": "run", "mode": "shadow", "ticker": "T", "horizon_ms": 1000, "markout_cents": 5.0}}
    await ledger.record_execution_samples([*samples, legacy,
        {"sample_id": "ack:1", "run_id": "run", "kind": "ack", "details": {"mode": "shadow", "latency_ms": 20}}])
    await ledger.close()
    return LedgerReader(path)


def _report(markout_reader, **query):
    day = datetime.now(timezone.utc).date().isoformat()
    return analytics.report(markout_reader, analytics.filters({"start": day, "end": day, **query}))["markouts"]


def test_entry_markouts_are_averaged_by_horizon_and_split_by_sport_and_price_age(markout_reader):
    report = _report(markout_reader, mode="shadow")
    entries = {p["horizon_ms"]: p for p in report["entries"]["horizons"]}
    assert report["entries"]["fills"] == 3 and entries[1000]["samples"] == 3
    assert entries[1000]["mean_cents"] == 1.0 and entries[1000]["median_cents"] == 2.0
    assert entries[1000]["adverse_share"] == pytest.approx(1 / 3, abs=1e-4)
    assert entries[1000]["mean_after_entry_fee_cents"] == 1.25  # only fills with a known fee

    by_sport = {row["sport"]: row for row in report["by_sport"]}
    assert [row["sport"] for row in report["by_sport"]] == ["basketball", "ice_hockey"]
    assert by_sport["basketball"]["horizons"][1]["mean_cents"] == 3.0
    assert by_sport["ice_hockey"]["horizons"][1]["mean_cents"] == -3.0

    assert [row["bucket"] for row in report["by_reference_age"]] == ["Under 1 s", "5–15 s"]
    assert report["by_reference_age"][1]["horizons"][0]["mean_cents"] == -3.0

    assert report["exits"]["fills"] == 1 and report["exits"]["horizons"][2]["mean_cents"] == 1.0
    assert report["unclassified_samples"] == 1


def test_mode_and_sport_filters_apply_to_markouts(markout_reader):
    assert _report(markout_reader, mode="live")["entries"]["horizons"][1]["mean_cents"] == 9.0
    hockey = _report(markout_reader, mode="all", sport="ice_hockey")
    assert hockey["entries"]["fills"] == 1 and hockey["exits"] is None


def test_no_samples_or_no_samples_table_is_reported_as_such(markout_reader, tmp_path):
    empty = _report(markout_reader, mode="replay")
    assert empty["entries"] is None and empty["by_sport"] == [] and empty["unclassified_samples"] == 0

    import sqlite3
    bare = tmp_path / "bare.db"
    sqlite3.connect(bare).close()
    assert analytics.markouts(sqlite3.connect(bare), analytics.filters({}), set()) is None


def test_too_many_samples_returns_a_note(markout_reader, monkeypatch):
    monkeypatch.setattr(analytics, "MARKOUT_LIMIT", 3)
    assert "Narrow" in _report(markout_reader)["note"]


# --- Opportunity funnel ----------------------------------------------------


def _evaluation(i, decision, reason=None, **extra):
    data = {'decision': decision, 'reason': reason, 'operating_mode': 'shadow', 'sport': 'basketball', **extra}
    return dict(capture_session_id='s', event_id=f'e{i}', event_type='strategy_evaluation', source='strategy',
                payload=data, normalized=data, config_version='v', code_commit_sha='c',
                wall_time=datetime.now(timezone.utc), monotonic_ns=i)


@pytest_asyncio.fixture
async def funnel_reader(tmp_path):
    path = tmp_path / 'funnel.db'
    ledger = TransactionalLedger('sqlite+aiosqlite:///' + path.as_posix())
    await ledger.initialize()
    now = datetime.now(timezone.utc)
    rows, i = [], 0
    plan = ([('rejected', 'market_not_in_index', {})] * 2
            + [('rejected', 'edge_below_threshold', {'yes_fee_adjusted_edge': 0.01, 'minimum_edge': 0.05})] * 5
            + [('rejected', 'edge_below_threshold', {'yes_fee_adjusted_edge': 0.04, 'minimum_edge': 0.05,
                                                     'ticker': 'KXNBAGAME-A', 'team_name': 'Home',
                                                     'fair_probability_yes': 0.6, 'kalshi_yes_ask_cents': 55})] * 2
            + [('candidate', None, {})] * 10
            + [('rejected', 'contract_rules_unverified', {})] * 3
            + [('rejected', 'current_price_unverified', {})] * 2
            + [('rejected', 'Liquidity check failed: depth', {})]
            + [('rejected', 'something_new', {})]
            + [('rejected', 'score_below_threshold', {})])
    for decision, reason, extra in plan:
        i += 1
        rows.append(_evaluation(i, decision, reason, **extra))
    # Through the engine's own write path, which stores an identical
    # normalized copy as {} (the dashboard must read it from payload).
    assert await ledger.append_captured_events(rows) == len(rows)
    async with ledger.engine.begin() as connection:
        await connection.execute(insert(strategy_decisions).values(
            decision_id='o1:entry-skipped', decision='rejected', reason='stale_pinnacle_signal', created_at=now,
            details={'stage': 'submission', 'operating_mode': 'shadow', 'sport': 'basketball'}))
        for n, filled in ((1, 10), (2, 0)):
            await connection.execute(insert(orders).values(
                client_order_id=f'b{n}', ticker='KXNBAGAME-A', side='yes', action='buy', price_cents=52, quantity=10,
                filled_quantity=filled, fees=0, status='filled' if filled else 'canceled', updated_at=now,
                details={'operating_mode': 'shadow', 'execution_context': {'sport': 'basketball'}}))
        for fill_id, pnl in (('x1', '0.80'), ('x2', '-0.40')):
            await connection.execute(insert(fills).values(
                exchange_fill_id=fill_id, event_id='e' + fill_id, client_order_id='s' + fill_id, ticker='KXNBAGAME-A',
                side='yes', action='sell', size=5, price_cents=55, fee=.1, raw_payload={}, processed_at=now))
            await connection.execute(insert(trade_records).values(exchange_fill_id=fill_id, created_at=now, details={
                'operating_mode': 'shadow', 'sport': 'basketball',
                'exit_accounting': {'net_pnl': pnl, 'position_closed': True, 'reason': 'convergence'}}))
    await ledger.close()
    return LedgerReader(path)


def _funnel(funnel_reader, **query):
    day = datetime.now(timezone.utc).date().isoformat()
    return analytics.report(funnel_reader, analytics.filters({'start': day, 'end': day, **query}))['funnel']


def test_the_funnel_counts_survivors_and_reasons_step_by_step(funnel_reader):
    funnel = _funnel(funnel_reader)
    assert funnel['evaluated'] == 19  # 2 without market data + 7 below the edge + 10 candidates
    steps = {s['key']: s for s in funnel['steps']}
    assert [s['key'] for s in funnel['steps']] == ['market_data', 'edge', 'signal', 'verification', 'sizing',
                                                   'other', 'scoring', 'submission']
    assert (steps['market_data']['passed'], steps['market_data']['stopped']) == (17, 2)
    assert (steps['edge']['passed'], steps['edge']['stopped']) == (10, 7)
    assert (steps['signal']['passed'], steps['verification']['passed'], steps['sizing']['passed']) == (7, 5, 4)
    assert steps['other']['reasons'] == [{'reason': 'something_new', 'count': 1}]
    assert (steps['scoring']['passed'], steps['submission']['passed']) == (2, 1)
    assert steps['submission']['reasons'] == [{'reason': 'stale_pinnacle_signal', 'count': 1}]
    assert funnel['outcomes'] == {'orders_sent': 2, 'orders_filled': 1, 'exit_fills': 2, 'profitable_exit_fills': 1}


def test_near_misses_are_edge_rejections_within_two_cents(funnel_reader):
    funnel = _funnel(funnel_reader)
    assert funnel['near_miss_count'] == 2 and len(funnel['near_misses']) == 2
    miss = funnel['near_misses'][0]
    assert (miss['team'], miss['net_edge_cents'], miss['minimum_edge_cents'], miss['fair_cents']) == ('Home', 4, 5, 60)


def test_reasons_map_to_steps_with_unknown_reasons_kept_visible():
    assert analytics.funnel_step('contract_rules_changed') == 'signal'
    assert analytics.funnel_step('stale_quote') == 'verification'
    assert analytics.funnel_step('Fee check failed: x') == 'sizing'
    assert analytics.funnel_step(None) == analytics.funnel_step('brand_new') == 'other'


def test_filters_apply_and_no_evaluations_means_no_funnel(funnel_reader):
    assert _funnel(funnel_reader, mode='live') is None
    assert _funnel(funnel_reader, sport='tennis') is None


@pytest.mark.asyncio
async def test_engine_written_events_reach_verification_and_opportunities(tmp_path):
    """The engine stores normalized as {} when it equals payload; every view still reads it."""
    from src.dashboard import opportunities
    path = tmp_path / 'engine.db'
    ledger = TransactionalLedger('sqlite+aiosqlite:///' + path.as_posix())
    await ledger.initialize()
    check = {'operating_mode': 'shadow', 'sport': 'basketball', 'mode': 'enforce', 'stage': 'queued_entry',
             'reason': 'snapshot_confirmed', 'verified': True}
    await ledger.append_captured_events([
        _evaluation(1, 'rejected', 'edge_below_threshold', ticker='KXNBAGAME-A'),
        dict(_evaluation(2, 'rejected'), event_type='pinnodds_rest_verification', source='pinnodds',
             payload=check, normalized=check),
    ])
    await ledger.close()
    with sqlite3.connect(path) as db:
        assert {row[0] for row in db.execute('SELECT normalized FROM captured_events')} == {'{}'}
    reader = LedgerReader(path)
    day = datetime.now(timezone.utc).date().isoformat()
    report = analytics.report(reader, analytics.filters({'start': day, 'end': day, 'mode': 'shadow'}))
    assert [(row['reason'], row['verified'], row['count']) for row in report['verification']] == [
        ('snapshot_confirmed', True, 1)]
    assert report['funnel']['steps'][1]['reasons'] == [{'reason': 'edge_below_threshold', 'count': 1}]
    listed = opportunities.listing(reader, analytics.filters({'start': day, 'end': day, 'mode': 'shadow'}))
    assert [(item['ticker'], item['mode'], item['reason']) for item in listed['items']] == [
        ('KXNBAGAME-A', 'shadow', 'edge_below_threshold')]
    evaluation = opportunities.detail(reader, listed['items'][0]['id'])
    assert evaluation is not None
