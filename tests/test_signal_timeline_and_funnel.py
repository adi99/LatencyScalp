"""Signal timelines (Kalshi quotes on the signal's time axis) and the opportunity funnel."""
from datetime import datetime, timezone

import pytest
import pytest_asyncio
from sqlalchemy import insert

from src.dashboard import analytics
from src.dashboard.opportunities import build_timeline, epoch
from src.dashboard.queries import LedgerReader
from src.storage.ledger import TransactionalLedger, captured_events, fills, orders, strategy_decisions, trade_records
from tests.strategy.latency_tracker_helpers import apply, begin, delta, tracker


# --- Quotes published by the latency tracker --------------------------------


def _quotes(t):
    events = []
    while not t.queue.empty():
        events.append(t.queue.get_nowait()[0])
    return [e for e in events if e['stage'] == 'book_quote']


def test_each_changed_quote_is_published_once_outside_the_event_window():
    t = tracker()
    context = begin(t)
    signal = context['signal_id']
    apply(t, delta(2, 51))          # bid moves 50 -> 51
    apply(t, delta(3, 51, '50.00'))  # depth only: same quote, not published again
    quotes = _quotes(t)
    assert [(q['bid'], q['ask']) for q in quotes] == [(50, 52), (51, 52)]
    assert all(q['signal_id'] == signal and q['boundary']['wall_time'] for q in quotes)
    assert not any(e['stage'] == 'book_quote' for e in t.events)  # never truncates the timing window


@pytest.mark.asyncio
async def test_published_quotes_never_mark_timing_evidence_incomplete(tmp_path):
    ledger = TransactionalLedger('sqlite+aiosqlite:///' + (tmp_path / 'quotes.db').as_posix())
    await ledger.initialize()
    try:
        t = tracker(ledger=ledger, run_id='run')
        begin(t)
        apply(t, delta(2, 51))
        await t.start()
        await t.stop()
        assert t.persistence_failures == 0 and not t.report_incomplete
        _signals, events = await ledger.latency_evidence(run_id='run')
        assert [(e['bid'], e['ask']) for e in events if e['stage'] == 'book_quote'] == [(50, 52), (51, 52)]
    finally:
        await ledger.close()


def test_quotes_are_capped_per_signal_and_a_full_queue_only_drops_quotes():
    t = tracker(queue_size=1)
    begin(t)
    state = next(iter(t.signals.values()))
    state['quotes_published'] = t.MAX_QUOTE_EVENTS
    apply(t, delta(2, 51))
    assert _quotes(t) == []
    state['quotes_published'] = 0
    t.queue.put_nowait(({'stage': 'filler'}, None))
    apply(t, delta(3, 49, '200.00'))
    assert t.dropped_quotes >= 1 and not state.get('telemetry_incomplete')


# --- Timeline assembled for the signal detail ----------------------------


def test_epoch_reads_wall_times_and_iso_strings():
    assert epoch(1_700_000_000.5) == 1_700_000_000.5
    assert epoch("2026-11-25T12:00:00Z") == datetime(2026, 11, 25, 12, tzinfo=timezone.utc).timestamp()
    assert epoch(None) is epoch(True) is epoch("nope") is epoch(float("nan")) is None


def test_the_timeline_puts_pinnacle_stages_quotes_and_milestones_on_one_axis():
    t0 = 1_700_000_000.0
    context = {'fair_probability': 0.65, 'approved_entry_price_cents': 52,
               'receipt_book': {'bid': 50, 'ask': 52, 'observed': {'wall_time': t0 + 0.02}},
               'decision_book': {'bid': 50, 'ask': 52}, 'decision_completed': {'wall_time': t0 + 0.03}}
    events = [{'stage': 'book_quote', 'bid': 51, 'ask': 53, 'boundary': {'wall_time': t0 + 0.4}},
              {'stage': 'gap_closed', 'ask': 60, 'boundary': {'wall_time': t0 + 1.2}},
              {'stage': 'competing_trade', 'price_cents': 52, 'boundary': {'wall_time': t0 + 0.2}},
              {'stage': 'order_queued', 'observed': {'wall_time': t0 + 0.05}}]
    stages = [('Alert received', t0 + 0.01), ('Market matched', None), ('Order sent', t0 + 0.25),
              ('Position exited', '2023-11-14T22:14:20+00:00')]
    fills_ = [{'action': 'buy', 'quantity': '10', 'price': '52', 'time': '2023-11-14T22:13:20.300000+00:00'}]
    timeline = build_timeline(context, events, stages, t0, fills_)

    labels = [s['label'] for s in timeline['stages']]
    assert labels == ['Pinnacle moved', 'Alert received', 'Order sent', 'Bought 10 at 52¢', 'Position exited']
    assert timeline['stages'][0]['cross_clock'] is True
    assert [(q['bid'], q['ask']) for q in timeline['quotes']] == [(50, 52), (50, 52), (51, 53)]
    assert [m['label'] for m in timeline['markers']] == ['Someone else traded', 'Edge gone on Kalshi']
    assert timeline['markers'][1]['price'] == 60
    assert (timeline['fair_cents'], timeline['entry_price_cents'], timeline['start']) == (65, 52, t0)


def test_a_signal_without_times_has_an_empty_timeline():
    timeline = build_timeline({}, [], [('Alert received', None)], None, [])
    assert timeline['stages'] == [] and timeline['start'] is None and timeline['fair_cents'] is None


# --- Opportunity funnel ----------------------------------------------------


def _evaluation(i, decision, reason=None, **extra):
    data = {'decision': decision, 'reason': reason, 'operating_mode': 'shadow', 'sport': 'basketball', **extra}
    return dict(capture_session_id='s', event_id=f'e{i}', event_type='strategy_evaluation', source='strategy',
                payload=data, normalized=data, config_version='v', code_commit_sha='c',
                wall_time=datetime.now(timezone.utc), monotonic_ns=i)


@pytest_asyncio.fixture
async def reader(tmp_path):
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
    async with ledger.engine.begin() as connection:
        await connection.execute(insert(captured_events), rows)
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


def _funnel(reader, **query):
    day = datetime.now(timezone.utc).date().isoformat()
    return analytics.report(reader, analytics.filters({'start': day, 'end': day, **query}))['funnel']


def test_the_funnel_counts_survivors_and_reasons_step_by_step(reader):
    funnel = _funnel(reader)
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


def test_near_misses_are_edge_rejections_within_two_cents(reader):
    funnel = _funnel(reader)
    assert funnel['near_miss_count'] == 2 and len(funnel['near_misses']) == 2
    miss = funnel['near_misses'][0]
    assert (miss['team'], miss['net_edge_cents'], miss['minimum_edge_cents'], miss['fair_cents']) == ('Home', 4, 5, 60)


def test_reasons_map_to_steps_with_unknown_reasons_kept_visible():
    assert analytics.funnel_step('contract_rules_changed') == 'signal'
    assert analytics.funnel_step('stale_quote') == 'verification'
    assert analytics.funnel_step('Fee check failed: x') == 'sizing'
    assert analytics.funnel_step(None) == analytics.funnel_step('brand_new') == 'other'


def test_filters_apply_and_no_evaluations_means_no_funnel(reader):
    assert _funnel(reader, mode='live') is None
    assert _funnel(reader, sport='tennis') is None
