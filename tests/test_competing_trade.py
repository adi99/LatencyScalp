"""The competing_trade milestone: someone else buys our target ask before we do.

Measurement only: these observations never change trading decisions.
"""

import json
from unittest.mock import AsyncMock

import pytest

from src.kalshi.websocket import KalshiWebSocket
from src.strategy.latency_report import CLOCK_BASIS, LATENCIES, build_latency_report
from tests.test_depth_pulled import _attempt, _context, _row
from tests.test_latency_tracker import begin, tracker
from tests.factories import make_kalshi_websocket


def _trade(price=52, side='yes', count='4.00', ticker='TEST', block=False):
    return {'type': 'trade', 'sid': 9, 'seq': 1, 'sending_ts_ms': 1000001,
            'msg': {'trade_id': 't-1', 'market_ticker': ticker,
                    'yes_price_dollars': f'{price / 100:.4f}',
                    'no_price_dollars': f'{(100 - price) / 100:.4f}',
                    'count_fp': count, 'taker_side': side, 'taker_outcome_side': side,
                    'taker_book_side': 'bid' if side == 'yes' else 'ask',
                    'is_block_trade': block, 'ts_ms': 1000000}}


def _competing(t):
    return [e for e in t.events if e['stage'] == 'competing_trade']


def test_first_taker_buy_at_or_below_our_limit_is_recorded_once():
    t = tracker()
    context = begin(t)                        # 10 YES at the 52c ask
    t.on_trade(_trade(price=52))
    t.on_trade(_trade(price=51))              # later trades are not new milestones
    events = _competing(t)
    assert len(events) == 1
    assert (events[0]['price_cents'], events[0]['quantity'], events[0]['trade_id']) == (52, 4.0, 't-1')
    assert events[0]['exchange_ts_ms'] == 1000000
    assert 'competing_trade' in t.snapshot(context['signal_id'])['milestones']


@pytest.mark.parametrize('trade', [
    _trade(price=53),             # paid more than our limit: not our liquidity
    _trade(price=52, side='no'),  # a NO buyer sold YES into the bid
    _trade(ticker='OTHER'),       # another market
    _trade(block=True),           # off-book block trade
    {'type': 'trade', 'msg': {'market_ticker': 'TEST', 'taker_outcome_side': 'yes'}},  # malformed
])
def test_unrelated_trades_are_ignored(trade):
    t = tracker()
    begin(t)
    t.on_trade(trade)
    assert _competing(t) == []


def test_tracking_stops_once_our_order_is_sent():
    t = tracker()
    context = begin(t)
    t.bind_order(context, 'order', quantity=10, price=52)
    t.stage('order', 'http_attempt_started', attempt=1)
    t.on_trade(_trade())                      # could be our own fill
    assert _competing(t) == []


def test_uncertain_timeline_records_nothing():
    t = tracker()
    begin(t)
    t.on_disconnect()
    t.on_trade(_trade())
    assert _competing(t) == []


# --- report --------------------------------------------------------------

def _compete(ns):
    return _row('competing_trade', f'trade-{ns}', ns, boundary={'wall_time': 0, 'monotonic_ns': ns})


def test_report_includes_the_competing_trade_stage():
    assert 'alert_to_competing_trade' in LATENCIES and 'alert_to_competing_trade' in CLOCK_BASIS
    report = build_latency_report([_context()], [_compete(1_025_000_000)])
    assert report['competing_trade_signals'] == 1
    assert report['latency_ms']['alert_to_competing_trade'] == {
        'samples': 1, 'p50': 25.0, 'p95': 25.0, 'p99': 25.0}


@pytest.mark.parametrize('events,expected', [
    ([_compete(1_020_000_000), _attempt(1_040_000_000)], True),
    ([_attempt(1_040_000_000)], False),
    ([_row('order_queued', 'q', 1_015_000_000, client_order_id='order-1')], None),
])
def test_each_order_records_whether_someone_traded_first(events, expected):
    report = build_latency_report([_context()], events)
    assert report['orders'][0]['competing_trade_before_submit'] is expected


# --- subscription --------------------------------------------------------

def _socket(trade_stream):
    ws = make_kalshi_websocket()
    ws.websocket = AsyncMock()
    ws.channel_sids = {}
    ws.subscribed_tickers = set()
    ws.request_id = 1000
    ws.trade_stream = trade_stream
    return ws


def _sent(ws):
    return [json.loads(call.args[0]) for call in ws.websocket.send.await_args_list]


@pytest.mark.asyncio
async def test_trade_channel_follows_orderbook_markets_when_enabled():
    ws = _socket(True)
    await ws.subscribe_orderbook(['A'])
    for request, channel, sid in [(1001, 'orderbook_delta', 1), (1002, 'trade', 2)]:
        await ws._handle_message({'id': request, 'type': 'subscribed', 'msg': {'channel': channel, 'sid': sid}})
    await ws.subscribe_orderbook(['B'])
    for request, sid in [(1003, 1), (1004, 2)]:
        await ws._handle_message({'id': request, 'type': 'ok', 'sid': sid, 'msg': {'market_tickers': ['A', 'B']}})
    await ws.unsubscribe('A')

    messages = _sent(ws)
    assert messages[1]['params'] == {'channels': ['trade'], 'market_tickers': ['A']}
    assert messages[3]['cmd'] == 'update_subscription'
    assert messages[3]['params'] == {'sids': [2], 'market_tickers': ['B'], 'action': 'add_markets'}
    assert messages[5]['params'] == {'sids': [2], 'market_tickers': ['A'], 'action': 'delete_markets'}


@pytest.mark.asyncio
async def test_trade_channel_is_off_by_default():
    ws = _socket(False)
    await ws.subscribe_orderbook(['A'])
    assert [m['params'].get('channels') for m in _sent(ws)] == [['orderbook_delta']]
