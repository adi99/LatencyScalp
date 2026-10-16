"""Bounded alert/order timing with durable submission and fill evidence.

Local monotonic timestamps establish observation ordering only. Exchange event
timestamps are retained separately and must not be subtracted from local clocks.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict, defaultdict, deque
from copy import deepcopy
import hashlib
import json
import math
import time
import uuid
from functools import wraps

from src.pinnacle.limits import pinnacle_stake_limit
from src.matching.sports import PINNODDS_SPORTSMELD_SPORTS
from src.utils.logger import get_logger
from src.venues.tickers import is_polymarket_ticker, polymarket_ticker

logger = get_logger(__name__)


def observational(method):
    """Telemetry failures must never change order, fill, or risk behavior."""
    @wraps(method)
    def guarded(*args, **kwargs):
        try:
            return method(*args, **kwargs)
        except Exception:
            logger.exception('Latency observation failed in %s', method.__name__)
            return None
    return guarded


def timestamp() -> dict:
    return {'wall_time': time.time(), 'monotonic_ns': time.monotonic_ns()}


def venue_of(ticker) -> str:
    return 'polymarket' if is_polymarket_ticker(ticker) else 'kalshi'


def ask_depth(books, ticker, side, ask):
    """Contracts offered at ``ask`` for ``side``; 0 when there is no ask.

    Kalshi lists only bids: the YES ask at A is the NO bid at 100 - A. This is
    the same depth the entry guard requires before a buy. Polymarket books are
    read through the same interface (``PolymarketOrderbookView``).
    """
    if ask is None:
        return 0
    return books.get_depth(ticker, 'no' if side == 'yes' else 'yes', round(100 - ask, 2))


def drop_stamp_seconds(odds: dict, field: str):
    """A Pinnodds drop's millisecond stamp (``dispatched_ms``/``flushed_ms``) in
    seconds, or None when absent or not a plausible epoch-milliseconds value.

    ``alerted`` has whole-second resolution; these carry milliseconds.
    """
    drop = odds.get('pinnodds_drop')
    value = drop.get(field) if isinstance(drop, dict) else None
    if value is None or isinstance(value, bool):
        return None
    try:
        value = float(value)
    except (TypeError, ValueError):
        return None
    # Epoch milliseconds; a seconds value would otherwise read as 1970.
    if not math.isfinite(value) or value < 1e11:
        return None
    return value / 1000.0


def alert_context(odds: dict) -> dict:
    """Preserve feed receipt identity; missing/replayed clocks are explicit."""
    return {
        'alert_id': odds.get('alert_id') or str(uuid.uuid4()),
        'event_id': str(odds.get('event_id') or odds.get('id') or ''),
        'sport': PINNODDS_SPORTSMELD_SPORTS.get(odds.get('sport_id'), 'Unknown'),
        'odds_version': hashlib.sha256(json.dumps({
            'moneyline': odds.get('moneyline'),
            'source_updated_at': odds.get('source_updated_at'),
        }, sort_keys=True, default=str).encode()).hexdigest(),
        'source_updated_at': odds.get('source_updated_at'),
        'callback_wait_ms': odds.get('callback_wait_ms'),
        # The triggering drop's own source time. A cached book's
        # source_updated_at is its oldest outcome, which may be an earlier alert.
        'alert_source_updated_at': (odds['pinnodds_drop'].get('source_updated_at')
                                    if isinstance(odds.get('pinnodds_drop'), dict) else None),
        # Millisecond Pinnodds server stamps of the triggering drop; None for
        # REST snapshot books or alerts without them.
        'alert_flushed_at': drop_stamp_seconds(odds, 'flushed_ms'),
        'alert_dispatched_at': drop_stamp_seconds(odds, 'dispatched_ms'),
        # Pinnacle's max stake on the alerted selection; None when unknown.
        'pinnacle_limit': pinnacle_stake_limit(odds),
        # No-vig probability move since the previous alert on this outcome.
        'pinnacle_nvp_move': odds.get('_pinnacle_nvp_move'),
        'received': {
            'wall_time': odds.get('received_at'),
            'monotonic_ns': odds.get('alert_received_monotonic_ns'),
        },
        'receipt_clock_available': odds.get('alert_received_monotonic_ns') is not None,
    }


class LatencyTracker:
    """Tracks first book milestones and stage events using bounded storage."""

    def __init__(self, books, fees, *, min_edge, min_profit, convergence_cents,
                 recorder=None, ledger=None, run_id=None, mode=None, max_signals=512, ttl_seconds=120,
                 max_events=4096, queue_size=1024):
        self.books, self.fees = books, fees
        self.min_edge, self.min_profit = min_edge, min_profit
        self.convergence_cents = convergence_cents
        self.recorder = recorder
        self.ledger = ledger
        self.run_id = run_id or str(uuid.uuid4())
        self.clock_session_id = str(uuid.uuid4())
        self.mode = mode
        self.persistence_failures = 0
        self.report_incomplete = False
        self.window_truncated = False
        self.contexts = OrderedDict()
        self.max_signals, self.ttl_seconds = max_signals, ttl_seconds
        self.signals = OrderedDict()
        self.by_ticker = defaultdict(set)
        self.by_order = {}
        self.events = deque(maxlen=max_events)
        self.queue = asyncio.Queue(maxsize=queue_size)
        self.dropped_events = 0
        self.worker = None
        # Recent accepted updates bridge awaits between alert handling and the
        # eligible decision. One global ring bounds this pre-registration data.
        self.book_history = deque(maxlen=max_events)
        self.history_evicted_through_ns = 0
        self.last_book_versions = OrderedDict()

    def _version(self, ticker):
        """Accepted updates to ``ticker``'s book on whichever venue owns it."""
        reader = getattr(self.books, 'book_version', None)
        version = (reader(ticker) if callable(reader)
                   else getattr(self.books, 'applied_updates', {}).get(ticker, 0))
        return version if isinstance(version, int) else 0

    @staticmethod
    def _covers(sample, ticker):
        """A history sample applies to its own ticker, or to every ticker of
        its venue when it records a venue-wide event such as a disconnect."""
        if sample['ticker'] is not None:
            return sample['ticker'] == ticker
        return sample.get('venue') in (None, venue_of(ticker))

    async def start(self):
        if self.worker is None:
            self.worker = asyncio.create_task(self._publish())

    async def stop(self):
        if self.worker is not None:
            # Bounded drain: observability must not hold shutdown indefinitely.
            try:
                await asyncio.wait_for(self.queue.join(), timeout=2)
            except asyncio.TimeoutError:
                pass
            self.worker.cancel()
            await asyncio.gather(self.worker, return_exceptions=True)
            self.worker = None

    async def _publish(self):
        while True:
            event, context = await self.queue.get()
            try:
                event['telemetry_incomplete'] |= self.report_incomplete
                if self.ledger is not None:
                    await self.ledger.record_latency(event, context)
                logger.info('Latency observation: %s', event)
                if self.recorder is not None:
                    # Capture uses publication time for replay ordering; actual
                    # boundary clocks remain in the payload.
                    await self.recorder.capture('latency_observation', source='latency', payload=event)
            except Exception:
                self.persistence_failures += 1
                self.report_incomplete = True
                state = self.signals.get(event['signal_id'])
                if state:
                    state['telemetry_incomplete'] = True
                logger.exception('Could not publish latency observation')
            finally:
                self.queue.task_done()

    def _emit(self, signal_id, stage, **details):
        state = self.signals.get(signal_id, {})
        event = {'event_id': str(uuid.uuid4()), 'signal_id': signal_id, 'stage': stage,
                 'clock_session_id': self.clock_session_id, 'observed': timestamp(),
                 'telemetry_incomplete': state.get('telemetry_incomplete', False), **details}
        if len(self.events) == self.events.maxlen:
            self.window_truncated = True
        self.events.append(event)
        try:
            self.queue.put_nowait((deepcopy(event), deepcopy(self.contexts.get(signal_id))))
        except asyncio.QueueFull:
            self.dropped_events += 1
            self.report_incomplete = True
            if signal_id in self.signals:
                self.signals[signal_id]['telemetry_incomplete'] = True
        return event

    @observational
    def event_for_context(self, context, client_order_id, stage, **details):
        if not context:
            return None
        self.expire()
        state = self.signals.get(context['signal_id'])
        evidence = {}
        if stage == 'fill_processed' and state:
            evidence = {'book_evidence': {
                'coverage_through': timestamp(),
                'gap': deepcopy(state.get('milestone_events', {}).get('gap_closed')),
            }}
        return {'event_id': str(uuid.uuid4()), 'signal_id': context['signal_id'],
                'client_order_id': client_order_id, 'stage': stage,
                'clock_session_id': self.clock_session_id, 'observed': timestamp(),
                'telemetry_incomplete': self.report_incomplete or not state or
                    state['uncertain'] or state['telemetry_incomplete'] or
                    not self.books.is_ready(context['ticker']), **evidence, **details}

    @observational
    def record_event(self, event):
        if event:
            self._emit(event['signal_id'], event['stage'], **{
                key: value for key, value in event.items() if key not in {'signal_id', 'stage'}})

    @observational
    def register_order(self, context, client_order_id):
        if not context:
            return
        signal_id = context['signal_id']
        self.contexts[signal_id] = deepcopy(context)
        self.by_order[client_order_id] = signal_id
        if context.get('clock_session_id') != self.clock_session_id:
            self._emit(signal_id, 'signal_recovered', client_order_id=client_order_id)
        while len(self.contexts) > self.max_signals:
            self.contexts.popitem(last=False)
            self.window_truncated = True

    async def prepare_attempt(self, client_order_id, attempt):
        """Durable intent precedes HTTP; actual send timing follows revalidation."""
        context = self.contexts.get(self.by_order.get(client_order_id))
        if context is None or self.ledger is None:
            return
        event = self.event_for_context(context, client_order_id, 'http_attempt_prepared', attempt=attempt)
        try:
            if event is None:
                raise RuntimeError('Could not construct submission timing intent')
            await self.ledger.record_latency(event, context)
        except Exception:
            self.persistence_failures += 1
            self.report_incomplete = True
            self._emit(context['signal_id'], 'publication_failed', client_order_id=client_order_id,
                       reason='submission_intent_persistence_failed')
            raise
        self.events.append(event)

    def report(self):
        from .latency_report import build_latency_report
        events = list(self.events)
        if self.report_incomplete:
            events.extend({'signal_id': key, 'stage': 'book_timeline_uncertain'} for key in self.contexts)
        report = build_latency_report(list(self.contexts.values()), events)
        report.update(dropped_events=self.dropped_events, persistence_failures=self.persistence_failures,
                      evidence_incomplete=self.report_incomplete,
                      window_truncated=self.window_truncated,
                      run_id=self.run_id, mode=self.mode)
        return report

    def _remove(self, signal_id, reason):
        state = self.signals.pop(signal_id)
        self.by_ticker[state['context']['ticker']].discard(signal_id)
        if not self.by_ticker[state['context']['ticker']]:
            self.by_ticker.pop(state['context']['ticker'])
        for order_id in state['orders']:
            self.by_order.pop(order_id, None)
        self._emit(signal_id, 'tracking_ended', reason=reason)

    def expire(self):
        now = time.monotonic_ns()
        while self.signals:
            signal_id, state = next(iter(self.signals.items()))
            if now - state['created_ns'] < self.ttl_seconds * 1e9:
                break
            self._remove(signal_id, 'ttl_expired')

    def begin(self, alert, *, ticker, side, fair_prob, size, price, receipt_book=None):
        self.expire()
        while len(self.signals) >= self.max_signals:
            self._remove(next(iter(self.signals)), 'capacity_evicted')
        signal_id = str(uuid.uuid4())
        bid, ask = self.books.get_best_bid_ask(ticker, side)
        context = deepcopy(alert)
        context.update(signal_id=signal_id, ticker=ticker, side=side,
                       run_id=self.run_id, clock_session_id=self.clock_session_id, mode=self.mode,
                       fair_probability=fair_prob, intended_quantity=size,
                       approved_entry_price_cents=price,
                       receipt_book=deepcopy(receipt_book),
                       decision_book={'bid': bid, 'ask': ask},
                       decision_completed=timestamp())
        at_sse_receipt = receipt_book and receipt_book.get('observation_basis') == 'sse_receipt'
        context['book_timeline_start'] = (
            'sse_receipt' if at_sse_receipt else 'handler_receipt' if receipt_book else 'decision'
        )
        state = {'context': context, 'created_ns': time.monotonic_ns(),
                 'orders': set(), 'milestones': {}, 'uncertain': False,
                 'milestone_events': {},
                 'telemetry_incomplete': False,
                 'book_updates': deque(maxlen=64),
                 'version': self._version(ticker)}
        self.signals[signal_id] = state
        self.contexts[signal_id] = deepcopy(context)
        while len(self.contexts) > self.max_signals:
            self.contexts.popitem(last=False)
            self.window_truncated = True
        self.by_ticker[ticker].add(signal_id)
        self._emit(signal_id, 'decision_completed', context=deepcopy(context))
        start_ns = ((alert.get('received') if at_sse_receipt else alert.get('handler_received'))
                    or {}).get('monotonic_ns')
        if receipt_book and receipt_book.get('ready'):
            self._evaluate(signal_id, receipt_book['bid'], receipt_book['ask'],
                           {'baseline': True, 'boundary': receipt_book['observed'],
                            'ask_depth': receipt_book.get('ask_depth'),
                            'bid_depth': receipt_book.get('bid_depth')})
        if start_ns and start_ns <= self.history_evicted_through_ns:
            self.invalidate(ticker, 'pre_decision_history_evicted')
        elif start_ns:
            for sample in self.book_history:
                if self._covers(sample, ticker) and sample['boundary']['monotonic_ns'] >= start_ns:
                    if sample.get('uncertain_reason'):
                        self.invalidate(ticker, sample['uncertain_reason'])
                        break
                    sample_bid, sample_ask = sample['quotes'][side]
                    self._evaluate(signal_id, sample_bid, sample_ask,
                                   {**sample['event'], 'bid_depth': sample['depths'][side],
                                    'ask_depth': sample['ask_depths'][side]})
        # Registration may already be past the target; record that explicitly.
        self._evaluate(signal_id, bid, ask, {'baseline': True,
                                           'boundary': context['decision_completed'],
                                           'ask_depth': ask_depth(self.books, ticker, side, ask)})
        return deepcopy(context)

    @observational
    def bind_order(self, context, client_order_id, *, quantity, price):
        self.expire()
        signal_id = (context or {}).get('signal_id')
        state = self.signals.get(signal_id)
        if state is None:
            return
        state['orders'].add(client_order_id)
        self.by_order[client_order_id] = signal_id
        self._emit(signal_id, 'order_queued', client_order_id=client_order_id,
                   approved_quantity=quantity, limit_price_cents=price)

    @observational
    def stage(self, client_order_id, stage, **details):
        self.expire()
        signal_id = self.by_order.get(client_order_id)
        if signal_id is not None:
            if stage == 'http_attempt_started' and signal_id in self.signals:
                # From here our own fills also reduce depth at the ask, so a
                # thinner ask can no longer be attributed to makers pulling size.
                self.signals[signal_id]['submitted'] = True
            return self._emit(signal_id, stage, client_order_id=client_order_id, **details)

    @observational
    def refresh(self, context, odds, fair_prob):
        signal_id = (context or {}).get('signal_id')
        if signal_id in self.signals:
            refreshed = alert_context(odds)
            self._emit(signal_id, 'signal_verified', verified_alert=refreshed,
                       verified_fair_probability=fair_prob)

    def invalidate(self, ticker=None, reason='stream_disconnected', *, venue=None):
        if ticker:
            ids = tuple(self.by_ticker.get(ticker, ()))
        else:
            ids = tuple(signal_id for signal_id, state in self.signals.items()
                        if venue is None or venue_of(state['context']['ticker']) == venue)
        for signal_id in ids:
            state = self.signals[signal_id]
            if not state['uncertain']:
                state['uncertain'] = True
                self._emit(signal_id, 'book_timeline_uncertain', reason=reason)

    @observational
    def on_disconnect(self):
        """Kalshi's stream ended: its books may have missed updates.

        Polymarket books are on their own connection; a Polymarket disconnect
        marks each of its books unready, which ``on_polymarket_book_update``
        records per ticker.
        """
        self._remember({'ticker': None, 'venue': 'kalshi', 'boundary': timestamp(),
                        'uncertain_reason': 'stream_disconnected'})
        self.invalidate(venue='kalshi')

    def _remember(self, sample):
        if len(self.book_history) == self.book_history.maxlen:
            self.history_evicted_through_ns = self.book_history[0]['boundary']['monotonic_ns']
        self.book_history.append(sample)

    def book_at(self, ticker, side, received):
        """Last accepted local book at SSE receipt, when history covers it."""
        received_ns = (received or {}).get('monotonic_ns')
        if received_ns is None or received_ns <= self.history_evicted_through_ns:
            return None
        for sample in reversed(self.book_history):
            if not self._covers(sample, ticker):
                continue
            if sample['boundary']['monotonic_ns'] > received_ns:
                continue
            if sample.get('uncertain_reason'):
                return None
            bid, ask = sample['quotes'][side]
            return {'bid': bid, 'ask': ask, 'ready': True,
                    'bid_depth': sample['depths'][side], 'ask_depth': sample['ask_depths'][side],
                    'observed': deepcopy(received),
                    'book_observed': deepcopy(sample['boundary']),
                    'observation_basis': 'sse_receipt',
                    'seq': sample['event'].get('seq'), 'sid': sample['event'].get('sid')}
        return None

    @observational
    def on_orderbook_update(self, update):
        self.expire()
        msg = update.get('msg') if isinstance(update.get('msg'), dict) else update
        ticker = msg.get('market_ticker') or msg.get('ticker')
        if not ticker or update.get('type') not in ('orderbook_snapshot', 'orderbook_delta'):
            return
        if not self.books.is_ready(ticker):
            self._mark_unready(ticker, 'book_unready_or_sequence_gap')
            return
        if not getattr(self.books, 'last_update_applied', False):
            return
        self._observe(ticker, {
            'boundary': timestamp(), 'seq': update.get('seq'), 'sid': update.get('sid'),
            'exchange_ts_ms': msg.get('ts_ms'), 'exchange_ts': msg.get('ts'),
            'sending_ts_ms': update.get('sending_ts_ms'),
            'message_type': update.get('type'),
        })

    @observational
    def on_polymarket_book_update(self, asset_id):
        """A Polymarket book changed (``PolymarketBooks.on_update``).

        Polymarket's market channel has no sequence numbers: a book is trusted
        from its snapshot until the connection drops, when every book is marked
        unready. Each applied snapshot or price change bumps the asset's version.
        https://docs.polymarket.com/market-data/realtime-data
        """
        self.expire()
        ticker = polymarket_ticker(asset_id)
        if not self.books.is_ready(ticker):
            self._mark_unready(ticker, 'book_unready_or_stream_disconnected')
            return
        reader = getattr(self.books, 'polymarket', None)
        exchange_ts = getattr(reader, 'exchange_ts_ms', None)
        self._observe(ticker, {
            'boundary': timestamp(), 'seq': None, 'sid': None,
            'exchange_ts_ms': exchange_ts(ticker) if callable(exchange_ts) else None,
            'exchange_ts': None, 'sending_ts_ms': None,
            'message_type': 'polymarket_book',
        })

    def _mark_unready(self, ticker, reason):
        self._remember({'ticker': ticker, 'boundary': timestamp(), 'uncertain_reason': reason})
        self.invalidate(ticker, reason)

    def _observe(self, ticker, event):
        """Record an accepted book update and evaluate the signals on ``ticker``."""
        version = self._version(ticker)
        # Only accepted updates produce observations, including before a
        # candidate is registered. Invalid deltas leave this version unchanged.
        if version <= self.last_book_versions.get(ticker, 0):
            return
        self.last_book_versions[ticker] = version
        self.last_book_versions.move_to_end(ticker)
        if len(self.last_book_versions) > self.book_history.maxlen:
            self.last_book_versions.popitem(last=False)
        ids = tuple(self.by_ticker.get(ticker, ()))
        quotes = {side: self.books.get_best_bid_ask(ticker, side) for side in ('yes', 'no')}
        ask_depths = {side: ask_depth(self.books, ticker, side, ask) for side, (_bid, ask) in quotes.items()}
        depths = {side: self.books.get_depth(ticker, side, bid) if bid is not None else 0
                  for side, (bid, _ask) in quotes.items()}
        self._remember({'ticker': ticker, 'version': version, 'boundary': event['boundary'], 'ask_depths': ask_depths,
                        'quotes': quotes, 'depths': depths, 'event': event})
        for signal_id in ids:
            state = self.signals[signal_id]
            if state['uncertain'] or version <= state['version']:
                continue
            state['version'] = version
            bid, ask = quotes[state['context']['side']]
            side = state['context']['side']
            self._evaluate(signal_id, bid, ask, {**event, 'bid_depth': depths[side],
                                                 'ask_depth': ask_depths[side]})

    @observational
    def on_trade(self, update):
        """Record the first public trade that takes our target ask before we do.

        https://docs.kalshi.com/websockets/public-trades
        A taker buying the signal's contract at or below the approved entry
        price consumed liquidity the order wanted: someone else acted on the
        same mispricing first. Like depth_pulled, observation stops once our
        order is sent, since our own fills would also print as trades.
        Measurement only; it never changes a trading decision.
        """
        if update.get('type') != 'trade':
            return
        msg = update.get('msg') if isinstance(update.get('msg'), dict) else update
        if msg.get('is_block_trade'):
            return
        try:
            quantity = float(msg['count_fp'])
            yes_price = float(msg['yes_price_dollars']) * 100
        except (KeyError, TypeError, ValueError):
            return
        self._competing_trade(msg.get('market_ticker'), msg.get('taker_outcome_side') or msg.get('taker_side'),
                              yes_price, quantity, trade_id=msg.get('trade_id'),
                              exchange_ts_ms=msg.get('ts_ms'), sending_ts_ms=update.get('sending_ts_ms'))

    @observational
    def on_polymarket_trade(self, message):
        """The same milestone from Polymarket's public ``last_trade_price`` events.

        https://docs.polymarket.com/market-data/realtime-data
        A ``PM-`` ticker's YES contract is the outcome token itself, so a taker
        BUY of the token at or below the approved price takes our target ask.
        A taker SELL buys the complement (NO) at 1 - price.
        """
        if message.get('event_type') != 'last_trade_price':
            return
        side = str(message.get('side') or '').upper()
        if side not in ('BUY', 'SELL') or not message.get('asset_id'):
            return
        try:
            quantity = float(message['size'])
            yes_price = float(message['price']) * 100
        except (KeyError, TypeError, ValueError):
            return
        self._competing_trade(polymarket_ticker(str(message['asset_id'])), 'yes' if side == 'BUY' else 'no',
                              yes_price, quantity, trade_id=message.get('transaction_hash'),
                              exchange_ts_ms=message.get('timestamp'), sending_ts_ms=None)

    def _competing_trade(self, ticker, taker_side, yes_price, quantity, *,
                         trade_id, exchange_ts_ms, sending_ts_ms):
        """First public trade taking a signal's contract at or below its approved price."""
        ids = tuple(self.by_ticker.get(ticker, ()))
        for signal_id in ids:
            state = self.signals[signal_id]
            context = state['context']
            if (state['uncertain'] or state.get('submitted') or taker_side != context['side']
                    or 'competing_trade' in state['milestones']):
                continue
            price = yes_price if context['side'] == 'yes' else 100 - yes_price
            if price > context['approved_entry_price_cents'] + 1e-9:
                continue
            observed = timestamp()
            state['milestones']['competing_trade'] = observed
            event = self._emit(signal_id, 'competing_trade', boundary=observed,
                               trade_id=trade_id, price_cents=round(price, 4),
                               quantity=quantity, exchange_ts_ms=exchange_ts_ms,
                               sending_ts_ms=sending_ts_ms)
            state['milestone_events']['competing_trade'] = deepcopy(event)

    def _evaluate(self, signal_id, bid, ask, book_event):
        state = self.signals[signal_id]
        context = state['context']
        if state['uncertain']:
            return
        if not self.books.is_ready(context['ticker']):
            self.invalidate(context['ticker'], 'baseline_book_unready')
            return
        if bid is None or ask is None or not 0 < bid < ask < 100:
            self.invalidate(context['ticker'], 'unusable_quote')
            return
        size, fair = context['intended_quantity'], context['fair_probability']
        spread = ask - bid
        state['book_updates'].append({'bid': bid, 'ask': ask, **deepcopy(book_event)})
        raw_edge = fair - ask / 100 - spread / 100
        exit_price = min(99, max(1, round((fair * 100) - spread)))
        fee_args = dict(edge=raw_edge, price=ask, size=size, side=context['side'],
                        exit_price=exit_price, ticker=context['ticker'])
        edge = self.fees.adjust_edge_for_fees(**fee_args)
        profit = self.fees.calculate_profit_after_fees(**fee_args)
        # Size pulled at an unchanged price: the original ask still stands but
        # offers fewer contracts than the order. Unknown depth never counts, and
        # once our order is sent our own fills would also thin the ask.
        offered = book_event.get('ask_depth')
        conditions = {
            'gap_closed': edge < self.min_edge or profit / size < self.min_profit,
            'converged': fair * 100 - (bid + ask) / 2 <= self.convergence_cents,
            'depth_pulled': (not state.get('submitted') and offered is not None
                             and ask == context['approved_entry_price_cents'] and offered < size),
        }
        for milestone, reached in conditions.items():
            if reached and milestone not in state['milestones']:
                observed = book_event.get('boundary') or timestamp()
                state['milestones'][milestone] = observed
                depth = (book_event['bid_depth'] if 'bid_depth' in book_event else
                         self.books.get_depth(context['ticker'], context['side'], bid))
                event = self._emit(signal_id, milestone, bid=bid, ask=ask,
                           edge_after_fees=edge, expected_profit_dollars=profit,
                           **{**book_event, 'boundary': observed, 'bid_depth': depth})
                state['milestone_events'][milestone] = deepcopy(event)

    def snapshot(self, signal_id):
        self.expire()
        return deepcopy(self.signals.get(signal_id))
