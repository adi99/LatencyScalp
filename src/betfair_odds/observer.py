"""Compare Betfair quote timing for orders admitted by the Pinnodds strategy."""

import asyncio
import time
from collections import OrderedDict, deque
from copy import copy

from src.betfair_odds.feed import LIVE_FEED
from src.utils.logger import get_logger

logger = get_logger(__name__)
WINDOW_NS = 2_000_000_000
SAMPLE_INTERVAL = .05
MAX_SAMPLE_GAP_NS = 200_000_000


class BetfairTimingObserver:
    def __init__(self, feed, verifier, book_at, recorder, *, quote_age_limit, book_age_limit, fee_calculator):
        self.feed, self.verifier = feed, verifier
        self.book_at, self.recorder = book_at, recorder
        self.quote_age_limit, self.book_age_limit = quote_age_limit, book_age_limit
        self.fee_calculator = fee_calculator
        self.receipts = OrderedDict()
        self.history = deque(maxlen=96)
        self.tasks = set()
        self.sampler = None

    def _snapshot(self, ns, wall):
        # The feed publishes copy-on-write boards and quote timestamp maps.
        # Pin those references and freeze the smaller, mutable clock state.
        feed = self.feed
        view = copy(feed)
        view._events = dict(feed._events)
        view._quote_times = dict(feed._quote_times)
        view._freshness = dict(feed._freshness)
        view._stale = dict(feed._stale)
        view._snapshotted = set(feed._snapshotted)
        view.clock = lambda: ns / 1e9
        view.wall_clock = lambda: wall
        view.candidate_window = None  # The live index can change after this snapshot.
        view.observation_revision = (
            id(view._events.get(LIVE_FEED)), view._connected, view._alive_at,
            LIVE_FEED in view._snapshotted, view._stale.get(LIVE_FEED), view._freshness.get(LIVE_FEED),
        )
        return view

    def observe_alert_receipt(self, wall, ns):
        self.receipts[ns] = self._snapshot(ns, wall)
        if len(self.receipts) > 128:
            self.receipts.popitem(last=False)

    def start(self):
        self.sampler = asyncio.create_task(self._sample())

    async def _sample(self):
        while True:
            ns = time.monotonic_ns()
            self.history.append((ns, self._snapshot(ns, time.time())))
            await asyncio.sleep(SAMPLE_INTERVAL)

    def submit(self, order_id, ticker, price, size, fair, event, role, compatible):
        ns = (event or {}).get('alert_received_monotonic_ns')
        # Eligible orders always get a result, including when telemetry
        # capacity, contract evidence or the original receipt is unavailable.
        data = {'client_order_id': order_id, 'ticker': ticker, 'limit_cents': price}
        receipt = self.receipts.get(ns)
        if len(self.tasks) >= 32 or receipt is None or not compatible:
            reason = ('incompatible_rules' if not compatible else
                      'observer_capacity' if len(self.tasks) >= 32 else 'receipt_unavailable')
            self._record(data, 'unknown', reason)
            return
        task = asyncio.create_task(self._observe_entry(data, ns, receipt, event, role, size, fair))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    def _quote(self, ticker, ns):
        book = self.book_at(ticker, 'yes', {'monotonic_ns': ns})
        if book and book.get('ready'):
            observed = (book.get('book_observed') or {}).get('monotonic_ns')
            if observed is not None and 0 <= ns - observed <= self.book_age_limit * 1e9:
                return book
        return None

    def _verify(self, view, event, role, data, bid, size, fair):
        # The historical view is immutable. A private verifier keeps the
        # matching bookkeeping off the event loop and out of live caches.
        verifier = copy(self.verifier)
        verifier.feed = view
        verifier._matches = {}
        result = verifier._verify(event, role=role, pinnacle_prob=fair,
                                  ask_cents=data['limit_cents'], bid_cents=bid,
                                  size=size, ticker=data['ticker'], fee_calculator=self.fee_calculator)
        if result.price_verified and (result.quote_age_seconds is None
                                      or result.quote_age_seconds > self.quote_age_limit):
            return False, 'stale_quote'
        return result.price_verified, result.reason

    async def _observe_entry(self, data, ns, receipt, event, role, size, fair):
        try:
            original = self._quote(data['ticker'], ns)
            bid = (original or {}).get('bid')
            if bid is None:
                self._record(data, 'unknown', 'kalshi_receipt_unavailable')
                return
            check = (event, role, data, bid, size, fair)
            usable, reason = await asyncio.to_thread(self._verify, receipt, *check)
            if usable:
                self._record(data, 'at_alert', reason, 0, original)
                return
            deadline = ns + WINDOW_NS
            cursor = ns
            continuous = True
            previous_revision = receipt.observation_revision
            while True:
                for sampled_at, view in list(self.history):
                    if not cursor < sampled_at <= deadline:
                        continue
                    continuous &= sampled_at - cursor <= MAX_SAMPLE_GAP_NS
                    cursor = sampled_at
                    # Without new prices or feed evidence, age can only increase.
                    if view.observation_revision == previous_revision:
                        continue
                    previous_revision = view.observation_revision
                    usable, reason = await asyncio.to_thread(self._verify, view, *check)
                    if usable:
                        if not continuous:
                            self._record(data, 'unknown', 'sample_gap')
                            return
                        quote = self._quote(data['ticker'], sampled_at)
                        self._record(data, 'later', reason, (sampled_at - ns) / 1e6, quote)
                        return
                if time.monotonic_ns() >= deadline:
                    if continuous and deadline - cursor <= MAX_SAMPLE_GAP_NS:
                        self._record(data, 'not_usable', reason)
                    else:
                        self._record(data, 'unknown', 'sample_gap')
                    return
                await asyncio.sleep(SAMPLE_INTERVAL)
        except asyncio.CancelledError:
            self._record(data, 'unknown', 'shutdown_interrupted')
            raise
        except Exception:
            logger.exception("Betfair entry timing observation failed")
            self._record(data, 'unknown', 'observer_error')

    def _record(self, data, result, reason, delay=None, quote=None):
        ask = (quote or {}).get('ask')
        payload = {
            **data, 'result': result, 'reason': reason, 'delay_ms': delay, 'kalshi_ask_cents': ask,
            'kalshi_price_available': None if quote is None else ask is not None and ask <= data['limit_cents'],
        }
        self.recorder.capture_nowait('betfair_entry_timing', source='betfair_observer', payload=payload,
                                     event_id=f"betfair_entry_timing:{data['client_order_id']}")

    async def stop(self):
        tasks = list(self.tasks)
        if self.sampler is not None:
            tasks.append(self.sampler)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
