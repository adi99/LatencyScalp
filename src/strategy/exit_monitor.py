"""Exit monitoring system for latency arbitrage positions.

Monitors open positions via WebSocket orderbook updates and exits when:
1. Kalshi price converges to Pinnacle fair value (profit target)
2. Price moves against us (stop loss)
3. Position held too long (timeout)
4. The live Pinnacle fair value leaves no upside over selling now (edge gone)
"""

import asyncio
import time
import logging
import math
from typing import Awaitable, Callable, Dict, Any, Optional, Tuple
from datetime import datetime, timezone

from ..utils.logger import get_logger

logger = get_logger(__name__)

# Risk-reducing exits never wait behind a resting maker exit: they cancel it
# and then sell at the bid.
URGENT_EXIT_REASONS = frozenset({
    "stop_loss", "timeout", "edge_gone", "operator_exit", "operator_emergency",
})
# Extra wait past the exchange-side expiry before the bot cancels a maker
# exit itself (e.g. if the expiry's terminal update was lost).
MAKER_EXIT_CANCEL_GRACE_SECONDS = 2.0
# A cancel that could not be requested is retried after this delay, doubling
# per failure up to the cap; persistent failures are escalated once.
MAKER_EXIT_CANCEL_RETRY_SECONDS = 1.0
MAKER_EXIT_CANCEL_RETRY_MAX_SECONDS = 8.0
MAKER_EXIT_CANCEL_ESCALATE_AFTER = 5


class ExitCondition:
    """Exit condition result."""
    
    def __init__(
        self, should_exit: bool, exit_price: Optional[int], reason: str,
        details: str = "", exit_size: Optional[int] = None, maker: bool = False,
        bid_depth: Optional[float] = None,
    ):
        self.should_exit = should_exit
        self.exit_price = exit_price
        self.reason = reason
        self.details = details
        self.exit_size = exit_size
        # Rest a post-only sell at exit_price instead of selling at the bid.
        self.maker = maker
        # Contracts the bid can absorb, when that is what limits the sale.
        self.bid_depth = bid_depth


class PositionExitMonitor:
    """
    Monitor open positions and execute exits when conditions are met.
    
    Uses WebSocket orderbook updates for real-time price monitoring.
    Wakes on orderbook updates, with periodic checks for timeouts and recovery.
    """

    # Past MAX_HOLD_TIME_SECONDS a position is kept only while Pinnacle's live
    # price still shows an edge over the bid, and never longer than this.
    # A real edge in CS2 took about 3 minutes to close; 60 s sold it first.
    EDGE_HOLD_MAX_SECONDS = 300.0
    # A Kalshi book that stays stale or unready this long shows no edge to hold
    # for. Shorter gaps (a resync, a feed hiccup) do not force a sale, which a
    # recovered book could not undo.
    BOOK_LOSS_GRACE_SECONDS = 5.0

    def __init__(
        self,
        position_manager,
        orderbook_manager,
        executor,
        config,
        orderbook_guard=None,
        market_index=None
    ):
        """
        Initialize exit monitor.
        
        Args:
            position_manager: PositionManager instance
            orderbook_manager: KalshiOrderbookManager instance
            executor: TradeExecutor instance
            config: Config class with exit parameters
        """
        self.position_manager = position_manager
        self.orderbook_manager = orderbook_manager
        self.executor = executor
        self.config = config
        self.orderbook_guard = orderbook_guard
        self.market_index = market_index
        
        # Monitoring state
        self.running = False
        self.monitor_task = None
        # One worker coalesces bursts without blocking the WebSocket reader or
        # racing periodic checks into duplicate sell orders.
        self._orderbook_changed = asyncio.Event()
        
        # Track Pinnacle target prices for each position
        # Format: {ticker: {'side': 'yes', 'target_price': 55, 'entry_time': datetime}}
        self.position_targets: Dict[str, Dict[str, Any]] = {}

        # Avoid sending duplicate sell orders while an exit order is awaiting
        # fills. The executor clears this if placement fails and marks closed
        # when the fill closes the position.
        # Format: {position_key: (client_order_id, timestamp)}
        self.pending_exit_orders: Dict[str, Tuple[str, float]] = {}
        # Pending exits that are resting maker orders: {position_key: client_order_id}
        self.maker_exit_orders: Dict[str, str] = {}
        # Failed cancel requests per maker exit: {client_order_id: (failures, retry_at)}
        self.maker_cancel_failures: Dict[str, Tuple[int, float]] = {}
        # Maker exits whose cancel was requested (logged once each).
        self.maker_cancel_requested: set = set()
        self._maker_cancel_tasks: Dict[str, asyncio.Task] = {}
        self.operator_exit_positions = set()
        # Monotonic time each position's book was first seen with no bid.
        self._empty_bid_since: Dict[str, float] = {}
        # Position key -> monotonic time its Kalshi book was first seen unusable.
        self._book_lost_since: Dict[str, float] = {}
        self.emergency_requested = False
        # (position_key, client_order_id) pairs already warned about.
        self._stale_pending_exit_warned: set = set()

        # Async (ticker, side) -> live fair probability of that contract, or
        # None when no fresh Pinnacle price is available.
        self.fair_value_provider: Optional[
            Callable[[str, str], Awaitable[Optional[float]]]
        ] = None

        # Statistics
        self.exits_executed = 0
        self.exits_by_reason = {
            'convergence': 0,
            'stop_loss': 0,
            'timeout': 0,
            'edge_gone': 0,
            'break_even': 0
        }

    def set_fair_value_provider(
        self, provider: Callable[[str, str], Awaitable[Optional[float]]]
    ) -> None:
        """Supply live Pinnacle fair values so targets follow the market."""
        self.fair_value_provider = provider

    def set_recent_fair_value_provider(
        self, provider: Callable[[str, str], Awaitable[Optional[float]]]
    ) -> None:
        """Supply the newest Pinnacle fair value, up to a few seconds old, for
        exit decisions when the verified one is unavailable. The verified
        provider needs a price at most ~1 s old, which live esports rarely has
        (boards 2+ s old). It never moves the stored target."""
        self.recent_fair_value_provider = provider

    async def _recent_fair(self, ticker: str, side: str) -> Optional[float]:
        """The recent (not verified) Pinnacle fair value in cents, or None."""
        provider = getattr(self, 'recent_fair_value_provider', None)
        if provider is None:
            return None
        try:
            fair_prob = await provider(ticker, side)
        except Exception:
            logger.warning("Could not read the recent fair value for %s %s", ticker, side, exc_info=True)
            return None
        valid = (isinstance(fair_prob, (int, float)) and not isinstance(fair_prob, bool)
                 and 0 < fair_prob < 1)
        return fair_prob * 100 if valid else None

    async def _refresh_target(
        self, ticker: str, side: str, target_info: Dict[str, Any]
    ) -> Optional[float]:
        """Move the target to the live fair value; return it in cents if fresh.

        Without a fresh value the last known target is kept, since it is still
        the latest Pinnacle price the bot has seen.
        """
        provider = self.fair_value_provider
        target_info['fair_value_status'] = 'unverified'
        if provider is None:
            return None
        try:
            fair_prob = await provider(ticker, side)
        except Exception:
            logger.warning(f"Could not refresh fair value for {ticker} {side}", exc_info=True)
            return None
        if (
            isinstance(fair_prob, bool) or not isinstance(fair_prob, (int, float))
            or not 0 < fair_prob < 1
        ):
            return None
        fair_cents = fair_prob * 100
        target_info['target_price'] = fair_cents
        target_info['fair_value_status'] = 'verified_price'
        evidence = target_info.get('price_evidence') or {}
        deadline = evidence.get('valid_until_monotonic')
        if evidence.get('verified') is True and type(deadline) in (int, float) and math.isfinite(deadline):
            target_info['verified_target'] = {
                'cents': fair_cents,
                'valid_until_monotonic': deadline,
            }
        return fair_cents

    @staticmethod
    def _position_key(ticker: str, side: str) -> str:
        """Return the side-specific key used for exit tracking."""
        return f"{ticker}:{side}"
    
    def register_position(
        self,
        ticker: str,
        side: str,
        entry_price: int,
        pinnacle_fair_price: int,
        client_order_id: str,
        entry_bid: Optional[int] = None,
        *,
        fill_price: Optional[float] = None,
        added_size: Optional[float] = None,
        position_size: Optional[float] = None,
    ):
        """
        Register a new position for exit monitoring.

        Args:
            ticker: Market ticker
            side: "yes" (NO positions are not monitored)
            entry_price: Entry price in cents (the position's average cost)
            pinnacle_fair_price: Pinnacle fair value in cents (target for convergence)
            client_order_id: Client order ID for tracking
            entry_bid: Same-contract bid at entry. Read from the live book
                when omitted; it is the stop-loss reference (see
                _stop_loss_reference).
            fill_price: Price of the fill being added, in cents.
            added_size: Contracts that fill added.
            position_size: Contracts held after that fill. With
                ``added_size`` it weights an added lot's stop reference.
        """
        if side != 'yes':
            return False
        position_key = self._position_key(ticker, side)
        existing = self.position_targets.get(position_key)
        if existing:
            # One aggregate position shares one stop until fully closed. An
            # added lot moves it toward that lot's own reference, weighted by
            # size, so contracts bought higher are not left with the first
            # lot's looser stop. The stop never loosens.
            old_reference = existing.setdefault('stop_reference', self._stop_loss_reference(
                existing['entry_price'], existing,
            ))
            existing['stop_reference'] = self._added_lot_stop_reference(
                old_reference, ticker, side,
                lot_price=fill_price if fill_price is not None else entry_price,
                lot_bid=entry_bid,
                added_size=added_size,
                position_size=position_size,
            )
            existing['entry_price'] = entry_price
            existing['target_price'] = pinnacle_fair_price
            existing.pop('verified_target', None)
            existing['client_order_id'] = client_order_id
            self._persist_exit_state(ticker, side, stop_reference=existing['stop_reference'])
            return
        if entry_bid is None:
            entry_bid = self._current_bid(ticker, side)
        self.position_targets[position_key] = {
            'ticker': ticker,
            'side': side,
            'entry_price': entry_price,
            'entry_bid': entry_bid,
            'target_price': pinnacle_fair_price,
            'entry_time': datetime.now(timezone.utc),
            'client_order_id': client_order_id
        }
        self._persist_exit_state(
            ticker, side,
            stop_reference=self._stop_loss_reference(entry_price, self.position_targets[position_key]),
        )

        logger.info(
            f"Registered position for exit monitoring: {ticker} {side} "
            f"entry={entry_price}¢ entry_bid={entry_bid}¢ target={pinnacle_fair_price}¢"
        )

    def _persist_exit_state(self, ticker: str, side: str, **fields: Any) -> None:
        """Record exit state on the open position so restarts keep it.

        The position manager saves it with the position, so a restart
        restores the stop this position was actually using and does not
        retry a maker exit that was already tried.
        """
        setter = getattr(self.position_manager, "set_exit_state", None)
        if setter is None:
            return
        try:
            setter(ticker, side, **fields)
        except Exception:
            logger.warning(f"Could not record exit state for {ticker} {side}", exc_info=True)

    def _current_bid(self, ticker: str, side: str) -> Optional[int]:
        """Return a valid same-contract bid from the live book, if any."""
        try:
            bid, _ask = self.orderbook_manager.get_best_bid_ask(ticker, side)
        except Exception:
            return None
        if isinstance(bid, bool) or not isinstance(bid, (int, float)) or not 0 < bid < 100:
            return None
        return bid

    @staticmethod
    def _stop_loss_reference(entry_price: float, target_info: Dict[str, Any]) -> float:
        """Price the stop-loss measures adverse movement from.

        Entries buy at the ask and exits sell at the bid, so the bid is below
        the entry price by the spread the moment a position opens. Measuring
        the stop from the entry price would count that spread as a loss and
        stop out any entry whose spread reaches MAX_LOSS_CENTS immediately.
        The stop therefore measures how far the bid has fallen since entry.
        Without a recorded entry bid (e.g. positions restored from the
        exchange) it conservatively falls back to the entry price.
        """
        if 'stop_reference' in target_info:
            return target_info['stop_reference']
        entry_bid = target_info.get('entry_bid')
        if entry_bid is None:
            return entry_price
        return min(entry_price, entry_bid)

    def _added_lot_stop_reference(
        self, old_reference: float, ticker: str, side: str, *,
        lot_price: float, lot_bid: Optional[int],
        added_size: Optional[float], position_size: Optional[float],
    ) -> float:
        """Stop reference after adding a lot to an open position.

        The new lot is measured like a first entry: from the lower of its
        fill price and the bid. The combined reference is the size-weighted
        average of the old and new references, never below the old one, so
        averaging up tightens the stop and averaging down keeps it. When the
        sizes are unknown the tighter of the two references is used.
        """
        if lot_bid is None:
            lot_bid = self._current_bid(ticker, side)
        lot_reference = lot_price if lot_bid is None else min(lot_price, lot_bid)
        valid_sizes = all(
            isinstance(value, (int, float)) and not isinstance(value, bool)
            and math.isfinite(value)
            for value in (added_size, position_size)
        ) and 0 < added_size <= position_size
        if valid_sizes:
            held_before = position_size - added_size
            combined = (old_reference * held_before + lot_reference * added_size) / position_size
        else:
            combined = lot_reference
        return max(old_reference, combined)

    def register_reconciled_position(self, position: Dict[str, Any]) -> bool:
        """
        Register an exchange-restored position for monitoring after restart.

        Exchange portfolio snapshots do not preserve the original Pinnacle fair
        target, so fall back to entry price when no stored target is available.
        That keeps stop-loss, timeout, and profit-taking checks active instead
        of leaving the position unmanaged. A saved stop reference and maker
        attempt are restored, so the stop does not change across a restart.
        """
        ticker = position.get('ticker')
        side = position.get('side')
        entry_price = position.get('entry_price')
        size = position.get('size', 0)

        if not ticker or side != "yes" or not entry_price or size <= 0:
            logger.warning(f"Cannot register invalid reconciled position: {position}")
            return False

        # Cost-weighted entry averages can be fractional cents. Do not round
        # either the restored basis or its fallback profit target to a tick.
        entry_price = float(entry_price)
        target_price = float(position.get('pinnacle_target_price') or entry_price)
        entry_time = position.get('entry_time')
        if not isinstance(entry_time, datetime):
            entry_time = datetime.now(timezone.utc)

        position_key = self._position_key(ticker, side)
        self.position_targets[position_key] = {
            'ticker': ticker,
            'side': side,
            'entry_price': entry_price,
            'target_price': target_price,
            'entry_time': entry_time,
            'client_order_id': position.get('client_order_id'),
            'reconciled_from_exchange': True
        }
        stop_reference = position.get('stop_reference')
        if (
            not isinstance(stop_reference, bool) and isinstance(stop_reference, (int, float))
            and math.isfinite(stop_reference) and 0 < stop_reference < 100
        ):
            self.position_targets[position_key]['stop_reference'] = float(stop_reference)
        if position.get('maker_exit_attempted') is True:
            self.position_targets[position_key]['maker_exit_attempted'] = True
        if position.get('urgent_exit'):
            self.position_targets[position_key]['urgent_exit'] = dict(position['urgent_exit'])

        logger.info(
            f"Registered reconciled position for exit monitoring: {ticker} {side} "
            f"size={size} entry={entry_price}c target={target_price}c"
        )
        return True

    def register_reconciled_pending_exit(self, order: Dict[str, Any]) -> bool:
        """Restore pending-exit tracking for an exchange-open sell order."""
        if order.get('action') != "sell":
            return False

        ticker = order.get('ticker')
        side = order.get('side')
        client_order_id = order.get('client_order_id')
        if not ticker or side != "yes" or not client_order_id:
            logger.warning(f"Cannot register invalid reconciled exit order: {order}")
            return False

        self.pending_exit_orders[self._position_key(ticker, side)] = (
            client_order_id,
            time.time()
        )
        logger.info(
            f"Restored pending exit order for {ticker} {side} "
            f"(client_order_id={client_order_id})"
        )
        return True

    def register_reconciled_state(
        self,
        positions: list[Dict[str, Any]],
        pending_orders: Optional[list[Dict[str, Any]]] = None
    ) -> Dict[str, int]:
        """Register restored positions and open exit orders after startup reconciliation."""
        registered_positions = sum(
            1 for position in positions
            if self.register_reconciled_position(position)
        )
        registered_exits = sum(
            1 for order in (pending_orders or [])
            if self.register_reconciled_pending_exit(order)
        )
        return {
            'positions': registered_positions,
            'pending_exits': registered_exits,
        }

    def unregister_position(self, ticker: str, side: Optional[str] = None):
        """Remove position from monitoring."""
        if side:
            keys = [self._position_key(ticker, side)]
        else:
            keys = [
                key for key, target in self.position_targets.items()
                if target.get('ticker') == ticker
            ]

        for key in keys:
            self.position_targets.pop(key, None)
            pending = self.pending_exit_orders.pop(key, None)
            if pending:
                self._forget_maker_cancel(pending[0] if isinstance(pending, tuple) else pending)
            self.maker_exit_orders.pop(key, None)
            self.operator_exit_positions.discard(key)
            self._empty_bid_since.pop(key, None)
            self._book_lost_since.pop(key, None)
        logger.debug(f"Unregistered position: {ticker}")

    def clear_pending_exit(
        self,
        ticker: str,
        client_order_id: Optional[str] = None,
        side: Optional[str] = None
    ):
        """Allow a position to be monitored again if an exit order failed."""
        keys = (
            [self._position_key(ticker, side)]
            if side
            else [
                key for key, target in self.position_targets.items()
                if target.get('ticker') == ticker
            ]
        )

        for key in keys:
            existing = self.pending_exit_orders.get(key)
            if existing:
                existing_order_id = existing[0] if isinstance(existing, tuple) else existing
                if client_order_id is None or existing_order_id == client_order_id:
                    self.pending_exit_orders.pop(key, None)
                    self._forget_maker_cancel(existing_order_id)
                    makers = self.maker_exit_orders
                    if makers.pop(key, None) == existing_order_id:
                        # Expected after an expired or cancelled maker exit.
                        logger.info(f"Maker exit for {ticker} ended; immediate exits resume")
                    else:
                        logger.warning(f"Cleared pending exit for {ticker}; exit order failed before fill")

    def _release_orphaned_pending_exit(self, position_key: str, pending: Any) -> bool:
        """Release a stale pending exit that no executor or reservation tracks.

        Normally the executor clears a pending exit on fill, rejection or
        cancellation. If that notification is lost, the block would stop
        every later stop-loss and timeout check on the position. An order
        still known anywhere is left alone: reconciliation owns it, and
        clearing it could double-sell.
        """
        client_order_id, created_at = pending if isinstance(pending, tuple) else (pending, None)
        stale_after = getattr(self.config, "PENDING_EXIT_STALE_SECONDS", 15.0)
        if created_at is None or time.time() - created_at < stale_after:
            return False
        registries = [
            registry for registry in (
                getattr(self.executor, "pending_client_order_ids", None),
                getattr(self.executor, "trade_metadata", None),
                getattr(self.position_manager, "pending_orders", None),
            )
            if isinstance(registry, dict)
        ]
        if not registries:
            return False  # Cannot prove the order is gone.
        if any(client_order_id in registry for registry in registries):
            warned = self._stale_pending_exit_warned
            if (position_key, client_order_id) not in warned:
                warned.add((position_key, client_order_id))
                logger.warning(
                    "Exit %s for %s pending %.0fs; awaiting reconciliation",
                    client_order_id, position_key, time.time() - created_at,
                )
            return False
        self.pending_exit_orders.pop(position_key, None)
        self._forget_maker_cancel(client_order_id)
        logger.error(
            "Released orphaned pending exit %s for %s after %.0fs; no component "
            "tracks it, resuming exit checks",
            client_order_id, position_key, time.time() - created_at,
        )
        return True

    def mark_position_closed(self, ticker: str, reason: str, side: Optional[str] = None):
        """Mark a position as closed after the executor receives a sell fill."""
        self.exits_executed += 1
        self.exits_by_reason[reason] = self.exits_by_reason.get(reason, 0) + 1
        self.unregister_position(ticker, side=side)
        logger.info(f"Position closed by fill and removed from exit monitoring: {ticker}")
    
    def on_orderbook_update(self, update: Dict[str, Any]) -> None:
        """Wake after the local book has applied a Kalshi snapshot or delta.

        https://docs.kalshi.com/websockets/orderbook-updates
        The callback only signals work; all validation and HTTP stay off the
        synchronous WebSocket dispatch path.
        """
        if not self.running:
            return
        msg = update.get('msg') if isinstance(update.get('msg'), dict) else update
        ticker = msg.get('market_ticker') or msg.get('ticker')
        if ticker and self._position_key(ticker, 'yes') in self.position_targets:
            self._orderbook_changed.set()

    async def _wait_for_next_check(self) -> None:
        try:
            await asyncio.wait_for(
                self._orderbook_changed.wait(),
                timeout=self.config.EXIT_MONITOR_INTERVAL,
            )
        except asyncio.TimeoutError:
            pass

    async def start(self):
        """Start the exit monitoring loop."""
        if self.running:
            logger.warning("Exit monitor already running")
            return
        
        self.running = True
        self.monitor_task = asyncio.create_task(self._monitoring_loop())
        logger.info(
            f"Started exit monitor (interval: {self.config.EXIT_MONITOR_INTERVAL}s, "
            f"convergence threshold: {self.config.CONVERGENCE_THRESHOLD_CENTS}¢)"
        )
    
    async def stop(self):
        """Stop the exit monitoring loop."""
        logger.info("Stopping exit monitor...")
        self.running = False
        
        if self.monitor_task:
            self.monitor_task.cancel()
            try:
                await self.monitor_task
            except asyncio.CancelledError:
                pass
        tasks = list(self._maker_cancel_tasks.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._maker_cancel_tasks.clear()
        
        logger.info(
            f"Exit monitor stopped. Total exits: {self.exits_executed} "
            f"(convergence: {self.exits_by_reason['convergence']}, "
            f"stop_loss: {self.exits_by_reason['stop_loss']}, "
            f"timeout: {self.exits_by_reason['timeout']}, "
            f"edge_gone: {self.exits_by_reason['edge_gone']}, "
            f"break_even: {self.exits_by_reason['break_even']})"
        )
    
    async def _monitoring_loop(self):
        """
        Serialize event-driven checks and periodic timeout/recovery checks.
        """
        logger.info("Exit monitoring loop started")
        
        while self.running:
            try:
                # Clear before checking: updates arriving during an awaited
                # evaluation/submission remain set for an immediate next pass.
                self._orderbook_changed.clear()
                # Get all open positions
                positions = await self.position_manager.get_all_positions()
                
                if not positions:
                    # No positions to monitor
                    await self._wait_for_next_check()
                    continue
                
                # Check each position for exit conditions
                self._dashboard_exit_checks = {k: v for k, v in getattr(self, '_dashboard_exit_checks', {}).items() if k in self.position_targets}
                for position in positions:
                    ticker = position['ticker']
                    position_key = self._position_key(ticker, position['side'])
                    
                    # Skip if not registered for monitoring
                    if position_key not in self.position_targets:
                        # Only log if debug is enabled (hot path optimization)
                        if logger.isEnabledFor(logging.DEBUG):
                            logger.debug(f"Position {ticker} not registered for exit monitoring")
                        continue

                    # Age is not evidence that an order cannot still fill.
                    # Reconciliation/explicit cleanup owns releasing this block,
                    # including terminal orders whose fills are not accounted yet.
                    # Only an old exit that nothing tracks any more is released.
                    pending = self.pending_exit_orders.get(position_key)
                    if pending and self._release_orphaned_pending_exit(position_key, pending):
                        pending = None
                    if pending:
                        if self._is_maker_exit(position_key, pending):
                            # A resting maker exit must not suspend the stop.
                            try:
                                await self._supervise_maker_exit(position, position_key, pending)
                            except asyncio.CancelledError:
                                raise
                            except Exception as e:
                                logger.error(
                                    f"Maker exit supervision failed for {position_key}: {e}", exc_info=True,
                                )
                        elif logger.isEnabledFor(logging.DEBUG):
                            logger.debug(f"Position {ticker} has pending exit order")
                        if not self._is_maker_exit(position_key, pending):
                            # Pending/uncertain orders must not hide a newly
                            # breached stop. Latch it without sending a second sell.
                            try:
                                await self._check_exit_conditions(position, urgent_only=True)
                                if position.get('urgent_exit'):
                                    self._record_urgent_check(position, ExitCondition(False, None,
                                        'exit_order_pending', 'Waiting for the pending exit to reconcile'))
                            except Exception:
                                logger.exception('Urgent-exit check failed while order pending for %s', position_key)
                        continue
                    
                    # A failure on one position must not stop the stop-loss
                    # and timeout checks of every other position.
                    try:
                        exit_condition = await self._check_exit_conditions(position)
                        self._dashboard_exit_checks[position_key] = {'reason': exit_condition.reason, 'observed_at': time.time()}

                        if exit_condition.should_exit:
                            await self._execute_exit(position, exit_condition)
                        elif exit_condition.reason in ("exit_liquidity_unavailable", "exit_liquidity_empty"):
                            logger.warning(
                                "Urgent exit deferred for %s %s (%s): %s",
                                ticker, position['side'], exit_condition.reason, exit_condition.details,
                            )
                    except asyncio.CancelledError:
                        raise
                    except Exception as e:
                        logger.error(
                            f"Exit check failed for {position_key}: {e}", exc_info=True,
                        )
                
                await self._wait_for_next_check()
            
            except asyncio.CancelledError:
                logger.info("Exit monitoring loop cancelled")
                break
            except Exception as e:
                logger.error(f"Error in exit monitoring loop: {e}", exc_info=True)
                await asyncio.sleep(1.0)  # Back off on error
    
    def _forget_maker_cancel(self, client_order_id: Any) -> None:
        self.maker_cancel_failures.pop(client_order_id, None)
        self.maker_cancel_requested.discard(client_order_id)

    def _is_maker_exit(self, position_key: str, pending: Any) -> bool:
        client_order_id = pending[0] if isinstance(pending, tuple) else pending
        return self.maker_exit_orders.get(position_key) == client_order_id

    async def _supervise_maker_exit(
        self, position: Dict[str, Any], position_key: str, pending: Any,
    ) -> None:
        """Cancel a resting maker exit once an urgent exit applies, the bid
        falls, or it is overdue.

        A maker exit gives up an immediate sale at the bid in the hope of a
        better price. Once the bid drops below where it stood when the order
        was placed, waiting is already costing money, so the order is
        cancelled at once rather than left to its timeout. Cancellation only
        clears the way: the terminal update releases the pending exit, and the
        next pass sells at the bid (or holds, if the sale no longer pays and
        no urgent exit applies).
        """
        client_order_id, created_at = pending if isinstance(pending, tuple) else (pending, None)
        condition = await self._check_exit_conditions(position)
        urgent = bool(position.get('urgent_exit')) or (condition.should_exit and condition.reason in URGENT_EXIT_REASONS)
        overdue = created_at is not None and time.time() - created_at > (
            getattr(self.config, "MAKER_EXIT_TIMEOUT_SECONDS", 5) + MAKER_EXIT_CANCEL_GRACE_SECONDS
        )
        bid_fell = self._maker_exit_bid_fell(position, position_key)
        if not (urgent or overdue or bid_fell):
            return
        cancel = getattr(self.executor, "cancel_resting_order", None)
        if cancel is None:
            return
        if client_order_id in self._maker_cancel_tasks:
            return
        if (client_order_id in self.maker_cancel_requested
                or time.time() < self.maker_cancel_failures.get(client_order_id, (0, 0))[1]):
            return
        reason = condition.reason if urgent else bid_fell or "past expiry"
        self._maker_cancel_tasks[client_order_id] = asyncio.create_task(
            self._cancel_maker_exit(client_order_id, position_key, reason, cancel))
        # Start the request promptly, without awaiting its network completion.
        await asyncio.sleep(0)

    async def _cancel_maker_exit(self, client_order_id, position_key, reason, cancel):
        """One cancellation per order; network waits never block other stops."""
        try:
            await self._request_maker_cancel(client_order_id, position_key, reason, cancel)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Maker cancellation failed for %s", client_order_id)
        finally:
            self._maker_cancel_tasks.pop(client_order_id, None)
            self._orderbook_changed.set()

    async def _request_maker_cancel(self, client_order_id, position_key, reason, cancel):
        failures = self.maker_cancel_failures
        requested = self.maker_cancel_requested
        failed, retry_at = failures.get(client_order_id, (0, 0.0))
        if time.time() < retry_at:
            return
        try:
            accepted = await cancel(client_order_id)
        except Exception:
            logger.exception("Cancel request failed for %s", client_order_id)
            accepted = False
        if accepted:
            failures.pop(client_order_id, None)
            if client_order_id not in requested:
                requested.add(client_order_id)
                logger.info(
                    "Cancelling maker exit %s for %s: %s", client_order_id, position_key,
                    reason,
                )
            return
        failed += 1
        delay = min(
            MAKER_EXIT_CANCEL_RETRY_SECONDS * 2 ** (failed - 1), MAKER_EXIT_CANCEL_RETRY_MAX_SECONDS,
        )
        failures[client_order_id] = (failed, time.time() + delay)
        if failed == MAKER_EXIT_CANCEL_ESCALATE_AFTER:
            logger.error(
                "Maker exit %s for %s could not be cancelled after %d attempts (%s); "
                "retrying every %.0fs until it ends or reconciliation resolves it",
                client_order_id, position_key, failed,
                reason,
                MAKER_EXIT_CANCEL_RETRY_MAX_SECONDS,
            )
        else:
            logger.warning(
                "Cancel of maker exit %s for %s not requested (attempt %d); retrying in %.0fs",
                client_order_id, position_key, failed, delay,
            )

    def _maker_exit_bid_fell(self, position: Dict[str, Any], position_key: str) -> Optional[str]:
        """Describe a bid below the one a resting maker exit was placed at, else None.

        Only a fresh, executable bid counts: a stale or one-sided book is left
        to the urgent exits, which already handle it.
        """
        target_info = self.position_targets.get(position_key) or {}
        placed_bid = target_info.get('maker_exit_bid')
        if placed_bid is None:
            return None
        validation = self._validate_emergency_exit_orderbook(position)
        if not validation.ok or validation.best_bid >= placed_bid:
            return None
        return f"bid fell from {placed_bid}¢ to {validation.best_bid}¢"

    def _maker_exit(
        self, target_info: Dict[str, Any], bid: int, ask: Optional[int],
        reason: str, details: str,
    ) -> Optional[ExitCondition]:
        """Post-only sell at the ask (one tick inside when the spread allows).

        Tried once per position; after it expires or is cancelled, later
        profit-taking exits sell at the bid. A price above the bid always
        nets more than selling into it, so the taker-based profit check that
        admitted the exit still holds.
        """
        price = self._maker_exit_price(target_info, bid, ask)
        if price is None:
            return None
        return ExitCondition(
            True, price, reason,
            f"{details}; resting post-only sell at {price}¢ (bid={bid}¢ ask={ask}¢)",
            maker=True,
        )

    def _maker_exit_price(
        self, target_info: Dict[str, Any], bid: int, ask: Optional[int],
    ) -> Optional[int]:
        """Price of a maker exit, or None when the next profit exit is a taker sale."""
        enabled = getattr(self.config, "MAKER_EXITS_ENABLED", False)
        if not enabled or ask is None:
            return None
        if target_info.get('maker_exit_attempted'):
            return None
        return ask - 1 if ask - 1 > bid else ask

    def _profit_exit(
        self, position: Dict[str, Any], target_info: Dict[str, Any],
        bid: int, ask: Optional[int], reason: str,
        describe: Callable[[float], str], *, include_entry_fee: bool,
    ) -> Optional[ExitCondition]:
        """A convergence or break-even sale, or None when it does not pay.

        A maker sale rests at the ask for the whole position. A taker sale
        sells only what the bid holds; the rest stays monitored and exits on a
        later check. Either way the profit is judged at the bid on the
        contracts sold, so it must clear MIN_NET_PROFIT_DOLLARS by itself.
        """
        held = position['size']
        maker = self._maker_exit_price(target_info, bid, ask) is not None
        if maker:
            size = held
        else:
            try:
                size = self._bid_depth_size(position, bid)
            except Exception:
                logger.warning(f"{position['ticker']}: bid depth unavailable for {reason} exit", exc_info=True)
                return None
            if size <= 0:
                return None
        net_profit = self._calculate_net_profit(
            position['entry_price'], bid, size, position['side'], is_maker=False,
            ticker=position['ticker'], include_entry_fee=include_entry_fee,
        )
        if net_profit < self.config.MIN_NET_PROFIT_DOLLARS:
            logger.debug(
                f"{position['ticker']}: {reason} profit ${net_profit:.2f} on {size} contracts "
                f"< minimum ${self.config.MIN_NET_PROFIT_DOLLARS}"
            )
            return None
        details = describe(net_profit)
        if maker:
            return self._maker_exit(target_info, bid, ask, reason, details)
        if size < held:
            return ExitCondition(
                True, bid, reason,
                f"{details}; selling {size}/{held} contracts the bid holds",
                exit_size=size, bid_depth=size,
            )
        return ExitCondition(True, bid, reason, details)

    async def _require_exit(self, position, reason, size, timeout_seconds=None):
        """Latch intent before looking for liquidity; a recovered bid cannot undo it."""
        if timeout_seconds is None:
            timeout_seconds = self.config.MAX_HOLD_TIME_SECONDS
        from .urgent_exit import requirement
        # Use the production executor's serialized durable write. Simple test
        # doubles can still exercise the monitor without a ledger.
        persist = getattr(type(self.executor), 'persist_exit_requirement', None)
        if persist is not None:
            state = await persist(self.executor, position['ticker'], position['side'], reason, size,
                                  timeout_seconds=timeout_seconds)
        else:
            state = requirement(position.get('urgent_exit'), reason, size, position['size'])
            self._persist_exit_state(position['ticker'], position['side'], urgent_exit=state)
        position['urgent_exit'] = state
        target = self.position_targets.get(self._position_key(position['ticker'], position['side']))
        if target is not None:
            target['urgent_exit'] = state
        return state

    def _record_urgent_check(self, position, condition):
        key = self._position_key(position['ticker'], position['side'])
        target = self.position_targets.get(key)
        if target is None:
            return condition
        if not condition.should_exit:
            target.setdefault('blocked_since', time.time())
            target['blocked_reason'] = condition.details or condition.reason
        return condition

    async def _check_exit_conditions(self, position: Dict[str, Any], *, urgent_only: bool = False) -> ExitCondition:
        """
        Check if position should be exited.
        
        Exit Triggers (in priority order):
        0. OPERATOR: Individual or emergency exit requested from the control plane
        1. STOP LOSS: Bid fell MAX_LOSS_CENTS below the entry bid (no minimum hold)
        2. TIMEOUT: Lots held MAX_HOLD_TIME_SECONDS, unless Pinnacle's live price
           still shows an edge over the bid; never past EDGE_HOLD_MAX_SECONDS
        3. CONVERGENCE: Fresh, sufficiently deep book whose mid is near the Pinnacle target
        4. BREAK EVEN: Small profit after both fees, after the minimum hold,
           when Pinnacle shows no more edge or its price is unavailable
        5. EDGE GONE: Live Pinnacle fair value leaves no upside over the bid;
           evaluated before convergence but yields to convergence and break even
        
        Args:
            position: Position dictionary from PositionManager
            
        Returns:
            ExitCondition with decision and details
        """
        ticker = position['ticker']
        side = position['side']
        if side != 'yes':
            return ExitCondition(False, None, 'yes_only_orders', 'NO position exits are disabled')
        entry_price = position['entry_price']
        entry_time = position['entry_time']
        size = position['size']
        
        # Get target info
        target_info = self.position_targets.get(self._position_key(ticker, side))
        if not target_info:
            return ExitCondition(False, None, "no_target", "Position not registered")

        individual_exit = self._position_key(ticker, side) in self.operator_exit_positions
        emergency = bool(self.emergency_requested) or individual_exit
        live_fair = None
        target_price = target_info['target_price']
        
        # Calculate hold time in UTC so daylight-saving changes cannot make it
        # jump. The limit applies per entry lot, so contracts added later get
        # their full hold window.
        now = datetime.now(timezone.utc)
        hold_time = (now - entry_time).total_seconds()
        expired_size = self._expired_size(position, now)
        hold_limit = self.config.MAX_HOLD_TIME_SECONDS
        if expired_size > 0 and not emergency and not position.get('urgent_exit'):
            # Past the hold time, a lot is kept only while the edge it was
            # bought for is still there, and never past the hard limit.
            cap = self._edge_hold_limit()
            capped = self._expired_size(position, now, cap)
            if capped < expired_size and await self._edge_still_open(ticker, side, target_info):
                expired_size, hold_limit = capped, cap
        timed_out = expired_size > 0

        state = position.get('urgent_exit') or {}
        breach = self._stop_breach_without_executable_bid(position, entry_price, target_info)
        reason = state.get('reason')
        if emergency:
            reason = 'operator_exit' if individual_exit else 'operator_emergency'
        elif breach and (not timed_out or self._current_bid(ticker, side) is not None):
            reason = 'stop_loss'
        elif timed_out:
            reason = 'timeout'
        elif breach:
            reason = 'stop_loss'
        if reason and reason != state.get('reason'):
            # The exit's later "Persistent ..." lines no longer say what started it.
            trigger = breach if reason == 'stop_loss' else (
                f"{expired_size} contracts held past {hold_limit:.0f}s" if reason == 'timeout' else reason)
            logger.warning("%s %s: %s exit triggered: %s (entry=%s¢, size=%s)",
                           ticker, side, reason, trigger, entry_price, size)
        if reason:
            required = size if reason in ('stop_loss', 'operator_exit', 'operator_emergency') else (
                expired_size if timed_out else state.get('remaining', 0))
            try:
                state = await self._require_exit(position, reason, required,
                                                 hold_limit if reason == 'timeout' else None)
                if not state:
                    return ExitCondition(False, None, 'position_closed', 'Required quantity has already closed')
            except Exception:
                logger.exception('Could not persist urgent exit for %s; retaining entry block and retrying', ticker)
                return self._record_urgent_check(position, ExitCondition(
                    False, None, 'exit_state_persistence_failed', 'Urgent exit intent could not be committed'))
        if urgent_only and not state:
            return ExitCondition(False, None, 'exit_order_pending', 'No urgent exit trigger while order is pending')

        validation = self._validate_emergency_exit_orderbook(position)
        stale_price_fallback = False
        current_bid = None
        current_ask = None
        if validation.ok:
            current_bid = validation.best_bid
            current_ask = validation.best_ask
        elif self._can_use_stale_price_for_forced_exit(validation):
            current_bid = self._last_known_exit_bid(ticker, side)
            stale_price_fallback = current_bid is not None
        if state:
            if current_bid is None:
                condition = ExitCondition(False, None, 'exit_liquidity_unavailable',
                    f"{state['reason']}: {breach + '; ' if breach else ''}no executable structured bid "
                    f"({validation.reason}); retaining monitoring and pending exits")
            else:
                condition = self._emergency_exit_at_bid(position, current_bid, state['reason'],
                    f"Persistent {state['reason']} exit; {state['remaining']} contracts still required",
                    max_size=state['remaining'])
            return self._record_urgent_check(position, condition)
        if current_bid is None:
            return ExitCondition(False, None, "fresh_orderbook_failed", validation.reason)
        
        # IMPORTANT: This bot is LONG-ONLY (latency arbitrage strategy)
        # - Entry: Always BUY (action="buy") at ASK price
        # - Exit: Always SELL (action="sell") at BID price
        # We do NOT support short positions (selling first, buying back later)
        #
        # For exits, we sell at the BID price (we're taking liquidity)
        # The orderbook manager returns bid/ask in the selected contract's price
        # space, so YES exits use YES bid and NO exits use NO bid.
        current_price = current_bid
        
        # Calculate price movement (LONG positions only)
        # Both YES and NO: profit when our contract price increases
        # YES position: bought YES contracts, profit if YES price goes up
        # NO position: bought NO contracts, profit if NO price goes up (YES price goes down)
        price_change = current_price - entry_price
        
        # Convergence is judged on the market's mid price. A fully repriced
        # market keeps a spread, so its bid sits below fair value and would
        # rarely come within the threshold of the target on its own. The test
        # is one-sided: a market that has moved past the target has converged.
        market_price = (
            (current_bid + current_ask) / 2 if current_ask is not None else current_bid
        )
        distance_from_target = target_price - market_price

        # Stop/timeout/operator exits never wait for pricing or rule evidence.
        live_fair = await self._refresh_target(ticker, side, target_info)
        target_price = target_info['target_price']
        if live_fair is None:
            # Judged on for this check only; the stored target stays verified.
            live_fair = await self._recent_fair(ticker, side)
            if live_fair is not None:
                target_price = live_fair
        distance_from_target = target_price - market_price

        # EDGE GONE: the trade was entered expecting Kalshi to reprice toward
        # Pinnacle, after which the bid would sit at fair value minus the
        # spread (the entry edge model; see _upside). Once the live fair value leaves no
        # more upside than selling at the current bid, holding only carries
        # risk, whether Pinnacle reversed or Kalshi has already caught up.
        # It is risk-reducing, so it skips the minimum hold and the full-size
        # depth guard, but it yields to a convergence or break-even exit.
        edge_gone = None
        edge_open = False
        if live_fair is not None and not stale_price_fallback and current_ask is not None:
            upside = self._upside(live_fair, current_bid, current_ask)
            edge_open = upside > getattr(self.config, "EDGE_GONE_EXIT_CENTS", 0.0)
            if not edge_open:
                edge_gone = self._emergency_exit_at_bid(
                    position, current_price, "edge_gone",
                    f"Edge gone: fair={live_fair:.1f}¢ bid={current_bid}¢ ask={current_ask}¢ "
                    f"leaves {upside:.1f}¢ upside (entry={entry_price}¢)",
                )

        # Profit taking keeps the entry-quality guard (fresh book, spread,
        # market close, MIN_ORDERBOOK_DEPTH at the bid) but not a full-size
        # depth requirement: a taker sale is sized to the bid's depth, and a
        # maker sale rests at the ask, so it needs no bid depth at all.
        # Stale-but-structured quotes are emergency-only.
        if not stale_price_fallback:
            maker = self._maker_exit_price(target_info, current_bid, current_ask) is not None
            validation = self._validate_exit_orderbook(position, size=1, require_depth=not maker)
            if not validation.ok:
                return edge_gone or ExitCondition(
                    False, None, "fresh_orderbook_failed", validation.reason
                )

        # CONVERGENCE TARGET: Kalshi price converged to Pinnacle target
        # A repricing scalp should exit immediately, even within minimum hold.
        if live_fair is not None and not stale_price_fallback and distance_from_target <= self.config.CONVERGENCE_THRESHOLD_CENTS:
            # Exit estimates are conservative: selling into the bid is taker-like
            # unless a later fill explicitly confirms the order rested first.
            # The entry fee is already paid whether or not the position is
            # sold, so it must not keep a converged position open with no
            # upside left; only the exit fee depends on this decision.
            converged = self._profit_exit(
                position, target_info, current_bid, current_ask, "convergence",
                lambda net_profit: (
                    f"Converged to target: bid={current_price}¢ mid={market_price}¢ "
                    f"target={target_price}¢ (distance={distance_from_target}¢, "
                    f"profit=${net_profit:.2f})"
                ),
                include_entry_fee=False,
            )
            if converged:
                return converged

        # Minimum hold still applies to discretionary small-profit exits.
        if hold_time < self.config.MIN_HOLD_TIME_SECONDS:
            return edge_gone or ExitCondition(
                False, None, "min_hold_not_reached",
                f"Hold time {hold_time:.1f}s < minimum {self.config.MIN_HOLD_TIME_SECONDS}s"
            )

        # BREAK EVEN: Small profit after reasonable hold time. Only without a
        # known edge: while Pinnacle still shows one, selling here would cut
        # the winners short and leave the stop loss to take the losers in full.
        break_even_hold = getattr(self.config, "BREAK_EVEN_MIN_HOLD_SECONDS", 5.0)
        if (not edge_open and not stale_price_fallback and hold_time >= break_even_hold
                and price_change >= 1):
            break_even = self._profit_exit(
                position, target_info, current_bid, current_ask, "break_even",
                lambda net_profit: (
                    f"Break even exit: profit=${net_profit:.2f} after {hold_time:.1f}s"
                ),
                include_entry_fee=True,
            )
            if break_even:
                return break_even
        
        if edge_gone:
            return edge_gone

        # No exit condition met
        return ExitCondition(
            False, None, "holding",
            f"Holding: price_change={price_change}¢ distance_from_target={distance_from_target}¢ "
            f"hold_time={hold_time:.1f}s"
        )
    
    def _validate_emergency_exit_orderbook(self, position: Dict[str, Any]):
        """Require a ready executable bid, without entry-quality filters.

        Keep the shared guard unchanged for entries and ordinary profit taking.
        A fresh bid-only book can liquidate a held contract; an ask, when
        present, must still be valid and uncrossed. Stale quotes keep the
        existing two-sided structure requirement in _last_known_exit_bid.
        Depth is checked separately only after a stop or timeout is triggered.
        """
        from src.utils.orderbook_guard import OrderbookValidation

        try:
            ticker, side = position['ticker'], position['side']
            if side not in ("yes", "no"):
                return OrderbookValidation(False, f"Invalid exit side: {side}")
            if not self.orderbook_manager.is_ready(ticker):
                return OrderbookValidation(False, "Orderbook snapshot not received or resync pending")
            max_age = getattr(
                self.orderbook_guard, "max_age_seconds",
                getattr(self.config, "ORDERBOOK_STALENESS_SECONDS", 2.0),
            )
            age = self.orderbook_manager.get_age_seconds(ticker)
            if isinstance(age, bool) or not isinstance(age, (int, float)) or not math.isfinite(age):
                # An unknown age is not evidence of a stale-but-sound book.
                return OrderbookValidation(False, f"Orderbook age unknown: {age!r}")
            if age > max_age:
                return OrderbookValidation(
                    False, f"Orderbook stale: age={age}", age_seconds=age, stale=True,
                )
            bid, ask = self.orderbook_manager.get_best_bid_ask(ticker, side)
            if bid is None or isinstance(bid, bool) or not 0 < bid < 100:
                return OrderbookValidation(False, f"Missing/invalid exit bid: {bid}", age_seconds=age)
            if ask is not None and (
                isinstance(ask, bool) or not 0 < ask < 100 or ask <= bid
            ):
                return OrderbookValidation(
                    False, f"Invalid/crossed exit quote: bid={bid}, ask={ask}", age_seconds=age,
                )
            return OrderbookValidation(
                True, "fresh executable exit bid", age_seconds=age,
                best_bid=bid, best_ask=ask,
            )
        except Exception:
            logger.warning("Could not validate emergency exit orderbook", exc_info=True)
            # Exception text must not accidentally activate the stale fallback.
            return OrderbookValidation(False, "Exit orderbook unavailable")

    def _expired_size(self, position: Dict[str, Any], now: datetime, limit: Optional[float] = None) -> int:
        """Contracts whose own entry lot has been held for the limit (MAX_HOLD_TIME_SECONDS)."""
        if limit is None:
            limit = self.config.MAX_HOLD_TIME_SECONDS
        lots = position.get('lots') or [
            {'size': position['size'], 'entry_time': position['entry_time']}
        ]
        expired = sum(
            lot['size'] for lot in lots
            if (now - lot['entry_time']).total_seconds() >= limit
        )
        return min(expired, position['size'])

    def _edge_hold_limit(self) -> float:
        """The hard limit on holding for an edge: never shorter than the hold time."""
        return max(self.config.MAX_HOLD_TIME_SECONDS, self.EDGE_HOLD_MAX_SECONDS)

    def _upside(self, fair: float, bid: float, ask: float) -> float:
        """Cents still to gain over selling at the bid, if Kalshi reprices to ``fair``.

        A repriced market keeps its spread, so the bid would then sit at fair
        value minus the spread. The spread counts up to MAX_BID_ASK_SPREAD, the
        widest an entry accepts: when sellers pull their quotes the ask jumps,
        which says nothing about the bid or about Pinnacle, and must not read
        as the edge vanishing.
        """
        widest = getattr(self.config, "MAX_BID_ASK_SPREAD", 0.05) * 100
        return fair - min(ask - bid, widest) - bid

    def _book_lost(self, ticker: str, side: str) -> bool:
        """Whether the Kalshi book has been stale or unready for BOOK_LOSS_GRACE_SECONDS."""
        key = self._position_key(ticker, side)
        try:
            ready = self.orderbook_manager.is_ready(ticker)
            age = self.orderbook_manager.get_age_seconds(ticker)
        except Exception:
            ready, age = False, None
        known = isinstance(age, (int, float)) and not isinstance(age, bool)
        if ready and known and age <= getattr(self.config, "ORDERBOOK_STALENESS_SECONDS", 2.0):
            self._book_lost_since.pop(key, None)
            return False
        now = time.monotonic()
        lost_for = now - self._book_lost_since.setdefault(key, now)
        return max(lost_for, age if known else 0.0) >= self.BOOK_LOSS_GRACE_SECONDS

    async def _edge_still_open(self, ticker: str, side: str, target_info: Dict[str, Any]) -> bool:
        """Whether Pinnacle's live fair value still beats the Kalshi bid (the
        edge-gone test, inverted). An unknown fair value or a lost book counts
        as no edge, so the position is sold at the hold time as before."""
        if self._book_lost(ticker, side):
            return False
        if getattr(self, 'recent_fair_value_provider', None) is None:
            live_fair = await self._refresh_target(ticker, side, target_info)
        else:
            live_fair = await self._recent_fair(ticker, side)
        if live_fair is None:
            return False
        try:
            bid, ask = self.orderbook_manager.get_best_bid_ask(ticker, side)
        except Exception:
            return False
        if not all(isinstance(v, (int, float)) and not isinstance(v, bool) and 0 < v < 100 for v in (bid, ask)):
            return False
        upside = self._upside(live_fair, bid, ask)
        held = upside > getattr(self.config, "EDGE_GONE_EXIT_CENTS", 0.0)
        now = time.monotonic()
        if held and now - target_info.get('hold_logged_at', -math.inf) >= 10.0:  # checked on every book update
            target_info['hold_logged_at'] = now
            logger.info("%s %s: held past %.0fs, edge remains: fair=%.1f¢ bid=%s¢ ask=%s¢ (%.1f¢ upside)",
                        ticker, side, self.config.MAX_HOLD_TIME_SECONDS, live_fair, bid, ask, upside)
        return held

    def _emergency_exit_at_bid(
        self, position: Dict[str, Any], bid: int, reason: str, details: str,
        max_size: Optional[int] = None,
        price_floor: Optional[float] = None,
    ) -> ExitCondition:
        """Sweep same-contract bids within a bounded marketable sell limit."""
        from .urgent_exit import bounded_bid_plan
        try:
            slippage = getattr(self.config, 'URGENT_EXIT_MAX_SLIPPAGE_CENTS', 0)
            if price_floor is not None:
                if bid < price_floor:
                    return ExitCondition(False, None, 'exit_liquidity_unavailable', 'Bid moved below approved exit limit')
                slippage = min(slippage, bid - price_floor)
            required = min(position['size'], max_size if max_size is not None else position['size'])
            limit, size = bounded_bid_plan(self.orderbook_manager, position['ticker'], position['side'],
                                           bid, required, slippage)
        except Exception as exc:
            return ExitCondition(
                False, None, "exit_liquidity_unavailable",
                f"{reason}: bid liquidity unavailable ({exc}); retaining monitoring",
            )

        if max_size is not None:
            size = min(size, max_size)
        if size <= 0:
            return ExitCondition(
                False, None, "exit_liquidity_empty",
                f"{reason}: no executable bid liquidity at {bid}¢; retaining monitoring",
            )
        return ExitCondition(
            True, limit, reason,
            f"{details}; liquidating {size}/{position['size']} contracts with limit {limit}¢",
            exit_size=size,
        )

    def _bid_depth_size(self, position: Dict[str, Any], bid: int) -> float:
        """Contracts of the position the bid can absorb, down to 0.01.

        Raises ValueError when the book reports an unusable depth.
        """
        depth = self.orderbook_manager.get_depth(position['ticker'], position['side'], bid)
        if isinstance(depth, bool) or not isinstance(depth, (int, float)) or not math.isfinite(depth):
            raise ValueError(f"Invalid bid depth: {depth!r}")
        return min(position['size'], math.floor(round(depth * 100, 8)) / 100)

    def _stop_breach_without_executable_bid(
        self, position: Dict[str, Any], entry_price: float, target_info: Dict[str, Any],
    ) -> Optional[str]:
        """Describe a breached stop when the book has no executable bid, else None.

        A ready book with no bid at all has nobody to sell to. In-play market
        makers routinely pull their bids for a moment around a score, so an
        empty bid side breaches the stop only once it has stayed empty for
        EMPTY_BID_STOP_GRACE_SECONDS. Waiting costs nothing: there is no bid
        to sell into meanwhile, and a breach latches a full-size urgent exit
        that a returning bid cannot undo. A bid the exit validation rejected
        (stale, or crossed) still shows how far the market has fallen. A book
        that is not ready says nothing about the price.
        """
        ticker, side = position['ticker'], position['side']
        key = self._position_key(ticker, side)
        try:
            if not self.orderbook_manager.is_ready(ticker):
                self._empty_bid_since.pop(key, None)
                return None
            bid, _ask = self.orderbook_manager.get_best_bid_ask(ticker, side)
        except Exception:
            return None
        if bid is None or (not isinstance(bid, bool) and isinstance(bid, (int, float)) and bid <= 0):
            now = time.monotonic()
            since = self._empty_bid_since.setdefault(key, now)
            empty_for = now - since
            if empty_for < getattr(self.config, 'EMPTY_BID_STOP_GRACE_SECONDS', 5.0):
                return None
            return f"no bid in the book for {empty_for:.1f}s"
        self._empty_bid_since.pop(key, None)
        if isinstance(bid, bool) or not isinstance(bid, (int, float)) or not bid < 100:
            return None
        stop_reference = self._stop_loss_reference(entry_price, target_info)
        if bid - stop_reference <= -self.config.MAX_LOSS_CENTS:
            return f"unexecutable bid {bid}¢ is past the stop ({stop_reference}¢ - {self.config.MAX_LOSS_CENTS}¢)"
        return None

    def _can_use_stale_price_for_forced_exit(self, validation) -> bool:
        """Allow forced stop/timeout decisions on a recently stale book.

        Only a book flagged stale with a known age qualifies, and only up to
        STALE_EXIT_BID_MAX_AGE_SECONDS: an older bid no longer shows where the
        market is, so stops judged on it would miss real moves.
        """
        if getattr(validation, "stale", False) is not True:
            return False
        age = getattr(validation, "age_seconds", None)
        if isinstance(age, bool) or not isinstance(age, (int, float)):
            return False
        return age <= getattr(self.config, "STALE_EXIT_BID_MAX_AGE_SECONDS", 30.0)

    def _last_known_exit_bid(self, ticker: str, side: str) -> Optional[int]:
        """Return the latest locally known bid for a forced sell attempt."""
        try:
            bid, ask = self.orderbook_manager.get_best_bid_ask(ticker, side)
            if bid is None or ask is None:
                return None
            if not 0 < bid < 100 or not 0 < ask < 100 or ask <= bid:
                return None
            return bid
        except Exception:
            logger.warning(f"Could not read last-known exit bid for {ticker} {side}", exc_info=True)
            return None

    def _validate_exit_orderbook(
        self, position: Dict[str, Any], *, size: Optional[float] = None,
        require_depth: bool = True,
    ):
        """Require fresh, sane orderbook data before profit-taking exits.

        ``size`` (default: the whole position) is the bid depth required,
        never less than the guard's minimum depth; ``require_depth=False``
        skips the depth check.
        """
        ticker = position['ticker']
        side = position['side']
        if size is None:
            size = position['size']

        if self.orderbook_guard:
            return self.orderbook_guard.validate(
                orderbook_manager=self.orderbook_manager,
                ticker=ticker,
                side=side,
                action="sell",
                price=None,
                size=size,
                require_depth=require_depth,
            )

        from src.utils.orderbook_guard import OrderbookGuard
        fallback_guard = OrderbookGuard(
            max_age_seconds=getattr(self.config, "ORDERBOOK_STALENESS_SECONDS", 2.0),
            max_spread_dollars=getattr(self.config, "MAX_BID_ASK_SPREAD", 0.05),
            min_depth=getattr(self.config, "MIN_ORDERBOOK_DEPTH", 1),
            market_close_buffer_seconds=getattr(self.config, "MARKET_STALENESS_BUFFER_SECONDS", 300),
            market_index=self.market_index,
        )
        return fallback_guard.validate(
            orderbook_manager=self.orderbook_manager,
            ticker=ticker,
            side=side,
            action="sell",
            price=None,
            size=size,
            require_depth=require_depth,
        )

    def _calculate_net_profit(
        self,
        entry_price: int,
        exit_price: int,
        size: int,
        side: str,
        is_maker: bool = False,
        ticker: Optional[str] = None,
        include_entry_fee: bool = True,
    ) -> float:
        """
        Calculate net profit after round-trip fees.
        
        Args:
            entry_price: Entry price in cents (YES price for YES, NO price for NO)
            exit_price: Exit price in cents (YES price for YES, NO price for NO)
            size: Number of contracts
            side: "yes" or "no"
            is_maker: True if orders are maker (limit), False if taker (market)
            include_entry_fee: False to judge only what selling now changes,
                treating the already-paid entry fee as sunk
            
        Returns:
            Net profit in dollars
        """
        # Calculate gross profit
        # Both YES and NO: profit when contract price increases
        # (entry_price and exit_price are already in the correct contract's price space)
        price_change = exit_price - entry_price
        
        gross_profit = (price_change * size) / 100.0
        
        # Calculate round-trip fees (entry + exit). Use taker fees for estimates;
        # live fill accounting can switch to maker only when Kalshi reports it.
        entry_fee = (
            self._calculate_kalshi_fee(entry_price, size, is_maker=is_maker, ticker=ticker)
            if include_entry_fee else 0.0
        )
        exit_fee = self._calculate_kalshi_fee(exit_price, size, is_maker=is_maker, ticker=ticker)
        total_fees = entry_fee + exit_fee
        
        # Net profit
        net_profit = gross_profit - total_fees
        
        return net_profit
    
    def _calculate_kalshi_fee(
        self, price: int, size: int, is_maker: bool = False, ticker: Optional[str] = None,
    ) -> float:
        """
        Kalshi fee for one order: ceil(coefficient × C × P × (1 − P)).

        Uses the same per-order calculation as entry filtering and fill
        accounting (see ``kalshi_order_fee``).

        Args:
            price: Price in cents
            size: Number of contracts
            is_maker: True if maker order (limit), False if taker (market)

        Returns:
            Fee in dollars
        """
        from ..utils.fee_schedule import fee_coefficient, lookup_market_fee
        from ..utils.liquidity_filter import kalshi_order_fee

        market_index = self.market_index
        market_fee = lookup_market_fee(getattr(market_index, "get_market_fee", None), ticker)
        coefficient = fee_coefficient(
            market_fee,
            is_maker=is_maker,
            base_taker_coefficient=self.config.KALSHI_FEE_COEFFICIENT,
            default_maker_coefficient=self.config.KALSHI_MAKER_FEE_COEFFICIENT,
        )
        # KALSHI_MAX_FEE only bounds the global estimate (see FeeCalculator).
        known = market_fee is not None and market_fee.priceable
        return kalshi_order_fee(
            price, size, coefficient,
            fee_free_min_price=self.config.KALSHI_FEE_FREE_MIN_PRICE,
            fee_free_max_price=self.config.KALSHI_FEE_FREE_MAX_PRICE,
            min_fee=getattr(self.config, "KALSHI_MIN_FEE", 0.0),
            max_fee=None if known else getattr(self.config, "KALSHI_MAX_FEE", None),
            precision=getattr(self.config, "KALSHI_FEE_PRECISION_DOLLARS", 0.01),
        )

    async def _execute_exit(self, position: Dict[str, Any], exit_condition: ExitCondition):
        """
        Execute exit order (sell position).
        
        Args:
            position: Position dictionary
            exit_condition: Exit condition with price and reason
        """
        ticker = position['ticker']
        side = position['side']
        if side != 'yes':
            return
        size = position['size']
        entry_price = position['entry_price']
        exit_price = exit_condition.exit_price
        reason = exit_condition.reason

        if not exit_condition.should_exit:
            return
        if reason in URGENT_EXIT_REASONS:
            try:
                state = await self._require_exit(position, reason, exit_condition.exit_size or size)
            except Exception:
                logger.exception('Urgent exit intent was not committed for %s', ticker)
                self._record_urgent_check(position, ExitCondition(False, None, 'exit_state_persistence_failed',
                    'Urgent exit intent could not be committed'))
                return
            if not state:
                return
            size = min(size, state['remaining'])
        if self.pending_exit_orders.get(self._position_key(ticker, side)):
            return
        if reason in URGENT_EXIT_REASONS:
            validation = self._validate_emergency_exit_orderbook(position)
            if not validation.ok and (
                not self._can_use_stale_price_for_forced_exit(validation)
                or self._last_known_exit_bid(ticker, side) is None
            ):
                logger.warning("Emergency exit deferred for %s: %s", ticker, validation.reason)
                self._record_urgent_check(position, ExitCondition(False, None, 'exit_liquidity_unavailable',
                    f'Exit book unavailable: {validation.reason}'))
                return
            # Recheck depth at the limit immediately before submitting. A quote
            # disappearing since the decision must not become a full-size sell.
            current_bid = validation.best_bid if validation.ok else self._last_known_exit_bid(ticker, side)
            executable = self._emergency_exit_at_bid(position, current_bid, reason, exit_condition.details,
                max_size=exit_condition.exit_size, price_floor=exit_price)
            if not executable.should_exit:
                logger.warning(executable.details)
                self._record_urgent_check(position, executable)
                return
            size = min(size, executable.exit_size)
            exit_price = executable.exit_price
        maker = bool(getattr(exit_condition, 'maker', False))
        if exit_condition.exit_size is not None:
            size = min(size, exit_condition.exit_size)
        if size <= 0:
            if position.get('urgent_exit'):
                self._record_urgent_check(position, ExitCondition(False, None, 'exit_quantity_unavailable',
                    'No executable quantity at the bid; held and monitored'))
            return
        position_key = self._position_key(ticker, side)
        size = min(size, position['size'])
        if reason == 'timeout' and position.get('urgent_exit'):
            # A timeout sells expired lots only, never unexpired ones.
            size = min(size, position['urgent_exit']['remaining'])
        if maker:
            target_info = self.position_targets.get(position_key)
            if target_info is not None:
                # One attempt per position, even if this submission fails.
                target_info['maker_exit_attempted'] = True
                # The bid given up for this order; a lower one cancels it.
                target_info['maker_exit_bid'] = self._current_bid(ticker, side)
                self._persist_exit_state(ticker, side, maker_exit_attempted=True)
        
        logger.info(
            f"EXITING POSITION: {ticker} {side} {size} contracts @ {exit_price}¢ "
            f"(entry={entry_price}¢, reason={reason}{', maker' if maker else ''})"
        )
        logger.info(f"Exit details: {exit_condition.details}")
        
        try:
            # Execute SELL order to close position
            order_id = await self.executor.execute_trade(
                ticker=ticker,
                side=side,
                action="sell",  # SELL to close position
                price=exit_price,
                size=size,
                edge=0.0,  # No edge on exit
                pinnacle_price=0.0,
                kalshi_price=exit_price / 100.0,
                exit_monitor=self,
                close_reason=reason,
                **({
                    'post_only': True,
                    'expiration_ts': math.ceil(
                        time.time() + getattr(self.config, "MAKER_EXIT_TIMEOUT_SECONDS", 5)
                    ),
                } if maker else {}),
            )
            
            if order_id:
                self.pending_exit_orders[position_key] = (
                    order_id,
                    time.time()
                )
                if maker:
                    self.maker_exit_orders[position_key] = order_id
                if position.get('urgent_exit'):
                    self._record_urgent_check(position, ExitCondition(False, None, 'exit_order_pending',
                        'Waiting for the pending exit to reconcile'))
                logger.info(
                    f"Exit order submitted for {ticker}; position will close only after fill "
                    f"(client_order_id={order_id})"
                )
                return
            else:
                logger.error(f"Failed to execute exit order for {ticker}")
                if position.get('urgent_exit'):
                    self._record_urgent_check(position, ExitCondition(False, None, 'exit_submission_failed',
                        'Exit order was not admitted; retrying'))
        
        except Exception as e:
            logger.error(f"Error executing exit for {ticker}: {e}", exc_info=True)
            if position.get('urgent_exit'):
                self._record_urgent_check(position, ExitCondition(False, None, 'exit_submission_failed',
                    'Exit submission failed; waiting for reconciliation or retry'))
    
    def urgent_exit_status(self, position):
        state = position.get('urgent_exit')
        if not state or state.get('remaining', 0) <= 0:
            return None
        key = self._position_key(position['ticker'], position['side'])
        target = self.position_targets.get(key, {})
        blocked_since = target.get('blocked_since')
        return {
            'reason': state['reason'],
            'remaining': min(position['size'], state['remaining']),
            'required_since': state['started_at'],
            'duration_seconds': max(0, time.time() - state['started_at']),
            'blocked_seconds': max(0, time.time() - blocked_since) if blocked_since else 0,
            'blocked_reason': target.get('blocked_reason'),
        }

    def get_statistics(self) -> Dict[str, Any]:
        """Get exit monitoring statistics."""
        return {
            'total_exits': self.exits_executed,
            'exits_by_reason': self.exits_by_reason.copy(),
            'positions_monitored': len(self.position_targets),
            'pending_exit_orders': len(self.pending_exit_orders),
            'running': self.running
        }
