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
from ..venues.tickers import is_polymarket_ticker

logger = get_logger(__name__)

# Risk-reducing exits never wait behind a resting maker exit: they cancel it
# and then sell at the bid.
URGENT_EXIT_REASONS = frozenset({
    "stop_loss", "timeout", "edge_gone", "operator_exit", "operator_emergency",
})
# Extra wait past the exchange-side expiry before the bot cancels a maker
# exit itself (e.g. if the expiry's terminal update was lost).
MAKER_EXIT_CANCEL_GRACE_SECONDS = 2.0


class ExitCondition:
    """Exit condition result."""
    
    def __init__(
        self, should_exit: bool, exit_price: Optional[int], reason: str,
        details: str = "", exit_size: Optional[int] = None, maker: bool = False,
    ):
        self.should_exit = should_exit
        self.exit_price = exit_price
        self.reason = reason
        self.details = details
        self.exit_size = exit_size
        # Rest a post-only sell at exit_price instead of selling at the bid.
        self.maker = maker


class PositionExitMonitor:
    """
    Monitor open positions and execute exits when conditions are met.
    
    Uses WebSocket orderbook updates for real-time price monitoring.
    Wakes on orderbook updates, with periodic checks for timeouts and recovery.
    """
    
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
        self.operator_exit_positions = set()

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
        # Position keys below their venue's minimum order size: they cannot be
        # sold on the order book and are held until the market resolves.
        self.held_to_resolution: Dict[str, float] = {}

    def set_fair_value_provider(
        self, provider: Callable[[str, str], Awaitable[Optional[float]]]
    ) -> None:
        """Supply live Pinnacle fair values so targets follow the market."""
        self.fair_value_provider = provider

    async def _refresh_target(
        self, ticker: str, side: str, target_info: Dict[str, Any]
    ) -> Optional[float]:
        """Move the target to the live fair value; return it in cents if fresh.

        Without a fresh value the last known target is kept, since it is still
        the latest Pinnacle price the bot has seen.
        """
        provider = getattr(self, "fair_value_provider", None)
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
    ):
        """
        Register a new position for exit monitoring.

        Args:
            ticker: Market ticker
            side: "yes" (NO positions are not monitored)
            entry_price: Entry price in cents
            pinnacle_fair_price: Pinnacle fair value in cents (target for convergence)
            client_order_id: Client order ID for tracking
            entry_bid: Same-contract bid at entry. Read from the live book
                when omitted; it is the stop-loss reference (see
                _stop_loss_reference).
        """
        if side != 'yes':
            return False
        position_key = self._position_key(ticker, side)
        existing = self.position_targets.get(position_key)
        if existing:
            # One aggregate position keeps its original stop until fully
            # closed. Partial fills and additional entry lots may update the
            # average cost and fair target, but cannot loosen that stop.
            existing.setdefault('stop_reference', self._stop_loss_reference(
                existing['entry_price'], existing,
            ))
            existing['entry_price'] = entry_price
            existing['target_price'] = pinnacle_fair_price
            existing['client_order_id'] = client_order_id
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

        logger.info(
            f"Registered position for exit monitoring: {ticker} {side} "
            f"entry={entry_price}¢ entry_bid={entry_bid}¢ target={pinnacle_fair_price}¢"
        )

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
    
    def register_reconciled_position(self, position: Dict[str, Any]) -> bool:
        """
        Register an exchange-restored position for monitoring after restart.

        Exchange portfolio snapshots do not preserve the original Pinnacle fair
        target, so fall back to entry price when no stored target is available.
        That keeps stop-loss, timeout, and profit-taking checks active instead
        of leaving the position unmanaged.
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
            self.pending_exit_orders.pop(key, None)
            getattr(self, 'maker_exit_orders', {}).pop(key, None)
            getattr(self, 'operator_exit_positions', set()).discard(key)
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
                    makers = getattr(self, 'maker_exit_orders', {})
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
            warned = self.__dict__.setdefault("_stale_pending_exit_warned", set())
            if (position_key, client_order_id) not in warned:
                warned.add((position_key, client_order_id))
                logger.warning(
                    "Exit %s for %s pending %.0fs; awaiting reconciliation",
                    client_order_id, position_key, time.time() - created_at,
                )
            return False
        self.pending_exit_orders.pop(position_key, None)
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
        if side is not None:
            self.held_to_resolution.pop(self._position_key(ticker, side), None)
        else:
            for key in [key for key in self.held_to_resolution if key.startswith(f"{ticker}:")]:
                del self.held_to_resolution[key]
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
                        continue
                    
                    # A failure on one position must not stop the stop-loss
                    # and timeout checks of every other position.
                    try:
                        exit_condition = await self._check_exit_conditions(position)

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
    
    def _is_maker_exit(self, position_key: str, pending: Any) -> bool:
        client_order_id = pending[0] if isinstance(pending, tuple) else pending
        return getattr(self, 'maker_exit_orders', {}).get(position_key) == client_order_id

    async def _supervise_maker_exit(
        self, position: Dict[str, Any], position_key: str, pending: Any,
    ) -> None:
        """Cancel a resting maker exit once an urgent exit applies or it is overdue.

        Cancellation only clears the way: the terminal update releases the
        pending exit, and the next pass sells the remainder at the bid.
        """
        client_order_id, created_at = pending if isinstance(pending, tuple) else (pending, None)
        condition = await self._check_exit_conditions(position)
        urgent = condition.should_exit and condition.reason in URGENT_EXIT_REASONS
        overdue = created_at is not None and time.time() - created_at > (
            getattr(self.config, "MAKER_EXIT_TIMEOUT_SECONDS", 5) + MAKER_EXIT_CANCEL_GRACE_SECONDS
        )
        if not (urgent or overdue):
            return
        cancel = getattr(self.executor, "cancel_resting_order", None)
        if cancel is None:
            return
        if await cancel(client_order_id):
            logger.info(
                "Cancelling maker exit %s for %s: %s", client_order_id, position_key,
                condition.reason if urgent else "past expiry",
            )

    def _maker_exit(
        self, target_info: Dict[str, Any], bid: int, ask: Optional[int],
        reason: str, details: str,
    ) -> Optional[ExitCondition]:
        """Post-only sell at the ask (one tick inside when the spread allows).

        Tried once per position; after it expires or is cancelled, later
        profit-taking exits sell at the bid. A price above the bid always
        nets more than selling into it, so the taker-based profit check that
        admitted the exit still holds. Polymarket has its own switch, since it
        has no demo exchange to measure maker fill rates on first.
        """
        if is_polymarket_ticker(target_info.get('ticker')):
            enabled = getattr(self.config, "POLYMARKET_MAKER_EXITS_ENABLED", False) is True
        else:
            enabled = getattr(self.config, "MAKER_EXITS_ENABLED", False)
        if not enabled or ask is None:
            return None
        if target_info.get('maker_exit_attempted'):
            return None
        price = ask - 1 if ask - 1 > bid else ask
        return ExitCondition(
            True, price, reason,
            f"{details}; resting post-only sell at {price}¢ (bid={bid}¢ ask={ask}¢)",
            maker=True,
        )

    async def _check_exit_conditions(self, position: Dict[str, Any]) -> ExitCondition:
        """
        Check if position should be exited.
        
        Exit Triggers (in priority order):
        1. STOP LOSS: Price moved against us beyond max loss (no minimum hold)
        2. TIMEOUT: Held too long, even when entry-quality filters fail
        3. CONVERGENCE: Fresh, sufficiently deep book near Pinnacle target
        4. BREAK EVEN: Small profit after minimum hold time
        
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

        individual_exit = self._position_key(ticker, side) in getattr(self, 'operator_exit_positions', set())
        emergency = bool(getattr(self, 'emergency_requested', False)) or individual_exit
        live_fair = None if emergency else await self._refresh_target(ticker, side, target_info)
        target_price = target_info['target_price']
        
        # Calculate hold time in UTC so daylight-saving changes cannot make it
        # jump. The limit applies per entry lot, so contracts added later get
        # their full hold window.
        now = datetime.now(timezone.utc)
        hold_time = (now - self._as_utc(entry_time)).total_seconds()
        expired_size = self._expired_size(position, now)
        timed_out = expired_size > 0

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
        if current_bid is None:
            if timed_out or emergency:
                return ExitCondition(
                    False, None, "exit_liquidity_unavailable",
                    f"timeout: no executable structured bid ({validation.reason}); "
                    "retaining monitoring and pending exits",
                )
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
        if emergency:
            return self._emergency_exit_at_bid(position, current_price, 'operator_exit' if individual_exit else 'operator_emergency',
                                               'Operator requested immediate exit at available bid depth')
        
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

        # Risk-reducing exits are not entries: wide spreads, a nearby close,
        # and depth below the entry threshold must not suppress a stop/timeout.
        # The executable quantity is bounded by actual same-contract bid depth.
        stop_reference = self._stop_loss_reference(entry_price, target_info)
        adverse_move = current_price - stop_reference
        if adverse_move <= -self.config.MAX_LOSS_CENTS:
            return self._emergency_exit_at_bid(
                position, current_price, "stop_loss",
                f"Stop loss triggered: bid moved {adverse_move}¢ from {stop_reference}¢ "
                f"(max={-self.config.MAX_LOSS_CENTS}¢, entry={entry_price}¢)",
            )
        if timed_out:
            return self._emergency_exit_at_bid(
                position, current_price, "timeout",
                f"Max hold time reached for {expired_size}/{size} contracts "
                f"(oldest held {hold_time:.1f}s)",
                max_size=expired_size,
            )

        # EDGE GONE: the trade was entered expecting Kalshi to reprice toward
        # Pinnacle, after which the bid would sit at fair value minus the
        # spread (the entry edge model). Once the live fair value leaves no
        # more upside than selling at the current bid, holding only carries
        # risk, whether Pinnacle reversed or Kalshi has already caught up.
        # It is risk-reducing, so it skips the minimum hold and the full-size
        # depth guard, but it yields to a convergence or break-even exit.
        edge_gone = None
        if live_fair is not None and not stale_price_fallback and current_ask is not None:
            upside = live_fair - (current_ask - current_bid) - current_bid
            if upside <= getattr(self.config, "EDGE_GONE_EXIT_CENTS", 0.0):
                edge_gone = self._emergency_exit_at_bid(
                    position, current_price, "edge_gone",
                    f"Edge gone: fair={live_fair:.1f}¢ bid={current_bid}¢ ask={current_ask}¢ "
                    f"leaves {upside:.1f}¢ upside (entry={entry_price}¢)",
                )

        # Profit taking retains the original entry-quality guard and full-size
        # depth requirement. Stale-but-structured quotes are emergency-only.
        if not stale_price_fallback:
            validation = self._validate_exit_orderbook(position)
            if not validation.ok:
                return edge_gone or ExitCondition(
                    False, None, "fresh_orderbook_failed", validation.reason
                )
        
        # CONVERGENCE TARGET: Kalshi price converged to Pinnacle target
        # A repricing scalp should exit immediately, even within minimum hold.
        if not stale_price_fallback and distance_from_target <= self.config.CONVERGENCE_THRESHOLD_CENTS:
            # Exit estimates are conservative: selling into the bid is taker-like
            # unless a later fill explicitly confirms the order rested first.
            # The entry fee is already paid whether or not the position is
            # sold, so it must not keep a converged position open with no
            # upside left; only the exit fee depends on this decision.
            net_profit = self._calculate_net_profit(
                entry_price, current_price, size, side, is_maker=False, ticker=ticker,
                include_entry_fee=False,
            )
            
            if net_profit >= self.config.MIN_NET_PROFIT_DOLLARS:
                details = (
                    f"Converged to target: bid={current_price}¢ mid={market_price}¢ "
                    f"target={target_price}¢ (distance={distance_from_target}¢, "
                    f"profit=${net_profit:.2f})"
                )
                return self._maker_exit(
                    target_info, current_bid, current_ask, "convergence", details,
                ) or ExitCondition(True, current_price, "convergence", details)
            else:
                logger.debug(
                    f"{ticker}: Converged but profit ${net_profit:.2f} < minimum "
                    f"${self.config.MIN_NET_PROFIT_DOLLARS}"
                )
        
        # Minimum hold still applies to discretionary small-profit exits.
        if hold_time < self.config.MIN_HOLD_TIME_SECONDS:
            return edge_gone or ExitCondition(
                False, None, "min_hold_not_reached",
                f"Hold time {hold_time:.1f}s < minimum {self.config.MIN_HOLD_TIME_SECONDS}s"
            )

        # BREAK EVEN: Small profit after reasonable hold time
        break_even_hold = getattr(self.config, "BREAK_EVEN_MIN_HOLD_SECONDS", 5.0)
        if not stale_price_fallback and hold_time >= break_even_hold:
            net_profit = self._calculate_net_profit(
                entry_price, current_price, size, side, is_maker=False, ticker=ticker,
            )
            
            if net_profit >= self.config.MIN_NET_PROFIT_DOLLARS and price_change >= 1:
                details = f"Break even exit: profit=${net_profit:.2f} after {hold_time:.1f}s"
                return self._maker_exit(
                    target_info, current_bid, current_ask, "break_even", details,
                ) or ExitCondition(True, current_price, "break_even", details)
        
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
            if age is None or age > max_age:
                return OrderbookValidation(False, f"Orderbook stale: age={age}", age_seconds=age)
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

    @staticmethod
    def _as_utc(value: datetime) -> datetime:
        """Treat naive times as local wall-clock times, as earlier versions wrote."""
        return value.astimezone(timezone.utc)

    def _expired_size(self, position: Dict[str, Any], now: datetime) -> int:
        """Contracts whose own entry lot has reached MAX_HOLD_TIME_SECONDS."""
        lots = position.get('lots') or [
            {'size': position['size'], 'entry_time': position['entry_time']}
        ]
        expired = sum(
            lot['size'] for lot in lots
            if (now - self._as_utc(lot['entry_time'])).total_seconds()
            >= self.config.MAX_HOLD_TIME_SECONDS
        )
        return min(expired, position['size'])

    def _emergency_exit_at_bid(
        self, position: Dict[str, Any], bid: int, reason: str, details: str,
        max_size: Optional[int] = None,
    ) -> ExitCondition:
        """Liquidate visible liquidity down to 0.01 contracts; retry when unavailable."""
        try:
            depth = self.orderbook_manager.get_depth(position['ticker'], position['side'], bid)
            if isinstance(depth, bool) or not isinstance(depth, (int, float)) or not math.isfinite(depth):
                raise ValueError(f"Invalid bid depth: {depth!r}")
        except Exception as exc:
            return ExitCondition(
                False, None, "exit_liquidity_unavailable",
                f"{reason}: bid liquidity unavailable ({exc}); retaining monitoring",
            )

        size = min(position['size'], math.floor(round(depth * 100, 8)) / 100)
        if max_size is not None:
            size = min(size, max_size)
        if size <= 0:
            return ExitCondition(
                False, None, "exit_liquidity_empty",
                f"{reason}: no executable bid liquidity at {bid}¢; retaining monitoring",
            )
        return ExitCondition(
            True, bid, reason,
            f"{details}; liquidating {size}/{position['size']} contracts at visible bid",
            exit_size=size,
        )

    @staticmethod
    def _can_use_stale_price_for_forced_exit(validation) -> bool:
        """Allow forced stop/timeout decisions on stale-but-structured books."""
        reason = str(getattr(validation, "reason", "") or "").lower()
        return "stale" in reason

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

    def _validate_exit_orderbook(self, position: Dict[str, Any]):
        """Require fresh, sane, sufficiently deep orderbook data before exits."""
        ticker = position['ticker']
        side = position['side']
        size = position['size']

        if self.orderbook_guard:
            return self.orderbook_guard.validate(
                orderbook_manager=self.orderbook_manager,
                ticker=ticker,
                side=side,
                action="sell",
                price=None,
                size=size,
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

        market_index = getattr(self, "market_index", None)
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
        if self.pending_exit_orders.get(self._position_key(ticker, side)):
            return
        if reason in ("stop_loss", "timeout", "operator_emergency", "operator_exit"):
            validation = self._validate_emergency_exit_orderbook(position)
            if not validation.ok and (
                not self._can_use_stale_price_for_forced_exit(validation)
                or self._last_known_exit_bid(ticker, side) is None
            ):
                logger.warning("Emergency exit deferred for %s: %s", ticker, validation.reason)
                return
            # Recheck depth at the limit immediately before submitting. A quote
            # disappearing since the decision must not become a full-size sell.
            executable = self._emergency_exit_at_bid(position, exit_price, reason, exit_condition.details)
            if not executable.should_exit:
                logger.warning(executable.details)
                return
            size = min(size, executable.exit_size)
        if exit_condition.exit_size is not None:
            size = min(size, exit_condition.exit_size)
        if size <= 0:
            return
        position_key = self._position_key(ticker, side)
        size = self._sellable_size(position_key, ticker, position['size'], size)
        if size <= 0:
            return
        maker = bool(getattr(exit_condition, 'maker', False))
        if maker:
            target_info = self.position_targets.get(position_key)
            if target_info is not None:
                # One attempt per position, even if this submission fails.
                target_info['maker_exit_attempted'] = True
        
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
                logger.info(
                    f"Exit order submitted for {ticker}; position will close only after fill "
                    f"(client_order_id={order_id})"
                )
                return
            else:
                logger.error(f"Failed to execute exit order for {ticker}")
        
        except Exception as e:
            logger.error(f"Error executing exit for {ticker}: {e}", exc_info=True)
    
    def _min_sell_size(self, ticker: str) -> float:
        """The venue's minimum order size for ``ticker`` (0: no minimum known).

        Kalshi accepts any whole contract. Polymarket rejects orders below the
        market's ``min_order_size``, sells included.
        https://docs.polymarket.com/trading/place-orders#place-a-limit-order
        """
        if not is_polymarket_ticker(ticker) or self.market_index is None:
            return 0.0
        metadata = self.market_index.get_market_metadata(ticker) or {}
        try:
            return max(float(metadata.get('min_order_size') or 0), 0.0)
        except (TypeError, ValueError):
            return 0.0

    def _sellable_size(self, position_key: str, ticker: str, held: float, size: float) -> float:
        """Fit an exit to the venue minimum; 0 when the position cannot be sold.

        A position below the minimum is held until the market resolves. An exit
        smaller than the minimum (e.g. cut to book depth) is raised to it, and
        one that would leave an unsellable remainder sells the whole position.
        """
        minimum = self._min_sell_size(ticker)
        if not minimum:
            return size
        if held < minimum:
            if position_key not in self.held_to_resolution:
                logger.critical(
                    "%s: %s shares is below the market minimum of %s and cannot be sold on the "
                    "order book; holding until the market resolves", ticker, held, minimum,
                )
            self.held_to_resolution[position_key] = minimum
            return 0
        if self.held_to_resolution.pop(position_key, None) is not None:
            logger.info("%s: position is sellable again (%s >= minimum %s)", ticker, held, minimum)
        size = max(size, minimum)
        if 0 < held - size < minimum:
            size = held
        return min(size, held)

    def get_statistics(self) -> Dict[str, Any]:
        """Get exit monitoring statistics."""
        return {
            'total_exits': self.exits_executed,
            'exits_by_reason': self.exits_by_reason.copy(),
            'positions_monitored': len(self.position_targets),
            'pending_exit_orders': len(self.pending_exit_orders),
            'held_to_resolution': sorted(self.held_to_resolution),
            'running': self.running
        }
