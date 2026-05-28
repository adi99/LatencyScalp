"""Position and risk management."""

import asyncio
from typing import Dict, List, Optional, Any
from datetime import datetime
from ..utils.logger import get_logger

logger = get_logger(__name__)


class PositionManager:
    """Manage positions and risk with thread-safe atomic updates."""
    
    def __init__(
        self,
        max_position_size: int,
        max_total_exposure: float,
        max_correlated_exposure: float
    ):
        """
        Initialize position manager.
        
        Args:
            max_position_size: Maximum contracts per position
            max_total_exposure: Maximum total exposure in dollars
            max_correlated_exposure: Maximum exposure to correlated events
        """
        self.max_position_size = max_position_size
        self.max_total_exposure = max_total_exposure
        self.max_correlated_exposure = max_correlated_exposure
        
        # Track positions
        self.positions: Dict[str, Dict] = {}

        # Track queued/accepted orders before fills update positions. These
        # reservations prevent bursty signals from repeatedly sizing against
        # the same still-available capital.
        self.pending_orders: Dict[str, Dict[str, Any]] = {}
        
        # Track trades
        self.trades: List[Dict] = []
        
        # Track daily P&L
        self.daily_pnl = 0.0
        self.daily_trades = 0
        
        # Thread-safe locks for atomic operations
        # Use per-ticker locks to allow concurrent updates to different positions
        self._position_locks: Dict[str, asyncio.Lock] = {}
        self._global_lock = asyncio.Lock()  # For operations affecting multiple positions
    
    def _get_position_lock(self, ticker: str) -> asyncio.Lock:
        """Get or create lock for a specific ticker."""
        if ticker not in self._position_locks:
            self._position_locks[ticker] = asyncio.Lock()
        return self._position_locks[ticker]

    @staticmethod
    def _exposure(size: int, price: int) -> float:
        """Return dollar exposure for contracts priced in cents."""
        return (price * size) / 100

    @staticmethod
    def _correlation_key(ticker: str) -> str:
        """
        Return a conservative event-level key for correlated exposure.

        Kalshi sports market tickers commonly append the outcome/team after the
        event ticker, e.g. ``KXNBA-26MAY11GSWLAL-GSW``. Removing that final
        suffix groups both teams from the same event together.
        """
        parts = (ticker or "").split("-")
        if len(parts) >= 3:
            return "-".join(parts[:-1])
        return ticker

    @staticmethod
    def _position_key(ticker: str, side: str) -> str:
        """Return the side-specific local position key."""
        return f"{ticker}:{side}"

    def _filled_exposure_unlocked(self) -> float:
        return sum(
            self._exposure(pos['size'], pos['entry_price'])
            for pos in self.positions.values()
        )

    def _pending_buy_exposure_unlocked(self) -> float:
        return sum(
            order.get('exposure', 0.0)
            for order in self.pending_orders.values()
            if order.get('action') == "buy"
        )

    def _total_exposure_unlocked(self, include_pending: bool = True) -> float:
        total = self._filled_exposure_unlocked()
        if include_pending:
            total += self._pending_buy_exposure_unlocked()
        return total

    def _ticker_size_unlocked(self, ticker: str, include_pending: bool = True) -> int:
        size = sum(
            abs(pos.get('size', 0))
            for pos in self.positions.values()
            if pos.get('ticker') == ticker
        )
        if include_pending:
            size += sum(
                order.get('size', 0)
                for order in self.pending_orders.values()
                if order.get('ticker') == ticker and order.get('action') == "buy"
            )
        return size

    def _correlated_exposure_unlocked(
        self,
        correlation_key: str,
        include_pending: bool = True
    ) -> float:
        total = 0.0
        for pos in self.positions.values():
            if self._correlation_key(pos.get('ticker')) == correlation_key:
                total += self._exposure(pos['size'], pos['entry_price'])

        if include_pending:
            for order in self.pending_orders.values():
                if (
                    order.get('action') == "buy" and
                    order.get('correlation_key') == correlation_key
                ):
                    total += order.get('exposure', 0.0)

        return total

    def _calculate_position_size_unlocked(
        self,
        ticker: str,
        edge: float,
        price: int,
        kelly_fraction: float,
        requested_size: Optional[int] = None
    ) -> int:
        if edge <= 0 or price <= 0:
            return 0

        current_position = self._ticker_size_unlocked(ticker, include_pending=True)
        max_new_contracts = self.max_position_size - current_position
        if max_new_contracts <= 0:
            return 0

        total_exposure = self._total_exposure_unlocked(include_pending=True)
        total_available = self.max_total_exposure - total_exposure

        correlation_key = self._correlation_key(ticker)
        correlated_exposure = self._correlated_exposure_unlocked(
            correlation_key,
            include_pending=True
        )
        correlated_available = self.max_correlated_exposure - correlated_exposure
        available_capital = min(total_available, correlated_available)
        if available_capital <= 0:
            return 0

        odds_ratio = (100 - price) / price
        kelly = (edge * odds_ratio) * kelly_fraction
        cost_per_contract = price / 100
        kelly_contracts = int((kelly * available_capital) / cost_per_contract)

        size = min(kelly_contracts, max_new_contracts)
        if requested_size is not None:
            size = min(size, requested_size)

        exposure_limited_size = int(available_capital / cost_per_contract)
        return max(0, min(size, exposure_limited_size))
    
    async def calculate_position_size(
        self,
        ticker: str,
        edge: float,
        price: int,
        kelly_fraction: float = 0.25
    ) -> int:
        """
        Calculate optimal position size (thread-safe with consistent locking).
        
        LOCKING STRATEGY:
        - Uses global lock for ALL operations to prevent race conditions
        - Ensures atomic read-calculate-check sequence
        - Prevents position modifications during calculation
        
        Args:
            ticker: Market ticker
            edge: Edge as decimal
            price: Price in cents
            kelly_fraction: Fraction of Kelly to use
            
        Returns:
            Number of contracts to trade
        """
        # Use global lock for entire calculation to ensure atomicity
        # This prevents race conditions where positions change mid-calculation
        async with self._global_lock:
            return self._calculate_position_size_unlocked(
                ticker=ticker,
                edge=edge,
                price=price,
                kelly_fraction=kelly_fraction
            )

    async def reserve_pending_order(
        self,
        *,
        client_order_id: str,
        ticker: str,
        side: str,
        action: str,
        size: int,
        price: int,
        edge: float,
        max_pending_orders: Optional[int] = None,
        kelly_fraction: float = 0.25
    ) -> int:
        """
        Reserve risk for an order before it leaves the queue.

        Buy orders are checked against total, per-ticker, correlated, and
        concurrent pending-order limits. Sell orders are tracked so they count
        as outstanding orders, but they do not consume additional buy exposure.

        Returns the approved size, which may be smaller than requested. A zero
        return means the order should not be queued.
        """
        if size <= 0:
            return 0

        async with self._global_lock:
            if client_order_id in self.pending_orders:
                return self.pending_orders[client_order_id].get('size', 0)

            if action == "buy":
                pending_buys = sum(
                    1 for order in self.pending_orders.values()
                    if order.get('action') == "buy"
                )
                if max_pending_orders is not None and pending_buys >= max_pending_orders:
                    logger.warning(
                        f"Pending buy order limit reached "
                        f"({pending_buys}/{max_pending_orders}); rejecting {ticker}"
                    )
                    return 0

                approved_size = self._calculate_position_size_unlocked(
                    ticker=ticker,
                    edge=edge,
                    price=price,
                    kelly_fraction=kelly_fraction,
                    requested_size=size
                )
                exposure = self._exposure(approved_size, price)
            else:
                position_key = self._position_key(ticker, side)
                held_size = self.positions.get(position_key, {}).get('size', 0)
                pending_sell_size = sum(
                    order.get('size', 0)
                    for order in self.pending_orders.values()
                    if (
                        order.get('action') == "sell" and
                        order.get('ticker') == ticker and
                        order.get('side') == side
                    )
                )
                sellable_size = max(held_size - pending_sell_size, 0)
                approved_size = min(size, sellable_size)
                if approved_size <= 0:
                    logger.warning(
                        f"No sellable {side.upper()} position available for {ticker}; "
                        f"held={held_size}, pending_sell={pending_sell_size}, requested={size}"
                    )
                    return 0
                exposure = 0.0

            if approved_size <= 0:
                return 0

            self.pending_orders[client_order_id] = {
                'client_order_id': client_order_id,
                'ticker': ticker,
                'side': side,
                'action': action,
                'size': approved_size,
                'price': price,
                'edge': edge,
                'exposure': exposure,
                'correlation_key': self._correlation_key(ticker),
                'created_at': datetime.now()
            }

            return approved_size

    async def release_pending_order(
        self,
        client_order_id: str,
        filled_size: Optional[int] = None
    ):
        """Release all or part of a pending order reservation."""
        async with self._global_lock:
            order = self.pending_orders.get(client_order_id)
            if not order:
                return

            if filled_size is None or filled_size >= order.get('size', 0):
                self.pending_orders.pop(client_order_id, None)
                return

            remaining_size = max(order.get('size', 0) - filled_size, 0)
            if remaining_size <= 0:
                self.pending_orders.pop(client_order_id, None)
                return

            order['size'] = remaining_size
            order['exposure'] = (
                self._exposure(remaining_size, order['price'])
                if order.get('action') == "buy"
                else 0.0
            )

    async def get_pending_orders(self) -> List[Dict[str, Any]]:
        """Get pending order reservations (thread-safe snapshot)."""
        async with self._global_lock:
            return [order.copy() for order in self.pending_orders.values()]
    
    async def add_position(
        self,
        ticker: str,
        side: str,
        size: int,
        price: int,
        edge: float,
        pinnacle_target_price: Optional[int] = None,
        client_order_id: Optional[str] = None
    ):
        """
        Add or update a position (ATOMIC operation).
        
        Args:
            ticker: Market ticker
            side: "yes" or "no"
            size: Number of contracts
            price: Entry price in cents
            edge: Edge at entry
            pinnacle_target_price: Pinnacle fair value in cents (for exit monitoring)
            client_order_id: Client order ID for tracking
        """
        async with self._global_lock:
            position_key = self._position_key(ticker, side)
            if position_key not in self.positions:
                self.positions[position_key] = {
                    'ticker': ticker,
                    'side': side,
                    'size': size,
                    'entry_price': price,
                    'entry_edge': edge,
                    'entry_time': datetime.now(),
                    'realized_pnl': 0.0,
                    'pinnacle_target_price': pinnacle_target_price,
                    'client_order_id': client_order_id
                }
            else:
                # Update existing position (ATOMIC)
                pos = self.positions[position_key]
                
                # Average entry price
                total_size = pos['size'] + size
                avg_price = ((pos['entry_price'] * pos['size']) + (price * size)) / total_size
                
                pos['size'] = total_size
                pos['entry_price'] = int(avg_price)
                
                # Update target price if provided
                if pinnacle_target_price is not None:
                    pos['pinnacle_target_price'] = pinnacle_target_price
            
            logger.info(f"Position updated: {ticker} {side} {size}@{price}")
    
    async def close_position(
        self,
        ticker: str,
        exit_price: int,
        size: Optional[int] = None,
        side: Optional[str] = None
    ) -> float:
        """
        Close a position (fully or partially) - ATOMIC operation.
        
        Args:
            ticker: Market ticker
            exit_price: Exit price in cents
            size: Number of contracts to close (None = close all)
            
        Returns:
            Realized P&L
        """
        async with self._global_lock:
            position_key = None
            if side:
                position_key = self._position_key(ticker, side)
            else:
                matches = [
                    key for key, position in self.positions.items()
                    if position.get('ticker') == ticker
                ]
                if len(matches) == 1:
                    position_key = matches[0]
                elif len(matches) > 1:
                    logger.error(
                        f"Cannot close {ticker} without side; multiple side-specific positions exist"
                    )
                    return 0.0

            if not position_key or position_key not in self.positions:
                logger.warning(f"No position found for {ticker}")
                return 0.0
            
            pos = self.positions[position_key]
            requested_close_size = size if size else pos['size']
            if requested_close_size <= 0:
                return 0.0

            close_size = min(requested_close_size, pos['size'])
            if requested_close_size > pos['size']:
                logger.warning(
                    f"Close size {requested_close_size} exceeds held size {pos['size']} "
                    f"for {ticker} {pos.get('side')}; capping to held size"
                )
            
            # Calculate P&L
            entry_cost = (pos['entry_price'] * close_size) / 100
            exit_value = (exit_price * close_size) / 100
            pnl = exit_value - entry_cost
            
            # Update position (ATOMIC)
            pos['size'] -= close_size
            pos['realized_pnl'] += pnl
            
            # Remove if fully closed
            if pos['size'] <= 0:
                del self.positions[position_key]
                # Clean up lock (optional - prevents memory leak)
                if position_key in self._position_locks:
                    del self._position_locks[position_key]
            
            # Update daily P&L
            self.daily_pnl += pnl
            
            logger.info(f"Position closed: {ticker} {close_size} contracts, P&L: ${pnl:.2f}")
            
            return pnl
    
    async def deduct_fees_from_daily_pnl(self, fees: float):
        """
        Deduct fees from daily P&L to get net P&L.
        
        This should be called by the executor when fees are incurred to ensure
        daily_pnl reflects net P&L after fees, not gross P&L.
        
        Args:
            fees: Fee amount in dollars to deduct
        """
        async with self._global_lock:
            self.daily_pnl -= fees
            logger.debug(f"Deducted ${fees:.2f} fees from daily P&L, new daily P&L: ${self.daily_pnl:.2f}")
    
    async def get_total_exposure(self, include_pending: bool = True) -> float:
        """
        Get total capital at risk (thread-safe).
        
        IMPORTANT: This method acquires the global lock.
        - Safe to call from any context
        - For internal use within locked context, calculate inline to avoid deadlock
        - Must be called with await
        
        Args:
            include_pending: Include reserved buy-order exposure.

        Returns:
            Total exposure in dollars
        """
        async with self._global_lock:
            return self._total_exposure_unlocked(include_pending=include_pending)
    
    async def get_position(self, ticker: str, side: Optional[str] = None) -> Optional[Dict]:
        """Get position for a ticker (thread-safe read)."""
        async with self._global_lock:
            if side:
                position = self.positions.get(self._position_key(ticker, side))
                return position.copy() if position else None

            matches = [
                position for position in self.positions.values()
                if position.get('ticker') == ticker
            ]
            if len(matches) == 1:
                return matches[0].copy()
            return None
    
    async def get_all_positions(self) -> List[Dict]:
        """Get all open positions (thread-safe snapshot)."""
        async with self._global_lock:
            return [pos.copy() for pos in self.positions.values()]

    async def replace_positions(self, positions: List[Dict[str, Any]]) -> None:
        """
        Replace local open positions with an exchange-derived snapshot.

        Used during restart reconciliation. Pending orders are cleared because
        they must be rebuilt from live order state/fills, not stale memory.
        """
        async with self._global_lock:
            self.positions = {}
            self.pending_orders.clear()

            for position in positions:
                ticker = position.get('ticker')
                size = int(position.get('size') or 0)
                if not ticker or size <= 0:
                    continue

                side = position.get('side', 'yes')
                position_key = self._position_key(ticker, side)
                self.positions[position_key] = {
                    'ticker': ticker,
                    'side': side,
                    'size': size,
                    'entry_price': int(position.get('entry_price') or 0),
                    'entry_edge': float(position.get('entry_edge') or 0.0),
                    'entry_time': position.get('entry_time') or datetime.now(),
                    'realized_pnl': float(position.get('realized_pnl') or 0.0),
                    'pinnacle_target_price': position.get('pinnacle_target_price'),
                    'client_order_id': position.get('client_order_id')
                }

            self._position_locks = {
                position_key: asyncio.Lock()
                for position_key in self.positions
            }

    async def replace_pending_orders(self, orders: List[Dict[str, Any]]) -> None:
        """
        Replace pending reservations with exchange-derived open orders.

        This is used only during restart reconciliation. Unlike
        reserve_pending_order, it does not resize or reject orders because these
        orders already exist on the exchange and must be reflected locally.
        """
        async with self._global_lock:
            self.pending_orders = {}

            for order in orders:
                client_order_id = order.get('client_order_id')
                ticker = order.get('ticker')
                size = int(order.get('quantity') or order.get('size') or 0)
                price = int(order.get('price') or 0)
                action = order.get('action')

                if not client_order_id or not ticker or size <= 0 or price <= 0:
                    continue

                self.pending_orders[client_order_id] = {
                    'client_order_id': client_order_id,
                    'ticker': ticker,
                    'side': order.get('side', 'yes'),
                    'action': action,
                    'size': size,
                    'price': price,
                    'edge': float(order.get('edge') or 0.0),
                    'exposure': (
                        self._exposure(size, price)
                        if action == "buy"
                        else 0.0
                    ),
                    'correlation_key': self._correlation_key(ticker),
                    'created_at': order.get('entry_time') or datetime.now(),
                    'reconciled_from_exchange': True,
                }
    
    async def record_trade(
        self,
        ticker: str,
        side: str,
        action: str,
        size: int,
        price: int,
        edge: float,
        order_id: Optional[str] = None
    ):
        """Record a trade for analysis (thread-safe)."""
        async with self._global_lock:
            trade = {
                'timestamp': datetime.now(),
                'ticker': ticker,
                'side': side,
                'action': action,
                'size': size,
                'price': price,
                'edge': edge,
                'order_id': order_id
            }
            
            self.trades.append(trade)
            self.daily_trades += 1
    
    async def get_statistics(self) -> Dict:
        """Get trading statistics (thread-safe)."""
        async with self._global_lock:
            if not self.trades:
                return {
                    'total_trades': 0,
                    'total_pnl': 0.0,
                    'win_rate': 0.0,
                    'avg_edge': 0.0,
                    'open_positions': len(self.positions),
                    'pending_orders': len(self.pending_orders),
                    'pending_exposure': self._pending_buy_exposure_unlocked(),
                    'total_exposure': self._total_exposure_unlocked(include_pending=True)
                }
            
            total_trades = len(self.trades)
            total_pnl = self.daily_pnl
            
            # Calculate win rate (simplified)
            winning_trades = sum(1 for t in self.trades if t.get('edge', 0) > 0)
            win_rate = winning_trades / total_trades if total_trades > 0 else 0
            
            # Average edge
            avg_edge = sum(t.get('edge', 0) for t in self.trades) / total_trades
            
            return {
                'total_trades': total_trades,
                'total_pnl': total_pnl,
                'win_rate': win_rate,
                'avg_edge': avg_edge,
                'open_positions': len(self.positions),
                'pending_orders': len(self.pending_orders),
                'pending_exposure': self._pending_buy_exposure_unlocked(),
                'total_exposure': self._total_exposure_unlocked(include_pending=True)
            }
