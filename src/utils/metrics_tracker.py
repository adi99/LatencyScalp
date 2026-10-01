"""
Metrics tracking for monitoring bot performance, P&L, win rates, and fee impact.

Optimizations:
- Async file I/O to prevent event loop blocking
- Batched writes (every 30s or 10 trades) instead of per-trade writes
- In-memory cache with periodic persistence
"""
import json
import time
import asyncio
import aiofiles
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional
from dataclasses import dataclass, asdict
import statistics


@dataclass
class TradeMetrics:
    """Metrics for a single trade."""
    timestamp: float
    market_ticker: str
    side: str  # 'yes' or 'no'
    entry_price: int  # cents
    exit_price: Optional[int]  # cents, None if still open
    quantity: int
    edge_at_entry: float
    pinnacle_price: float
    kalshi_price: float
    fees_paid: float  # dollars
    pnl: Optional[float]  # dollars, None if still open
    duration_seconds: Optional[float]  # None if still open
    win: Optional[bool]  # None if still open
    close_reason: Optional[str]  # 'profit', 'loss', 'timeout', 'manual'


@dataclass
class PriceRangeStats:
    """Statistics for a specific price range."""
    price_range: str  # e.g., "50-55"
    total_trades: int
    wins: int
    losses: int
    win_rate: float
    total_pnl: float
    avg_pnl_per_trade: float
    total_fees: float
    avg_edge: float
    avg_duration_seconds: float


class MetricsTracker:
    """
    Track and analyze trading performance metrics.
    
    Optimizations:
    - Async file I/O (non-blocking)
    - Batched writes (every 30s or 10 trades)
    - In-memory cache with periodic persistence
    """
    
    def __init__(
        self,
        metrics_file: str = "logs/metrics.json",
        batch_size: int = 10,
        batch_interval: float = 30.0
    ):
        self.metrics_file = Path(metrics_file)
        self.metrics_file.parent.mkdir(parents=True, exist_ok=True)
        
        self.trades: List[TradeMetrics] = []
        self.open_trades: Dict[str, TradeMetrics] = {}  # trade_id -> metrics
        
        # Batching configuration
        self.batch_size = batch_size
        self.batch_interval = batch_interval
        self.pending_writes = 0
        self.last_write_time = time.time()
        self.write_lock = asyncio.Lock()
        
        # Background task for periodic writes
        self.write_task: Optional[asyncio.Task] = None
        self.running = False
        
        # Load existing metrics synchronously at startup
        self._load_metrics_sync()
    
    def _load_metrics_sync(self):
        """Load existing metrics from file (synchronous, used at startup)."""
        if self.metrics_file.exists():
            try:
                with open(self.metrics_file, 'r') as f:
                    data = json.load(f)
                    self.trades = [TradeMetrics(**t) for t in data.get('trades', [])]
                    self.open_trades = {
                        k: TradeMetrics(**v) 
                        for k, v in data.get('open_trades', {}).items()
                    }
            except Exception as e:
                print(f"Error loading metrics: {e}")
    
    async def _save_metrics_async(self):
        """Save metrics to file asynchronously (non-blocking)."""
        async with self.write_lock:
            try:
                data = {
                    'trades': [asdict(t) for t in self.trades],
                    'open_trades': {k: asdict(v) for k, v in self.open_trades.items()},
                    'last_updated': datetime.now().isoformat()
                }
                
                # Async file write (non-blocking)
                async with aiofiles.open(self.metrics_file, 'w') as f:
                    await f.write(json.dumps(data, indent=2))
                
                self.pending_writes = 0
                self.last_write_time = time.time()
                
            except Exception as e:
                print(f"Error saving metrics: {e}")
    
    async def _maybe_write(self, force: bool = False):
        """
        Write metrics if batch threshold reached or force=True.
        
        Batching strategy:
        - Write every 10 trades (batch_size)
        - Write every 30 seconds (batch_interval)
        - Write immediately if force=True
        """
        should_write = (
            force or
            self.pending_writes >= self.batch_size or
            (time.time() - self.last_write_time) >= self.batch_interval
        )
        
        if should_write:
            await self._save_metrics_async()
    
    async def record_trade_entry(
        self,
        trade_id: str,
        market_ticker: str,
        side: str,
        entry_price: int,
        quantity: int,
        edge: float,
        pinnacle_price: float,
        kalshi_price: float
    ):
        """Record a new trade entry (async)."""
        metrics = TradeMetrics(
            timestamp=time.time(),
            market_ticker=market_ticker,
            side=side,
            entry_price=entry_price,
            exit_price=None,
            quantity=quantity,
            edge_at_entry=edge,
            pinnacle_price=pinnacle_price,
            kalshi_price=kalshi_price,
            fees_paid=0.0,
            pnl=None,
            duration_seconds=None,
            win=None,
            close_reason=None
        )
        
        self.open_trades[trade_id] = metrics
        self.pending_writes += 1
        await self._maybe_write()
    
    async def record_trade_exit(
        self,
        trade_id: str,
        exit_price: int,
        fees_paid: float,
        close_reason: str = 'manual'
    ):
        """Record a trade exit and calculate P&L (async)."""
        if trade_id not in self.open_trades:
            print(f"Warning: Trade {trade_id} not found in open trades")
            return
        
        metrics = self.open_trades.pop(trade_id)
        
        # Calculate P&L in the traded contract's own price space. Buying either
        # YES or NO profits when that contract's exit price is above entry.
        price_diff = exit_price - metrics.entry_price
        
        # P&L in dollars (prices are in cents)
        gross_pnl = (price_diff / 100.0) * metrics.quantity
        net_pnl = gross_pnl - fees_paid
        
        # Update metrics
        metrics.exit_price = exit_price
        metrics.fees_paid = fees_paid
        metrics.pnl = net_pnl
        metrics.duration_seconds = time.time() - metrics.timestamp
        metrics.win = net_pnl > 0
        metrics.close_reason = close_reason
        
        self.trades.append(metrics)
        self.pending_writes += 1
        await self._maybe_write()
    
    async def record_partial_exit(
        self,
        trade_id: str,
        exit_price: int,
        exit_size: int,
        total_size: int,
        fees_paid: float,
        pnl: float,
        close_reason: str = 'partial_exit'
    ):
        """
        Record a partial exit as a separate completed trade.
        
        This ensures each partial exit is tracked with its actual exit price
        and P&L, preventing the issue where multiple exits at different prices
        are incorrectly reported as a single exit at the final price.
        
        Args:
            trade_id: Original entry trade ID
            exit_price: Exit price for this partial close (cents)
            exit_size: Number of contracts closed in this partial exit
            total_size: Total position size before this exit
            fees_paid: Fees for this partial exit (proportionally allocated)
            pnl: Gross realized P&L for this partial exit (from PositionManager)
            close_reason: Reason for exit
        """
        if trade_id not in self.open_trades:
            print(f"Warning: Trade {trade_id} not found in open trades for partial exit")
            return
        
        original_metrics = self.open_trades[trade_id]
        net_pnl = pnl - fees_paid
        
        # Create a new trade record for this partial exit
        partial_trade = TradeMetrics(
            timestamp=original_metrics.timestamp,
            market_ticker=original_metrics.market_ticker,
            side=original_metrics.side,
            entry_price=original_metrics.entry_price,
            exit_price=exit_price,
            quantity=exit_size,
            edge_at_entry=original_metrics.edge_at_entry,
            pinnacle_price=original_metrics.pinnacle_price,
            kalshi_price=original_metrics.kalshi_price,
            fees_paid=fees_paid,
            pnl=net_pnl,
            duration_seconds=time.time() - original_metrics.timestamp,
            win=net_pnl > 0,
            close_reason=close_reason
        )
        
        self.trades.append(partial_trade)
        
        # Update the open trade to reflect remaining position
        remaining_size = round(total_size - exit_size, 2)
        if remaining_size > 0:
            # Keep the trade open with reduced quantity
            original_metrics.quantity = remaining_size
        else:
            # Fully closed, remove from open trades
            self.open_trades.pop(trade_id, None)
        
        self.pending_writes += 1
        await self._maybe_write()
    
    def get_overall_stats(self, hours: Optional[int] = None) -> Dict:
        """Get overall performance statistics."""
        trades = self._filter_trades_by_time(hours)
        
        if not trades:
            return {
                'total_trades': 0,
                'message': 'No trades in selected time period'
            }
        
        closed_trades = [t for t in trades if t.pnl is not None]
        
        if not closed_trades:
            return {
                'total_trades': len(trades),
                'open_trades': len(trades),
                'message': 'No closed trades yet'
            }
        
        wins = [t for t in closed_trades if t.win]
        losses = [t for t in closed_trades if not t.win]
        
        total_pnl = sum(t.pnl for t in closed_trades)
        total_fees = sum(t.fees_paid for t in closed_trades)
        
        return {
            'total_trades': len(closed_trades),
            'open_trades': len(self.open_trades),
            'wins': len(wins),
            'losses': len(losses),
            'win_rate': len(wins) / len(closed_trades) if closed_trades else 0,
            'total_pnl': round(total_pnl, 2),
            'total_fees': round(total_fees, 2),
            'avg_pnl_per_trade': round(total_pnl / len(closed_trades), 2),
            'avg_edge': round(statistics.mean(t.edge_at_entry for t in closed_trades), 4),
            'avg_duration_minutes': round(
                statistics.mean(t.duration_seconds for t in closed_trades) / 60, 2
            ),
            'best_trade': round(max(t.pnl for t in closed_trades), 2),
            'worst_trade': round(min(t.pnl for t in closed_trades), 2),
            'fee_to_pnl_ratio': round(
                total_fees / total_pnl if total_pnl > 0 else 0, 4
            )
        }
    
    def _filter_trades_by_time(self, hours: Optional[int]) -> List[TradeMetrics]:
        """Filter trades by time window."""
        if hours is None:
            return self.trades
        
        cutoff = time.time() - (hours * 3600)
        return [t for t in self.trades if t.timestamp >= cutoff]
    