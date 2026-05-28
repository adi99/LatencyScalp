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
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional
from dataclasses import dataclass, asdict
from collections import defaultdict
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
    
    async def start_background_writer(self):
        """Start background task for periodic metric writes."""
        self.running = True
        self.write_task = asyncio.create_task(self._background_write_loop())
    
    async def stop_background_writer(self):
        """Stop background writer and flush pending writes."""
        self.running = False
        
        if self.write_task:
            self.write_task.cancel()
            try:
                await self.write_task
            except asyncio.CancelledError:
                pass
        
        # Flush any pending writes
        if self.pending_writes > 0:
            await self._save_metrics_async()
    
    async def _background_write_loop(self):
        """Background loop for periodic metric writes."""
        while self.running:
            try:
                await asyncio.sleep(self.batch_interval)
                await self._maybe_write()
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"Error in background write loop: {e}")
    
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
        remaining_size = total_size - exit_size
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
    
    def get_price_range_stats(
        self, 
        hours: Optional[int] = None,
        range_size: int = 5
    ) -> List[PriceRangeStats]:
        """Get statistics broken down by price ranges."""
        trades = self._filter_trades_by_time(hours)
        closed_trades = [t for t in trades if t.pnl is not None]
        
        if not closed_trades:
            return []
        
        # Group trades by price range
        range_groups = defaultdict(list)
        for trade in closed_trades:
            # Use entry price to determine range
            range_start = (trade.entry_price // range_size) * range_size
            range_end = range_start + range_size
            range_key = f"{range_start}-{range_end}"
            range_groups[range_key].append(trade)
        
        # Calculate stats for each range
        stats = []
        for range_key, range_trades in sorted(range_groups.items()):
            wins = [t for t in range_trades if t.win]
            losses = [t for t in range_trades if not t.win]
            
            total_pnl = sum(t.pnl for t in range_trades)
            total_fees = sum(t.fees_paid for t in range_trades)
            
            stats.append(PriceRangeStats(
                price_range=range_key,
                total_trades=len(range_trades),
                wins=len(wins),
                losses=len(losses),
                win_rate=len(wins) / len(range_trades),
                total_pnl=round(total_pnl, 2),
                avg_pnl_per_trade=round(total_pnl / len(range_trades), 2),
                total_fees=round(total_fees, 2),
                avg_edge=round(statistics.mean(t.edge_at_entry for t in range_trades), 4),
                avg_duration_seconds=round(
                    statistics.mean(t.duration_seconds for t in range_trades), 2
                )
            ))
        
        return stats
    
    def get_edge_threshold_analysis(
        self, 
        hours: Optional[int] = None
    ) -> Dict:
        """Analyze performance by edge threshold to help optimize settings."""
        trades = self._filter_trades_by_time(hours)
        closed_trades = [t for t in trades if t.pnl is not None]
        
        if not closed_trades:
            return {'message': 'No closed trades to analyze'}
        
        # Group by edge buckets
        edge_buckets = {
            '0.01-0.02': [],
            '0.02-0.03': [],
            '0.03-0.05': [],
            '0.05-0.10': [],
            '0.10+': []
        }
        
        for trade in closed_trades:
            edge = trade.edge_at_entry
            if edge < 0.02:
                edge_buckets['0.01-0.02'].append(trade)
            elif edge < 0.03:
                edge_buckets['0.02-0.03'].append(trade)
            elif edge < 0.05:
                edge_buckets['0.03-0.05'].append(trade)
            elif edge < 0.10:
                edge_buckets['0.05-0.10'].append(trade)
            else:
                edge_buckets['0.10+'].append(trade)
        
        analysis = {}
        for bucket_name, bucket_trades in edge_buckets.items():
            if not bucket_trades:
                continue
            
            wins = [t for t in bucket_trades if t.win]
            total_pnl = sum(t.pnl for t in bucket_trades)
            
            analysis[bucket_name] = {
                'trades': len(bucket_trades),
                'win_rate': round(len(wins) / len(bucket_trades), 3),
                'total_pnl': round(total_pnl, 2),
                'avg_pnl': round(total_pnl / len(bucket_trades), 2),
                'avg_fees': round(
                    sum(t.fees_paid for t in bucket_trades) / len(bucket_trades), 2
                )
            }
        
        return analysis
    
    def get_recent_trades(self, count: int = 10) -> List[Dict]:
        """Get the most recent trades."""
        recent = sorted(self.trades, key=lambda t: t.timestamp, reverse=True)[:count]
        return [
            {
                'time': datetime.fromtimestamp(t.timestamp).strftime('%Y-%m-%d %H:%M:%S'),
                'market': t.market_ticker,
                'side': t.side,
                'entry': t.entry_price,
                'exit': t.exit_price,
                'edge': round(t.edge_at_entry, 4),
                'pnl': round(t.pnl, 2) if t.pnl else None,
                'fees': round(t.fees_paid, 2),
                'duration_min': round(t.duration_seconds / 60, 1) if t.duration_seconds else None,
                'result': 'WIN' if t.win else 'LOSS' if t.win is False else 'OPEN'
            }
            for t in recent
        ]
    
    def _filter_trades_by_time(self, hours: Optional[int]) -> List[TradeMetrics]:
        """Filter trades by time window."""
        if hours is None:
            return self.trades
        
        cutoff = time.time() - (hours * 3600)
        return [t for t in self.trades if t.timestamp >= cutoff]
    
    def print_summary(self, hours: Optional[int] = None):
        """Print a formatted summary of performance."""
        time_str = f"Last {hours} hours" if hours else "All time"
        print(f"\n{'='*60}")
        print(f"PERFORMANCE SUMMARY - {time_str}")
        print(f"{'='*60}\n")
        
        # Overall stats
        stats = self.get_overall_stats(hours)
        print("OVERALL PERFORMANCE:")
        for key, value in stats.items():
            if key != 'message':
                print(f"  {key.replace('_', ' ').title()}: {value}")
        
        # Price range breakdown
        print(f"\n{'='*60}")
        print("PERFORMANCE BY PRICE RANGE:")
        print(f"{'='*60}")
        price_stats = self.get_price_range_stats(hours)
        
        if price_stats:
            print(f"\n{'Range':<12} {'Trades':<8} {'Win%':<8} {'P&L':<10} {'Avg P&L':<10} {'Avg Edge':<10}")
            print("-" * 60)
            for stat in price_stats:
                print(
                    f"{stat.price_range:<12} "
                    f"{stat.total_trades:<8} "
                    f"{stat.win_rate*100:<7.1f}% "
                    f"${stat.total_pnl:<9.2f} "
                    f"${stat.avg_pnl_per_trade:<9.2f} "
                    f"{stat.avg_edge:<10.4f}"
                )
        
        # Edge threshold analysis
        print(f"\n{'='*60}")
        print("PERFORMANCE BY EDGE THRESHOLD:")
        print(f"{'='*60}")
        edge_analysis = self.get_edge_threshold_analysis(hours)
        
        if 'message' not in edge_analysis:
            print(f"\n{'Edge Range':<15} {'Trades':<8} {'Win%':<8} {'P&L':<10} {'Avg P&L':<10}")
            print("-" * 60)
            for edge_range, data in edge_analysis.items():
                print(
                    f"{edge_range:<15} "
                    f"{data['trades']:<8} "
                    f"{data['win_rate']*100:<7.1f}% "
                    f"${data['total_pnl']:<9.2f} "
                    f"${data['avg_pnl']:<9.2f}"
                )
        
        # Recent trades
        print(f"\n{'='*60}")
        print("RECENT TRADES:")
        print(f"{'='*60}\n")
        recent = self.get_recent_trades(5)
        for trade in recent:
            print(f"{trade['time']} | {trade['market']:<20} | "
                  f"{trade['side']:<3} | Edge: {trade['edge']:.4f} | "
                  f"P&L: ${trade['pnl']:>6.2f} | {trade['result']}")
        
        print(f"\n{'='*60}\n")
