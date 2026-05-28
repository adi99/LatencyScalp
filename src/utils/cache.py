"""
Caching utilities for market metadata and other frequently accessed data.
"""

import time
from typing import Dict, Any, Optional, List
from dataclasses import dataclass, field
from collections import OrderedDict
import asyncio

from .logger import get_logger

logger = get_logger(__name__)


@dataclass
class CacheEntry:
    """Cache entry with TTL."""
    data: Any
    timestamp: float
    ttl: float  # Time to live in seconds
    
    def is_expired(self) -> bool:
        """Check if cache entry is expired."""
        return time.time() - self.timestamp > self.ttl


class TTLCache:
    """
    Time-to-live cache with automatic expiration.
    Thread-safe for async operations.
    """
    
    def __init__(self, default_ttl: float = 300, max_size: int = 10000):
        """
        Initialize TTL cache.
        
        Args:
            default_ttl: Default time-to-live in seconds
            max_size: Maximum cache size (LRU eviction)
        """
        self.default_ttl = default_ttl
        self.max_size = max_size
        self.cache: OrderedDict[str, CacheEntry] = OrderedDict()
        self.lock = asyncio.Lock()
        
        # Statistics
        self.hits = 0
        self.misses = 0
        self.evictions = 0
    
    async def get(self, key: str) -> Optional[Any]:
        """
        Get value from cache.
        
        Args:
            key: Cache key
            
        Returns:
            Cached value or None if not found/expired
        """
        async with self.lock:
            if key not in self.cache:
                self.misses += 1
                return None
            
            entry = self.cache[key]
            
            # Check expiration
            if entry.is_expired():
                del self.cache[key]
                self.misses += 1
                return None
            
            # Move to end (LRU)
            self.cache.move_to_end(key)
            self.hits += 1
            
            return entry.data
    
    async def set(self, key: str, value: Any, ttl: Optional[float] = None):
        """
        Set value in cache.
        
        Args:
            key: Cache key
            value: Value to cache
            ttl: Time-to-live in seconds (uses default if None)
        """
        async with self.lock:
            # Evict oldest if at max size
            if len(self.cache) >= self.max_size and key not in self.cache:
                self.cache.popitem(last=False)
                self.evictions += 1
            
            entry = CacheEntry(
                data=value,
                timestamp=time.time(),
                ttl=ttl if ttl is not None else self.default_ttl
            )
            
            self.cache[key] = entry
            self.cache.move_to_end(key)
    
    async def delete(self, key: str):
        """Delete key from cache."""
        async with self.lock:
            if key in self.cache:
                del self.cache[key]
    
    async def clear(self):
        """Clear entire cache."""
        async with self.lock:
            self.cache.clear()
            self.hits = 0
            self.misses = 0
            self.evictions = 0
    
    async def cleanup_expired(self):
        """Remove all expired entries."""
        async with self.lock:
            expired_keys = [
                key for key, entry in self.cache.items()
                if entry.is_expired()
            ]
            
            for key in expired_keys:
                del self.cache[key]
            
            if expired_keys:
                logger.debug(f"Cleaned up {len(expired_keys)} expired cache entries")
    
    def get_stats(self) -> Dict[str, Any]:
        """Get cache statistics."""
        total_requests = self.hits + self.misses
        hit_rate = self.hits / total_requests if total_requests > 0 else 0
        
        return {
            'size': len(self.cache),
            'max_size': self.max_size,
            'hits': self.hits,
            'misses': self.misses,
            'hit_rate': hit_rate,
            'evictions': self.evictions
        }


class MarketMetadataCache:
    """
    Specialized cache for market metadata.
    Optimized for fast lookups and batch operations.
    """
    
    def __init__(self, ttl: float = 300):
        """
        Initialize market metadata cache.
        
        Args:
            ttl: Time-to-live for market data in seconds
        """
        self.cache = TTLCache(default_ttl=ttl, max_size=10000)
        
        # Index by ticker for fast lookup
        self.ticker_index: Dict[str, str] = {}
        
        # Index by series for batch operations
        self.series_index: Dict[str, List[str]] = {}
        
        self.lock = asyncio.Lock()
    
    async def set_market(self, market: Dict[str, Any]):
        """
        Cache market metadata.
        
        Args:
            market: Market data dictionary
        """
        ticker = market.get('ticker')
        if not ticker:
            return
        
        # Cache market data
        await self.cache.set(f"market:{ticker}", market)
        
        # Update indexes
        async with self.lock:
            self.ticker_index[ticker] = ticker
            
            series_ticker = market.get('series_ticker')
            if series_ticker:
                if series_ticker not in self.series_index:
                    self.series_index[series_ticker] = []
                if ticker not in self.series_index[series_ticker]:
                    self.series_index[series_ticker].append(ticker)
    
    async def set_markets(self, markets: List[Dict[str, Any]]):
        """
        Cache multiple markets (batch operation).
        
        Args:
            markets: List of market data dictionaries
        """
        for market in markets:
            await self.set_market(market)
        
        logger.info(f"Cached {len(markets)} markets")
    
    async def get_market(self, ticker: str) -> Optional[Dict[str, Any]]:
        """
        Get market metadata by ticker.
        
        Args:
            ticker: Market ticker
            
        Returns:
            Market data or None if not cached
        """
        return await self.cache.get(f"market:{ticker}")
    
    async def get_markets_by_series(self, series_ticker: str) -> List[Dict[str, Any]]:
        """
        Get all markets for a series.
        
        Args:
            series_ticker: Series ticker
            
        Returns:
            List of market data
        """
        async with self.lock:
            tickers = self.series_index.get(series_ticker, [])
        
        markets = []
        for ticker in tickers:
            market = await self.get_market(ticker)
            if market:
                markets.append(market)
        
        return markets
    
    async def get_all_tickers(self) -> List[str]:
        """Get all cached tickers."""
        async with self.lock:
            return list(self.ticker_index.keys())
    
    async def cleanup(self):
        """Clean up expired entries and rebuild indexes."""
        await self.cache.cleanup_expired()
        
        # Rebuild indexes
        async with self.lock:
            self.ticker_index.clear()
            self.series_index.clear()
            
            for key in list(self.cache.cache.keys()):
                if key.startswith("market:"):
                    ticker = key.split(":", 1)[1]
                    market = await self.cache.get(key)
                    
                    if market:
                        self.ticker_index[ticker] = ticker
                        
                        series_ticker = market.get('series_ticker')
                        if series_ticker:
                            if series_ticker not in self.series_index:
                                self.series_index[series_ticker] = []
                            if ticker not in self.series_index[series_ticker]:
                                self.series_index[series_ticker].append(ticker)
    
    def get_stats(self) -> Dict[str, Any]:
        """Get cache statistics."""
        stats = self.cache.get_stats()
        stats['indexed_tickers'] = len(self.ticker_index)
        stats['indexed_series'] = len(self.series_index)
        return stats


class OrderbookCache:
    """
    Cache for orderbook data with very short TTL.
    Optimized for high-frequency updates.
    """
    
    def __init__(self, ttl: float = 5):
        """
        Initialize orderbook cache.
        
        Args:
            ttl: Time-to-live in seconds (short for orderbook data)
        """
        self.cache = TTLCache(default_ttl=ttl, max_size=1000)
    
    async def set_orderbook(self, ticker: str, orderbook: Dict[str, Any]):
        """Cache orderbook data."""
        await self.cache.set(f"orderbook:{ticker}", orderbook, ttl=5)
    
    async def get_orderbook(self, ticker: str) -> Optional[Dict[str, Any]]:
        """Get cached orderbook."""
        return await self.cache.get(f"orderbook:{ticker}")
    
    async def get_best_prices(self, ticker: str, side: str = 'yes') -> tuple[Optional[int], Optional[int]]:
        """
        Get best bid/ask from cached orderbook.
        
        Args:
            ticker: Market ticker
            side: 'yes' or 'no'
            
        Returns:
            Tuple of (best_bid, best_ask) in cents
        """
        orderbook = await self.get_orderbook(ticker)
        if not orderbook:
            return None, None
        
        levels = orderbook.get(side, [])
        if not levels:
            return None, None
        
        best_bid = max((level.get('price', 0) for level in levels if level.get('type') == 'bid'), default=None)
        best_ask = min((level.get('price', 99) for level in levels if level.get('type') == 'ask'), default=None)
        
        return best_bid, best_ask


async def start_cache_cleanup_task(cache: TTLCache, interval: float = 60):
    """
    Start background task to periodically clean up expired cache entries.
    
    Args:
        cache: Cache instance to clean up
        interval: Cleanup interval in seconds
    """
    while True:
        await asyncio.sleep(interval)
        await cache.cleanup_expired()
