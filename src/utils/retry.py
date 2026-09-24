"""
Exponential backoff and retry utilities for handling API errors.

Implements exponential backoff for:
- Rate limit errors (429)
- Network errors
- Temporary API failures
"""

import asyncio
import time
from typing import Callable, Any, Optional, Type, Tuple, Dict, List
from functools import wraps

from .logger import get_logger

logger = get_logger(__name__)


class RetryExhaustedError(Exception):
    """Raised when all retry attempts are exhausted."""
    pass


class RateLimitError(Exception):
    """Raised when rate limit is exceeded."""
    pass


async def exponential_backoff(
    func: Callable,
    *args,
    max_retries: int = 5,
    initial_delay: float = 1.0,
    max_delay: float = 60.0,
    multiplier: float = 2.0,
    exceptions: Tuple[Type[Exception], ...] = (Exception,),
    **kwargs
) -> Any:
    """
    Execute function with exponential backoff retry logic.
    
    Args:
        func: Async function to execute
        *args: Positional arguments for func
        max_retries: Maximum number of retry attempts
        initial_delay: Initial delay in seconds
        max_delay: Maximum delay in seconds
        multiplier: Backoff multiplier (e.g., 2.0 for doubling)
        exceptions: Tuple of exceptions to catch and retry
        **kwargs: Keyword arguments for func
        
    Returns:
        Result from func
        
    Raises:
        RetryExhaustedError: If all retries are exhausted
    """
    delay = initial_delay
    last_exception = None
    
    for attempt in range(max_retries + 1):
        try:
            # Execute function
            result = await func(*args, **kwargs)
            
            # Success - log if this was a retry
            if attempt > 0:
                logger.info(f"✓ Retry successful after {attempt} attempts")
            
            return result
        
        except exceptions as e:
            last_exception = e
            
            # Check if this is the last attempt
            if attempt >= max_retries:
                logger.error(
                    f"❌ All {max_retries} retry attempts exhausted for {func.__name__}: {e}"
                )
                raise RetryExhaustedError(
                    f"Failed after {max_retries} retries: {e}"
                ) from e
            
            # Check if this is a rate limit error (429)
            is_rate_limit = (
                "429" in str(e) or
                "rate limit" in str(e).lower() or
                "too many requests" in str(e).lower()
            )
            
            if is_rate_limit:
                logger.warning(
                    f"⚠️ Rate limit exceeded (attempt {attempt + 1}/{max_retries}), "
                    f"backing off for {delay:.1f}s"
                )
            else:
                logger.warning(
                    f"⚠️ Error in {func.__name__} (attempt {attempt + 1}/{max_retries}): {e}, "
                    f"retrying in {delay:.1f}s"
                )
            
            # Wait with exponential backoff
            await asyncio.sleep(delay)
            
            # Increase delay for next attempt
            delay = min(delay * multiplier, max_delay)
    
    # Should never reach here, but just in case
    raise RetryExhaustedError(
        f"Failed after {max_retries} retries: {last_exception}"
    )


def with_exponential_backoff(
    max_retries: int = 5,
    initial_delay: float = 1.0,
    max_delay: float = 60.0,
    multiplier: float = 2.0,
    exceptions: Tuple[Type[Exception], ...] = (Exception,)
):
    """
    Decorator for adding exponential backoff to async functions.
    
    Args:
        max_retries: Maximum number of retry attempts
        initial_delay: Initial delay in seconds
        max_delay: Maximum delay in seconds
        multiplier: Backoff multiplier
        exceptions: Tuple of exceptions to catch and retry
        
    Example:
        @with_exponential_backoff(max_retries=3, initial_delay=1.0)
        async def fetch_data():
            return await api.get_data()
    """
    def decorator(func: Callable):
        @wraps(func)
        async def wrapper(*args, **kwargs):
            return await exponential_backoff(
                func,
                *args,
                max_retries=max_retries,
                initial_delay=initial_delay,
                max_delay=max_delay,
                multiplier=multiplier,
                exceptions=exceptions,
                **kwargs
            )
        return wrapper
    return decorator


class RateLimiter:
    """
    Kalshi token-bucket rate limiter with separate read and write budgets.

    Kalshi bills authenticated API requests in tokens, not request counts. Most
    endpoints cost 10 tokens, while cheaper endpoints such as order cancellation
    and single-order reads are explicitly listed in the API docs. WebSocket
    subscriptions are not routed through this limiter.
    """

    DEFAULT_ENDPOINT_COSTS: Dict[str, float] = {
        # Write endpoints used by the bot.
        "create_order_v2": 10,
        "POST /portfolio/events/orders": 10,
        "POST /portfolio/events/orders/batched": 10,  # per order in the batch
        "cancel_order_v2": 2,
        "DELETE /portfolio/events/orders/{order_id}": 2,
        "DELETE /portfolio/events/orders/batched": 2,  # per cancel in the batch

        # Cheaper read endpoint called out by Kalshi.
        "get_order": 2,
        "GET /portfolio/orders/{order_id}": 2,
        "get_order_queue_positions": 10,
        "GET /portfolio/orders/queue_positions": 10,
    }
    
    def __init__(
        self,
        read_limit: float = 200,
        write_limit: float = 100,
        window: float = 1.0,
        read_capacity: Optional[float] = None,
        write_capacity: Optional[float] = None,
        default_cost: float = 10,
        endpoint_costs: Optional[Dict[str, float]] = None,
    ):
        """
        Initialize rate limiter.

        Args:
            read_limit: Read token refill rate per second
            write_limit: Write token refill rate per second
            window: Statistics window in seconds
            read_capacity: Maximum read tokens that can accumulate
            write_capacity: Maximum write tokens that can accumulate
            default_cost: Default token cost for endpoints not listed
            endpoint_costs: Optional endpoint-specific token costs
        """
        self.read_limit = float(read_limit)
        self.write_limit = float(write_limit)
        self.read_capacity = float(read_capacity if read_capacity is not None else read_limit)
        self.write_capacity = float(write_capacity if write_capacity is not None else write_limit)
        self.window = window
        self.default_cost = float(default_cost)

        self.endpoint_costs: Dict[str, float] = dict(self.DEFAULT_ENDPOINT_COSTS)
        if endpoint_costs:
            self.update_endpoint_costs(endpoint_costs=endpoint_costs)

        self.read_tokens = self.read_capacity
        self.write_tokens = self.write_capacity
        self._last_refill = time.monotonic()

        self.read_spend_history: List[Tuple[float, float, str]] = []
        self.write_spend_history: List[Tuple[float, float, str]] = []
        self.read_total_tokens_spent = 0.0
        self.write_total_tokens_spent = 0.0
        self.read_wait_count = 0
        self.write_wait_count = 0
        self._priority_write_waiters = 0

        self._lock = asyncio.Lock()

        logger.info(
            f"Initialized Kalshi token limiter: "
            f"read={self.read_limit:.0f} tokens/s cap={self.read_capacity:.0f}, "
            f"write={self.write_limit:.0f} tokens/s cap={self.write_capacity:.0f}, "
            f"default_cost={self.default_cost:.0f}"
        )

    def configure_limits(
        self,
        read_limit: Optional[float] = None,
        write_limit: Optional[float] = None,
        read_capacity: Optional[float] = None,
        write_capacity: Optional[float] = None,
    ):
        """
        Update token bucket refill rates and capacities from account limits.
        """
        now = time.monotonic()
        self._refill(now)

        if read_limit is not None:
            self.read_limit = float(read_limit)
        if write_limit is not None:
            self.write_limit = float(write_limit)
        if read_capacity is not None:
            self.read_capacity = float(read_capacity)
        if write_capacity is not None:
            self.write_capacity = float(write_capacity)

        self.read_tokens = min(self.read_tokens, self.read_capacity)
        self.write_tokens = min(self.write_tokens, self.write_capacity)

        logger.info(
            f"Updated Kalshi token limits: "
            f"read={self.read_limit:.0f}/s cap={self.read_capacity:.0f}, "
            f"write={self.write_limit:.0f}/s cap={self.write_capacity:.0f}"
        )

    def update_endpoint_costs(
        self,
        endpoint_costs: Optional[Dict[str, float]] = None,
        default_cost: Optional[float] = None,
    ):
        """
        Update endpoint token costs.

        Keys can be friendly names such as ``create_order_v2`` or normalized
        API route keys such as ``POST /portfolio/events/orders``.
        """
        if default_cost is not None:
            self.default_cost = float(default_cost)

        if endpoint_costs:
            for endpoint, cost in endpoint_costs.items():
                self.endpoint_costs[self._normalize_endpoint_key(endpoint)] = float(cost)

    async def acquire_read(
        self,
        endpoint: Optional[str] = None,
        *,
        method: str = "GET",
        path: Optional[str] = None,
        cost: Optional[float] = None,
        item_count: int = 1,
    ):
        """Acquire read-budget tokens for a REST read."""
        token_cost = self.get_endpoint_cost(endpoint, method=method, path=path, cost=cost, item_count=item_count)
        await self._acquire("read", token_cost, endpoint or path or "read", priority=False)

    async def acquire_write(
        self,
        endpoint: Optional[str] = None,
        *,
        method: str = "POST",
        path: Optional[str] = None,
        cost: Optional[float] = None,
        item_count: int = 1,
        priority: bool = False,
    ):
        """Acquire write-budget tokens for a REST write."""
        token_cost = self.get_endpoint_cost(endpoint, method=method, path=path, cost=cost, item_count=item_count)
        await self._acquire("write", token_cost, endpoint or path or "write", priority=priority)

    def get_endpoint_cost(
        self,
        endpoint: Optional[str] = None,
        *,
        method: str = "GET",
        path: Optional[str] = None,
        cost: Optional[float] = None,
        item_count: int = 1,
    ) -> float:
        """Return the token cost for an endpoint, multiplied by batch item count."""
        if cost is not None:
            return float(cost) * max(item_count, 1)

        keys = []
        if endpoint:
            keys.append(endpoint)
        if path:
            keys.append(f"{method.upper()} {path}")

        for key in keys:
            normalized = self._normalize_endpoint_key(key)
            if normalized in self.endpoint_costs:
                return self.endpoint_costs[normalized] * max(item_count, 1)

        return self.default_cost * max(item_count, 1)

    async def _acquire(self, bucket: str, cost: float, endpoint: str, priority: bool):
        if cost <= 0:
            return

        if bucket == "write" and priority:
            self._priority_write_waiters += 1

        try:
            while True:
                wait_time = 0.0
                async with self._lock:
                    now = time.monotonic()
                    self._refill(now)
                    self._trim_history(now)

                    tokens = self.read_tokens if bucket == "read" else self.write_tokens
                    capacity = self.read_capacity if bucket == "read" else self.write_capacity
                    refill_rate = self.read_limit if bucket == "read" else self.write_limit

                    if cost > capacity:
                        if bucket == "read":
                            self.read_capacity = cost
                            self.read_tokens = min(self.read_tokens, self.read_capacity)
                            capacity = self.read_capacity
                        else:
                            self.write_capacity = cost
                            self.write_tokens = min(self.write_tokens, self.write_capacity)
                            capacity = self.write_capacity
                        logger.debug(
                            f"Raised {bucket} token capacity to {capacity:.0f} "
                            f"for endpoint cost {cost:.0f}"
                        )

                    normal_write_blocked = (
                        bucket == "write" and
                        not priority and
                        self._priority_write_waiters > 0
                    )

                    if tokens >= cost and not normal_write_blocked:
                        if bucket == "read":
                            self.read_tokens -= cost
                            self.read_total_tokens_spent += cost
                            self.read_spend_history.append((now, cost, endpoint))
                        else:
                            self.write_tokens -= cost
                            self.write_total_tokens_spent += cost
                            self.write_spend_history.append((now, cost, endpoint))
                        return

                    if normal_write_blocked:
                        wait_time = 0.01
                    elif refill_rate <= 0:
                        raise RateLimitError(f"{bucket} token refill rate must be positive")
                    else:
                        wait_time = max((cost - tokens) / refill_rate, 0.001)

                    if bucket == "read":
                        self.read_wait_count += 1
                    else:
                        self.write_wait_count += 1

                logger.debug(
                    f"Waiting {wait_time:.3f}s for {bucket} tokens: "
                    f"endpoint={endpoint}, cost={cost:.0f}"
                )
                await asyncio.sleep(wait_time)
        finally:
            if bucket == "write" and priority:
                self._priority_write_waiters = max(0, self._priority_write_waiters - 1)

    def _refill(self, now: float):
        elapsed = max(now - self._last_refill, 0.0)
        if elapsed <= 0:
            return

        self.read_tokens = min(self.read_capacity, self.read_tokens + elapsed * self.read_limit)
        self.write_tokens = min(self.write_capacity, self.write_tokens + elapsed * self.write_limit)
        self._last_refill = now

    def _trim_history(self, now: float):
        self.read_spend_history = [
            item for item in self.read_spend_history
            if now - item[0] < self.window
        ]
        self.write_spend_history = [
            item for item in self.write_spend_history
            if now - item[0] < self.window
        ]

    @staticmethod
    def _normalize_endpoint_key(endpoint: str) -> str:
        if " " not in endpoint:
            return endpoint

        method, path = endpoint.split(" ", 1)
        path = path.strip()
        prefix = "/trade-api/v2"
        if path.startswith(prefix):
            path = path[len(prefix):] or "/"
        return f"{method.upper()} {path}"

    def get_stats(self) -> dict:
        """
        Get rate limiter statistics.

        Note: This method doesn't acquire the lock for performance reasons.
        Statistics may be slightly stale but are eventually consistent.
        """
        current_time = time.monotonic()
        self._refill(current_time)
        self._trim_history(current_time)

        recent_read_tokens = sum(cost for _, cost, _ in self.read_spend_history)
        recent_write_tokens = sum(cost for _, cost, _ in self.write_spend_history)

        return {
            'read_requests': recent_read_tokens,
            'read_limit': self.read_limit,
            'read_utilization': recent_read_tokens / self.read_limit if self.read_limit > 0 else 0,
            'read_tokens_available': self.read_tokens,
            'read_token_capacity': self.read_capacity,
            'read_total_tokens_spent': self.read_total_tokens_spent,
            'read_wait_count': self.read_wait_count,
            'write_requests': recent_write_tokens,
            'write_limit': self.write_limit,
            'write_utilization': recent_write_tokens / self.write_limit if self.write_limit > 0 else 0,
            'write_tokens_available': self.write_tokens,
            'write_token_capacity': self.write_capacity,
            'write_total_tokens_spent': self.write_total_tokens_spent,
            'write_wait_count': self.write_wait_count,
            'default_cost': self.default_cost,
        }


async def retry_on_rate_limit(
    func: Callable,
    *args,
    max_retries: int = 5,
    **kwargs
) -> Any:
    """
    Retry function specifically for rate limit errors (429).
    
    Uses exponential backoff with longer delays for rate limits.
    
    Args:
        func: Async function to execute
        *args: Positional arguments
        max_retries: Maximum retry attempts
        **kwargs: Keyword arguments
        
    Returns:
        Result from func
    """
    return await exponential_backoff(
        func,
        *args,
        max_retries=max_retries,
        initial_delay=2.0,  # Longer initial delay for rate limits
        max_delay=120.0,    # Longer max delay
        multiplier=2.0,
        **kwargs
    )


def is_retryable_error(exception: Exception) -> bool:
    """
    Check if an error is retryable.
    
    Args:
        exception: Exception to check
        
    Returns:
        True if error is retryable
    """
    error_str = str(exception).lower()
    
    # Rate limit errors (always retryable)
    if "429" in error_str or "rate limit" in error_str or "too many requests" in error_str:
        return True
    
    # Network errors (retryable)
    if any(keyword in error_str for keyword in [
        "timeout",
        "connection",
        "network",
        "unreachable",
        "refused"
    ]):
        return True
    
    # Temporary server errors (retryable)
    if any(code in error_str for code in ["500", "502", "503", "504"]):
        return True
    
    # Client errors (not retryable)
    if any(code in error_str for code in ["400", "401", "403", "404"]):
        return False
    
    # Unknown errors (retryable by default)
    return True


class BackoffStrategy:
    """
    Configurable backoff strategy.
    
    Supports:
    - Exponential backoff
    - Linear backoff
    - Constant backoff
    """
    
    def __init__(
        self,
        strategy: str = "exponential",
        initial_delay: float = 1.0,
        max_delay: float = 60.0,
        multiplier: float = 2.0
    ):
        """
        Initialize backoff strategy.
        
        Args:
            strategy: "exponential", "linear", or "constant"
            initial_delay: Initial delay in seconds
            max_delay: Maximum delay in seconds
            multiplier: Multiplier for exponential/linear backoff
        """
        self.strategy = strategy
        self.initial_delay = initial_delay
        self.max_delay = max_delay
        self.multiplier = multiplier
    
    def get_delay(self, attempt: int) -> float:
        """
        Get delay for a given attempt.
        
        Args:
            attempt: Attempt number (0-indexed)
            
        Returns:
            Delay in seconds
        """
        if self.strategy == "exponential":
            delay = self.initial_delay * (self.multiplier ** attempt)
        elif self.strategy == "linear":
            delay = self.initial_delay + (self.multiplier * attempt)
        elif self.strategy == "constant":
            delay = self.initial_delay
        else:
            raise ValueError(f"Unknown strategy: {self.strategy}")
        
        return min(delay, self.max_delay)
