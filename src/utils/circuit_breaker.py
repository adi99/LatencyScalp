"""Circuit breaker pattern for handling repeated failures."""

import asyncio
from datetime import datetime, timedelta
from enum import Enum
from typing import Optional, Callable, Any
from dataclasses import dataclass, field

from src.utils.logger import get_logger

logger = get_logger(__name__)


class CircuitState(Enum):
    """Circuit breaker states."""
    CLOSED = "closed"      # Normal operation
    OPEN = "open"          # Blocking all requests
    HALF_OPEN = "half_open"  # Testing if service recovered


@dataclass
class CircuitBreakerConfig:
    """Configuration for circuit breaker."""
    failure_threshold: int = 5  # Number of failures before opening
    success_threshold: int = 2  # Number of successes to close from half-open
    timeout_seconds: int = 60   # Time to wait before trying half-open
    half_open_max_calls: int = 3  # Max calls to allow in half-open state
    
    # Optional: sliding window for failure counting
    window_seconds: Optional[int] = 300  # 5 minute window


@dataclass
class CircuitBreakerStats:
    """Statistics for circuit breaker."""
    total_calls: int = 0
    successful_calls: int = 0
    failed_calls: int = 0
    rejected_calls: int = 0
    times_opened: int = 0
    times_closed: int = 0
    current_state: str = "closed"
    last_failure_time: Optional[datetime] = None
    last_state_change: Optional[datetime] = None


class CircuitBreaker:
    """
    Circuit breaker pattern implementation.
    
    Prevents cascading failures by temporarily blocking operations
    after repeated failures.
    
    States:
    - CLOSED: Normal operation, all calls allowed
    - OPEN: All calls rejected, system is failing
    - HALF_OPEN: Testing recovery, limited calls allowed
    
    Transitions:
    - CLOSED -> OPEN: After failure_threshold consecutive failures
    - OPEN -> HALF_OPEN: After timeout_seconds elapsed
    - HALF_OPEN -> CLOSED: After success_threshold consecutive successes
    - HALF_OPEN -> OPEN: After any failure
    """
    
    def __init__(
        self,
        name: str,
        config: Optional[CircuitBreakerConfig] = None,
        on_open: Optional[Callable] = None,
        on_close: Optional[Callable] = None,
        on_half_open: Optional[Callable] = None
    ):
        """
        Initialize circuit breaker.
        
        Args:
            name: Name for logging
            config: Configuration
            on_open: Callback when circuit opens
            on_close: Callback when circuit closes
            on_half_open: Callback when circuit enters half-open
        """
        self.name = name
        self.config = config or CircuitBreakerConfig()
        self.on_open = on_open
        self.on_close = on_close
        self.on_half_open = on_half_open
        
        # State
        self._state = CircuitState.CLOSED
        self._failure_count = 0
        self._success_count = 0
        self._last_failure_time: Optional[datetime] = None
        self._last_state_change: Optional[datetime] = None
        self._half_open_calls = 0
        
        # Statistics
        self._stats = CircuitBreakerStats()
        
        # Failure timestamps for sliding window
        self._failure_timestamps: list[datetime] = []
        
        # Lock for thread safety
        self._lock = asyncio.Lock()
    
    @property
    def state(self) -> CircuitState:
        """Get current state."""
        return self._state
    
    @property
    def is_closed(self) -> bool:
        """Check if circuit is closed (normal operation)."""
        return self._state == CircuitState.CLOSED
    
    @property
    def is_open(self) -> bool:
        """Check if circuit is open (blocking calls)."""
        return self._state == CircuitState.OPEN
    
    @property
    def is_half_open(self) -> bool:
        """Check if circuit is half-open (testing recovery)."""
        return self._state == CircuitState.HALF_OPEN
    
    async def call(self, func: Callable, *args, **kwargs) -> Any:
        """
        Execute function with circuit breaker protection.
        
        Args:
            func: Function to execute
            *args: Positional arguments
            **kwargs: Keyword arguments
            
        Returns:
            Function result
            
        Raises:
            CircuitBreakerOpenError: If circuit is open
            Exception: Original exception from function
        """
        async with self._lock:
            # Check if we should allow the call
            if not await self._should_allow_call():
                self._stats.rejected_calls += 1
                raise CircuitBreakerOpenError(
                    f"Circuit breaker '{self.name}' is {self._state.value}"
                )
            
            self._stats.total_calls += 1
        
        # Execute the function
        try:
            if asyncio.iscoroutinefunction(func):
                result = await func(*args, **kwargs)
            else:
                result = func(*args, **kwargs)
            
            # Record success
            await self._on_success()
            return result
        
        except Exception as e:
            # Record failure
            await self._on_failure()
            raise
    
    async def _should_allow_call(self) -> bool:
        """
        Check if call should be allowed based on current state.
        
        Returns:
            True if call should be allowed
        """
        if self._state == CircuitState.CLOSED:
            return True
        
        if self._state == CircuitState.OPEN:
            # Check if timeout has elapsed
            if self._should_attempt_reset():
                await self._transition_to_half_open()
                return True
            return False
        
        if self._state == CircuitState.HALF_OPEN:
            # Allow limited calls in half-open state
            if self._half_open_calls < self.config.half_open_max_calls:
                self._half_open_calls += 1
                return True
            return False
        
        return False
    
    def _should_attempt_reset(self) -> bool:
        """Check if enough time has passed to attempt reset."""
        if self._last_failure_time is None:
            return True
        
        elapsed = datetime.now() - self._last_failure_time
        return elapsed.total_seconds() >= self.config.timeout_seconds
    
    async def _on_success(self):
        """Handle successful call."""
        async with self._lock:
            self._stats.successful_calls += 1
            
            if self._state == CircuitState.HALF_OPEN:
                self._success_count += 1
                
                # Check if we should close the circuit
                if self._success_count >= self.config.success_threshold:
                    await self._transition_to_closed()
    
    async def _on_failure(self):
        """Handle failed call."""
        async with self._lock:
            self._stats.failed_calls += 1
            self._failure_count += 1
            self._last_failure_time = datetime.now()
            self._stats.last_failure_time = self._last_failure_time
            
            # Add to sliding window
            if self.config.window_seconds:
                self._failure_timestamps.append(self._last_failure_time)
                self._clean_old_failures()
            
            if self._state == CircuitState.HALF_OPEN:
                # Any failure in half-open state reopens the circuit
                await self._transition_to_open()
            
            elif self._state == CircuitState.CLOSED:
                # Check if we should open the circuit
                failure_count = self._get_failure_count()
                if failure_count >= self.config.failure_threshold:
                    await self._transition_to_open()
    
    def _get_failure_count(self) -> int:
        """Get failure count (using sliding window if configured)."""
        if self.config.window_seconds:
            return len(self._failure_timestamps)
        return self._failure_count
    
    def _clean_old_failures(self):
        """Remove failures outside the sliding window."""
        if not self.config.window_seconds:
            return
        
        cutoff = datetime.now() - timedelta(seconds=self.config.window_seconds)
        self._failure_timestamps = [
            ts for ts in self._failure_timestamps
            if ts > cutoff
        ]
    
    async def _transition_to_open(self):
        """Transition to OPEN state."""
        if self._state == CircuitState.OPEN:
            return
        
        logger.warning(
            f"Circuit breaker '{self.name}' opening after "
            f"{self._get_failure_count()} failures"
        )
        
        self._state = CircuitState.OPEN
        self._last_state_change = datetime.now()
        self._stats.times_opened += 1
        self._stats.current_state = self._state.value
        self._stats.last_state_change = self._last_state_change
        
        if self.on_open:
            try:
                if asyncio.iscoroutinefunction(self.on_open):
                    await self.on_open()
                else:
                    self.on_open()
            except Exception as e:
                logger.error(f"Error in on_open callback: {e}")
    
    async def _transition_to_half_open(self):
        """Transition to HALF_OPEN state."""
        logger.info(
            f"Circuit breaker '{self.name}' entering half-open state "
            f"(testing recovery)"
        )
        
        self._state = CircuitState.HALF_OPEN
        self._last_state_change = datetime.now()
        self._success_count = 0
        self._half_open_calls = 0
        self._stats.current_state = self._state.value
        self._stats.last_state_change = self._last_state_change
        
        if self.on_half_open:
            try:
                if asyncio.iscoroutinefunction(self.on_half_open):
                    await self.on_half_open()
                else:
                    self.on_half_open()
            except Exception as e:
                logger.error(f"Error in on_half_open callback: {e}")
    
    async def _transition_to_closed(self):
        """Transition to CLOSED state."""
        logger.info(
            f"Circuit breaker '{self.name}' closing "
            f"(service recovered)"
        )
        
        self._state = CircuitState.CLOSED
        self._last_state_change = datetime.now()
        self._failure_count = 0
        self._success_count = 0
        self._failure_timestamps.clear()
        self._stats.times_closed += 1
        self._stats.current_state = self._state.value
        self._stats.last_state_change = self._last_state_change
        
        if self.on_close:
            try:
                if asyncio.iscoroutinefunction(self.on_close):
                    await self.on_close()
                else:
                    self.on_close()
            except Exception as e:
                logger.error(f"Error in on_close callback: {e}")
    
    async def reset(self):
        """Manually reset circuit breaker to closed state."""
        async with self._lock:
            logger.info(f"Manually resetting circuit breaker '{self.name}'")
            await self._transition_to_closed()
    
    async def force_open(self):
        """Manually force circuit breaker to open state."""
        async with self._lock:
            logger.warning(f"Manually opening circuit breaker '{self.name}'")
            await self._transition_to_open()
    
    def get_stats(self) -> CircuitBreakerStats:
        """Get circuit breaker statistics."""
        return self._stats
    
    def __str__(self) -> str:
        """String representation."""
        return (
            f"CircuitBreaker(name='{self.name}', "
            f"state={self._state.value}, "
            f"failures={self._get_failure_count()}/{self.config.failure_threshold})"
        )


class CircuitBreakerOpenError(Exception):
    """Raised when circuit breaker is open."""
    pass
