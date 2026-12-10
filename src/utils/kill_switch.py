"""Centralized automatic shutdown guards for live trading."""

import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, time as clock_time, timezone
from typing import Any, Deque, Dict, Iterable, Optional
from zoneinfo import ZoneInfo

# Kalshi's weekly maintenance: Thursdays 03:00-05:00 US Eastern. Its REST API
# fails and its feed goes quiet, so those health signals say nothing about
# this bot then (10 Dec 2026: three shutdowns, 03:28-04:46 ET). The window is
# widened by a few minutes on each side for clock skew and recovery.
KALSHI_MAINTENANCE_ZONE = ZoneInfo("America/New_York")
KALSHI_MAINTENANCE_WEEKDAY = 3  # Thursday
KALSHI_MAINTENANCE_START = clock_time(2, 55)
KALSHI_MAINTENANCE_END = clock_time(5, 15)


def in_kalshi_weekly_maintenance(now: Optional[float] = None) -> bool:
    """Whether ``now`` (epoch seconds) falls in Kalshi's weekly maintenance window."""
    moment = datetime.fromtimestamp(now if now is not None else time.time(), timezone.utc)
    local = moment.astimezone(KALSHI_MAINTENANCE_ZONE)
    return (local.weekday() == KALSHI_MAINTENANCE_WEEKDAY
            and KALSHI_MAINTENANCE_START <= local.time() < KALSHI_MAINTENANCE_END)


@dataclass
class KillSwitchTrip:
    """Reason a kill switch tripped."""

    reason: str
    details: str


@dataclass
class KillSwitchConfig:
    """Runtime kill switch thresholds."""

    enabled: bool = True
    max_daily_loss: float = 500.0
    window_seconds: float = 300.0
    max_unmapped_events: int = 50
    max_api_errors: int = 10
    max_orderbook_stale_rate: float = 0.25
    min_orderbook_stale_samples: int = 20
    # Distinct order books that must have been checked in the window. The rate
    # counts each book once, by its latest check: a feed-wide failure leaves
    # many books stale, while a few quiet markets checked on every alert must
    # not stop the engine (10 Dec: 14 checks of 6 quiet ITF books tripped it).
    min_orderbook_stale_books: int = 10
    # A resync that fails across the feed: this share of all followed books
    # has had no snapshot on the current connection for this long. A few
    # books that never resync (a market closing) are left to the entry guard.
    max_orderbook_resync_share: float = 0.25
    orderbook_resync_grace_seconds: float = 120.0
    max_latency_ms: float = 1000.0
    min_latency_samples: int = 10
    disconnect_grace_seconds: float = 15.0
    max_pinnodds_message_age_seconds: float = 15.0
    position_exit_grace_seconds: float = 2.0
    fill_mismatch_enabled: bool = True


class KillSwitchManager:
    """Track bot health signals and decide when live trading must stop."""

    def __init__(self, config: KillSwitchConfig):
        self.config = config
        self._unmapped_events: Deque[tuple[float, str]] = deque()
        self._unmapped_event_times: Dict[str, float] = {}
        self._unmapped_event_sequence = 0
        self._api_errors: Deque[float] = deque()
        self._orderbook_checks: Deque[tuple[float, bool, Optional[str]]] = deque()
        self._orderbook_check_sequence = 0
        self._resync_stalled_since: Optional[float] = None
        self._latencies: Deque[tuple[float, float]] = deque()
        self._disconnect_since: Dict[str, Optional[float]] = {
            "pinnodds": None,
            "kalshi": None,
        }
        self.fill_mismatch_count = 0
        self.tripped: Optional[KillSwitchTrip] = None

    def record_unmapped_event(
        self,
        *,
        now: Optional[float] = None,
        event_key: Optional[Any] = None,
    ) -> None:
        timestamp = now if now is not None else time.time()

        if event_key is None:
            event_key = f"unkeyed:{self._unmapped_event_sequence}"
            self._unmapped_event_sequence += 1
        else:
            event_key = str(event_key)

        self._unmapped_events.append((timestamp, event_key))
        self._unmapped_event_times[event_key] = timestamp

    def record_api_error(self, now: Optional[float] = None) -> None:
        self._api_errors.append(now or time.time())

    def record_orderbook_check(
        self, stale: bool, now: Optional[float] = None, ticker: Optional[str] = None,
    ) -> None:
        if ticker is None:
            # Without a ticker every check stands for its own book.
            ticker = f"unkeyed:{self._orderbook_check_sequence}"
            self._orderbook_check_sequence += 1
        self._orderbook_checks.append((now or time.time(), stale, ticker))

    def _orderbook_stale_books(self) -> tuple[int, int]:
        """(stale books, books checked) in the window, each book by its latest check."""
        latest: Dict[str, bool] = {}
        for _timestamp, stale, ticker in self._orderbook_checks:
            latest[ticker] = stale
        return sum(latest.values()), len(latest)

    def record_latency(self, latency_ms: float, now: Optional[float] = None) -> None:
        self._latencies.append((now or time.time(), float(latency_ms)))

    def record_fill_mismatch(self) -> None:
        self.fill_mismatch_count += 1

    def _prune(self, now: float) -> None:
        cutoff = now - self.config.window_seconds
        while self._unmapped_events:
            timestamp, event_key = self._unmapped_events[0]
            if timestamp >= cutoff:
                break

            self._unmapped_events.popleft()
            if self._unmapped_event_times.get(event_key) == timestamp:
                del self._unmapped_event_times[event_key]

        while (
            self._unmapped_events
            and self._unmapped_event_times.get(self._unmapped_events[0][1])
            != self._unmapped_events[0][0]
        ):
            self._unmapped_events.popleft()

        while self._api_errors and self._api_errors[0] < cutoff:
            self._api_errors.popleft()
        while self._orderbook_checks and self._orderbook_checks[0][0] < cutoff:
            self._orderbook_checks.popleft()
        while self._latencies and self._latencies[0][0] < cutoff:
            self._latencies.popleft()

    @staticmethod
    def _is_connected(value: Any) -> bool:
        return bool(value)

    def _check_resync(self, backlog: Any, now: float) -> Optional[KillSwitchTrip]:
        try:
            awaiting, total = backlog
        except (TypeError, ValueError):
            return None
        if total < self.config.min_orderbook_stale_books or awaiting / total < self.config.max_orderbook_resync_share:
            self._resync_stalled_since = None
            return None
        if self._resync_stalled_since is None:
            self._resync_stalled_since = now
        stalled = now - self._resync_stalled_since
        if stalled < self.config.orderbook_resync_grace_seconds:
            return None
        return KillSwitchTrip(
            "orderbook_resync_stalled",
            f"{awaiting}/{total} order books have had no snapshot on the current Kalshi "
            f"connection for {stalled:.0f}s (limit {self.config.max_orderbook_resync_share:.0%} "
            f"for {self.config.orderbook_resync_grace_seconds:.0f}s)",
        )

    def _check_disconnect(
        self,
        name: str,
        connected: bool,
        now: float,
    ) -> Optional[KillSwitchTrip]:
        if connected:
            self._disconnect_since[name] = None
            return None

        if self._disconnect_since[name] is None:
            self._disconnect_since[name] = now

        age = now - (self._disconnect_since[name] or now)
        if age >= self.config.disconnect_grace_seconds:
            return KillSwitchTrip(
                f"{name}_disconnected",
                f"{name} disconnected for {age:.1f}s "
                f"(threshold {self.config.disconnect_grace_seconds:.1f}s)",
            )
        return None

    def _check_stale_feed(
        self,
        name: str,
        connected: bool,
        last_message_at: Optional[float],
        max_age_seconds: float,
        now: float,
    ) -> Optional[KillSwitchTrip]:
        if not connected or last_message_at is None:
            return None

        age = now - last_message_at
        if age >= max_age_seconds:
            return KillSwitchTrip(
                f"{name}_stale",
                f"{name} last message age {age:.1f}s breached "
                f"{max_age_seconds:.1f}s",
            )
        return None

    def _check_unmanaged_positions(
        self,
        positions: Iterable[Dict[str, Any]],
        exit_managed_tickers: set[str],
        pending_exit_tickers: set[str],
        now: float,
    ) -> Optional[KillSwitchTrip]:
        unmanaged = []
        for position in positions:
            ticker = position.get("ticker")
            if not ticker:
                continue
            position_key = f"{ticker}:{position.get('side')}" if position.get("side") else ticker
            if (
                position_key in exit_managed_tickers or
                position_key in pending_exit_tickers or
                ticker in exit_managed_tickers or
                ticker in pending_exit_tickers
            ):
                continue

            entry_time = position.get("entry_time")
            if hasattr(entry_time, "timestamp"):
                age = now - entry_time.timestamp()
            else:
                age = self.config.position_exit_grace_seconds

            if age >= self.config.position_exit_grace_seconds:
                unmanaged.append(ticker)

        if unmanaged:
            return KillSwitchTrip(
                "position_not_exit_managed",
                "Open position(s) without exit monitoring: " + ", ".join(sorted(unmanaged)),
            )
        return None

    def evaluate(self, state: Dict[str, Any], now: Optional[float] = None) -> Optional[KillSwitchTrip]:
        """Return the first tripped kill switch, if any."""
        if not self.config.enabled:
            return None

        now = now if now is not None else time.time()
        self._prune(now)

        daily_pnl = float(state.get("daily_pnl") or 0.0)
        unrealized_pnl = float(state.get("unrealized_pnl") or 0.0)
        risk_pnl = daily_pnl + unrealized_pnl
        if risk_pnl <= -abs(self.config.max_daily_loss):
            self.tripped = KillSwitchTrip(
                "daily_loss_exceeded",
                f"Risk P&L ${risk_pnl:.2f} breached max loss ${self.config.max_daily_loss:.2f} "
                f"(realized=${daily_pnl:.2f}, unrealized=${unrealized_pnl:.2f})",
            )
            return self.tripped

        # During Kalshi maintenance its API errors, quiet books and dropped
        # stream are expected; entries are already paused by the exchange
        # lifecycle. Evidence gathered then is discarded so it cannot trip
        # the switch once maintenance ends. Loss, position and Pinnodds checks
        # still apply.
        kalshi_maintenance = bool(state.get("kalshi_maintenance"))
        if kalshi_maintenance:
            self._api_errors.clear()
            self._orderbook_checks.clear()
            self._disconnect_since["kalshi"] = None
            self._resync_stalled_since = None

        unmapped_event_count = len(self._unmapped_event_times)
        if unmapped_event_count >= self.config.max_unmapped_events:
            self.tripped = KillSwitchTrip(
                "too_many_unmapped_events",
                f"{unmapped_event_count} unique unmapped events in "
                f"{self.config.window_seconds:.0f}s",
            )
            return self.tripped

        if len(self._api_errors) >= self.config.max_api_errors:
            self.tripped = KillSwitchTrip(
                "too_many_api_errors",
                f"{len(self._api_errors)} API errors in {self.config.window_seconds:.0f}s",
            )
            return self.tripped

        stale_books, checked_books = self._orderbook_stale_books()
        if (len(self._orderbook_checks) >= self.config.min_orderbook_stale_samples
                and checked_books >= self.config.min_orderbook_stale_books):
            stale_rate = stale_books / checked_books
            if stale_rate >= self.config.max_orderbook_stale_rate:
                self.tripped = KillSwitchTrip(
                    "stale_orderbook_rate_high",
                    f"Orderbook stale rate {stale_rate:.1%} "
                    f"({stale_books}/{checked_books} books, {len(self._orderbook_checks)} checks) "
                    f"breached {self.config.max_orderbook_stale_rate:.1%}",
                )
                return self.tripped

        if not kalshi_maintenance:
            trip = self._check_resync(state.get("orderbook_resync"), now)
            if trip:
                self.tripped = trip
                return trip

        if len(self._latencies) >= self.config.min_latency_samples:
            latencies = sorted(latency for _, latency in self._latencies)
            p95_index = min(len(latencies) - 1, int(len(latencies) * 0.95))
            p95 = latencies[p95_index]
            if p95 >= self.config.max_latency_ms:
                self.tripped = KillSwitchTrip(
                    "latency_above_threshold",
                    f"Pipeline p95 latency {p95:.1f}ms breached "
                    f"{self.config.max_latency_ms:.1f}ms",
                )
                return self.tripped

        if self.config.fill_mismatch_enabled and self.fill_mismatch_count > 0:
            count = self.fill_mismatch_count
            self.fill_mismatch_count = 0
            self.tripped = KillSwitchTrip(
                "fill_mismatch_detected",
                f"{count} fill direction/metadata mismatch event(s)",
            )
            return self.tripped

        pinnodds_stale = self._check_stale_feed(
            "pinnodds",
            self._is_connected(state.get("pinnodds_connected")),
            state.get("pinnodds_last_message_at"),
            self.config.max_pinnodds_message_age_seconds,
            now,
        )
        if pinnodds_stale:
            self.tripped = pinnodds_stale
            return pinnodds_stale

        for name in ("pinnodds",) if kalshi_maintenance else ("pinnodds", "kalshi"):
            trip = self._check_disconnect(
                name,
                self._is_connected(state.get(f"{name}_connected")),
                now,
            )
            if trip:
                self.tripped = trip
                return trip

        trip = self._check_unmanaged_positions(
            state.get("positions") or [],
            set(state.get("exit_managed_tickers") or set()),
            set(state.get("pending_exit_tickers") or set()),
            now,
        )
        if trip:
            self.tripped = trip
            return trip

        return None
