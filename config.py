"""Configuration management for Kalshi latency bot."""

import os
import sys
from pathlib import Path
from typing import List, Optional
from urllib.parse import urlparse
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent

# Load the project's environment file explicitly so relative runtime config works
# even when commands are launched from another working directory.
load_dotenv(PROJECT_ROOT / ".env")


def _derive_kalshi_ws_url(rest_url: str) -> str:
    if "demo" in (rest_url or "").lower():
        return "wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2"
    return "wss://external-api-ws.kalshi.com/trade-api/ws/v2"


def _resolve_project_path(path_value: Optional[str]) -> Optional[Path]:
    if not path_value:
        return None

    path = Path(path_value).expanduser()
    if path.is_absolute():
        return path
    return PROJECT_ROOT / path


def _looks_like_placeholder(value: Optional[str]) -> bool:
    """Reject example credentials before making authenticated network calls."""
    normalized = (value or "").strip().lower()
    return normalized.startswith((
        "your-",
        "your_",
        "replace-me",
        "replace_me",
        "changeme",
        "example-",
        "example_",
    ))


def _resolve_ledger_url(url: str) -> str:
    prefix = "sqlite+aiosqlite:///"
    if not url.startswith(prefix):
        return url
    database_path = Path(url[len(prefix):]).expanduser()
    if not database_path.is_absolute():
        database_path = PROJECT_ROOT / database_path
    return f"{prefix}{database_path.resolve().as_posix()}"


class Config:
    """Application configuration."""

    _LEGACY_DRY_RUN = os.getenv("DRY_RUN", "true").lower() == "true"
    OPERATING_MODE = os.getenv(
        "OPERATING_MODE", "shadow" if _LEGACY_DRY_RUN else "live"
    ).strip().lower()
    INSTANCE_ROLE = os.getenv("INSTANCE_ROLE", "writer").strip().lower()
    DRY_RUN = OPERATING_MODE in {"shadow", "replay"}
    SUBMISSIONS_ENABLED = INSTANCE_ROLE == "writer" and OPERATING_MODE in {"live", "demo"}
    
    # Kalshi API
    KALSHI_API_KEY_ID = os.getenv("KALSHI_API_KEY_ID")
    KALSHI_PRIVATE_KEY_PATH_RAW = os.getenv("KALSHI_PRIVATE_KEY_PATH", "./kalshi-private-key.pem")
    KALSHI_PRIVATE_KEY_PATH_RESOLVED = _resolve_project_path(KALSHI_PRIVATE_KEY_PATH_RAW)
    KALSHI_PRIVATE_KEY_PATH = (
        str(KALSHI_PRIVATE_KEY_PATH_RESOLVED)
        if KALSHI_PRIVATE_KEY_PATH_RESOLVED is not None
        else ""
    )
    KALSHI_BASE_URL = os.getenv(
        "KALSHI_BASE_URL",
        (
            "https://external-api.demo.kalshi.co/trade-api/v2"
            if OPERATING_MODE == "demo"
            else "https://external-api.kalshi.com/trade-api/v2"
        )
    ).rstrip("/")
    KALSHI_WS_URL = os.getenv("KALSHI_WS_URL", _derive_kalshi_ws_url(KALSHI_BASE_URL)).rstrip("/")
    # Live deployments must use a dedicated strategy subaccount and an existing
    # exchange order group. The API key should be restricted to that subaccount.
    KALSHI_SUBACCOUNT = int(os.getenv("KALSHI_SUBACCOUNT", "0"))
    KALSHI_ORDER_GROUP_ID = os.getenv("KALSHI_ORDER_GROUP_ID", "").strip() or None
    KALSHI_ORDER_GROUP_CONTRACT_LIMIT = int(os.getenv("KALSHI_ORDER_GROUP_CONTRACT_LIMIT", "100"))
    
    # Pinnodds API
    PINNODDS_API_KEY = os.getenv("PINNODDS_API_KEY")
    PINNODDS_SSE_URL = os.getenv(
        "PINNODDS_SSE_URL",
        "https://pinnodds.com/odds-drop-prematch",
    ).rstrip("/")
    PINNODDS_DROP_BOOK_COHERENCE_SECONDS = float(
        os.getenv("PINNODDS_DROP_BOOK_COHERENCE_SECONDS", "10")
    )
    
    # Pinnodds feed circuit breaker
    # Maximum concurrent callback tasks before dropping events to prevent memory exhaustion
    PINNODDS_MAX_CONCURRENT_TASKS = int(os.getenv("PINNODDS_MAX_CONCURRENT_TASKS", "1000"))
    
    # Pinnodds feed semaphore (concurrency control)
    # Limits concurrent callback execution to prevent memory pressure
    # Lower than max_concurrent_tasks to provide backpressure before circuit opens
    # Default: 100 (allows controlled parallelism while preventing overload)
    PINNODDS_MAX_CONCURRENT_CALLBACKS = int(os.getenv("PINNODDS_MAX_CONCURRENT_CALLBACKS", "100"))
    
    # Trading Parameters
    # CRITICAL: Set conservatively! Round-trip fees at 50¢ = 8% of cost
    # Recommended: Start at 5-8% minimum edge, adjust based on results
    MIN_EDGE_THRESHOLD = float(os.getenv("MIN_EDGE_THRESHOLD", "0.05"))  # 5% minimum edge
    MAX_POSITION_SIZE = int(os.getenv("MAX_POSITION_SIZE", "100"))
    MAX_TOTAL_EXPOSURE = int(os.getenv("MAX_TOTAL_EXPOSURE", "1000"))
    # User-friendly aliases are resolved to Pinnodds dropping-odds sport_id values.
    SPORTS_TO_MONITOR = os.getenv("SPORTS_TO_MONITOR", "NFL,NBA,MLB,NHL").split(",")
    ALLOW_MEDIUM_CONFIDENCE_TRADES = (
        os.getenv("ALLOW_MEDIUM_CONFIDENCE_TRADES", "false").lower() == "true"
    )
    ALLOW_TIER1_AMBIGUOUS_ORDERING_MATCH = (
        os.getenv("ALLOW_TIER1_AMBIGUOUS_ORDERING_MATCH", "false").lower() == "true"
    )
    
    # Vig Removal (CRITICAL: Pinnacle odds include ~2% vig)
    REMOVE_VIG = os.getenv("REMOVE_VIG", "true").lower() == "true"  # Always remove vig
    DEVIG_METHOD = os.getenv("DEVIG_METHOD", "multiplicative")  # multiplicative, power, additive
    PINNACLE_TYPICAL_VIG = float(os.getenv("PINNACLE_TYPICAL_VIG", "0.02"))  # 2% typical vig
    
    # Opportunity Scoring (selective execution due to rate limits)
    MIN_OPPORTUNITY_SCORE = float(os.getenv("MIN_OPPORTUNITY_SCORE", "0.6"))  # Minimum score to execute (0-1)
    MAX_TRACKED_OPPORTUNITIES = int(os.getenv("MAX_TRACKED_OPPORTUNITIES", "100"))  # Max opportunities to track
    OPPORTUNITY_TTL_SECONDS = float(os.getenv("OPPORTUNITY_TTL_SECONDS", "5.0"))  # Opportunity time-to-live
    SELECTIVE_EXECUTION = os.getenv("SELECTIVE_EXECUTION", "true").lower() == "true"  # Only execute best opportunities
    SELECTIVE_EXECUTION_FLUSH_INTERVAL_SECONDS = float(
        os.getenv("SELECTIVE_EXECUTION_FLUSH_INTERVAL_SECONDS", "0.10")
    )
    SELECTIVE_EXECUTION_MAX_PER_FLUSH = int(os.getenv("SELECTIVE_EXECUTION_MAX_PER_FLUSH", "1"))
    
    # Liquidity Filtering
    MIN_DAILY_VOLUME = float(os.getenv("MIN_DAILY_VOLUME", "10000"))  # Minimum $10,000 daily volume
    MIN_ORDERBOOK_DEPTH = int(os.getenv("MIN_ORDERBOOK_DEPTH", "50"))  # Minimum 50 contracts at best price
    MIN_SPREAD_LEVELS = int(os.getenv("MIN_SPREAD_LEVELS", "3"))  # Minimum 3 price levels in orderbook
    MAX_BID_ASK_SPREAD = float(os.getenv("MAX_BID_ASK_SPREAD", "0.05"))  # Maximum 5 cent spread
    
    # Exit Strategy Parameters (Latency Arbitrage)
    EXIT_MONITOR_INTERVAL = float(os.getenv("EXIT_MONITOR_INTERVAL", "0.5"))  # Check positions every 500ms
    MIN_HOLD_TIME_SECONDS = float(os.getenv("MIN_HOLD_TIME_SECONDS", "2.0"))  # Minimum hold time (let Kalshi catch up)
    MAX_HOLD_TIME_SECONDS = float(os.getenv("MAX_HOLD_TIME_SECONDS", "60.0"))  # Maximum hold time before forced exit
    
    # Exit Conditions
    # Target: Exit when Kalshi price converges to within X cents of Pinnacle fair value
    CONVERGENCE_THRESHOLD_CENTS = int(os.getenv("CONVERGENCE_THRESHOLD_CENTS", "2"))  # Exit when within 2 cents of target
    
    # Stop Loss: Exit if price moves against us
    MAX_LOSS_CENTS = int(os.getenv("MAX_LOSS_CENTS", "5"))  # Maximum loss in cents before stop loss
    
    # Minimum profit after fees to consider exit
    MIN_NET_PROFIT_DOLLARS = float(os.getenv("MIN_NET_PROFIT_DOLLARS", "0.25"))  # Minimum $0.25 profit after fees
    
    # Slippage tolerance for exit orders
    EXIT_SLIPPAGE_CENTS = int(os.getenv("EXIT_SLIPPAGE_CENTS", "1"))  # Allow 1 cent slippage on exits
    
    # Fee Structure (Kalshi parabolic fee: 0.07 × P × (1-P) per side)
    # Formula: Fee = 0.07 × Price × (1 - Price) per side
    # CRITICAL: This bot ALWAYS uses round-trip fees (buy + sell)!
    # Formula: Fee per side = 0.07 × Price × (1 - Price)
    # Round-trip fee = 2 × one-way fee
    # Maximum taker fee: $0.04 round-trip ($0.02 per side) at 50¢
    # Maximum maker fee: $0.02 round-trip ($0.01 per side) at 50¢
    # Minimum fee: $0.00 at extreme prices (<2¢ or >98¢)
    
    # Parabolic fee formula coefficients
    KALSHI_FEE_COEFFICIENT = float(os.getenv("KALSHI_FEE_COEFFICIENT", "0.07"))  # 7% coefficient for takers
    KALSHI_MAKER_FEE_COEFFICIENT = float(os.getenv("KALSHI_MAKER_FEE_COEFFICIENT", "0.0175"))  # 1.75% for makers (25% of taker)
    
    # Fee limits and zones. Conservative default disables fee-free pricing
    # because the general schedule still charges at $0.01/$0.99.
    KALSHI_MAX_FEE = float(os.getenv("KALSHI_MAX_FEE", "0.02"))  # Maximum $0.02 per side
    KALSHI_MIN_FEE = float(os.getenv("KALSHI_MIN_FEE", "0.00"))  # Minimum $0.00 per side
    KALSHI_FEE_FREE_MIN_PRICE = int(os.getenv("KALSHI_FEE_FREE_MIN_PRICE", "0"))
    KALSHI_FEE_FREE_MAX_PRICE = int(os.getenv("KALSHI_FEE_FREE_MAX_PRICE", "100"))
    MIN_PROFIT_AFTER_FEES = float(os.getenv("MIN_PROFIT_AFTER_FEES", "0.01"))  # Minimum $0.01 profit per contract
    
    # Risk Management
    MAX_DAILY_LOSS = float(os.getenv("MAX_DAILY_LOSS", "500"))
    MAX_CORRELATED_EXPOSURE = float(os.getenv("MAX_CORRELATED_EXPOSURE", "300"))
    STOP_LOSS_THRESHOLD = float(os.getenv("STOP_LOSS_THRESHOLD", "-100"))
    MAX_OPEN_ORDER_NOTIONAL = float(os.getenv("MAX_OPEN_ORDER_NOTIONAL", "500"))
    MAX_OPEN_ORDER_COUNT = int(os.getenv("MAX_OPEN_ORDER_COUNT", "10"))
    MAX_CONTRACTS_PER_MINUTE = int(os.getenv("MAX_CONTRACTS_PER_MINUTE", "250"))
    MAX_TURNOVER_DOLLARS = float(os.getenv("MAX_TURNOVER_DOLLARS", "5000"))
    TURNOVER_WINDOW_SECONDS = float(os.getenv("TURNOVER_WINDOW_SECONDS", "86400"))

    # Kill Switches
    KILL_SWITCH_ENABLED = os.getenv("KILL_SWITCH_ENABLED", "true").lower() == "true"
    KILL_SWITCH_CHECK_INTERVAL_SECONDS = float(os.getenv("KILL_SWITCH_CHECK_INTERVAL_SECONDS", "1.0"))
    KILL_SWITCH_WINDOW_SECONDS = float(os.getenv("KILL_SWITCH_WINDOW_SECONDS", "300"))
    MAX_UNMAPPED_EVENTS = int(os.getenv("MAX_UNMAPPED_EVENTS", "50"))
    MAX_API_ERRORS = int(os.getenv("MAX_API_ERRORS", "10"))
    MAX_ORDERBOOK_STALE_RATE = float(os.getenv("MAX_ORDERBOOK_STALE_RATE", "0.25"))
    MIN_ORDERBOOK_STALE_SAMPLES = int(os.getenv("MIN_ORDERBOOK_STALE_SAMPLES", "20"))
    MAX_PIPELINE_LATENCY_MS = float(os.getenv("MAX_PIPELINE_LATENCY_MS", "1000"))
    MIN_LATENCY_SAMPLES = int(os.getenv("MIN_LATENCY_SAMPLES", "10"))
    DISCONNECT_GRACE_SECONDS = float(os.getenv("DISCONNECT_GRACE_SECONDS", "15"))
    PINNODDS_STALENESS_SECONDS = float(os.getenv("PINNODDS_STALENESS_SECONDS", str(DISCONNECT_GRACE_SECONDS)))
    POSITION_EXIT_MANAGEMENT_GRACE_SECONDS = float(os.getenv("POSITION_EXIT_MANAGEMENT_GRACE_SECONDS", "2"))
    FILL_MISMATCH_KILL_SWITCH = os.getenv("FILL_MISMATCH_KILL_SWITCH", "true").lower() == "true"
    
    # Execution Settings
    ORDER_TIMEOUT_SECONDS = int(os.getenv("ORDER_TIMEOUT_SECONDS", "5"))
    MAX_SLIPPAGE_PERCENT = float(os.getenv("MAX_SLIPPAGE_PERCENT", "0.01"))
    RECHECK_INTERVAL_MS = int(os.getenv("RECHECK_INTERVAL_MS", "100"))
    RECONCILIATION_INTERVAL_SECONDS = float(os.getenv("RECONCILIATION_INTERVAL_SECONDS", "5"))
    RECONCILIATION_LAG_TIMEOUT_SECONDS = float(os.getenv("RECONCILIATION_LAG_TIMEOUT_SECONDS", "5"))
    RECONCILIATION_LAG_POLL_SECONDS = float(os.getenv("RECONCILIATION_LAG_POLL_SECONDS", "0.25"))
    RECONCILIATION_MAX_FAILURES = int(os.getenv("RECONCILIATION_MAX_FAILURES", "3"))
    RECONCILIATION_FILL_LIMIT = int(os.getenv("RECONCILIATION_FILL_LIMIT", "1000"))
    
    # Logging
    LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
    LOG_FILE = os.getenv("LOG_FILE", "./logs/bot.log")
    # PostgreSQL is recommended for live deployment. The SQLite default keeps
    # local dry runs self-contained while using the identical ledger API.
    LEDGER_DATABASE_URL = _resolve_ledger_url(os.getenv(
        "LEDGER_DATABASE_URL",
        "sqlite+aiosqlite:///./data/ledger.db",
    ))
    CONTROL_PLANE_ENABLED = os.getenv("CONTROL_PLANE_ENABLED", "false").lower() == "true"
    CONTROL_PLANE_HOST = os.getenv("CONTROL_PLANE_HOST", "127.0.0.1")
    CONTROL_PLANE_PORT = int(os.getenv("CONTROL_PLANE_PORT", "9090"))
    CONTROL_PLANE_TOKEN = os.getenv("CONTROL_PLANE_TOKEN", "")
    MIN_DISK_FREE_BYTES = int(os.getenv("MIN_DISK_FREE_BYTES", str(1024 ** 3)))
    WRITER_LEASE_KEY = os.getenv("WRITER_LEASE_KEY", "").strip() or None
    WRITER_LEASE_TTL_SECONDS = float(os.getenv("WRITER_LEASE_TTL_SECONDS", "15"))
    WRITER_LEASE_RENEW_INTERVAL_SECONDS = float(os.getenv("WRITER_LEASE_RENEW_INTERVAL_SECONDS", "5"))
    EVENT_CAPTURE_ENABLED = os.getenv("EVENT_CAPTURE_ENABLED", "true").lower() == "true"
    REPLAY_CAPTURE_SESSION_ID = os.getenv("REPLAY_CAPTURE_SESSION_ID", "").strip() or None
    REPLAY_STRATEGY_FACTORY = os.getenv("REPLAY_STRATEGY_FACTORY", "").strip() or None
    
    # Advanced Settings
    ENABLE_LIVE_BETTING = os.getenv("ENABLE_LIVE_BETTING", "false").lower() == "true"
    MIN_TIME_TO_EVENT_MINUTES = int(os.getenv("MIN_TIME_TO_EVENT_MINUTES", "30"))
    MAX_CONCURRENT_ORDERS = int(os.getenv("MAX_CONCURRENT_ORDERS", "10"))
    WEBSOCKET_RECONNECT_DELAY = int(os.getenv("WEBSOCKET_RECONNECT_DELAY", "5"))
    
    # Rate Limiting (Kalshi token buckets; account limits are refreshed on connect)
    # Most REST endpoints cost 10 tokens. WebSocket market data does not use this budget.
    KALSHI_READ_RATE_LIMIT = int(os.getenv("KALSHI_READ_TOKEN_LIMIT", os.getenv("KALSHI_READ_RATE_LIMIT", "200")))
    KALSHI_WRITE_RATE_LIMIT = int(os.getenv("KALSHI_WRITE_TOKEN_LIMIT", os.getenv("KALSHI_WRITE_RATE_LIMIT", "100")))
    KALSHI_READ_TOKEN_CAPACITY = int(os.getenv("KALSHI_READ_TOKEN_CAPACITY", str(KALSHI_READ_RATE_LIMIT)))
    KALSHI_WRITE_TOKEN_CAPACITY = int(os.getenv("KALSHI_WRITE_TOKEN_CAPACITY", str(KALSHI_WRITE_RATE_LIMIT)))
    
    # Exponential Backoff
    BACKOFF_INITIAL_DELAY = float(os.getenv("BACKOFF_INITIAL_DELAY", "1.0"))  # Initial delay in seconds
    BACKOFF_MAX_DELAY = float(os.getenv("BACKOFF_MAX_DELAY", "60.0"))  # Maximum delay in seconds
    BACKOFF_MULTIPLIER = float(os.getenv("BACKOFF_MULTIPLIER", "2.0"))  # Backoff multiplier
    BACKOFF_MAX_RETRIES = int(os.getenv("BACKOFF_MAX_RETRIES", "5"))  # Maximum retry attempts
    
    # Circuit Breaker (for market mapping pipeline)
    CIRCUIT_BREAKER_FAILURE_THRESHOLD = int(os.getenv("CIRCUIT_BREAKER_FAILURE_THRESHOLD", "10"))  # Failures before opening
    CIRCUIT_BREAKER_SUCCESS_THRESHOLD = int(os.getenv("CIRCUIT_BREAKER_SUCCESS_THRESHOLD", "3"))  # Successes to close
    CIRCUIT_BREAKER_TIMEOUT_SECONDS = int(os.getenv("CIRCUIT_BREAKER_TIMEOUT_SECONDS", "120"))  # Time before retry (2 min)
    CIRCUIT_BREAKER_WINDOW_SECONDS = int(os.getenv("CIRCUIT_BREAKER_WINDOW_SECONDS", "300"))  # Sliding window (5 min)
    
    # Market Staleness Protection
    MARKET_STALENESS_BUFFER_SECONDS = int(os.getenv("MARKET_STALENESS_BUFFER_SECONDS", "300"))  # Don't trade if closing within 5 min
    
    # Orderbook Staleness Protection
    # Skip trades if orderbook data is older than this threshold
    # Default: 2 seconds. Live entries/exits require very fresh WebSocket data.
    ORDERBOOK_STALENESS_SECONDS = float(os.getenv("ORDERBOOK_STALENESS_SECONDS", "2.0"))
    
    @classmethod
    def validate(cls) -> List[str]:
        """
        Validate configuration and return list of errors.
        
        Checks:
        - Required API credentials
        - Numeric ranges (probabilities, thresholds, limits)
        - File paths
        - Logical constraints
        
        Returns:
            List of error messages (empty if valid)
        """
        errors = []

        if sys.version_info < (3, 13):
            errors.append(
                "Python 3.13 or later is required by kalshi-python-async; "
                f"running {sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
            )
        
        # Required credentials (replay is deliberately offline).
        if cls.OPERATING_MODE != "replay" and not cls.KALSHI_API_KEY_ID:
            errors.append("KALSHI_API_KEY_ID is required")
        elif cls.OPERATING_MODE != "replay" and _looks_like_placeholder(cls.KALSHI_API_KEY_ID):
            errors.append("KALSHI_API_KEY_ID still contains an example placeholder")

        if cls.OPERATING_MODE != "replay" and not cls.KALSHI_PRIVATE_KEY_PATH_RAW:
            errors.append("KALSHI_PRIVATE_KEY_PATH is required")
        elif cls.OPERATING_MODE != "replay":
            private_key_path = Path(cls.KALSHI_PRIVATE_KEY_PATH)
            if not private_key_path.exists():
                errors.append(
                    "Kalshi private key not found at "
                    f"{private_key_path}. KALSHI_PRIVATE_KEY_PATH is resolved relative to "
                    f"{PROJECT_ROOT} when it is not absolute."
                )
            elif not private_key_path.is_file():
                errors.append(f"KALSHI_PRIVATE_KEY_PATH must point to a file, got {private_key_path}")
            else:
                try:
                    with private_key_path.open("rb"):
                        pass
                except OSError as exc:
                    errors.append(f"KALSHI_PRIVATE_KEY_PATH is not readable at {private_key_path}: {exc}")
        
        if cls.OPERATING_MODE != "replay" and not cls.PINNODDS_API_KEY:
            errors.append("PINNODDS_API_KEY is required")
        elif cls.OPERATING_MODE != "replay" and _looks_like_placeholder(cls.PINNODDS_API_KEY):
            errors.append("PINNODDS_API_KEY still contains an example placeholder")

        parsed_pinnodds_url = urlparse(cls.PINNODDS_SSE_URL)
        if parsed_pinnodds_url.scheme not in {"http", "https"} or not parsed_pinnodds_url.netloc:
            errors.append("PINNODDS_SSE_URL must be an HTTP(S) SSE endpoint")

        if cls.PINNODDS_DROP_BOOK_COHERENCE_SECONDS <= 0:
            errors.append(
                "PINNODDS_DROP_BOOK_COHERENCE_SECONDS must be positive, "
                f"got {cls.PINNODDS_DROP_BOOK_COHERENCE_SECONDS}"
            )

        # Trading parameters (probabilities and percentages: 0-1)
        if not 0 <= cls.MIN_EDGE_THRESHOLD <= 1:
            errors.append(f"MIN_EDGE_THRESHOLD must be between 0 and 1, got {cls.MIN_EDGE_THRESHOLD}")
        
        if not 0 <= cls.PINNACLE_TYPICAL_VIG <= 0.5:
            errors.append(f"PINNACLE_TYPICAL_VIG must be between 0 and 0.5, got {cls.PINNACLE_TYPICAL_VIG}")
        
        if not 0 <= cls.MIN_OPPORTUNITY_SCORE <= 1:
            errors.append(f"MIN_OPPORTUNITY_SCORE must be between 0 and 1, got {cls.MIN_OPPORTUNITY_SCORE}")
        
        if not 0 <= cls.MAX_SLIPPAGE_PERCENT <= 1:
            errors.append(f"MAX_SLIPPAGE_PERCENT must be between 0 and 1, got {cls.MAX_SLIPPAGE_PERCENT}")
        
        # Position sizes (must be positive)
        if cls.MAX_POSITION_SIZE <= 0:
            errors.append(f"MAX_POSITION_SIZE must be positive, got {cls.MAX_POSITION_SIZE}")
        
        if cls.MAX_TOTAL_EXPOSURE <= 0:
            errors.append(f"MAX_TOTAL_EXPOSURE must be positive, got {cls.MAX_TOTAL_EXPOSURE}")
        
        if cls.MAX_TRACKED_OPPORTUNITIES <= 0:
            errors.append(f"MAX_TRACKED_OPPORTUNITIES must be positive, got {cls.MAX_TRACKED_OPPORTUNITIES}")
        
        # Liquidity thresholds (must be positive)
        if cls.MIN_DAILY_VOLUME < 0:
            errors.append(f"MIN_DAILY_VOLUME must be non-negative, got {cls.MIN_DAILY_VOLUME}")
        
        if cls.MIN_ORDERBOOK_DEPTH <= 0:
            errors.append(f"MIN_ORDERBOOK_DEPTH must be positive, got {cls.MIN_ORDERBOOK_DEPTH}")
        
        if cls.MIN_SPREAD_LEVELS <= 0:
            errors.append(f"MIN_SPREAD_LEVELS must be positive, got {cls.MIN_SPREAD_LEVELS}")
        
        if cls.MAX_BID_ASK_SPREAD < 0:
            errors.append(f"MAX_BID_ASK_SPREAD must be non-negative, got {cls.MAX_BID_ASK_SPREAD}")
        
        # Exit strategy timing (must be positive and logical)
        if cls.EXIT_MONITOR_INTERVAL <= 0:
            errors.append(f"EXIT_MONITOR_INTERVAL must be positive, got {cls.EXIT_MONITOR_INTERVAL}")
        
        if cls.MIN_HOLD_TIME_SECONDS < 0:
            errors.append(f"MIN_HOLD_TIME_SECONDS must be non-negative, got {cls.MIN_HOLD_TIME_SECONDS}")
        
        if cls.MAX_HOLD_TIME_SECONDS <= 0:
            errors.append(f"MAX_HOLD_TIME_SECONDS must be positive, got {cls.MAX_HOLD_TIME_SECONDS}")
        
        if cls.MIN_HOLD_TIME_SECONDS >= cls.MAX_HOLD_TIME_SECONDS:
            errors.append(
                f"MIN_HOLD_TIME_SECONDS ({cls.MIN_HOLD_TIME_SECONDS}) must be less than "
                f"MAX_HOLD_TIME_SECONDS ({cls.MAX_HOLD_TIME_SECONDS})"
            )
        
        if cls.OPPORTUNITY_TTL_SECONDS <= 0:
            errors.append(f"OPPORTUNITY_TTL_SECONDS must be positive, got {cls.OPPORTUNITY_TTL_SECONDS}")

        if cls.SELECTIVE_EXECUTION_FLUSH_INTERVAL_SECONDS <= 0:
            errors.append(
                "SELECTIVE_EXECUTION_FLUSH_INTERVAL_SECONDS must be positive, "
                f"got {cls.SELECTIVE_EXECUTION_FLUSH_INTERVAL_SECONDS}"
            )

        if cls.SELECTIVE_EXECUTION_MAX_PER_FLUSH <= 0:
            errors.append(
                f"SELECTIVE_EXECUTION_MAX_PER_FLUSH must be positive, got {cls.SELECTIVE_EXECUTION_MAX_PER_FLUSH}"
            )
        
        # Exit conditions (cents: 0-100)
        if not 0 <= cls.CONVERGENCE_THRESHOLD_CENTS <= 100:
            errors.append(f"CONVERGENCE_THRESHOLD_CENTS must be between 0 and 100, got {cls.CONVERGENCE_THRESHOLD_CENTS}")
        
        if not 0 <= cls.MAX_LOSS_CENTS <= 100:
            errors.append(f"MAX_LOSS_CENTS must be between 0 and 100, got {cls.MAX_LOSS_CENTS}")
        
        if not 0 <= cls.EXIT_SLIPPAGE_CENTS <= 100:
            errors.append(f"EXIT_SLIPPAGE_CENTS must be between 0 and 100, got {cls.EXIT_SLIPPAGE_CENTS}")
        
        if cls.MIN_NET_PROFIT_DOLLARS < 0:
            errors.append(f"MIN_NET_PROFIT_DOLLARS must be non-negative, got {cls.MIN_NET_PROFIT_DOLLARS}")
        
        # Fee structure (must be positive and reasonable)
        if not 0 <= cls.KALSHI_FEE_COEFFICIENT <= 1:
            errors.append(f"KALSHI_FEE_COEFFICIENT must be between 0 and 1, got {cls.KALSHI_FEE_COEFFICIENT}")
        
        if not 0 <= cls.KALSHI_MAKER_FEE_COEFFICIENT <= 1:
            errors.append(f"KALSHI_MAKER_FEE_COEFFICIENT must be between 0 and 1, got {cls.KALSHI_MAKER_FEE_COEFFICIENT}")
        
        if cls.KALSHI_MAX_FEE < 0:
            errors.append(f"KALSHI_MAX_FEE must be non-negative, got {cls.KALSHI_MAX_FEE}")
        
        if cls.KALSHI_MIN_FEE < 0:
            errors.append(f"KALSHI_MIN_FEE must be non-negative, got {cls.KALSHI_MIN_FEE}")
        
        if not 0 <= cls.KALSHI_FEE_FREE_MIN_PRICE <= 100:
            errors.append(f"KALSHI_FEE_FREE_MIN_PRICE must be between 0 and 100, got {cls.KALSHI_FEE_FREE_MIN_PRICE}")
        
        if not 0 <= cls.KALSHI_FEE_FREE_MAX_PRICE <= 100:
            errors.append(f"KALSHI_FEE_FREE_MAX_PRICE must be between 0 and 100, got {cls.KALSHI_FEE_FREE_MAX_PRICE}")
        
        if cls.KALSHI_FEE_FREE_MIN_PRICE >= cls.KALSHI_FEE_FREE_MAX_PRICE:
            errors.append(
                f"KALSHI_FEE_FREE_MIN_PRICE ({cls.KALSHI_FEE_FREE_MIN_PRICE}) must be less than "
                f"KALSHI_FEE_FREE_MAX_PRICE ({cls.KALSHI_FEE_FREE_MAX_PRICE})"
            )
        
        if cls.MIN_PROFIT_AFTER_FEES < 0:
            errors.append(f"MIN_PROFIT_AFTER_FEES must be non-negative, got {cls.MIN_PROFIT_AFTER_FEES}")
        
        # Risk management (must be positive)
        if cls.MAX_DAILY_LOSS <= 0:
            errors.append(f"MAX_DAILY_LOSS must be positive, got {cls.MAX_DAILY_LOSS}")
        
        if cls.MAX_CORRELATED_EXPOSURE <= 0:
            errors.append(f"MAX_CORRELATED_EXPOSURE must be positive, got {cls.MAX_CORRELATED_EXPOSURE}")
        
        if cls.STOP_LOSS_THRESHOLD >= 0:
            errors.append(f"STOP_LOSS_THRESHOLD must be negative (loss), got {cls.STOP_LOSS_THRESHOLD}")

        if cls.OPERATING_MODE not in {"live", "shadow", "demo", "replay"}:
            errors.append("OPERATING_MODE must be live, shadow, demo, or replay")
        if cls.INSTANCE_ROLE not in {"writer", "standby"}:
            errors.append("INSTANCE_ROLE must be writer or standby")
        if not 0 <= cls.KALSHI_SUBACCOUNT <= 63:
            errors.append("KALSHI_SUBACCOUNT must be between 0 and 63")
        if cls.SUBMISSIONS_ENABLED and cls.KALSHI_SUBACCOUNT == 0:
            errors.append("Live trading requires a dedicated KALSHI_SUBACCOUNT (1-63)")
        if cls.SUBMISSIONS_ENABLED and not cls.KALSHI_ORDER_GROUP_ID:
            errors.append("Live trading requires KALSHI_ORDER_GROUP_ID")
        elif cls.SUBMISSIONS_ENABLED and cls.KALSHI_ORDER_GROUP_ID and _looks_like_placeholder(cls.KALSHI_ORDER_GROUP_ID):
            errors.append("KALSHI_ORDER_GROUP_ID still contains an example placeholder")
        if not 1 <= cls.KALSHI_ORDER_GROUP_CONTRACT_LIMIT <= 1_000_000:
            errors.append("KALSHI_ORDER_GROUP_CONTRACT_LIMIT must be between 1 and 1000000")
        if cls.MAX_OPEN_ORDER_NOTIONAL <= 0:
            errors.append("MAX_OPEN_ORDER_NOTIONAL must be positive")
        if cls.MAX_OPEN_ORDER_COUNT <= 0:
            errors.append("MAX_OPEN_ORDER_COUNT must be positive")
        if cls.MAX_CONTRACTS_PER_MINUTE <= 0:
            errors.append("MAX_CONTRACTS_PER_MINUTE must be positive")
        if cls.MAX_TURNOVER_DOLLARS <= 0 or cls.TURNOVER_WINDOW_SECONDS <= 0:
            errors.append("Turnover limit and window must be positive")
        if cls.CONTROL_PLANE_ENABLED and not cls.CONTROL_PLANE_TOKEN:
            errors.append("CONTROL_PLANE_TOKEN is required when CONTROL_PLANE_ENABLED=true")
        elif cls.CONTROL_PLANE_ENABLED and cls.CONTROL_PLANE_TOKEN and _looks_like_placeholder(cls.CONTROL_PLANE_TOKEN):
            errors.append("CONTROL_PLANE_TOKEN still contains an example placeholder")
        if cls.SUBMISSIONS_ENABLED and not cls.CONTROL_PLANE_ENABLED:
            errors.append("Live trading requires CONTROL_PLANE_ENABLED=true")
        if cls.OPERATING_MODE == "live" and cls.LEDGER_DATABASE_URL.startswith("sqlite+"):
            errors.append(
                "Live mode requires a shared PostgreSQL ledger for cross-host writer fencing"
            )
        if cls.OPERATING_MODE == "demo" and "demo" not in cls.KALSHI_BASE_URL.lower():
            errors.append("Demo mode requires the Kalshi demo REST environment")
        if cls.OPERATING_MODE == "live" and "demo" in cls.KALSHI_BASE_URL.lower():
            errors.append("Live mode cannot use the Kalshi demo REST environment")
        if cls.OPERATING_MODE == "replay" and not cls.REPLAY_CAPTURE_SESSION_ID:
            errors.append("Replay mode requires REPLAY_CAPTURE_SESSION_ID")
        if cls.OPERATING_MODE == "replay" and not cls.REPLAY_STRATEGY_FACTORY:
            errors.append("Replay mode requires REPLAY_STRATEGY_FACTORY (package.module:function)")
        if cls.WRITER_LEASE_TTL_SECONDS <= 0:
            errors.append("WRITER_LEASE_TTL_SECONDS must be positive")
        if not 0 < cls.WRITER_LEASE_RENEW_INTERVAL_SECONDS < cls.WRITER_LEASE_TTL_SECONDS:
            errors.append("Writer lease renewal interval must be positive and shorter than its TTL")
        if not 1 <= cls.CONTROL_PLANE_PORT <= 65535:
            errors.append("CONTROL_PLANE_PORT must be between 1 and 65535")

        # Kill switches
        if cls.KILL_SWITCH_CHECK_INTERVAL_SECONDS <= 0:
            errors.append(
                "KILL_SWITCH_CHECK_INTERVAL_SECONDS must be positive, "
                f"got {cls.KILL_SWITCH_CHECK_INTERVAL_SECONDS}"
            )

        if cls.KILL_SWITCH_WINDOW_SECONDS <= 0:
            errors.append(f"KILL_SWITCH_WINDOW_SECONDS must be positive, got {cls.KILL_SWITCH_WINDOW_SECONDS}")

        if cls.MAX_UNMAPPED_EVENTS <= 0:
            errors.append(f"MAX_UNMAPPED_EVENTS must be positive, got {cls.MAX_UNMAPPED_EVENTS}")

        if cls.MAX_API_ERRORS <= 0:
            errors.append(f"MAX_API_ERRORS must be positive, got {cls.MAX_API_ERRORS}")

        if not 0 <= cls.MAX_ORDERBOOK_STALE_RATE <= 1:
            errors.append(
                f"MAX_ORDERBOOK_STALE_RATE must be between 0 and 1, got {cls.MAX_ORDERBOOK_STALE_RATE}"
            )

        if cls.MIN_ORDERBOOK_STALE_SAMPLES <= 0:
            errors.append(
                f"MIN_ORDERBOOK_STALE_SAMPLES must be positive, got {cls.MIN_ORDERBOOK_STALE_SAMPLES}"
            )

        if cls.MAX_PIPELINE_LATENCY_MS <= 0:
            errors.append(f"MAX_PIPELINE_LATENCY_MS must be positive, got {cls.MAX_PIPELINE_LATENCY_MS}")

        if cls.MIN_LATENCY_SAMPLES <= 0:
            errors.append(f"MIN_LATENCY_SAMPLES must be positive, got {cls.MIN_LATENCY_SAMPLES}")

        if cls.DISCONNECT_GRACE_SECONDS < 0:
            errors.append(f"DISCONNECT_GRACE_SECONDS must be non-negative, got {cls.DISCONNECT_GRACE_SECONDS}")

        if cls.POSITION_EXIT_MANAGEMENT_GRACE_SECONDS < 0:
            errors.append(
                "POSITION_EXIT_MANAGEMENT_GRACE_SECONDS must be non-negative, "
                f"got {cls.POSITION_EXIT_MANAGEMENT_GRACE_SECONDS}"
            )
        
        # Execution settings (must be positive)
        if cls.ORDER_TIMEOUT_SECONDS <= 0:
            errors.append(f"ORDER_TIMEOUT_SECONDS must be positive, got {cls.ORDER_TIMEOUT_SECONDS}")
        
        if cls.RECHECK_INTERVAL_MS <= 0:
            errors.append(f"RECHECK_INTERVAL_MS must be positive, got {cls.RECHECK_INTERVAL_MS}")

        if cls.RECONCILIATION_INTERVAL_SECONDS <= 0:
            errors.append("RECONCILIATION_INTERVAL_SECONDS must be positive")
        if cls.RECONCILIATION_LAG_TIMEOUT_SECONDS < 0:
            errors.append("RECONCILIATION_LAG_TIMEOUT_SECONDS must be non-negative")
        if cls.RECONCILIATION_LAG_POLL_SECONDS <= 0:
            errors.append("RECONCILIATION_LAG_POLL_SECONDS must be positive")
        if cls.RECONCILIATION_MAX_FAILURES <= 0:
            errors.append("RECONCILIATION_MAX_FAILURES must be positive")
        if not 1 <= cls.RECONCILIATION_FILL_LIMIT <= 1000:
            errors.append("RECONCILIATION_FILL_LIMIT must be between 1 and 1000")
        
        if cls.MIN_TIME_TO_EVENT_MINUTES < 0:
            errors.append(f"MIN_TIME_TO_EVENT_MINUTES must be non-negative, got {cls.MIN_TIME_TO_EVENT_MINUTES}")
        
        if cls.MAX_CONCURRENT_ORDERS <= 0:
            errors.append(f"MAX_CONCURRENT_ORDERS must be positive, got {cls.MAX_CONCURRENT_ORDERS}")
        
        if cls.WEBSOCKET_RECONNECT_DELAY <= 0:
            errors.append(f"WEBSOCKET_RECONNECT_DELAY must be positive, got {cls.WEBSOCKET_RECONNECT_DELAY}")

        if cls.PINNODDS_STALENESS_SECONDS <= 0:
            errors.append(f"PINNODDS_STALENESS_SECONDS must be positive, got {cls.PINNODDS_STALENESS_SECONDS}")

        # Rate limiting (must be positive)
        if cls.KALSHI_READ_RATE_LIMIT <= 0:
            errors.append(f"KALSHI_READ_RATE_LIMIT must be positive, got {cls.KALSHI_READ_RATE_LIMIT}")
        
        if cls.KALSHI_WRITE_RATE_LIMIT <= 0:
            errors.append(f"KALSHI_WRITE_RATE_LIMIT must be positive, got {cls.KALSHI_WRITE_RATE_LIMIT}")

        if cls.KALSHI_READ_TOKEN_CAPACITY <= 0:
            errors.append(f"KALSHI_READ_TOKEN_CAPACITY must be positive, got {cls.KALSHI_READ_TOKEN_CAPACITY}")

        if cls.KALSHI_WRITE_TOKEN_CAPACITY <= 0:
            errors.append(f"KALSHI_WRITE_TOKEN_CAPACITY must be positive, got {cls.KALSHI_WRITE_TOKEN_CAPACITY}")
        
        # Backoff parameters (must be positive and logical)
        if cls.BACKOFF_INITIAL_DELAY <= 0:
            errors.append(f"BACKOFF_INITIAL_DELAY must be positive, got {cls.BACKOFF_INITIAL_DELAY}")
        
        if cls.BACKOFF_MAX_DELAY <= 0:
            errors.append(f"BACKOFF_MAX_DELAY must be positive, got {cls.BACKOFF_MAX_DELAY}")
        
        if cls.BACKOFF_INITIAL_DELAY > cls.BACKOFF_MAX_DELAY:
            errors.append(
                f"BACKOFF_INITIAL_DELAY ({cls.BACKOFF_INITIAL_DELAY}) must be less than or equal to "
                f"BACKOFF_MAX_DELAY ({cls.BACKOFF_MAX_DELAY})"
            )
        
        if cls.BACKOFF_MULTIPLIER <= 1:
            errors.append(f"BACKOFF_MULTIPLIER must be greater than 1, got {cls.BACKOFF_MULTIPLIER}")
        
        if cls.BACKOFF_MAX_RETRIES < 0:
            errors.append(f"BACKOFF_MAX_RETRIES must be non-negative, got {cls.BACKOFF_MAX_RETRIES}")
        
        # Circuit breaker (must be positive and logical)
        if cls.CIRCUIT_BREAKER_FAILURE_THRESHOLD <= 0:
            errors.append(f"CIRCUIT_BREAKER_FAILURE_THRESHOLD must be positive, got {cls.CIRCUIT_BREAKER_FAILURE_THRESHOLD}")
        
        if cls.CIRCUIT_BREAKER_SUCCESS_THRESHOLD <= 0:
            errors.append(f"CIRCUIT_BREAKER_SUCCESS_THRESHOLD must be positive, got {cls.CIRCUIT_BREAKER_SUCCESS_THRESHOLD}")
        
        if cls.CIRCUIT_BREAKER_TIMEOUT_SECONDS <= 0:
            errors.append(f"CIRCUIT_BREAKER_TIMEOUT_SECONDS must be positive, got {cls.CIRCUIT_BREAKER_TIMEOUT_SECONDS}")
        
        if cls.CIRCUIT_BREAKER_WINDOW_SECONDS <= 0:
            errors.append(f"CIRCUIT_BREAKER_WINDOW_SECONDS must be positive, got {cls.CIRCUIT_BREAKER_WINDOW_SECONDS}")
        
        # Market staleness (must be non-negative)
        if cls.MARKET_STALENESS_BUFFER_SECONDS < 0:
            errors.append(f"MARKET_STALENESS_BUFFER_SECONDS must be non-negative, got {cls.MARKET_STALENESS_BUFFER_SECONDS}")
        
        # Orderbook staleness (must be positive)
        if cls.ORDERBOOK_STALENESS_SECONDS <= 0:
            errors.append(f"ORDERBOOK_STALENESS_SECONDS must be positive, got {cls.ORDERBOOK_STALENESS_SECONDS}")
        elif cls.ORDERBOOK_STALENESS_SECONDS > 2:
            errors.append(
                f"ORDERBOOK_STALENESS_SECONDS too high ({cls.ORDERBOOK_STALENESS_SECONDS}s), "
                "must be <= 2s for live trading"
            )

        if not cls.LEDGER_DATABASE_URL.startswith((
            "postgresql+asyncpg://", "sqlite+aiosqlite:///"
        )):
            errors.append(
                "LEDGER_DATABASE_URL must use postgresql+asyncpg:// or sqlite+aiosqlite:///"
            )
        
        # Devig method (must be valid)
        valid_devig_methods = ["multiplicative", "power", "additive"]
        if cls.DEVIG_METHOD not in valid_devig_methods:
            errors.append(f"DEVIG_METHOD must be one of {valid_devig_methods}, got {cls.DEVIG_METHOD}")
        
        # Sports list (must not be empty)
        if not cls.SPORTS_TO_MONITOR:
            errors.append("SPORTS_TO_MONITOR must not be empty")
        
        return errors
    
    @classmethod
    def print_config(cls):
        """Print current configuration (hiding sensitive data)."""
        print("=" * 60)
        print("KALSHI LATENCY BOT CONFIGURATION")
        print("=" * 60)
        print(f"Kalshi API Key ID: {cls.KALSHI_API_KEY_ID[:8]}..." if cls.KALSHI_API_KEY_ID else "Not set")
        print(f"Kalshi Private Key Path: {cls.KALSHI_PRIVATE_KEY_PATH}")
        print(f"Kalshi Base URL: {cls.KALSHI_BASE_URL}")
        print(f"Kalshi WebSocket URL: {cls.KALSHI_WS_URL}")
        print(f"Pinnodds API Key: {cls.PINNODDS_API_KEY[:8]}..." if cls.PINNODDS_API_KEY else "Not set")
        print("Pinnodds Transport: SSE")
        print(f"Pinnodds SSE URL: {cls.PINNODDS_SSE_URL}")
        print(f"Min Edge Threshold: {cls.MIN_EDGE_THRESHOLD * 100}%")
        print(f"Max Position Size: {cls.MAX_POSITION_SIZE} contracts")
        print(f"Max Total Exposure: ${cls.MAX_TOTAL_EXPOSURE}")
        print(f"Sports Monitored: {', '.join(cls.SPORTS_TO_MONITOR)}")
        print(f"Operating Mode: {cls.OPERATING_MODE.upper()} ({cls.INSTANCE_ROLE})")
        print(f"Ledger Backend: {cls.LEDGER_DATABASE_URL.split(':', 1)[0]}")
        print("=" * 60)

if __name__ == "__main__":
    # Validate and print config
    errors = Config.validate()
    if errors:
        print("Configuration Errors:")
        for error in errors:
            print(f"  - {error}")
    else:
        Config.print_config()
