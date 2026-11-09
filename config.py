"""Configuration management for Kalshi latency bot."""

import json
import os
import sys
import math
from pathlib import Path
from typing import List, Optional
from urllib.parse import urlparse
from dotenv import load_dotenv
from src.utils.secrets import SecretResolutionError, SecretResolver
from src.matching.sports import DEFAULT_SPORTS_TO_MONITOR, PINNODDS_SPORTSMELD_SPORTS
from src.matching.sportsmeld_plans import (
    DEFAULT_PLAN as DEFAULT_SPORTSMELD_PLAN, PLANS as SPORTSMELD_PLANS,
    plan_summary as sportsmeld_plan_summary, resolve_plan as resolve_sportsmeld_plan,
)
from src.pinnacle.limits import parse_sport_limits
from src.pinnacle.health import PLAN_CHOICES as PINNODDS_PLAN_CHOICES
from src.pinnacle.sport_board import VOLLEYBALL_SPORT_ID, board_runs_on
from src.pinnacle.sports import resolve_pinnodds_sports
from src.storage.sqlite import sqlite_database_path

PROJECT_ROOT = Path(__file__).resolve().parent

# Load the project's environment file explicitly so relative runtime config works
# even when commands are launched from another working directory.
load_dotenv(PROJECT_ROOT / ".env")

from src.dashboard.preferences import load_startup_preferences
_dashboard_revision, _dashboard_credentials = load_startup_preferences()

SECRET_PROVIDER = os.getenv("SECRET_PROVIDER", "environment").strip().lower()
_secret_resolver = SecretResolver(SECRET_PROVIDER)


def _secret_value(name: str, default: Optional[str] = None) -> Optional[str]:
    if name == 'CONTROL_PLANE_TOKEN' and os.getenv('LATENCYSCALP_PROCESS_INSTANCE'):
        # The local supervisor supplies its administrative channel token. Exchange
        # credentials still follow the configured provider / OS-store overrides.
        return os.getenv('CONTROL_PLANE_TOKEN', default)
    if name in _dashboard_credentials:
        return _dashboard_credentials[name]
    try:
        return _secret_resolver.value(name, default)
    except SecretResolutionError:
        return default


def _betfair_odds_mode(requested: Optional[str], api_key: Optional[str]) -> str:
    """Effective betfair-odds verification mode.

    Explicit enforce is preserved so missing credentials fail validation.
    Otherwise, without an API key the bot runs on Pinnodds alone. With a key, both sources are used in the requested mode
    (observe by default).
    """
    if (requested or "").strip().lower() == "enforce":
        return "enforce"
    if not (api_key or "").strip():
        return "off"
    return (requested or "observe").strip().lower()


def _rest_verification_enabled(requested: Optional[str], betfair_mode: str, plan: str = "") -> bool:
    """Pinnodds REST entry verification: on by default, off when betfair-odds enforces.

    In enforce mode the betfair-odds stream blocks entries it cannot confirm
    against a fresh price, from its local cache without a network wait on the
    buy path. Observe mode never blocks, so REST stays on there. An explicit
    true/false wins, except on the Stream plan: it is never used there.
    """
    if plan == "stream":
        # The Stream plan is an SSE product: 100 REST requests a day, most of
        # them kept for /health. A REST check on every entry would run out and
        # then reject entries as unverifiable.
        return False
    requested = (requested or "").strip().lower()
    if requested:
        return requested == "true"
    return betfair_mode != "enforce"


TRADING_VENUE_CHOICES = ("kalshi", "polymarket", "both")


def _trading_venues(requested: Optional[str]) -> str:
    """Venues the bot trades; Kalshi when unset."""
    return (requested or "").strip().lower() or "kalshi"


def _secret_file(name: str) -> Optional[str]:
    if name in _dashboard_credentials:
        return _dashboard_credentials[name]
    try:
        return _secret_resolver.file_reference(name)
    except SecretResolutionError:
        return None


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


def _parse_strategy_budgets(value: str) -> dict[str, float]:
    """Parse per-strategy dollar budgets without making import-time config fatal."""
    try:
        parsed = json.loads(value or "{}")
        if not isinstance(parsed, dict):
            return {}
        return {str(name): float(budget) for name, budget in parsed.items()}
    except (TypeError, ValueError, json.JSONDecodeError):
        return {}


def _resolve_ledger_url(url: str) -> str:
    prefix = "sqlite+aiosqlite:///"
    try:
        raw_path = sqlite_database_path(url)
    except ValueError:
        # Keep invalid values intact so validate() reports them, never silently
        # replace an invalid or ephemeral ledger with a different database.
        return url
    database_path = Path(raw_path).expanduser()
    if not database_path.is_absolute():
        database_path = PROJECT_ROOT / database_path
    return f"{prefix}{database_path.resolve().as_posix()}"


class Config:
    """Application configuration."""
    DASHBOARD_REVISION = _dashboard_revision

    OPERATING_MODE = os.getenv("OPERATING_MODE", "shadow").strip().lower()
    INSTANCE_ROLE = os.getenv("INSTANCE_ROLE", "writer").strip().lower()
    SUBMISSIONS_ENABLED = INSTANCE_ROLE == "writer" and OPERATING_MODE == "live"
    SECRET_PROVIDER = SECRET_PROVIDER
    KALSHI_KEY_ACCESS = (
        os.getenv("KALSHI_KEY_ACCESS", "read_only" if INSTANCE_ROLE == "standby" else "trading")
        .strip().lower()
    )
    _KALSHI_PROFILE = "KALSHI_PROD"
    if INSTANCE_ROLE == "standby":
        _KALSHI_PROFILE += "_READ_ONLY"
    
    # Kalshi API
    KALSHI_API_KEY_ID = _secret_value(f"{_KALSHI_PROFILE}_API_KEY_ID")
    KALSHI_PRIVATE_KEY_PATH_RAW = _secret_file(f"{_KALSHI_PROFILE}_PRIVATE_KEY")
    KALSHI_PRIVATE_KEY_PATH_RESOLVED = _resolve_project_path(KALSHI_PRIVATE_KEY_PATH_RAW)
    KALSHI_PRIVATE_KEY_PATH = (
        str(KALSHI_PRIVATE_KEY_PATH_RESOLVED)
        if KALSHI_PRIVATE_KEY_PATH_RESOLVED is not None
        else ""
    )
    KALSHI_BASE_URL = os.getenv(
        "KALSHI_BASE_URL", "https://external-api.kalshi.com/trade-api/v2"
    ).rstrip("/")
    KALSHI_WS_URL = os.getenv(
        "KALSHI_WS_URL", "wss://external-api-ws.kalshi.com/trade-api/ws/v2"
    ).rstrip("/")
    # Dedicated routing requires both settings; incomplete pairs use primary (0)
    # without an exchange order group.
    KALSHI_SUBACCOUNT = int(os.getenv("KALSHI_SUBACCOUNT", "0") or "0")
    KALSHI_ORDER_GROUP_ID = os.getenv("KALSHI_ORDER_GROUP_ID", "").strip() or None
    from src.utils.account_routing import account_routing as _account_routing
    KALSHI_SUBACCOUNT, KALSHI_ORDER_GROUP_ID = _account_routing(KALSHI_SUBACCOUNT, KALSHI_ORDER_GROUP_ID)
    KALSHI_ORDER_GROUP_CONTRACT_LIMIT = int(os.getenv("KALSHI_ORDER_GROUP_CONTRACT_LIMIT", "100"))
    
    # Pinnodds API
    PINNODDS_API_KEY = _secret_value("PINNODDS_API_KEY")
    # Plan behind the key (https://pinnodds.com/docs#rate-limits): stream, pro_sse
    # or scale (plans with the SSE drop stream). Sets the REST budget shared by
    # snapshots, entry verification and /health, and how often /health is checked.
    PINNODDS_PLAN = os.getenv("PINNODDS_PLAN", "stream").strip().lower()
    # At engine start the key's plan is read from Pinnodds (/panel/api/me) and
    # replaces PINNODDS_PLAN; PINNODDS_PLAN is the fallback when it cannot be read.
    PINNODDS_PLAN_DETECTION = os.getenv("PINNODDS_PLAN_DETECTION", "true").strip().lower() != "false"
    # "configured" (PINNODDS_PLAN) or "detected" (read from the account).
    PINNODDS_PLAN_SOURCE = "configured"
    # The drop stream carries no freshness signal ("silence is the signal"):
    # after this long without an odds data frame, /health is checked.
    PINNODDS_DATA_SILENCE_SECONDS = float(os.getenv("PINNODDS_DATA_SILENCE_SECONDS", "180"))
    # A stream that delivers no bytes at all (data, handshake or keep-alive)
    # for this long is treated as dead and reconnected; this catches a
    # connection that dropped without being closed. Pinnodds does not document
    # stream keep-alives, so a quiet market alone can be this silent: 180 s,
    # in line with PINNODDS_DATA_SILENCE_SECONDS, avoids reconnecting every
    # quiet minute (the feed stats report idle_timeout_count and keepalive_comments).
    PINNODDS_STREAM_IDLE_SECONDS = float(os.getenv("PINNODDS_STREAM_IDLE_SECONDS", "180"))
    PINNODDS_CONNECT_TIMEOUT_SECONDS = float(os.getenv("PINNODDS_CONNECT_TIMEOUT_SECONDS", "5"))
    # Pro + SSE and Scale: how often the live volleyball board is fetched to
    # tell volleyball from handball in sport 10 "Other" alerts (one request).
    PINNODDS_VOLLEYBALL_BOARD_REFRESH_SECONDS = float(
        os.getenv("PINNODDS_VOLLEYBALL_BOARD_REFRESH_SECONDS", "60")
    )
    # Stream: live sport boards (the plan's only REST use) refresh when an
    # alert names an event they do not list, at most this often per sport.
    PINNODDS_STREAM_BOARD_MIN_GAP_SECONDS = float(os.getenv("PINNODDS_STREAM_BOARD_MIN_GAP_SECONDS", "60"))
    PINNODDS_SNAPSHOT_MIN_INTERVAL_SECONDS = float(os.getenv("PINNODDS_SNAPSHOT_MIN_INTERVAL_SECONDS", "0"))
    PINNODDS_SNAPSHOT_RETRY_DELAY_SECONDS = float(os.getenv("PINNODDS_SNAPSHOT_RETRY_DELAY_SECONDS", "0.05"))
    PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS = float(os.getenv("PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS", "1.0"))
    # In-play only: the live drop stream (https://pinnodds.com/docs). Without
    # ?min_drop=N the server streams drops of 5% or more (its default).
    PINNODDS_SSE_URL = os.getenv(
        "PINNODDS_SSE_URL",
        "https://pinnodds.com/odds-drop",
    ).rstrip("/")
    PINNODDS_DROP_BOOK_COHERENCE_SECONDS = float(
        os.getenv("PINNODDS_DROP_BOOK_COHERENCE_SECONDS", "10")
    )
    # Minimum Pinnacle max stake (the alert's `limit`, in the feed's units) for
    # an entry. 0 disables the filter; limits are still recorded. A positive
    # minimum rejects alerts without a usable limit, including REST snapshots.
    PINNACLE_MIN_LIMIT = float(os.getenv("PINNACLE_MIN_LIMIT", "0"))
    # Per-sport overrides, e.g. "soccer:2000,tennis:500"; unlisted sports use
    # PINNACLE_MIN_LIMIT.
    PINNACLE_MIN_LIMIT_BY_SPORT = os.getenv("PINNACLE_MIN_LIMIT_BY_SPORT", "")
    # Selective-execution ranking bonus for the queued opportunity with the
    # largest Pinnacle limit (scaled relative to the queue). Reorders only;
    # MIN_OPPORTUNITY_SCORE admission is unchanged. 0 ranks by score alone.
    PINNACLE_LIMIT_RANK_WEIGHT = float(os.getenv("PINNACLE_LIMIT_RANK_WEIGHT", "0.2"))
    # Minimum rise in the alerted outcome's no-vig probability (1 / nvp) since
    # the previous alert on it, in probability points (0.005 = 0.5 points).
    # Smaller moves are margin changes, not new opinions. 0 disables; the
    # first alert on a selection has nothing to compare and is not blocked.
    PINNACLE_MIN_NVP_MOVE = float(os.getenv("PINNACLE_MIN_NVP_MOVE", "0"))

    # SportsMeld entity resolution (matches Pinnodds events to Kalshi markets)
    # Docs: https://sportsmeld.arbitragex.pro/docs
    SPORTSMELD_API_KEY = _secret_value("SPORTSMELD_API_KEY")
    SPORTSMELD_BASE_URL = os.getenv(
        "SPORTSMELD_BASE_URL", "https://sportsmeld.arbitragex.pro"
    ).rstrip("/")
    # The pricing plan held: bettor, scout or custom (set next to the API key in
    # the dashboard). Every request limit below comes from the plan alone; a
    # Custom plan's limits are the ones SportsMeld assigned to the token.
    SPORTSMELD_PLAN = (os.getenv("SPORTSMELD_PLAN") or DEFAULT_SPORTSMELD_PLAN).strip().lower()
    SPORTSMELD_CUSTOM_REQUESTS_PER_SECOND = os.getenv("SPORTSMELD_CUSTOM_REQUESTS_PER_SECOND")
    SPORTSMELD_CUSTOM_MAX_SOURCES = os.getenv("SPORTSMELD_CUSTOM_MAX_SOURCES")
    SPORTSMELD_CUSTOM_MAX_EVENTS_PER_SOURCE = os.getenv("SPORTSMELD_CUSTOM_MAX_EVENTS_PER_SOURCE")
    try:
        _SPORTSMELD_LIMITS = resolve_sportsmeld_plan(
            SPORTSMELD_PLAN, requests_per_second=SPORTSMELD_CUSTOM_REQUESTS_PER_SECOND,
            max_sources=SPORTSMELD_CUSTOM_MAX_SOURCES, max_events_per_source=SPORTSMELD_CUSTOM_MAX_EVENTS_PER_SOURCE,
        )
        SPORTSMELD_PLAN_ERROR = None
    except ValueError as _plan_error:
        # Reported by validate(); the bot does not start on an unusable plan.
        _SPORTSMELD_LIMITS = SPORTSMELD_PLANS[DEFAULT_SPORTSMELD_PLAN]
        SPORTSMELD_PLAN_ERROR = str(_plan_error)
    SPORTSMELD_REQUESTS_PER_SECOND = _SPORTSMELD_LIMITS.requests_per_second
    SPORTSMELD_MAX_EVENTS_PER_SOURCE = _SPORTSMELD_LIMITS.max_events_per_source
    SPORTSMELD_TIMEOUT_SECONDS = float(os.getenv("SPORTSMELD_TIMEOUT_SECONDS", "10"))
    SPORTSMELD_BATCH_INTERVAL_SECONDS = float(os.getenv("SPORTSMELD_BATCH_INTERVAL_SECONDS", "0.5"))
    # How often the Kalshi market index is rebuilt, so games listed during the
    # day are matched and their order books followed.
    KALSHI_MARKET_INDEX_REFRESH_SECONDS = float(os.getenv("KALSHI_MARKET_INDEX_REFRESH_SECONDS", "600"))

    # betfair-odds exchange cross-check of Pinnacle prices before entries.
    # Docs: https://betfair-odds.com/docs
    BETFAIR_ODDS_API_KEY = (_secret_value("BETFAIR_ODDS_API_KEY") or "").strip() or None
    # off: disabled; observe: record every check, never block; enforce:
    # require affirmative verification with fresh quotes.
    # No API key always means off: Pinnodds only.
    BETFAIR_ODDS_VERIFICATION_MODE = _betfair_odds_mode(
        os.getenv("BETFAIR_ODDS_VERIFICATION_MODE"), BETFAIR_ODDS_API_KEY
    )
    # Defaults to off only in betfair-odds enforce mode; see _rest_verification_enabled
    # and pinnodds_rest_verification_for (sports betfair-odds does not carry).
    PINNODDS_REST_VERIFICATION_REQUESTED = os.getenv("PINNODDS_REST_VERIFICATION_ENABLED")
    PINNODDS_REST_VERIFICATION_ENABLED = _rest_verification_enabled(
        PINNODDS_REST_VERIFICATION_REQUESTED, BETFAIR_ODDS_VERIFICATION_MODE, PINNODDS_PLAN,
    )
    # In-play only: the live-only stream, the low-latency one (one socket per plan).
    BETFAIR_ODDS_WS_URL = os.getenv(
        "BETFAIR_ODDS_WS_URL", "wss://betfair-odds.com/betfair/live/v1/stream"
    ).rstrip("/")
    # full: updates carry whole events, team names included. delta: smaller
    # frames with head/new fields providing event identity.
    BETFAIR_ODDS_MAX_MESSAGE_BYTES = int(os.getenv("BETFAIR_ODDS_MAX_MESSAGE_BYTES", "8388608"))
    BETFAIR_ODDS_WS_MODE = os.getenv("BETFAIR_ODDS_WS_MODE", "delta").strip().lower()
    # Books are trusted while the socket delivered a frame this recently. The
    # server pings every 30 s, and flags a feed stale on its own threshold.
    BETFAIR_ODDS_SUSPENSION_CONFIRMATION = os.getenv("BETFAIR_ODDS_SUSPENSION_CONFIRMATION", "true").lower() == "true"
    BETFAIR_ODDS_SUSPENSION_WINDOW_SECONDS = float(os.getenv("BETFAIR_ODDS_SUSPENSION_WINDOW_SECONDS", "3"))
    BETFAIR_ODDS_MAX_QUOTE_AGE_SECONDS = float(os.getenv("BETFAIR_ODDS_MAX_QUOTE_AGE_SECONDS", "5"))
    BETFAIR_ODDS_MAX_AGE_SECONDS = float(os.getenv("BETFAIR_ODDS_MAX_AGE_SECONDS", "45"))
    # Quotes exclude commission; set the effective net-winnings rate explicitly.
    BETFAIR_ODDS_COMMISSION_RATE = float(os.getenv("BETFAIR_ODDS_COMMISSION_RATE", "0"))
    # Require at least break-even after spread and round-trip Kalshi fees by default.
    BETFAIR_ODDS_MIN_EDGE = float(os.getenv("BETFAIR_ODDS_MIN_EDGE", "0.02"))
    # Minimum stake at both the best back and lay of every runner.
    BETFAIR_ODDS_MIN_LIQUIDITY = float(os.getenv("BETFAIR_ODDS_MIN_LIQUIDITY", "20"))
    # Maximum back/lay gap per runner, in probability points.
    BETFAIR_ODDS_MAX_SPREAD = float(os.getenv("BETFAIR_ODDS_MAX_SPREAD", "0.03"))
    BETFAIR_ODDS_START_TOLERANCE_MINUTES = float(os.getenv("BETFAIR_ODDS_START_TOLERANCE_MINUTES", "30"))

    # Polymarket lag observer (read-only measurement; never places orders).
    # Records how Polymarket books move after each Pinnodds alert, including
    # whether a lagging ask survives Polymarket's sports matching delay.
    POLYMARKET_OBSERVER_ENABLED = os.getenv("POLYMARKET_OBSERVER_ENABLED", "false").lower() == "true"
    POLYMARKET_REQUEST_TAIL_FLOOR_SECONDS = float(os.getenv('POLYMARKET_REQUEST_TAIL_FLOOR_SECONDS', '1.0'))
    POLYMARKET_QUEUE_TAIL_FLOOR_SECONDS = float(os.getenv('POLYMARKET_QUEUE_TAIL_FLOOR_SECONDS', '0.1'))
    POLYMARKET_GAMMA_URL = os.getenv("POLYMARKET_GAMMA_URL", "https://gamma-api.polymarket.com").rstrip("/")
    POLYMARKET_MARKET_WS_URL = os.getenv(
        "POLYMARKET_MARKET_WS_URL", "wss://ws-subscriptions-clob.polymarket.com/ws/market"
    )
    POLYMARKET_OBSERVER_FILE = os.getenv("POLYMARKET_OBSERVER_FILE", "./data/polymarket_observations.jsonl")
    POLYMARKET_OBSERVER_WINDOW_SECONDS = float(os.getenv("POLYMARKET_OBSERVER_WINDOW_SECONDS", "30"))
    # Contracts used to price fees for the edge estimate.
    POLYMARKET_OBSERVER_REFERENCE_SIZE = float(os.getenv("POLYMARKET_OBSERVER_REFERENCE_SIZE", "10"))
    POLYMARKET_CATALOG_REFRESH_SECONDS = float(os.getenv("POLYMARKET_CATALOG_REFRESH_SECONDS", "900"))

    # Polymarket trading (docs/POLYMARKET.md). Off by default. Shadow mode
    # evaluates and records Polymarket entries without credentials; live mode
    # signs FAK orders with this wallet key.
    # Which venues the bot trades: kalshi, polymarket, or both. Polymarket-only
    # needs no Kalshi credentials; SportsMeld matches games for every venue.
    TRADING_VENUES = _trading_venues(os.getenv("TRADING_VENUES"))
    POLYMARKET_TRADING_ENABLED = TRADING_VENUES in {"polymarket", "both"}
    KALSHI_TRADING_ENABLED = TRADING_VENUES in {"kalshi", "both"}
    # Polymarket orders are signed by one of two keys; either is enough to trade.
    # The wallet's own private key, or a session key the wallet authorized
    # (scripts/polymarket_session_key.py) that can trade but never withdraw.
    # With both set, the session key signs. A session key needs
    # POLYMARKET_WALLET_ADDRESS (the Deposit Wallet it trades for). The wallet
    # private key trades for POLYMARKET_WALLET_ADDRESS when set (required for a
    # legacy Proxy or Safe wallet) and otherwise for its own Deposit Wallet.
    POLYMARKET_PRIVATE_KEY = (_secret_value("POLYMARKET_PRIVATE_KEY") or "").strip() or None
    POLYMARKET_SESSION_KEY = (_secret_value("POLYMARKET_SESSION_KEY") or "").strip() or None
    # Optional existing CLOB API credentials. When unset, the SDK derives them
    # from the signing key at startup. Orders are always signed with the key.
    POLYMARKET_API_KEY = (_secret_value("POLYMARKET_API_KEY") or "").strip() or None
    POLYMARKET_API_SECRET = (_secret_value("POLYMARKET_API_SECRET") or "").strip() or None
    POLYMARKET_API_PASSPHRASE = (_secret_value("POLYMARKET_API_PASSPHRASE") or "").strip() or None
    # Relayer API key and its address (polymarket.com settings). With the wallet
    # private key, lets the bot redeem resolved positions from a Deposit, Proxy
    # or Safe wallet (gasless). Not used with a session key, which cannot redeem.
    POLYMARKET_RELAYER_API_KEY = (_secret_value("POLYMARKET_RELAYER_API_KEY") or "").strip() or None
    POLYMARKET_RELAYER_API_KEY_ADDRESS = (_secret_value("POLYMARKET_RELAYER_API_KEY_ADDRESS") or "").strip() or None
    # Wallet the bot trades for: a session key's Deposit Wallet, or a legacy
    # Proxy/Safe wallet with the wallet private key (empty: its Deposit Wallet).
    POLYMARKET_WALLET_ADDRESS = (os.getenv("POLYMARKET_WALLET_ADDRESS") or "").strip() or None
    # Book a fill once its on-chain trade is CONFIRMED (final) or MINED (faster).
    POLYMARKET_FILL_CONFIRMATION = os.getenv("POLYMARKET_FILL_CONFIRMATION", "CONFIRMED").strip().upper()
    # Maker exits on Polymarket: convergence/break-even exits first rest a
    # post-only sell at the ask for MAKER_EXIT_TIMEOUT_SECONDS. On by default;
    # separate from MAKER_EXITS_ENABLED (Kalshi, off by default).
    POLYMARKET_MAKER_EXITS_ENABLED = os.getenv("POLYMARKET_MAKER_EXITS_ENABLED", "true").lower() == "true"
    # Live only: send order heartbeats so the CLOB cancels all resting orders
    # if the bot stops for 10s (a dead man's switch, like Kalshi's order group).
    POLYMARKET_ORDER_HEARTBEATS_ENABLED = os.getenv("POLYMARKET_ORDER_HEARTBEATS_ENABLED", "true").lower() == "true"
    # Data API positions trail settlement; reconciliation treats this window as lag.
    POLYMARKET_SETTLE_GRACE_SECONDS = float(os.getenv("POLYMARKET_SETTLE_GRACE_SECONDS", "30"))
    POLYMARKET_SETTLEMENT_ALERT_SECONDS = float(os.getenv("POLYMARKET_SETTLEMENT_ALERT_SECONDS", "120"))
    # Gamma end dates are unreliable for sports; entries stop this long after start.
    POLYMARKET_MAX_GAME_HOURS = float(os.getenv("POLYMARKET_MAX_GAME_HOURS", "5"))
    POLYMARKET_MIN_DAILY_VOLUME_USD = float(os.getenv("POLYMARKET_MIN_DAILY_VOLUME_USD", "1000"))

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
    # Fraction of full Kelly used to size entries (settlement Kelly; see
    # PositionManager), against the bankroll: the accounts' equity read from
    # the exchanges (see ReconciliationMixin._update_bankroll).
    KELLY_FRACTION = float(os.getenv("KELLY_FRACTION", "0.25"))
    # Largest entry relative to the contracts resting at the current bid, so
    # stop-loss and timeout exits, which sell only the visible bid, can get out.
    MAX_ENTRY_TO_BID_DEPTH_RATIO = float(os.getenv("MAX_ENTRY_TO_BID_DEPTH_RATIO", "0.5"))
    # Bankroll and total-exposure cap until the account balances are read,
    # and the paper bankroll in shadow or replay mode when the accounts hold
    # nothing. Live always sizes against the measured equity.
    MAX_TOTAL_EXPOSURE = int(os.getenv("MAX_TOTAL_EXPOSURE", "1000"))
    # User-friendly aliases are resolved to Pinnodds dropping-odds sport_id values.
    SPORTS_TO_MONITOR = os.getenv("SPORTS_TO_MONITOR", DEFAULT_SPORTS_TO_MONITOR).split(",")
    
    # Vig Removal (CRITICAL: Pinnacle odds include vig)
    DEVIG_METHOD = os.getenv("DEVIG_METHOD", "power")  # two-way books: multiplicative, power, additive, shin
    # home/draw/away books. Power matches Pinnodds' own nvp (the power method),
    # which three-way alert prices use directly, so both paths agree.
    DEVIG_METHOD_THREE_WAY = os.getenv("DEVIG_METHOD_THREE_WAY", "power")
    # Three-way entries must also clear MIN_EDGE_THRESHOLD with this second
    # method, so an edge that only one devig method produces is refused
    # ("devig_sensitive_edge"). "off" disables the check.
    DEVIG_CHECK_METHOD_THREE_WAY = os.getenv("DEVIG_CHECK_METHOD_THREE_WAY", "multiplicative").strip().lower()
    # Accepted range for the sum of raw implied probabilities of a Pinnacle book.
    # Books outside it are rejected before de-vigging (which would hide them).
    MIN_PINNACLE_OVERROUND = float(os.getenv("MIN_PINNACLE_OVERROUND", "0.98"))
    MAX_PINNACLE_OVERROUND = float(os.getenv("MAX_PINNACLE_OVERROUND", "1.10"))
    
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
    # Contracts traded on the market in the last 24 hours (Kalshi's volume_24h_fp)
    MIN_DAILY_VOLUME = float(os.getenv("MIN_DAILY_VOLUME", "10000"))
    # How often the rolling 24h volume of indexed markets is re-read from Kalshi
    MARKET_VOLUME_REFRESH_SECONDS = float(os.getenv("MARKET_VOLUME_REFRESH_SECONDS", "300"))
    MIN_ORDERBOOK_DEPTH = int(os.getenv("MIN_ORDERBOOK_DEPTH", "50"))  # Minimum 50 contracts at best price
    MIN_SPREAD_LEVELS = int(os.getenv("MIN_SPREAD_LEVELS", "3"))  # Minimum 3 price levels in orderbook
    MAX_BID_ASK_SPREAD = float(os.getenv("MAX_BID_ASK_SPREAD", "0.03"))  # Maximum 3 cent spread; exits pay it, so wide books eat the edge
    
    # Exit Strategy Parameters (Latency Arbitrage)
    EXIT_MONITOR_INTERVAL = float(os.getenv("EXIT_MONITOR_INTERVAL", "0.5"))  # Periodic fallback; book updates wake checks immediately
    MIN_HOLD_TIME_SECONDS = float(os.getenv("MIN_HOLD_TIME_SECONDS", "2.0"))  # Small-profit exits only; convergence exits immediately
    MAX_HOLD_TIME_SECONDS = float(os.getenv("MAX_HOLD_TIME_SECONDS", "60.0"))  # Maximum hold time before forced exit
    # Break-even exits wait longer than other profit taking so convergence has a chance first
    BREAK_EVEN_MIN_HOLD_SECONDS = float(os.getenv("BREAK_EVEN_MIN_HOLD_SECONDS", "5.0"))
    # A pending exit older than this that no component still tracks is
    # released so the position's stop-loss and timeout checks resume.
    PENDING_EXIT_STALE_SECONDS = float(os.getenv("PENDING_EXIT_STALE_SECONDS", "15.0"))
    # Stop-loss and timeout exits may fall back to the last known bid of a
    # stale book only while it is at most this old.
    STALE_EXIT_BID_MAX_AGE_SECONDS = float(os.getenv("STALE_EXIT_BID_MAX_AGE_SECONDS", "30.0"))
    
    # Exit Conditions
    # Target: Exit when Kalshi price converges to within X cents of Pinnacle fair value
    CONVERGENCE_THRESHOLD_CENTS = int(os.getenv("CONVERGENCE_THRESHOLD_CENTS", "2"))  # Exit when within 2 cents of target
    
    # Stop Loss: Exit if price moves against us
    MAX_LOSS_CENTS = int(os.getenv("MAX_LOSS_CENTS", "5"))  # Maximum loss in cents before stop loss
    # Per-attempt slippage from the current best bid, never an unrestricted sell.
    URGENT_EXIT_MAX_SLIPPAGE_CENTS = float(os.getenv("URGENT_EXIT_MAX_SLIPPAGE_CENTS", "2"))
    MAX_URGENT_EXIT_EXPOSURE = float(os.getenv("MAX_URGENT_EXIT_EXPOSURE", "100"))
    URGENT_EXIT_ALERT_SECONDS = float(os.getenv("URGENT_EXIT_ALERT_SECONDS", "5"))

    # Edge gone: exit when the live Pinnacle fair value leaves no more than this
    # many cents of upside over selling at the current bid now
    EDGE_GONE_EXIT_CENTS = float(os.getenv("EDGE_GONE_EXIT_CENTS", "0"))

    # Maker exits: convergence and break-even exits first rest a post-only sell
    # at the ask (one tick inside when the spread allows) instead of selling
    # into the bid. Kalshi expires it after MAKER_EXIT_TIMEOUT_SECONDS; the bot
    # then sells the remainder at the bid. Stop-loss, timeout, edge-gone and
    # operator exits stay immediate and cancel a resting maker exit first.
    MAKER_EXITS_ENABLED = os.getenv("MAKER_EXITS_ENABLED", "false").lower() == "true"
    MAKER_EXIT_TIMEOUT_SECONDS = int(os.getenv("MAKER_EXIT_TIMEOUT_SECONDS", "5"))
    
    # Minimum profit after fees to consider exit
    MIN_NET_PROFIT_DOLLARS = float(os.getenv("MIN_NET_PROFIT_DOLLARS", "0.25"))  # Minimum $0.25 profit after fees
    
    # Fee Structure (Kalshi parabolic fee: 0.07 × P × (1-P) per side)
    # Formula: Fee = 0.07 × Price × (1 - Price) per side
    # CRITICAL: This bot ALWAYS uses round-trip fees (buy + sell)!
    # Formula: Fee per side = 0.07 × Price × (1 - Price)
    # Round-trip fee = 2 × one-way fee
    # Maximum taker fee: $0.04 round-trip ($0.02 per side) at 50¢
    # Maximum maker fee: $0.02 round-trip ($0.01 per side) at 50¢
    # Minimum fee: $0.00 at extreme prices (<2¢ or >98¢)
    
    # Parabolic fee formula coefficients. Markets whose series (or event) fee
    # structure is read from Kalshi are charged KALSHI_FEE_COEFFICIENT × their
    # fee multiplier, with the maker share set by their fee type; these values
    # apply as-is only when a market's fee structure is unknown.
    KALSHI_FEE_COEFFICIENT = float(os.getenv("KALSHI_FEE_COEFFICIENT", "0.07"))  # 7% coefficient for takers
    KALSHI_MAKER_FEE_COEFFICIENT = float(os.getenv("KALSHI_MAKER_FEE_COEFFICIENT", "0.0175"))  # 1.75% for makers (25% of taker)

    # Fee limits and zones. Conservative default disables fee-free pricing
    # because the general schedule still charges at $0.01/$0.99.
    # KALSHI_MAX_FEE is not part of Kalshi's schedule; it caps only the estimate
    # for markets whose fee structure is unknown.
    KALSHI_MAX_FEE = float(os.getenv("KALSHI_MAX_FEE", "0.02"))  # Maximum $0.02 per side
    KALSHI_MIN_FEE = float(os.getenv("KALSHI_MIN_FEE", "0.00"))  # Minimum $0.00 per side
    KALSHI_FEE_FREE_MIN_PRICE = int(os.getenv("KALSHI_FEE_FREE_MIN_PRICE", "0"))
    KALSHI_FEE_FREE_MAX_PRICE = int(os.getenv("KALSHI_FEE_FREE_MAX_PRICE", "100"))
    # Kalshi rounds each order's fee up to the account's balance precision:
    # $0.01 for most accounts, $0.0001 for direct members.
    KALSHI_FEE_PRECISION_DOLLARS = float(os.getenv("KALSHI_FEE_PRECISION_DOLLARS", "0.01"))
    MIN_PROFIT_AFTER_FEES = float(os.getenv("MIN_PROFIT_AFTER_FEES", "0.01"))  # Minimum $0.01 profit per contract
    EXECUTION_FILL_PROBABILITY = float(os.getenv("EXECUTION_FILL_PROBABILITY", "0.5"))
    KALSHI_EXECUTION_FILL_PROBABILITY = float(os.getenv("KALSHI_EXECUTION_FILL_PROBABILITY", str(EXECUTION_FILL_PROBABILITY)))
    POLYMARKET_EXECUTION_FILL_PROBABILITY = float(os.getenv("POLYMARKET_EXECUTION_FILL_PROBABILITY", str(EXECUTION_FILL_PROBABILITY)))
    EXECUTION_CONVERGENCE_PROBABILITY = float(os.getenv("EXECUTION_CONVERGENCE_PROBABILITY", "0.5"))
    EXECUTION_DECAY_PER_SECOND = float(os.getenv("EXECUTION_DECAY_PER_SECOND", "0.1"))
    EXECUTION_RISK_BUFFER_CENTS = float(os.getenv("EXECUTION_RISK_BUFFER_CENTS", "0.5"))
    EXECUTION_REQUEST_TAIL_SECONDS = float(os.getenv("EXECUTION_REQUEST_TAIL_SECONDS", "1.0"))
    # Conditional on a fill: adverse price move and inability to liquidate.
    # Explicit cold-start assumptions, tightened by observed net fill outcomes.
    EXECUTION_REVERSAL_PROBABILITY = float(os.getenv('EXECUTION_REVERSAL_PROBABILITY', '0.25'))
    EXECUTION_REVERSAL_LOSS_CENTS = float(os.getenv('EXECUTION_REVERSAL_LOSS_CENTS', '5'))
    EXECUTION_FAILED_EXIT_PROBABILITY = float(os.getenv('EXECUTION_FAILED_EXIT_PROBABILITY', '0.02'))
    CONTRACT_RULES_FILE = os.getenv('CONTRACT_RULES_FILE', 'data/contract-rules.json')
    VERIFIED_PRICE_MAX_AGE_SECONDS = float(os.getenv('VERIFIED_PRICE_MAX_AGE_SECONDS', '1'))
    MAX_POLYMARKET_DUST_EXPOSURE = float(os.getenv('MAX_POLYMARKET_DUST_EXPOSURE', '10'))
    
    # Risk Management
    MAX_DAILY_LOSS = float(os.getenv("MAX_DAILY_LOSS", "500"))
    MAX_CORRELATED_EXPOSURE = float(os.getenv("MAX_CORRELATED_EXPOSURE", "300"))
    MAX_OPEN_ORDER_NOTIONAL = float(os.getenv("MAX_OPEN_ORDER_NOTIONAL", "500"))
    MAX_OPEN_ORDER_COUNT = int(os.getenv("MAX_OPEN_ORDER_COUNT", "10"))
    MAX_CONTRACTS_PER_MINUTE = int(os.getenv("MAX_CONTRACTS_PER_MINUTE", "250"))
    MAX_TURNOVER_DOLLARS = float(os.getenv("MAX_TURNOVER_DOLLARS", "5000"))
    TURNOVER_WINDOW_SECONDS = float(os.getenv("TURNOVER_WINDOW_SECONDS", "86400"))

    # Portfolio-wide limits complement the per-market and exchange-native gates.
    MAX_EVENT_EXPOSURE = float(os.getenv("MAX_EVENT_EXPOSURE", "300"))
    MAX_SPORT_EXPOSURE = float(os.getenv("MAX_SPORT_EXPOSURE", "800"))
    MAX_LEAGUE_EXPOSURE = float(os.getenv("MAX_LEAGUE_EXPOSURE", "600"))
    MAX_START_BUCKET_EXPOSURE = float(os.getenv("MAX_START_BUCKET_EXPOSURE", "750"))
    MAX_LIQUIDITY_ADJUSTED_LOSS = float(os.getenv("MAX_LIQUIDITY_ADJUSTED_LOSS", "1500"))
    MAX_SETTLEMENT_EXPOSURE = float(os.getenv("MAX_SETTLEMENT_EXPOSURE", "300"))
    MAX_UNRESOLVED_EXPOSURE = float(os.getenv("MAX_UNRESOLVED_EXPOSURE", "200"))
    MAX_FEE_BUDGET_DOLLARS = float(os.getenv("MAX_FEE_BUDGET_DOLLARS", "100"))
    VOLATILITY_TARGET = float(os.getenv("VOLATILITY_TARGET", "0.20"))
    MIN_POSITION_SIZE_MULTIPLIER = float(os.getenv("MIN_POSITION_SIZE_MULTIPLIER", "0.10"))
    MAX_PORTFOLIO_DRAWDOWN = float(os.getenv("MAX_PORTFOLIO_DRAWDOWN", "500"))
    DRAWDOWN_FLOOR_MULTIPLIER = float(os.getenv("DRAWDOWN_FLOOR_MULTIPLIER", "0.25"))
    CONSECUTIVE_LOSS_LIMIT = int(os.getenv("CONSECUTIVE_LOSS_LIMIT", "3"))
    CONSECUTIVE_LOSS_COOLDOWN_SECONDS = float(
        os.getenv("CONSECUTIVE_LOSS_COOLDOWN_SECONDS", "300")
    )
    DEFAULT_STRATEGY_CAPITAL_BUDGET = float(
        os.getenv("DEFAULT_STRATEGY_CAPITAL_BUDGET", "500")
    )
    STRATEGY_CAPITAL_BUDGETS_JSON = os.getenv(
        "STRATEGY_CAPITAL_BUDGETS_JSON", '{"latency_scalp": 500}'
    )
    STRATEGY_CAPITAL_BUDGETS = _parse_strategy_budgets(STRATEGY_CAPITAL_BUDGETS_JSON)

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
    PINNODDS_HEALTH_EVIDENCE_TTL_SECONDS = float(os.getenv("PINNODDS_HEALTH_EVIDENCE_TTL_SECONDS", "30"))
    # Entries only: the oldest Pinnacle price behind a fair value may be at most
    # this old when an entry is evaluated and again just before it is sent.
    # Exits and feed health keep PINNODDS_STALENESS_SECONDS. A stale reference
    # makes fake edges, and the fake edges are the ones that fill
    # (https://pinnodds.com/blog/why-do-positive-ev-bets-disappear-when-i-click-them);
    # choose it from Analytics → Performance by Pinnacle price age.
    PINNODDS_ENTRY_MAX_AGE_SECONDS = float(os.getenv("PINNODDS_ENTRY_MAX_AGE_SECONDS", "5.0"))
    POSITION_EXIT_MANAGEMENT_GRACE_SECONDS = float(os.getenv("POSITION_EXIT_MANAGEMENT_GRACE_SECONDS", "2"))
    FILL_MISMATCH_KILL_SWITCH = os.getenv("FILL_MISMATCH_KILL_SWITCH", "true").lower() == "true"

    # Execution quality monitoring and automatic entry suspension
    EXECUTION_QUALITY_ENABLED = os.getenv("EXECUTION_QUALITY_ENABLED", "true").lower() == "true"
    EXECUTION_QUALITY_WINDOW_SIZE = int(os.getenv("EXECUTION_QUALITY_WINDOW_SIZE", "500"))
    EXECUTION_QUALITY_MIN_FILLS = int(os.getenv("EXECUTION_QUALITY_MIN_FILLS", "20"))
    EXECUTION_QUALITY_MAX_ACK_P95_MS = float(os.getenv("EXECUTION_QUALITY_MAX_ACK_P95_MS", "1000"))
    EXECUTION_QUALITY_MAX_CANCEL_P95_MS = float(os.getenv("EXECUTION_QUALITY_MAX_CANCEL_P95_MS", "1500"))
    EXECUTION_QUALITY_MAX_MEAN_SLIPPAGE_CENTS = float(
        os.getenv("EXECUTION_QUALITY_MAX_MEAN_SLIPPAGE_CENTS", "1.0")
    )
    EXECUTION_QUALITY_MAX_ADVERSE_SELECTION_RATE = float(
        os.getenv("EXECUTION_QUALITY_MAX_ADVERSE_SELECTION_RATE", "0.60")
    )
    EXECUTION_QUALITY_MAX_MEAN_FEE_ERROR_DOLLARS = float(
        os.getenv("EXECUTION_QUALITY_MAX_MEAN_FEE_ERROR_DOLLARS", "0.01")
    )
    EXECUTION_QUALITY_MIN_QUEUE_SAMPLES = int(
        os.getenv("EXECUTION_QUALITY_MIN_QUEUE_SAMPLES", "20")
    )
    EXECUTION_QUALITY_MIN_FILL_PROBABILITY = float(
        os.getenv("EXECUTION_QUALITY_MIN_FILL_PROBABILITY", "0.20")
    )
    EXECUTION_QUALITY_QUEUE_POLL_INTERVAL_SECONDS = float(
        os.getenv("EXECUTION_QUALITY_QUEUE_POLL_INTERVAL_SECONDS", "1.0")
    )
    
    # Execution Settings
    RECONCILIATION_INTERVAL_SECONDS = float(os.getenv("RECONCILIATION_INTERVAL_SECONDS", "5"))
    RECONCILIATION_LAG_TIMEOUT_SECONDS = float(os.getenv("RECONCILIATION_LAG_TIMEOUT_SECONDS", "5"))
    RECONCILIATION_LAG_POLL_SECONDS = float(os.getenv("RECONCILIATION_LAG_POLL_SECONDS", "0.25"))
    RECONCILIATION_MAX_FAILURES = int(os.getenv("RECONCILIATION_MAX_FAILURES", "3"))
    RECONCILIATION_FILL_LIMIT = int(os.getenv("RECONCILIATION_FILL_LIMIT", "1000"))
    EXCHANGE_LIFECYCLE_POLL_SECONDS = float(
        os.getenv("EXCHANGE_LIFECYCLE_POLL_SECONDS", "15")
    )
    
    # Logging
    LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
    LOG_FILE = os.getenv("LOG_FILE", "./logs/bot.log")
    # Every mode uses a persistent local SQLite file on one trading host.
    # The path is not a secret; old file/keyring settings remain readable so an
    # obsolete backend is rejected explicitly rather than silently abandoned.
    LIVE_LEDGER_DATABASE_URL = _resolve_ledger_url(
        os.getenv("LEDGER_DATABASE_URL")
        or _secret_value("LEDGER_DATABASE_URL", "sqlite+aiosqlite:///./data/ledger.db")
    )
    # Shadow mode trades against a paper exchange (src/shadow): orders fill
    # against live books after a simulated round trip, and positions are held
    # and exited. Its fills and positions go to their own ledger, so paper
    # holdings are never restored as real ones or counted toward live limits.
    # SHADOW_PAPER_TRADING=false records orders without filling them.
    SHADOW_PAPER_TRADING = os.getenv("SHADOW_PAPER_TRADING", "true").strip().lower() == "true"
    SHADOW_LEDGER_DATABASE_URL = _resolve_ledger_url(
        os.getenv("SHADOW_LEDGER_DATABASE_URL", "sqlite+aiosqlite:///./data/ledger-shadow.db")
    )
    # Defaults assume a VPS in Ohio (AWS us-east-2, near Kalshi) or Chicago; measure and override.
    SHADOW_KALSHI_LATENCY_MS = float(os.getenv("SHADOW_KALSHI_LATENCY_MS", "20"))
    SHADOW_POLYMARKET_LATENCY_MS = float(os.getenv("SHADOW_POLYMARKET_LATENCY_MS", "100"))
    SHADOW_POLYMARKET_CONFIRMATION_SECONDS = float(os.getenv('SHADOW_POLYMARKET_CONFIRMATION_SECONDS', '2'))
    SHADOW_POLYMARKET_FAILURE_PROBABILITY = float(os.getenv('SHADOW_POLYMARKET_FAILURE_PROBABILITY', '0.01'))
    SHADOW_LATENCY_JITTER = float(os.getenv("SHADOW_LATENCY_JITTER", "0.35"))
    # Minimum Polymarket sports matching delay a paper order waits, and the
    # execution horizon assumes. Gamma can report 0 before a game goes live and
    # the catalog refreshes slowly, so shadow assumes at least the usual 1 s.
    SHADOW_POLYMARKET_SECONDS_DELAY = float(os.getenv("SHADOW_POLYMARKET_SECONDS_DELAY", "1"))
    PAPER_TRADING = OPERATING_MODE == "shadow" and SHADOW_PAPER_TRADING
    LEDGER_DATABASE_URL = SHADOW_LEDGER_DATABASE_URL if PAPER_TRADING else LIVE_LEDGER_DATABASE_URL
    CONTROL_PLANE_ENABLED = os.getenv("CONTROL_PLANE_ENABLED", "false").lower() == "true"
    CONTROL_PLANE_HOST = os.getenv("CONTROL_PLANE_HOST", "127.0.0.1")
    CONTROL_PLANE_PORT = int(os.getenv("CONTROL_PLANE_PORT", "9090"))
    CONTROL_PLANE_TOKEN = _secret_value("CONTROL_PLANE_TOKEN", "")
    DEPLOYMENT_STAGE = os.getenv(
        "DEPLOYMENT_STAGE",
        {"replay": "replay", "shadow": "shadow", "live": "tiny_production"}.get(
            OPERATING_MODE, "shadow"
        ),
    ).strip().lower()
    PRODUCTION_ALLOCATION_FRACTION = float(
        os.getenv("PRODUCTION_ALLOCATION_FRACTION", "0.01")
    )
    DEPLOYMENT_ALLOCATION_MULTIPLIER = (
        PRODUCTION_ALLOCATION_FRACTION if DEPLOYMENT_STAGE == "tiny_production" else 1.0
    )
    EFFECTIVE_MAX_TOTAL_EXPOSURE = max(
        1.0, MAX_TOTAL_EXPOSURE * DEPLOYMENT_ALLOCATION_MULTIPLIER
    )
    EFFECTIVE_MAX_CORRELATED_EXPOSURE = max(
        1.0, MAX_CORRELATED_EXPOSURE * DEPLOYMENT_ALLOCATION_MULTIPLIER
    )
    EFFECTIVE_MAX_DAILY_LOSS = max(
        1.0, MAX_DAILY_LOSS * DEPLOYMENT_ALLOCATION_MULTIPLIER
    )
    EFFECTIVE_MAX_OPEN_ORDER_NOTIONAL = max(
        1.0, MAX_OPEN_ORDER_NOTIONAL * DEPLOYMENT_ALLOCATION_MULTIPLIER
    )
    EFFECTIVE_MAX_OPEN_ORDER_COUNT = max(
        1, int(MAX_OPEN_ORDER_COUNT * DEPLOYMENT_ALLOCATION_MULTIPLIER)
    )
    EFFECTIVE_MAX_CONTRACTS_PER_MINUTE = max(
        1, int(MAX_CONTRACTS_PER_MINUTE * DEPLOYMENT_ALLOCATION_MULTIPLIER)
    )
    EFFECTIVE_MAX_TURNOVER_DOLLARS = max(
        1.0, MAX_TURNOVER_DOLLARS * DEPLOYMENT_ALLOCATION_MULTIPLIER
    )
    MIN_DISK_FREE_BYTES = int(os.getenv("MIN_DISK_FREE_BYTES", str(1024 ** 3)))
    WRITER_LEASE_KEY = os.getenv("WRITER_LEASE_KEY", "").strip() or None
    WRITER_LEASE_TTL_SECONDS = float(os.getenv("WRITER_LEASE_TTL_SECONDS", "15"))
    WRITER_LEASE_RENEW_INTERVAL_SECONDS = float(os.getenv("WRITER_LEASE_RENEW_INTERVAL_SECONDS", "5"))
    EVENT_CAPTURE_ENABLED = os.getenv("EVENT_CAPTURE_ENABLED", "true").lower() == "true"
    REPLAY_CAPTURE_SESSION_ID = os.getenv("REPLAY_CAPTURE_SESSION_ID", "").strip() or None
    REPLAY_STRATEGY_FACTORY = os.getenv("REPLAY_STRATEGY_FACTORY", "").strip() or None
    # Ledger retention (src/storage/retention.py): every reconciliation run for
    # this many full UTC days, then the last run of each day; raw captured feed
    # events (replay only) and analytics events for these many days.
    LEDGER_RETENTION_ENABLED = os.getenv("LEDGER_RETENTION_ENABLED", "true").lower() == "true"
    LEDGER_RETENTION_INTERVAL_SECONDS = float(os.getenv("LEDGER_RETENTION_INTERVAL_SECONDS", "3600"))
    RECONCILIATION_RETENTION_DAYS = int(os.getenv("RECONCILIATION_RETENTION_DAYS", "7"))
    CAPTURE_RETENTION_DAYS = int(os.getenv("CAPTURE_RETENTION_DAYS", "14"))
    CAPTURE_ANALYTICS_RETENTION_DAYS = int(os.getenv("CAPTURE_ANALYTICS_RETENTION_DAYS", "400"))
    
    # Advanced Settings
    MAX_CONCURRENT_ORDERS = int(os.getenv("MAX_CONCURRENT_ORDERS", "10"))
    ENTRY_SUBMISSION_CONCURRENCY = int(os.getenv("ENTRY_SUBMISSION_CONCURRENCY", "2"))
    
    # Rate Limiting (Kalshi token buckets; account limits are refreshed on connect)
    # Most REST endpoints cost 10 tokens. WebSocket market data does not use this budget.
    KALSHI_READ_RATE_LIMIT = int(os.getenv("KALSHI_READ_TOKEN_LIMIT", "200"))
    KALSHI_REST_CONNECT_TIMEOUT_SECONDS = float(os.getenv("KALSHI_REST_CONNECT_TIMEOUT_SECONDS", "1"))
    KALSHI_REST_REQUEST_TIMEOUT_SECONDS = float(os.getenv("KALSHI_REST_REQUEST_TIMEOUT_SECONDS", "2"))
    KALSHI_REST_OPERATION_TIMEOUT_SECONDS = float(os.getenv("KALSHI_REST_OPERATION_TIMEOUT_SECONDS", "5"))
    KALSHI_WRITE_RATE_LIMIT = int(os.getenv("KALSHI_WRITE_TOKEN_LIMIT", "100"))
    KALSHI_READ_TOKEN_CAPACITY = int(os.getenv("KALSHI_READ_TOKEN_CAPACITY", str(KALSHI_READ_RATE_LIMIT)))
    KALSHI_WRITE_TOKEN_CAPACITY = int(os.getenv("KALSHI_WRITE_TOKEN_CAPACITY", str(KALSHI_WRITE_RATE_LIMIT)))
    
    # Circuit Breaker (for market mapping pipeline)
    CIRCUIT_BREAKER_FAILURE_THRESHOLD = int(os.getenv("CIRCUIT_BREAKER_FAILURE_THRESHOLD", "10"))  # Failures before opening
    CIRCUIT_BREAKER_SUCCESS_THRESHOLD = int(os.getenv("CIRCUIT_BREAKER_SUCCESS_THRESHOLD", "3"))  # Successes to close
    CIRCUIT_BREAKER_TIMEOUT_SECONDS = int(os.getenv("CIRCUIT_BREAKER_TIMEOUT_SECONDS", "120"))  # Time before retry (2 min)
    CIRCUIT_BREAKER_WINDOW_SECONDS = int(os.getenv("CIRCUIT_BREAKER_WINDOW_SECONDS", "300"))  # Sliding window (5 min)
    
    # Market Staleness Protection
    MARKET_STALENESS_BUFFER_SECONDS = int(os.getenv("MARKET_STALENESS_BUFFER_SECONDS", "300"))  # Don't trade if closing within 5 min
    
    # Orderbook Staleness Protection
    # Skip trades if a book has not been confirmed current within this threshold.
    # A book is confirmed by its own changes or by any later orderbook message on
    # the same WebSocket connection, so quiet markets stay tradable while the
    # feed flows. Default: 2 seconds.
    ORDERBOOK_STALENESS_SECONDS = float(os.getenv("ORDERBOOK_STALENESS_SECONDS", "2.0"))
    
    @classmethod
    def pinnodds_rest_verification_for(cls, betfair_covers_sport: bool) -> bool:
        """Whether an entry needs Pinnodds REST verification.

        Enforce mode turns REST verification off by default because betfair-odds
        confirms entries instead. For sports betfair-odds does not carry, it
        cannot, so REST verification stays on for them unless explicitly
        disabled. An explicit true/false applies to every sport.
        """
        if cls.PINNODDS_PLAN == "stream":
            return False
        explicit = (cls.PINNODDS_REST_VERIFICATION_REQUESTED or "").strip()
        return cls.PINNODDS_REST_VERIFICATION_ENABLED or (
            not explicit and cls.BETFAIR_ODDS_VERIFICATION_MODE == "enforce" and not betfair_covers_sport
        )

    @classmethod
    def apply_pinnodds_plan_detection(cls, detection) -> tuple[list[str], list[str]]:
        """Use the plan read from the account, and return (errors, warnings).

        ``detection`` is a ``PlanDetection``, or None when the account endpoint
        could not be read; PINNODDS_PLAN then stands. A plan without the drop
        stream, or an expired one, is an error: the bot cannot run on it.
        """
        configured = cls.PINNODDS_PLAN
        if detection is None:
            return [], [f"Could not read the Pinnodds plan from the account; using PINNODDS_PLAN={configured}"]
        name = detection.label or detection.plan_id or "unknown"
        if detection.expired:
            return [f"The Pinnodds plan {name} on PINNODDS_API_KEY has expired; renew it at "
                    "https://pinnodds.com/panel"], []
        if detection.sse is False:
            return [f"The Pinnodds plan {name} on PINNODDS_API_KEY does not include the SSE drop "
                    "stream the bot trades from; upgrade to Stream, Pro + SSE or Scale at "
                    "https://pinnodds.com/panel"], []
        if not detection.usable or detection.plan not in PINNODDS_PLAN_CHOICES:
            return [], [f"Pinnodds plan {name} not recognised ({detection.reason}); "
                        f"using PINNODDS_PLAN={configured}"]
        warnings = []
        if detection.plan != configured and os.getenv("PINNODDS_PLAN"):
            warnings.append(f"PINNODDS_PLAN={configured} does not match the key's plan {name}; "
                            f"using {detection.plan} ({detection.reason})")
        cls.PINNODDS_PLAN = detection.plan
        cls.PINNODDS_PLAN_SOURCE = "detected"
        # REST verification depends on the plan (never on Stream).
        cls.PINNODDS_REST_VERIFICATION_ENABLED = _rest_verification_enabled(
            cls.PINNODDS_REST_VERIFICATION_REQUESTED, cls.BETFAIR_ODDS_VERIFICATION_MODE, cls.PINNODDS_PLAN,
        )
        return [], warnings

    @classmethod
    def _sportsmeld_sport_errors(cls) -> List[str]:
        """Every monitored sport must be one SportsMeld can match to a venue market.

        Games are matched to Kalshi and Polymarket only through SportsMeld, so
        a sport it does not cover (MMA, boxing, esports, golf, handball, the
        mixed sport 10 "Other") could never be traded.
        """
        supported = ", ".join(PINNODDS_SPORTSMELD_SPORTS.values())
        unknown, unsupported = [], []
        for sport in cls.SPORTS_TO_MONITOR:
            if not str(sport).strip():
                continue
            try:
                (sport_id,) = resolve_pinnodds_sports([sport])
            except ValueError:
                unknown.append(str(sport).strip())
                continue
            if sport_id not in PINNODDS_SPORTSMELD_SPORTS:
                unsupported.append(str(sport).strip())
        errors = []
        if unknown:
            errors.append(f"SPORTS_TO_MONITOR has unknown sport(s) {', '.join(unknown)}; "
                          f"use one of: {supported}")
        if unsupported:
            errors.append(f"SPORTS_TO_MONITOR has sport(s) SportsMeld cannot match ({', '.join(unsupported)}); "
                          f"supported: {supported}")
        return errors

    @classmethod
    def pinnodds_sports_to_monitor(cls) -> tuple[list[str], list[str]]:
        """SPORTS_TO_MONITOR for the Pinnodds plan, and the entries dropped from it.

        Volleyball alerts arrive under sport 10 "Other" and are told apart from
        handball by the live volleyball board, a REST request per refresh. It
        runs on every plan (on Stream only on demand); a plan without it would
        drop volleyball rather than monitor it without ever matching.
        """
        if board_runs_on(cls.PINNODDS_PLAN):
            return list(cls.SPORTS_TO_MONITOR), []
        kept, dropped = [], []
        for sport in cls.SPORTS_TO_MONITOR:
            try:
                volleyball = resolve_pinnodds_sports([sport]) == [VOLLEYBALL_SPORT_ID]
            except ValueError:
                volleyball = False  # validation reports unknown names
            (dropped if volleyball else kept).append(sport)
        return kept, dropped

    @classmethod
    def entry_reference_max_age(cls) -> float:
        """Oldest Pinnacle price an entry may rely on: its own limit within the opportunity's life."""
        return min(cls.OPPORTUNITY_TTL_SECONDS, cls.PINNODDS_ENTRY_MAX_AGE_SECONDS)

    @classmethod
    def pinnacle_min_limit(cls, sport_id) -> float:
        """Minimum Pinnacle limit for a Pinnodds sport id; 0 means no filter.

        An invalid override string fails closed (validation rejects it at
        startup, so this only guards configuration changed afterwards).
        """
        try:
            by_sport = parse_sport_limits(cls.PINNACLE_MIN_LIMIT_BY_SPORT)
        except ValueError:
            return float("inf")
        return by_sport.get(sport_id, cls.PINNACLE_MIN_LIMIT)

    @classmethod
    def pinnacle_min_limit_enabled(cls) -> bool:
        """Whether any sport requires a minimum Pinnacle stake limit."""
        try:
            by_sport = parse_sport_limits(cls.PINNACLE_MIN_LIMIT_BY_SPORT)
        except ValueError:
            by_sport = {}
        return cls.PINNACLE_MIN_LIMIT > 0 or any(value > 0 for value in by_sport.values())

    @classmethod
    def _validate_pinnacle_limits(cls) -> List[str]:
        errors = []
        if not 0 <= cls.PINNACLE_MIN_LIMIT < float("inf"):
            errors.append("PINNACLE_MIN_LIMIT must be finite and non-negative")
        try:
            parse_sport_limits(cls.PINNACLE_MIN_LIMIT_BY_SPORT)
        except ValueError as e:
            errors.append(f"PINNACLE_MIN_LIMIT_BY_SPORT is invalid: {e}")
        if not 0 <= cls.PINNACLE_LIMIT_RANK_WEIGHT <= 1:
            errors.append("PINNACLE_LIMIT_RANK_WEIGHT must be between 0 and 1")
        if not 0 <= cls.PINNACLE_MIN_NVP_MOVE < 1:
            errors.append("PINNACLE_MIN_NVP_MOVE must be at least 0 and below 1")
        return errors

    @classmethod
    def _validate_betfair_odds(cls) -> List[str]:
        errors = []
        if not 0 <= cls.BETFAIR_ODDS_COMMISSION_RATE < 1:
            errors.append("BETFAIR_ODDS_COMMISSION_RATE must be between 0 (inclusive) and 1 (exclusive)")
        if cls.BETFAIR_ODDS_VERIFICATION_MODE not in {"off", "observe", "enforce"}:
            return ["BETFAIR_ODDS_VERIFICATION_MODE must be off, observe, or enforce"]
        if cls.BETFAIR_ODDS_VERIFICATION_MODE == "off" or cls.OPERATING_MODE == "replay":
            return errors
        if not cls.BETFAIR_ODDS_API_KEY:
            errors.append("BETFAIR_ODDS_API_KEY is required when BETFAIR_ODDS_VERIFICATION_MODE is on")
        elif _looks_like_placeholder(cls.BETFAIR_ODDS_API_KEY):
            errors.append("BETFAIR_ODDS_API_KEY still contains an example placeholder")
        if urlparse(cls.BETFAIR_ODDS_WS_URL).scheme not in {"ws", "wss"}:
            errors.append("BETFAIR_ODDS_WS_URL must be a WS(S) URL")
        if not 0 < cls.BETFAIR_ODDS_MAX_MESSAGE_BYTES <= 67108864:
            errors.append("BETFAIR_ODDS_MAX_MESSAGE_BYTES must be between 1 and 67108864")
        if cls.BETFAIR_ODDS_WS_MODE not in {"full", "delta"}:
            errors.append("BETFAIR_ODDS_WS_MODE must be full or delta")
        for name in ("BETFAIR_ODDS_MAX_AGE_SECONDS", "BETFAIR_ODDS_MIN_LIQUIDITY",
                     "BETFAIR_ODDS_MAX_SPREAD", "BETFAIR_ODDS_START_TOLERANCE_MINUTES"):
            if getattr(cls, name) <= 0:
                errors.append(f"{name} must be positive")
        if not 0 < cls.BETFAIR_ODDS_SUSPENSION_WINDOW_SECONDS <= 30:
            errors.append("BETFAIR_ODDS_SUSPENSION_WINDOW_SECONDS must be finite and in (0, 30]")
        if not 0 < cls.BETFAIR_ODDS_MAX_QUOTE_AGE_SECONDS < float("inf"):
            errors.append("BETFAIR_ODDS_MAX_QUOTE_AGE_SECONDS must be finite and positive")
        if not -1 < cls.BETFAIR_ODDS_MIN_EDGE < 1:
            errors.append("BETFAIR_ODDS_MIN_EDGE must be between -1 and 1")
        return errors

    @classmethod
    def _validate_polymarket_trading(cls) -> List[str]:
        if not cls.POLYMARKET_TRADING_ENABLED or cls.OPERATING_MODE == "replay":
            return []
        errors = []
        if cls.OPERATING_MODE == "live":
            if not (cls.POLYMARKET_PRIVATE_KEY or cls.POLYMARKET_SESSION_KEY):
                errors.append(
                    "Live Polymarket trading needs POLYMARKET_PRIVATE_KEY or POLYMARKET_SESSION_KEY"
                )
            for name in ("POLYMARKET_PRIVATE_KEY", "POLYMARKET_SESSION_KEY"):
                if getattr(cls, name) and _looks_like_placeholder(getattr(cls, name)):
                    errors.append(f"{name} still contains an example placeholder")
            if cls.POLYMARKET_SESSION_KEY and not cls.POLYMARKET_WALLET_ADDRESS:
                errors.append(
                    "POLYMARKET_SESSION_KEY needs POLYMARKET_WALLET_ADDRESS: the Deposit Wallet it trades for"
                )
        api_credentials = (cls.POLYMARKET_API_KEY, cls.POLYMARKET_API_SECRET, cls.POLYMARKET_API_PASSPHRASE)
        if any(api_credentials) and not all(api_credentials):
            errors.append(
                "Set POLYMARKET_API_KEY, POLYMARKET_API_SECRET and POLYMARKET_API_PASSPHRASE together, "
                "or leave all three empty to derive them from the private key"
            )
        if bool(cls.POLYMARKET_RELAYER_API_KEY) != bool(cls.POLYMARKET_RELAYER_API_KEY_ADDRESS):
            errors.append(
                "Set POLYMARKET_RELAYER_API_KEY and POLYMARKET_RELAYER_API_KEY_ADDRESS together, or leave both empty"
            )
        if cls.POLYMARKET_FILL_CONFIRMATION not in {"CONFIRMED", "MINED"}:
            errors.append("POLYMARKET_FILL_CONFIRMATION must be CONFIRMED or MINED")
        for name in ("POLYMARKET_SETTLE_GRACE_SECONDS", "POLYMARKET_SETTLEMENT_ALERT_SECONDS",
                     "POLYMARKET_MAX_GAME_HOURS"):
            if not 0 < getattr(cls, name) < float("inf"):
                errors.append(f"{name} must be finite and positive")
        if cls.POLYMARKET_MIN_DAILY_VOLUME_USD < 0:
            errors.append("POLYMARKET_MIN_DAILY_VOLUME_USD must be non-negative")
        return errors

    @classmethod
    def _validate_polymarket_observer(cls) -> List[str]:
        if not (cls.POLYMARKET_OBSERVER_ENABLED or cls.POLYMARKET_TRADING_ENABLED):
            return []
        errors = []
        if urlparse(cls.POLYMARKET_GAMMA_URL).scheme != "https":
            errors.append("POLYMARKET_GAMMA_URL must be an HTTPS URL")
        if urlparse(cls.POLYMARKET_MARKET_WS_URL).scheme not in {"ws", "wss"}:
            errors.append("POLYMARKET_MARKET_WS_URL must be a WS(S) URL")
        if not 0 < cls.POLYMARKET_OBSERVER_WINDOW_SECONDS <= 300:
            errors.append("POLYMARKET_OBSERVER_WINDOW_SECONDS must be in (0, 300]")
        for name in ('POLYMARKET_REQUEST_TAIL_FLOOR_SECONDS', 'POLYMARKET_QUEUE_TAIL_FLOOR_SECONDS'):
            value = getattr(cls, name)
            if not math.isfinite(value) or value <= 0:
                errors.append(f'{name} must be finite and positive')
        if cls.POLYMARKET_OBSERVER_REFERENCE_SIZE <= 0:
            errors.append("POLYMARKET_OBSERVER_REFERENCE_SIZE must be positive")
        if cls.POLYMARKET_CATALOG_REFRESH_SECONDS < 60:
            errors.append("POLYMARKET_CATALOG_REFRESH_SECONDS must be at least 60")
        return errors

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

        if cls.SECRET_PROVIDER not in SecretResolver.VALID_PROVIDERS:
            errors.append("SECRET_PROVIDER must be environment, file, or keyring")
        if cls.OPERATING_MODE == "live" and cls.SECRET_PROVIDER == "environment":
            errors.append("Live mode requires SECRET_PROVIDER=file or keyring")
        if cls.KALSHI_KEY_ACCESS not in {"trading", "read_only"}:
            errors.append("KALSHI_KEY_ACCESS must be trading or read_only")
        if cls.INSTANCE_ROLE == "standby" and cls.KALSHI_KEY_ACCESS != "read_only":
            errors.append("Standby monitoring requires a read-only Kalshi key")
        if cls.SUBMISSIONS_ENABLED and cls.KALSHI_KEY_ACCESS != "trading":
            errors.append("Order submission requires a trading-enabled Kalshi key")
        
        if cls.TRADING_VENUES not in TRADING_VENUE_CHOICES:
            errors.append("TRADING_VENUES must be kalshi, polymarket, or both")

        # Required credentials (replay is deliberately offline). Kalshi and
        # SportsMeld are only needed when Kalshi trades.
        kalshi_required = cls.OPERATING_MODE != "replay" and cls.KALSHI_TRADING_ENABLED
        if kalshi_required and not cls.KALSHI_API_KEY_ID:
            errors.append("KALSHI_API_KEY_ID is required")
        elif kalshi_required and _looks_like_placeholder(cls.KALSHI_API_KEY_ID):
            errors.append("KALSHI_API_KEY_ID still contains an example placeholder")

        if kalshi_required and not cls.KALSHI_PRIVATE_KEY_PATH_RAW:
            errors.append("KALSHI_PRIVATE_KEY_PATH is required")
        elif kalshi_required:
            private_key_path = Path(cls.KALSHI_PRIVATE_KEY_PATH)
            if not private_key_path.exists():
                errors.append("Configured Kalshi private key file was not found")
            elif not private_key_path.is_file():
                errors.append("Configured Kalshi private key reference must point to a file")
            else:
                try:
                    with private_key_path.open("rb"):
                        pass
                except OSError as exc:
                    errors.append(
                        f"Configured Kalshi private key file is not readable: {type(exc).__name__}"
                    )
        
        if cls.OPERATING_MODE != "replay" and not cls.PINNODDS_API_KEY:
            errors.append("PINNODDS_API_KEY is required")
        elif cls.OPERATING_MODE != "replay" and _looks_like_placeholder(cls.PINNODDS_API_KEY):
            errors.append("PINNODDS_API_KEY still contains an example placeholder")

        parsed_pinnodds_url = urlparse(cls.PINNODDS_SSE_URL)
        if parsed_pinnodds_url.scheme not in {"http", "https"} or not parsed_pinnodds_url.netloc:
            errors.append("PINNODDS_SSE_URL must be an HTTP(S) SSE endpoint")
        elif parsed_pinnodds_url.path != "/odds-drop":
            errors.append("PINNODDS_SSE_URL must be the live /odds-drop stream; prematch is not traded")

        # SportsMeld matches games for every venue: Kalshi, Polymarket trading
        # and the Polymarket lag observer.
        sportsmeld_required = kalshi_required or (cls.OPERATING_MODE != "replay" and (
            cls.POLYMARKET_TRADING_ENABLED or cls.POLYMARKET_OBSERVER_ENABLED))
        if sportsmeld_required and not cls.SPORTSMELD_API_KEY:
            errors.append("SPORTSMELD_API_KEY is required")
        elif sportsmeld_required and _looks_like_placeholder(cls.SPORTSMELD_API_KEY):
            errors.append("SPORTSMELD_API_KEY still contains an example placeholder")

        parsed_sportsmeld_url = urlparse(cls.SPORTSMELD_BASE_URL)
        if parsed_sportsmeld_url.scheme not in {"http", "https"} or not parsed_sportsmeld_url.netloc:
            errors.append("SPORTSMELD_BASE_URL must be an HTTP(S) URL")
        if cls.SPORTSMELD_PLAN_ERROR:
            errors.append(cls.SPORTSMELD_PLAN_ERROR)
        if cls.SPORTSMELD_TIMEOUT_SECONDS <= 0:
            errors.append("SPORTSMELD_TIMEOUT_SECONDS must be positive")
        if cls.SPORTSMELD_BATCH_INTERVAL_SECONDS < 0:
            errors.append("SPORTSMELD_BATCH_INTERVAL_SECONDS must be non-negative")
        if cls.KALSHI_MARKET_INDEX_REFRESH_SECONDS < 60:
            errors.append("KALSHI_MARKET_INDEX_REFRESH_SECONDS must be at least 60")
        errors.extend(cls._validate_betfair_odds())
        errors.extend(cls._validate_polymarket_observer())
        errors.extend(cls._validate_polymarket_trading())
        errors.extend(cls._validate_pinnacle_limits())

        if cls.PINNODDS_DROP_BOOK_COHERENCE_SECONDS <= 0:
            errors.append(
                "PINNODDS_DROP_BOOK_COHERENCE_SECONDS must be positive, "
                f"got {cls.PINNODDS_DROP_BOOK_COHERENCE_SECONDS}"
            )

        if not 0 < cls.PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS < float("inf"):
            errors.append("PINNODDS_REST_VERIFICATION_TIMEOUT_SECONDS must be finite and positive")
        if cls.PINNODDS_PLAN not in PINNODDS_PLAN_CHOICES:
            errors.append(
                f"PINNODDS_PLAN must be one of {', '.join(PINNODDS_PLAN_CHOICES)} (a plan with the "
                f"SSE drop stream), got {cls.PINNODDS_PLAN!r}"
            )
        if not 0 < cls.PINNODDS_DATA_SILENCE_SECONDS < float("inf"):
            errors.append("PINNODDS_DATA_SILENCE_SECONDS must be finite and positive")
        if not 0 < cls.PINNODDS_STREAM_IDLE_SECONDS < float("inf"):
            errors.append("PINNODDS_STREAM_IDLE_SECONDS must be finite and positive")
        if not 0 < cls.PINNODDS_CONNECT_TIMEOUT_SECONDS < float("inf"):
            errors.append("PINNODDS_CONNECT_TIMEOUT_SECONDS must be finite and positive")

        # Trading parameters (probabilities and percentages: 0-1)
        if not 0 <= cls.MIN_EDGE_THRESHOLD <= 1:
            errors.append(f"MIN_EDGE_THRESHOLD must be between 0 and 1, got {cls.MIN_EDGE_THRESHOLD}")
        
        if not 0 <= cls.MIN_OPPORTUNITY_SCORE <= 1:
            errors.append(f"MIN_OPPORTUNITY_SCORE must be between 0 and 1, got {cls.MIN_OPPORTUNITY_SCORE}")
        
        # Position sizes (must be positive)
        
        if not 0 < cls.KELLY_FRACTION <= 1:
            errors.append(f"KELLY_FRACTION must be in (0, 1], got {cls.KELLY_FRACTION}")
        if not 0 < cls.MAX_ENTRY_TO_BID_DEPTH_RATIO < float("inf"):
            errors.append(
                f"MAX_ENTRY_TO_BID_DEPTH_RATIO must be finite and positive, got {cls.MAX_ENTRY_TO_BID_DEPTH_RATIO}"
            )
        if cls.MAX_TOTAL_EXPOSURE <= 0:
            errors.append(f"MAX_TOTAL_EXPOSURE must be positive, got {cls.MAX_TOTAL_EXPOSURE}")
        
        if cls.MAX_TRACKED_OPPORTUNITIES <= 0:
            errors.append(f"MAX_TRACKED_OPPORTUNITIES must be positive, got {cls.MAX_TRACKED_OPPORTUNITIES}")
        
        # Liquidity thresholds (must be positive)
        if cls.MIN_DAILY_VOLUME < 0:
            errors.append(f"MIN_DAILY_VOLUME must be non-negative, got {cls.MIN_DAILY_VOLUME}")

        if cls.MARKET_VOLUME_REFRESH_SECONDS <= 0:
            errors.append(
                f"MARKET_VOLUME_REFRESH_SECONDS must be positive, got {cls.MARKET_VOLUME_REFRESH_SECONDS}"
            )
        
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
        if not 0 <= cls.URGENT_EXIT_MAX_SLIPPAGE_CENTS <= 99:
            errors.append('URGENT_EXIT_MAX_SLIPPAGE_CENTS must be finite and between 0 and 99')
        for name in ('MAX_URGENT_EXIT_EXPOSURE', 'URGENT_EXIT_ALERT_SECONDS'):
            if not 0 < getattr(cls, name) < float('inf'):
                errors.append(f'{name} must be finite and positive')
        
        if cls.MAX_HOLD_TIME_SECONDS <= 0:
            errors.append(f"MAX_HOLD_TIME_SECONDS must be positive, got {cls.MAX_HOLD_TIME_SECONDS}")
        
        if cls.MIN_HOLD_TIME_SECONDS >= cls.MAX_HOLD_TIME_SECONDS:
            errors.append(
                f"MIN_HOLD_TIME_SECONDS ({cls.MIN_HOLD_TIME_SECONDS}) must be less than "
                f"MAX_HOLD_TIME_SECONDS ({cls.MAX_HOLD_TIME_SECONDS})"
            )
        
        if cls.PENDING_EXIT_STALE_SECONDS <= 0:
            errors.append(
                f"PENDING_EXIT_STALE_SECONDS must be positive, got {cls.PENDING_EXIT_STALE_SECONDS}"
            )
        if not 0 < cls.STALE_EXIT_BID_MAX_AGE_SECONDS < float("inf"):
            errors.append(
                "STALE_EXIT_BID_MAX_AGE_SECONDS must be finite and positive, "
                f"got {cls.STALE_EXIT_BID_MAX_AGE_SECONDS}"
            )
        if cls.BREAK_EVEN_MIN_HOLD_SECONDS < 0:
            errors.append(
                f"BREAK_EVEN_MIN_HOLD_SECONDS must be non-negative, got {cls.BREAK_EVEN_MIN_HOLD_SECONDS}"
            )
        if not 1 <= cls.MAKER_EXIT_TIMEOUT_SECONDS <= 30:
            errors.append(
                f"MAKER_EXIT_TIMEOUT_SECONDS must be between 1 and 30, got {cls.MAKER_EXIT_TIMEOUT_SECONDS}"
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
        
        if cls.MIN_NET_PROFIT_DOLLARS < 0:
            errors.append(f"MIN_NET_PROFIT_DOLLARS must be non-negative, got {cls.MIN_NET_PROFIT_DOLLARS}")
        
        # Fee structure (must be positive and reasonable)
        if not 0 <= cls.KALSHI_FEE_COEFFICIENT <= 1:
            errors.append(f"KALSHI_FEE_COEFFICIENT must be between 0 and 1, got {cls.KALSHI_FEE_COEFFICIENT}")
        
        if cls.KALSHI_FEE_PRECISION_DOLLARS not in (0.01, 0.0001):
            errors.append(
                "KALSHI_FEE_PRECISION_DOLLARS must be 0.01 or 0.0001 (direct members), "
                f"got {cls.KALSHI_FEE_PRECISION_DOLLARS}"
            )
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
        for name in ("EXECUTION_FILL_PROBABILITY", "KALSHI_EXECUTION_FILL_PROBABILITY",
                     "POLYMARKET_EXECUTION_FILL_PROBABILITY", "EXECUTION_CONVERGENCE_PROBABILITY",
                     "EXECUTION_DECAY_PER_SECOND", "EXECUTION_RISK_BUFFER_CENTS", "EXECUTION_REQUEST_TAIL_SECONDS"):
            value = getattr(cls, name)
            if not math.isfinite(value) or value < 0 or (
                name.endswith("PROBABILITY") and not 0 < value <= 1
            ):
                errors.append(f"{name} must be finite and nonnegative (probabilities in (0, 1])")
        for name in ('EXECUTION_REVERSAL_PROBABILITY', 'EXECUTION_FAILED_EXIT_PROBABILITY',
                     'SHADOW_POLYMARKET_FAILURE_PROBABILITY'):
            value = getattr(cls, name)
            if not math.isfinite(value) or not 0 <= value <= 1:
                errors.append(f'{name} must be between 0 and 1')
        if cls.EXECUTION_REVERSAL_PROBABILITY + cls.EXECUTION_FAILED_EXIT_PROBABILITY > 1:
            errors.append('Execution reversal and failed-exit probabilities must sum to at most 1')
        for name in ('EXECUTION_REVERSAL_LOSS_CENTS', 'SHADOW_POLYMARKET_CONFIRMATION_SECONDS',
                     'MAX_POLYMARKET_DUST_EXPOSURE', 'VERIFIED_PRICE_MAX_AGE_SECONDS'):
            value = getattr(cls, name)
            if not math.isfinite(value) or value < 0:
                errors.append(f'{name} must be finite and nonnegative')
        if cls.VERIFIED_PRICE_MAX_AGE_SECONDS <= 0:
            errors.append('VERIFIED_PRICE_MAX_AGE_SECONDS must be positive')
        
        # Risk management (must be positive)
        if cls.MAX_DAILY_LOSS <= 0:
            errors.append(f"MAX_DAILY_LOSS must be positive, got {cls.MAX_DAILY_LOSS}")
        
        if cls.MAX_CORRELATED_EXPOSURE <= 0:
            errors.append(f"MAX_CORRELATED_EXPOSURE must be positive, got {cls.MAX_CORRELATED_EXPOSURE}")
        
        if cls.OPERATING_MODE not in {"live", "shadow", "replay"}:
            errors.append("OPERATING_MODE must be live, shadow, or replay")
        if cls.INSTANCE_ROLE not in {"writer", "standby"}:
            errors.append("INSTANCE_ROLE must be writer or standby")
        if not 0 <= cls.KALSHI_SUBACCOUNT <= 63:
            errors.append("KALSHI_SUBACCOUNT must be between 0 and 63")
        if cls.SUBMISSIONS_ENABLED and cls.KALSHI_ORDER_GROUP_ID and _looks_like_placeholder(cls.KALSHI_ORDER_GROUP_ID):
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
        portfolio_positive = (
            "MAX_EVENT_EXPOSURE", "MAX_SPORT_EXPOSURE", "MAX_LEAGUE_EXPOSURE",
            "MAX_START_BUCKET_EXPOSURE", "MAX_LIQUIDITY_ADJUSTED_LOSS",
            "MAX_SETTLEMENT_EXPOSURE", "MAX_UNRESOLVED_EXPOSURE",
            "MAX_FEE_BUDGET_DOLLARS", "VOLATILITY_TARGET",
            "MAX_PORTFOLIO_DRAWDOWN", "CONSECUTIVE_LOSS_COOLDOWN_SECONDS",
            "DEFAULT_STRATEGY_CAPITAL_BUDGET",
        )
        if any(getattr(cls, name) <= 0 for name in portfolio_positive):
            errors.append("Portfolio exposure, loss, fee, volatility, and budget limits must be positive")
        if not 0 < cls.MIN_POSITION_SIZE_MULTIPLIER <= 1:
            errors.append("MIN_POSITION_SIZE_MULTIPLIER must be greater than 0 and at most 1")
        if not 0 < cls.DRAWDOWN_FLOOR_MULTIPLIER <= 1:
            errors.append("DRAWDOWN_FLOOR_MULTIPLIER must be greater than 0 and at most 1")
        if cls.CONSECUTIVE_LOSS_LIMIT <= 0:
            errors.append("CONSECUTIVE_LOSS_LIMIT must be positive")
        if not cls.STRATEGY_CAPITAL_BUDGETS or any(
            budget <= 0 for budget in cls.STRATEGY_CAPITAL_BUDGETS.values()
        ):
            errors.append("STRATEGY_CAPITAL_BUDGETS_JSON must be a non-empty object of positive budgets")
        if cls.CONTROL_PLANE_ENABLED and not cls.CONTROL_PLANE_TOKEN:
            errors.append("CONTROL_PLANE_TOKEN is required when CONTROL_PLANE_ENABLED=true")
        elif cls.CONTROL_PLANE_ENABLED and cls.CONTROL_PLANE_TOKEN and _looks_like_placeholder(cls.CONTROL_PLANE_TOKEN):
            errors.append("CONTROL_PLANE_TOKEN still contains an example placeholder")
        if cls.SUBMISSIONS_ENABLED and not cls.CONTROL_PLANE_ENABLED:
            errors.append("Live trading requires CONTROL_PLANE_ENABLED=true")
        # Shadow and live both watch the real market; Kalshi's demo exchange
        # is not supported.
        if cls.OPERATING_MODE != "replay" and any(
            "demo" in url.lower() for url in (cls.KALSHI_BASE_URL, cls.KALSHI_WS_URL)
        ):
            errors.append("KALSHI_BASE_URL and KALSHI_WS_URL must use Kalshi production")
        stage_modes = {
            "replay": "replay", "shadow": "shadow",
            "tiny_production": "live", "production": "live",
        }
        if cls.DEPLOYMENT_STAGE not in stage_modes:
            errors.append(
                "DEPLOYMENT_STAGE must be replay, shadow, tiny_production, or production"
            )
        elif stage_modes[cls.DEPLOYMENT_STAGE] != cls.OPERATING_MODE:
            errors.append("DEPLOYMENT_STAGE does not match OPERATING_MODE")
        if not 0 < cls.PRODUCTION_ALLOCATION_FRACTION <= 1:
            errors.append("PRODUCTION_ALLOCATION_FRACTION must be greater than 0 and at most 1")
        if (
            cls.DEPLOYMENT_STAGE == "tiny_production"
            and cls.PRODUCTION_ALLOCATION_FRACTION > 0.01
        ):
            errors.append("tiny_production allocation must not exceed 1%")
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

        if cls.EXECUTION_QUALITY_WINDOW_SIZE <= 0:
            errors.append("EXECUTION_QUALITY_WINDOW_SIZE must be positive")
        if not 1 <= cls.EXECUTION_QUALITY_MIN_FILLS <= cls.EXECUTION_QUALITY_WINDOW_SIZE:
            errors.append(
                "EXECUTION_QUALITY_MIN_FILLS must be between 1 and EXECUTION_QUALITY_WINDOW_SIZE"
            )
        if cls.EXECUTION_QUALITY_MAX_ACK_P95_MS <= 0:
            errors.append("EXECUTION_QUALITY_MAX_ACK_P95_MS must be positive")
        if cls.EXECUTION_QUALITY_MAX_CANCEL_P95_MS <= 0:
            errors.append("EXECUTION_QUALITY_MAX_CANCEL_P95_MS must be positive")
        if cls.EXECUTION_QUALITY_MAX_MEAN_SLIPPAGE_CENTS < 0:
            errors.append("EXECUTION_QUALITY_MAX_MEAN_SLIPPAGE_CENTS must be non-negative")
        if not 0 <= cls.EXECUTION_QUALITY_MAX_ADVERSE_SELECTION_RATE <= 1:
            errors.append("EXECUTION_QUALITY_MAX_ADVERSE_SELECTION_RATE must be between 0 and 1")
        if cls.EXECUTION_QUALITY_MAX_MEAN_FEE_ERROR_DOLLARS < 0:
            errors.append("EXECUTION_QUALITY_MAX_MEAN_FEE_ERROR_DOLLARS must be non-negative")
        if not 1 <= cls.EXECUTION_QUALITY_MIN_QUEUE_SAMPLES <= cls.EXECUTION_QUALITY_WINDOW_SIZE:
            errors.append(
                "EXECUTION_QUALITY_MIN_QUEUE_SAMPLES must be between 1 and EXECUTION_QUALITY_WINDOW_SIZE"
            )
        if not 0 <= cls.EXECUTION_QUALITY_MIN_FILL_PROBABILITY <= 1:
            errors.append("EXECUTION_QUALITY_MIN_FILL_PROBABILITY must be between 0 and 1")
        if cls.EXECUTION_QUALITY_QUEUE_POLL_INTERVAL_SECONDS <= 0:
            errors.append("EXECUTION_QUALITY_QUEUE_POLL_INTERVAL_SECONDS must be positive")

        if cls.POSITION_EXIT_MANAGEMENT_GRACE_SECONDS < 0:
            errors.append(
                "POSITION_EXIT_MANAGEMENT_GRACE_SECONDS must be non-negative, "
                f"got {cls.POSITION_EXIT_MANAGEMENT_GRACE_SECONDS}"
            )
        
        # Execution settings
        if cls.RECONCILIATION_INTERVAL_SECONDS <= 0:
            errors.append("RECONCILIATION_INTERVAL_SECONDS must be positive")
        if cls.LEDGER_RETENTION_INTERVAL_SECONDS <= 0:
            errors.append("LEDGER_RETENTION_INTERVAL_SECONDS must be positive")
        for name in ("RECONCILIATION_RETENTION_DAYS", "CAPTURE_RETENTION_DAYS", "CAPTURE_ANALYTICS_RETENTION_DAYS"):
            if getattr(cls, name) < 1:
                errors.append(f"{name} must be at least 1")
        if cls.CAPTURE_ANALYTICS_RETENTION_DAYS < cls.CAPTURE_RETENTION_DAYS:
            errors.append("CAPTURE_ANALYTICS_RETENTION_DAYS must be at least CAPTURE_RETENTION_DAYS")
        if cls.RECONCILIATION_LAG_TIMEOUT_SECONDS < 0:
            errors.append("RECONCILIATION_LAG_TIMEOUT_SECONDS must be non-negative")
        if cls.RECONCILIATION_LAG_POLL_SECONDS <= 0:
            errors.append("RECONCILIATION_LAG_POLL_SECONDS must be positive")
        if cls.RECONCILIATION_MAX_FAILURES <= 0:
            errors.append("RECONCILIATION_MAX_FAILURES must be positive")
        if not 1 <= cls.RECONCILIATION_FILL_LIMIT <= 1000:
            errors.append("RECONCILIATION_FILL_LIMIT must be between 1 and 1000")
        if cls.EXCHANGE_LIFECYCLE_POLL_SECONDS <= 0:
            errors.append("EXCHANGE_LIFECYCLE_POLL_SECONDS must be positive")
        
        if cls.ENTRY_SUBMISSION_CONCURRENCY not in (1, 2):
            errors.append('ENTRY_SUBMISSION_CONCURRENCY must be 1 or 2')
        if cls.MAX_CONCURRENT_ORDERS <= 0:
            errors.append(f"MAX_CONCURRENT_ORDERS must be positive, got {cls.MAX_CONCURRENT_ORDERS}")

        if cls.PINNODDS_STALENESS_SECONDS <= 0:
            errors.append(f"PINNODDS_STALENESS_SECONDS must be positive, got {cls.PINNODDS_STALENESS_SECONDS}")
        if not 0 < cls.PINNODDS_HEALTH_EVIDENCE_TTL_SECONDS < float('inf'):
            errors.append("PINNODDS_HEALTH_EVIDENCE_TTL_SECONDS must be finite and positive")
        if not 0 < cls.PINNODDS_ENTRY_MAX_AGE_SECONDS <= cls.PINNODDS_STALENESS_SECONDS:
            # Older prices are purged from the cache, so a larger limit would do nothing.
            errors.append(
                "PINNODDS_ENTRY_MAX_AGE_SECONDS must be positive and at most PINNODDS_STALENESS_SECONDS "
                f"({cls.PINNODDS_STALENESS_SECONDS:g}), got {cls.PINNODDS_ENTRY_MAX_AGE_SECONDS:g}"
            )

        # Rate limiting (must be positive)
        rest_timeouts = (cls.KALSHI_REST_CONNECT_TIMEOUT_SECONDS,
                         cls.KALSHI_REST_REQUEST_TIMEOUT_SECONDS,
                         cls.KALSHI_REST_OPERATION_TIMEOUT_SECONDS)
        if (not all(math.isfinite(value) and value > 0 for value in rest_timeouts)
                or not rest_timeouts[0] <= rest_timeouts[1] <= rest_timeouts[2]):
            errors.append("Kalshi REST timeouts must be finite, positive, and satisfy connect <= request <= operation")
        if cls.KALSHI_READ_RATE_LIMIT <= 0:
            errors.append(f"KALSHI_READ_RATE_LIMIT must be positive, got {cls.KALSHI_READ_RATE_LIMIT}")
        
        if cls.KALSHI_WRITE_RATE_LIMIT <= 0:
            errors.append(f"KALSHI_WRITE_RATE_LIMIT must be positive, got {cls.KALSHI_WRITE_RATE_LIMIT}")

        if cls.KALSHI_READ_TOKEN_CAPACITY <= 0:
            errors.append(f"KALSHI_READ_TOKEN_CAPACITY must be positive, got {cls.KALSHI_READ_TOKEN_CAPACITY}")

        if cls.KALSHI_WRITE_TOKEN_CAPACITY <= 0:
            errors.append(f"KALSHI_WRITE_TOKEN_CAPACITY must be positive, got {cls.KALSHI_WRITE_TOKEN_CAPACITY}")
        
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

        try:
            sqlite_database_path(cls.LEDGER_DATABASE_URL)
        except ValueError as exc:
            errors.append(str(exc))
        if cls.PAPER_TRADING and cls.SHADOW_LEDGER_DATABASE_URL == cls.LIVE_LEDGER_DATABASE_URL:
            errors.append("SHADOW_LEDGER_DATABASE_URL must differ from LEDGER_DATABASE_URL: "
                          "paper positions must never share the live ledger")
        for name in ("SHADOW_KALSHI_LATENCY_MS", "SHADOW_POLYMARKET_LATENCY_MS"):
            value = getattr(cls, name)
            if not math.isfinite(value) or not 0 <= value <= 60000:
                errors.append(f"{name} must be between 0 and 60000 milliseconds")
        
        if not math.isfinite(cls.SHADOW_LATENCY_JITTER) or not 0 <= cls.SHADOW_LATENCY_JITTER <= 2:
            errors.append("SHADOW_LATENCY_JITTER must be between 0 and 2")
        if not math.isfinite(cls.SHADOW_POLYMARKET_SECONDS_DELAY) or not 0 <= cls.SHADOW_POLYMARKET_SECONDS_DELAY <= 60:
            errors.append("SHADOW_POLYMARKET_SECONDS_DELAY must be between 0 and 60 seconds")

        # Devig method (must be valid)
        valid_devig_methods = ["multiplicative", "power", "additive", "shin"]
        if cls.DEVIG_METHOD not in valid_devig_methods:
            errors.append(f"DEVIG_METHOD must be one of {valid_devig_methods}, got {cls.DEVIG_METHOD}")
        if cls.DEVIG_METHOD_THREE_WAY not in valid_devig_methods:
            errors.append(
                f"DEVIG_METHOD_THREE_WAY must be one of {valid_devig_methods}, "
                f"got {cls.DEVIG_METHOD_THREE_WAY}"
            )
        if cls.DEVIG_CHECK_METHOD_THREE_WAY not in valid_devig_methods + ["off"]:
            errors.append(
                f"DEVIG_CHECK_METHOD_THREE_WAY must be one of {valid_devig_methods + ['off']}, "
                f"got {cls.DEVIG_CHECK_METHOD_THREE_WAY}"
            )
        if not 0 < cls.MIN_PINNACLE_OVERROUND <= 1.0 <= cls.MAX_PINNACLE_OVERROUND:
            errors.append(
                "Pinnacle overround bounds must satisfy "
                "0 < MIN_PINNACLE_OVERROUND <= 1.0 <= MAX_PINNACLE_OVERROUND"
            )
        
        # Sports list (must not be empty)
        if not cls.SPORTS_TO_MONITOR:
            errors.append("SPORTS_TO_MONITOR must not be empty")
        elif not cls.pinnodds_sports_to_monitor()[0]:
            errors.append(
                "SPORTS_TO_MONITOR has only volleyball, which the Pinnodds Stream plan cannot "
                "trade (it needs the live volleyball board, a REST request per refresh); "
                "use PINNODDS_PLAN=pro_sse or scale, or monitor other sports"
            )
        errors.extend(cls._sportsmeld_sport_errors())
        if (cls.PINNODDS_PLAN == "stream"
                and (cls.PINNODDS_REST_VERIFICATION_REQUESTED or "").strip().lower() == "true"):
            errors.append(
                "PINNODDS_REST_VERIFICATION_ENABLED=true is not available on the Pinnodds Stream "
                "plan, whose REST allowance is kept for live sport boards; leave it unset or use "
                "pro_sse or scale"
            )
        if not 0 < cls.PINNODDS_VOLLEYBALL_BOARD_REFRESH_SECONDS < float("inf"):
            errors.append("PINNODDS_VOLLEYBALL_BOARD_REFRESH_SECONDS must be finite and positive")
        if not 0 < cls.PINNODDS_STREAM_BOARD_MIN_GAP_SECONDS < float("inf"):
            errors.append("PINNODDS_STREAM_BOARD_MIN_GAP_SECONDS must be finite and positive")
        
        return errors
    
    @classmethod
    def print_config(cls):
        """Print non-sensitive configuration without credential fragments or paths."""
        print("=" * 60)
        print("KALSHI LATENCY BOT CONFIGURATION")
        print("=" * 60)
        print(f"Credential Provider: {cls.SECRET_PROVIDER}")
        print(f"Kalshi Key Access: {cls.KALSHI_KEY_ACCESS}")
        print(f"Kalshi Credentials Loaded: {bool(cls.KALSHI_API_KEY_ID and cls.KALSHI_PRIVATE_KEY_PATH)}")
        print(f"Kalshi Base URL: {cls.KALSHI_BASE_URL}")
        print(f"Kalshi WebSocket URL: {cls.KALSHI_WS_URL}")
        print(f"Pinnodds Credentials Loaded: {bool(cls.PINNODDS_API_KEY)}")
        print(f"SportsMeld Credentials Loaded: {bool(cls.SPORTSMELD_API_KEY)}")
        print(f"SportsMeld Plan: {sportsmeld_plan_summary(cls._SPORTSMELD_LIMITS)}")
        if cls.BETFAIR_ODDS_VERIFICATION_MODE == "off":
            sources = "Pinnodds only" + ("" if cls.BETFAIR_ODDS_API_KEY else " (no BETFAIR_ODDS_API_KEY)")
        else:
            sources = f"Pinnodds + betfair-odds ({cls.BETFAIR_ODDS_VERIFICATION_MODE})"
        print(f"Odds Sources: {sources}")
        print(f"Polymarket Lag Observer: {'on' if cls.POLYMARKET_OBSERVER_ENABLED else 'off'}")
        print(f"Trading Venues: {cls.TRADING_VENUES}")
        signer = (" (signing with session key)" if cls.POLYMARKET_SESSION_KEY
                  else " (signing with wallet private key)" if cls.POLYMARKET_PRIVATE_KEY else "")
        print(f"Polymarket Trading: {'on' if cls.POLYMARKET_TRADING_ENABLED else 'off'}{signer}")
        print("Pinnodds Transport: SSE")
        print(f"Pinnodds SSE URL: {cls.PINNODDS_SSE_URL}")
        print(f"Pinnodds Plan: {cls.PINNODDS_PLAN} ({cls.PINNODDS_PLAN_SOURCE})")
        print(f"Min Edge Threshold: {cls.MIN_EDGE_THRESHOLD * 100}%")
        print(f"Max Total Exposure: ${cls.EFFECTIVE_MAX_TOTAL_EXPOSURE}")
        print(f"Sports Monitored: {', '.join(cls.SPORTS_TO_MONITOR)}")
        print(f"Operating Mode: {cls.OPERATING_MODE.upper()} ({cls.INSTANCE_ROLE})")
        print(f"Deployment Stage: {cls.DEPLOYMENT_STAGE}")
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
