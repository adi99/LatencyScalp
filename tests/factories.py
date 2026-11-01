"""Build the bot's objects through their real constructors for tests.

Tests swap in the collaborators they need after construction; nothing is
created with ``object.__new__``, so every attribute a constructor sets exists.
"""

import tempfile
from functools import lru_cache
from pathlib import Path
from types import SimpleNamespace

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from src.kalshi.async_client import KalshiAsyncClient
from src.kalshi.websocket import KalshiWebSocket
from src.matching.market_index import KalshiMarketIndex
from src.strategy.executor import TradeExecutor
from src.strategy.exit_monitor import PositionExitMonitor
from src.strategy.position_manager import PositionManager
from tests.ledger_stub import LedgerStub

KALSHI_TEST_URL = "https://demo-api.kalshi.co/trade-api/v2"
KALSHI_TEST_WS_URL = "wss://demo-api.kalshi.co/trade-api/ws/v2"


@lru_cache(maxsize=1)
def test_private_key_path() -> str:
    """A throwaway RSA key, generated once per test session."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    path = Path(tempfile.mkdtemp(prefix="latencyscalp-test-key-")) / "kalshi.pem"
    path.write_bytes(key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption(),
    ))
    return str(path)


def _metrics_file() -> str:
    return str(Path(tempfile.mkdtemp(prefix="latencyscalp-test-metrics-")) / "metrics.json")


def make_executor(*, kalshi_client=None, position_manager=None, ledger=None, **kwargs) -> TradeExecutor:
    return TradeExecutor(
        kalshi_client if kalshi_client is not None else SimpleNamespace(),
        position_manager if position_manager is not None else PositionManager(1000, 1000),
        ledger if ledger is not None else LedgerStub(),
        metrics_file=kwargs.pop("metrics_file", None) or _metrics_file(),
        **kwargs,
    )


def make_kalshi_client(**kwargs) -> KalshiAsyncClient:
    kwargs.setdefault("auto_refresh_rate_limits", False)
    return KalshiAsyncClient(KALSHI_TEST_URL, "test-key-id", test_private_key_path(), **kwargs)


def make_kalshi_websocket() -> KalshiWebSocket:
    return KalshiWebSocket(KALSHI_TEST_WS_URL, "test-key-id", test_private_key_path())


def make_market_index(kalshi_client=None) -> KalshiMarketIndex:
    return KalshiMarketIndex(kalshi_client if kalshi_client is not None else SimpleNamespace())


def make_exit_monitor(*, position_manager=None, orderbook_manager=None, executor=None, config=None,
                      orderbook_guard=None, market_index=None) -> PositionExitMonitor:
    return PositionExitMonitor(
        position_manager if position_manager is not None else SimpleNamespace(),
        orderbook_manager if orderbook_manager is not None else SimpleNamespace(),
        executor if executor is not None else SimpleNamespace(),
        config if config is not None else SimpleNamespace(),
        orderbook_guard,
        market_index,
    )


def component_mock(cls):
    """A MagicMock whose methods that are async on ``cls`` are awaitable AsyncMocks."""
    import inspect
    from unittest.mock import AsyncMock, MagicMock

    mock = MagicMock(name=f"{cls.__name__}Instance")
    for name, member in inspect.getmembers(cls):
        if inspect.iscoroutinefunction(member):
            setattr(mock, name, AsyncMock(name=f"{cls.__name__}.{name}"))
        elif name.startswith("assert_") and callable(member):
            # MagicMock refuses to create attributes named assert_*.
            setattr(mock, name, MagicMock(name=f"{cls.__name__}.{name}"))
    return mock


BOT_COMPONENTS = (
    "TransactionalLedger", "DeterministicEventRecorder", "DatabaseLeaderLease", "KalshiOrderbookManager",
    "KalshiAsyncClient", "PinnoddsSSEClient", "BetfairOddsFeed", "BetfairOddsVerifier",
    "MarketMappingPipeline", "CircuitBreaker", "PositionManager", "TradeExecutor",
    "PositionExitMonitor", "KillSwitchManager", "OpportunityScorer", "ControlPlaneServer",
    "ExchangeLifecycleSupervisor",
)


def make_bot(*, verified_admission=True):
    """A LatencyBot built by its constructor, with every external component mocked.

    The patches apply only while the constructor runs; tests then replace the
    components they exercise.
    """
    from unittest.mock import MagicMock, patch

    import main

    components = {name: MagicMock(name=name, return_value=component_mock(getattr(main, name)))
                  for name in BOT_COMPONENTS}
    with patch.multiple(main, **components,
                        configuration_fingerprint=lambda _: ("version", {"safe": True}),
                        git_commit_sha=lambda _: "commit", set_log_context=MagicMock()), \
            patch.object(main.Config, "validate", classmethod(lambda cls: [])), \
            patch.object(main.Config, "print_config", classmethod(lambda cls: None)):
        bot = main.LatencyBot()
        bot.position_manager.urgent_entry_block_reason.return_value = None
        bot.position_manager.max_urgent_exit_exposure = 100.0
        bot.exit_monitor.urgent_exit_status.return_value = None
        # Most orchestration tests assume healthy external dependencies. Supply
        # actual health evidence on a fixed test clock; health tests replace it.
        if bot.pinnodds_health is not None:
            bot.pinnodds_health._clock = lambda: 0.0
            bot.pinnodds_health._apply({
                'status': 'healthy', 'source': 'ws', 'live_write_age_ms': 0,
            })
        if verified_admission:
            from unittest.mock import AsyncMock, Mock
            # Ordinary orchestration tests assume independently tested gates
            # pass. Safety tests opt out and exercise the actual validators.
            bot._contract_rules_check = Mock(return_value={'verified': True, 'reason': 'contract_rules_compatible',
                                                           'betfair_compatible': True})
            async def verified_price(event, ticker, fair_prob, **kwargs):
                import time
                return fair_prob, {'verified': True, 'status': 'verified_price', 'source': 'test',
                                   'valid_until_monotonic': time.monotonic() + 1}
            bot._verified_price = AsyncMock(side_effect=verified_price)
        return bot
