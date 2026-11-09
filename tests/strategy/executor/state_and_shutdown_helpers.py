"""Shared builders for test_state_and_shutdown.py (tradeExecutor runtime state, shutdown and bankroll); other test modules use them too."""
import asyncio

from src.strategy.position_manager import PositionManager
from tests.factories import make_executor
from tests.ledger_stub import LedgerStub


def _bare_executor():
    executor = make_executor()
    executor.ledger = LedgerStub()
    executor._fill_effect_states = {}
    executor.running = True
    executor.order_queue = asyncio.Queue()
    executor.pending_lock = asyncio.Lock()
    executor.pending_client_order_ids = {}
    executor.position_manager = PositionManager(
        max_total_exposure=1000,
        max_correlated_exposure=1000,
    )
    executor.cleanup_task = None
    executor.batch_task = None
    executor.trade_metadata = {}
    executor.use_batch = False
    return executor
