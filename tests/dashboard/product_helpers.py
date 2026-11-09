"""Shared builders for test_product.py (operator controls: secrets, private keys, session keys and exits); other test modules use them too."""
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock

from tests.factories import make_bot
from tests.strategy.exit_monitor.exit_orders_helpers import setup


class Vault:
    def __init__(self): self.values = {}
    def set_password(self, service, name, value): self.values[(service, name)] = value
    def get_password(self, service, name): return self.values.get((service, name))
    def delete_password(self, service, name): self.values.pop((service, name), None)


def bot_and_request(monkeypatch):
    from main import LatencyBot
    from config import Config
    monkeypatch.delenv('LATENCYSCALP_PROCESS_INSTANCE', raising=False)
    monkeypatch.setattr(Config, 'OPERATING_MODE', 'live')
    monkeypatch.setattr(Config, 'SUBMISSIONS_ENABLED', True)
    monitor, position, book, _ = setup(reason='timeout', size=8, depth=2)
    bot = make_bot()
    bot.strategy_run_id = 'instance-a'
    bot.exit_monitor = monitor
    bot.position_manager = SimpleNamespace(get_position=AsyncMock(return_value=position))
    request = {'id':str(uuid.uuid4()), 'ticker':'TEST', 'side':'yes', 'mode':'live',
               'instance':'instance-a', 'position_token':bot._position_exit_token(position)}
    return bot, request, position, book
