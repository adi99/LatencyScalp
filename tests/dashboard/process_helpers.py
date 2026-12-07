"""Shared builders for test_process.py (engine process: release, launch and shutdown diagnostics); other test modules use them too."""
import uuid
from unittest.mock import AsyncMock, Mock

from src.dashboard.operations import Journal
from src.dashboard.preferences import Preferences
from src.dashboard.supervisor import Supervisor


def command(action='start', **changes):
    target = {'instance': 'engine-1'} if action == 'emergency_exit' else {}
    return {'id': str(uuid.uuid4()), 'action': action, 'mode': 'shadow', 'revision': '', **target, **changes}


def status(**changes):
    return {'engine_online': False, 'control_port_occupied': False, 'mode': 'shadow', 'revision': '',
        'instance': None, 'trading_mode': 'paused', 'positions': None, 'orders': None,
        'reasons': ['trading_paused'], 'shutdown_requested': False, 'emergency_exit_requested': False,
        'process': {'lock_held': False, 'state': 'unknown', 'instance': None, 'exit_code': None}, **changes}


def supervisor(tmp_path):
    journal = Journal(tmp_path/'operator.db')
    launch = Mock()
    service = Supervisor(journal, 'private-token', 'http://127.0.0.1:9', root=tmp_path,
                         launcher=launch, preferences=Preferences(tmp_path/'settings.json'))
    service.status = AsyncMock(return_value=status())
    service.engine = AsyncMock(return_value={})
    return service
