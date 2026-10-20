import json
from unittest.mock import AsyncMock, Mock

import pytest

from src.dashboard.latency_gate import DashboardLatencyGate
from src.dashboard.preferences import Preferences
from tests.test_latency_deployment_gates import evidence
from tests.test_dashboard_release import supervisor, command, status
from aiohttp.test_utils import TestClient, TestServer
from src.dashboard.supervisor import create_supervisor_app


def gate_and_sample(tmp_path):
    gate = DashboardLatencyGate(tmp_path, Preferences(tmp_path / 'settings.json'), clock=lambda: 1000)
    sample = evidence()
    sample['dashboard_revision'] = gate.preferences.revision()
    sample['latency_timing']['venues'] = {'kalshi': {}}
    gate.clock_path.parent.mkdir(parents=True, exist_ok=True)
    gate.clock_path.write_text(json.dumps(sample['clock_sync']))
    return gate, sample


def test_capture_measured_baseline_then_expire_clock_and_baseline(tmp_path):
    gate, sample = gate_and_sample(tmp_path)
    assert not gate.status()['ready']
    assert gate.capture(sample, sample['dashboard_revision'])['ready']
    gate.require()
    gate.clock = lambda: 1061
    assert not gate.status()['ready']
    gate.clock = lambda: 87400
    assert 'expired' in gate.status()['reasons'][0]


@pytest.mark.parametrize('failure', ['shadow', 'samples', 'venues', 'revision', 'markout', 'clock'])
def test_capture_rejects_unqualified_evidence(tmp_path, failure):
    gate, sample = gate_and_sample(tmp_path)
    if failure == 'shadow': sample['latency_timing']['mode'] = 'shadow'
    elif failure == 'samples': sample['latency_timing']['signal_count'] = 0
    elif failure == 'venues': sample['latency_timing']['venues'] = {'polymarket': {}}
    elif failure == 'revision': sample['dashboard_revision'] = 'old'
    elif failure == 'markout': sample['execution_quality']['markouts_cents']['1000']['mean'] = -1
    else: gate.clock_path.unlink()
    with pytest.raises(ValueError):
        gate.capture(sample, gate.preferences.revision())
    assert not gate.path.exists()


def test_settings_change_invalidates_previously_valid_baseline(tmp_path, monkeypatch):
    gate, sample = gate_and_sample(tmp_path)
    gate.capture(sample, gate.preferences.revision())
    monkeypatch.setenv('MIN_EDGE_THRESHOLD', '0.08')
    assert not gate.status()['ready']
    assert 'Settings changed' in gate.status()['reasons'][0]


@pytest.mark.asyncio
async def test_live_resume_requires_baseline_before_engine_call(tmp_path):
    service = supervisor(tmp_path)
    item = command('resume', mode='live')
    service.journal.submit(item, 'test')
    with pytest.raises(RuntimeError, match='Live latency gate'):
        await service.dispatch(item)
    service.launcher.assert_not_called()
    service.engine.assert_not_awaited()


@pytest.mark.asyncio
async def test_live_start_without_baseline_launches_but_does_not_resume(tmp_path):
    service = supervisor(tmp_path)
    service.latency_gate.require = Mock(side_effect=RuntimeError('No baseline'))
    item = command('start', mode='live')
    service.journal.submit(item, 'test')
    await service.dispatch(item)
    service.launcher.assert_called_once()
    service.latency_gate.require.assert_not_called()
    service.engine.assert_not_awaited()


@pytest.mark.asyncio
async def test_qualified_live_start_passes_and_rechecks_on_resume(tmp_path):
    service = supervisor(tmp_path)
    gate, sample = gate_and_sample(tmp_path)
    service.latency_gate = gate
    gate.capture(sample, gate.preferences.revision())
    item = command(mode='live')
    service.journal.submit(item, 'test')
    await service.dispatch(item)
    service.launcher.assert_called_once()
    gate.clock = lambda: 1061
    resume = command('resume', mode='live')
    service.journal.update(item['id'], 'completed', 'done')
    service.journal.submit(resume, 'test')
    with pytest.raises(RuntimeError, match='clock synchronization'):
        await service.dispatch(resume)


@pytest.mark.asyncio
@pytest.mark.parametrize('stage,launched,allowed', [
    ('tiny_production', 'running', True),   # collecting the first baseline
    ('production', 'running', False),
    ('tiny_production', 'other', False),    # an engine this supervisor did not launch
    (None, None, False),
])
async def test_only_a_launched_tiny_engine_resumes_without_a_baseline(tmp_path, stage, launched, allowed):
    service = supervisor(tmp_path)
    service.child_stage, service.child_instance = stage, launched
    process = {'lock_held': True, 'state': 'running', 'instance': 'running', 'exit_code': None}
    service.status.return_value = status(engine_online=True, mode='live', instance='running', process=process)
    item = command('resume', mode='live')
    service.journal.submit(item, 'test')
    if allowed:
        await service.dispatch(item)
        service.engine.assert_awaited_with('/resume', 'POST')
    else:
        with pytest.raises(RuntimeError, match='Live latency gate'):
            await service.dispatch(item)
        service.engine.assert_not_awaited()


@pytest.mark.asyncio
async def test_live_pause_does_not_require_a_baseline(tmp_path):
    service = supervisor(tmp_path)
    service.status.return_value = status(engine_online=True, mode='live', instance='running')
    item = command('pause', mode='live')
    service.journal.submit(item, 'test')
    await service.dispatch(item)
    service.engine.assert_awaited_with('/pause', 'POST')


@pytest.mark.asyncio
async def test_capture_endpoint_is_authenticated_and_uses_engine_not_request_evidence(tmp_path):
    service = supervisor(tmp_path)
    gate, sample = gate_and_sample(tmp_path)
    service.latency_gate = gate
    service.engine.return_value = sample
    service.alerts.monitor = AsyncMock()  # Isolate endpoint reads from the independent watchdog.
    client = TestClient(TestServer(create_supervisor_app(service)))
    await client.start_server()
    try:
        assert (await client.post('/latency-baseline', json={})).status == 401
        response = await client.post('/latency-baseline', json={'revision': gate.preferences.revision(), 'snapshot': {}},
                                     headers={'Authorization': 'Bearer private-token'})
        assert (await response.json())['ready'] is True
        service.engine.assert_awaited_once()
        assert gate.status()['ready']
    finally:
        await client.close()
