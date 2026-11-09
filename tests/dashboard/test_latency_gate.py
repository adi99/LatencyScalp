"""Latency gate and recorded baselines."""
import asyncio
import json
from unittest.mock import AsyncMock, Mock

import pytest
from aiohttp.test_utils import TestClient, TestServer

from src.dashboard.latency_gate import DashboardLatencyGate, BASELINE_TTL_SECONDS, recorded_snapshot
from src.dashboard.preferences import Preferences
from src.dashboard.queries import LedgerReader
from src.dashboard.supervisor import create_supervisor_app
from src.storage import TransactionalLedger
from src.strategy.execution_quality import ExecutionQualityEngine
from src.strategy.execution_samples import ExecutionSampleRecorder
from src.strategy.latency_report import build_latency_report
from tests.dashboard.process_helpers import supervisor, command, status
from tests.deployment.rollout_helpers import evidence


def gate_and_sample(tmp_path):
    gate = DashboardLatencyGate(tmp_path, Preferences(tmp_path / 'settings.json'), clock=lambda: 1000)
    sample = evidence()
    sample['dashboard_revision'] = gate.preferences.revision()
    sample['latency_timing']['venues'] = {'kalshi': {}}
    gate.clock_path.parent.mkdir(parents=True, exist_ok=True)
    gate.clock_path.write_text(json.dumps(sample['clock_sync']))
    return gate, sample


class TestDashboardLatencyGate:
    def test_capture_measured_baseline_then_expire_clock_and_baseline(self, tmp_path):
        gate, sample = gate_and_sample(tmp_path)
        assert not gate.status()['ready']
        assert gate.capture(sample, sample['dashboard_revision'])['ready']
        gate.require()
        gate.clock = lambda: 1061
        assert not gate.status()['ready']
        gate.clock = lambda: 87400
        assert 'expired' in gate.status()['reasons'][0]

    @pytest.mark.parametrize('failure', ['shadow', 'samples', 'venues', 'revision', 'markout', 'clock'])
    def test_capture_rejects_unqualified_evidence(self, tmp_path, failure):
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

    def test_settings_change_invalidates_previously_valid_baseline(self, tmp_path, monkeypatch):
        gate, sample = gate_and_sample(tmp_path)
        gate.capture(sample, gate.preferences.revision())
        monkeypatch.setenv('MIN_EDGE_THRESHOLD', '0.08')
        assert not gate.status()['ready']
        assert 'Settings changed' in gate.status()['reasons'][0]

    @pytest.mark.asyncio
    async def test_live_resume_requires_baseline_before_engine_call(self, tmp_path):
        service = supervisor(tmp_path)
        item = command('resume', mode='live')
        service.journal.submit(item, 'test')
        with pytest.raises(RuntimeError, match='Live latency gate'):
            await service.dispatch(item)
        service.launcher.assert_not_called()
        service.engine.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_live_start_without_baseline_launches_but_does_not_resume(self, tmp_path):
        service = supervisor(tmp_path)
        service.latency_gate.require = Mock(side_effect=RuntimeError('No baseline'))
        item = command('start', mode='live')
        service.journal.submit(item, 'test')
        await service.dispatch(item)
        service.launcher.assert_called_once()
        service.latency_gate.require.assert_not_called()
        service.engine.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_qualified_live_start_passes_and_rechecks_on_resume(self, tmp_path):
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
    async def test_only_a_launched_tiny_engine_resumes_without_a_baseline(self, tmp_path, stage, launched, allowed):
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
    async def test_live_pause_does_not_require_a_baseline(self, tmp_path):
        service = supervisor(tmp_path)
        service.status.return_value = status(engine_online=True, mode='live', instance='running')
        item = command('pause', mode='live')
        service.journal.submit(item, 'test')
        await service.dispatch(item)
        service.engine.assert_awaited_with('/pause', 'POST')

    @pytest.mark.asyncio
    async def test_capture_endpoint_is_authenticated_and_uses_engine_not_request_evidence(self, tmp_path):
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


async def recorded_run(tmp_path, *, revision='rev', fills=25):
    """A live run whose samples went through the engine's real recording path."""
    path = tmp_path / 'ledger.db'
    ledger = TransactionalLedger(f'sqlite+aiosqlite:///{path.as_posix()}')
    await ledger.initialize()
    engine = ExecutionQualityEngine(mark_provider=lambda ticker, side: 55.0)
    recorder = ExecutionSampleRecorder(ledger, run_id='run-1', mode='live', dashboard_revision=revision,
                                       trading_venues='kalshi')
    engine.sample_sink = recorder
    await recorder.start()
    markouts = []
    for i in range(fills):
        engine.record_submission(f'c{i}', ticker='KX-1', side='yes', action='buy', expected_price_cents=52, quantity=1)
        engine.record_ack(f'c{i}', f'o{i}', latency_ms=10.0 + i)
        engine.record_cancel_requested(f'o{i}')
        engine.record_cancel_ack(f'o{i}', latency_ms=30.0 + i)
        engine.record_realized_exit(dict(fill_id=f'exit{i}', position_id=f'c{i}', venue='kalshi',
            entry_quantity=1, quantity=1, net_pnl_dollars=.02, fees_known=True, position_closed=True))
        fill = {'fill_id': f'f{i}', 'ticker': 'KX-1', 'sport': 'KX', 'side': 'yes', 'action': 'buy',
                'realized_price_cents': 52.0 - i % 3, 'quantity': 1.0, 'actual_fee_dollars': .01}
        markouts += [engine._capture_markout(fill, 100), engine._capture_markout(fill, 1000)]
    await asyncio.gather(*markouts)
    context = {'signal_id': 's1', 'run_id': 'run-1', 'mode': 'live', 'ticker': 'KX-1', 'side': 'yes'}
    await ledger.record_latency({'event_id': 'e1', 'signal_id': 's1', 'stage': 'order_queued'}, context)
    await recorder.stop()
    return ledger, engine, LedgerReader(path)


class TestRecordedBaseline:
    """A stopped live run's ledger records can qualify a latency baseline. No engine or exchange runs."""

    @pytest.mark.asyncio
    async def test_recorded_evidence_matches_what_the_running_engine_reported(self, tmp_path):
        ledger, engine, reader = await recorded_run(tmp_path)
        try:
            recorded = recorded_snapshot(reader, window_size=500)
            live = engine.snapshot()
            quality = recorded['execution_quality']
            assert quality['ack_latency_ms'] == live['ack_latency_ms']
            assert quality['cancellation_latency_ms'] == live['cancellation_latency_ms']
            assert quality['net_execution_by_venue'] == live['net_execution_by_venue']
            for horizon in ('100', '1000'):
                assert quality['markouts_cents'][horizon] == live['markouts_cents'][horizon]
            signals, events = await ledger.latency_evidence(run_id='run-1')
            assert recorded['latency_timing']['latency_ms'] == build_latency_report(signals, events)['latency_ms']
            assert recorded['latency_timing']['run_ids'] == ['run-1']
            assert recorded['latency_timing']['mode'] == 'live'
            assert recorded['dashboard_revision'] == 'rev' and recorded['recorded_run_id'] == 'run-1'
            assert recorded['evidence_at'] is not None
            # The engine's window bounds the samples, newest kept.
            assert recorded_snapshot(reader, window_size=5)['execution_quality']['ack_latency_ms']['count'] == 5
        finally:
            await ledger.close()

    @pytest.mark.asyncio
    async def test_a_run_that_lost_samples_never_qualifies(self, tmp_path):
        ledger, _, reader = await recorded_run(tmp_path, fills=1)
        try:
            await ledger.record_execution_samples([{'sample_id': 'gap:run-1', 'run_id': 'run-1', 'kind': 'gap',
                                                    'details': {'mode': 'live', 'dashboard_revision': 'rev',
                                                                'trading_venues': 'kalshi'}}])
            with pytest.raises(ValueError, match='lost execution samples'):
                recorded_snapshot(reader)
        finally:
            await ledger.close()

    @pytest.mark.asyncio
    async def test_failed_or_dropped_writes_leave_a_gap_marker(self):
        ledger = AsyncMock()
        ledger.record_execution_samples.side_effect = [RuntimeError('disk full'), None, None]
        recorder = ExecutionSampleRecorder(ledger, run_id='run', mode='live', dashboard_revision='rev',
                                           trading_venues='kalshi', maxsize=1)
        await recorder.start()
        recorder('ack', 'ack:1', {'latency_ms': 1})
        await asyncio.wait_for(recorder.queue.join(), 1)
        await recorder.stop()
        kinds = [sample['kind'] for call in ledger.record_execution_samples.await_args_list for sample in call.args[0]]
        assert kinds == ['ack', 'gap']  # recorded once, not again at stop
        dropped = ExecutionSampleRecorder(AsyncMock(), run_id='run', mode='live', dashboard_revision='rev',
                                          trading_venues='kalshi', maxsize=1)
        dropped('ack', 'ack:1', {})
        dropped('ack', 'ack:2', {})  # queue full: no worker yet
        assert dropped.failures == 1

    def test_no_recorded_run_and_empty_ledgers_are_explained(self, tmp_path):
        import sqlite3
        path = tmp_path / 'empty.db'
        sqlite3.connect(path).close()
        with pytest.raises(ValueError, match='No recorded run evidence'):
            recorded_snapshot(LedgerReader(path))

    def test_recorded_baseline_expires_from_its_evidence_not_its_capture(self, tmp_path):
        gate, sample = gate_and_sample(tmp_path)
        with pytest.raises(ValueError, match='older than 24 hours'):
            gate.capture({**sample, 'evidence_at': 1000 - BASELINE_TTL_SECONDS}, sample['dashboard_revision'])
        assert gate.capture({**sample, 'evidence_at': 990}, sample['dashboard_revision'])['ready']
        gate.clock = lambda: 990 + BASELINE_TTL_SECONDS
        assert 'expired' in gate.status()['reasons'][0]

    @pytest.mark.asyncio
    async def test_supervisor_captures_from_the_recorded_run_on_request(self, tmp_path):
        ledger, _, reader = await recorded_run(tmp_path, revision='')
        service = supervisor(tmp_path)
        service.ledger = reader
        try:
            async with TestClient(TestServer(create_supervisor_app(service))) as client:
                headers = {'Authorization': 'Bearer private-token'}
                result = await (await client.post('/latency-baseline', headers=headers,
                                                  json={'revision': '', 'source': 'recorded'})).json()
                # One signal is far short of a baseline: the recorded evidence was read and judged.
                assert result['ready'] is False and 'Baseline needs at least 20' in result['reasons'][0]
        finally:
            await ledger.close()
