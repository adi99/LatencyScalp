"""A stopped live run's ledger records can qualify a latency baseline. No engine or exchange runs."""
import asyncio
import json
from unittest.mock import AsyncMock

import pytest
from aiohttp.test_utils import TestClient, TestServer

from src.dashboard.latency_gate import BASELINE_TTL_SECONDS, recorded_snapshot
from src.dashboard.queries import LedgerReader
from src.dashboard.supervisor import create_supervisor_app
from src.storage import TransactionalLedger
from src.strategy.execution_quality import ExecutionQualityEngine
from src.strategy.execution_samples import ExecutionSampleRecorder
from src.strategy.latency_report import build_latency_report
from tests.test_dashboard_latency_gate import gate_and_sample
from tests.test_dashboard_release import supervisor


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


@pytest.mark.asyncio
async def test_recorded_evidence_matches_what_the_running_engine_reported(tmp_path):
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
async def test_a_run_that_lost_samples_never_qualifies(tmp_path):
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
async def test_failed_or_dropped_writes_leave_a_gap_marker():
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


def test_no_recorded_run_and_empty_ledgers_are_explained(tmp_path):
    import sqlite3
    path = tmp_path / 'empty.db'
    sqlite3.connect(path).close()
    with pytest.raises(ValueError, match='No recorded run evidence'):
        recorded_snapshot(LedgerReader(path))


def test_recorded_baseline_expires_from_its_evidence_not_its_capture(tmp_path):
    gate, sample = gate_and_sample(tmp_path)
    with pytest.raises(ValueError, match='older than 24 hours'):
        gate.capture({**sample, 'evidence_at': 1000 - BASELINE_TTL_SECONDS}, sample['dashboard_revision'])
    assert gate.capture({**sample, 'evidence_at': 990}, sample['dashboard_revision'])['ready']
    gate.clock = lambda: 990 + BASELINE_TTL_SECONDS
    assert 'expired' in gate.status()['reasons'][0]


@pytest.mark.asyncio
async def test_supervisor_captures_from_the_recorded_run_on_request(tmp_path):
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
