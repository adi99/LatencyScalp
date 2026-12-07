"""Engine process: release, launch and shutdown diagnostics."""

from datetime import datetime, timezone
from unittest.mock import AsyncMock, Mock
import asyncio
import json
import os
import sqlite3
import threading
import time
import uuid
import zipfile

from aiohttp.test_utils import TestClient, TestServer
import pytest

from src.dashboard import analytics, diagnostics, runner, supervisor as supervisor_module
from src.dashboard.operations import Journal
from src.dashboard.preferences import Preferences
from src.dashboard.process import ProcessLock, locked, write_state
from src.dashboard.server import create_app
from src.dashboard.supervisor import Supervisor, create_supervisor_app
from src.utils.logger import register_secrets
from tests.dashboard.process_helpers import command, status, supervisor
from tests.dashboard.queries_helpers import reader
from tests.dashboard_session import login, admin_store, confirm


def superseded_during_status(service, current):
    """Status that, while awaited, has an emergency exit supersede the command being dispatched."""
    async def racing():
        if not any(c['action'] == 'emergency_exit' for c in service.journal.commands()):
            service.journal.submit(command('emergency_exit'), 'session:test')
        return current
    service.status = AsyncMock(side_effect=racing)


async def fake_engine():
    """An engine control plane that records emergency exits; never a real engine."""
    from src.utils.health_check import ControlPlaneServer
    calls = []
    def engine_status():
        return {'operating_mode': 'live', 'trading_mode': 'active', 'process_instance': 'engine-1',
                'dashboard_revision': 'rev', 'positions': [{}, {}], 'orders': [{}]}
    def emergency():
        calls.append('emergency')
        return {'state': 'requested', 'message': 'Emergency exits requested'}
    plane = ControlPlaneServer(status_provider=engine_status, pause_handler=dict, resume_handler=dict,
                              kill_handler=dict, auth_token='private-token', emergency_exit_handler=emergency,
                              operator_target=lambda: ('live', 'engine-1'))
    server = TestServer(plane.app)
    await server.start_server()
    return server, calls


class TestDashboardRelease:
    """Offline operational release tests. No real engine or exchange is launched."""

    def test_commands_are_durable_idempotent_and_conflicting_ids_rejected(self, tmp_path):
        path = tmp_path/'operator.db'
        journal = Journal(path)
        item = command()
        first = journal.submit(item, 'session:test')
        assert Journal(path).submit(item, 'session:test')['id'] == first['id']
        assert len(journal.commands()) == 1
        assert journal.activity()['total'] == 1
        with pytest.raises(ValueError): journal.submit({**item, 'action': 'resume'}, 'session:test')
        with pytest.raises(ValueError): journal.submit(command(), 'session:test')
        journal.update(item['id'], 'completed', 'Confirmed')
        assert journal.submit(item, 'session:test')['state'] == 'completed'

    def test_emergency_can_escalate_a_running_safe_shutdown(self, tmp_path):
        journal = Journal(tmp_path/'operator.db')
        shutdown = journal.submit(command('shutdown'), 'session:test')
        journal.update(shutdown['id'], 'running', 'Draining')
        emergency = journal.submit(command('emergency_exit'), 'session:test')
        assert journal.get(shutdown['id'])['state'] == 'needs_attention'
        assert emergency['state'] == 'requested'

    @pytest.mark.parametrize('action', ['start', 'pause', 'resume'])
    def test_emergency_supersedes_any_operation_but_not_another_emergency(self, tmp_path, action):
        journal = Journal(tmp_path/'operator.db')
        other = journal.submit(command(action), 'session:test')
        journal.update(other['id'], 'running', 'In flight')
        with pytest.raises(ValueError):
            journal.submit(command('shutdown'), 'session:test')
        emergency = journal.submit(command('emergency_exit'), 'session:test')
        assert emergency['state'] == 'requested'
        assert journal.get(other['id'])['state'] == 'needs_attention'
        assert journal.get(other['id'])['message'] == 'Superseded by emergency exit'
        with pytest.raises(ValueError):
            journal.submit(command('emergency_exit'), 'session:test')

    def test_os_lock_is_not_a_pid_file(self, tmp_path):
        path = tmp_path/'engine.lock'
        first = ProcessLock(path)
        assert first.acquire()
        assert locked(path)
        first.close()
        assert not locked(path)

    @pytest.mark.asyncio
    async def test_start_runs_once_and_supervisor_restart_recovers_without_relaunch(self, tmp_path):
        service = supervisor(tmp_path)
        item = command()
        service.journal.submit(item, 'session:test')
        await service.tick()
        service.launcher.assert_called_once_with(item | {'actor': 'session:test', 'state': 'requested', 'message': 'Queued',
            'created_at': service.journal.get(item['id'])['created_at'], 'updated_at': service.journal.get(item['id'])['created_at'], 'instance': None})
        recovered = supervisor(tmp_path)
        recovered.status.return_value = status(engine_online=True, instance=item['id'], trading_mode='active')
        await recovered.tick()
        recovered.launcher.assert_not_called()
        assert recovered.journal.get(item['id'])['state'] == 'completed'
        recovered.journal.submit(item, 'session:test')
        await recovered.tick()
        recovered.launcher.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('mode,label', [('shadow', 'Paper'), ('live', 'Production')])
    async def test_start_resumes_once_after_readiness_is_confirmed(self, tmp_path, mode, label):
        service = supervisor(tmp_path)
        item = command(mode=mode)
        service.journal.submit(item, 'session:test')
        await service.tick()
        service.child_instance = item['id']
        online = status(engine_online=True, instance=item['id'], mode=mode)
        service.status.return_value = {**online, 'reasons': ['trading_paused', 'books_unsynchronized']}
        await service.tick()
        service.engine.assert_not_awaited()
        assert service.journal.get(item['id'])['state'] == 'running'
        service.status.side_effect = [online, {**online, 'trading_mode': 'active'}]
        await service.tick()
        await service.tick()
        service.engine.assert_awaited_once_with('/resume', 'POST')
        assert service.journal.get(item['id'])['message'] == f'{label} engine confirmed active'

    @pytest.mark.asyncio
    @pytest.mark.parametrize('guard', ['expired', 'revision', 'restart', 'shutdown'])
    async def test_paper_start_preserves_pause_when_automatic_resume_is_blocked(self, tmp_path, guard):
        service = supervisor(tmp_path)
        item = command()
        service.journal.submit(item, 'session:test')
        await service.tick()
        service.child_instance = None if guard == 'restart' else item['id']
        if guard == 'expired':
            service.entry_start_timeout = 0
        service.status.return_value = status(
            engine_online=True, instance=item['id'], shutdown_requested=guard == 'shutdown',
        )
        if guard == 'revision':
            service.preferences.save({'MAX_DAILY_LOSS': 25}, item['revision'])
        await service.tick()
        service.engine.assert_not_awaited()
        record = service.journal.get(item['id'])
        if guard == 'expired':
            # The engine keeps waiting and resumes itself; the command is released.
            assert record['state'] == 'completed'
            assert 'entries start automatically when readiness passes' in record['message']
        else:
            assert record['state'] == 'needs_attention'

    @pytest.mark.asyncio
    async def test_paper_start_never_replays_an_uncertain_resume(self, tmp_path):
        service = supervisor(tmp_path)
        item = command()
        service.journal.submit(item, 'session:test')
        await service.tick()
        service.child_instance = item['id']
        service.status.return_value = status(engine_online=True, instance=item['id'])
        service.engine.side_effect = asyncio.TimeoutError()
        await service.tick()
        await service.tick()
        service.engine.assert_awaited_once_with('/resume', 'POST')
        assert service.journal.get(item['id'])['state'] == 'needs_attention'

    @pytest.mark.asyncio
    async def test_live_start_does_not_resume_an_engine_in_another_mode(self, tmp_path):
        service = supervisor(tmp_path)
        item = command(mode='live')
        service.journal.submit(item, 'session:test')
        await service.tick()
        service.child_instance = item['id']
        service.status.return_value = status(engine_online=True, instance=item['id'], mode='shadow')
        await service.tick()
        service.engine.assert_not_awaited()
        assert service.journal.get(item['id'])['state'] == 'needs_attention'

    @pytest.mark.asyncio
    @pytest.mark.parametrize('occupied,held', [(True,False),(False,True)])
    async def test_start_refuses_existing_process_or_occupied_control_port(self, tmp_path, occupied, held):
        service=supervisor(tmp_path)
        service.status.return_value=status(control_port_occupied=occupied, process={'lock_held':held})
        item=command();service.journal.submit(item,'session:test')
        await service.tick()
        service.launcher.assert_not_called()
        assert service.journal.get(item['id'])['state']=='failed'

    @pytest.mark.asyncio
    async def test_ambiguous_command_is_not_replayed(self, tmp_path):
        service=supervisor(tmp_path)
        service.status.return_value=status(engine_online=True,instance='engine')
        service.engine.side_effect=asyncio.TimeoutError()
        item=command('pause');service.journal.submit(item,'session:test')
        await service.tick()
        assert service.journal.get(item['id'])['state']=='needs_attention'
        service.journal.submit(item,'session:test')
        await service.tick()
        service.engine.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_shutdown_does_not_finish_for_zero_local_positions_or_lost_contact(self, tmp_path):
        service=supervisor(tmp_path)
        item=command('shutdown');service.journal.submit(item,'session:test')
        service.status.return_value=status(engine_online=True,instance='engine',positions=2,orders=1,
            process={'lock_held':True,'state':'running','instance':'engine','exit_code':None})
        await service.tick()
        await service.tick()
        assert service.journal.get(item['id'])['state']=='running'
        service.status.return_value['positions']=0;service.status.return_value['orders']=0
        await service.tick()
        assert service.journal.get(item['id'])['state']=='running'
        service.status.return_value=status(engine_online=False,instance='engine',process={'lock_held':False,'state':'failed','instance':'engine','exit_code':1})
        await service.tick()
        assert service.journal.get(item['id'])['state']=='needs_attention'

    @pytest.mark.asyncio
    async def test_shutdown_completes_only_for_matching_clean_managed_exit(self, tmp_path):
        service=supervisor(tmp_path)
        item=command('shutdown');service.journal.submit(item,'session:test')
        service.journal.update(item['id'],'running','Draining',instance='managed')
        service.status.return_value=status(process={'lock_held':False,'state':'stopped','instance':'managed','exit_code':0})
        await service.tick()
        assert service.journal.get(item['id'])['state']=='completed'

    @pytest.mark.asyncio
    async def test_supervisor_auth_and_explicit_live_start_confirmation(self, tmp_path):
        service=supervisor(tmp_path)
        async with TestClient(TestServer(create_supervisor_app(service))) as client:
            assert (await client.get('/status')).status==401
            headers={'Authorization':'Bearer private-token'}
            item=command(mode='live')
            assert (await client.post('/commands',json=item,headers=headers)).status==400
            assert (await client.post('/commands',json={**item,'confirmation':'START LIVE'},headers=headers)).status==202
            assert (await client.post('/commands',json={**item,'confirmation':'START LIVE'},headers=headers)).status==202
            assert len(service.journal.commands())==1

    def test_launch_has_fixed_argv_and_detaches_with_paused_entries(self, tmp_path, monkeypatch):
        service=supervisor(tmp_path)
        popen=Mock();monkeypatch.setattr('src.dashboard.supervisor.subprocess.Popen',popen)
        service.launch(command())
        args,kwargs=popen.call_args
        assert args[0][1:]==['-m','src.dashboard.runner']
        assert kwargs['env']['DASHBOARD_START_PAUSED']=='true'
        assert kwargs['env']['INSTANCE_ROLE']=='writer'
        assert 'shell' not in kwargs
        assert kwargs.get('creationflags') or kwargs.get('start_new_session')

    @pytest.mark.asyncio
    async def test_performance_and_csv_preserve_unknown_accounting_and_partial_exits(self, reader):
        day=datetime.now(timezone.utc).date().isoformat()
        f=analytics.filters({'start':day,'end':day,'mode':'replay'})
        before=reader.path.read_bytes()
        result=analytics.report(reader,f)
        assert result['summary']['exit_fills']==2
        assert result['summary']['accounted_fills']==1
        assert result['summary']['missing_accounting']==1
        assert result['summary']['net_pnl']=='0.16'
        assert result['summary']['win_rate']==1
        assert result['by_sport'][0]['mode']=='replay'
        csv=analytics.export(reader,f)
        assert 'Partial exit' in csv and 'Executed exit' in csv
        assert 'hidden' not in csv and 'secret' not in csv
        assert reader.path.read_bytes()==before
        f['mode']='live'
        assert analytics.report(reader,f)['summary']['net_pnl'] is None

    def test_csv_formula_injection_and_filter_validation(self):
        csv=analytics.csv_text([{'ticker':'=HYPERLINK("bad")','reason':'  +cmd','net_pnl':'-1.2'}])
        assert "'=HYPERLINK" in csv and "'  +cmd" in csv and '-1.2' in csv
        for query in ({'start':'wrong'},{'mode':'invalid'},{'start':'2020-01-01','end':'2026-01-01'}):
            with pytest.raises(ValueError):analytics.filters(query)

    @pytest.mark.asyncio
    async def test_audit_and_analytics_endpoints_are_authenticated_and_secrets_are_not_recorded(self, tmp_path):
        journal=Journal(tmp_path/'operator.db')
        prefs=Preferences(tmp_path/'settings.json')
        async with TestClient(TestServer(create_app(None, admin_store('login'),journal=journal,preferences=prefs))) as client:
            for path in ('/api/analytics','/api/activity','/api/exports/trades.csv','/api/operations'):
                assert (await client.get(path)).status==401
            await login(client, 'login')
            assert (await client.post('/api/commands',json=command(mode='shadow'),headers={'Origin':'https://evil.example'})).status==403
            await client.put('/api/connections/pinnodds',json={'revision':'stale','values':{'PINNODDS_API_KEY':'never-record-this'}})
            activity=await (await client.get('/api/activity')).text()
            assert 'never-record-this' not in activity and 'login' in activity
            assert not prefs.path.exists()

    @pytest.mark.asyncio
    async def test_operator_emergency_obeys_same_contract_depth_and_pending_order_safety(self):
        from tests.strategy.exit_monitor.exit_orders_helpers import setup
        monitor,position,book,index=setup(reason='stop_loss',size=8,depth=2)
        book.bid=49;book.ask=51
        monitor.emergency_requested=True
        outcome=await monitor._check_exit_conditions(position)
        assert outcome.reason=='operator_emergency' and outcome.exit_size==2
        book.depth=0
        await monitor._execute_exit(position,outcome)
        monitor.executor.execute_trade.assert_not_awaited()

    def test_runner_records_clean_exit_and_releases_lock(self, tmp_path,monkeypatch):
        from src.dashboard import runner
        monkeypatch.setattr(runner,'ROOT',tmp_path)
        monkeypatch.setenv('LATENCYSCALP_PROCESS_INSTANCE','test-instance')
        monkeypatch.setenv('OPERATING_MODE','shadow')
        def harmless(*args,**kwargs):assert locked(tmp_path/'data/engine.lock')
        monkeypatch.setattr(runner.runpy,'run_path',harmless)
        with pytest.raises(SystemExit) as exc:runner.main()
        assert exc.value.code==0
        data=json.loads((tmp_path/'data/engine-process.json').read_text())
        assert data['state']=='stopped' and data['exit_code']==0
        assert not locked(tmp_path/'data/engine.lock')

    @pytest.mark.asyncio
    async def test_analytics_uses_recorded_timing_and_verification_with_filters(self, reader):
        from tests.strategy.latency_report_helpers import _context
        now = datetime.now(timezone.utc).isoformat()
        context = _context(mode='replay', sport='basketball')['context']
        with sqlite3.connect(reader.path) as db:
            db.execute('INSERT INTO latency_signals VALUES(?,?,?,?)', ('s1','run',json.dumps(context),now))
            for index, verified in enumerate((True, False)):
                normalized = {'operating_mode':'replay','sport':'basketball','mode':'enforce',
                              'stage':'queued_entry','reason':'snapshot_confirmed' if verified else 'expired',
                              'verified':verified,'source_updated_at':None,'private':'never-export'}
                db.execute('INSERT INTO captured_events(capture_session_id,event_id,event_type,source,payload,normalized,config_version,code_commit_sha,wall_time,monotonic_ns) VALUES(?,?,?,?,?,?,?,?,?,?)',
                           ('capture',str(index),'pinnodds_rest_verification','pinnodds','{}',json.dumps(normalized),'version','sha',now,1))
        report = analytics.report(reader,analytics.filters({'mode':'replay','sport':'basketball'}))
        assert report['latency']['latency_ms']['receipt_to_decision']['p95'] == 15
        assert report['latency']['latency_ms']['decision_to_submit']['samples'] == 0
        assert sum(row['count'] for row in report['verification']) == 2
        assert {row['verified'] for row in report['verification']} == {True,False}
        assert 'never-export' not in json.dumps(report)
        other = analytics.report(reader,analytics.filters({'sport':'tennis'}))
        assert other['latency'] is None and other['verification'] is None

    def test_release_package_excludes_local_secrets_and_account_state(self, tmp_path):
        from scripts.build_local_release import build
        root = tmp_path/'project'
        files = ('main.py','config.py','requirements.lock','requirements.txt','.env.example','README.md',
                 'dashboard/README.md','dashboard/OPERATIONS.md','docs/LATENCY.md','scripts/install-local.ps1',
                 'scripts/start-local.ps1','scripts/backup_ledger.py','scripts/replay_events.py','scripts/pinnodds_shadow.py',
                 'scripts/__init__.py','src/__init__.py','dashboard/dist/index.html',
                 '.env','data/operator.db','data/dashboard-settings.json','private.pem')
        for name in files:
            path=root/name;path.parent.mkdir(parents=True,exist_ok=True);path.write_text(name)
        output=tmp_path/'release.zip'
        build(output,root)
        with zipfile.ZipFile(output) as archive:
            names=archive.namelist()
        assert '.env.example' in names and 'dashboard/dist/index.html' in names
        assert not any(name in names for name in ('.env','data/operator.db','data/dashboard-settings.json','private.pem'))
        assert output.with_suffix('.zip.sha256').exists()
        with pytest.raises(FileExistsError):build(output,root)

    def test_latency_alert_records_canonical_sport_without_inference(self):
        from src.strategy.latency_tracker import alert_context
        assert alert_context({'sport_id':3})['sport']=='basketball'
        assert alert_context({})['sport']=='Unknown'

    def test_late_worker_results_never_overwrite_a_superseded_command(self, tmp_path):
        journal = Journal(tmp_path/'operator.db')
        item = journal.submit(command('resume'), 'session:test')
        journal.submit(command('emergency_exit'), 'session:test')
        assert journal.update(item['id'], 'completed', 'Late result', only_active=True) is False
        assert journal.get(item['id'])['message'] == 'Superseded by emergency exit'
        assert journal.update(item['id'], 'completed', 'Operator note') is True

    @pytest.mark.asyncio
    async def test_start_superseded_while_checking_status_is_not_launched(self, tmp_path):
        service = supervisor(tmp_path)
        item = command()
        service.journal.submit(item, 'session:test')
        superseded_during_status(service, status())
        await service.tick()
        service.launcher.assert_not_called()
        record = service.journal.get(item['id'])
        assert record['state'] == 'needs_attention' and record['message'] == 'Superseded by emergency exit'

    @pytest.mark.asyncio
    async def test_resume_superseded_while_checking_status_is_not_sent(self, tmp_path):
        service = supervisor(tmp_path)
        item = command('resume')
        service.journal.submit(item, 'session:test')
        superseded_during_status(service, status(engine_online=True, instance='engine'))
        await service.tick()
        service.engine.assert_not_awaited()
        assert service.journal.get(item['id'])['message'] == 'Superseded by emergency exit'

    @pytest.mark.asyncio
    @pytest.mark.parametrize('action,trading_mode', [('pause', 'paused'), ('resume', 'active')])
    @pytest.mark.parametrize('replacement', [False, True])
    async def test_pause_resume_confirmation_belongs_to_original_engine(self, tmp_path, action, trading_mode, replacement):
        service = supervisor(tmp_path)
        service.status.side_effect = [status(engine_online=True, instance='original'),
            status(engine_online=True, instance='replacement' if replacement else 'original', trading_mode=trading_mode)]
        item = service.journal.submit(command(action), 'session:test')
        await service.tick()
        service.engine.assert_awaited_once_with('/' + action, 'POST')
        record = service.journal.get(item['id'])
        assert record['instance'] == 'original'
        assert record['state'] == ('needs_attention' if replacement else 'completed')

    @pytest.mark.asyncio
    @pytest.mark.parametrize('instance', ['engine-1', 'replacement'])
    async def test_supervised_emergency_retains_the_confirmed_instance(self, tmp_path, instance):
        service = supervisor(tmp_path)
        service.status.return_value = status(engine_online=True, instance=instance)
        payload = command('emergency_exit')
        item = service.journal.submit(payload, 'session:test')
        with pytest.raises(ValueError, match='another request'):
            service.journal.submit({**payload, 'instance': 'different-engine'}, 'session:test')
        await service.tick()
        assert service.journal.get(item['id'])['instance'] == 'engine-1'
        if instance == 'engine-1':
            service.engine.assert_awaited_once_with('/operator/emergency_exit', 'POST',
                                                    {'mode': 'shadow', 'instance': 'engine-1'})
        else:
            service.engine.assert_not_awaited()
            assert service.journal.get(item['id'])['state'] == 'failed'

    @pytest.mark.asyncio
    @pytest.mark.parametrize('mode,instance,expected', [
        ('live', 'engine-1', 202), ('shadow', 'engine-1', 409), ('live', 'old-engine', 409),
        ('live', None, 400),
    ])
    async def test_emergency_exit_uses_the_confirmed_target_without_the_supervisor(self, tmp_path, mode, instance, expected):
        engine, calls = await fake_engine()
        journal = Journal(tmp_path/'operator.db')
        try:
            app = create_app(None, admin_store('login'), journal=journal, preferences=Preferences(tmp_path/'settings.json'),
                             control_url=str(engine.make_url('')).rstrip('/'), control_token='private-token',
                             supervisor_url='http://127.0.0.1:9')
            async with TestClient(TestServer(app)) as client:
                await login(client, 'login')
                operations = await (await client.get('/api/operations')).json()
                assert operations['supervisor_online'] is False and operations['engine_online'] is True
                assert operations['mode'] == 'live' and operations['positions'] == 2 and operations['orders'] == 1
                # Commands other than emergency exit still need the supervisor.
                assert (await client.post('/api/commands', json=command('pause', mode='live'))).status == 503
                assert calls == []
                assert (await client.post('/api/commands', json=command('emergency_exit', mode='live'))).status == 428
                await confirm(client, 'login')
                payload = command('emergency_exit', mode=mode, instance=instance)
                response = await client.post('/api/commands', json=payload)
                assert response.status == expected
                assert calls == (['emergency'] if expected == 202 else [])
                actions = {(row['action'], row['outcome']) for row in journal.activity()['items']}
                if expected == 202:
                    assert (await response.json())['state'] == 'sent_to_engine'
                    assert ('command.emergency_exit.direct', 'accepted') in actions
                elif expected == 409:
                    assert 'confirm again' in await response.text()
                    assert ('command.emergency_exit.direct', 'rejected') in actions
        finally:
            await engine.close()

    @pytest.mark.asyncio
    async def test_emergency_exit_reports_failure_when_engine_is_also_unreachable(self, tmp_path):
        journal = Journal(tmp_path/'operator.db')
        app = create_app(None, admin_store('login'), journal=journal, preferences=Preferences(tmp_path/'settings.json'),
                         control_url='http://127.0.0.1:9', control_token='private-token',
                         supervisor_url='http://127.0.0.1:9')
        async with TestClient(TestServer(app)) as client:
            await login(client, 'login')
            assert (await (await client.get('/api/operations')).json())['engine_online'] is False
            await confirm(client, 'login')
            response = await client.post('/api/commands', json=command('emergency_exit', mode='live'))
            assert response.status == 503 and 'not confirmed' in await response.text()

    @pytest.mark.asyncio
    async def test_skipped_entries_follow_mode_and_sport_filters(self, reader):
        now = datetime.now(timezone.utc).isoformat()
        rows = [{'decision': 'rejected', 'reason': 'edge_below_threshold', 'ticker': 'KX-1',
                 'operating_mode': 'live', 'sport': 'basketball'},
                # Rejected before any market was chosen: no ticker.
                {'decision': 'rejected', 'reason': 'market_unmapped', 'operating_mode': 'live', 'sport': 'soccer'}]
        with sqlite3.connect(reader.path) as db:
            for index, normalized in enumerate(rows):
                db.execute('INSERT INTO captured_events(capture_session_id,event_id,event_type,source,payload,normalized,config_version,code_commit_sha,wall_time,monotonic_ns) VALUES(?,?,?,?,?,?,?,?,?,?)',
                           ('capture', f'eval-{index}', 'strategy_evaluation', 'strategy', '{}', json.dumps(normalized), 'version', 'sha', now, 1))
        def reasons(**query):
            return {row['reason'] for row in analytics.report(reader, analytics.filters(query))['skips']
                    if row['stage'] == 'evaluation'}
        assert reasons(mode='live') == {'edge_below_threshold', 'market_unmapped'}
        assert reasons(mode='live', sport='basketball') == {'edge_below_threshold'}
        assert reasons(mode='replay') == set()


class TestEngineLaunch:
    """Engine launch: stderr capture, early-death reporting and the engine-lock probe."""

    def test_launch_captures_stderr_and_keeps_previous_run(self, tmp_path, monkeypatch):
        service = supervisor(tmp_path)
        log = tmp_path / "data" / "engine-stderr.log"
        log.parent.mkdir(parents=True, exist_ok=True)
        log.write_text("previous run")
        popen = Mock()
        monkeypatch.setattr("src.dashboard.supervisor.subprocess.Popen", popen)
        item = command()
        service.launch(item)
        stderr = popen.call_args.kwargs["stderr"]
        assert stderr.name == str(log) and stderr.closed  # Parent releases its copy
        assert (tmp_path / "data" / "engine-stderr.previous.log").read_text() == "previous run"
        assert service.child_instance == item["id"]

    @pytest.mark.asyncio
    async def test_start_that_dies_before_reporting_fails_with_redacted_stderr(self, tmp_path):
        service = supervisor(tmp_path)
        item = command()
        service.journal.submit(item, "session:test")
        service.journal.update(item["id"], "running", "Starting", instance=item["id"])
        secret = "sk-" + uuid.uuid4().hex
        register_secrets(secret)
        (tmp_path / "data").mkdir(exist_ok=True)
        (tmp_path / "data" / "engine-stderr.log").write_text(
            "Traceback (most recent call last):\n"
            f"  key={secret}\n"
            "ModuleNotFoundError: No module named 'missing_dependency'\n"
        )
        service.child = Mock(poll=Mock(return_value=1), returncode=1)
        service.child_instance = item["id"]
        await service.tick()
        record = service.journal.get(item["id"])
        assert record["state"] == "failed"
        assert "code 1 before reporting startup" in record["message"]
        assert "No module named 'missing_dependency'" in record["message"]
        assert secret not in record["message"]

    @pytest.mark.asyncio
    async def test_start_still_running_without_report_is_not_failed(self, tmp_path):
        service = supervisor(tmp_path)
        item = command()
        service.journal.submit(item, "session:test")
        service.journal.update(item["id"], "running", "Starting", instance=item["id"])
        service.child = Mock(poll=Mock(return_value=None))
        service.child_instance = item["id"]
        await service.tick()
        assert service.journal.get(item["id"])["state"] == "running"

    def test_unreported_termination_shows_stderr(self, tmp_path):
        service = supervisor(tmp_path)
        (tmp_path / "data").mkdir()
        write_state(tmp_path / "data" / "engine-process.json",
                    {"instance": "run-1", "pid": 4321, "state": "running", "mode": "shadow"})
        (tmp_path / "data" / "engine-stderr.log").write_text("MemoryError\n")
        service.child = Mock(pid=4321, poll=Mock(return_value=3))
        process = service.process_state()
        assert process["state"] == "failed" and process["exit_code"] == 3
        assert process["error_details"] == "MemoryError"

    def test_acquire_waits_out_a_momentary_probe(self, tmp_path):
        path = tmp_path / "engine.lock"
        probe = ProcessLock(path)
        assert probe.acquire()
        threading.Timer(0.2, probe.close).start()
        engine = ProcessLock(path)
        try:
            assert engine.acquire(timeout=2.0)
        finally:
            engine.close()

    def test_acquire_gives_up_when_lock_stays_held(self, tmp_path):
        path = tmp_path / "engine.lock"
        owner = ProcessLock(path)
        assert owner.acquire()
        contender = ProcessLock(path)
        try:
            started = time.monotonic()
            assert not contender.acquire(timeout=0.2)
            assert 0.2 <= time.monotonic() - started < 1.5
            assert not contender.acquire()  # Default stays non-blocking for probes.
        finally:
            contender.close()
            owner.close()
        assert not locked(path)


class TestDashboardShutdownDiagnostics:
    @pytest.mark.parametrize('kind,code,reason', [
        ('exception', 1, 'RuntimeError: connection refused'),
        ('handled', 1, 'ValueError: malformed exchange response'),
        ('normal', 0, 'Safe shutdown requested by the operator.'),
        ('exit', 1, 'SystemExit: cannot initialize'),
        ('zero', 0, 'Engine finished normally.'),
        ('config', 1, 'Startup configuration: Missing feed key'),
    ])
    def test_runner_preserves_shutdown_diagnostics(self, tmp_path, monkeypatch, kind, code, reason):
        monkeypatch.setattr(runner, 'ROOT', tmp_path)
        monkeypatch.setenv('LATENCYSCALP_PROCESS_INSTANCE', 'test-instance')
        monkeypatch.setenv('OPERATING_MODE', 'live')
        def run(*args, **kwargs):
            if kind == 'exception':
                raise RuntimeError('connection refused')
            if kind == 'handled':
                try:
                    raise ValueError('malformed exchange response')
                except ValueError as error:
                    diagnostics.record_failure(error)
            if kind == 'normal':
                diagnostics.record_stop('Safe shutdown requested by the operator.')
            if kind == 'exit':
                raise SystemExit('cannot initialize')
            if kind == 'zero':
                raise SystemExit()
            if kind == 'config':
                os.environ['LATENCYSCALP_STARTUP_ERRORS'] = json.dumps(['Missing feed key'])
                raise SystemExit(1)
        monkeypatch.setattr(runner.runpy, 'run_path', run)
        with pytest.raises(SystemExit) as error:
            runner.main()
        assert error.value.code == code
        state = json.loads((tmp_path/'data/engine-process.json').read_text())
        assert state['shutdown_reason'] == reason
        assert state['state'] == ('failed' if code else 'stopped')
        service = Supervisor(Mock(), 'token', 'http://127.0.0.1:9090', root=tmp_path)
        exposed = service.process_state()
        assert exposed['shutdown_reason'] == reason and exposed['exit_code'] == code
        assert not exposed['lock_held']

    def test_diagnostics_redact_and_keep_first_cause(self, monkeypatch):
        from src.utils.logger import register_secrets
        diagnostics.reset()
        register_secrets('private-value-test')
        error = RuntimeError('private-value-test ?key=urlsecret x-portal-apikey: headersecret '
                             '-----BEGIN PRIVATE KEY-----\nmaterial\n-----END PRIVATE KEY-----')
        diagnostics.record_failure(error)
        diagnostics.record_failure(ValueError('cleanup failure'))
        rendered = json.dumps(diagnostics.failure)
        for secret in ('private-value-test', 'urlsecret', 'headersecret', 'material', 'cleanup failure'):
            assert secret not in rendered
        assert 'RuntimeError' in rendered
        diagnostics.reset()

    def test_unreported_process_exit_is_visible(self, tmp_path):
        path = tmp_path/'data/engine-process.json'
        path.parent.mkdir()
        path.write_text(json.dumps({'state': 'running', 'instance': 'old', 'pid': 123}))
        service = Supervisor(Mock(), 'token', 'http://127.0.0.1:9090', root=tmp_path)
        state = service.process_state()
        assert state['state'] == 'failed'
        assert 'without a shutdown report' in state['shutdown_reason']


def test_a_new_journal_waits_for_another_process_creating_it(tmp_path, monkeypatch):
    # A fresh hosted install starts the supervisor and the dashboard together; the second
    # to open the journal must wait for the first instead of exiting with "database is locked".
    path = tmp_path / 'operator.db'
    holder = sqlite3.connect(path, check_same_thread=False)
    holder.execute('BEGIN EXCLUSIVE')
    release = threading.Timer(1.0, holder.rollback)
    release.start()
    try:
        journal = Journal(path)
    finally:
        release.join()
        holder.close()
    with sqlite3.connect(path) as db:
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert {'commands', 'audit', 'incident_events'} <= tables and journal.path == path

    from src.dashboard import operations
    attempts = []
    original = Journal._create_schema

    def flaky(self):
        attempts.append(1)
        if len(attempts) < 3:
            raise sqlite3.OperationalError('database is locked')
        return original(self)

    monkeypatch.setattr(Journal, '_create_schema', flaky)
    monkeypatch.setattr(operations.time, 'sleep', lambda seconds: None)
    Journal(tmp_path / 'other.db')
    assert len(attempts) == 3
    monkeypatch.setattr(Journal, '_create_schema', lambda self: (_ for _ in ()).throw(sqlite3.OperationalError('disk I/O error')))
    with pytest.raises(sqlite3.OperationalError, match='disk I/O'):
        Journal(tmp_path / 'third.db')


# Supervisor loop

async def _until(condition, timeout):
    deadline = asyncio.get_running_loop().time() + timeout
    while not condition():
        if asyncio.get_running_loop().time() > deadline:
            return False
        await asyncio.sleep(0.05)
    return True


@pytest.mark.asyncio
async def test_a_locked_operator_journal_delays_commands_but_never_stops_them(tmp_path, monkeypatch):
    log = Mock()
    monkeypatch.setattr(supervisor_module, 'logger', log, raising=False)
    service = supervisor(tmp_path)
    service.tick_interval = 0.05
    locked, release = threading.Event(), threading.Event()

    def hold_write_lock():
        # Longer than the journal's 3 s busy timeout, so its writes fail.
        db = sqlite3.connect(tmp_path / 'operator.db', isolation_level=None)
        db.execute('BEGIN EXCLUSIVE')
        locked.set()
        # Until the test has seen the loop fail: both the command's own state
        # write and the fallback "needs attention" write must hit the lock.
        release.wait(30)
        db.execute('COMMIT')
        db.close()

    # Queue the command and take the lock before the supervisor's loop starts,
    # so the loop meets the locked journal first.
    item = command()
    service.journal.submit(item, 'local-operator')
    holder = threading.Thread(target=hold_write_lock)
    holder.start()
    assert await asyncio.to_thread(locked.wait, 5)
    async with TestClient(TestServer(create_supervisor_app(service))):
        assert await _until(lambda: log.error.called, timeout=20)
        assert not service.launcher.called
        release.set()
        await asyncio.to_thread(holder.join, 5)
        assert await _until(lambda: service.launcher.called, timeout=8), 'command never ran after the lock cleared'
    assert service.launcher.call_count == 1
    assert service.launcher.call_args.args[0]['id'] == item['id']
    assert 'locked' in log.error.call_args.args[1]
    log.warning.assert_called_with('Supervisor command loop recovered')


@pytest.mark.asyncio
async def test_a_repeating_error_is_logged_once_and_the_loop_keeps_running(tmp_path, monkeypatch):
    log = Mock()
    monkeypatch.setattr(supervisor_module, 'logger', log, raising=False)
    service = supervisor(tmp_path)
    service.tick_interval = 0.01
    calls = []

    async def failing_tick():
        calls.append(1)
        if len(calls) <= 5:
            raise RuntimeError('state write failed')

    service.tick = failing_tick
    async with TestClient(TestServer(create_supervisor_app(service))):
        assert await _until(lambda: len(calls) > 6, timeout=5)
    assert log.error.call_count == 1
    assert log.warning.call_count == 1
