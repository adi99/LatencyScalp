"""Offline operational release tests. No real engine or exchange is launched."""
import asyncio
from datetime import datetime, timezone
import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
import uuid
import zipfile
import pytest
from aiohttp.test_utils import TestClient, TestServer
from src.dashboard.operations import Journal
from src.dashboard.preferences import Preferences
from src.dashboard.process import ProcessLock, locked, write_state
from src.dashboard.supervisor import Supervisor, create_supervisor_app
from src.dashboard.server import create_app
from src.dashboard import analytics
from tests.test_dashboard import reader
from tests.dashboard_session import login, admin_store, confirm


def command(action='start', **changes):
    return {'id': str(uuid.uuid4()), 'action': action, 'mode': 'shadow', 'revision': '', **changes}


def status(**changes):
    return {'engine_online': False, 'control_port_occupied': False, 'mode': 'shadow', 'revision': '',
        'instance': None, 'trading_mode': 'paused', 'positions': None, 'orders': None,
        'process': {'lock_held': False, 'state': 'unknown', 'instance': None, 'exit_code': None}, **changes}


def supervisor(tmp_path):
    journal = Journal(tmp_path/'operator.db')
    launch = Mock()
    service = Supervisor(journal, 'private-token', 'http://127.0.0.1:9', root=tmp_path,
                         launcher=launch, preferences=Preferences(tmp_path/'settings.json'))
    service.status = AsyncMock(return_value=status())
    service.engine = AsyncMock(return_value={})
    return service


def test_commands_are_durable_idempotent_and_conflicting_ids_rejected(tmp_path):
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


def test_emergency_can_escalate_a_running_safe_shutdown(tmp_path):
    journal = Journal(tmp_path/'operator.db')
    shutdown = journal.submit(command('shutdown'), 'session:test')
    journal.update(shutdown['id'], 'running', 'Draining')
    emergency = journal.submit(command('emergency_exit'), 'session:test')
    assert journal.get(shutdown['id'])['state'] == 'needs_attention'
    assert emergency['state'] == 'requested'


@pytest.mark.parametrize('action', ['start', 'pause', 'resume'])
def test_emergency_supersedes_any_operation_but_not_another_emergency(tmp_path, action):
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


def test_os_lock_is_not_a_pid_file(tmp_path):
    path = tmp_path/'engine.lock'
    first = ProcessLock(path)
    assert first.acquire()
    assert locked(path)
    first.close()
    assert not locked(path)


@pytest.mark.asyncio
async def test_start_runs_once_and_supervisor_restart_recovers_without_relaunch(tmp_path):
    service = supervisor(tmp_path)
    item = command()
    service.journal.submit(item, 'session:test')
    await service.tick()
    service.launcher.assert_called_once_with(item | {'actor': 'session:test', 'state': 'requested', 'message': 'Queued',
        'created_at': service.journal.get(item['id'])['created_at'], 'updated_at': service.journal.get(item['id'])['created_at'], 'instance': None})
    recovered = supervisor(tmp_path)
    recovered.status.return_value = status(engine_online=True, instance=item['id'])
    await recovered.tick()
    recovered.launcher.assert_not_called()
    assert recovered.journal.get(item['id'])['state'] == 'completed'
    recovered.journal.submit(item, 'session:test')
    await recovered.tick()
    recovered.launcher.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('occupied,held', [(True,False),(False,True)])
async def test_start_refuses_existing_process_or_occupied_control_port(tmp_path, occupied, held):
    service=supervisor(tmp_path)
    service.status.return_value=status(control_port_occupied=occupied, process={'lock_held':held})
    item=command();service.journal.submit(item,'session:test')
    await service.tick()
    service.launcher.assert_not_called()
    assert service.journal.get(item['id'])['state']=='failed'


@pytest.mark.asyncio
async def test_ambiguous_command_is_not_replayed(tmp_path):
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
async def test_shutdown_does_not_finish_for_zero_local_positions_or_lost_contact(tmp_path):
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
async def test_shutdown_completes_only_for_matching_clean_managed_exit(tmp_path):
    service=supervisor(tmp_path)
    item=command('shutdown');service.journal.submit(item,'session:test')
    service.journal.update(item['id'],'running','Draining',instance='managed')
    service.status.return_value=status(process={'lock_held':False,'state':'stopped','instance':'managed','exit_code':0})
    await service.tick()
    assert service.journal.get(item['id'])['state']=='completed'


@pytest.mark.asyncio
async def test_supervisor_auth_and_explicit_live_start_confirmation(tmp_path):
    service=supervisor(tmp_path)
    async with TestClient(TestServer(create_supervisor_app(service))) as client:
        assert (await client.get('/status')).status==401
        headers={'Authorization':'Bearer private-token'}
        item=command(mode='live')
        assert (await client.post('/commands',json=item,headers=headers)).status==400
        assert (await client.post('/commands',json={**item,'confirmation':'START LIVE'},headers=headers)).status==202
        assert (await client.post('/commands',json={**item,'confirmation':'START LIVE'},headers=headers)).status==202
        assert len(service.journal.commands())==1


def test_launch_has_fixed_argv_and_detaches_with_paused_entries(tmp_path, monkeypatch):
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
async def test_performance_and_csv_preserve_unknown_accounting_and_partial_exits(reader):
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


def test_csv_formula_injection_and_filter_validation():
    csv=analytics.csv_text([{'ticker':'=HYPERLINK("bad")','reason':'  +cmd','net_pnl':'-1.2'}])
    assert "'=HYPERLINK" in csv and "'  +cmd" in csv and '-1.2' in csv
    for query in ({'start':'wrong'},{'mode':'invalid'},{'start':'2020-01-01','end':'2026-01-01'}):
        with pytest.raises(ValueError):analytics.filters(query)


@pytest.mark.asyncio
async def test_audit_and_analytics_endpoints_are_authenticated_and_secrets_are_not_recorded(tmp_path):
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
async def test_operator_emergency_obeys_same_contract_depth_and_pending_order_safety():
    from tests.test_emergency_exits import setup
    monitor,position,book,index=setup(reason='stop_loss',size=8,depth=2)
    book.bid=49;book.ask=51
    monitor.emergency_requested=True
    outcome=await monitor._check_exit_conditions(position)
    assert outcome.reason=='operator_emergency' and outcome.exit_size==2
    book.depth=0
    await monitor._execute_exit(position,outcome)
    monitor.executor.execute_trade.assert_not_awaited()


def test_runner_records_clean_exit_and_releases_lock(tmp_path,monkeypatch):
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
async def test_analytics_uses_recorded_timing_and_verification_with_filters(reader):
    from tests.test_latency_breakdown import _context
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


def test_release_package_excludes_local_secrets_and_account_state(tmp_path):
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


def test_latency_alert_records_canonical_sport_without_inference():
    from src.strategy.latency_tracker import alert_context
    assert alert_context({'sport_id':3})['sport']=='basketball'
    assert alert_context({})['sport']=='Unknown'


def test_late_worker_results_never_overwrite_a_superseded_command(tmp_path):
    journal = Journal(tmp_path/'operator.db')
    item = journal.submit(command('resume'), 'session:test')
    journal.submit(command('emergency_exit'), 'session:test')
    assert journal.update(item['id'], 'completed', 'Late result', only_active=True) is False
    assert journal.get(item['id'])['message'] == 'Superseded by emergency exit'
    assert journal.update(item['id'], 'completed', 'Operator note') is True


def superseded_during_status(service, current):
    """Status that, while awaited, has an emergency exit supersede the command being dispatched."""
    async def racing():
        if not any(c['action'] == 'emergency_exit' for c in service.journal.commands()):
            service.journal.submit(command('emergency_exit'), 'session:test')
        return current
    service.status = AsyncMock(side_effect=racing)


@pytest.mark.asyncio
async def test_start_superseded_while_checking_status_is_not_launched(tmp_path):
    service = supervisor(tmp_path)
    item = command()
    service.journal.submit(item, 'session:test')
    superseded_during_status(service, status())
    await service.tick()
    service.launcher.assert_not_called()
    record = service.journal.get(item['id'])
    assert record['state'] == 'needs_attention' and record['message'] == 'Superseded by emergency exit'


@pytest.mark.asyncio
async def test_resume_superseded_while_checking_status_is_not_sent(tmp_path):
    service = supervisor(tmp_path)
    item = command('resume')
    service.journal.submit(item, 'session:test')
    superseded_during_status(service, status(engine_online=True, instance='engine'))
    await service.tick()
    service.engine.assert_not_awaited()
    assert service.journal.get(item['id'])['message'] == 'Superseded by emergency exit'


async def fake_engine(online=True):
    """An engine control plane that records emergency exits; never a real engine."""
    from aiohttp import web
    calls = []
    async def engine_status(request):
        return web.json_response({'operating_mode': 'live', 'trading_mode': 'active', 'process_instance': 'engine-1',
                                  'dashboard_revision': 'rev', 'positions': [{}, {}], 'orders': [{}]})
    async def emergency(request):
        calls.append(request.headers.get('Authorization'))
        return web.json_response({'state': 'requested', 'message': 'Emergency exits requested'})
    app = web.Application()
    app.router.add_get('/status', engine_status)
    app.router.add_post('/emergency_exit', emergency)
    server = TestServer(app)
    await server.start_server()
    return server, calls


@pytest.mark.asyncio
async def test_emergency_exit_reaches_the_engine_directly_without_the_supervisor(tmp_path):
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
            response = await client.post('/api/commands', json=command('emergency_exit', mode='live'))
            assert response.status == 202
            assert (await response.json())['state'] == 'sent_to_engine'
            assert calls == ['Bearer private-token']
            actions = {(row['action'], row['outcome']) for row in journal.activity()['items']}
            assert ('command.emergency_exit.direct', 'accepted') in actions
    finally:
        await engine.close()


@pytest.mark.asyncio
async def test_emergency_exit_reports_failure_when_engine_is_also_unreachable(tmp_path):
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
async def test_skipped_entries_follow_mode_sport_and_venue_filters(reader):
    now = datetime.now(timezone.utc).isoformat()
    rows = [{'decision': 'rejected', 'reason': 'edge_below_threshold', 'ticker': 'PM-1',
             'operating_mode': 'live', 'sport': 'basketball'},
            # Rejected before any market was chosen: no ticker, so no venue.
            {'decision': 'rejected', 'reason': 'no_executable_venue', 'operating_mode': 'live', 'sport': 'basketball'}]
    with sqlite3.connect(reader.path) as db:
        for index, normalized in enumerate(rows):
            db.execute('INSERT INTO captured_events(capture_session_id,event_id,event_type,source,payload,normalized,config_version,code_commit_sha,wall_time,monotonic_ns) VALUES(?,?,?,?,?,?,?,?,?,?)',
                       ('capture', f'eval-{index}', 'strategy_evaluation', 'strategy', '{}', json.dumps(normalized), 'version', 'sha', now, 1))
    def reasons(**query):
        return {row['reason'] for row in analytics.report(reader, analytics.filters(query))['skips']
                if row['stage'] == 'evaluation'}
    assert reasons(mode='live', sport='basketball') == {'edge_below_threshold', 'no_executable_venue'}
    assert reasons(mode='live', venue='polymarket') == {'edge_below_threshold'}
    assert reasons(mode='live', venue='kalshi') == set()
    assert reasons(mode='replay') == set()
