"""Offline operator exits and production routing; never contact an exchange."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
import uuid
import pytest
from aiohttp.test_utils import TestClient, TestServer
from src.dashboard.server import create_app
from src.dashboard.preferences import Preferences, validate
from src.utils.health_check import ControlPlaneServer
from tests.test_emergency_exits import setup


def bot_and_request(monkeypatch):
    from main import LatencyBot
    from config import Config
    monkeypatch.delenv('LATENCYSCALP_PROCESS_INSTANCE', raising=False)
    monkeypatch.setattr(Config, 'OPERATING_MODE', 'live')
    monkeypatch.setattr(Config, 'SUBMISSIONS_ENABLED', True)
    monitor, position, book, _ = setup(reason='timeout', size=8, depth=2)
    bot = object.__new__(LatencyBot)
    bot.strategy_run_id = 'instance-a'
    bot.exit_monitor = monitor
    bot.position_manager = SimpleNamespace(get_position=AsyncMock(return_value=position))
    request = {'id':str(uuid.uuid4()), 'ticker':'TEST', 'side':'yes', 'mode':'live',
               'instance':'instance-a', 'position_token':bot._position_exit_token(position)}
    return bot, request, position, book


@pytest.mark.asyncio
async def test_manual_exit_is_idempotent_scoped_and_depth_bounded(monkeypatch):
    bot, request, position, book = bot_and_request(monkeypatch)
    result = await bot._operator_exit_position(request)
    assert result['state'] == 'accepted'
    assert bot.exit_monitor.operator_exit_positions == {'TEST:yes'}
    assert not getattr(bot.exit_monitor, 'emergency_requested', False)
    condition = await bot.exit_monitor._check_exit_conditions(position)
    assert condition.reason == 'operator_exit' and condition.exit_size == 2
    await bot.exit_monitor._execute_exit(position, condition)
    bot.exit_monitor.executor.execute_trade.assert_awaited_once()
    assert bot.exit_monitor.executor.execute_trade.await_args.kwargs['size'] == 2
    await bot._operator_exit_position(request)
    bot.exit_monitor.executor.execute_trade.assert_awaited_once()
    bot.exit_monitor.mark_position_closed('TEST', 'operator_exit', 'yes')
    assert not bot.exit_monitor.operator_exit_positions
    # Retrying an accepted request cannot close a new position with the same ticker.
    await bot._operator_exit_position(request)
    assert not bot.exit_monitor.operator_exit_positions


@pytest.mark.asyncio
@pytest.mark.parametrize('field,value', [('instance','old'), ('mode','demo'), ('position_token','stale'), ('side','no')])
async def test_manual_exit_rejects_stale_engine_position_and_unsupported_side(monkeypatch,field,value):
    bot, request, _, _ = bot_and_request(monkeypatch)
    with pytest.raises(RuntimeError):await bot._operator_exit_position({**request,field:value})
    assert not bot.exit_monitor.operator_exit_positions
    bot.exit_monitor.executor.execute_trade.assert_not_awaited()


@pytest.mark.asyncio
async def test_manual_exit_respects_pending_orders_and_liquidity_loss(monkeypatch):
    bot, request, position, book = bot_and_request(monkeypatch)
    await bot._operator_exit_position(request)
    condition=await bot.exit_monitor._check_exit_conditions(position)
    bot.exit_monitor.pending_exit_orders['TEST:yes']=('pending',0)
    await bot.exit_monitor._execute_exit(position,condition)
    bot.exit_monitor.executor.execute_trade.assert_not_awaited()
    bot.exit_monitor.pending_exit_orders.clear()
    book.depth=0
    await bot.exit_monitor._execute_exit(position,condition)
    bot.exit_monitor.executor.execute_trade.assert_not_awaited()
    assert 'TEST:yes' in bot.exit_monitor.operator_exit_positions
    assert await bot._validate_queued_entry({'ticker':'TEST','side':'yes'}) == 'operator_exit_in_progress'


@pytest.mark.asyncio
async def test_authenticated_dashboard_exit_reaches_engine_without_supervisor(monkeypatch,tmp_path):
    bot, request, _, _ = bot_and_request(monkeypatch)
    control = ControlPlaneServer(status_provider=lambda:{}, pause_handler=lambda:{'mode':'paused'},
        resume_handler=lambda:{'mode':'active'}, kill_handler=lambda:{}, auth_token='control',
        position_exit_handler=bot._operator_exit_position)
    async with TestClient(TestServer(control.app)) as engine:
        assert (await engine.post('/exit_position',json=request)).status==401
        app=create_app(None,'login',control_url=str(engine.make_url('')).rstrip('/'),control_token='control',
                       preferences=Preferences(tmp_path/'settings.json'),supervisor_url='http://127.0.0.1:1')
        async with TestClient(TestServer(app)) as client:
            assert (await client.post('/api/positions/exit',json=request)).status==401
            await client.post('/api/session',json={'token':'login'})
            assert (await client.post('/api/positions/exit',json=request,headers={'Origin':'https://other.example'})).status==403
            assert (await client.post('/api/positions/exit',json=request)).status==200
            assert (await client.post('/api/positions/exit',json=request)).status==200
            assert (await client.post('/api/positions/exit',json={**request,'price':100})).status==400
            assert (await client.post('/api/control/pause')).status==200
            audit=await (await client.get('/api/activity')).json()
            assert any(r['action']=='position.exit' and r['outcome']=='accepted' for r in audit['items'])


@pytest.mark.asyncio
async def test_demo_exit_removes_only_target_position():
    async with TestClient(TestServer(create_app(None,'demo',demo=True,interval=.05))) as client:
        await client.post('/api/session',json={'token':'demo'})
        ws=await client.ws_connect('/api/stream')
        snapshot=await ws.receive_json()
        position=snapshot['positions'][0]
        data={'id':str(uuid.uuid4()),'ticker':position['ticker'],'side':position['side'],'mode':'demo',
              'instance':snapshot['process_instance'],'position_token':position['exit_token']}
        assert (await client.post('/api/positions/exit',json=data)).status==200
        for _ in range(10):
            snapshot=await ws.receive_json()
            if snapshot['positions_total']==3:break
        assert snapshot['positions_total']==3
        assert position['id'] not in {p['id'] for p in snapshot['positions']}
        await ws.close()


def test_production_start_uses_production_endpoint_pair_and_keeps_risk_limits(tmp_path,monkeypatch):
    from tests.test_dashboard_release import supervisor, command
    service=supervisor(tmp_path)
    popen=Mock();monkeypatch.setattr('src.dashboard.supervisor.subprocess.Popen',popen)
    monkeypatch.setenv('KALSHI_BASE_URL','https://external-api.demo.kalshi.co/trade-api/v2')
    monkeypatch.setenv('DEPLOYMENT_STAGE','demo')
    monkeypatch.setenv('MAX_DAILY_LOSS','25')
    service.launch(command(mode='live'))
    env=popen.call_args.kwargs['env']
    assert env['OPERATING_MODE']=='live' and env['DEPLOYMENT_STAGE']=='production'
    assert 'demo' not in env['KALSHI_BASE_URL'] and 'demo' not in env['KALSHI_WS_URL']
    assert env['MAX_DAILY_LOSS']=='25' and env['DASHBOARD_START_PAUSED']=='true'


def test_production_account_settings_are_validated_and_do_not_store_secrets():
    values={'KALSHI_SUBACCOUNT':1,'KALSHI_ORDER_GROUP_ID':str(uuid.uuid4()),'SECRET_PROVIDER':'keyring'}
    assert validate(values)==values
    for invalid in ({'KALSHI_SUBACCOUNT':64},{'KALSHI_ORDER_GROUP_ID':'bad/path'},{'KALSHI_PROD_API_KEY_ID':'secret'}):
        with pytest.raises(ValueError):validate(invalid)


def test_runner_retains_configuration_failure_for_operator(tmp_path,monkeypatch):
    import json
    import os
    from src.dashboard import runner
    monkeypatch.setattr(runner,'ROOT',tmp_path)
    monkeypatch.setenv('LATENCYSCALP_PROCESS_INSTANCE','configuration-test')
    monkeypatch.setenv('OPERATING_MODE','live')
    def rejected(*args,**kwargs):
        os.environ['LATENCYSCALP_STARTUP_ERRORS']=json.dumps(['KALSHI_ORDER_GROUP_ID is required'])
        raise SystemExit(1)
    monkeypatch.setattr(runner.runpy,'run_path',rejected)
    with pytest.raises(SystemExit) as error:runner.main()
    assert error.value.code==1
    state=json.loads((tmp_path/'data/engine-process.json').read_text())
    assert state['state']=='failed' and state['startup_errors']==['KALSHI_ORDER_GROUP_ID is required']
