"""Independent local process supervisor: python -m src.dashboard.supervisor."""
import asyncio
from contextlib import suppress
from datetime import datetime, timezone
import hmac
import json
import os
import subprocess
import socket
import sqlite3
import sys
from aiohttp import ClientError, ClientSession, ClientTimeout, web
from dotenv import load_dotenv
from .operations import Journal, ROOT
from .preferences import Preferences
from .process import ProcessLock, locked
from .latency_gate import DashboardLatencyGate
from .alerts import WebhookAlerts
from src.utils.logger import get_logger, redact_secrets

logger = get_logger(__name__)


class Supervisor:
    # Seconds between command-loop passes (create_supervisor_app's worker).
    tick_interval = 1.0
    entry_start_timeout = 90.0

    def __init__(self, journal, token, control_url, *, root=ROOT, launcher=None, preferences=None, ledger=None):
        self.journal, self.token, self.control_url = journal, token, control_url
        # Read-only ledger: lets a stopped live run qualify a baseline.
        self.ledger = ledger
        self.root = root
        self.preferences = preferences or Preferences()
        self.latency_gate = DashboardLatencyGate(root, self.preferences)
        self.launcher = launcher or self.launch
        self.draining = False
        self.child = None
        self.child_instance = None
        self.child_stage = None
        from .alert_catalog import AlertRules
        self.alerts = WebhookAlerts(root / 'data' / 'critical-alerts.json',
                                    os.getenv('ALERT_WEBHOOK_URL', ''), os.getenv('ALERT_WEBHOOK_TOKEN', ''),
                                    rules=AlertRules(root / 'data' / 'alert-rules.json'),
                                    credentials=self.alert_credentials)

    def alert_credentials(self):
        """Telegram and ntfy connections saved in Setup → Connections (None when absent)."""
        from .preferences import ALERT_CONNECTIONS
        return {name: self.preferences.credential(name) for name in ALERT_CONNECTIONS}

    @property
    def stderr_path(self):
        return self.root / 'data' / 'engine-stderr.log'

    def stderr_tail(self, lines=40, max_chars=4000):
        """Redacted end of the managed engine's stderr, or None when empty."""
        try:
            text = self.stderr_path.read_text(encoding='utf8', errors='replace')
        except OSError:
            return None
        tail = '\n'.join(text.strip().splitlines()[-lines:])[-max_chars:]
        if not tail:
            return None
        from src.utils.logger import redact_secrets
        return redact_secrets(tail)

    async def engine(self, path='/status', method='GET', body=None):
        async with ClientSession(timeout=ClientTimeout(total=10 if method == 'POST' else 2)) as client:
            async with client.request(method, self.control_url + path, json=body,
                                      headers={'Authorization': 'Bearer ' + self.token}) as response:
                if response.status >= 400:
                    raise RuntimeError('Engine rejected command; check readiness and active safeguards')
                return await response.json()

    def process_state(self):
        try:
            data = json.loads((self.root / 'data' / 'engine-process.json').read_text())
        except (OSError, ValueError):
            data = {}
        held = locked(self.root / 'data' / 'engine.lock')
        if not held and data.get('state') == 'running':
            data.update(state='failed', shutdown_reason='Engine process ended without a shutdown report. It may have been terminated externally or crashed before cleanup.')
            if self.child is not None and self.child.pid == data.get('pid'):
                code = self.child.poll()
                if isinstance(code, int):
                    data['exit_code'] = code
                if not data.get('error_details'):
                    data['error_details'] = self.stderr_tail()
        return {**{k: data.get(k) for k in ('instance', 'pid', 'mode', 'exit_code', 'started_at', 'ended_at', 'startup_errors', 'shutdown_reason', 'error_details')},
                'state': data.get('state', 'unknown') if not held else 'running', 'lock_held': held}

    async def status(self):
        process = await asyncio.to_thread(self.process_state)
        try:
            engine = await self.engine()
        except (RuntimeError, ClientError, OSError, ValueError, asyncio.TimeoutError):
            engine = None
        def port_open():
            from urllib.parse import urlparse
            try:
                with socket.create_connection(('127.0.0.1', urlparse(self.control_url).port), timeout=.3):
                    return True
            except OSError:
                return False
        occupied = engine is not None or await asyncio.to_thread(port_open)
        return {'supervisor_online': True, 'release_version': os.getenv('RELEASE_VERSION', 'development'), 'latency_gate': await asyncio.to_thread(self.latency_gate.status),
                'alert_delivery': {'configured': bool(self.alerts.channel_names), 'channels': list(self.alerts.channel_names),
                                   'pending': len(self.alerts.state['pending']),
                                   'error': self.alerts.last_error, 'channel_errors': dict(self.alerts.channel_errors)},
                'process': process, 'engine_online': engine is not None,
                'pinnodds_ws_observer': engine.get('pinnodds_ws_observer') if engine else None,
                # Stage of the engine this supervisor launched; None when it cannot tell.
                'deployment_stage': (self.child_stage if self.child_instance is not None
                                     and process.get('instance') == self.child_instance else None),
                'control_port_occupied': occupied,
                'mode': engine.get('operating_mode') if engine else process.get('mode'),
                'instance': engine.get('process_instance') if engine else process.get('instance'),
                'trading_mode': engine.get('trading_mode') if engine else 'offline',
                'ready': bool(engine and engine.get('ready')),
                'reasons': engine.get('not_ready_reasons', []) if engine else [process.get('shutdown_reason') or 'Engine unavailable'],
                'positions': len(engine.get('positions', [])) if engine else None,
                'orders': len(engine.get('orders', [])) if engine else None,
                'shutdown_requested': bool(engine and engine.get('shutdown_requested')),
                'emergency_exit_requested': bool(engine and engine.get('emergency_exit_requested')),
                'revision': engine.get('dashboard_revision') if engine else None,
                'commands': self.journal.commands()}

    def launch(self, command):
        env = dict(os.environ, OPERATING_MODE=command['mode'], INSTANCE_ROLE='writer',
                   CONTROL_PLANE_ENABLED='true', CONTROL_PLANE_TOKEN=self.token,
                   CONTROL_PLANE_HOST='127.0.0.1', CONTROL_PLANE_PORT=self.control_url.rsplit(':', 1)[1],
                   DASHBOARD_START_PAUSED='true', LATENCYSCALP_PROCESS_INSTANCE=command['id'])
        env['KALSHI_BASE_URL'] = 'https://external-api.kalshi.com/trade-api/v2'
        env['KALSHI_WS_URL'] = 'wss://external-api-ws.kalshi.com/trade-api/ws/v2'
        stage = 'production' if command['mode'] == 'live' else command['mode']
        env['DEPLOYMENT_STAGE'] = stage
        # Keep stderr (tracebacks, interpreter and import errors) so a crash
        # before the runner writes its report can still be diagnosed. Engine
        # logging goes to stdout and its own handlers, so this file stays small.
        self.stderr_path.parent.mkdir(parents=True, exist_ok=True)
        with suppress(OSError):
            os.replace(self.stderr_path, self.stderr_path.with_suffix('.previous.log'))
        stderr = self.stderr_path.open('wb')
        kwargs = {'cwd': str(self.root), 'env': env, 'stdin': subprocess.DEVNULL,
                  'stdout': subprocess.DEVNULL, 'stderr': stderr, 'close_fds': True}
        if os.name == 'nt':
            kwargs['creationflags'] = subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP
        else:
            kwargs['start_new_session'] = True
        # Fixed argv; no request may supply paths, environment variables or shell text.
        try:
            self.child = subprocess.Popen([sys.executable, '-m', 'src.dashboard.runner'], **kwargs)
            self.child_instance = command['id']
            self.child_stage = stage
        except OSError as exc:
            from src.utils.logger import redact_secrets
            raise RuntimeError('Could not launch engine: ' + redact_secrets(str(exc))[:1500]) from None
        finally:
            stderr.close()  # The child holds its own handle.

    def update(self, command_id, state, message, instance=None):
        # An emergency exit can supersede this command while the worker awaits
        # engine status; never overwrite that record with a late result.
        return self.journal.update(command_id, state, message, instance, only_active=True)

    async def dispatch(self, command):
        self.update(command['id'], 'running', 'Checking engine state')
        status = await self.status()
        if self.draining and command['action'] in ('start', 'resume'):
            raise RuntimeError('The container is shutting down')
        if command['action'] in ('start', 'resume') and command['revision'] != self.preferences.revision():
            raise RuntimeError('Saved configuration changed; reload before issuing this command')
        if command['action'] == 'start':
            if (self.root / 'data' / 'vps-maintenance.lock').exists():
                raise RuntimeError('VPS maintenance is in progress; engine start is blocked')
            if status['control_port_occupied'] or status['process']['lock_held']:
                raise RuntimeError('An engine is already running; no new process was launched')
            # Checked again after the awaits above, with no await before launch.
            if not self.update(command['id'], 'running', 'Starting engine and waiting for readiness',
                               instance=command['id']):
                return
            await asyncio.to_thread(self.launcher, command)
            return
        if not status['engine_online']:
            raise RuntimeError('Engine unavailable; no action was confirmed')
        if status['mode'] != command['mode']:
            raise RuntimeError('Engine mode changed; reload before issuing this command')
        instance = status['instance']
        emergency = command['action'] == 'emergency_exit'
        if emergency and (not instance or command.get('instance') != instance):
            raise RuntimeError('Emergency exit target changed. Review the current engine and confirm again.')
        if command['action'] == 'resume' and status['revision'] != command['revision']:
            raise RuntimeError('Saved configuration is pending engine restart')
        if not self.update(
                command['id'], 'running', 'Sending command', instance=instance):
            return
        # Once dispatched, network loss is ambiguous. The worker reconciles state;
        # it never blindly resubmits a command after a timeout or service restart.
        try:
            if emergency:
                await self.engine('/operator/emergency_exit', 'POST', {'mode': command['mode'], 'instance': instance})
            else:
                await self.engine('/' + command['action'], 'POST')
        except RuntimeError:
            raise
        except (ClientError, OSError, ValueError, asyncio.TimeoutError):
            self.update(command['id'], 'needs_attention', 'Command delivery is uncertain; inspect engine state before a new action')
            return
        if command['action'] in ('pause', 'resume'):
            fresh = await self.status()
            expected = 'paused' if command['action'] == 'pause' else 'active'
            if fresh['engine_online'] and instance and fresh['instance'] == instance and fresh['trading_mode'] == expected:
                self.update(command['id'], 'completed', f'Engine confirmed {expected}')
            else:
                self.update(command['id'], 'needs_attention', 'Engine has not confirmed the requested trading state')

    async def reconcile_start(self, command, status, age):
        """Enable entries on the confirmed engine once it passes readiness."""
        command_id = command['id']
        instance = command['instance']
        mode = command['mode']
        label = 'Production' if mode == 'live' else 'Paper'
        if status['mode'] != mode:
            self.update(command_id, 'needs_attention', 'Engine mode changed during startup')
            return
        if status['trading_mode'] == 'active':
            self.update(command_id, 'completed', f'{label} engine confirmed active')
            return
        if self.draining or status['shutdown_requested'] or status['emergency_exit_requested']:
            self.update(command_id, 'needs_attention', 'Engine start interrupted by shutdown')
            return
        if self.child_instance != instance:
            # A restarted supervisor cannot know whether the earlier resume
            # reached the engine. Recover observed state without replaying it.
            self.update(command_id, 'needs_attention', f'{label} engine is online with entries paused. Review readiness before a safe restart.')
            return
        if status['revision'] != command['revision'] or self.preferences.revision() != command['revision']:
            self.update(command_id, 'needs_attention', 'Saved configuration changed during startup')
            return
        blockers = [reason for reason in status['reasons'] if reason != 'trading_paused']
        if age >= self.entry_start_timeout:
            # The engine keeps checking and turns entries on itself once ready
            # (LatencyBot._auto_resume_loop); release the command so the
            # dashboard is not held on a request in progress meanwhile.
            detail = ', '.join(blockers) or 'readiness checks'
            self.update(command_id, 'completed', f'{label} engine is online; entries start automatically '
                                                 f'when readiness passes (waiting on: {detail})')
            return
        if blockers or status['trading_mode'] != 'paused':
            return
        if not self.update(command_id, 'running', f'Readiness confirmed; enabling {label.lower()} entries'):
            return
        try:
            await self.engine('/resume', 'POST')
        except RuntimeError as exc:
            self.update(command_id, 'needs_attention', str(exc))
            return
        except (ClientError, OSError, ValueError, asyncio.TimeoutError):
            self.update(command_id, 'needs_attention', 'Entry activation delivery is uncertain; inspect engine state')
            return
        fresh = await self.status()
        if (fresh['engine_online'] and fresh['instance'] == instance and fresh['mode'] == mode
                and fresh['trading_mode'] == 'active'):
            self.update(command_id, 'completed', f'{label} engine confirmed active')
        else:
            self.update(command_id, 'needs_attention', 'Engine has not confirmed active entries')

    async def reconcile(self, command):
        status = await self.status()
        process = status['process']
        age = (datetime.now(timezone.utc) - datetime.fromisoformat(command['created_at'])).total_seconds()
        same = status['instance'] == command['instance'] and command['instance'] is not None
        if command['action'] == 'start':
            if status['engine_online'] and same:
                await self.reconcile_start(command, status, age)
            elif process['instance'] == command['instance'] and not process['lock_held'] and process['exit_code'] is not None:
                errors = process.get('startup_errors') or []
                message = process.get('shutdown_reason') or ('Startup configuration: ' + '; '.join(errors) if errors else 'Engine exited during startup; inspect local engine logs')
                self.update(command['id'], 'failed', message[:2500])
            elif (self.child is not None and self.child_instance == command['instance']
                  and process['instance'] != command['instance'] and self.child.poll() is not None):
                # Exited before the runner could write any report (e.g. import error).
                tail = self.stderr_tail()
                message = f'Engine exited with code {self.child.returncode} before reporting startup'
                self.update(command['id'], 'failed',
                                    (message + (': ' + tail if tail else '; no error output was captured'))[:2500])
            elif age > 60:
                self.update(command['id'], 'needs_attention', 'Startup was not confirmed; process may still be initializing. No automatic restart.')
        elif command['action'] in ('shutdown', 'emergency_exit'):
            if not process['lock_held'] and process['instance'] == command['instance'] and process['state'] == 'stopped' and process['exit_code'] == 0:
                self.update(command['id'], 'completed', 'Managed engine finished its safe shutdown workflow')
            elif not status['engine_online'] and (not process['lock_held'] or age > 60):
                self.update(command['id'], 'needs_attention', 'Engine is unreachable; safe shutdown is not confirmed')
            # Otherwise keep running, including open exposure and unavailable liquidity.
        else:
            expected = 'paused' if command['action'] == 'pause' else 'active'
            self.update(command['id'], 'completed' if same and status['trading_mode'] == expected else 'needs_attention',
                                'Recovered command state from engine' if same else 'Command outcome requires inspection')

    async def tick(self):
        if self.child is not None:
            self.child.poll()  # Reap exited children; never terminate a surviving engine.
        for command in self.journal.commands(active=True):
            try:
                if command['state'] == 'requested':
                    await self.dispatch(command)
                else:
                    await self.reconcile(command)
            except RuntimeError as exc:
                self.update(command['id'], 'failed', str(exc))
            except Exception:
                self.update(command['id'], 'needs_attention', 'Operation interrupted; inspect engine state and local logs')


def create_supervisor_app(supervisor):
    @web.middleware
    async def auth(request, handler):
        if not hmac.compare_digest(request.headers.get('Authorization', '').encode(), ('Bearer ' + supervisor.token).encode()):
            raise web.HTTPUnauthorized()
        return await handler(request)
    app = web.Application(middlewares=[auth], client_max_size=4096)
    async def status(request):
        return web.json_response(await supervisor.status())

    async def begin_drain(request):
        supervisor.draining = True
        return web.json_response({'draining': True})

    async def submit(request):
        try:
            data = await request.json()
            if supervisor.draining and data.get('action') in ('start', 'resume'):
                raise web.HTTPServiceUnavailable(text='The container is shutting down')
            if data.get('mode') == 'live' and data.get('action') == 'start' and data.pop('confirmation', None) != 'START LIVE':
                raise ValueError('Live start requires START LIVE confirmation')
            else:
                data.pop('confirmation', None)
            actor = request.headers.get('X-Operator', 'local-operator')
            if not actor.startswith('session:') or len(actor) > 40:
                actor = 'local-operator'
            result = supervisor.journal.submit(data, actor)
        except (ValueError, TypeError, AttributeError, KeyError):
            raise web.HTTPBadRequest(text='Invalid, conflicting or unconfirmed command') from None
        return web.json_response(result, status=202)
    async def capture_baseline(request):
        try:
            data = await request.json()
            if data.get('source') == 'recorded':
                if supervisor.ledger is None:
                    raise ValueError('The supervisor has no ledger configured')
                from .latency_gate import recorded_snapshot
                window = int(os.getenv('EXECUTION_QUALITY_WINDOW_SIZE', '500'))
                snapshot = await asyncio.to_thread(recorded_snapshot, supervisor.ledger, window_size=window)
            else:
                snapshot = await supervisor.engine()
            result = await asyncio.to_thread(supervisor.latency_gate.capture, snapshot, data['revision'])
            actor = request.headers.get('X-Operator', 'local-operator')
            if not actor.startswith('session:') or len(actor) > 40:
                actor = 'local-operator'
            supervisor.journal.audit(actor, 'latency_baseline', 'captured', data['revision'])
            return web.json_response(result)
        except sqlite3.Error:
            return web.json_response({'ready': False, 'reasons': ['The trading ledger could not be read; check data/ledger.db']})
        except (ValueError, TypeError, KeyError, RuntimeError, ClientError, OSError, asyncio.TimeoutError) as exc:
            return web.json_response({'ready': False, 'reasons': [str(exc) if isinstance(exc, ValueError)
                                      else 'Unable to capture engine evidence; check the engine and saved configuration']})
    async def worker(app):
        async def loop():
            # An error escaping tick() (a locked operator.db, a failed state
            # write) must not end this task: nothing else runs queued Start,
            # Pause, Shutdown or Emergency Exit commands. Log each distinct
            # failure once, retry every second, and say when it recovers.
            failing = None
            while True:
                try:
                    await supervisor.tick()
                    if failing is not None:
                        logger.warning('Supervisor command loop recovered')
                        failing = None
                except Exception as exc:
                    text = redact_secrets(f'{type(exc).__name__}: {exc}')[:500]
                    if text != failing:
                        logger.error('Supervisor command loop failed; retrying every second: %s', text)
                    failing = text
                await asyncio.sleep(supervisor.tick_interval)
        task = asyncio.create_task(loop())
        alert_task = asyncio.create_task(supervisor.alerts.monitor(supervisor))
        yield
        task.cancel()
        alert_task.cancel()
        with suppress(asyncio.CancelledError):
            await alert_task
        with suppress(asyncio.CancelledError):
            await task
        # Deliberately leave the independent engine alive.
    app.cleanup_ctx.append(worker)
    app.router.add_get('/status', status)
    app.router.add_post('/drain', begin_drain)
    app.router.add_post('/commands', submit)
    app.router.add_post('/latency-baseline', capture_baseline)
    return app


def main():
    load_dotenv(ROOT / '.env')
    if os.getenv('CONTROL_PLANE_TOKEN_FILE') or os.getenv('DASHBOARD_CREDENTIAL_BACKEND') == 'file':
        from .credential_store import load_admin_tokens
        load_admin_tokens(names=('CONTROL_PLANE_TOKEN',))
    # Engine stderr shown in Operations is redacted with the same values the
    # runner registers.
    from src.utils.logger import register_secrets
    register_secrets(*(value for key, value in os.environ.items()
                       if any(word in key.upper() for word in ('TOKEN', 'SECRET', 'PASSWORD', 'API_KEY', 'PRIVATE_KEY'))))
    token = os.getenv('CONTROL_PLANE_TOKEN', '')
    if not token:
        raise SystemExit('Set CONTROL_PLANE_TOKEN before starting the supervisor')
    lock = ProcessLock(ROOT / 'data' / 'supervisor.lock')
    if not lock.acquire():
        lock.close()
        raise SystemExit('A supervisor is already running for this workspace')
    try:
        from .queries import LedgerReader
        from src.storage.sqlite import project_ledger_path
        supervisor = Supervisor(Journal(), token, f"http://127.0.0.1:{int(os.getenv('CONTROL_PLANE_PORT', '9090'))}",
                                ledger=LedgerReader(project_ledger_path(ROOT)))
        web.run_app(create_supervisor_app(supervisor), host='127.0.0.1', port=int(os.getenv('SUPERVISOR_PORT', '9091')), access_log=None)
    finally:
        lock.close()


if __name__ == '__main__':
    main()
