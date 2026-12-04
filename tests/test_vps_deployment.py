"""Offline VPS tests: never connect over SSH or start an exchange process."""
import argparse
import json
import os
from pathlib import Path
import sqlite3
import tarfile
from unittest.mock import Mock

import pytest

from scripts import vps, vps_host as host
from src.dashboard.credential_store import FileCredentialStore, load_admin_tokens
from src.dashboard.preferences import Preferences


IMAGE = 'registry.example/bot@sha256:' + 'a' * 64
OLD = 'registry.example/bot@sha256:' + 'b' * 64


def test_file_credentials_survive_restart_and_rotation(tmp_path, monkeypatch):
    monkeypatch.setenv('DASHBOARD_CREDENTIAL_BACKEND', 'file')
    monkeypatch.setenv('DASHBOARD_CREDENTIAL_DIR', str(tmp_path / 'secrets'))
    store = Preferences(tmp_path / 'settings.json')
    store.save_credential('pinnodds', {'PINNODDS_API_KEY': 'first-secret'}, '')
    assert 'first-secret' not in store.path.read_text()
    resumed = Preferences(store.path)
    assert resumed.credential('pinnodds')['PINNODDS_API_KEY'] == 'first-secret'
    resumed.save_credential('pinnodds', {'PINNODDS_API_KEY': 'replacement'}, resumed.revision())
    assert len(list((tmp_path / 'secrets').glob('*.secret'))) == 1
    assert resumed.credential('pinnodds')['PINNODDS_API_KEY'] == 'replacement'


def test_store_names_cannot_escape_directory(tmp_path):
    vault = FileCredentialStore(tmp_path / 'secrets')
    vault.set_password('../outside', '../../key', 'secret')
    assert vault.path('../outside', '../../key').parent == vault.directory
    assert vault.get_password('../outside', '../../key') == 'secret'


@pytest.mark.skipif(os.name == 'nt', reason='POSIX mode enforcement')
def test_store_refuses_world_readable_files(tmp_path):
    vault = FileCredentialStore(tmp_path / 'secrets')
    vault.set_password('service', 'key', 'secret')
    vault.path('service', 'key').chmod(0o644)
    with pytest.raises(RuntimeError, match='0600'):
        vault.get_password('service', 'key')


def test_admin_tokens_are_stable_and_not_printed(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv('DASHBOARD_CREDENTIAL_BACKEND', 'file')
    monkeypatch.setenv('DASHBOARD_CREDENTIAL_DIR', str(tmp_path / 'secrets'))
    for name in ('CONTROL_PLANE_TOKEN', 'DASHBOARD_TOKEN'):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name + '_FILE', raising=False)
    load_admin_tokens(create=True)
    initial = os.environ['CONTROL_PLANE_TOKEN']
    monkeypatch.delenv('CONTROL_PLANE_TOKEN')
    load_admin_tokens()
    assert os.environ['CONTROL_PLANE_TOKEN'] == initial
    assert capsys.readouterr().out == ''


@pytest.mark.parametrize('image', ['latest', 'repo:latest', 'repo@sha256:bad', IMAGE + ';touch /tmp/bad'])
def test_mutable_or_shell_images_are_refused(image):
    with pytest.raises(ValueError):
        host.validate_image(image)


def test_ssh_uses_strict_pinned_host_verification(tmp_path):
    args = argparse.Namespace(host='server.example', user='ubuntu', identity=tmp_path/'key', known_hosts=tmp_path/'known')
    argv = vps.ssh_base(args)
    assert 'StrictHostKeyChecking=yes' in argv and 'BatchMode=yes' in argv
    args.host = 'host;echo bad'
    with pytest.raises(ValueError):
        vps.ssh_base(args)


def idle():
    return {'engine_online': False, 'control_port_occupied': False, 'process': {'lock_held': False}, 'commands': []}


def test_uncertain_engine_blocks_replacement(monkeypatch):
    monkeypatch.setattr(host, 'api', lambda: {**idle(), 'process': {'lock_held': True}})
    with pytest.raises(RuntimeError, match='uncertain'):
        host.quiesce(True, 1)
    assert not host.inactive({**idle(), 'commands': [{'state': 'requested'}]})
    assert not host.inactive({'engine_online': False})


def test_drain_waits_for_completion_not_acknowledgement(monkeypatch):
    active = {**idle(), 'engine_online': True, 'mode': 'live', 'revision': 'r'}
    api = Mock(side_effect=[active, {'state': 'requested'}, active, idle()])
    monkeypatch.setattr(host, 'api', api)
    monkeypatch.setattr(host.time, 'sleep', lambda _: None)
    host.quiesce(True, 30)
    assert api.call_args_list[1].args[1]['action'] == 'shutdown'
    assert api.call_count == 4


@pytest.fixture
def paths(tmp_path, monkeypatch):
    monkeypatch.setattr(host, 'preflight', lambda: {'os': 'test'})
    for name in ('ROOT', 'DATA', 'CREDS', 'LOGS', 'BACKUPS'):
        path = tmp_path / name
        path.mkdir()
        path.chmod(0o700)  # as install() leaves them; the credential store refuses looser modes on Linux
        monkeypatch.setattr(host, name, path)
    return tmp_path


def test_set_admin_installs_only_the_hash_for_the_container_user(paths, monkeypatch):
    from src.dashboard.admin import Account, AdminStore
    owners = []
    monkeypatch.setattr(host.os, 'chown', lambda path, uid, gid: owners.append((uid, gid)), raising=False)
    bundle = paths / 'bundle'
    bundle.mkdir()
    (bundle / 'admin.json').write_text(Account.create('admin', 'correct horse battery').to_json())
    assert host.set_admin(bundle) == {'admin': 'admin'}
    assert not (bundle / 'admin.json').exists()
    assert owners == [(10001, 10001)]
    stored = AdminStore(FileCredentialStore(host.CREDS)).load()
    assert stored.verify('admin', 'correct horse battery')
    assert 'correct horse battery' not in host.credential_path('DASHBOARD_ADMIN').read_text()


def test_set_admin_refuses_a_malformed_account(paths):
    bundle = paths / 'bundle'
    bundle.mkdir()
    (bundle / 'admin.json').write_text(json.dumps({'username': 'admin', 'password': 'plain'}))
    with pytest.raises(SystemExit, match='Invalid admin account'):
        host.set_admin(bundle)
    assert not (bundle / 'admin.json').exists()


def test_backup_includes_committed_wal_and_credentials_without_copying_wal(paths):
    db = host.DATA / 'ledger.db'
    with sqlite3.connect(db) as conn:
        conn.execute('PRAGMA journal_mode=WAL')
        conn.execute('CREATE TABLE evidence (id INTEGER)')
        conn.execute('INSERT INTO evidence VALUES (7)')
        conn.commit()
        (host.CREDS / 'private.secret').write_text('private')
        archive = host.snapshot()
    with tarfile.open(archive) as tar:
        assert not any(n.endswith('-wal') for n in tar.getnames())
        raw = tar.extractfile('snapshot/data/ledger.db').read()
        assert tar.extractfile('snapshot/credentials/private.secret').read() == b'private'
    restored = paths / 'restored.db'
    restored.write_bytes(raw)
    with sqlite3.connect(restored) as conn:
        assert conn.execute('SELECT id FROM evidence').fetchall() == [(7,)]


def test_failed_update_validates_previous_image_before_recovery(paths, monkeypatch):
    calls = []
    monkeypatch.setattr(host, 'compose', lambda image, *args: calls.append((image, args)))
    monkeypatch.setattr(host, 'quiesce', lambda *_: None)
    monkeypatch.setattr(host, 'snapshot', lambda: 'protected-backup')
    def start(image):
        if image == IMAGE:
            raise RuntimeError('health failed')
        calls.append((image, ('recovered',)))
    monkeypatch.setattr(host, 'start', start)
    args = argparse.Namespace(action='update', image=IMAGE, drain=False, timeout=30)
    with pytest.raises(RuntimeError, match='health failed'):
        host.replace(args, {'image': OLD})
    checks = [(i, a[-1]) for i, a in calls if 'src.deployment.vps_maintenance' in a]
    assert checks == [(IMAGE, 'migrate'), (OLD, 'check')]
    assert calls[-1] == (OLD, ('recovered',))
    assert host.read_json(host.ROOT / 'state.json')['image'] == OLD


def test_rollback_checks_current_data_without_restoring_backup(paths, monkeypatch):
    calls = []
    monkeypatch.setattr(host, 'compose', lambda image, *args: calls.append((image, args)))
    monkeypatch.setattr(host, 'quiesce', lambda *_: None)
    monkeypatch.setattr(host, 'snapshot', lambda: 'new-backup')
    monkeypatch.setattr(host, 'start', lambda _: None)
    args = argparse.Namespace(action='rollback', image=None, drain=False, timeout=30)
    host.replace(args, {'image': IMAGE, 'previous_image': OLD})
    assert any(a[-1] == 'check' for _, a in calls)
    assert not any(a[-1] == 'migrate' for _, a in calls)
    assert host.read_json(host.ROOT / 'state.json')['image'] == OLD


@pytest.mark.asyncio
async def test_supervisor_refuses_start_during_vps_maintenance(tmp_path):
    from tests.dashboard.process_helpers import supervisor, command
    service = supervisor(tmp_path)
    (tmp_path / 'data').mkdir()
    (tmp_path / 'data' / 'vps-maintenance.lock').touch()
    item = command()
    service.journal.submit(item, 'test')
    with pytest.raises(RuntimeError, match='maintenance'):
        await service.dispatch(item)
    service.launcher.assert_not_called()


def test_import_resumes_same_payload_and_refuses_different_input(tmp_path, monkeypatch):
    from src.deployment import vps_import
    store = Preferences(tmp_path / 'settings.json', vault=FileCredentialStore(tmp_path / 'vault'))
    monkeypatch.setattr(vps_import, 'Preferences', lambda: store)
    payload = {'connections': {'pinnodds': {'values': {'PINNODDS_API_KEY': 'private-test-value'}}}}
    vps_import.import_connections(payload)
    reference = store.read()['credentials']['pinnodds']
    vps_import.import_connections(payload)
    assert store.read()['credentials']['pinnodds'] == reference
    assert store.read()['values']['SECRET_PROVIDER'] == 'file'
    assert 'private-test-value' not in (tmp_path / 'vps-credential-import.json').read_text()
    with pytest.raises(ValueError, match='different input'):
        vps_import.import_connections({'connections': {}})


def test_incompatible_previous_schema_prevents_automatic_recovery(paths, monkeypatch):
    def compose(image, *args):
        if image == OLD and args[-1] == 'check':
            raise RuntimeError('incompatible schema')
    monkeypatch.setattr(host, 'compose', compose)
    monkeypatch.setattr(host, 'quiesce', lambda *_: None)
    monkeypatch.setattr(host, 'snapshot', lambda: 'backup')
    start = Mock(side_effect=RuntimeError('new release unhealthy'))
    monkeypatch.setattr(host, 'start', start)
    args = argparse.Namespace(action='update', image=IMAGE, drain=False, timeout=30)
    with pytest.raises(RuntimeError, match='incompatible schema'):
        host.replace(args, {'image': OLD})
    start.assert_called_once_with(IMAGE)


def test_deployment_probe_supplies_bearer_auth(monkeypatch):
    from scripts import deploy
    monkeypatch.setenv('CONTROL_PLANE_TOKEN', 'private-probe-token')
    response = Mock()
    response.__enter__ = Mock(return_value=response)
    response.__exit__ = Mock(return_value=False)
    response.read.return_value = b'{"ready":true}'
    urlopen = Mock(return_value=response)
    monkeypatch.setattr(deploy.urllib.request, 'urlopen', urlopen)
    assert deploy._probe('http://127.0.0.1:9090/status') == {'ready': True}
    assert urlopen.call_args.args[0].get_header('Authorization') == 'Bearer private-probe-token'


@pytest.mark.asyncio
async def test_connection_checks_report_sse_entitlement_without_secret_output(tmp_path, monkeypatch):
    from src.deployment import vps_checks
    from unittest.mock import AsyncMock
    store = Preferences(tmp_path / 'settings.json', vault=FileCredentialStore(tmp_path / 'vault'))
    store.save_credential('pinnodds', {'PINNODDS_API_KEY': 'private-value'}, '')
    monkeypatch.setattr(vps_checks, 'Preferences', lambda: store)
    probe = AsyncMock(return_value={'ok': False, 'sse': 'unavailable', 'message': 'private-value'})
    monkeypatch.setattr(vps_checks, 'probe', probe)
    result = await vps_checks.check_connections()
    assert result['checks'][0]['sse'] == 'unavailable'
    assert result['checks'][1]['state'] == 'missing'
    assert 'private-value' not in json.dumps(result)
    probe.assert_awaited_once()


@pytest.mark.parametrize('starting', [False, True])
def test_container_drain_waits_until_engine_is_gone(monkeypatch, starting):
    from src.dashboard import container
    active = {**idle(), 'engine_online': True, 'mode': 'shadow', 'revision': 'r'}
    queued_start = {**idle(), 'commands': [{'action': 'start', 'state': 'running'}]}
    initializing = {**queued_start, 'process': {'lock_held': True}}
    just_online = {**active, 'commands': queued_start['commands']}
    draining = {**active, 'shutdown_requested': True}
    responses = [{'draining': True}]
    if starting:
        responses.extend([queued_start, initializing, just_online])
    responses.extend([active, {'state': 'requested'}, draining, idle()])
    request = Mock(side_effect=responses)
    monkeypatch.setattr(container, 'request', request)
    monkeypatch.setattr(container.time, 'sleep', lambda _: None)
    container.drain()
    assert request.call_args_list[0].args == ('/drain', {})
    submissions = [call.args[1] for call in request.call_args_list if call.args[0] == '/commands']
    assert [item['action'] for item in submissions] == ['shutdown']
    assert request.call_count == len(responses)


@pytest.mark.asyncio
async def test_container_drain_fences_pending_and_new_starts(tmp_path):
    from aiohttp.test_utils import TestClient, TestServer
    from src.dashboard.supervisor import create_supervisor_app
    from tests.dashboard.process_helpers import supervisor, command

    service = supervisor(tmp_path)
    queued = command()
    service.journal.submit(queued, 'test')
    headers = {'Authorization': 'Bearer ' + service.token}
    app = create_supervisor_app(service)
    app.cleanup_ctx.clear()  # Dispatch the queued command explicitly.
    async with TestClient(TestServer(app)) as client:
        assert (await client.post('/drain', json={})).status == 401
        assert (await client.post('/drain', headers=headers, json={})).status == 200
        assert (await client.post('/commands', headers=headers, json=command())).status == 503
        await service.tick()
        assert service.journal.get(queued['id'])['state'] == 'failed'
        service.launcher.assert_not_called()


def test_update_state_write_failure_restores_old_image(paths, monkeypatch):
    calls = []
    monkeypatch.setattr(host, 'compose', lambda image, *args: calls.append((image, args)))
    monkeypatch.setattr(host, 'quiesce', lambda *_: None)
    monkeypatch.setattr(host, 'snapshot', lambda: 'backup')
    monkeypatch.setattr(host, 'start', lambda image: calls.append((image, ('start',))))
    write = host.write_json
    def fail_commit(path, value):
        if path.name == 'state.json' and value['image'] == IMAGE:
            raise OSError('disk write failed')
        write(path, value)
    monkeypatch.setattr(host, 'write_json', fail_commit)
    with pytest.raises(OSError, match='disk write'):
        host.replace(argparse.Namespace(action='update', image=IMAGE, drain=False, timeout=1), {'image': OLD})
    assert calls[-1] == (OLD, ('start',))
    assert host.read_json(host.ROOT / 'state.json')['image'] == OLD
    assert not (host.ROOT / 'update.json').exists()


@pytest.mark.parametrize('actual', [IMAGE, OLD])
def test_crashed_update_reconciles_actual_image(paths, monkeypatch, actual):
    before = {'image': OLD, 'previous_image': None}
    after = {'image': IMAGE, 'previous_image': OLD, 'backup': 'backup'}
    host.write_json(host.ROOT / 'state.json', before)
    host.write_json(host.ROOT / 'update.json', {'before': before, 'after': after})
    monkeypatch.setattr(host, 'compose', lambda *_: 'container-id')
    monkeypatch.setattr(host, 'run', lambda *_: actual)
    verify = Mock()
    monkeypatch.setattr(host, 'verify', verify)
    host.reconcile_update()
    verify.assert_called_once_with(actual)
    assert host.read_json(host.ROOT / 'state.json') == (after if actual == IMAGE else before)
    assert not (host.ROOT / 'update.json').exists()


def test_recovery_preserves_intent_for_unknown_container(paths, monkeypatch):
    host.write_json(host.ROOT / 'update.json', {'before': {'image': OLD}, 'after': {'image': IMAGE}})
    monkeypatch.setattr(host, 'compose', lambda *_: 'container-id')
    monkeypatch.setattr(host, 'run', lambda *_: 'unknown-image')
    with pytest.raises(RuntimeError, match='unexpected'):
        host.reconcile_update()
    assert (host.ROOT / 'update.json').exists()


def test_abandoned_maintenance_is_cleared_only_when_engine_is_idle(paths, monkeypatch):
    marker = host.DATA / 'vps-maintenance.lock'
    marker.touch()
    monkeypatch.setattr(host, 'api', lambda: {**idle(), 'engine_online': True})
    with pytest.raises(RuntimeError, match='active'):
        host.recover_maintenance()
    assert marker.exists()
    monkeypatch.setattr(host, 'api', idle)
    host.recover_maintenance()
    assert not marker.exists()
    assert host.read_json(host.ROOT / 'job.json')['state'] == 'recovered'


def test_controller_cleans_bundle_even_before_action_handler(monkeypatch):
    import sys
    stage = '/tmp/latencyscalp-' + 'a' * 32
    monkeypatch.setattr(sys, 'argv', ['vps_host.py', 'install', '--bundle', stage])
    monkeypatch.setattr(host, 'main', Mock(side_effect=BlockingIOError('deployment lock held')))
    cleanup = Mock()
    monkeypatch.setattr(host.shutil, 'rmtree', cleanup)
    with pytest.raises(BlockingIOError):
        host.entrypoint()
    cleanup.assert_called_once_with(Path(stage), ignore_errors=True)


def test_client_upload_and_launch_share_cleanup_ownership(tmp_path, monkeypatch):
    import sys
    import shlex
    monkeypatch.setattr(sys, 'argv', ['vps.py', 'install', '--host', 'server', '--identity', str(tmp_path/'key'),
        '--known-hosts', str(tmp_path/'known'), '--image', IMAGE])
    remote = Mock()
    monkeypatch.setattr(vps.subprocess, 'run', remote)
    vps.main()
    remote.assert_called_once()
    command = remote.call_args.args[0][-1]
    assert 'tar -xf -' in command and 'sudo -n true ||' in command
    assert 'ExecStopPost=/usr/bin/rm -rf -- /tmp/latencyscalp-' in command
    assert 'LoadState,ActiveState,Job' in command
    assert 'input' in remote.call_args.kwargs


@pytest.mark.parametrize('locked', [True, False])
def test_status_never_recovers_a_live_deployment(paths, monkeypatch, locked):
    import sys
    from types import SimpleNamespace
    marker = host.DATA / 'vps-maintenance.lock'
    marker.touch()
    flock = Mock(side_effect=BlockingIOError() if locked else None)
    monkeypatch.setitem(sys.modules, 'fcntl', SimpleNamespace(flock=flock, LOCK_EX=2, LOCK_NB=4))
    monkeypatch.setattr(host.os, 'geteuid', lambda: 0, raising=False)
    monkeypatch.setattr(sys, 'argv', ['vps_host.py', 'status'])
    monkeypatch.setattr(host, 'api', idle)
    host.main()
    assert marker.exists() == locked


@pytest.mark.parametrize('output,code,cleans', [
    ('LoadState=not-found\nActiveState=inactive\nJob=\n', 1, True),
    ('LoadState=loaded\nActiveState=failed\nJob=\n', 0, True),
    ('LoadState=loaded\nActiveState=active\nJob=\n', 0, False),
    ('LoadState=loaded\nActiveState=inactive\nJob=123\n', 0, False),
    ('', 1, False),
])
def test_cleanup_preserves_active_queued_and_unknown_jobs(tmp_path, monkeypatch, output, code, cleans):
    import sys
    import shlex
    from types import SimpleNamespace
    monkeypatch.setattr(sys, 'argv', ['vps.py', 'install', '--host', 'server', '--identity', str(tmp_path/'key'),
        '--known-hosts', str(tmp_path/'known'), '--image', IMAGE])
    remote = Mock()
    monkeypatch.setattr(vps.subprocess, 'run', remote)
    vps.main()
    words = shlex.split(remote.call_args.args[0][-1])
    source = next(word for word in words if word.startswith('import subprocess, shutil;'))
    monkeypatch.setattr(vps.subprocess, 'run', Mock(return_value=SimpleNamespace(stdout=output, returncode=code)))
    cleanup = Mock()
    monkeypatch.setattr(host.shutil, 'rmtree', cleanup)
    exec(source, {})
    assert cleanup.called == cleans


def test_offline_interrupted_update_checks_schema_before_restart(paths, monkeypatch):
    host.write_json(host.ROOT / 'update.json', {'before': {'image': OLD}, 'after': {'image': IMAGE}})
    calls = []
    def compose(image, *args):
        calls.append(args)
        return ''
    monkeypatch.setattr(host, 'compose', compose)
    monkeypatch.setattr(host, 'quiesce', Mock())
    start = Mock()
    monkeypatch.setattr(host, 'start', start)
    with pytest.raises(RuntimeError, match='retry maintenance'):
        host.reconcile_update()
    start.assert_not_called()
    host.reconcile_update(restore=True)
    assert calls[-1][-1] == 'check'
    start.assert_called_once_with(OLD)
    assert host.read_json(host.ROOT / 'state.json')['image'] == OLD
