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
    assert not (host.ROOT / 'state.json').exists()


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
    from tests.test_dashboard_release import supervisor, command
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


def test_container_drain_waits_until_engine_is_gone(monkeypatch):
    from src.dashboard import container
    active = {**idle(), 'engine_online': True, 'mode': 'shadow', 'revision': 'r'}
    request = Mock(side_effect=[active, {'state': 'requested'}, active, idle()])
    monkeypatch.setattr(container, 'request', request)
    monkeypatch.setattr(container.time, 'sleep', lambda _: None)
    container.drain()
    assert request.call_args_list[1].args[1]['action'] == 'shutdown'
    assert request.call_count == 4
