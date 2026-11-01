"""Standalone root-side VPS controller. No third-party Python dependencies."""
import argparse
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
import sqlite3
import subprocess
import tarfile
import time
import urllib.request
import uuid

ROOT = Path('/opt/latencyscalp')
DATA = Path('/var/lib/latencyscalp')
CREDS = Path('/etc/latencyscalp/secrets')
LOGS = Path('/var/log/latencyscalp')
BACKUPS = Path('/var/backups/latencyscalp')
IMAGE = re.compile(r'[a-zA-Z0-9][a-zA-Z0-9._:/-]*@sha256:[0-9a-f]{64}\Z')


def validate_image(image):
    if not image or not IMAGE.fullmatch(image):
        raise ValueError('Image must be a repository@sha256:digest')
    return image


def write_json(path, value):
    temporary = path.with_suffix('.' + uuid.uuid4().hex + '.tmp')
    with temporary.open('x', encoding='utf-8') as handle:
        os.chmod(temporary, 0o600)
        json.dump(value, handle)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)
    if os.name == 'posix':
        fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def read_json(path):
    return json.loads(path.read_text()) if path.exists() else {}


def phase(name):
    write_json(ROOT / 'job.json', {**read_json(ROOT / 'job.json'), 'state': name, 'updated_at': time.time()})


def run(*args, **kwargs):
    # Never expose child output, which could include a credential or remote response.
    result = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, **kwargs)
    if result.returncode:
        raise RuntimeError('Command failed: ' + ' '.join(args[:3]) + '; inspect the protected service logs')
    return result.stdout.decode()


def compose(image, *arguments):
    env = dict(os.environ, BOT_IMAGE=validate_image(image))
    return run('docker', 'compose', '-f', str(ROOT / 'compose.yml'), *arguments, env=env)


def credential_path(name):
    key = hashlib.sha256(('latencyscalp-local-admin\0' + name).encode()).hexdigest()
    return CREDS / (key + '.secret')


def token(name):
    return credential_path(name).read_text()


ADMIN_FIELDS = {'username', 'salt', 'hash', 'n', 'r', 'p', 'changed_at'}


def set_admin(bundle):
    """Install the admin account hashed on the operator's machine; no password reaches the server."""
    source = bundle / 'admin.json'
    try:
        data = json.loads(source.read_text())
        if not isinstance(data, dict) or set(data) != ADMIN_FIELDS:
            raise ValueError
        if not re.fullmatch(r'[A-Za-z0-9._@-]{1,64}', str(data['username'])):
            raise ValueError
    except (OSError, ValueError):
        raise SystemExit('Invalid admin account file')
    finally:
        source.unlink(missing_ok=True)
    target = credential_path('DASHBOARD_ADMIN')
    temporary = CREDS / (uuid.uuid4().hex + '.tmp')
    try:
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, 'w', encoding='utf-8') as handle:
            handle.write(json.dumps(data, sort_keys=True))
        os.chown(temporary, 10001, 10001)
        os.replace(temporary, target)
    finally:
        temporary.unlink(missing_ok=True)
    # The dashboard re-reads the account within seconds; old sessions end.
    return {'admin': data['username']}


def api(path='/status', data=None):
    req = urllib.request.Request('http://127.0.0.1:9091' + path,
        data=json.dumps(data).encode() if data is not None else None,
        headers={'Authorization': 'Bearer ' + token('CONTROL_PLANE_TOKEN'), 'Content-Type': 'application/json'})
    with urllib.request.urlopen(req, timeout=10) as response:
        return json.load(response)


def inactive(status):
    return (not status.get('engine_online') and not status.get('control_port_occupied')
            and status.get('process', {}).get('lock_held') is False
            and not any(c.get('state') in ('requested', 'running') for c in status.get('commands', [])))


def quiesce(drain, timeout):
    try:
        status = api()
    except Exception:
        # Recovery after a host/service crash is permitted only with positive
        # evidence that the managed container AND engine are no longer running.
        state = read_json(ROOT / 'state.json')
        if not state.get('image') or compose(state['image'], 'ps', '--status', 'running', '-q', 'app').strip():
            raise RuntimeError('Supervisor unreachable; managed service state needs inspection') from None
        import fcntl
        with (DATA / 'engine.lock').open('a') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                raise RuntimeError('Engine lock remains held; refusing offline replacement') from None
            with socket.socket() as sock:
                sock.settimeout(1)
                if sock.connect_ex(('127.0.0.1', 9090)) == 0:
                    raise RuntimeError('Engine control port is occupied; refusing offline replacement')
        return
    if inactive(status):
        return
    if not drain:
        raise RuntimeError('Engine or commands active. Stop through Operations, or retry with --drain for controlled shutdown')
    if not status.get('engine_online'):
        raise RuntimeError('Engine state is uncertain; inspect Operations before replacement')
    api('/commands', {'id': str(uuid.uuid4()), 'action': 'shutdown', 'mode': status['mode'],
                     'revision': status.get('revision') or ''})
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        time.sleep(2)
        if inactive(api()):
            return
    raise RuntimeError('Shutdown not completed; existing service left running to manage exposure')


def preflight():
    info = dict(line.split('=', 1) for line in Path('/etc/os-release').read_text().splitlines() if '=' in line)
    if info.get('ID', '').strip('"') != 'ubuntu' or info.get('VERSION_ID', '').strip('"') != '24.04':
        raise RuntimeError('This installer supports Ubuntu 24.04 only')
    if shutil.disk_usage('/').free < 5 * 1024**3:
        raise RuntimeError('At least 5 GiB free disk space is required')
    try:
        synchronized = run('timedatectl', 'show', '--property=NTPSynchronized', '--value').strip() == 'yes'
    except Exception:
        synchronized = None
    return {'os': 'Ubuntu 24.04', 'clock_synchronized': synchronized, 'docker_installed': shutil.which('docker') is not None,
            'architecture': os.uname().machine}


def snapshot():
    """Offline archive. Includes credentials: root-only and never streamed to logs."""
    BACKUPS.mkdir(parents=True, exist_ok=True, mode=0o700)
    ident = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-' + uuid.uuid4().hex[:8]
    staging = BACKUPS / ident
    staging.mkdir(mode=0o700)
    try:
        for label, source in (('data', DATA), ('credentials', CREDS), ('deployment', ROOT)):
            for item in source.rglob('*'):
                if item.is_symlink():
                    raise RuntimeError('Backup refuses symlinks')
                if not item.is_file() or item.name.endswith(('-wal', '-shm', '.lock')):
                    continue
                target = staging / label / item.relative_to(source)
                target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
                with item.open('rb') as handle:
                    sqlite = handle.read(16) == b'SQLite format 3\0'
                if sqlite:
                    with closing(sqlite3.connect(item.as_uri() + '?mode=ro', uri=True)) as reader:
                        with closing(sqlite3.connect(target)) as writer:
                            reader.backup(writer)
                            if writer.execute('PRAGMA integrity_check').fetchall() != [('ok',)]:
                                raise RuntimeError('Backup integrity check failed')
                else:
                    shutil.copyfile(item, target)
                os.chmod(target, 0o600)
        archive = BACKUPS / (ident + '.tar.gz')
        with archive.open('xb') as output:
            os.chmod(archive, 0o600)
            with tarfile.open(fileobj=output, mode='w:gz') as tar:
                tar.add(staging, arcname='snapshot')
        return str(archive)
    finally:
        shutil.rmtree(staging)


def verify(image):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            status = api()
            with urllib.request.urlopen('http://127.0.0.1:8080/', timeout=5) as r:
                if r.status == 200 and inactive(status):
                    return
        except Exception:
            pass
        time.sleep(2)
    raise RuntimeError('New services did not become available with the engine stopped')


def start(image):
    phase('deploying')
    compose(image, 'up', '-d', '--wait', '--wait-timeout', '120')
    phase('verifying')
    verify(image)


def install(args):
    phase('checking')
    preflight()
    state = read_json(ROOT / 'state.json')
    if state.get('image'):
        if state['image'] != args.image:
            raise RuntimeError('Installation exists; use update to change releases')
        return {'state': 'already_installed', 'image': state['image']}
    intent = read_json(ROOT / 'install.json')
    if intent and intent.get('image') != args.image:
        raise RuntimeError('Interrupted install targets another image; recover that installation first')
    for port in (8080, 9090, 9091):
        with socket.socket() as sock:
            if sock.connect_ex(('127.0.0.1', port)) == 0:
                if intent and (ROOT / 'compose.yml').exists():
                    container_id = compose(args.image, 'ps', '-q', 'app').strip()
                    if container_id and run('docker', 'inspect', '--format', '{{.Config.Image}}', container_id).strip() == args.image:
                        verify(args.image)
                        write_json(ROOT / 'state.json', {'image': args.image, 'previous_image': None})
                        return {'state': 'recovered', 'engine': 'stopped'}
                raise RuntimeError('Required local port is occupied: ' + str(port))
    if not shutil.which('docker'):
        phase('installing_runtime')
        run('apt-get', 'update')
        run('apt-get', 'install', '-y', 'docker.io', 'docker-compose-v2', 'ca-certificates')
    run('docker', 'compose', 'version')
    run('systemctl', 'enable', '--now', 'docker')
    for path in (DATA, CREDS, LOGS):
        path.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chown(path, 10001, 10001)
        os.chmod(path, 0o700)
    shutil.copyfile(args.bundle / 'compose.vps.yml', ROOT / 'compose.yml')
    write_json(ROOT / 'install.json', {'image': args.image})
    compose(args.image, 'pull')
    phase('migrating')
    # Offline maintenance imports no exchange credentials and starts no engine.
    compose(args.image, 'run', '--rm', '--no-deps', 'app', 'python', '-m', 'src.deployment.vps_maintenance', 'migrate')
    credential_input = args.bundle / 'connections.json'
    if credential_input.exists():
        env = dict(os.environ, BOT_IMAGE=args.image)
        run('docker', 'compose', '-f', str(ROOT / 'compose.yml'), 'run', '--rm', '-T', '--no-deps',
            'app', 'python', '-m', 'src.deployment.vps_import', env=env, input=credential_input.read_bytes())
    start(args.image)
    write_json(ROOT / 'state.json', {'image': args.image, 'previous_image': None})
    return {'state': 'installed', 'engine': 'stopped', 'access': 'SSH tunnel to port 8080'}


def reconcile_update(*, restore=False):
    """Called only under deployment.lock; never infer success from metadata alone."""
    pending = ROOT / 'update.json'
    intent = read_json(pending)
    if not intent:
        return
    current, target = intent['before']['image'], intent['after']['image']
    container = compose(target, 'ps', '--status', 'running', '-q', 'app').strip()
    if not container:
        if not restore:
            raise RuntimeError('Interrupted update has no running service; retry maintenance to recover a compatible image')
        quiesce(False, 0)
        compose(current, 'run', '--rm', '--no-deps', 'app', 'python', '-m',
                'src.deployment.vps_maintenance', 'check')
        start(current)
        write_json(ROOT / 'state.json', intent['before'])
        pending.unlink()
        return
    actual = run('docker', 'inspect', '--format', '{{.Config.Image}}', container).strip()
    if actual not in (current, target):
        raise RuntimeError('Interrupted update has an unexpected running image; recovery refused')
    verify(actual)
    compose(actual, 'run', '--rm', '--no-deps', 'app', 'python', '-m',
            'src.deployment.vps_maintenance', 'check')
    write_json(ROOT / 'state.json', intent['after'] if actual == target else intent['before'])
    pending.unlink()


def recover_maintenance():
    """The deployment lock proves the former controller no longer owns maintenance."""
    marker = DATA / 'vps-maintenance.lock'
    abandoned = marker.exists() or (ROOT / 'update.json').exists()
    reconcile_update()
    if marker.exists():
        quiesce(False, 0)
        marker.unlink()
    if abandoned:
        phase('recovered')


def replace(args, state):
    phase('checking')
    preflight()
    current = state['image']
    target = state.get('previous_image') if args.action == 'rollback' else args.image
    validate_image(target)
    if target == current:
        return {'state': 'unchanged', 'image': current}
    compose(target, 'pull')
    phase('draining' if args.drain else 'checking_engine')
    quiesce(args.drain, args.timeout)
    pending = ROOT / 'update.json'
    after = {'image': target, 'previous_image': current}
    write_json(pending, {'before': state, 'after': after})
    try:
        compose(current, 'stop')
        phase('backing_up')
        backup = snapshot()
        after['backup'] = backup
        write_json(pending, {'before': state, 'after': after})
        # All rollbacks validate the CURRENT ledger; historical backups are never restored.
        phase('validating_schema' if args.action == 'rollback' else 'migrating')
        compose(target, 'run', '--rm', '--no-deps', 'app', 'python', '-m', 'src.deployment.vps_maintenance',
                'check' if args.action == 'rollback' else 'migrate')
        start(target)
        write_json(ROOT / 'state.json', after)
    except Exception:
        compose(target, 'stop')
        # Refuse recovery if the old image cannot read the current schema.
        compose(current, 'run', '--rm', '--no-deps', 'app', 'python', '-m', 'src.deployment.vps_maintenance', 'check')
        start(current)
        write_json(ROOT / 'state.json', state)
        pending.unlink(missing_ok=True)
        raise
    pending.unlink(missing_ok=True)
    return {'state': 'completed', 'image': target, 'backup': backup, 'engine': 'stopped'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['check', 'check-connections', 'install', 'status', 'update', 'rollback', 'backup', 'set-admin'])
    parser.add_argument('--image')
    parser.add_argument('--bundle', type=Path)
    parser.add_argument('--drain', action='store_true')
    parser.add_argument('--timeout', type=int, default=300)
    args = parser.parse_args()
    if os.geteuid() != 0:
        raise SystemExit('Run through sudo')
    if args.action in ('install', 'update'):
        validate_image(args.image)
    if args.action == 'check':
        print(json.dumps(preflight()))
        return
    ROOT.mkdir(parents=True, exist_ok=True, mode=0o700)
    if args.action == 'status':
        import fcntl
        recovery = None
        with (ROOT / 'deployment.lock').open('a') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                pass  # A live controller owns the marker; never clear it.
            else:
                try:
                    recover_maintenance()
                except Exception:
                    recovery = {'state': 'needs_attention'}
        result = {'deployment': read_json(ROOT / 'state.json'), 'last_job': read_json(ROOT / 'job.json')}
        if recovery:
            result['last_job'] = {**result['last_job'], **recovery}
        try:
            status = api()
            result['services'] = {k: status.get(k) for k in ('engine_online', 'mode', 'ready', 'trading_mode', 'release_version')}
            result['connection_checks'] = 'Inspect Operations for live feed and reconciliation evidence' if status.get('engine_online') else 'Not checked: engine is stopped'
        except Exception:
            result['services'] = {'available': False}
        print(json.dumps(result))
        return
    import fcntl
    with (ROOT / 'deployment.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        reconcile_update(restore=args.action in ('install', 'update', 'rollback', 'backup'))
        state = read_json(ROOT / 'state.json')
        if args.action in ('update', 'rollback', 'backup', 'check-connections', 'set-admin') and not state.get('image'):
            raise SystemExit('No completed installation found; finish install first')
        if args.action == 'set-admin':
            print(json.dumps(set_admin(args.bundle)))
            return
        if args.action == 'check-connections':
            output = compose(state['image'], 'exec', '-T', 'app', 'python', '-m', 'src.deployment.vps_checks')
            print(json.dumps(json.loads(output)))
            return
        write_json(ROOT / 'job.json', {'action': args.action, 'state': 'running', 'started_at': time.time()})
        maintenance = DATA / 'vps-maintenance.lock'
        if DATA.exists():
            maintenance.touch(mode=0o644)
        try:
            if args.action == 'install':
                result = install(args)
            elif args.action == 'backup':
                phase('draining' if args.drain else 'checking_engine')
                quiesce(args.drain, args.timeout)
                compose(state['image'], 'stop')
                try:
                    phase('backing_up')
                    result = {'state': 'completed', 'backup': snapshot()}
                finally:
                    start(state['image'])
            else:
                result = replace(args, state)
            write_json(ROOT / 'job.json', {'action': args.action, **result, 'finished_at': time.time()})
            print(json.dumps(result))
        except Exception as exc:
            write_json(ROOT / 'job.json', {'action': args.action, 'state': 'needs_attention',
                'reason': str(exc), 'finished_at': time.time()})
            raise SystemExit(str(exc)) from None
        finally:
            if not (ROOT / 'update.json').exists():
                maintenance.unlink(missing_ok=True)
            if args.bundle:
                (args.bundle / 'connections.json').unlink(missing_ok=True)


def entrypoint():
    try:
        main()
    finally:
        # Includes failures before the deployment lock or action handler is entered.
        if '--bundle' in os.sys.argv and os.sys.argv.index('--bundle') + 1 < len(os.sys.argv):
            bundle = Path(os.sys.argv[os.sys.argv.index('--bundle') + 1])
            if bundle.parent == Path('/tmp') and re.fullmatch(r'latencyscalp-[0-9a-f]{32}', bundle.name):
                shutil.rmtree(bundle, ignore_errors=True)


if __name__ == '__main__':
    entrypoint()
