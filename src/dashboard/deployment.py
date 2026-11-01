"""Authenticated SSH deployment jobs. Browser lifetime never owns a remote job.

Only structured, allowlisted evidence is retained; SSH and Docker output can
contain credentials and is deliberately never forwarded to the browser.
"""
import asyncio
from contextlib import contextmanager
import hashlib
import json
import os
import re
from pathlib import Path
import secrets
import shlex
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import uuid

from aiohttp import web
from scripts.vps import ROOT, export_connections, ssh_base
from scripts.vps_host import validate_image
from types import SimpleNamespace

ACTIONS = {'check', 'status', 'check-connections', 'install', 'update', 'backup', 'rollback'}
MUTATIONS = {'install', 'update', 'backup', 'rollback'}


def catalog():
    """Locally approved release manifest, never a browser-supplied URL."""
    path = Path(os.getenv('VPS_RELEASE_CATALOG', str(ROOT / 'data/releases.json')))
    if not path.exists():
        return []
    if path.stat().st_size > 1024 * 1024:
        raise ValueError('Release catalog is too large')
    data = json.loads(path.read_text(encoding='utf-8'))
    if not isinstance(data, dict) or data.get('schema') != 1:
        raise ValueError('Unsupported release catalog')
    rows = data['releases']
    if not isinstance(rows, list) or len(rows) > 100:
        raise ValueError('Invalid release catalog')
    result = []
    for row in rows:
        if not isinstance(row, dict) or any(not isinstance(row.get(k), str) or len(row[k]) > 2048
                                           for k in ('image', 'version', 'commit', 'published_at', 'migration_policy')):
            raise ValueError('Invalid release metadata')
        if not re.fullmatch(r'[a-f0-9]{40}', row['commit']):
            raise ValueError('Release commit must be a full SHA')
        validate_image(row['image'])
        if (row.get('startup_smoke') is not True or row.get('engine_autostart') is not False
                or row.get('platform') != 'linux/amd64'):
            raise ValueError('Release has no stopped-engine startup evidence')
        result.append({k: row[k] for k in ('version', 'image', 'commit', 'published_at', 'migration_policy')})
    return result


def target(body):
    result = {k: str(body.get(k, '')).strip() for k in ('host', 'user', 'identity', 'known_hosts')}
    args = SimpleNamespace(**{**result, 'identity': Path(result['identity']), 'known_hosts': Path(result['known_hosts'])})
    ssh_base(args)  # Validate host and user before invoking any SSH tooling.
    for key in ('identity', 'known_hosts'):
        path = Path(result[key]).expanduser()
        if not path.is_absolute() or not path.is_file():
            raise ValueError('SSH identity and known_hosts must be existing absolute paths on the dashboard host')
        result[key] = str(path.resolve())
    return result


def fingerprints(config):
    found = subprocess.run(['ssh-keygen', '-F', config['host'], '-f', config['known_hosts']],
                           capture_output=True, timeout=10, check=False)
    if found.returncode or not found.stdout:
        raise ValueError('Host is not in known_hosts. Verify its fingerprint out of band and add it first.')
    with tempfile.NamedTemporaryFile(delete=False) as handle:
        handle.write(found.stdout)
        name = handle.name
    try:
        result = subprocess.run(['ssh-keygen', '-l', '-E', 'sha256', '-f', name],
                                capture_output=True, timeout=10, check=True)
        # Only the fingerprint, never host comments or file content.
        return [line.split()[1] for line in result.stdout.decode().splitlines()
                if len(line.split()) >= 2 and line.split()[1].startswith('SHA256:')]
    finally:
        Path(name).unlink(missing_ok=True)


def safe_evidence(output):
    """Keep only constrained facts, even if a remote host returns hostile text."""
    allowed = {'engine_online', 'available', 'ready', 'lock_held', 'clock_synchronized', 'docker_installed'}
    texts = {'state', 'engine', 'mode', 'trading_mode', 'action'}
    containers = {'deployment', 'last_job', 'services', 'process'}
    def clean(value):
        if not isinstance(value, dict):
            return {}
        out = {}
        for key, item in value.items():
            if key in allowed and isinstance(item, bool):
                out[key] = item
            elif key in texts and isinstance(item, str) and item in {
                'completed', 'installed', 'already_installed', 'recovered', 'unchanged', 'stopped', 'running',
                'needs_attention', 'checking', 'draining', 'backing_up', 'migrating',
                'deploying', 'verifying', 'validating_schema', 'shadow', 'live', 'demo', *ACTIONS
            }:
                out[key] = item
            elif key in ('image', 'previous_image') and isinstance(item, str):
                try:
                    validate_image(item)
                    out[key] = item
                except ValueError:
                    pass
            elif key in containers:
                out[key] = clean(item)
            elif key in ('started_at', 'finished_at', 'updated_at') and isinstance(item, (int, float)):
                out[key] = item
            elif key == 'backup' and isinstance(item, str) and re.fullmatch(r'(?:/var/backups/latencyscalp/)?[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8}\.tar\.gz', item):
                out[key] = item.rsplit('/', 1)[-1]
            elif key == 'os' and item == 'Ubuntu 24.04':
                out[key] = item
            elif key == 'architecture' and item in ('x86_64', 'aarch64'):
                out[key] = item
            elif key == 'checks' and isinstance(item, list):
                from .preferences import CONNECTIONS
                out[key] = [{'connection': row['connection'], 'state': row['state']} for row in item
                            if isinstance(row, dict) and row.get('connection') in CONNECTIONS
                            and row.get('state') in ('missing', 'passed', 'blocked', 'unknown')]
        return out
    for line in reversed(output.splitlines()):
        try:
            return clean(json.loads(line))
        except (ValueError, TypeError):
            continue
    return {}


class Deployments:
    def __init__(self, preferences):
        self.preferences = preferences
        self.path = preferences.path.parent / 'deployment-jobs.db'
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.reviews = {}
        with self.db() as db:
            db.execute('CREATE TABLE IF NOT EXISTS jobs (id TEXT PRIMARY KEY, data TEXT NOT NULL)')
            # Never replay an uncertain mutation after a dashboard process restart.
            for ident, raw in db.execute('SELECT id, data FROM jobs').fetchall():
                job = json.loads(raw)
                if job['state'] in ('queued', 'running'):
                    job.update(state='unconfirmed', message='Dashboard restarted. Check remote status before retrying.')
                    db.execute('UPDATE jobs SET data=? WHERE id=?', (json.dumps(job), ident))

    @contextmanager
    def db(self):
        connection = sqlite3.connect(self.path, timeout=10)
        try:
            with connection:
                yield connection
        finally:
            connection.close()

    def save(self, job):
        with self.db() as db:
            db.execute('INSERT OR REPLACE INTO jobs VALUES (?, ?)', (job['id'], json.dumps(job)))

    def jobs(self):
        with self.db() as db:
            return [json.loads(row[0]) for row in db.execute('SELECT data FROM jobs ORDER BY rowid DESC LIMIT 100')]

    def review(self, body):
        config = target(body)
        action = body.get('action')
        if action not in ACTIONS:
            raise ValueError('Unknown deployment action')
        image = body.get('image', '')
        if action in ('install', 'update'):
            validate_image(image)
            if image not in {row['image'] for row in catalog()}:
                raise ValueError('Select a release from the locally approved catalog')
        connections = body.get('connections', []) if action == 'install' else []
        available = self.preferences.public()['credentials']
        if not isinstance(connections, list) or any(not available.get(name) for name in connections):
            raise ValueError('Select only saved connections')
        connections = list(dict.fromkeys(connections))
        venues = body.get('venues', 'kalshi')
        if venues not in ('kalshi', 'polymarket', 'kalshi,polymarket'):
            raise ValueError('Invalid venues')
        keys = fingerprints(config)
        if not keys:
            raise ValueError('No usable SSH host fingerprint found')
        revision = self.preferences.revision()
        digest = hashlib.sha256(Path(config['known_hosts']).read_bytes()).hexdigest()
        reviewed = dict(target=config, action=action, image=image, connections=connections,
                        venues=venues, drain=body.get('drain') is True, revision=revision,
                        fingerprints=keys, known_hosts_digest=digest)
        # Mutations require a successful preflight for this exact target in this session history.
        if action in MUTATIONS and not any(
            j['action'] == 'check' and j['state'] == 'completed' and j['target'] == config
            and j['known_hosts_digest'] == digest and time.time() - j['created_at'] < 1800 for j in self.jobs()
        ):
            raise ValueError('Run a successful server check for this target within 30 minutes first')
        if action in ('install', 'update'):
            check = next(j for j in self.jobs() if j['action'] == 'check' and j['state'] == 'completed' and j['target'] == config)
            if check['evidence'].get('architecture') != 'x86_64':
                raise ValueError('Approved images require an x86_64 VPS')
        token = secrets.token_urlsafe(32)
        with self.lock:
            self.reviews = {k: v for k, v in self.reviews.items() if v[0] > time.time()}
            self.reviews[token] = (time.time() + 300, reviewed)
        return {'review_token': token, **reviewed,
                'effect': ('Installation starts services in Shadow with the engine stopped.' if action == 'install' else
                           'Maintenance does not automatically restart the trading engine.' if action in MUTATIONS else
                           'Checks remote status and reconciles abandoned maintenance when safe; no engine start requested.' if action == 'status' else
                           'Read-only remote check; no engine start requested.'),
                'exposure': 'Remote exposure is not measured here. Without controlled shutdown, an active or uncertain engine blocks maintenance.',
                'access': shlex.join(['ssh', '-N', '-o', 'StrictHostKeyChecking=yes', '-o',
                                     'UserKnownHostsFile=' + config['known_hosts'], '-i', config['identity'],
                                     '-L', '127.0.0.1:18080:127.0.0.1:8080', config['user'] + '@' + config['host']])}

    def submit(self, token):
        with self.lock:
            entry = self.reviews.pop(token, None)
            if not entry or entry[0] < time.time():
                raise ValueError('Review expired; review the deployment again')
            config = entry[1]
            if self.preferences.revision() != config['revision']:
                raise ValueError('Saved configuration changed; review again')
            if hashlib.sha256(Path(config['target']['known_hosts']).read_bytes()).hexdigest() != config['known_hosts_digest']:
                raise ValueError('SSH trust file changed; review again')
            if config['action'] in ('install', 'update') and config['image'] not in {r['image'] for r in catalog()}:
                raise ValueError('Release approval changed; review again')
            if any(j['target']['host'] == config['target']['host'] and j['state'] in ('queued', 'running')
                   for j in self.jobs()) and config['action'] != 'status':
                raise ValueError('A job is already running for this host')
            job = {'id': uuid.uuid4().hex, **config, 'state': 'queued', 'created_at': time.time(),
                   'message': 'Request accepted; remote action has not completed.', 'evidence': {}}
            self.save(job)
            threading.Thread(target=self.run, args=(job,), daemon=True).start()
            return job

    def run(self, job):
        job = dict(job)
        try:
            job.update(state='running', message='SSH job running. Closing this page does not stop it.')
            self.save(job)
            with tempfile.TemporaryDirectory(prefix='latencyscalp-deploy-') as folder:
                if hashlib.sha256(Path(job['target']['known_hosts']).read_bytes()).hexdigest() != job['known_hosts_digest']:
                    raise ValueError('SSH trust changed before execution')
                argv = [sys.executable, str(ROOT / 'scripts/vps.py'), job['action']]
                for key, value in job['target'].items():
                    argv += ['--' + key.replace('_', '-'), value]
                if job['action'] in ('install', 'update'):
                    argv += ['--image', job['image']]
                if job['drain']:
                    argv.append('--drain')
                if job['action'] == 'install':
                    payload = Path(folder) / 'connections.json'
                    export_connections(job['connections'], payload, store=self.preferences, venues=job['venues'])
                    if self.preferences.revision() != job['revision']:
                        raise ValueError('Configuration changed during export')
                    argv += ['--credentials', str(payload)]
                # Never persist raw output. Temporary output bounds memory use for image pulls.
                with tempfile.TemporaryFile() as output:
                    process = subprocess.Popen(argv, stdout=output, stderr=subprocess.DEVNULL)
                    deadline = time.monotonic() + 3600
                    try:
                        while True:
                            try:
                                code = process.wait(timeout=15)
                                break
                            except subprocess.TimeoutExpired:
                                if time.monotonic() >= deadline:
                                    raise
                                if job['action'] in MUTATIONS:
                                    status_argv = [sys.executable, str(ROOT / 'scripts/vps.py'), 'status']
                                    for key, value in job['target'].items():
                                        status_argv += ['--' + key.replace('_', '-'), value]
                                    try:
                                        status = subprocess.run(status_argv, capture_output=True, timeout=25, check=False)
                                        evidence = safe_evidence(status.stdout.decode('utf-8', errors='replace'))
                                        if status.returncode == 0 and evidence:
                                            job['evidence'] = evidence
                                            job['message'] = 'Remote phase observed; final completion is still pending.'
                                            self.save(job)
                                    except subprocess.SubprocessError:
                                        pass
                    finally:
                        if process.poll() is None:
                            process.kill()  # Remote systemd job continues; result remains unconfirmed.
                            process.wait()
                    output.seek(0, 2)
                    output.seek(max(0, output.tell() - 65536))
                    job['evidence'] = safe_evidence(output.read().decode('utf-8', errors='replace'))
                job.update(state='completed' if code == 0 else 'unconfirmed',
                           message='Remote command completed.' if code == 0 else
                           'Remote completion unconfirmed. Check SSH access, sudo permission and remote status before retrying.',
                           finished_at=time.time())
        except Exception:
            job.update(state='unconfirmed', finished_at=time.time(),
                       message='Job could not confirm completion. Check remote status before retrying; no automatic retry.')
        self.save(job)


def register_deployment(app, preferences):
    instance = []

    def manager():
        if not instance:
            instance.append(Deployments(preferences))
        return instance[0]

    async def listing(request):
        try:
            releases = await asyncio.to_thread(catalog)
            error = ''
        except (ValueError, KeyError, TypeError, OSError):
            releases, error = [], 'Release catalog is invalid; install a verified release manifest.'
        store = manager()
        return web.json_response({'jobs': await asyncio.to_thread(store.jobs), 'releases': releases,
                                  'catalog_error': error, 'ssh_available': bool(shutil.which('ssh') and shutil.which('ssh-keygen')),
                                  'connections': preferences.public()['credentials']})

    async def post(request):
        try:
            body = await request.json()
            if not isinstance(body, dict):
                raise ValueError('Expected an object')
            store = manager()
            value = await asyncio.to_thread(store.review, body) if request.path.endswith('/review') else await asyncio.to_thread(store.submit, body.get('review_token', ''))
            return web.json_response(value, status=200 if request.path.endswith('/review') else 202)
        except (ValueError, TypeError, KeyError, OSError, subprocess.SubprocessError):
            # Do not expose exceptions containing SSH paths, command arguments or credentials.
            raise web.HTTPBadRequest(text='Deployment rejected. Check saved connections, approved release, SSH files and recent server check; then review again.')

    app.router.add_get('/api/deployment', listing)
    app.router.add_post('/api/deployment/review', post)
    app.router.add_post('/api/deployment/jobs', post)
