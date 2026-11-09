"""Deployment controls from the dashboard."""
import asyncio
import json
import time
from unittest.mock import Mock

import pytest
from aiohttp.test_utils import TestClient, TestServer

from scripts.release_manifest import manifest
from scripts.smoke_dashboard_login import check
from src.dashboard import deployment as d, admin
from src.dashboard.preferences import Preferences
from src.dashboard.server import create_app
from tests.dashboard_session import admin_store, login, confirm, MemoryVault
from tests.dashboard.queries_helpers import reader


IMAGE = 'ghcr.io/example/bot/vps@sha256:' + 'a' * 64


class TestDashboardDeployment:
    """Deployment control tests use mocked SSH and never touch a remote machine."""

    @pytest.fixture
    def setup(self, tmp_path, monkeypatch):
        identity, known = tmp_path / 'identity', tmp_path / 'known'
        identity.write_text('PRIVATE')
        known.write_text('known host key')
        body = dict(host='example.test', user='ubuntu', identity=str(identity), known_hosts=str(known),
                    action='check', image=IMAGE, connections=[], venues='kalshi', drain=False)
        monkeypatch.setattr(d, 'fingerprints', lambda config: ['SHA256:verified'])
        release = tmp_path / 'releases.json'
        release.write_text(json.dumps(manifest(IMAGE, 'b' * 40)))
        monkeypatch.setenv('VPS_RELEASE_CATALOG', str(release))
        preferences = Preferences(tmp_path / 'settings.json')
        manager = d.Deployments(preferences)
        monkeypatch.setattr(d.threading, 'Thread', Mock())
        return manager, body

    def test_review_is_single_use_and_persists_queued_acknowledgement(self, setup):
        manager, body = setup
        reviewed = manager.review(body)
        job = manager.submit(reviewed['review_token'])
        assert job['state'] == 'queued'
        assert manager.jobs()[0]['id'] == job['id']
        with pytest.raises(ValueError, match='expired'):
            manager.submit(reviewed['review_token'])
        # Reload does not pretend the remote action failed or automatically replay it.
        restarted = d.Deployments(manager.preferences)
        assert restarted.jobs()[0]['state'] == 'unconfirmed'

    @pytest.mark.parametrize('change', ['settings', 'trust', 'expired'])
    def test_review_invalidates_changed_input(self, setup, change):
        manager, body = setup
        review = manager.review(body)
        token = review['review_token']
        if change == 'settings':
            manager.preferences.save({'MIN_EDGE_THRESHOLD': 0.06}, manager.preferences.revision())
        elif change == 'trust':
            from pathlib import Path
            Path(body['known_hosts']).write_text('replaced host key')
        else:
            manager.reviews[token] = (0, manager.reviews[token][1])
        with pytest.raises(ValueError):
            manager.submit(token)

    def test_mutation_needs_recent_matching_preflight_and_approved_digest(self, setup):
        manager, body = setup
        with pytest.raises(ValueError, match='server check'):
            manager.review({**body, 'action': 'install'})
        check = manager.submit(manager.review(body)['review_token'])
        check.update(state='completed', evidence={'architecture': 'x86_64'})
        manager.save(check)
        assert manager.review({**body, 'action': 'install'})['image'] == IMAGE
        with pytest.raises(ValueError):
            manager.review({**body, 'action': 'install', 'image': 'ghcr.io/example/bot:latest'})
        check['created_at'] = time.time() - 1801
        manager.save(check)
        with pytest.raises(ValueError, match='server check'):
            manager.review({**body, 'action': 'backup'})

    def test_parallel_mutations_blocked_but_status_allowed(self, setup):
        manager, body = setup
        manager.submit(manager.review(body)['review_token'])
        with pytest.raises(ValueError, match='already running'):
            manager.submit(manager.review(body)['review_token'])
        assert manager.submit(manager.review({**body, 'action': 'status'})['review_token'])['action'] == 'status'

    def test_raw_remote_logs_and_secrets_never_enter_evidence(self):
        output = 'SSH private-error\n' + json.dumps({
            'state': 'completed', 'secret': 'private-key', 'reason': 'Bearer private-token',
            'last_job': {'state': 'needs_attention', 'reason': 'secret'},
            'image': IMAGE, 'services': {'engine_online': False, 'mode': 'live', 'account': 'private'}})
        evidence = d.safe_evidence(output)
        assert evidence['services'] == {'engine_online': False, 'mode': 'live'}
        assert 'private' not in json.dumps(evidence)
        assert 'reason' not in json.dumps(evidence)

    def test_host_arguments_cannot_inject_commands(self, setup):
        _, body = setup
        for bad in ('-oProxyCommand=evil', 'example;touch /tmp/evil', 'a\nb'):
            with pytest.raises(ValueError):
                d.target({**body, 'host': bad})

    def test_catalog_rejects_mutable_or_unverified_images(self, tmp_path, monkeypatch):
        path = tmp_path / 'releases.json'
        monkeypatch.setenv('VPS_RELEASE_CATALOG', str(path))
        data = manifest(IMAGE, 'b' * 40)
        data['releases'][0]['startup_smoke'] = False
        path.write_text(json.dumps(data))
        with pytest.raises(ValueError):
            d.catalog()

    def test_failed_worker_is_unconfirmed_without_raw_error(self, setup, monkeypatch):
        manager, body = setup
        job = manager.submit(manager.review(body)['review_token'])
        monkeypatch.setattr(d.subprocess, 'Popen', Mock(side_effect=OSError('secret')))
        manager.run(job)
        saved = manager.jobs()[0]
        assert saved['state'] == 'unconfirmed'
        assert 'secret' not in json.dumps(saved)

    def test_successful_worker_retains_only_structured_facts(self, setup, monkeypatch):
        manager, body = setup
        job = manager.submit(manager.review(body)['review_token'])
        def process(argv, **kwargs):
            kwargs['stdout'].write(b'private SSH message\n{"architecture":"x86_64","private":"secret"}\n')
            return Mock(wait=Mock(return_value=0), poll=Mock(return_value=0))
        monkeypatch.setattr(d.subprocess, 'Popen', process)
        manager.run(job)
        saved = manager.jobs()[0]
        assert saved['state'] == 'completed'
        assert saved['evidence'] == {'architecture': 'x86_64'}
        assert 'secret' not in json.dumps(saved)

    @pytest.mark.asyncio
    async def test_deployment_requires_session_and_fresh_password(self, reader, tmp_path, monkeypatch):
        from src.dashboard.server import create_app
        monkeypatch.setattr(d.Deployments, 'submit', lambda self, token: {'state': 'queued'})
        app = create_app(reader, admin_store('test-password'), preferences=Preferences(tmp_path / 'settings.json'),
                         control_url='http://127.0.0.1:1', interval=60)
        async with TestClient(TestServer(app)) as client:
            assert (await client.get('/api/deployment')).status == 401
            await login(client, 'test-password')
            assert (await client.get('/api/deployment')).status == 200
            assert (await client.post('/api/deployment/jobs', json={})).status == 428
            await confirm(client, 'test-password')
            assert (await client.post('/api/deployment/jobs', json={})).status == 202


class TestVpsPasswordSmoke:
    @pytest.mark.asyncio
    async def test_password_smoke_initial_setup_and_new_session(self, reader, tmp_path, monkeypatch):
        store = admin.AdminStore(MemoryVault())
        monkeypatch.setattr(admin, 'AdminStore', lambda: store)
        credentials = {'username': 'smoke-admin', 'password': 'disposable smoke password'}
        for initialize in (True, False):
            app = create_app(reader, store, preferences=Preferences(tmp_path / 'settings.json'),
                             control_url='http://127.0.0.1:1', interval=60)
            async with TestServer(app) as server:
                await asyncio.to_thread(check, credentials, initialize=initialize,
                                        base_url=str(server.make_url('')).rstrip('/'))
        with pytest.raises(RuntimeError, match='existing administrator'):
            check(credentials, initialize=True)
