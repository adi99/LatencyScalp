"""One-click hosted installs: public hostname, HTTPS proxy trust, first-run setup and the install files."""
import json
import re
import subprocess
from pathlib import Path

import pytest
from aiohttp.test_utils import TestClient, TestServer

from src.dashboard import hosted, hosting
from src.dashboard.server import SESSION_KEY_HEADER, create_app
from tests.dashboard.queries_helpers import ledger, reader  # noqa: F401 (fixtures)
from tests.dashboard_session import MemoryVault

ROOT = Path(__file__).resolve().parents[1]
HOST = '203-0-113-7.sslip.io'
PASSWORD = 'a long hosted password'


class Store:
    """An in-memory admin store that starts without an account."""

    def __init__(self):
        from src.dashboard.admin import AdminStore
        self.inner = AdminStore(MemoryVault())

    def load(self):
        return self.inner.load()

    def save(self, account):
        self.inner.save(account)


@pytest.fixture
def hosted_env(monkeypatch, tmp_path):
    monkeypatch.setenv('DASHBOARD_HOSTED', '1')
    monkeypatch.setenv('DASHBOARD_ALLOWED_HOSTS', HOST)
    monkeypatch.delenv('DASHBOARD_SETUP_CODE', raising=False)
    return tmp_path


# --- Hosting helpers ---------------------------------------------------------


def test_only_localhost_is_allowed_unless_hosted(monkeypatch):
    monkeypatch.delenv('DASHBOARD_HOSTED', raising=False)
    monkeypatch.setenv('DASHBOARD_ALLOWED_HOSTS', HOST)
    assert hosting.host_allowed('127.0.0.1:8080') and hosting.host_allowed('localhost')
    assert not hosting.host_allowed(HOST)  # the list is ignored outside hosted mode
    monkeypatch.setenv('DASHBOARD_HOSTED', '1')
    assert hosting.host_allowed(HOST) and hosting.host_allowed(HOST.upper() + ':443')
    assert not hosting.host_allowed('evil.example')


def test_setup_codes_are_random_private_and_forgiving_about_format(hosted_env):
    code = hosting.ensure_setup_code(hosted_env)
    assert re.fullmatch(r'([A-HJ-NP-Z2-9]{4}-){3}[A-HJ-NP-Z2-9]{4}', code)
    assert hosting.ensure_setup_code(hosted_env) == code  # stable until used
    assert hosting.setup_code_matches(hosted_env, code.lower().replace('-', ' '))
    assert not hosting.setup_code_matches(hosted_env, 'AAAA-AAAA-AAAA-AAAA')
    assert not hosting.setup_code_matches(hosted_env, None)
    hosting.clear_setup_code(hosted_env)
    assert hosting.setup_code(hosted_env) is None and not hosting.setup_code_matches(hosted_env, code)


def test_an_owner_supplied_code_wins_and_short_codes_never_match(hosted_env, monkeypatch):
    monkeypatch.setenv('DASHBOARD_SETUP_CODE', 'WXYZ-2345-WXYZ-2345')
    assert hosting.ensure_setup_code(hosted_env) == 'WXYZ-2345-WXYZ-2345'
    monkeypatch.setenv('DASHBOARD_SETUP_CODE', 'abc')
    assert not hosting.setup_code_matches(hosted_env, 'abc')


def test_the_public_hostname_is_the_owners_domain_or_the_ip_on_sslip(monkeypatch):
    monkeypatch.setenv('PUBLIC_HOSTNAME', 'Bot.Example.com.')
    assert hosted.public_hostname() == 'bot.example.com'
    monkeypatch.setenv('PUBLIC_HOSTNAME', 'not a host')
    with pytest.raises(SystemExit):
        hosted.public_hostname()
    monkeypatch.delenv('PUBLIC_HOSTNAME')
    monkeypatch.delenv('PUBLIC_IP', raising=False)
    assert hosted.public_hostname(fetch=lambda url: '203.0.113.7\n') is None  # documentation range is not global
    assert hosted.public_hostname(fetch=lambda url: '8.8.4.4') == '8-8-4-4.sslip.io'
    answers = iter([OSError('down'), '1.1.1.1'])

    def flaky(url):
        answer = next(answers)
        if isinstance(answer, Exception):
            raise answer
        return answer
    assert hosted.public_hostname(fetch=flaky) == '1-1-1-1.sslip.io'
    monkeypatch.setenv('PUBLIC_IP', '9.9.9.9')
    assert hosted.public_hostname(fetch=lambda url: 1 / 0) == '9-9-9-9.sslip.io'


# --- Server ---------------------------------------------------------------


def _app(reader, root, store=None):
    return create_app(reader, store or Store(), root=root)


async def _setup(client, code, username='owner', password=PASSWORD, **headers):
    return await client.post('/api/session/setup', json={'code': code, 'username': username, 'password': password},
                             headers={'Host': HOST, 'X-Forwarded-Proto': 'https', 'Origin': f'https://{HOST}', **headers})


@pytest.mark.asyncio
async def test_the_first_admin_is_created_once_with_the_setup_code(reader, hosted_env):
    code = hosting.ensure_setup_code(hosted_env)
    async with TestClient(TestServer(_app(reader, hosted_env))) as client:
        status = await client.get('/api/session/setup', headers={'Host': HOST})
        assert (await status.json()) == {'setup_required': True}
        assert (await _setup(client, 'WRON-GCOD-EWRO-NGCO')).status == 403
        weak = await _setup(client, code, password='short')
        assert weak.status == 400 and 'at least 12' in await weak.text()
        created = await _setup(client, code)
        assert created.status == 200
        body = await created.json()
        assert body['authenticated'] and body['username'] == 'owner'
        cookie = created.headers['Set-Cookie']
        assert 'Secure' in cookie and 'HttpOnly' in cookie and 'SameSite=Strict' in cookie
        # The session works through the proxy, and the code is gone for good.
        # A Secure cookie is not sent back over this plain-HTTP test client; the browser sends it over HTTPS.
        session = re.search(r'monitor_session=([^;]+)', cookie).group(1)
        snapshot = await client.get('/api/snapshot', headers={'Host': HOST, SESSION_KEY_HEADER: body['key'],
                                                              'Cookie': f'monitor_session={session}'})
        assert snapshot.status == 200
        assert (await (await client.get('/api/session/setup', headers={'Host': HOST})).json()) == {'setup_required': False}
        assert (await _setup(client, code)).status == 409
    assert not hosting.setup_code_path(hosted_env).exists()


@pytest.mark.asyncio
async def test_hosted_mode_rejects_other_hosts_and_cross_site_origins(reader, hosted_env):
    async with TestClient(TestServer(_app(reader, hosted_env))) as client:
        assert (await client.get('/', headers={'Host': 'evil.example'})).status == 403
        assert (await client.get('/api/session/setup', headers={'Host': HOST})).status == 200
        # Behind the proxy the browser's origin is https; a plain-http or foreign origin is refused.
        assert (await _setup(client, 'X', Origin='https://evil.example')).status == 403
        assert (await _setup(client, 'X', **{'X-Forwarded-Proto': 'http'})).status == 403


@pytest.mark.asyncio
async def test_local_installs_have_no_browser_setup(reader, tmp_path, monkeypatch):
    monkeypatch.delenv('DASHBOARD_HOSTED', raising=False)
    async with TestClient(TestServer(_app(reader, tmp_path))) as client:
        assert (await client.get('/api/session/setup')).status == 404
        assert (await client.post('/api/session/setup', json={})).status == 404
        assert (await client.get('/', headers={'Host': HOST})).status == 403


# --- Install files ----------------------------------------------------------


def _service(text, name):
    """The indented block of one compose service (no YAML library is a dependency)."""
    match = re.search(rf'^  {name}:\n((?:    .*\n|\n)+)', text, re.M)
    assert match, name
    return match.group(1)


def test_the_compose_file_publishes_only_the_https_proxy():
    text = (ROOT / 'deploy' / 'docker-compose.yml').read_text(encoding='utf-8')
    assert chr(13) not in text and chr(9) not in text
    app, proxy = _service(text, 'app'), _service(text, 'proxy')
    assert 'image: ghcr.io/adi99/latencyscalp/vps:${LATENCYSCALP_VERSION:-stable}' in app
    assert 'command: [python, -m, src.dashboard.hosted]' in app
    assert 'ports:' not in app and 'expose: ["8080"]' in app
    assert 'ports: ["80:80", "443:443"]' in proxy and 'condition: service_healthy' in proxy
    for line in ('read_only: true', 'cap_drop: [ALL]', 'user: "10001:10001"', 'OPERATING_MODE: shadow',
                 'DASHBOARD_START_PAUSED: "true"', 'CONTROL_PLANE_HOST: 127.0.0.1', 'SECRET_PROVIDER: file',
                 'DASHBOARD_CREDENTIAL_DIR: /app/data/credentials', '- app-data:/app/data'):
        assert line in app, line
    assert '/shared/hostname' in proxy and '--to app:8080' in proxy
    volumes = text[text.index('\nvolumes:\n'):]
    assert all(f'  {name}: {{}}' in volumes for name in ('app-data', 'app-logs', 'hosted', 'caddy-data', 'caddy-config'))


def _bash(*args, script=None):
    """Run bash, or skip where no usable bash exists (CI checks on Linux)."""
    # Bytes, so Windows does not turn the script's newlines into CRLF on the way in.
    raw = subprocess.run(['bash', *args], cwd=ROOT, capture_output=True,
                         input=script.encode() if script is not None else None)
    result = subprocess.CompletedProcess(raw.args, raw.returncode, raw.stdout.decode(errors='replace'),
                                         raw.stderr.decode(errors='replace'))
    if result.returncode == 127 or 'wsl' in result.stderr.lower() or '\x00' in result.stderr:
        pytest.skip('No usable bash here; CI checks the scripts on Linux')
    return result


def test_the_installer_is_valid_bash_that_is_safe_to_pipe():
    text = (ROOT / 'deploy' / 'install.sh').read_text(encoding='utf-8')
    assert chr(13) not in text and text.startswith('#!/bin/bash' + chr(10))
    assert 'set -euo pipefail' in text
    # Piped into bash, nothing runs until the whole script has been read.
    assert text.rstrip().endswith('main "$@"')
    assert 'raw.githubusercontent.com/${REPOSITORY}/${BRANCH}/deploy/docker-compose.yml' in text
    for line in ('ufw allow 443/tcp', 'firewall-cmd --permanent --add-service=https', 'umask 077', '/etc/issue',
                 'https://download.docker.com/linux/centos/docker-ce.repo', 'docker-compose-plugin',
                 'if [ ! -f .env ]', 'x86_64'):
        assert line in text, line
    syntax = _bash('-n', 'deploy/install.sh')
    assert syntax.returncode == 0, syntax.stderr


def test_the_installer_only_accepts_public_addresses_and_makes_valid_codes():
    functions = (ROOT / 'deploy' / 'install.sh').read_text(encoding='utf-8').rstrip()
    functions = functions[:functions.rindex('main "$@"')]
    probe = functions + '''
for ip in 8.8.4.4 1.1.1.1 203.0.113.7 10.0.0.1 172.20.1.1 192.168.1.1 127.0.0.1 169.254.169.254 100.64.0.1 198.18.0.1 224.0.0.1 256.1.1.1 1.2.3 "" 09.1.1.1; do
  if is_public_ipv4 "$ip"; then echo "public $ip"; else echo "private $ip"; fi
done
new_setup_code
'''
    result = _bash('-s', script=probe)
    assert result.returncode == 0, result.stderr
    lines = result.stdout.splitlines()
    assert [line.split()[1] for line in lines if line.startswith('public ')] == ['8.8.4.4', '1.1.1.1', '09.1.1.1']
    assert re.fullmatch(r'([A-HJ-NP-Z2-9]{4}-){3}[A-HJ-NP-Z2-9]{4}', lines[-1])
    assert set(lines[-1].replace('-', '')) <= set(hosting.CODE_ALPHABET)


def test_the_vultr_startup_script_hands_over_to_the_shared_installer():
    text = (ROOT / 'deploy' / 'vultr' / 'startup.sh').read_text(encoding='utf-8')
    assert chr(13) not in text and text.startswith('#!/bin/bash' + chr(10))
    assert 'set -euo pipefail' in text
    assert 'raw.githubusercontent.com/${LATENCYSCALP_REPOSITORY}/${LATENCYSCALP_BRANCH}/deploy/install.sh' in text
    assert '169.254.169.254' in text and 'export PUBLIC_IP' in text
    syntax = _bash('-n', 'deploy/vultr/startup.sh')
    assert syntax.returncode == 0, syntax.stderr


def test_the_readme_buttons_preload_the_compose_file_and_disclose_affiliates():
    readme = (ROOT / 'README.md').read_text(encoding='utf-8')
    assert ('https://www.hostinger.com/docker-hosting?compose_url='
            'https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/docker-compose.yml') in readme
    assert 'Deploy on Vultr' in readme and 'Affiliate disclosure' in readme
    assert 'Deploy on Liquid Web' in readme and 'Deploy on hosting.com' in readme
    assert ('curl -fsSL https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/install.sh | sudo bash'
            in readme)
