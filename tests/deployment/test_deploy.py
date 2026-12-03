"""Hosted install files: the compose file, the installer, the Vultr script and the README buttons."""
import re
import subprocess
from pathlib import Path

import pytest

from src.dashboard import hosting

ROOT = Path(__file__).resolve().parents[2]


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


def test_the_readme_links_supported_installers_and_discloses_affiliates():
    readme = (ROOT / 'README.md').read_text(encoding='utf-8')
    assert ('https://www.hostinger.com/docker-hosting?compose_url='
            'https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/docker-compose.yml') in readme
    assert '](#vultr-chicago)' in readme and 'Affiliate disclosure' in readme
    for extension in ('cmd', 'command', 'desktop'):
        launcher = f'deploy/vultr/Deploy-LatencyScalp.{extension}'
        assert f']({launcher})' in readme
        assert (ROOT / launcher).is_file()
    for platform in ('windows', 'macos', 'linux'):
        assert (f'[hosting-{platform}]: https://github.com/adi99/LatencyScalp/releases/download/'
                f'hosting-launchers/LatencyScalp-hosting-{platform}') in readme
    assert '](docs/VPS.md#hostingcom)' in readme
    guide = (ROOT / 'docs' / 'VPS.md').read_text(encoding='utf-8')
    assert ('curl -fsSL https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/install.sh | sudo bash'
            in guide)


@pytest.mark.parametrize('name', ['deploy/docker-compose.yml', 'compose.vps.yml', 'compose.production.yml', 'docker-compose.yml'])
def test_tmpfs_options_are_never_split_at_their_commas(name):
    # In an unquoted YAML flow list, "/tmp:size=64m,noexec,nosuid" becomes three entries and
    # Docker refuses to create the container ("invalid mount path: 'noexec'").
    text = (ROOT / name).read_text(encoding='utf-8')
    for entries in re.findall(r'^\s*tmpfs:\s*\[(.*)\]\s*$', text, re.M):
        assert entries.strip().startswith('"') and entries.strip().endswith('"'), (name, entries)
    assert 'tmpfs' in text
