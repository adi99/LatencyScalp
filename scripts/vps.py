"""SSH deployment client. Strict known-host verification; no shell interpolation of secrets."""
import argparse
import io
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tarfile
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.vps_host import validate_image


def ssh_base(args):
    if not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9.-]*', args.host or ''):
        raise ValueError('Use a DNS hostname or IPv4 address')
    if not re.fullmatch(r'[a-z_][a-z0-9_-]*', args.user):
        raise ValueError('Invalid SSH username')
    return ['ssh', '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes',
            '-o', 'IdentitiesOnly=yes', '-o', 'ConnectTimeout=15',
            '-o', 'UserKnownHostsFile="' + args.known_hosts.resolve().as_posix().replace('"', '\\"') + '"',
            '-i', str(args.identity.resolve()), args.user + '@' + args.host]


def export_connections(names, output, *, store=None, venues=None):
    from dotenv import load_dotenv
    load_dotenv(ROOT / '.env')
    from src.dashboard.preferences import Preferences, CONNECTIONS, KEY_FILE_FIELDS, SETTING_CONNECTION_FIELDS, OPTIONAL_CONNECTION_FIELDS
    store = store or Preferences()
    saved = store.read()
    payload = {'settings': {**saved['values'], 'SECRET_PROVIDER': 'file'}, 'connections': {}}
    if venues is not None:
        payload['settings']['TRADING_VENUES'] = venues
    for name in names:
        if name not in CONNECTIONS:
            raise ValueError('Unknown connection: ' + name)
        values = store.credential(name)
        if not values:
            raise ValueError('Connection has no saved credentials: ' + name)
        values = dict(values)
        for field in [*CONNECTIONS[name], *OPTIONAL_CONNECTION_FIELDS.get(name, [])]:
            if field in SETTING_CONNECTION_FIELDS:
                values[field] = str(saved['values'].get(field, os.getenv(field, '')))
        item = {'values': values}
        for field in KEY_FILE_FIELDS & values.keys():
            item['private_key_pem'] = Path(values.pop(field)).read_text()
        payload['connections'][name] = item
    fd = os.open(output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w', encoding='utf-8') as handle:
        json.dump(payload, handle)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['check', 'check-connections', 'install', 'status', 'update', 'rollback', 'backup', 'fetch-backup', 'set-admin', 'tunnel', 'export-connections'])
    parser.add_argument('--host')
    parser.add_argument('--user', default='root')
    parser.add_argument('--identity', type=Path)
    parser.add_argument('--known-hosts', type=Path)
    parser.add_argument('--image')
    parser.add_argument('--credentials', type=Path, help='Explicit initial-import JSON; transferred over SSH')
    parser.add_argument('--connections', help='Comma-separated saved connections to export')
    parser.add_argument('--output', type=Path)
    parser.add_argument('--backup-name', help='Exact archive basename returned by backup')
    parser.add_argument('--drain', action='store_true')
    parser.add_argument('--timeout', type=int, default=300)
    args = parser.parse_args()
    if args.action == 'export-connections':
        if not args.connections or not args.output:
            parser.error('Export requires --connections and --output')
        export_connections(args.connections.split(','), args.output)
        print('Credential export created. Keep it private; delete it after verified import.')
        return
    if not args.identity or not args.known_hosts:
        parser.error('Supply --identity and --known-hosts; verify the server fingerprint out of band first')
    base = ssh_base(args)
    if args.action == 'fetch-backup':
        if not args.output or not re.fullmatch(r'[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8}\.tar\.gz', args.backup_name or ''):
            parser.error('Supply --output and the exact --backup-name returned by backup')
        fd = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(fd, 'wb') as output:
                subprocess.run(base + [shlex.join(['sudo', '-n', 'cat', '/var/backups/latencyscalp/' + args.backup_name])],
                               stdout=output, check=True)
            with tarfile.open(args.output) as archive:
                if 'snapshot/data' not in archive.getnames():
                    raise ValueError('Downloaded backup is incomplete')
        except BaseException:
            args.output.unlink(missing_ok=True)
            raise
        print('Protected backup downloaded. It contains credentials; store it securely.')
        return
    if args.action == 'tunnel':
        # Use 18080 locally to avoid colliding with the desktop dashboard.
        subprocess.run(base[:-1] + ['-o', 'ExitOnForwardFailure=yes', '-N', '-L', '127.0.0.1:18080:127.0.0.1:8080', base[-1]], check=True)
        return
    if args.action in ('install', 'update'):
        validate_image(args.image)
    if args.credentials and args.action != 'install':
        parser.error('--credentials is only for initial install; rotate through Connections afterwards')
    admin = None
    if args.action == 'set-admin':
        # Hashed here: only the scrypt hash travels to the server.
        from src.dashboard.admin import prompt_account
        admin = json.loads(prompt_account().to_json())
    stage = '/tmp/latencyscalp-' + uuid.uuid4().hex
    payload = io.BytesIO()
    with tarfile.open(fileobj=payload, mode='w') as tar:
        for source, name in [(ROOT / 'scripts/vps_host.py', 'vps_host.py'), (ROOT / 'compose.vps.yml', 'compose.vps.yml')]:
            tar.add(source, arcname=name)
        if args.credentials:
            tar.add(args.credentials, arcname='connections.json')
        if admin is not None:
            data = json.dumps(admin).encode()
            member = tarfile.TarInfo('admin.json')
            member.size, member.mode = len(data), 0o600
            tar.addfile(member, io.BytesIO(data))
    # Random private directory, fixed local archive members, no remote secret arguments.
    upload = 'umask 077; mkdir ' + shlex.quote(stage) + ' && tar -xf - -C ' + shlex.quote(stage)
    cleanup = 'import shutil; shutil.rmtree(' + repr(stage) + ', ignore_errors=True)'
    cleanup_command = shlex.join(['python3', '-c', cleanup])
    argv = ['python3', stage + '/vps_host.py', args.action, '--bundle', stage,
            '--timeout', str(args.timeout)]
    if args.image:
        argv += ['--image', args.image]
    if args.drain:
        argv += ['--drain']
    if args.action in ('install', 'update', 'rollback', 'backup'):
        # systemd owns the job even if SSH disconnects. Reconnect with status.
        argv = ['systemd-run', '--quiet', '--wait', '--pipe', '--collect',
                '--property=ExecStopPost=/usr/bin/rm -rf -- ' + stage,
                '--unit=latencyscalp-deploy-' + uuid.uuid4().hex[:12], *argv]
        # The service owns cleanup once submitted, including controller crashes.
        # A failed launch is cleaned up only with positive evidence there is no
        # active or queued unit; losing the SSH pipe is not evidence of failure.
        unit = next(a.split('=', 1)[1] for a in argv if a.startswith('--unit='))
        guarded_cleanup = (
            'import subprocess, shutil; '
            'r = subprocess.run(["systemctl", "show", ' + repr(unit) +
            ', "--property=LoadState,ActiveState,Job"], capture_output=True, text=True); '
            's = dict(line.split("=", 1) for line in r.stdout.splitlines() if "=" in line); '
            'safe = s.get("LoadState") == "not-found" or '
            '(r.returncode == 0 and s.get("ActiveState") in ("inactive", "failed") and s.get("Job") == ""); '
            'shutil.rmtree(' + repr(stage) + ', ignore_errors=True) if safe else None'
        )
        cleanup_command = shlex.join(['python3', '-c', guarded_cleanup])
    command = shlex.join(['sudo', '-n', *argv])
    # Upload and launch in one remote shell, with cleanup on extraction/sudo
    # failure. No separate SSH round-trip leaves an uploaded secret orphaned.
    unconditional_cleanup = shlex.join(['python3', '-c', cleanup])
    command = ('(' + upload + ') || { ' + unconditional_cleanup + '; exit 1; }; '
               'sudo -n true || { ' + unconditional_cleanup + '; exit 1; }; '
               + command + '; result=$?; ' + cleanup_command + '; exit "$result"')
    subprocess.run(base + [command], input=payload.getvalue(), check=True)


if __name__ == '__main__':
    main()
