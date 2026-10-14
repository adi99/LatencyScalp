"""Build a source/runtime ZIP from an explicit allowlist; never bundle account data."""
import argparse
from hashlib import sha256
from pathlib import Path
import zipfile
import subprocess
import shutil
import sys

ROOT = Path(__file__).resolve().parents[1]


def verify_dashboard(root=ROOT):
    """Release CLI cannot package UI changes without passing all frontend gates."""
    npm = shutil.which('npm.cmd') or shutil.which('npm')
    if not npm:
        raise RuntimeError('Node.js and npm are required for release verification')
    for arguments in (['ci'], ['test'], ['run', 'build'], ['run', 'test:e2e']):
        subprocess.run([npm, *arguments], cwd=Path(root) / 'dashboard', check=True)


def build(output, root=ROOT):
    root, output = Path(root).resolve(), Path(output).resolve()
    if not (root / 'dashboard/dist/index.html').is_file():
        raise RuntimeError('Run npm ci --prefix dashboard and npm run build --prefix dashboard first')
    paths = [root / name for name in (
        'main.py', 'config.py', 'requirements.lock', 'requirements.txt', '.env.example',
        'README.md', 'dashboard/README.md', 'dashboard/OPERATIONS.md', 'docs/LATENCY.md',
        'scripts/install-local.ps1', 'scripts/start-local.ps1', 'scripts/backup_ledger.py',
        'scripts/replay_events.py', 'scripts/pinnodds_shadow.py', 'scripts/__init__.py')]
    paths.extend((root / 'src').rglob('*.py'))
    paths.extend(p for p in (root / 'dashboard/dist').rglob('*') if p.is_file())
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.exists():
        raise FileExistsError('Choose a new archive name; existing releases are never overwritten')
    with zipfile.ZipFile(output, 'x', zipfile.ZIP_DEFLATED) as archive:
        for path in sorted(set(paths)):
            if not path.is_file() or path.is_symlink() or not path.resolve().is_relative_to(root):
                raise RuntimeError('Release input is missing or outside the workspace')
            relative = path.relative_to(root)
            if '__pycache__' in relative.parts or path.suffix in ('.pem', '.key', '.db'):
                raise RuntimeError('Disallowed release input')
            archive.write(path, relative.as_posix())
    digest = sha256(output.read_bytes()).hexdigest()
    output.with_suffix('.zip.sha256').write_text(digest + '  ' + output.name + '\n')
    return {'path': str(output), 'sha256': digest, 'files': len(set(paths))}


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    sys.path.insert(0, str(ROOT))
    from scripts.recovery_drills import run
    run(ROOT / '.pytest-tmp' / 'recovery-drills.xml')
    verify_dashboard()
    print(build(args.output))
