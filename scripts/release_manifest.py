"""Produce the deployment catalog only after the release workflow passes."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re

from scripts.vps_host import validate_image


def manifest(image, commit):
    validate_image(image)
    if not re.fullmatch(r'[a-f0-9]{40}', commit):
        raise ValueError('Release commit must be a complete Git SHA')
    return {'schema': 1, 'releases': [{
        'version': 'vps-' + commit[:12], 'image': image, 'commit': commit,
        'published_at': datetime.now(timezone.utc).isoformat(),
        'platform': 'linux/amd64', 'startup_smoke': True, 'engine_autostart': False,
        'migration_policy': 'Offline migration with pre-update backup. Rollback requires the previous image to validate the current schema; no ledger downgrade.',
    }]}


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--image', required=True)
    parser.add_argument('--commit', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    args.output.write_text(json.dumps(manifest(args.image, args.commit), indent=2) + '\n', encoding='utf-8')
