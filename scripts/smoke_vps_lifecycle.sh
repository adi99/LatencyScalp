#!/usr/bin/env bash
# Root controller integration test, exclusively on a disposable GitHub runner.
set -euo pipefail
test "${CI:-}" = true
test "${RUNNER_ENVIRONMENT:-}" = github-hosted
image="${1:?Pass the locally tested image}"
for path in /opt/latencyscalp /var/lib/latencyscalp /etc/latencyscalp /var/log/latencyscalp /var/backups/latencyscalp; do
  if sudo test -e "$path"; then
    echo "Refusing lifecycle test: deployment directory already exists" >&2
    exit 1
  fi
done
workspace="$(mktemp -d)"
cleanup() {
  if sudo test -f /opt/latencyscalp/state.json; then
    current="$(sudo python3 -c 'import json; print(json.load(open("/opt/latencyscalp/state.json"))["image"])')"
    sudo env BOT_IMAGE="$current" docker compose -f /opt/latencyscalp/compose.yml down || true
  fi
  docker rm -f latencyscalp-ci-registry >/dev/null 2>&1 || true
}
trap cleanup EXIT
docker run -d --name latencyscalp-ci-registry -p 127.0.0.1:5000:5000 \
  registry:2@sha256:a3d8aaa63ed8681a604f1dea0aa03f100d5895b6a58ace528858a7b332415373
for attempt in $(seq 1 30); do
  if curl -fsS http://127.0.0.1:5000/v2/ >/dev/null; then break; fi
  sleep 1
done
docker tag "$image" localhost:5000/vps:first
docker push localhost:5000/vps:first
first="$(docker inspect --format='{{index .RepoDigests 0}}' localhost:5000/vps:first)"
printf 'FROM %s\nLABEL latencyscalp.lifecycle-test="second"\n' "$image" > "$workspace/Dockerfile"
docker build -t localhost:5000/vps:second "$workspace"
docker push localhost:5000/vps:second
second="$(docker inspect --format='{{index .RepoDigests 0}}' localhost:5000/vps:second)"
test "$first" != "$second"
mkdir "$workspace/bundle"
cp compose.vps.yml "$workspace/bundle/"
sudo python3 scripts/vps_host.py check
sudo python3 scripts/vps_host.py install --bundle "$workspace/bundle" --image "$first"
sudo python3 scripts/vps_host.py install --bundle "$workspace/bundle" --image "$first"
sudo python3 scripts/vps_host.py backup
sudo python3 scripts/vps_host.py update --image "$second"
sudo python3 scripts/vps_host.py rollback
sudo python3 scripts/vps_host.py status > "$workspace/status.json"
python3 - "$workspace/status.json" "$first" <<'PY'
import json, sys
state = json.load(open(sys.argv[1]))
assert state["deployment"]["image"] == sys.argv[2]
assert state["services"]["engine_online"] is False
assert state["last_job"]["state"] == "completed"
PY
sudo python3 - <<'PY'
from pathlib import Path
import tarfile
archives = list(Path("/var/backups/latencyscalp").glob("*.tar.gz"))
assert len(archives) >= 3
for path in archives:
    assert path.stat().st_mode & 0o777 == 0o600
    with tarfile.open(path) as archive:
        assert "snapshot/data" in archive.getnames()
PY
echo 'VPS lifecycle passed: idempotent install, backup, update, rollback, engine stopped.'
