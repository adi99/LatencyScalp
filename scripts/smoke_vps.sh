#!/usr/bin/env bash
# Disposable Linux/Docker test. No exchange credentials or trading engine are used.
set -euo pipefail
image="${1:?Pass the built VPS image tag or digest}"
workspace="$(mktemp -d)"
container="latencyscalp-smoke-$(basename "$workspace" | tr -cd 'a-zA-Z0-9')"
cleanup() {
  docker rm -f "$container" >/dev/null 2>&1 || true
  # workspace is the verified mktemp directory created above, never user input.
  if [[ "$workspace" == /tmp/tmp.* ]]; then sudo rm -rf -- "$workspace"; fi
}
trap cleanup EXIT
mkdir "$workspace/data" "$workspace/logs" "$workspace/secrets"
sudo chown -R 10001:10001 "$workspace"
sudo chmod 700 "$workspace" "$workspace/secrets"
docker run -d --name "$container" --init --network host --read-only \
  --cap-drop ALL --security-opt no-new-privileges:true --tmpfs /tmp \
  --user 10001:10001 \
  -e SECRET_PROVIDER=file -e DASHBOARD_CREDENTIAL_BACKEND=file \
  -e DASHBOARD_CREDENTIAL_DIR=/run/credentials \
  -e OPERATING_MODE=shadow -e CONTROL_PLANE_ENABLED=true \
  -v "$workspace/data:/app/data" -v "$workspace/logs:/app/logs" \
  -v "$workspace/secrets:/run/credentials" \
  "$image" python -m src.dashboard.container >/dev/null
check() {
  for attempt in $(seq 1 60); do
    if docker exec "$container" python -m src.dashboard.container --health >/dev/null 2>&1; then
      docker exec "$container" python -c 'from src.dashboard.credential_store import load_admin_tokens; load_admin_tokens(); from src.dashboard.container import request; s=request("/status"); assert not s["engine_online"] and not s["process"]["lock_held"]'
      return
    fi
    sleep 2
  done
  echo 'VPS smoke health check failed' >&2
  return 1
}
check
# Generated only for this disposable container; never printed or passed as argv.
login="$(python3 -c 'import json,secrets; print(json.dumps({"username":"smoke-admin","password":secrets.token_urlsafe(32)}))')"
printf '%s' "$login" | docker exec -i "$container" python -m scripts.smoke_dashboard_login --initialize
before="$(sudo find "$workspace/secrets" -type f -name '*.secret' -exec sha256sum {} \; | sort)"
docker restart --time 30 "$container" >/dev/null
check
printf '%s' "$login" | docker exec -i "$container" python -m scripts.smoke_dashboard_login
unset login
after="$(sudo find "$workspace/secrets" -type f -name '*.secret' -exec sha256sum {} \; | sort)"
test -n "$before"
test "$before" = "$after"
echo 'VPS image smoke passed: password login verified, admin account persisted, engine stopped.'
