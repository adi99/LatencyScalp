#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -ne 1 ]; then
  echo 'Usage: bash deploy/vultr/start-https.sh PUBLIC_IPV4' >&2
  exit 2
fi

hostname="$(python3 - "$1" <<'PY'
import ipaddress
import sys

try:
    address = ipaddress.IPv4Address(sys.argv[1])
except ValueError:
    sys.exit('Specify a valid public IPv4 address.')
if not address.is_global or address.is_multicast:
    sys.exit('Specify the deploy host’s public IPv4 address.')
print(str(address).replace('.', '-') + '.sslip.io')
PY
)"
export DEPLOY_HOSTNAME="$hostname"
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
docker compose -f compose.https.yml up -d --wait --wait-timeout 60
printf 'Deploy page URL: https://%s\n' "$DEPLOY_HOSTNAME"
printf 'Verify the HTTPS URL before using it in the GitHub README.\n'
