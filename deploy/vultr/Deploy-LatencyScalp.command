#!/usr/bin/env bash
set -euo pipefail

if [ -t 0 ]; then
  trap 'read -r -p "Press Enter to close. " _ || true' EXIT
fi

if ! command -v node >/dev/null 2>&1; then
  printf '%s\n' 'Install Node.js 22 or later and try again.' >&2
  exit 1
fi

directory=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
node "$directory/deploy.mjs"
