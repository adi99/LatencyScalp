#!/usr/bin/env bash
set -euo pipefail

if [ -t 0 ]; then
  trap 'read -r -p "Press Enter to close. " _ || true' EXIT
fi

if ! command -v ssh >/dev/null 2>&1; then
  printf '%s\n' 'Install the OpenSSH client and try again.' >&2
  exit 1
fi

printf '%s\n' 'Install LatencyScalp on an existing self-managed Linux VPS.'
read -r -p 'SSH alias or user@host: ' destination
read -r -p 'SSH port (leave blank to use SSH settings): ' port

destination_pattern='^([a-zA-Z0-9_][a-zA-Z0-9_.-]*@)?([a-zA-Z0-9][a-zA-Z0-9_.-]*|[a-fA-F0-9:.]*:[a-fA-F0-9:.]*)$'
if [[ ! "$destination" =~ $destination_pattern ]]; then
  printf '%s\n' 'Enter a valid SSH hostname, IP address, or config alias.' >&2
  exit 2
fi

ssh_args=(-t)
if [ -n "$port" ]; then
  if [[ ! "$port" =~ ^[0-9]{1,5}$ ]] || (( 10#$port < 1 || 10#$port > 65535 )); then
    printf '%s\n' 'Enter a port from 1 to 65535 or leave it blank to use SSH settings.' >&2
    exit 2
  fi
  ssh_args+=(-p "$port")
fi

directory=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
payload=$(base64 < "$directory/remote-install.sh" | tr -d '\r\n')
remote="bash -o pipefail -c 'printf %s $payload | base64 -d | bash'"
if ssh "${ssh_args[@]}" -- "$destination" "$remote"; then
  printf '\n%s\n' 'Installer completed. Look above for the dashboard URL and setup code.'
else
  status=$?
  printf '\nSSH or the installer exited with code %d. Review the message above before retrying.\n' "$status" >&2
  exit "$status"
fi
