#!/usr/bin/env bash
set -euo pipefail

umask 077
installer=$(mktemp /tmp/latencyscalp-install.XXXXXXXX)
trap 'rm -f -- "$installer"' EXIT
curl -fsSL https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/install.sh -o "$installer"

if [ "$(id -u)" -eq 0 ]; then
  bash "$installer"
else
  sudo bash "$installer"
fi
