#!/bin/bash
# LatencyScalp one-click install for a Vultr Cloud Compute server (Ubuntu 24.04).
#
# Add this as the server's Startup Script when deploying (choose Chicago, the
# location closest to Kalshi). It runs once as root on first boot and hands over
# to the shared installer, deploy/install.sh, which:
#   1. installs Docker and opens ports 80 and 443 in the default firewall;
#   2. downloads deploy/docker-compose.yml and starts the dashboard behind HTTPS;
#   3. shows the dashboard address and the one-time setup code on the server
#      console's sign-in screen (Vultr → your server → View Console), so no SSH
#      is needed.
# The trading engine is not started: start it from the dashboard, paused, in paper trading.
set -euo pipefail

export LATENCYSCALP_REPOSITORY="${LATENCYSCALP_REPOSITORY:-adi99/LatencyScalp}"
export LATENCYSCALP_BRANCH="${LATENCYSCALP_BRANCH:-main}"

# The public IPv4 address from Vultr's metadata service; the installer detects it otherwise.
PUBLIC_IP="$(curl -fsS --max-time 5 http://169.254.169.254/v1/interfaces/0/ipv4/address || true)"
export PUBLIC_IP

INSTALLER=/root/latencyscalp-install.sh
curl -fsSL "https://raw.githubusercontent.com/${LATENCYSCALP_REPOSITORY}/${LATENCYSCALP_BRANCH}/deploy/install.sh" -o "$INSTALLER"
bash "$INSTALLER"
