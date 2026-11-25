#!/bin/bash
# LatencyScalp installer for any fresh Linux VPS (Liquid Web, hosting.com, Vultr, ...).
#
# Run it once as root on a new server, from SSH or the provider's browser console:
#
#   curl -fsSL https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/install.sh | sudo bash
#
# Supported: x86_64 with Ubuntu 22.04/24.04, Debian 12, AlmaLinux/Rocky 9.
# It installs Docker, opens ports 80 and 443 in the server's firewall, downloads
# deploy/docker-compose.yml to /opt/latencyscalp and starts the dashboard behind
# HTTPS. At the end it prints the dashboard address and the one-time setup code
# (also shown on the server console and after SSH login).
# The trading engine is not started: start it from the dashboard, paused, in paper trading.
#
# Optional environment variables:
#   PUBLIC_HOSTNAME          your own domain pointing at this server (default: <ip>.sslip.io)
#   PUBLIC_IP                this server's public IPv4 (default: detected)
#   LATENCYSCALP_REPOSITORY  GitHub owner/name to install from (default: adi99/LatencyScalp)
#   LATENCYSCALP_BRANCH      branch (default: main)
#
# Everything runs inside main(), so a "curl | bash" install reads the whole script
# before any command can consume the rest of standard input.
set -euo pipefail

REPOSITORY="${LATENCYSCALP_REPOSITORY:-adi99/LatencyScalp}"
BRANCH="${LATENCYSCALP_BRANCH:-main}"
DIRECTORY=/opt/latencyscalp
LOG=/var/log/latencyscalp-install.log
CODE_ALPHABET=ABCDEFGHJKLMNPQRSTUVWXYZ23456789
IP_SERVICES=(https://api.ipify.org https://ipv4.icanhazip.com https://checkip.amazonaws.com)

fail() {
  echo "LatencyScalp install stopped: $*" >&2
  exit 1
}

check_server() {
  [ "$(id -u)" -eq 0 ] || fail "run it as root (put sudo before bash)."
  [ "$(uname -m)" = x86_64 ] || fail "the LatencyScalp image needs an x86_64 (amd64) server, this one is $(uname -m)."
  [ -r /etc/os-release ] || fail "unknown Linux distribution (no /etc/os-release)."
  # shellcheck disable=SC1091
  . /etc/os-release
  OS_ID="${ID:-}"
  OS_LIKE="${ID_LIKE:-}"
  OS_CODENAME="${VERSION_CODENAME:-}"
  case " ${OS_ID} ${OS_LIKE} " in
    *" ubuntu "* | *" debian "*) FAMILY=debian ;;
    *" rhel "* | *" centos "* | *" fedora "* | *" almalinux "* | *" rocky "*) FAMILY=rhel ;;
    *) fail "unsupported distribution '${OS_ID}'. Use Ubuntu 24.04, Debian 12 or AlmaLinux 9." ;;
  esac
  # Web servers and control panels (cPanel, Plesk, InterWorx) already use 80/443.
  if command -v ss >/dev/null && ss -ltnH '( sport = :80 or sport = :443 )' | grep -q .; then
    if ! docker ps --format '{{.Names}}' 2>/dev/null | grep -q '^latencyscalp-proxy'; then
      fail "ports 80 or 443 are already in use (a web server or control panel?). Use a server without a control panel."
    fi
  fi
}

install_docker() {
  if command -v docker >/dev/null && docker compose version >/dev/null 2>&1; then
    echo "Docker and Docker Compose are already installed."
  elif [ "$FAMILY" = debian ]; then
    export DEBIAN_FRONTEND=noninteractive
    apt-get update -q
    apt-get install -y -q ca-certificates curl
    # Docker's own repository (Debian's packages have no Compose v2).
    local repo_os=debian
    case " ${OS_ID} ${OS_LIKE} " in *" ubuntu "*) repo_os=ubuntu ;; esac
    if [ "$repo_os" = ubuntu ] && [ -n "${UBUNTU_CODENAME:-}" ]; then OS_CODENAME="$UBUNTU_CODENAME"; fi
    [ -n "$OS_CODENAME" ] || fail "cannot tell the release codename for Docker's repository."
    install -m 0755 -d /etc/apt/keyrings
    curl -fsSL "https://download.docker.com/linux/${repo_os}/gpg" -o /etc/apt/keyrings/docker.asc
    chmod a+r /etc/apt/keyrings/docker.asc
    echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/${repo_os} ${OS_CODENAME} stable" \
      > /etc/apt/sources.list.d/docker.list
    apt-get update -q
    if command -v docker >/dev/null; then
      apt-get install -y -q docker-compose-plugin
    else
      apt-get install -y -q docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
    fi
  else
    dnf install -y -q dnf-plugins-core curl
    dnf config-manager --add-repo https://download.docker.com/linux/centos/docker-ce.repo
    # --allowerasing replaces podman-docker and friends, which conflict with Docker.
    dnf install -y -q --allowerasing docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
  fi
  systemctl enable --now docker
  docker compose version >/dev/null || fail "Docker Compose did not install."
}

open_firewall() {
  if command -v ufw >/dev/null && ufw status | grep -q "Status: active"; then
    ufw allow 80/tcp
    ufw allow 443/tcp
  fi
  if command -v firewall-cmd >/dev/null && firewall-cmd --state >/dev/null 2>&1; then
    firewall-cmd --permanent --add-service=http
    firewall-cmd --permanent --add-service=https
    firewall-cmd --reload
  fi
  echo "If your provider has a separate network firewall, allow TCP 80 and 443 there too."
}

is_public_ipv4() {
  [[ "$1" =~ ^([0-9]{1,3})\.([0-9]{1,3})\.([0-9]{1,3})\.([0-9]{1,3})$ ]] || return 1
  local a=$((10#${BASH_REMATCH[1]})) b=$((10#${BASH_REMATCH[2]})) c=$((10#${BASH_REMATCH[3]})) d=$((10#${BASH_REMATCH[4]}))
  if [ "$a" -gt 255 ] || [ "$b" -gt 255 ] || [ "$c" -gt 255 ] || [ "$d" -gt 255 ]; then return 1; fi
  # Private, loopback, link-local, shared (CGNAT), documentation, benchmark and multicast
  # ranges cannot get a public certificate.
  if [ "$a" -eq 0 ] || [ "$a" -eq 10 ] || [ "$a" -eq 127 ] || [ "$a" -ge 224 ]; then return 1; fi
  if [ "$a" -eq 169 ] && [ "$b" -eq 254 ]; then return 1; fi
  if [ "$a" -eq 172 ] && [ "$b" -ge 16 ] && [ "$b" -le 31 ]; then return 1; fi
  if [ "$a" -eq 192 ] && [ "$b" -eq 168 ]; then return 1; fi
  if [ "$a" -eq 100 ] && [ "$b" -ge 64 ] && [ "$b" -le 127 ]; then return 1; fi
  if [ "$a" -eq 198 ] && { [ "$b" -eq 18 ] || [ "$b" -eq 19 ]; }; then return 1; fi
  case "$a.$b.$c" in 192.0.0 | 192.0.2 | 198.51.100 | 203.0.113) return 1 ;; esac
  return 0
}

detect_public_ip() {
  local candidate service
  candidate="$(printf '%s' "${PUBLIC_IP:-}" | tr -d '[:space:]')"
  if is_public_ipv4 "$candidate"; then echo "$candidate"; return; fi
  for service in "${IP_SERVICES[@]}"; do
    candidate="$(curl -4fsS --max-time 5 "$service" 2>/dev/null | tr -d '[:space:]' || true)"
    if is_public_ipv4 "$candidate"; then echo "$candidate"; return; fi
  done
  echo ""
}

new_setup_code() {
  # 32 symbols divide 256 evenly, so filtering random bytes keeps every symbol equally likely.
  local raw
  raw="$(head -c 4096 /dev/urandom | LC_ALL=C tr -dc "$CODE_ALPHABET")"
  [ "${#raw}" -ge 16 ] || fail "could not generate a setup code."
  echo "${raw:0:4}-${raw:4:4}-${raw:8:4}-${raw:12:4}"
}

write_settings() {
  install -d -m 700 "$DIRECTORY"
  cd "$DIRECTORY"
  curl -fsSL "https://raw.githubusercontent.com/${REPOSITORY}/${BRANCH}/deploy/docker-compose.yml" -o docker-compose.yml
  # Keep an existing code and hostname on re-runs.
  if [ ! -f .env ]; then
    local ip hostname code
    ip="$(detect_public_ip)"
    hostname="$(printf '%s' "${PUBLIC_HOSTNAME:-}" | tr -d '[:space:]' | tr '[:upper:]' '[:lower:]')"
    hostname="${hostname%.}"
    if [ -z "$hostname" ] && [ -n "$ip" ]; then hostname="${ip//./-}.sslip.io"; fi
    code="$(new_setup_code)"
    (
      umask 077
      {
        echo "DASHBOARD_SETUP_CODE=${code}"
        echo "PUBLIC_IP=${ip}"
        if [ -n "$hostname" ]; then echo "PUBLIC_HOSTNAME=${hostname}"; fi
      } > .env
    )
  fi
  chmod 600 .env
}

start_dashboard() {
  cd "$DIRECTORY"
  docker compose pull
  docker compose up -d
}

show_banner() {
  local code hostname
  code="$(sed -n 's/^DASHBOARD_SETUP_CODE=//p' "$DIRECTORY/.env")"
  hostname="$(sed -n 's/^PUBLIC_HOSTNAME=//p' "$DIRECTORY/.env")"
  local banner="
==============================================================
 LatencyScalp dashboard: https://${hostname:-SERVER-IP-WITH-DASHES.sslip.io}
 Setup code (create your admin login with it): ${code}
 The code works once. The HTTPS certificate can take a minute.
==============================================================
"
  # Shown on the console before login and after SSH login; replaced on re-runs.
  if [ -f /etc/issue ]; then sed -i '/^=\{20,\}$/,/^=\{20,\}$/d; /LatencyScalp dashboard:/d' /etc/issue; fi
  printf '%s\n' "$banner" >> /etc/issue
  printf '%s\n' "$banner" > /etc/motd
  echo "$banner"
}

main() {
  touch "$LOG"
  chmod 600 "$LOG"
  exec > >(tee -a "$LOG") 2>&1
  echo "LatencyScalp install started $(date -u +%FT%TZ)"
  check_server
  install_docker
  open_firewall
  write_settings
  start_dashboard
  show_banner
  echo "LatencyScalp install finished $(date -u +%FT%TZ). Log: ${LOG}"
}

main "$@"
