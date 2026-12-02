# VPS Deployment

Quick comparison of cloud hosting options and advanced self-managed deployment.

## Provider Comparison

| Provider | VPS location to choose | Deployment Method | Setup Steps |
|----------|------------------------|-------------------|-------------|
| **Vultr** | **Chicago, IL** | Startup script (runs on first boot) | 1. Add startup script<br>2. Create VPS in Chicago<br>3. Wait 5 min |
| **Liquid Web** | **Lansing, MI** | Install command | 1. Create VPS in Lansing<br>2. SSH in<br>3. Run curl command |
| **hosting.com** | **Ashburn, VA** or **Buffalo, NY** | Install command | 1. Create VPS in Ashburn or Buffalo<br>2. SSH or browser console<br>3. Run curl command |
| **Hostinger** | **Boston, MA** (its nearest US location) | Docker Manager (`compose_url`) | 1. Click button<br>2. Choose Boston in VPS Setup<br>3. Check logs |

**Location matters:** Kalshi does not publish where its servers are; they are believed to be in Chicago or AWS us-east-2 (Ohio). Choose the location above for each provider, then compare the measured latency under **Analytics → Advanced** after a few hours of paper trading.

**Recommended:** Vultr Chicago or Liquid Web Lansing for live trading; hosting.com and Hostinger for paper trading.

## Automated Deployment

### Vultr (Recommended - Chicago)

**How it works:** a Vultr startup script runs once as root on the server's first boot.

1. Click [Deploy on Vultr](https://www.vultr.com/) and sign in
2. **Orchestration → Scripts → Add Startup Script**, type *Boot*, and paste the **contents** of [deploy/vultr/startup.sh](../deploy/vultr/startup.sh) (the script itself, not its URL). Save it as `latencyscalp`.
3. **Deploy → Cloud Compute**:
   - **Location:** Chicago, IL
   - **Image:** Ubuntu 24.04 x64
   - **Plan:** 2+ vCPU, 4+ GB RAM
   - **Server Settings:** choose the `latencyscalp` startup script
4. Deploy and wait ~5 minutes
5. Click **View Console** to see your URL and setup code (install log: `/var/log/latencyscalp-install.log`)

**Technical details:**
- Reads the server's public IP from Vultr's metadata service (169.254.169.254)
- Downloads and runs `deploy/install.sh`, the same installer as the other providers

### Hostinger (Easiest - Boston)

**How it works:** the button opens Hostinger's Docker VPS checkout with this project's compose file preloaded; Docker Manager on the new VPS then starts it.

1. Click [![Deploy on Hostinger](https://assets.hostinger.com/vps/deploy.svg)](https://www.hostinger.com/docker-hosting?compose_url=https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/docker-compose.yml) and choose a plan
2. After checkout, in the VPS **Setup** step, choose the **Boston** location yourself. The button has no location option ([Hostinger docs](https://www.hostinger.com/support/deploy-on-hostinger-button/)), and changing it later means reinstalling the VPS, which erases it ([Hostinger docs](https://www.hostinger.com/support/10289743-how-to-transfer-your-vps-to-a-different-location-in-hostinger/))
3. If Setup asks for an operating system, choose plain **Docker** (Ubuntu 24.04), not Docker with Traefik (see *Ports 80 and 443* below)
4. Wait a few minutes for the deployment
5. Go to Docker Manager → latencyscalp → **⋮ → View logs** (the `app` container)
6. Find your URL and setup code in the startup logs

**Ports 80 and 443:** the compose file's Caddy proxy publishes both, to serve the dashboard over HTTPS and get its certificate. If anything else already listens there (the Docker with Traefik template, a Traefik or Nginx Proxy Manager project, or a catalog app with automatic SSL), the deploy fails with "port already in use" ([Hostinger docs](https://www.hostinger.com/support/12040867-troubleshooting-common-docker-manager-issues/)). Use a VPS with nothing else on those ports, or remove the other proxy project first.

**Firewall:** Hostinger's managed VPS firewall is off until you activate it. Once active, it drops all traffic that no rule accepts, so add accept rules for TCP **80** and **443** ([Hostinger docs](https://www.hostinger.com/support/8172641-how-to-use-a-managed-vps-firewall-at-hostinger/)).

**Technical details:**
- The `compose_url` parameter points Hostinger at [deploy/docker-compose.yml](../deploy/docker-compose.yml); it is the only setup the link carries
- The badge is Hostinger's official one, `https://assets.hostinger.com/vps/deploy.svg`
- Runs on an ordinary Hostinger VPS managed through Docker Manager
- Detects the public IP through public IP services (no metadata endpoint)

## Manual Deployment

### Liquid Web (Michigan) or hosting.com

Both providers require manual installation via shell script.

1. Create a self-managed VPS with no control panel (cPanel, Plesk and InterWorx use ports 80 and 443):
   - **Liquid Web:** Cloud VPS in **Lansing, MI**, Ubuntu 24.04 (or AlmaLinux 9 if Ubuntu is not offered)
   - **hosting.com:** Self Managed Linux in **Ashburn, VA** or **Buffalo, NY**, Ubuntu 24.04, no cPanel
   - **Specs:** 2+ vCPU, 4+ GB RAM
2. SSH into server or use web console
3. Run as root:
   ```bash
   curl -fsSL https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/install.sh | sudo bash
   ```
4. Copy the printed URL and setup code

**What install.sh does:**
- Checks system (x86_64, Ubuntu/Debian/RHEL, ports 80/443 free)
- Installs Docker + Docker Compose
- Opens firewall ports 80/443
- Detects public IP address
- Generates one-time setup code
- Downloads docker-compose.yml
- Starts dashboard with auto-HTTPS
- Displays banner in console and SSH login

## Initial Setup (All Providers)

1. Open the secure URL (format: `https://<ip-with-dashes>.sslip.io`)
2. Enter setup code and create admin password (12+ characters)
3. Go to **Setup → Connections** and add API keys
4. Start in **shadow mode** (paper trading) first
5. Click **Resume** when feeds are ready

## Advanced: Self-Managed Deployment

For custom Docker registries and SSH-based management on any Ubuntu 24.04 server.

### Requirements

- x86_64 Ubuntu 24.04 server
- SSH access with root or passwordless sudo
- Python 3, systemd
- 5+ GB free disk

### Build and Push Custom Image

**Build and push your image:**
```sh
docker build --build-arg RELEASE_VERSION=vps-1 -t YOUR_REGISTRY/latencyscalp:vps-1 .
docker push YOUR_REGISTRY/latencyscalp:vps-1
docker inspect --format '{{index .RepoDigests 0}}' YOUR_REGISTRY/latencyscalp:vps-1
```

**Install on VPS:**
```sh
python scripts/vps.py check --host SERVER --user ubuntu --identity ~/.ssh/vps_key --known-hosts ~/.ssh/known_hosts
python scripts/vps.py install --host SERVER --user ubuntu --identity ~/.ssh/vps_key --known-hosts ~/.ssh/known_hosts --image YOUR_REGISTRY/latencyscalp@sha256:DIGEST
```

### Credentials Management

Add via dashboard **Connections** after install, or export from desktop:

```sh
python scripts/vps.py export-connections --connections kalshi_production,pinnodds,sportsmeld --output connections.json
python scripts/vps.py install ... --credentials connections.json
```

Delete `connections.json` after import—it contains real secrets.

### Access Dashboard

```sh
python scripts/vps.py set-admin ...      # Set username/password
python scripts/vps.py tunnel ...          # Open tunnel
```

Visit `http://127.0.0.1:18080` with tunnel open.

### Server Management

**Status:**
```sh
python scripts/vps.py status ...
```

**Update:**
```sh
python scripts/vps.py update ... --image YOUR_REGISTRY/latencyscalp@sha256:NEW_DIGEST --drain --timeout 300
```

**Rollback:**
```sh
python scripts/vps.py rollback ...
```

**Backup:**
```sh
python scripts/vps.py backup ... --drain --timeout 300
python scripts/vps.py fetch-backup ... --backup-name NAME.tar.gz --output backup.tar.gz
```

**Logs:**
```sh
sudo docker compose -f /opt/latencyscalp/compose.yml logs
```

### Dashboard Deployment UI

**Setup → Deployment** (after enabling "I use a VPS") provides:
- Server checks
- Install approved releases
- Update/backup/rollback
- Connection testing

Each job requires password confirmation and is audited.

### Approved Releases

The **VPS approved release** GitHub workflow publishes tested images to `ghcr.io/OWNER/REPOSITORY/vps`.

1. Configure **vps-release** GitHub environment
2. Make GHCR package public (or give VPS pull credentials)
3. Run workflow, download `releases.json`
4. Place at `data/releases.json` on desktop

Test any VPS deployment in shadow mode with real feeds before live trading.