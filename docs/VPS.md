# VPS Deployment

Quick comparison of cloud hosting options and advanced self-managed deployment.

## Provider Comparison

| Provider | VPS location to choose | Deployment Method | Setup Steps |
|----------|------------------------|-------------------|-------------|
| **Vultr** | **Chicago, IL** | HTTPS deploy page | 1. Open the deploy page<br>2. Enter a Vultr API key and confirm the charge<br>3. Click **Deploy to Chicago** |
| **hosting.com** | **Ashburn, VA** or **Buffalo, NY** | SSH launchers for Windows, macOS, and Linux | 1. Buy a self-managed VPS<br>2. Install using your SSH login<br>3. Open the dashboard |
| **Hostinger** | **Boston, MA** | Deploy on Hostinger button with Docker Manager | 1. Choose a VPS plan and region<br>2. Click **Deploy** in Docker Manager<br>3. Check the `app` logs |

**Location matters:** Kalshi does not publish where its servers are; they are believed to be in Chicago or AWS us-east-2 (Ohio). Choose the location above for each provider, then compare the measured latency under **Analytics → Advanced** after a few hours of paper trading.

For live trading, the guide recommends Vultr Chicago. For paper trading, use hosting.com or Hostinger.

## Automated Deployment

### Vultr Chicago

The deploy page shows Vultr’s current base price and provisions a **Chicago Cloud Compute** instance with **Ubuntu 24.04 x64**, **2 vCPU**, and **4 GB RAM**. LatencyScalp installs on first boot. The trading engine stays stopped until you start it from the dashboard.

#### Host the deploy page

Use a Linux host with a fixed public IPv4, Python 3, Docker, and Docker Compose. Make TCP ports `80` and `443` available to Caddy and allow inbound traffic on both. Run this from the repository checkout.

```sh
bash deploy/vultr/start-https.sh YOUR_PUBLIC_IPV4
```

The launcher prints a free `sslip.io` URL for the deploy page. Once HTTPS works and the page displays Vultr’s price, use that URL as the README badge target. [Hosting and badge setup](../deploy/vultr/README.md#publish-a-github-readme-button)

#### Deploy LatencyScalp

1. Open the HTTPS deploy page and allowlist the deploy host’s outbound IP in your Vultr API settings. [Vultr API access control](https://docs.vultr.com/platform/other/api/manage-api-access-control)
2. Enter your Vultr API key, review the price, confirm the charge, and click **Deploy to Chicago**. Vultr bills the account associated with your API key.
3. In the [Vultr Console](https://my.vultr.com/), open **View Console** for the new instance to find the dashboard URL and one-time setup code. The install log is at `/var/log/latencyscalp-install.log` on the VPS.

### Hostinger Boston

Hostinger’s button opens Docker VPS checkout with the public [LatencyScalp Compose file](../deploy/docker-compose.yml). After checkout, Hostinger prepares Docker and preloads the file in Docker Manager. The flow requires a Hostinger VPS account and uses Hostinger’s checkout and Docker Manager. [Hostinger deploy button](https://www.hostinger.com/support/deploy-on-hostinger-button/)

1. Click [![Deploy on Hostinger](https://assets.hostinger.com/vps/deploy.svg)](https://www.hostinger.com/docker-hosting?compose_url=https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/docker-compose.yml), select a VPS plan, and complete checkout.
2. Choose **Boston** when Hostinger asks for the VPS location. Select **Docker** on Ubuntu 24.04 if prompted for a template. Changing the location later requires reinstalling the VPS, which erases its data. [Hostinger VPS location guide](https://www.hostinger.com/support/10289743-how-to-transfer-your-vps-to-a-different-location-in-hostinger/)
3. Open **Docker Manager**, review the preloaded Compose file, and click **Deploy**. If you already have a Hostinger VPS with Docker Manager, use **Compose → Compose from URL** and paste the [raw Compose URL](https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/docker-compose.yml). [Hostinger Docker Manager deployment guide](https://www.hostinger.com/support/12040815-how-to-deploy-your-first-container-with-hostinger-docker-manager/)
4. In Docker Manager, open the project’s `app` container logs. Open the dashboard HTTPS URL, enter the one-time setup code, and create the admin account. The default hostname uses `sslip.io`, and the trading engine stays stopped until you start it.

**Ports 80 and 443:** the compose file's Caddy proxy publishes both, to serve the dashboard over HTTPS and get its certificate. If anything else already listens there (the Docker with Traefik template, a Traefik or Nginx Proxy Manager project, or a catalog app with automatic SSL), the deploy fails with "port already in use" ([Hostinger docs](https://www.hostinger.com/support/12040867-troubleshooting-common-docker-manager-issues/)). Use a VPS with nothing else on those ports, or remove the other proxy project first.

**Firewall:** Hostinger's managed VPS firewall is off until you activate it. Once active, it drops all traffic that no rule accepts, so add accept rules for TCP **80** and **443** ([Hostinger docs](https://www.hostinger.com/support/8172641-how-to-use-a-managed-vps-firewall-at-hostinger/)).

#### Optional Hostinger referral code

To associate eligible purchases with your referral account, append `&REFERRALCODE=YOUR_CODE` to the button URL. Replace `YOUR_CODE` with your Hostinger referral code and disclose the referral near the button. The current button uses only `compose_url`. [Hostinger referral option](https://www.hostinger.com/support/deploy-on-hostinger-button/#referral-program-option)

## Install on an Existing VPS

### hosting.com

Complete [hosting.com VPS checkout](https://hosting.com/hosting/vps-hosting/unmanaged/linux/) for a self-managed Ubuntu 24.04 server with at least 2 vCPU and 4 GB RAM. Choose a server without a control panel so ports `80` and `443` are available. After hosting.com provisions the VPS, use the SSH installer below.

#### SSH launcher for Windows, macOS, or Linux

1. Confirm you can connect to the VPS using OpenSSH and that your SSH user has sudo access or is root. The launcher uses your existing SSH settings and keys.
2. Download the installer for your OS. Extract the whole archive and keep its files together. Open the launcher from the extracted folder.

   | Download | Launcher |
   | --- | --- |
   | [Windows ZIP](https://github.com/adi99/LatencyScalp/releases/download/hosting-launchers/LatencyScalp-hosting-windows.zip) | Double-click `Install-LatencyScalp.cmd` in File Explorer. If Windows PowerShell blocks the downloaded unsigned script, review `Install-LatencyScalp.ps1` and its source before choosing **Unblock** in that file's **Properties**. [Microsoft instructions](https://learn.microsoft.com/en-us/powershell/module/microsoft.powershell.core/about/about_signing#run-unsigned-scripts-using-the-remotesigned-policy) |
   | [macOS ZIP](https://github.com/adi99/LatencyScalp/releases/download/hosting-launchers/LatencyScalp-hosting-macos.zip) | Double-click `Install-LatencyScalp.command` in Finder. If macOS blocks the launcher, review the source before deciding whether to approve it in **Privacy & Security**. [Apple instructions](https://support.apple.com/en-us/102445) |
   | [Linux tar.gz](https://github.com/adi99/LatencyScalp/releases/download/hosting-launchers/LatencyScalp-hosting-linux.tar.gz) | Open `Install-LatencyScalp.desktop` in your file manager and approve the shortcut if prompted. If your desktop opens it as text, open a terminal in the extracted folder and run `bash ./Install-LatencyScalp.command`. |

3. Enter your SSH alias or `user@host`. Leave the port blank to use your SSH configuration, or enter a port to override it. Click **Install LatencyScalp** on Windows or press Enter at the port prompt on macOS and Linux.
4. Complete any host verification, authentication, and sudo prompts in the terminal. Use the printed dashboard URL and one-time setup code when the installer finishes.

#### Manual install

From SSH or the server console, run the same installer:

```bash
curl -fsSL https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/install.sh | sudo bash
```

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
4. Choose **Production (real money)** or **Paper trading**, then start the engine paused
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

Shadow mode is available for testing a VPS deployment with live feeds and simulated orders.
