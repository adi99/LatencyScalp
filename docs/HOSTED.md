# Hosted installs (Hostinger, Vultr, Liquid Web, hosting.com)

Run LatencyScalp on a rented server and use its dashboard from any browser over HTTPS. Every install uses the same [deploy/docker-compose.yml](../deploy/docker-compose.yml):

- **app**: the dashboard and supervisor from the published image `ghcr.io/adi99/latencyscalp/vps:stable`. The trading engine starts only when you start it from **Home**, paused, in paper trading (`shadow`).
- **proxy**: [Caddy](https://caddyserver.com/), the only thing listening publicly (ports 80 and 443). It gets a free HTTPS certificate and redirects HTTP to HTTPS.

Without your own domain the address is `https://<server-ip-with-dashes>.sslip.io`, e.g. `https://203-0-113-7.sslip.io`. [sslip.io](https://sslip.io) is a free DNS service that answers with the IP written in the name, which lets the proxy get a certificate for a bare server.

> **Affiliate disclosure:** links to hosting providers from this project may be affiliate links; the maintainer may earn a commission at no extra cost to you.

## Which provider

Kalshi does not publish where its servers are. Independent measurements suggest AWS us-east-2 (Ohio) or Chicago. Every millisecond matters for a latency strategy, so:

- **Vultr, Chicago**: closest to Kalshi of the one-click options. Use it for live trading.
- **Liquid Web, Lansing (Michigan)**: also close to Chicago and Ohio, with a one-line install. Use it for live trading.
- **Hostinger**: the simplest install, but its nearest US location is Boston (an estimated 15–25 ms farther). Fine for paper trading and learning the dashboard.
- **hosting.com**: one-line install; its nearest locations are Ashburn, VA and Buffalo, NY. Fine for paper trading.

These distances are estimates.

After a few hours of paper trading, **Analytics → Advanced** shows the measured latency to Kalshi from your server. Compare locations with those numbers rather than estimates.

Use a plan with at least 2 vCPU and 4 GB RAM; size up if you monitor many sports.

## Hostinger

1. Click **Deploy on Hostinger** in the README. It opens Hostinger's Docker VPS page with this project's compose file preloaded.
2. Choose a plan and the **Boston** location, and complete the purchase.
3. When the deployment finishes, open **hPanel → VPS → Docker Manager → latencyscalp → Logs** (the `app` container). You will see:

   ```
   LatencyScalp dashboard: https://203-0-113-7.sslip.io
   Setup code (create your admin login with it): ABCD-EFGH-JKLM-NPQR
   ```

4. Open that address (the certificate can take a minute on first start) and continue with [First visit](#first-visit).

To use your own domain, point its DNS `A` record at the server and set `PUBLIC_HOSTNAME` to it in the project's environment variables in Docker Manager, then redeploy.

## Vultr (Chicago)

1. Click **Deploy on Vultr** in the README and sign in or create an account.
2. **Orchestration → Scripts → Add Startup Script**, type *Boot*, and paste the contents of [deploy/vultr/startup.sh](../deploy/vultr/startup.sh). Save it as `latencyscalp`.
3. **Deploy → Cloud Compute**: location **Chicago**, image **Ubuntu 24.04 x64**, a plan with at least 2 vCPU / 4 GB, and under *Server Settings* choose the `latencyscalp` startup script. Deploy.
4. After about five minutes, open the server and click **View Console**. The sign-in screen shows:

   ```
   LatencyScalp dashboard: https://203-0-113-7.sslip.io
   Setup code (create your admin login with it): ABCD-EFGH-JKLM-NPQR
   ```

   The install log is in `/var/log/latencyscalp-install.log` if anything goes wrong.
5. Open that address and continue with [First visit](#first-visit).

The script installs Docker, opens ports 80 and 443 in Vultr's default firewall, puts the compose file and a private `.env` (the setup code and hostname) in `/opt/latencyscalp`, and starts it.

## Liquid Web, hosting.com or any other VPS (one-line install)

These providers cannot run an install script when the server is created, so you paste one command after buying it. The installer is [deploy/install.sh](../deploy/install.sh); it works on any plain x86_64 server with Ubuntu 22.04/24.04, Debian 12 or AlmaLinux/Rocky 9.

### Liquid Web (Lansing, Michigan)

1. Click **Deploy on Liquid Web** in the README and choose **Cloud VPS**.
2. Choose **Self-managed**, location **Lansing**, at least 2 vCPU / 4 GB, Linux (Ubuntu 24.04 if offered, otherwise AlmaLinux 9) and **no control panel** (cPanel, Plesk and InterWorx use ports 80 and 443). Add your SSH key or set a root password, and complete the purchase.
3. When the server is ready, connect as root (`ssh root@SERVER-IP`) and run the [install command](#the-install-command).

### hosting.com

1. Click **Deploy on hosting.com** in the README and choose **VPS → Self Managed Linux** (a 4 GB plan or larger).
2. Choose location **Ashburn, VA** or **Buffalo, NY**, operating system **Ubuntu 24.04 LTS**, and **No cPanel**. Complete the purchase.
3. When the server is ready, open its browser console in the Hosting Panel (or connect with SSH as root) and run the [install command](#the-install-command).

### The install command

```sh
curl -fsSL https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/install.sh | sudo bash
```

It takes a few minutes. It installs Docker from Docker's own repository, opens ports 80 and 443 in `ufw` or `firewalld`, puts the compose file and a private `.env` (setup code and hostname) in `/opt/latencyscalp`, starts the app, and ends with:

```
LatencyScalp dashboard: https://203-0-113-7.sslip.io
Setup code (create your admin login with it): ABCD-EFGH-JKLM-NPQR
```

The same lines appear on the server console and after every SSH login, and the full log is in `/var/log/latencyscalp-install.log`. Running the command again is safe: it keeps the existing code, hostname and data.

To use your own domain from the start, point its DNS `A` record at the server and run `curl -fsSL https://raw.githubusercontent.com/adi99/LatencyScalp/main/deploy/install.sh | sudo PUBLIC_HOSTNAME=bot.example.com bash` instead.

If the address does not open, check that the provider's network firewall (some providers have one outside the server) allows TCP 80 and 443.

Then continue with [First visit](#first-visit).

## First visit

1. Open the dashboard address. A fresh install shows **Create your admin login**.
2. Enter the setup code, a username and a password of at least 12 characters. The code works once: after the account exists it is deleted and the form is gone.
3. **Setup → Connections**: save and test your Pinnodds (plan with SSE), SportsMeld and Kalshi keys. They are stored on the server's disk, readable only by the app.
4. **Home**: start the engine in paper trading. It starts paused; resume once feeds, books and reconciliation are ready.
5. Optional: **Setup → Connections** → Telegram or ntfy, and **Setup → Alerts**, so problems reach your phone.

Only switch to live trading after reading the README's warnings and checking paper results.

## Security

- The dashboard is public on the internet, protected by your admin password. Use a long, unique password. Wrong passwords are answered slowly and rate-limited; risky actions (live start, emergency exit, saving keys, changing alerts or aliases) ask for it again.
- Until the admin account exists, only someone with the setup code can create it. The code is shown only where the server's owner can see it (container logs, server console). Create the account right after installing.
- Exchange keys are files on the server's disk (mode 0600 inside the app's data volume), not encrypted. Anyone with root on the server, or your hosting account, can read them. Use a strong hosting-account password with two-factor authentication, and consider a dedicated Kalshi subaccount.
- Only ports 80 and 443 are published. The supervisor (9091) and the engine's control plane (9090) are reachable only inside the app container.

## Updating

The installs follow the `stable` image tag, which moves only when a release passes the **VPS approved release** workflow.

- **Stop trading safely first**: on **Home**, use *Safe shutdown* and wait until positions and orders are resolved.
- Hostinger: Docker Manager → latencyscalp → **Redeploy** (pulls the newest image).
- Vultr, Liquid Web, hosting.com and other one-line installs: as root, `cd /opt/latencyscalp && docker compose pull && docker compose up -d`.

Your data, settings and keys live in Docker volumes (`app-data`) and survive updates. Back them up before major updates: `docker run --rm -v latencyscalp_app-data:/data -v "$PWD":/backup alpine tar czf /backup/latencyscalp-data.tgz -C /data .`

## Forgot the password

Open a shell on the server as root (Hostinger browser terminal, Vultr console, or SSH) and run:

```sh
cd /opt/latencyscalp   # Vultr and one-line installs; on Hostinger use Docker Manager's terminal for the app container
docker compose exec app python -m src.dashboard.admin reset
```

## For maintainers: publishing the one-click installs

1. Make the repository public and scan its full git history for secrets first (for example with [gitleaks](https://github.com/gitleaks/gitleaks)).
2. Run the **VPS approved release** workflow on `main`. It publishes `ghcr.io/adi99/latencyscalp/vps:<commit>` and moves `:stable`. Make the GHCR package **public** (package settings → visibility) so servers can pull it without a login.
3. Affiliate links: once approved by each provider's affiliate program (Liquid Web's runs on Impact; hosting.com's links are created in the Hosting Panel under Profile → Affiliate Program), replace the four README links with your tracking links (keep Hostinger's `compose_url` parameter). Keep the affiliate disclosure next to them.
4. Vultr Marketplace (optional): apply as a [Vultr Marketplace vendor](https://docs.vultr.com/vultr-marketplace) and package `deploy/vultr/startup.sh` as an imageless app, so the Vultr button opens a ready-made app instead of asking users to add the startup script.
