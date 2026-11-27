# VPS installation and releases

Install LatencyScalp on your own VPS over SSH: an x86_64 Ubuntu 24.04 server with systemd, Python 3, SSH, root or passwordless sudo and at least 5 GiB free disk. For the one-command hosted install, see the [README](../README.md#one-click-hosting).

The installer starts only the dashboard and supervisor, never the trading engine. Stop any desktop engine on the same Kalshi account before starting the VPS engine: separate ledgers cannot coordinate. Your Pinnodds plan must include SSE.

## 1. Build and publish an image

```sh
docker build --build-arg RELEASE_VERSION=vps-1 -t YOUR_REGISTRY/latencyscalp:vps-1 .
docker push YOUR_REGISTRY/latencyscalp:vps-1
docker inspect --format '{{index .RepoDigests 0}}' YOUR_REGISTRY/latencyscalp:vps-1
```

Use the digest form `YOUR_REGISTRY/latencyscalp@sha256:...`; tags are rejected. For a private registry, log Docker on the VPS in first. Or use the [approved release pipeline](#8-approved-release-pipeline).

## 2. Check SSH and install

Verify the server's host-key fingerprint through the provider console and add it to a `known_hosts` file. SSH and sudo must work without a password prompt.

```sh
python scripts/vps.py check --host SERVER --user ubuntu --identity ~/.ssh/vps_key --known-hosts ~/.ssh/known_hosts
python scripts/vps.py install --host SERVER --user ubuntu --identity ~/.ssh/vps_key --known-hosts ~/.ssh/known_hosts --image YOUR_REGISTRY/latencyscalp@sha256:DIGEST
```

In PowerShell, put the four options in an array (`$sshArgs = @('--host', 'SERVER', '--user', 'ubuntu', '--identity', 'PATH_TO_KEY', '--known-hosts', 'PATH_TO_KNOWN_HOSTS')`) and pass `@sshArgs`. Below, `...` stands for them. Docker is installed if missing. Jobs survive SSH disconnects: after one, run `status` rather than starting again.

## 3. Credentials

Simplest: enter them in the VPS dashboard's **Connections** after installing. To carry over saved desktop connections:

```sh
python scripts/vps.py export-connections --connections kalshi_production,pinnodds,sportsmeld --output connections.json
python scripts/vps.py install ... --image YOUR_REGISTRY/latencyscalp@sha256:DIGEST --credentials connections.json
```

The export contains real secrets: keep it private and delete it after the import. Credentials only in `.env` are not exported. On the VPS they are files readable only by the app (mode 0600), not encrypted, so keep the host and its backups private.

## 4. Open the dashboard

```sh
python scripts/vps.py set-admin ...
python scripts/vps.py tunnel ...
```

`set-admin` asks for a username and password (12+ characters) and sends only the hash; run it again to reset the password. Keep the tunnel open and visit `http://127.0.0.1:18080`. Test Connections, start Shadow paused, and check books, Pinnodds access and reconciliation before resuming. `python scripts/vps.py check-connections ...` runs the same read-only checks from your terminal.

## 5. Status, updates and recovery

```sh
python scripts/vps.py status ...
python scripts/vps.py update ... --image YOUR_REGISTRY/latencyscalp@sha256:NEW_DIGEST --drain --timeout 300
python scripts/vps.py rollback ...
```

`--drain` shuts a running engine down safely first; without it, a running engine blocks maintenance. Updates back up data and credentials, migrate the ledgers and restart the dashboard and supervisor with the engine stopped. Rollback never restores an old ledger; if the previous image can't read the current one, services stay stopped and `status` reports `needs_attention`. Never delete a ledger to get past a migration error.

Logs: `sudo docker compose -f /opt/latencyscalp/compose.yml logs`; the last job result is `/opt/latencyscalp/job.json`. Treat logs as sensitive. After a reboot only the dashboard and supervisor return; resolve exposure before rebooting.

## 6. Backups

```sh
python scripts/vps.py backup ... --drain --timeout 300
python scripts/vps.py fetch-backup ... --backup-name NAME_FROM_BACKUP.tar.gz --output protected-backup.tar.gz
```

Backups go to `/var/backups/latencyscalp` and include credentials: encrypt downloaded archives. There is no automatic schedule or retention. Restoring is manual: stop all writers, keep the current data, check the archive's integrity, reconcile with Kalshi, then resume. Never replace a ledger holding newer real trades with an older snapshot.

## 7. Deployment page

The desktop dashboard's **Setup → Deployment** page (tick **I use a VPS**) does all of this through the UI: check the server, install an approved release with chosen connections and settings, update, back up, roll back and check connections. Each job is reviewed, confirmed with your password and audited. Closing the browser doesn't cancel a job; after an **unconfirmed** result use **Check remote status** before retrying. Run `set-admin` and the tunnel from your terminal afterwards.

## 8. Approved release pipeline

The **VPS approved release** GitHub Actions workflow, run manually on `main`, runs the tests, builds the image, tests install, backup, update and rollback on a disposable runner, then pushes the image to `ghcr.io/OWNER/REPOSITORY/vps` and attaches `releases.json` to a GitHub Release.

1. Configure the **vps-release** GitHub environment with the reviewers you want.
2. Make the GHCR package public, or give the VPS a scoped pull credential.
3. Run the workflow, download `releases.json`, check its commit and digest, and put it at `data/releases.json` (or `VPS_RELEASE_CATALOG`) on the desktop dashboard host. Installing it is your approval.

Before relying on a VPS, do a real install on a disposable server, run Shadow with real feeds, then test live under the normal readiness gates. `bash scripts/smoke_vps.sh YOUR_BUILT_IMAGE` smoke-tests an image on a disposable Docker host.
