# VPS installation and releases

Install LatencyScalp on an existing VPS over SSH, with protected credential files, offline backups, guarded updates and rollback, and an approved-release pipeline. Creating the server is up to you. Images are Linux amd64 for an x86_64 Ubuntu 24.04 VPS with systemd, Python 3, SSH, root or passwordless sudo, and at least 5 GiB free disk; size CPU and RAM after measuring your market subscriptions.

The installer never starts the trading engine or resumes entries: only the dashboard and supervisor start, and you start Shadow, paused, from Home. Stop any desktop engine on the same Kalshi account before starting the VPS engine, because separate SQLite ledgers cannot coordinate writers across machines. Your Pinnodds plan must include SSE. A successful deployment does not prove feed access, reconciliation, latency evidence or trading readiness.

## 1. Build and publish an image

The Dockerfile builds the dashboard and packages it with the pinned Python dependencies.

```sh
docker build --build-arg RELEASE_VERSION=vps-1 -t YOUR_REGISTRY/latencyscalp:vps-1 .
docker push YOUR_REGISTRY/latencyscalp:vps-1
docker inspect --format '{{index .RepoDigests 0}}' YOUR_REGISTRY/latencyscalp:vps-1
```

Use the resulting `YOUR_REGISTRY/latencyscalp@sha256:...`; tags are rejected. For a private registry, log Docker on the VPS in with a scoped pull credential first; the installer does not transfer registry logins. Or use the [approved release pipeline](#8-approved-release-pipeline).

## 2. Check SSH and install

Get the server's host-key fingerprint from the provider console through a trusted channel, add it to a `known_hosts` file and compare. The CLI requires that file and an explicit identity, uses strict host-key checking and never accepts a changed key. SSH and sudo must work without a password prompt.

```sh
python scripts/vps.py check --host SERVER --user ubuntu --identity ~/.ssh/vps_key --known-hosts ~/.ssh/known_hosts
python scripts/vps.py install --host SERVER --user ubuntu --identity ~/.ssh/vps_key --known-hosts ~/.ssh/known_hosts --image YOUR_REGISTRY/latencyscalp@sha256:DIGEST
```

In PowerShell, put the options in an array (`$sshArgs = @('--host', 'SERVER', '--user', 'ubuntu', '--identity', 'PATH_TO_KEY', '--known-hosts', 'PATH_TO_KNOWN_HOSTS')`) and pass `@sshArgs`. Later commands write `...` for these four options.

If Docker is missing it is installed from Ubuntu's repositories (`docker.io`, `docker-compose-v2`); an existing install must provide `docker compose`. Firewall and SSH settings are not changed. Jobs run as a systemd service, survive SSH disconnects and are locked against running twice: after a disconnect, use `status` rather than starting again. Repeating an install with the same image keeps data; use `update` to change images.

## 3. Credentials

Simplest: install without credentials, open the VPS dashboard and enter them in Connections (the file provider is the default on the VPS).

To carry over saved desktop Connections, export only the ones you choose:

```sh
python scripts/vps.py export-connections --connections kalshi_production,pinnodds,sportsmeld --output connections.json
python scripts/vps.py install ... --image YOUR_REGISTRY/latencyscalp@sha256:DIGEST --credentials connections.json
```

The export contains the real secrets, including uploaded private keys, and never overwrites a file; keep it in a private directory and delete it after the import is verified. Credentials only in `.env` are not exported. Feed plan settings travel with it. Secrets go over SSH only, never in command arguments, image layers or progress output. An interrupted import resumes with the same file. Rotate credentials later through Connections, not by importing again.

On the VPS, credential files are mode 0600 in a 0700 directory owned by UID/GID 10001: protected by permissions, not encrypted. Host root can read them, so keep the host and its backups private.

## 4. Open the dashboard

Create the VPS admin account from your own machine (it asks for a username and a password of at least 12 characters, and sends only the hash), then open the tunnel:

```sh
python scripts/vps.py set-admin ...
python scripts/vps.py tunnel ...
```

Keep the tunnel open and visit `http://127.0.0.1:18080` (18080 avoids the desktop dashboard's port). The desktop account is not copied. Run `set-admin` again to reset a forgotten password; existing sessions are signed out within seconds. All application ports bind to loopback on the VPS. You can put Tailscale Serve in front of `localhost:8080` yourself; public HTTPS is not set up.

Test Connections (this can use API quota), start Shadow paused and check Operations for book reception, Pinnodds access and reconciliation. `python scripts/vps.py check-connections ...` runs the same read-only checks for the connections live trading needs, without opening a second stream or placing orders. The server `check` reports OS clock synchronization but does not produce the clock evidence the live latency gate needs ([LATENCY.md](LATENCY.md#calibrated-budgets)).

## 5. Status, updates and recovery

```sh
python scripts/vps.py status ...
python scripts/vps.py update ... --image YOUR_REGISTRY/latencyscalp@sha256:NEW_DIGEST
python scripts/vps.py update ... --image YOUR_REGISTRY/latencyscalp@sha256:NEW_DIGEST --drain --timeout 300
python scripts/vps.py rollback ...
```

Without `--drain`, a running engine or pending commands block maintenance. With it, the engine is shut down safely first; if that times out or is uncertain, the running service is left to manage exposure. Then the controller backs up data and credentials, migrates both the live and shadow ledgers, deploys the image and checks the dashboard and supervisor, with the engine stopped. Nothing resumes entries.

A failed update restarts the previous image only if it accepts the current ledger schema; rollback checks the same and never restores an old ledger. If it doesn't, services stay stopped and status reports `needs_attention`: inspect the data and backup first, and never delete a ledger to get past a migration error. After an interruption, `status` checks the running image and schema, reconciles the recorded release and clears the maintenance marker only once the engine is confirmed stopped. It never starts services or the engine.

Logs: `sudo docker compose -f /opt/latencyscalp/compose.yml logs` with `BOT_IMAGE` set to the installed digest (rotated at 10 MiB, three files). The last job result is in `/opt/latencyscalp/job.json`. Command failures hide raw output because it may contain credentials; treat logs as sensitive.

After a reboot only the dashboard and supervisor return. Stopping the container asks the engine to shut down safely, but Docker's ten-minute grace is finite: use `--drain` for planned maintenance and resolve exposure before rebooting.

## 6. Backups

```sh
python scripts/vps.py backup ... --drain --timeout 300
python scripts/vps.py fetch-backup ... --backup-name 20261019T120000Z-01234567.tar.gz --output protected-backup.tar.gz
```

Use the name `backup` returns. A backup confirms the engine is stopped, snapshots SQLite, checks integrity and archives settings, credentials and deployment metadata into `/var/backups/latencyscalp` (root-only, never overwritten); the dashboard then restarts with entries off. Downloaded archives contain credentials: encrypt them before storing them elsewhere. There is no automatic schedule, remote storage or retention, so watch disk use.

Restoring is a manual recovery: stop all writers, keep the current data, check the archive and its SQLite integrity, restore into a separate directory, use a compatible image, set ownership to 10001, reconcile with Kalshi, and only then resume. Never replace a ledger holding newer real trades with an older snapshot.

## 7. Deployment page

The desktop dashboard's **Setup → Deployment** page (tick **I use a VPS**) does the same through the UI. Enter the server, SSH user and absolute paths to the identity and `known_hosts` files on the machine running the dashboard; nothing is uploaded or trusted automatically. Compare the shown fingerprints with the provider console.

1. Run **Check server prerequisites**. Maintenance needs a successful check of the same target and trust file within 30 minutes.
2. Choose **Install**, an approved release and the saved connections to transfer. Saved strategy overrides go too. The VPS uses file-backed secrets, starts in Shadow and leaves the engine stopped.
3. Review the destination, fingerprints, settings revision and credentials, tick confirmation and re-enter your password. A review expires after five minutes, works once, and is invalidated by changed settings or SSH trust.
4. Follow the job history. Closing the browser doesn't cancel a job. A dashboard restart or lost response shows **unconfirmed**, never success or a resubmission; use **Check remote status** before retrying.
5. Run `set-admin` and the tunnel from your terminal as in section 4.

The page also offers update, backup, rollback and read-only connection checks. Remote exposure is shown as unmeasured, so check the remote dashboard's Home before choosing a controlled shutdown. History (latest 100 jobs, in `deployment-jobs.db`) keeps only structured facts, never raw output, credentials or account IDs. Every remote job needs your password and is recorded in the audit journal.

## 8. Approved release pipeline

The **VPS approved release** GitHub Actions workflow, run manually on `main`, runs the backend tests and recovery drills, the dashboard tests and build, builds the image, tests startup and restart, and tests install, backup, update and rollback on a disposable Ubuntu runner with a local registry, without credentials or a trading engine. Only then does `publish` push that exact image to `ghcr.io/OWNER/REPOSITORY/vps` and attach `releases.json` (source commit, image digest, platform, migration policy) to a GitHub Release. Base images and actions are pinned.

Setup:

- Configure the **vps-release** GitHub environment with the reviewers and branch protection you want for approval.
- Let the workflow write packages and releases, and make the GHCR package public or give the VPS a scoped pull credential.
- Run the workflow on `main`, download `releases.json` from the release, check its commit and digest, and put it at `data/releases.json` (or the path in `VPS_RELEASE_CATALOG`) on the desktop dashboard host. A catalog can hold several releases.

Installing the catalog is your approval; the page never trusts registry tags or URLs on its own, and the release selector is empty until a verified manifest is installed.

## Before production

Tests mock the remote commands. Before relying on a VPS, do a real image build and a disposable Ubuntu install, including reboot tests, then run Shadow with real feeds, then test live execution under the normal readiness gates.

On a disposable Docker host with nothing else on ports 8080, 9090 or 9091, `bash scripts/smoke_vps.sh YOUR_BUILT_IMAGE` checks the dashboard and services, sign-in before and after a restart, session enforcement, logout, the stored admin account and that no engine starts on its own. The manual **VPS image smoke** workflow runs the same checks plus Linux file permissions, and the release workflow runs the sign-in checks before publishing.