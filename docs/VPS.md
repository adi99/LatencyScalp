# VPS installation and release workflow — milestones A–E

This implements a complete application image, protected file credentials, an SSH installer, offline backups, guarded updates/rollback, a Deployment page and a manually triggered release pipeline. It does not create cloud servers. The pipeline publishes Linux amd64 images for an x86_64 Ubuntu 24.04 VPS with systemd, Python 3, SSH, and root or passwordless sudo. At least 5 GiB free disk is required; size CPU/RAM after measuring your market subscriptions.

The installer NEVER starts a trading engine or resumes entries. The dashboard and supervisor start; select Shadow and Start engine paused in Operations afterwards. Stop the desktop writer before enabling a VPS writer on the same account: separate local SQLite ledgers do not coordinate writers across machines. Your Pinnodds plan must include SSE. Deployment success does not certify feed access, reconciliation, latency evidence, or trading readiness.

## 1. Build and publish an image on a Docker-enabled machine

The Dockerfile builds the frontend with npm ci and packages it with the pinned Python dependencies. Existing engine-only deployments retain their default command. The VPS Compose file selects the managed service entry point instead.

```sh
docker build --build-arg RELEASE_VERSION=vps-1 -t YOUR_REGISTRY/latencyscalp:vps-1 .
docker push YOUR_REGISTRY/latencyscalp:vps-1
docker inspect --format '{{index .RepoDigests 0}}' YOUR_REGISTRY/latencyscalp:vps-1
```

Use the resulting `YOUR_REGISTRY/latencyscalp@sha256:...` value. Mutable tags are rejected. For a private registry, authenticate Docker on the VPS beforehand using an appropriately scoped pull credential; the installer does not transfer registry logins. Publish for the VPS CPU architecture.

## 2. Verify SSH access

Obtain the server's SSH host-key fingerprint from the VPS console or provider through a trusted channel. Establish a known_hosts entry and compare that fingerprint before proceeding. The CLI requires an explicit known-hosts file and uses StrictHostKeyChecking=yes, BatchMode=yes, and an explicit identity. It never accepts a changed key automatically. SSH and sudo must work without an interactive password prompt.

The examples below use shell variables for readability (in PowerShell use `$sshArgs = @('--host', 'SERVER', '--user', 'ubuntu', '--identity', 'PATH_TO_KEY', '--known-hosts', 'PATH_TO_KNOWN_HOSTS')`, then `python scripts/vps.py check @sshArgs`).

```sh
python scripts/vps.py check --host SERVER --user ubuntu --identity ~/.ssh/vps_key --known-hosts ~/.ssh/known_hosts
python scripts/vps.py install --host SERVER --user ubuntu --identity ~/.ssh/vps_key --known-hosts ~/.ssh/known_hosts --image YOUR_REGISTRY/latencyscalp@sha256:DIGEST
```

The installer uses Ubuntu's signed package repositories (`docker.io`, `docker-compose-v2`) if Docker is absent. Existing installations must already provide a functioning `docker compose`. It does not change firewall rules or disable SSH protections.

SSH uploads a private temporary bundle. Mutating jobs run under a transient systemd service and survive SSH disconnects. Reconnect with `status` rather than launching another update. A root-side lock prevents concurrent mutations. Repeating installation with the same image preserves data; use `update` to change images. If a partially completed installation already started its managed container, repeating the same install verifies and records that installation.

## 3. Credentials

Preferred first setup: deploy without credentials, open the private dashboard, and enter credentials in Connections. Select file as the provider on the VPS; this is the initial default.

Optional desktop migration exports ONLY explicitly selected saved Connections:

```sh
python scripts/vps.py export-connections --connections kalshi_production,pinnodds,sportsmeld --output connections.json
python scripts/vps.py install --host SERVER --user ubuntu --identity ~/.ssh/vps_key --known-hosts ~/.ssh/known_hosts --image YOUR_REGISTRY/latencyscalp@sha256:DIGEST --credentials connections.json
```

The export contains actual secrets, including selected uploaded private keys. It refuses to overwrite a file, uses mode 0600 on POSIX, and must be kept in a private directory on Windows. Environment-only credentials are not automatically exported: first save them in Connections or enter them on the VPS. Existing Windows keyring references and Windows key paths are not copied as usable server credentials; the export includes the selected key material and import creates server-local key files. Custom feed plan settings are carried with the export.

Transfers use SSH; secrets never appear in command arguments, image layers or deployment progress output. The root-side controller removes uploaded credential input after the job finishes. Delete your local export after verifying import. An interrupted import can resume with the exact same export; different input is refused. Rotate existing credentials through Connections rather than rerunning an initial import.

VPS credential files are mode 0600 in a 0700 directory, owned by UID/GID 10001. They are protected by filesystem permissions, not encrypted at rest. The application can read/write its own credential store. Host root can access it. Keep the host and backups private.

## 4. Open the dashboard

```sh
python scripts/vps.py tunnel --host SERVER --user ubuntu --identity ~/.ssh/vps_key --known-hosts ~/.ssh/known_hosts
```

Keep that terminal open and visit `http://127.0.0.1:18080`. Local port 18080 avoids a collision with the desktop dashboard. Before the first sign-in, create the dashboard admin account from your own machine:

```sh
python scripts/vps.py set-admin --host SERVER --user ubuntu --identity ~/.ssh/vps_key --known-hosts ~/.ssh/known_hosts
```

It asks for a username and a password of at least 12 characters locally and sends only the scrypt hash over SSH during setup. Open the tunnel URL and sign in with that username and password. The desktop administrator account is not copied to the VPS, and the internal control-plane token cannot be used to log in. Run `set-admin` again to reset a forgotten password; the dashboard picks up the change within seconds and signs existing sessions out. Until an account exists, sign-in explains that one is needed. All three application ports bind to loopback on the Linux host; none are published publicly. VPS Compose uses host networking to preserve the existing local supervisor/engine architecture. Tailscale Serve may be configured separately to proxy localhost:8080; automated Tailscale enrollment and public-domain HTTPS are not included.

Check Connections using its existing authenticated provider tests. These can consume API quota. Start Shadow paused and inspect Operations/readiness for actual book reception, Pinnodds entitlement, and reconciliation. The existing Production Resume latency check remains in force.

Alternatively, `python scripts/vps.py check-connections ...` runs explicit read-only checks for the selected venues' saved connections. It reports missing credentials and Pinnodds SSE entitlement separately; it does not open a second stream or place orders. The server `check` command reports OS clock synchronization; it does not fabricate the measured offset evidence required by the live latency gate.

## 5. Status, updates and recovery

Use the same SSH options with each command:

```sh
python scripts/vps.py status ...
python scripts/vps.py update ... --image YOUR_REGISTRY/latencyscalp@sha256:NEW_DIGEST
python scripts/vps.py update ... --image YOUR_REGISTRY/latencyscalp@sha256:NEW_DIGEST --drain --timeout 300
python scripts/vps.py rollback ...
```

Here `...` means the explicit `--host`, `--user`, `--identity`, and `--known-hosts` options shown above, not literal command text.

Without `--drain`, an active engine or pending commands block maintenance. With it, the controller requests a controlled shutdown and waits for the engine lock and control port to clear. Request acknowledgement alone is insufficient. Timeout or uncertain state leaves the existing service available to manage exposure. A maintenance marker blocks new engine starts while deployment is running.

Once stopped, the controller backs up data and credentials, runs offline migration for BOTH live and shadow ledgers, deploys the target image, and verifies dashboard/supervisor availability with the engine stopped. No deployment resumes entries. The engine's loopback health and trading readiness remain separate.

Failed updates attempt to restart the previous image only after it validates the CURRENT ledger schema. Explicit rollback likewise checks compatibility and never restores an old ledger. If compatibility fails, services remain stopped and status reports needs_attention; inspect the protected data and backup before further action. Never delete a ledger to bypass migration errors.

Updates record a durable intent before stopping services. After an interruption, `status` acquires the deployment lock when available, verifies the actual running image and its schema, and reconciles the recorded release. It clears an abandoned maintenance marker only after confirming the engine is stopped. An active deployment keeps its marker. If services are stopped or recovery cannot be verified, status reports `needs_attention` and keeps the marker; retrying maintenance can restore the previous image only after its schema check passes. Status never starts services or the trading engine.

The remote upload and launch share one SSH command. Extraction or sudo failures clean up the uploaded bundle; a launched systemd service owns cleanup through completion, including controller failures. Cleanup after a launch error preserves the bundle when the unit is active, queued, or its state cannot be determined.

Application logs: `sudo docker compose -f /opt/latencyscalp/compose.yml logs` with BOT_IMAGE set to the installed digest. Container logs rotate at 10 MiB, three files. The controller stores its last result in `/opt/latencyscalp/job.json`. Command failures intentionally suppress raw subprocess output because it may contain credentials; inspect service logs locally. Treat them as sensitive.

After a VPS reboot only the dashboard and supervisor return. Engine restart and entry permission remain explicit. Container termination requests safe engine shutdown, but Docker's ten-minute stop grace is ultimately finite: use the controller's drain checks for planned maintenance. Unresolvable exposure must be handled before rebooting or force-stopping the VPS.

## 6. Backups and off-host copies

```sh
python scripts/vps.py backup ... --drain --timeout 300
python scripts/vps.py fetch-backup ... --backup-name 20261019T120000Z-01234567.tar.gz --output protected-backup.tar.gz
```

Use the exact name returned by backup, not the example. Backups stop the application after confirming the engine is stopped, snapshot SQLite with its backup API, verify integrity, and archive settings, credentials and deployment metadata. Dashboard services then restart; entries remain off. Archives are root-only under `/var/backups/latencyscalp` and are never overwritten. Downloaded archives contain credentials: encrypt them using your organization's storage tooling before off-site storage. Automatic scheduling, remote storage integration and retention deletion are not enabled; monitor disk usage and retain copies deliberately.

Restoration is an operator recovery procedure, not an automatic rollback: stop all writers, preserve current data, inspect the archive and SQLite integrity, restore into a separate recovery directory, match a compatible image, set ownership to 10001, reconcile venue state, and only then resume. Never replace a ledger that contains newer real trades with an older snapshot.

## 7. Deployment page (milestone D)

Open **Deployment** in the desktop dashboard. Enter the server, SSH user, and absolute paths to the identity and known_hosts files **on the machine running this dashboard**. The page does not upload an SSH key or trust an unknown host. Review the displayed SHA-256 fingerprints against the provider console.

1. Review and run **Check server prerequisites**. A successful check for the exact target and trust file is required within 30 minutes of maintenance.
2. Select **Install**, an approved immutable release, Kalshi/Polymarket/both, and the saved connections to transfer. Saved strategy overrides transfer too; the local revision is shown for review. The remote secret provider is always file-backed. Initial mode is Shadow and the engine remains stopped.
3. Review the destination, fingerprints, revision and credential selection, tick confirmation, and confirm your dashboard password. Changed settings or SSH trust invalidate the review. Reviews expire after five minutes and can only be submitted once.
4. Follow the persistent job history. Remote phases refresh while maintenance runs. Closing the browser does not cancel the job. A dashboard restart or lost SSH response produces **unconfirmed**, never automatic success or automatic resubmission. Use **Check remote status** to inspect the controller's recorded outcome before retrying.
5. Create the remote administrator with `python scripts/vps.py set-admin ...`, open the shown SSH tunnel, and visit `http://127.0.0.1:18080`. Tunnel and account setup commands run in your terminal. The Deployment page does not keep a tunnel process or collect the new administrator password.

The same page provides update, backup, rollback and read-only connection checks. Check history explicitly distinguishes local command completion from returned remote job state and engine readiness. Remote exposure is labelled unmeasured: inspect remote Operations before selecting controlled shutdown. Without that selection an active or uncertain engine blocks maintenance. Neither approach automatically resumes trading.

Only allowlisted structured remote facts enter history. Raw SSH/Docker output, exception text, credentials and account identifiers are excluded. History is persisted beside dashboard settings in `deployment-jobs.db`; the page shows the latest 100 jobs. SSH private key **paths**, host fingerprints and connection **names** are configuration, not key contents. Access requires the existing dashboard session; submitting any remote job additionally requires password confirmation and creates a journal audit record.

## 8. Approved release pipeline (milestone E)

The **VPS approved release** GitHub Actions workflow is manually dispatched on `main`. It runs backend tests and recovery drills, dashboard tests/build/browser tests, builds the complete image, tests startup/restart, then tests the root controller's idempotent install, backup, update and rollback on a disposable Ubuntu runner with an isolated local registry. No exchange credentials or trading engine are used.

Only after verification does the `publish` job load the exact tested image artifact, push it to `ghcr.io/OWNER/REPOSITORY/vps`, and attach `releases.json` to a commit-specific GitHub Release. Both Docker base images and workflow actions are pinned. The manifest contains the full source SHA, immutable image digest, Linux amd64 platform, build verification declarations and migration policy. Runtime schema checks remain authoritative; the manifest does not promise arbitrary downgrade compatibility.

Repository setup:

- Configure the GitHub environment **vps-release** with the reviewers/branch protection appropriate for release approval.
- Allow the workflow to write packages and releases. Ensure the GHCR package is publicly pullable or configure a scoped pull credential on the VPS before installation.
- Run the workflow on committed `main`. Download the manifest from that verified release, inspect its source commit/digest, and place it at `data/releases.json` or the absolute path in `VPS_RELEASE_CATALOG` on the desktop dashboard host. A catalog can retain multiple approved release entries.

Catalog import is an explicit local approval step, not an automatic trust of arbitrary registry tags or remote URLs. The page rereads it and revalidates release approval at submission. No fake release is bundled; the selector remains empty until a real verified manifest is installed. The pipeline is implemented but has not been dispatched in this local session.

## Verification boundary

Unit/regression tests mock remote commands and cover credential persistence, strict SSH options, paused maintenance, acknowledgement versus completed shutdown, consistent WAL backups, and schema-checked rollback. The desktop workspace used for implementation has no Docker binary. A real image build, Linux permission/symlink checks, reboot tests and a disposable Ubuntu VPS installation are required before production use. Do those with Shadow and real feeds first, then test live execution separately under existing readiness gates.

On a disposable Linux Docker host, run `bash scripts/smoke_vps.sh YOUR_BUILT_IMAGE` to check frontend/service availability, username/password login before and after restart, rejection of the old login-code payload, session-key enforcement, logout, persisted admin credentials and the absence of an automatically started engine. It creates a random disposable administrator only in the fresh test container. The manually triggered GitHub Actions workflow **VPS image smoke** builds the image and runs these checks plus Linux file-permission validation. The approved-release workflow runs the same login checks before publishing. These Docker checks have not been executed by the local implementation session. Use a dedicated host without other services on ports 8080, 9090 or 9091.
