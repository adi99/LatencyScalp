# Secrets and deployment runbook

Production credentials never belong in `.env`, command-line arguments, images, or
ordinary logs. The bot supports two production-safe sources:

- `SECRET_PROVIDER=file` reads values from read-only container/Kubernetes secret
  mounts. Set `<NAME>_FILE` to the mount path. A cloud secret manager should be
  connected through its CSI driver or sidecar so the application receives the same
  file interface without vendor-specific code.
- `SECRET_PROVIDER=keyring` reads entries from the operating-system credential store
  under service `latencyscalp`. The entry name is the same as the environment name.

`environment` remains available for local replay, shadow, and demo development, but
configuration validation rejects it in live mode. Mounted secret files must be mode
`0600` or stricter on POSIX systems. The formatter redacts registered values, bearer
tokens, connection-string passwords, key-like fields, private-key blocks, and private
key paths.

## Credential separation and rotation

Use different Kalshi credentials for `KALSHI_DEMO_*` and `KALSHI_PROD_*`. Monitoring
standbys select `KALSHI_PROD_READ_ONLY_*` and must set `KALSHI_KEY_ACCESS=read_only`;
writers set `KALSHI_KEY_ACCESS=trading`. Apply the narrowest account/subaccount
permissions the exchange supports.

For Polymarket, prefer a session key over the wallet's owner key: it can place and
cancel CLOB orders but never withdraw, and it can be revoked. Create it with
`python scripts/polymarket_session_key.py create`, which stores it in the OS credential
store (or with `--store file` under `data/private-keys/`, used with `SECRET_PROVIDER=file`
and `POLYMARKET_SESSION_KEY_FILE`), then remove the owner key from the trading machine.
Session keys expire after 180 days: create a replacement and revoke the old one with
`revoke --address 0x…` before expiry. Trade from a dedicated wallet.

Rotate an API key as follows:

1. Create a replacement in the same environment with the minimum required access.
2. Store it as a new secret-manager version or new mount, preserving the old version.
3. Run replay and shadow gates with the candidate, then authenticate and reconcile a
   standby using the new key.
4. Promote through demo and tiny production. Drain/pause the existing writer before
   switching the production mount atomically and restarting it.
5. Confirm authentication, feed health, and a zero-discrepancy reconciliation before
   revoking the old key. Roll the mount back to the previous version on any failure.

Never print a key ID fragment, private-key path, secret mount name, or secret value in
an incident ticket. Refer to the secret version identifier from the secret manager.

## Immutable build and promotion

Install only from the hashed lock:

```sh
python -m pip install --require-hashes -r requirements.lock
```

The Kalshi SDK is deliberately fixed at `3.30.0` (`kalshi-python-async`) and the Polymarket
SDK at `0.12.0` (`polymarket-client`). To upgrade either, change the exact version
in `requirements.txt`, regenerate `requirements.lock` with the documented `uv pip
compile` command in its header, run all tests plus replay/shadow qualification, and
review the generated client diff before merging.

Build and publish an image, then promote the exact registry digest—not a tag:

```sh
python scripts/deploy.py replay registry.example/latencyscalp@sha256:<64-hex-digest>
python scripts/deploy.py shadow registry.example/latencyscalp@sha256:<64-hex-digest>
python scripts/deploy.py demo registry.example/latencyscalp@sha256:<64-hex-digest>
python scripts/deploy.py tiny_production registry.example/latencyscalp@sha256:<64-hex-digest>
```

Promotion is strictly `replay -> shadow -> demo -> tiny_production -> production`.
Each step runs migrations and requires consecutive healthy status responses. Replay
requires `smoke_ok`; later stages require readiness and a completed/recoverable,
zero-discrepancy reconciliation. Failure automatically redeploys the last-known-good
image and stage and records the rejected digest in `.deploy/state.json`.

CI verifies hashed dependencies and digest-pinned bases, runs the migration and startup
smoke tests, then enforces the unit and coverage gates. Back up the ledger before a
schema change; migrations must remain backward-compatible with the last-known-good
image so an automatic rollback remains safe.

## SQLite storage and backups

Every mode uses a persistent local SQLite ledger. The Compose files set
`LEDGER_DATABASE_URL=sqlite+aiosqlite:////app/data/ledger.db` and bind-mount
`./data:/app/data`. There is no database server or database-password secret.
For a direct Python launch, the default is the project's `data/ledger.db`.
Keep `data` and `logs` writable by the container user.

Use one trading host per account and the same file for every local instance.
The database lease still rejects a second active writer. A copy of the file on
another host cannot provide shared ownership protection. Use local storage;
network shares and file-sync folders are unsupported.

Before upgrading an existing schema, stop/drain the writer and wait for its lease
release or expiry, then run `python scripts/migrate.py` (or run that command in a
one-off bot container). It refuses an active writer, saves an integrity-checked
snapshot under `data/backups`, and creates any missing tables. Existing fills,
positions, accounting, and event history are retained. A ledger in an older or
unknown schema is rejected without replacing records; it is not converted. The deployment controller's
migration step also requires the old writer to have been stopped first.

For routine online backups:

```sh
python scripts/backup_ledger.py
# Or choose a new output path:
python scripts/backup_ledger.py --output data/backups/manual-backup.db
```

The backup API includes committed records still in the WAL. Do not copy only the
live `.db` file or remove its `-wal`/`-shm` companions. Copy completed snapshots to
separate storage. To restore, stop all instances, preserve the current database
and its companion files, put the verified backup at the configured path, migrate
if necessary, and let startup reconcile with the exchanges before entries resume.

Old PostgreSQL deployments must export and verify their history before switching
the URL; changing configuration alone does not transfer records. The application
now rejects PostgreSQL URLs. Removing its Compose service does not delete an
existing PostgreSQL Docker volume; retain that volume until migration is verified.
