"""Create, list or revoke a Polymarket session key for the bot.

A session key is a separate signing key that your Polymarket Deposit Wallet
authorizes to trade on its behalf. It can place and cancel CLOB orders but can
never withdraw funds, and its authorization expires after 180 days. Running the
bot with a session key keeps your wallet's owner key off the trading machine.

https://docs.polymarket.com/trading/session-keys

Commands:

    python scripts/polymarket_session_key.py create   # new key, authorized for CLOB trading
    python scripts/polymarket_session_key.py list     # active session keys and expiry
    python scripts/polymarket_session_key.py revoke --address 0x...

Every command signs as the wallet owner and needs Builder API credentials
(Polymarket requires them for wallet transactions). Secrets are never accepted
as command-line arguments. They are read from these environment variables when
set, otherwise prompted for without echo:

    POLYMARKET_OWNER_PRIVATE_KEY
    POLYMARKET_BUILDER_API_KEY, POLYMARKET_BUILDER_API_SECRET, POLYMARKET_BUILDER_API_PASSPHRASE

``create`` stores the new session key before authorizing it, so an interruption
can never leave an authorized key that you do not have:

- ``--store dashboard`` (default): saved in the OS credential store as the
  dashboard's "Polymarket session key" connection, with the wallet address
  saved as a setting. A saved wallet private key is left in place; when both
  exist the bot signs with the session key.
- ``--store file``: written to a new file under ``data/private-keys/`` with
  owner-only permissions; point ``POLYMARKET_SESSION_KEY_FILE`` at it and use
  ``SECRET_PROVIDER=file``.

The session key is never printed.
"""

from __future__ import annotations

import argparse
import asyncio
import getpass
import os
import sys
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, Optional

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

SECRET_PROMPTS = {
    "POLYMARKET_OWNER_PRIVATE_KEY": "Wallet owner private key (hidden): ",
    "POLYMARKET_BUILDER_API_KEY": "Builder API key (hidden): ",
    "POLYMARKET_BUILDER_API_SECRET": "Builder API secret (hidden): ",
    "POLYMARKET_BUILDER_API_PASSPHRASE": "Builder API passphrase (hidden): ",
}
SCOPES = ("CLOB", "ALL")


def read_secrets(environ=os.environ, prompt: Callable[[str], str] = getpass.getpass) -> Dict[str, str]:
    """Owner key and Builder credentials from the environment or hidden prompts."""
    values = {}
    for name, question in SECRET_PROMPTS.items():
        value = (environ.get(name) or "").strip() or prompt(question).strip()
        if not value:
            raise SystemExit(f"{name} is required")
        values[name] = value
    return values


async def owner_client(secrets: Dict[str, str], wallet: Optional[str], factory=None):
    """Authenticated client acting as the Deposit Wallet owner."""
    if factory is None:
        from polymarket import AsyncSecureClient, BuilderApiKey

        def factory(**kwargs):
            return AsyncSecureClient.create(
                api_key=BuilderApiKey(
                    key=secrets["POLYMARKET_BUILDER_API_KEY"],
                    secret=secrets["POLYMARKET_BUILDER_API_SECRET"],
                    passphrase=secrets["POLYMARKET_BUILDER_API_PASSPHRASE"],
                ),
                **kwargs,
            )
    return await factory(private_key=secrets["POLYMARKET_OWNER_PRIVATE_KEY"], wallet=wallet)


def new_session_key() -> tuple[str, str]:
    """A fresh EVM keypair: (private key as 0x-hex, checksummed address)."""
    from eth_account import Account

    account = Account.create()
    return "0x" + account.key.hex().removeprefix("0x"), account.address


def store_in_file(private_key: str, directory: Path) -> Path:
    from src.dashboard.private_keys import protect_directory

    if directory.is_symlink() or (directory.exists() and directory.resolve() != directory.absolute()):
        raise SystemExit("data/private-keys must be a local directory without links")
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    protect_directory(directory)
    path = directory / f"polymarket-session-{uuid.uuid4().hex}.key"
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        handle.write(private_key)
        handle.flush()
        os.fsync(handle.fileno())
    return path.resolve()


def store_in_dashboard(private_key: str, wallet: str, store=None) -> None:
    from src.dashboard.preferences import Preferences

    store = store or Preferences()
    store.save_credential(
        "polymarket_session", {"POLYMARKET_SESSION_KEY": private_key, "POLYMARKET_WALLET_ADDRESS": wallet},
        store.revision(),
    )


async def create(args, secrets, *, factory=None, keygen=new_session_key, store=None,
                 key_directory: Path = ROOT / "data" / "private-keys", out=print) -> int:
    client = await owner_client(secrets, args.wallet, factory)
    try:
        wallet = str(client.wallet)
        private_key, address = keygen()
        # Persist before authorizing: an authorized key must never be lost.
        if args.store == "file":
            path = store_in_file(private_key, key_directory)
            where = f"file {path}"
        else:
            store_in_dashboard(private_key, wallet, store)
            where = "the OS credential store (dashboard Connections > Polymarket session key)"
        out(f"Session key {address} saved to {where}. Authorizing for {args.scope} on wallet {wallet}...")
        result = await client.authorize_session_key(address=address, scopes=(args.scope,))
    finally:
        await client.close()
    session = result.session_key
    out(f"Authorized {session.address} for {', '.join(map(str, session.scopes))} until {session.valid_until:%Y-%m-%d %H:%M} UTC.")
    out("")
    out("Run the bot with:")
    if args.store == "file":
        out("  SECRET_PROVIDER=file")
        out(f"  POLYMARKET_SESSION_KEY_FILE={path}")
        out(f"  POLYMARKET_WALLET_ADDRESS={wallet}")
    else:
        out(f"  Dashboard: the session key and wallet address ({wallet}) are saved.")
    out("  Leave POLYMARKET_API_KEY/SECRET/PASSPHRASE empty; they are derived from the session key.")
    out("Renew before the expiry above by creating a new key and revoking this one.")
    return 0


async def list_keys(args, secrets, *, factory=None, out=print) -> int:
    client = await owner_client(secrets, args.wallet, factory)
    try:
        keys = await client.fetch_session_keys()
        wallet = str(client.wallet)
    finally:
        await client.close()
    if not keys:
        out(f"No active session keys for wallet {wallet}.")
    for key in keys:
        out(f"{key.address}  scopes={','.join(map(str, key.scopes))}  valid_until={key.valid_until:%Y-%m-%d %H:%M} UTC")
    return 0


async def revoke(args, secrets, *, factory=None, out=print) -> int:
    client = await owner_client(secrets, args.wallet, factory)
    try:
        await client.revoke_session_key(address=args.address)
    finally:
        await client.close()
    out(f"Revoked session key {args.address}. Orders it signs are no longer accepted.")
    return 0


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(description="Manage the Polymarket session key the bot trades with.")
    root.add_argument("--wallet", help="Deposit Wallet address (default: the owner key's Deposit Wallet)")
    commands = root.add_subparsers(dest="command", required=True)
    make = commands.add_parser("create", help="create and authorize a new session key")
    make.add_argument("--scope", choices=SCOPES, default="CLOB",
                      help="CLOB (default) allows order-book trading only; ALL adds combos/RFQ")
    make.add_argument("--store", choices=("dashboard", "file"), default="dashboard")
    commands.add_parser("list", help="list active session keys")
    drop = commands.add_parser("revoke", help="revoke a session key")
    drop.add_argument("--address", required=True, help="session key address to revoke")
    return root


def main(argv: Optional[list] = None, *, run: Callable[..., Any] = asyncio.run,
         secrets: Optional[Dict[str, str]] = None) -> int:
    args = parser().parse_args(argv)
    secrets = secrets or read_secrets()
    command = {"create": create, "list": list_keys, "revoke": revoke}[args.command]
    try:
        return run(command(args, secrets))
    except Exception as error:
        # SDK errors never include key material; keep the message, drop the trace.
        print(f"Polymarket session key {args.command} failed: {type(error).__name__}: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
