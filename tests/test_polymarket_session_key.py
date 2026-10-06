"""Session-key setup script: storage before authorization, list, revoke, secret handling."""

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from scripts import polymarket_session_key as script
from src.dashboard.preferences import Preferences
from tests.test_dashboard_product import Vault

SECRETS = {
    "POLYMARKET_OWNER_PRIVATE_KEY": "0x" + "1" * 64,
    "POLYMARKET_BUILDER_API_KEY": "bk",
    "POLYMARKET_BUILDER_API_SECRET": "bs",
    "POLYMARKET_BUILDER_API_PASSPHRASE": "bp",
}
WALLET = "0x" + "a" * 40
SESSION_KEY = "0x" + "c" * 64
SESSION_ADDRESS = "0x" + "b" * 40
UNTIL = datetime(2027, 4, 4, 12, tzinfo=timezone.utc)


class Owner:
    def __init__(self, events, fail=False):
        self.wallet = WALLET
        self.events = events
        self.fail = fail
        self.close = AsyncMock()

    async def authorize_session_key(self, *, address, scopes):
        self.events.append(("authorize", address, scopes))
        if self.fail:
            raise RuntimeError("relayer rejected")
        key = SimpleNamespace(address=address, scopes=tuple(scopes), valid_until=UNTIL)
        return SimpleNamespace(session_key=key)

    async def fetch_session_keys(self):
        return (SimpleNamespace(address=SESSION_ADDRESS, scopes=("CLOB",), valid_until=UNTIL),)

    async def revoke_session_key(self, *, address):
        self.events.append(("revoke", address))


def factory_for(owner, seen):
    async def factory(**kwargs):
        seen.update(kwargs)
        return owner
    return factory


def args(*argv):
    return script.parser().parse_args(list(argv))


@pytest.mark.asyncio
async def test_create_stores_in_dashboard_before_authorizing(tmp_path):
    events, seen, lines = [], {}, []
    owner = Owner(events)
    store = Preferences(tmp_path / "settings.json", vault=Vault())
    original = store.save_credential

    def tracking_save(*a, **k):
        events.append(("stored",))
        return original(*a, **k)

    store.save_credential = tracking_save
    code = await script.create(args("create"), SECRETS, factory=factory_for(owner, seen),
                               keygen=lambda: (SESSION_KEY, SESSION_ADDRESS), store=store, out=lines.append)
    assert code == 0
    assert events == [("stored",), ("authorize", SESSION_ADDRESS, ("CLOB",))]
    assert seen == {"private_key": SECRETS["POLYMARKET_OWNER_PRIVATE_KEY"], "wallet": None}
    assert store.credential("polymarket_session") == {"POLYMARKET_SESSION_KEY": SESSION_KEY}
    assert store.credential("polymarket") is None  # a saved wallet key would be left alone
    assert store.public()["values"]["POLYMARKET_WALLET_ADDRESS"] == WALLET
    text = "\n".join(lines)
    assert SESSION_KEY not in text and SECRETS["POLYMARKET_OWNER_PRIVATE_KEY"] not in text
    assert "2027-04-04" in text and "Dashboard" in text
    owner.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_create_to_file_keeps_the_key_when_authorization_fails(tmp_path):
    events, lines = [], []
    owner = Owner(events, fail=True)
    with pytest.raises(RuntimeError):
        await script.create(args("--wallet", WALLET, "create", "--store", "file", "--scope", "ALL"), SECRETS,
                            factory=factory_for(owner, {}), keygen=lambda: (SESSION_KEY, SESSION_ADDRESS),
                            key_directory=tmp_path / "private-keys", out=lines.append)
    saved = list((tmp_path / "private-keys").glob("polymarket-session-*.key"))
    assert len(saved) == 1 and saved[0].read_text() == SESSION_KEY
    assert events == [("authorize", SESSION_ADDRESS, ("ALL",))]
    owner.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_create_to_file_prints_bot_settings(tmp_path):
    lines = []
    await script.create(args("create", "--store", "file"), SECRETS, factory=factory_for(Owner([]), {}),
                        keygen=lambda: (SESSION_KEY, SESSION_ADDRESS), key_directory=tmp_path / "keys",
                        out=lines.append)
    text = "\n".join(lines)
    assert "SECRET_PROVIDER=file" in text and "POLYMARKET_SESSION_KEY_FILE=" in text
    assert f"POLYMARKET_WALLET_ADDRESS={WALLET}" in text and SESSION_KEY not in text


def test_file_store_refuses_linked_directories(tmp_path):
    target = tmp_path / "real"
    target.mkdir()
    link = tmp_path / "link"
    try:
        link.symlink_to(target, target_is_directory=True)
    except OSError:
        pytest.skip("symlinks unavailable")
    with pytest.raises(SystemExit):
        script.store_in_file(SESSION_KEY, link)


@pytest.mark.asyncio
async def test_list_and_revoke():
    lines, events = [], []
    owner = Owner(events)
    assert await script.list_keys(args("list"), SECRETS, factory=factory_for(owner, {}), out=lines.append) == 0
    assert SESSION_ADDRESS in lines[0] and "2027-04-04" in lines[0]
    owner.fetch_session_keys = AsyncMock(return_value=())
    await script.list_keys(args("list"), SECRETS, factory=factory_for(owner, {}), out=lines.append)
    assert "No active session keys" in lines[-1]
    assert await script.revoke(args("revoke", "--address", SESSION_ADDRESS), SECRETS,
                               factory=factory_for(owner, {}), out=lines.append) == 0
    assert events == [("revoke", SESSION_ADDRESS)] and "Revoked" in lines[-1]


def test_secrets_come_from_environment_or_hidden_prompts():
    prompts = []

    def prompt(question):
        prompts.append(question)
        return " typed "

    values = script.read_secrets({"POLYMARKET_OWNER_PRIVATE_KEY": "0xenv"}, prompt)
    assert values["POLYMARKET_OWNER_PRIVATE_KEY"] == "0xenv" and values["POLYMARKET_BUILDER_API_KEY"] == "typed"
    assert len(prompts) == 3 and all("hidden" in q for q in prompts)
    with pytest.raises(SystemExit):
        script.read_secrets({}, lambda q: "")


@pytest.mark.asyncio
async def test_owner_client_uses_builder_credentials(monkeypatch):
    import polymarket

    created = {}

    class Client:
        @classmethod
        async def create(cls, **kwargs):
            created.update(kwargs)
            return "client"

    monkeypatch.setattr(polymarket, "AsyncSecureClient", Client)
    assert await script.owner_client(SECRETS, WALLET) == "client"
    assert created["wallet"] == WALLET and created["api_key"].key == "bk"
    assert created["api_key"].passphrase == "bp"


def test_main_dispatches_and_reports_failures(capsys):
    calls = []

    def run(coroutine):
        calls.append(coroutine.cr_code.co_name)
        coroutine.close()
        return 0

    assert script.main(["list"], run=run, secrets=SECRETS) == 0
    assert calls == ["list_keys"]

    def failing(coroutine):
        coroutine.close()
        raise RuntimeError("relayer down")

    assert script.main(["revoke", "--address", SESSION_ADDRESS], run=failing, secrets=SECRETS) == 1
    assert "revoke failed: RuntimeError: relayer down" in capsys.readouterr().err


def test_new_session_key_is_a_valid_wallet_key():
    from src.dashboard.preferences import polymarket_private_key

    key, address = script.new_session_key()
    assert polymarket_private_key(key) == key and address.startswith("0x") and len(address) == 42
