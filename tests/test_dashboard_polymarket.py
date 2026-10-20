"""Dashboard support for Polymarket: venue filters, labels, settings and connection test."""

from datetime import datetime, timezone
from decimal import Decimal
from tests.dashboard_session import admin_store
import json

import pytest
import pytest_asyncio
from sqlalchemy import insert

from src.dashboard import analytics
from src.dashboard import product
from src.dashboard.preferences import Preferences, polymarket_private_key, validate
from src.dashboard.queries import LedgerReader, market_label, venue_of
from src.storage.ledger import TransactionalLedger, fills, orders, position_cost_lots, trade_records
from tests.test_dashboard_product import Vault

PM = "PM-" + "1" * 70
KEY = "ab" * 32


@pytest_asyncio.fixture
async def reader(tmp_path):
    path = tmp_path / "venues.db"
    ledger = TransactionalLedger("sqlite+aiosqlite:///" + path.as_posix())
    await ledger.initialize()
    now = datetime.now(timezone.utc)
    label = "Mavericks — Mavericks vs. Rockets"
    async with ledger.engine.begin() as connection:
        for i, ticker in enumerate(("KXNBAGAME-A", PM)):
            context = {"sport": "basketball", **({"market_label": label} if ticker == PM else {})}
            await connection.execute(insert(orders).values(
                client_order_id=f"o{i}", ticker=ticker, side="yes", action="buy", price_cents=48,
                quantity=10, filled_quantity=10, fees=.1, status="executed",
                details={"operating_mode": "live", "execution_context": context}, updated_at=now))
            await connection.execute(insert(fills).values(
                exchange_fill_id=f"f{i}", event_id=f"e{i}", client_order_id=f"o{i}", ticker=ticker,
                side="yes", action="sell", size=10, price_cents=55, fee=.1, raw_payload={}, processed_at=now))
            details = {"operating_mode": "live", "sport": "basketball",
                       "exit_accounting": {"net_pnl": str(i + 1), "entry_cost": "4.8", "entry_fees": ".1",
                                           "position_closed": True, "reason": "convergence"}}
            if ticker == PM:
                details["market_label"] = label
            await connection.execute(insert(trade_records).values(exchange_fill_id=f"f{i}", details=details, created_at=now))
        await connection.execute(insert(position_cost_lots).values(
            position_key=PM + ":yes", ticker=PM, side="yes", size=10, cost_cents=480, realized_pnl=0,
            details={"risk_context": {"sport": "basketball", "market_label": label}}, updated_at=now))
    await ledger.close()
    return LedgerReader(path)


def test_venue_and_label_helpers():
    assert venue_of(PM) == "polymarket" and venue_of("KXNBA-1") == "kalshi" and venue_of(None) == "kalshi"
    assert market_label(PM, {}, {"market_label": "Team"}) == "Team"
    assert market_label(PM) == "Polymarket …" + PM[-8:]
    assert market_label("PM-short") == "PM-short"
    assert market_label("KXNBA-1", None) == "KXNBA-1"


@pytest.mark.asyncio
async def test_tables_filter_and_label_by_venue(reader):
    every = reader.page("orders")
    assert {row["venue"] for row in every["items"]} == {"kalshi", "polymarket"}
    polymarket = reader.page("orders", venue="polymarket")
    assert polymarket["total"] == 1
    assert polymarket["items"][0]["market"].startswith("Mavericks")
    assert reader.page("trades", venue="kalshi")["items"][0]["market"] == "KXNBAGAME-A"
    assert reader.page("trades", search="mavericks")["total"] == 1
    assert reader.page("orders", search="rockets")["total"] == 1
    with pytest.raises(ValueError):
        reader.page("orders", venue="betfair")
    position = reader.snapshot()["positions"][0]
    assert position["venue"] == "polymarket" and position["market"].startswith("Mavericks")


@pytest.mark.asyncio
async def test_analytics_by_venue_filter_and_export(reader):
    day = datetime.now(timezone.utc).date().isoformat()
    result = analytics.report(reader, analytics.filters({"start": day, "end": day}))
    by_venue = {row["venue"]: row for row in result["by_venue"]}
    assert by_venue["kalshi"]["net_pnl"] == "1" and by_venue["polymarket"]["net_pnl"] == "2"
    only = analytics.report(reader, analytics.filters({"start": day, "end": day, "venue": "polymarket"}))
    assert only["summary"]["exit_fills"] == 1 and [r["venue"] for r in only["by_venue"]] == ["polymarket"]
    csv = analytics.export(reader, analytics.filters({"start": day, "end": day}))
    assert csv.splitlines()[0].endswith(",venue,market,reference_age_seconds") and "polymarket,Mavericks" in csv
    with pytest.raises(ValueError):
        analytics.filters({"venue": "nope"})


def test_polymarket_settings_and_key_validation(tmp_path):
    assert validate({"POLYMARKET_WALLET_ADDRESS": ""}) == {"POLYMARKET_WALLET_ADDRESS": ""}
    wallet = "0x" + "a" * 40
    assert validate({"POLYMARKET_WALLET_ADDRESS": wallet, "TRADING_VENUES": "both",
                     "POLYMARKET_FILL_CONFIRMATION": "MINED", "POLYMARKET_MAX_GAME_HOURS": 4})["POLYMARKET_MAX_GAME_HOURS"] == 4
    for bad in ("0x123", "a" * 42, "0x" + "g" * 40, 5):
        with pytest.raises(ValueError):
            validate({"POLYMARKET_WALLET_ADDRESS": bad})
    assert polymarket_private_key(KEY.upper()) == "0x" + KEY
    assert polymarket_private_key("0x" + KEY) == "0x" + KEY
    with pytest.raises(ValueError):
        polymarket_private_key("0x1234")

    store = Preferences(tmp_path / "settings.json", vault=Vault())
    saved = store.save_credential("polymarket", {"POLYMARKET_PRIVATE_KEY": KEY}, "")
    assert KEY not in store.path.read_text()
    assert store.credential("polymarket") == {"POLYMARKET_PRIVATE_KEY": "0x" + KEY}
    with pytest.raises(ValueError, match="hexadecimal"):
        store.save_credential("polymarket", {"POLYMARKET_PRIVATE_KEY": "nope"}, saved["revision"])
    with pytest.raises(ValueError, match="Supply every field"):
        store.save_credential("polymarket", {}, saved["revision"], private_key_pem="-----BEGIN")
    public = store.public()
    assert public["connections"]["polymarket"] == ["POLYMARKET_PRIVATE_KEY"]
    assert public["values"]["POLYMARKET_WALLET_ADDRESS"] == ""
    assert public["choices"]["TRADING_VENUES"]["options"] == ["kalshi", "polymarket", "both"]
    assert public["venue_connections"]["polymarket"] == [["pinnodds"], ["sportsmeld"], ["polymarket", "polymarket_session"]]
    assert public["connections"]["polymarket_session"] == ["POLYMARKET_SESSION_KEY", "POLYMARKET_WALLET_ADDRESS"]
    saved = store.save_credential("polymarket_session", {"POLYMARKET_SESSION_KEY": "0x" + "cd" * 32,
                                                         "POLYMARKET_WALLET_ADDRESS": "0x" + "e" * 40},
                                  store.revision())
    assert store.credential("polymarket_session") == {"POLYMARKET_SESSION_KEY": "0x" + "cd" * 32}
    assert store.credential("polymarket") == {"POLYMARKET_PRIVATE_KEY": "0x" + KEY}  # both kept


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def raise_for_status(self):
        return None

    async def json(self):
        return self.payload


class Client:
    def __init__(self, payload=None, error=None):
        self.payload, self.error = payload, error

    def get(self, *args, **kwargs):
        if self.error:
            raise self.error
        return FakeResponse(self.payload)


class Gateway:
    def __init__(self, *, private_key, wallet, fail=False, closed=False):
        self.private_key, self.wallet_arg, self.fail, self.closed = private_key, wallet, fail, closed
        self.wallet = wallet or "0xDEPOSIT"
        self.closed_called = False

    async def start(self):
        if self.fail:
            raise RuntimeError("rejected")

    async def collateral_balance(self):
        return Decimal("12.5")

    async def closed_only(self):
        return self.closed

    async def close(self):
        raise RuntimeError("close errors are ignored")


@pytest.mark.asyncio
async def test_polymarket_probe_outcomes():
    values = {"POLYMARKET_PRIVATE_KEY": "0x" + KEY, "POLYMARKET_WALLET_ADDRESS": None}
    allowed = Client({"blocked": False, "country": "IN"})
    ok = await product.polymarket_probe(values, allowed, lambda **kw: Gateway(**kw))
    assert ok["ok"] and "12.50 pUSD" in ok["message"] and "0xDEPOSIT" in ok["message"]
    assert "No order" in ok["message"]
    blocked = await product.polymarket_probe(values, Client({"blocked": True, "country": "US"}))
    assert not blocked["ok"] and "US" in blocked["message"]
    unreachable = await product.polymarket_probe(values, Client(error=OSError("down")))
    assert not unreachable["ok"] and "region access" in unreachable["message"]
    rejected = await product.polymarket_probe(values, allowed, lambda **kw: Gateway(fail=True, **kw))
    assert not rejected["ok"] and "rejected the key" in rejected["message"]
    closed = await product.polymarket_probe(values, allowed, lambda **kw: Gateway(closed=True, **kw))
    assert not closed["ok"] and "close-only" in closed["message"]
    # A private key with a saved (legacy Proxy/Safe) wallet tests that wallet.
    legacy = {**values, "POLYMARKET_WALLET_ADDRESS": "0x" + "1" * 40}
    made = []
    ok = await product.polymarket_probe(legacy, allowed, lambda **kw: made.append(Gateway(**kw)) or made[-1])
    assert ok["ok"] and made[0].wallet_arg == "0x" + "1" * 40 and ("0x" + "1" * 40) in ok["message"]


@pytest.mark.asyncio
async def test_polymarket_probe_reports_an_sdk_that_cannot_load(monkeypatch):
    import builtins

    real_import = builtins.__import__

    def blocked(name, *args, **kwargs):
        if name == "polymarket":
            raise OSError("Application Control policy has blocked this file")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", blocked)
    result = await product.polymarket_probe(
        {"POLYMARKET_PRIVATE_KEY": "0x" + KEY}, Client({"blocked": False, "country": "IN"}))
    assert not result["ok"] and "could not load" in result["message"]


@pytest.mark.asyncio
async def test_connection_test_route_passes_the_saved_wallet(tmp_path, monkeypatch):
    from aiohttp.test_utils import TestClient, TestServer
    from src.dashboard.server import create_app
    from tests.dashboard_session import login

    store = Preferences(tmp_path / "settings.json", vault=Vault())
    saved = store.save_credential("polymarket", {"POLYMARKET_PRIVATE_KEY": KEY}, "")
    store.save({"POLYMARKET_WALLET_ADDRESS": "0x" + "b" * 40}, saved["revision"])
    seen = {}

    async def fake_probe(name, values):
        seen.update(name=name, values=values)
        return {"ok": True, "message": "checked"}

    monkeypatch.setattr(product, "probe", fake_probe)
    async with TestClient(TestServer(create_app(None, admin_store("login"), preferences=store))) as client:
        await login(client, "login")
        response = await client.post("/api/connections/polymarket/test")
        assert (await response.json())["message"] == "checked"
    assert seen["values"]["POLYMARKET_WALLET_ADDRESS"] == "0x" + "b" * 40
    assert json.dumps(seen["values"]).count("0x" + KEY) == 1


def test_polymarket_connection_fields(tmp_path):
    store = Preferences(tmp_path / "settings.json", vault=Vault())
    session_key, wallet = "0x" + "cd" * 32, "0x" + "e" * 40
    with pytest.raises(ValueError, match="Supply every field"):
        store.save_credential("polymarket_session", {"POLYMARKET_SESSION_KEY": session_key}, "")
    with pytest.raises(ValueError, match="nonempty"):
        store.save_credential("polymarket_session", {"POLYMARKET_SESSION_KEY": session_key,
                                                     "POLYMARKET_WALLET_ADDRESS": " "}, "")
    with pytest.raises(ValueError, match="Polygon wallet address"):
        store.save_credential("polymarket_session", {"POLYMARKET_SESSION_KEY": session_key,
                                                     "POLYMARKET_WALLET_ADDRESS": "0x12"}, "")
    saved = store.save_credential("polymarket_session", {"POLYMARKET_SESSION_KEY": session_key,
                                                         "POLYMARKET_WALLET_ADDRESS": wallet}, "")
    # The wallet is a plain setting; only the key is in the credential store.
    assert store.credential("polymarket_session") == {"POLYMARKET_SESSION_KEY": session_key}
    assert saved["values"]["POLYMARKET_WALLET_ADDRESS"] == wallet

    with pytest.raises(ValueError, match="together"):
        store.save_credential("polymarket", {"POLYMARKET_PRIVATE_KEY": KEY, "POLYMARKET_API_KEY": "k"},
                              saved["revision"])
    with pytest.raises(ValueError, match="Supply every field"):
        store.save_credential("polymarket", {"POLYMARKET_PRIVATE_KEY": KEY, "SOMETHING": "x"}, saved["revision"])
    with pytest.raises(ValueError, match="single-line"):
        store.save_credential("polymarket", {"POLYMARKET_PRIVATE_KEY": KEY, "POLYMARKET_API_KEY": "a\nb"},
                              saved["revision"])
    # The private key may name its wallet (a legacy Proxy or Safe wallet); it is
    # saved as a setting, never with the key.
    saved = store.save_credential("polymarket", {"POLYMARKET_PRIVATE_KEY": KEY, "POLYMARKET_WALLET_ADDRESS": wallet},
                                  saved["revision"])
    assert store.public()["values"]["POLYMARKET_WALLET_ADDRESS"] == wallet
    assert "POLYMARKET_WALLET_ADDRESS" not in store.credential("polymarket")
    with pytest.raises(ValueError, match="0x-prefixed"):
        store.save_credential("polymarket", {"POLYMARKET_PRIVATE_KEY": KEY, "POLYMARKET_WALLET_ADDRESS": "nope"},
                              saved["revision"])
    saved = store.save_credential("polymarket", {
        "POLYMARKET_PRIVATE_KEY": KEY, "POLYMARKET_API_KEY": " k ", "POLYMARKET_API_SECRET": "s",
        "POLYMARKET_API_PASSPHRASE": "p"}, saved["revision"])
    assert store.credential("polymarket") == {"POLYMARKET_PRIVATE_KEY": "0x" + KEY, "POLYMARKET_API_KEY": "k",
                                              "POLYMARKET_API_SECRET": "s", "POLYMARKET_API_PASSPHRASE": "p"}
    assert saved["values"]["POLYMARKET_WALLET_ADDRESS"] == wallet  # the session key's wallet is untouched
    # Empty optional secrets are left out.
    saved = store.save_credential("polymarket", {
        "POLYMARKET_PRIVATE_KEY": KEY, "POLYMARKET_API_KEY": "", "POLYMARKET_API_SECRET": "",
        "POLYMARKET_API_PASSPHRASE": ""}, saved["revision"])
    assert store.credential("polymarket") == {"POLYMARKET_PRIVATE_KEY": "0x" + KEY}
    public = store.public()
    assert public["optional_connection_fields"]["polymarket"] == [
        "POLYMARKET_WALLET_ADDRESS", "POLYMARKET_API_KEY", "POLYMARKET_API_SECRET", "POLYMARKET_API_PASSPHRASE",
        "POLYMARKET_RELAYER_API_KEY", "POLYMARKET_RELAYER_API_KEY_ADDRESS"]
    assert public["setting_connection_fields"] == [
        "POLYMARKET_WALLET_ADDRESS", "SPORTSMELD_CUSTOM_MAX_EVENTS_PER_SOURCE", "SPORTSMELD_CUSTOM_MAX_SOURCES",
        "SPORTSMELD_CUSTOM_REQUESTS_PER_SECOND", "SPORTSMELD_PLAN"]
    assert KEY not in store.path.read_text() and session_key not in store.path.read_text()
