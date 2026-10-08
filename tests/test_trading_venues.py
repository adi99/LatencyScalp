"""Venue choice: Kalshi only, Polymarket only, or both."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import config
import main
from src.dashboard.preferences import Preferences
from src.venues.disabled import DisabledKalshiClient
from src.venues.router import VenueRoutingClient
from tests.test_dashboard_product import Vault
from tests.test_main_initialization import _replace_components
from tests.test_main_orchestration import _bot


def _variant(**values):
    return type("TestConfig", (config.Config,), values)


@pytest.mark.parametrize("requested,legacy,expected", [
    (None, False, "kalshi"), ("", True, "both"), (" Polymarket ", False, "polymarket"), ("both", False, "both"),
])
def test_trading_venues_resolution(requested, legacy, expected):
    assert config._trading_venues(requested, legacy) == expected


def test_polymarket_only_needs_sportsmeld_but_no_kalshi_credentials():
    polymarket_only = _variant(
        TRADING_VENUES="polymarket", KALSHI_TRADING_ENABLED=False, POLYMARKET_TRADING_ENABLED=True,
        OPERATING_MODE="shadow", KALSHI_API_KEY_ID=None, KALSHI_PRIVATE_KEY_PATH_RAW=None,
        SPORTSMELD_API_KEY=None, PINNODDS_API_KEY="real-pinnodds-key",
    )
    errors = polymarket_only.validate()
    assert not any("KALSHI" in e for e in errors), errors
    assert "SPORTSMELD_API_KEY is required" in errors  # SportsMeld matches Polymarket games too
    observer_only = _variant(TRADING_VENUES="kalshi", KALSHI_TRADING_ENABLED=False, POLYMARKET_TRADING_ENABLED=False,
                             POLYMARKET_OBSERVER_ENABLED=True, OPERATING_MODE="shadow", SPORTSMELD_API_KEY=None)
    assert "SPORTSMELD_API_KEY is required" in observer_only.validate()
    replay = _variant(TRADING_VENUES="polymarket", KALSHI_TRADING_ENABLED=False, POLYMARKET_TRADING_ENABLED=True,
                      OPERATING_MODE="replay", SPORTSMELD_API_KEY=None)
    assert "SPORTSMELD_API_KEY is required" not in replay.validate()
    kalshi = _variant(TRADING_VENUES="kalshi", KALSHI_TRADING_ENABLED=True, OPERATING_MODE="shadow",
                      KALSHI_API_KEY_ID=None, SPORTSMELD_API_KEY=None)
    assert {"KALSHI_API_KEY_ID is required", "SPORTSMELD_API_KEY is required"} <= set(kalshi.validate())
    assert "TRADING_VENUES must be kalshi, polymarket, or both" in _variant(TRADING_VENUES="betfair").validate()


def test_print_config_names_the_venues(capsys):
    _variant(TRADING_VENUES="both").print_config()
    assert "Trading Venues: both" in capsys.readouterr().out


def test_polymarket_only_bot_uses_a_disabled_kalshi_client(monkeypatch):
    instances = _replace_components(monkeypatch)
    monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
    monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
    monkeypatch.setattr(main.Config, "OPERATING_MODE", "shadow")
    monkeypatch.setattr(main.Config, "KALSHI_TRADING_ENABLED", False)
    monkeypatch.setattr(main.Config, "POLYMARKET_TRADING_ENABLED", True)
    bot = main.LatencyBot()
    assert isinstance(bot.kalshi_client, DisabledKalshiClient)
    main.KalshiAsyncClient.assert_not_called()
    client = main.TradeExecutor.call_args.kwargs["kalshi_client"]
    assert isinstance(client, VenueRoutingClient) and client.kalshi is bot.kalshi_client
    assert instances["MarketMappingPipeline"] is bot.mapping_pipeline


@pytest.mark.asyncio
async def test_polymarket_only_alerts_skip_kalshi_mapping(monkeypatch):
    monkeypatch.setattr(main.Config, "KALSHI_TRADING_ENABLED", False)
    bot = _bot()
    bot.polymarket = object()
    bot._normalized_events = main.OrderedDict()
    bot.polymarket_observer = None
    bot.mapping_pipeline.normalizer = SimpleNamespace(normalize=AsyncMock(side_effect=[{"event_id": "ev"}, None]))
    bot._evaluate_polymarket_only = AsyncMock()
    await bot.handle_odds_update({"id": "ev", "home": "A", "away": "B"})
    await bot.handle_odds_update({"id": "ev2", "home": "A", "away": "B"})
    bot.mapping_pipeline.process.assert_not_awaited()
    bot.kill_switch.record_unmapped_event.assert_not_called()
    assert list(bot._normalized_events) == ["ev"]
    assert bot._evaluate_polymarket_only.await_count == 2


@pytest.mark.asyncio
async def test_polymarket_only_run_skips_kalshi_market_loading(monkeypatch):
    monkeypatch.setattr(main.Config, "KALSHI_TRADING_ENABLED", False)
    monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "standby")
    bot = _bot()
    bot.load_kalshi_markets = AsyncMock()
    for loop in ("_cache_cleanup_loop", "_stats_logging_loop", "_kill_switch_loop",
                 "_restore_exit_monitor_state"):
        setattr(bot, loop, AsyncMock())
    await bot.run()
    await asyncio.sleep(0)
    bot.load_kalshi_markets.assert_not_awaited()


@pytest.mark.asyncio
async def test_disabled_kalshi_client_is_an_idle_empty_account():
    client = DisabledKalshiClient("books")
    assert client.orderbook_manager == "books" and client.connected and client.stream_ws.websocket
    client.on_fill(print)
    client.stream_ws.on_disconnect(print)
    await client.subscribe_orderbook(["KX"])
    await client.connect()
    await client.close()
    client.block_new_entries()
    with pytest.raises(AttributeError):
        client.nonexistent
    assert client.get_rate_limit_stats() == {}
    await client.market_cache.cleanup()
    await client.orderbook_cache.cache.cleanup_expired()
    assert client.market_cache.get_stats() == {}
    assert (await client.get_markets())["markets"] == []
    assert (await client.get_exchange_status())["trading_active"] is True
    assert (await client.get_exchange_schedule())["schedule"]["maintenance_windows"] == []
    assert (await client.get_positions())["positions"] == []
    assert (await client.get_orders(status="open"))["orders"] == []
    assert (await client.get_fills(limit=5))["fills"] == []
    assert await client.get_balance() == {"balance": 0, "portfolio_value": 0}
    assert "as_of_time" in await client.get_user_data_timestamp()
    assert (await client.get_queue_positions(market_tickers=[]))["queue_positions"] == []
    assert (await client.cancel_all_resting_orders())["failed"] == []
    assert (await client.create_order("KX", "yes"))["not_submitted"] is True
    assert (await client.queue_order({}))["not_submitted"] is True
    assert (await client.get_order("o"))["order"]["status"] == "unknown"
    with pytest.raises(RuntimeError):
        await client.cancel_order("o")


def test_dashboard_venue_setting_and_legacy_default(tmp_path, monkeypatch):
    store = Preferences(tmp_path / "settings.json", vault=Vault())
    monkeypatch.delenv("TRADING_VENUES", raising=False)
    monkeypatch.setenv("POLYMARKET_TRADING_ENABLED", "true")
    assert store.public()["values"]["TRADING_VENUES"] == "both"
    monkeypatch.setenv("POLYMARKET_TRADING_ENABLED", "false")
    assert store.public()["values"]["TRADING_VENUES"] == "kalshi"
    saved = store.save({"TRADING_VENUES": "polymarket"}, "")
    assert store.public()["values"]["TRADING_VENUES"] == "polymarket"
    with pytest.raises(ValueError):
        store.save({"TRADING_VENUES": "betfair"}, saved["revision"])
    # A settings file with the retired on/off switch still loads.
    data = store.read()
    store.write({**data, "values": {**data["values"], "POLYMARKET_TRADING_ENABLED": "true"}})
    assert "POLYMARKET_TRADING_ENABLED" not in store.read()["values"]


def test_polymarket_api_credentials_must_be_complete():
    def errors(**creds):
        values = dict(POLYMARKET_TRADING_ENABLED=True, OPERATING_MODE="shadow", POLYMARKET_API_KEY=None,
                      POLYMARKET_API_SECRET=None, POLYMARKET_API_PASSPHRASE=None)
        return _variant(**{**values, **creds})._validate_polymarket_trading()

    assert errors() == []
    assert errors(POLYMARKET_API_KEY="k", POLYMARKET_API_SECRET="s", POLYMARKET_API_PASSPHRASE="p") == []
    assert any("together" in e for e in errors(POLYMARKET_API_KEY="k"))


@pytest.mark.asyncio
async def test_gateway_passes_existing_api_credentials_to_the_sdk(monkeypatch):
    import polymarket
    from src.polymarket_venue.gateway import SdkPolymarketGateway

    created = {}

    class Client:
        @classmethod
        async def create(cls, **kwargs):
            created.update(kwargs)
            return cls()

    class Creds:
        def __init__(self, **kwargs):
            self.values = kwargs

    monkeypatch.setattr(polymarket, "AsyncSecureClient", Client)
    monkeypatch.setattr(polymarket, "ApiKeyCreds", Creds)
    gateway = SdkPolymarketGateway(private_key="0xkey", api_credentials={"key": "k", "secret": "s", "passphrase": "p"})
    await gateway.start()
    assert created["credentials"].values == {"key": "k", "secret": "s", "passphrase": "p"}
    assert gateway._private_key == "" and gateway._api_credentials is None
    created.clear()
    await SdkPolymarketGateway(private_key="0xkey").start()
    assert "credentials" not in created and created["private_key"] == "0xkey"


def test_live_venue_builds_gateway_with_api_credentials():
    from src.polymarket_venue import venue as venue_module

    config = SimpleNamespace(
        POLYMARKET_GAMMA_URL="https://gamma.example", POLYMARKET_CATALOG_REFRESH_SECONDS=900,
        POLYMARKET_MARKET_WS_URL="wss://ws.example", SPORTSMELD_API_KEY="sm-key", SPORTSMELD_BASE_URL="https://sportsmeld.example", SPORTSMELD_REQUESTS_PER_SECOND=3, SPORTSMELD_TIMEOUT_SECONDS=10, SPORTSMELD_MAX_EVENTS_PER_SOURCE=50, SPORTSMELD_BATCH_INTERVAL_SECONDS=1,
        POLYMARKET_MAX_GAME_HOURS=5, POLYMARKET_MIN_DAILY_VOLUME_USD=1000, MIN_DAILY_VOLUME=10,
        SUBMISSIONS_ENABLED=True, POLYMARKET_PRIVATE_KEY="0x" + "1" * 64, POLYMARKET_WALLET_ADDRESS=None,
        POLYMARKET_API_KEY="k", POLYMARKET_API_SECRET="s", POLYMARKET_API_PASSPHRASE="p",
        POLYMARKET_FILL_CONFIRMATION="CONFIRMED", POLYMARKET_SETTLE_GRACE_SECONDS=30,
        POLYMARKET_SETTLEMENT_ALERT_SECONDS=120,
    )
    venue = venue_module.build_polymarket_venue(config, kalshi_index=SimpleNamespace(), kalshi_books=SimpleNamespace())
    assert venue.trading.gateway._api_credentials == {"key": "k", "secret": "s", "passphrase": "p"}


KEY_A, KEY_B, WALLET = "0x" + "1" * 64, "0x" + "2" * 64, "0x" + "a" * 40


@pytest.mark.parametrize("private,session,wallet,expected", [
    (KEY_A, None, None, []),
    (None, KEY_B, WALLET, []),
    (KEY_A, KEY_B, WALLET, []),
    (None, None, None, ["needs POLYMARKET_PRIVATE_KEY or POLYMARKET_SESSION_KEY"]),
    (None, KEY_B, None, ["needs POLYMARKET_WALLET_ADDRESS"]),
    ("your-key", None, None, ["POLYMARKET_PRIVATE_KEY still contains an example placeholder"]),
    (None, "replace-me", WALLET, ["POLYMARKET_SESSION_KEY still contains an example placeholder"]),
])
def test_live_polymarket_accepts_either_key(private, session, wallet, expected):
    errors = _variant(
        POLYMARKET_TRADING_ENABLED=True, OPERATING_MODE="live", POLYMARKET_PRIVATE_KEY=private,
        POLYMARKET_SESSION_KEY=session, POLYMARKET_WALLET_ADDRESS=wallet,
        POLYMARKET_API_KEY=None, POLYMARKET_API_SECRET=None, POLYMARKET_API_PASSPHRASE=None,
    )._validate_polymarket_trading()
    assert len(errors) == len(expected)
    assert all(any(part in error for error in errors) for part in expected)


@pytest.mark.parametrize("private,session,shown", [
    (KEY_A, None, "signing with wallet private key"), (KEY_A, KEY_B, "signing with session key"),
    (None, None, "Polymarket Trading: on\n"),
])
def test_print_config_names_the_signing_key(capsys, private, session, shown):
    _variant(POLYMARKET_TRADING_ENABLED=True, POLYMARKET_PRIVATE_KEY=private,
             POLYMARKET_SESSION_KEY=session).print_config()
    output = capsys.readouterr().out
    assert shown in output and KEY_A not in output and KEY_B not in output


@pytest.mark.parametrize("private,session,expected", [
    # Either key trades for the saved wallet (a legacy Proxy/Safe wallet for the private key).
    (KEY_A, None, (KEY_A, "wallet private key", WALLET)),
    (KEY_A, KEY_B, (KEY_B, "session key", WALLET)),
    (None, KEY_B, (KEY_B, "session key", WALLET)),
])
def test_signing_key_prefers_the_session_key(private, session, expected):
    from src.polymarket_venue.venue import signing_key

    config = SimpleNamespace(POLYMARKET_PRIVATE_KEY=private, POLYMARKET_SESSION_KEY=session,
                             POLYMARKET_WALLET_ADDRESS=WALLET)
    assert signing_key(config) == expected
    # Settings without a session key field; no saved wallet means the key's own Deposit Wallet.
    legacy = SimpleNamespace(POLYMARKET_PRIVATE_KEY=KEY_A, POLYMARKET_WALLET_ADDRESS=None)
    assert signing_key(legacy) == (KEY_A, "wallet private key", None)


@pytest.mark.asyncio
async def test_connection_probe_with_a_session_key():
    from src.dashboard import product
    from tests.test_dashboard_polymarket import Client, Gateway

    allowed = Client({"blocked": False, "country": "IN"})
    no_wallet = await product.polymarket_probe({"POLYMARKET_SESSION_KEY": KEY_B}, allowed,
                                               lambda **kw: Gateway(**kw))
    assert not no_wallet["ok"] and "Deposit Wallet address" in no_wallet["message"]
    seen = {}

    def factory(**kwargs):
        seen.update(kwargs)
        return Gateway(**kwargs)

    ok = await product.polymarket_probe(
        {"POLYMARKET_SESSION_KEY": KEY_B, "POLYMARKET_PRIVATE_KEY": KEY_A, "POLYMARKET_WALLET_ADDRESS": WALLET},
        allowed, factory)
    assert ok["ok"] and seen == {"private_key": KEY_B, "wallet": WALLET}



@pytest.mark.asyncio
async def test_private_key_probe_tests_the_saved_wallet():
    from src.dashboard import product
    from tests.test_dashboard_polymarket import Client, Gateway

    seen = {}

    def factory(**kwargs):
        seen.update(kwargs)
        return Gateway(**kwargs)

    result = await product.polymarket_probe(
        {"POLYMARKET_PRIVATE_KEY": KEY_A, "POLYMARKET_WALLET_ADDRESS": WALLET},
        Client({"blocked": False, "country": "IN"}), factory)
    assert result["ok"] and seen == {"private_key": KEY_A, "wallet": WALLET}
    seen.clear()
    result = await product.polymarket_probe(
        {"POLYMARKET_PRIVATE_KEY": KEY_A, "POLYMARKET_WALLET_ADDRESS": ""},
        Client({"blocked": False, "country": "IN"}), factory)
    assert result["ok"] and seen == {"private_key": KEY_A, "wallet": None}  # its own Deposit Wallet


def test_live_gateway_trades_for_the_saved_wallet_with_either_key():
    from src.polymarket_venue import venue as venue_module

    config = SimpleNamespace(
        POLYMARKET_GAMMA_URL="https://gamma.example", POLYMARKET_CATALOG_REFRESH_SECONDS=900,
        POLYMARKET_MARKET_WS_URL="wss://ws.example", SPORTSMELD_API_KEY="sm-key", SPORTSMELD_BASE_URL="https://sportsmeld.example", SPORTSMELD_REQUESTS_PER_SECOND=3, SPORTSMELD_TIMEOUT_SECONDS=10, SPORTSMELD_MAX_EVENTS_PER_SOURCE=50, SPORTSMELD_BATCH_INTERVAL_SECONDS=1,
        POLYMARKET_MAX_GAME_HOURS=5, POLYMARKET_MIN_DAILY_VOLUME_USD=1000, MIN_DAILY_VOLUME=10,
        SUBMISSIONS_ENABLED=True, POLYMARKET_PRIVATE_KEY=KEY_A, POLYMARKET_SESSION_KEY=None,
        POLYMARKET_WALLET_ADDRESS=WALLET, POLYMARKET_API_KEY=None, POLYMARKET_API_SECRET=None,
        POLYMARKET_API_PASSPHRASE=None, POLYMARKET_FILL_CONFIRMATION="CONFIRMED",
        POLYMARKET_SETTLE_GRACE_SECONDS=30, POLYMARKET_SETTLEMENT_ALERT_SECONDS=120,
    )
    gateway = venue_module.build_polymarket_venue(
        config, kalshi_index=SimpleNamespace(), kalshi_books=SimpleNamespace()).trading.gateway
    assert gateway._wallet == WALLET  # e.g. a legacy Proxy or Safe wallet
    config.POLYMARKET_WALLET_ADDRESS = None
    gateway = venue_module.build_polymarket_venue(
        config, kalshi_index=SimpleNamespace(), kalshi_books=SimpleNamespace()).trading.gateway
    assert gateway._wallet is None  # the key's own Deposit Wallet
    config.POLYMARKET_WALLET_ADDRESS = WALLET
    config.POLYMARKET_SESSION_KEY = KEY_B
    gateway = venue_module.build_polymarket_venue(
        config, kalshi_index=SimpleNamespace(), kalshi_books=SimpleNamespace()).trading.gateway
    assert gateway._wallet == WALLET
