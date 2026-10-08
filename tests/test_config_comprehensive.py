from collections import namedtuple
import pytest
from pathlib import Path

import config


def _variant(**values):
    cls = type("TestConfig", (config.Config,), {})
    for name, value in values.items():
        setattr(cls, name, value)
    return cls


def test_configuration_helpers_cover_every_path(tmp_path: Path):
    assert "demo" in config._derive_kalshi_ws_url("https://demo.example")
    assert "demo" not in config._derive_kalshi_ws_url("https://prod.example")
    assert config._resolve_project_path(None) is None
    assert config._resolve_project_path(str(tmp_path)) == tmp_path
    assert config._resolve_project_path("relative.pem") == config.PROJECT_ROOT / "relative.pem"
    assert config._looks_like_placeholder("  YOUR-key")
    assert not config._looks_like_placeholder("real-key")
    assert config._resolve_ledger_url("postgresql+asyncpg://db") == "postgresql+asyncpg://db"
    assert config._resolve_ledger_url("sqlite+aiosqlite:///state.db").startswith(
        "sqlite+aiosqlite:///"
    )
    assert config._parse_strategy_budgets('{"alpha": 12.5}') == {"alpha": 12.5}
    assert config._parse_strategy_budgets("[]") == {}
    assert config._parse_strategy_budgets("not-json") == {}


def test_secret_helpers_fail_closed(monkeypatch):
    def fail(*_args, **_kwargs):
        raise config.SecretResolutionError("secret backend failed")

    monkeypatch.setattr(config._secret_resolver, "value", fail)
    monkeypatch.setattr(config._secret_resolver, "file_reference", fail)
    assert config._secret_value("TOKEN", "safe-default") == "safe-default"
    assert config._secret_file("PRIVATE_KEY") is None


def test_validate_reports_all_independent_invalid_settings(monkeypatch, tmp_path: Path):
    Version = namedtuple("Version", "major minor micro")
    monkeypatch.setattr(config.sys, "version_info", Version(3, 12, 9))
    key_dir = tmp_path / "key-dir"
    key_dir.mkdir()
    invalid = _variant(
        OPERATING_MODE="invalid",
        INSTANCE_ROLE="invalid",
        SECRET_PROVIDER="invalid",
        KALSHI_KEY_ACCESS="invalid",
        DEPLOYMENT_STAGE="invalid",
        PRODUCTION_ALLOCATION_FRACTION=0,
        SUBMISSIONS_ENABLED=True,
        KALSHI_API_KEY_ID=None,
        KALSHI_PRIVATE_KEY_PATH_RAW="present",
        KALSHI_PRIVATE_KEY_PATH=str(key_dir),
        PINNODDS_API_KEY=None,
        SPORTSMELD_API_KEY=None,
        SPORTSMELD_BASE_URL="not-a-url",
        SPORTSMELD_PLAN_ERROR="SportsMeld plan must be one of bettor, scout, custom",
        SPORTSMELD_TIMEOUT_SECONDS=0,
        SPORTSMELD_BATCH_INTERVAL_SECONDS=-1,
        KALSHI_MARKET_INDEX_REFRESH_SECONDS=59,
        PINNODDS_PLAN="trial",
        PINNODDS_DATA_SILENCE_SECONDS=0,
        PINNODDS_STREAM_IDLE_SECONDS=0,
        PINNODDS_SSE_URL="not-a-url",
        PINNODDS_DROP_BOOK_COHERENCE_SECONDS=0,
        MIN_EDGE_THRESHOLD=2,
        MIN_OPPORTUNITY_SCORE=-1,
        MAX_POSITION_SIZE=0,
        MAX_TOTAL_EXPOSURE=0,
        MAX_TRACKED_OPPORTUNITIES=0,
        MIN_DAILY_VOLUME=-1,
        MARKET_VOLUME_REFRESH_SECONDS=0,
        MIN_ORDERBOOK_DEPTH=0,
        MIN_SPREAD_LEVELS=0,
        MAX_BID_ASK_SPREAD=-1,
        EXIT_MONITOR_INTERVAL=0,
        MIN_HOLD_TIME_SECONDS=-1,
        BREAK_EVEN_MIN_HOLD_SECONDS=-1,
        MAX_HOLD_TIME_SECONDS=0,
        OPPORTUNITY_TTL_SECONDS=0,
        SELECTIVE_EXECUTION_FLUSH_INTERVAL_SECONDS=0,
        SELECTIVE_EXECUTION_MAX_PER_FLUSH=0,
        CONVERGENCE_THRESHOLD_CENTS=101,
        MAX_LOSS_CENTS=-1,
        MIN_NET_PROFIT_DOLLARS=-1,
        KALSHI_FEE_COEFFICIENT=2,
        KALSHI_FEE_PRECISION_DOLLARS=0.001,
        KALSHI_MAKER_FEE_COEFFICIENT=-1,
        KALSHI_MAX_FEE=-1,
        KALSHI_MIN_FEE=-1,
        KALSHI_FEE_FREE_MIN_PRICE=101,
        KALSHI_FEE_FREE_MAX_PRICE=-1,
        MIN_PROFIT_AFTER_FEES=-1,
        MAX_DAILY_LOSS=0,
        MAX_CORRELATED_EXPOSURE=0,
        KALSHI_SUBACCOUNT=0,
        KALSHI_ORDER_GROUP_ID=None,
        KALSHI_ORDER_GROUP_CONTRACT_LIMIT=0,
        MAX_OPEN_ORDER_NOTIONAL=0,
        MAX_OPEN_ORDER_COUNT=0,
        MAX_CONTRACTS_PER_MINUTE=0,
        MAX_TURNOVER_DOLLARS=0,
        TURNOVER_WINDOW_SECONDS=0,
        MAX_EVENT_EXPOSURE=0,
        MAX_SPORT_EXPOSURE=0,
        MAX_LEAGUE_EXPOSURE=0,
        MAX_START_BUCKET_EXPOSURE=0,
        MAX_LIQUIDITY_ADJUSTED_LOSS=0,
        MAX_SETTLEMENT_EXPOSURE=0,
        MAX_UNRESOLVED_EXPOSURE=0,
        MAX_FEE_BUDGET_DOLLARS=0,
        VOLATILITY_TARGET=0,
        MIN_POSITION_SIZE_MULTIPLIER=2,
        MAX_PORTFOLIO_DRAWDOWN=0,
        DRAWDOWN_FLOOR_MULTIPLIER=2,
        CONSECUTIVE_LOSS_LIMIT=0,
        CONSECUTIVE_LOSS_COOLDOWN_SECONDS=0,
        DEFAULT_STRATEGY_CAPITAL_BUDGET=0,
        STRATEGY_CAPITAL_BUDGETS={},
        CONTROL_PLANE_ENABLED=False,
        LEDGER_DATABASE_URL="invalid://ledger",
        WRITER_LEASE_TTL_SECONDS=0,
        WRITER_LEASE_RENEW_INTERVAL_SECONDS=0,
        CONTROL_PLANE_PORT=0,
        KILL_SWITCH_CHECK_INTERVAL_SECONDS=0,
        KILL_SWITCH_WINDOW_SECONDS=0,
        MAX_UNMAPPED_EVENTS=0,
        MAX_API_ERRORS=0,
        MAX_ORDERBOOK_STALE_RATE=2,
        MIN_ORDERBOOK_STALE_SAMPLES=0,
        MAX_PIPELINE_LATENCY_MS=0,
        MIN_LATENCY_SAMPLES=0,
        DISCONNECT_GRACE_SECONDS=-1,
        EXECUTION_QUALITY_WINDOW_SIZE=0,
        EXECUTION_QUALITY_MIN_FILLS=0,
        EXECUTION_QUALITY_MAX_ACK_P95_MS=0,
        EXECUTION_QUALITY_MAX_CANCEL_P95_MS=0,
        EXECUTION_QUALITY_MAX_MEAN_SLIPPAGE_CENTS=-1,
        EXECUTION_QUALITY_MAX_ADVERSE_SELECTION_RATE=2,
        EXECUTION_QUALITY_MAX_MEAN_FEE_ERROR_DOLLARS=-1,
        EXECUTION_QUALITY_MIN_QUEUE_SAMPLES=0,
        EXECUTION_QUALITY_MIN_FILL_PROBABILITY=2,
        EXECUTION_QUALITY_QUEUE_POLL_INTERVAL_SECONDS=0,
        POSITION_EXIT_MANAGEMENT_GRACE_SECONDS=-1,
        RECONCILIATION_INTERVAL_SECONDS=0,
        RECONCILIATION_LAG_TIMEOUT_SECONDS=-1,
        RECONCILIATION_LAG_POLL_SECONDS=0,
        RECONCILIATION_MAX_FAILURES=0,
        RECONCILIATION_FILL_LIMIT=0,
        EXCHANGE_LIFECYCLE_POLL_SECONDS=0,
        MAX_CONCURRENT_ORDERS=0,
        PINNODDS_STALENESS_SECONDS=0,
        KALSHI_READ_RATE_LIMIT=0,
        KALSHI_WRITE_RATE_LIMIT=0,
        KALSHI_READ_TOKEN_CAPACITY=0,
        KALSHI_WRITE_TOKEN_CAPACITY=0,
        CIRCUIT_BREAKER_FAILURE_THRESHOLD=0,
        CIRCUIT_BREAKER_SUCCESS_THRESHOLD=0,
        CIRCUIT_BREAKER_TIMEOUT_SECONDS=0,
        CIRCUIT_BREAKER_WINDOW_SECONDS=0,
        MARKET_STALENESS_BUFFER_SECONDS=-1,
        ORDERBOOK_STALENESS_SECONDS=0,
        DEVIG_METHOD="invalid",
        DEVIG_METHOD_THREE_WAY="invalid",
        SPORTS_TO_MONITOR=[],
    )

    errors = invalid.validate()

    assert len(errors) > 60
    assert any("BREAK_EVEN_MIN_HOLD_SECONDS must be non-negative" in error for error in errors)
    assert any("KALSHI_FEE_PRECISION_DOLLARS must be 0.01 or 0.0001" in error for error in errors)
    assert any("Python 3.13" in error for error in errors)
    assert any("must point to a file" in error for error in errors)
    assert any("SPORTS_TO_MONITOR" in error for error in errors)
    assert any(error.startswith("PINNODDS_PLAN must be one of stream, pro_sse, scale") for error in errors)
    assert any(error.startswith("DEVIG_METHOD must be one of") for error in errors)
    assert any(error.startswith("DEVIG_METHOD_THREE_WAY must be one of") for error in errors)
    assert any("MARKET_VOLUME_REFRESH_SECONDS must be positive" in error for error in errors)
    for expected in (
        "SPORTSMELD_API_KEY is required",
        "SPORTSMELD_BASE_URL must be an HTTP(S) URL",
        "SportsMeld plan must be one of bettor, scout, custom",
        "SPORTSMELD_TIMEOUT_SECONDS must be positive",
        "SPORTSMELD_BATCH_INTERVAL_SECONDS must be non-negative",
        "KALSHI_MARKET_INDEX_REFRESH_SECONDS must be at least 60",
        "PINNODDS_DATA_SILENCE_SECONDS must be finite and positive",
        "PINNODDS_STREAM_IDLE_SECONDS must be finite and positive",
    ):
        assert expected in errors


def test_validate_rejects_nonpositive_per_strategy_budget():
    invalid = _variant(STRATEGY_CAPITAL_BUDGETS={"broken": 0})
    assert any("STRATEGY_CAPITAL_BUDGETS_JSON" in error for error in invalid.validate())


def test_validate_conditional_credentials_and_modes(monkeypatch, tmp_path: Path):
    missing_key = _variant(
        OPERATING_MODE="shadow",
        KALSHI_API_KEY_ID="replace-me",
        KALSHI_PRIVATE_KEY_PATH_RAW="",
        PINNODDS_API_KEY="example-token",
        SPORTSMELD_API_KEY="your-sportsmeld-key",
    )
    errors = missing_key.validate()
    assert any("example placeholder" in error for error in errors)
    assert "SPORTSMELD_API_KEY still contains an example placeholder" in errors
    assert "KALSHI_PRIVATE_KEY_PATH is required" in errors

    absent_key = _variant(
        OPERATING_MODE="shadow",
        KALSHI_API_KEY_ID="real",
        KALSHI_PRIVATE_KEY_PATH_RAW="missing",
        KALSHI_PRIVATE_KEY_PATH=str(tmp_path / "missing.pem"),
        PINNODDS_API_KEY="real",
    )
    assert any("not found" in error for error in absent_key.validate())

    key_file = tmp_path / "key.pem"
    key_file.write_bytes(b"key")
    original_open = Path.open

    def denied(path, *args, **kwargs):
        if path == key_file:
            raise OSError("denied")
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", denied)
    unreadable = _variant(
        OPERATING_MODE="shadow",
        KALSHI_API_KEY_ID="real",
        KALSHI_PRIVATE_KEY_PATH_RAW="key.pem",
        KALSHI_PRIVATE_KEY_PATH=str(key_file),
        PINNODDS_API_KEY="real",
    )
    assert any("not readable" in error for error in unreadable.validate())


def test_validate_live_demo_replay_and_alternate_ranges(tmp_path: Path):
    live = _variant(
        OPERATING_MODE="live",
        SUBMISSIONS_ENABLED=True,
        KALSHI_API_KEY_ID="real",
        KALSHI_PRIVATE_KEY_PATH_RAW="key",
        KALSHI_PRIVATE_KEY_PATH=str(tmp_path),
        PINNODDS_API_KEY="real",
        KALSHI_SUBACCOUNT=64,
        KALSHI_ORDER_GROUP_ID="your-group",
        CONTROL_PLANE_ENABLED=True,
        CONTROL_PLANE_TOKEN="your-token",
        LEDGER_DATABASE_URL="sqlite+aiosqlite:///state.db",
        KALSHI_BASE_URL="https://demo.example",
        KALSHI_FEE_FREE_MIN_PRICE=50,
        KALSHI_FEE_FREE_MAX_PRICE=50,
        ORDERBOOK_STALENESS_SECONDS=3,
    )
    errors = live.validate()
    assert "KALSHI_SUBACCOUNT must be between 0 and 63" in errors
    assert any("ORDER_GROUP_ID" in error and "placeholder" in error for error in errors)
    assert any("CONTROL_PLANE_TOKEN" in error and "placeholder" in error for error in errors)
    assert any("demo REST" in error for error in errors)
    assert any("too high" in error for error in errors)

    no_subaccount = _variant(
        OPERATING_MODE="live",
        SUBMISSIONS_ENABLED=True,
        KALSHI_SUBACCOUNT=0,
        KALSHI_ORDER_GROUP_ID=None,
        CONTROL_PLANE_ENABLED=False,
    )
    no_subaccount_errors = no_subaccount.validate()
    assert not any("dedicated KALSHI_SUBACCOUNT" in error for error in no_subaccount_errors)
    assert "Live trading requires KALSHI_ORDER_GROUP_ID" not in no_subaccount_errors
    assert "Live trading requires CONTROL_PLANE_ENABLED=true" in no_subaccount_errors

    demo = _variant(OPERATING_MODE="demo", KALSHI_BASE_URL="https://prod.example")
    assert "Demo mode requires the Kalshi demo REST environment" in demo.validate()

    replay = _variant(
        OPERATING_MODE="replay",
        REPLAY_CAPTURE_SESSION_ID=None,
        REPLAY_STRATEGY_FACTORY=None,
        SPORTSMELD_API_KEY=None,
    )
    replay_errors = replay.validate()
    # Replay is offline, so it needs no SportsMeld credential.
    assert not any("SPORTSMELD_API_KEY" in error for error in replay_errors)
    assert "Replay mode requires REPLAY_CAPTURE_SESSION_ID" in replay_errors
    assert any("REPLAY_STRATEGY_FACTORY" in error for error in replay_errors)

    coupled = _variant(
        MIN_HOLD_TIME_SECONDS=10,
        MAX_HOLD_TIME_SECONDS=5,
        CONTROL_PLANE_ENABLED=True,
        CONTROL_PLANE_TOKEN=None,
    )
    coupled_errors = coupled.validate()
    assert any("must be less than" in error for error in coupled_errors)
    assert "CONTROL_PLANE_TOKEN is required when CONTROL_PLANE_ENABLED=true" in coupled_errors


def test_validate_secret_access_and_deployment_stage_guards():
    live_environment = _variant(
        OPERATING_MODE="live", SECRET_PROVIDER="environment", DEPLOYMENT_STAGE="production"
    )
    assert "Live mode requires SECRET_PROVIDER=file or keyring" in live_environment.validate()

    standby_writer_key = _variant(INSTANCE_ROLE="standby", KALSHI_KEY_ACCESS="trading")
    assert "Standby monitoring requires a read-only Kalshi key" in standby_writer_key.validate()

    submitting_read_only = _variant(SUBMISSIONS_ENABLED=True, KALSHI_KEY_ACCESS="read_only")
    assert "Order submission requires a trading-enabled Kalshi key" in submitting_read_only.validate()

    mismatched = _variant(OPERATING_MODE="shadow", DEPLOYMENT_STAGE="demo")
    assert "DEPLOYMENT_STAGE does not match OPERATING_MODE" in mismatched.validate()

    oversized_canary = _variant(
        OPERATING_MODE="live",
        SECRET_PROVIDER="file",
        DEPLOYMENT_STAGE="tiny_production",
        PRODUCTION_ALLOCATION_FRACTION=0.02,
    )
    assert any("tiny_production allocation" in error for error in oversized_canary.validate())


def test_tiny_production_effective_limits_are_bounded():
    assert config.Config.DEPLOYMENT_ALLOCATION_MULTIPLIER in {0.01, 1.0}
    assert config.Config.EFFECTIVE_MAX_POSITION_SIZE >= 1
    assert config.Config.EFFECTIVE_MAX_TOTAL_EXPOSURE >= 1


def test_print_config_redacts_secrets(capsys):
    printable = _variant(
        KALSHI_API_KEY_ID="abcdefgh-secret",
        KALSHI_PRIVATE_KEY_PATH="C:/sensitive/private.pem",
        PINNODDS_API_KEY="12345678-secret",
    )
    printable.print_config()
    output = capsys.readouterr().out
    assert "Kalshi Credentials Loaded: True" in output
    assert "Pinnodds Credentials Loaded: True" in output
    assert "abcdefgh" not in output
    assert "12345678" not in output
    assert "private.pem" not in output


def test_betfair_odds_verification_settings_are_validated():
    assert _variant(BETFAIR_ODDS_VERIFICATION_MODE="off")._validate_betfair_odds() == []
    assert _variant(BETFAIR_ODDS_VERIFICATION_MODE="sometimes")._validate_betfair_odds() == [
        "BETFAIR_ODDS_VERIFICATION_MODE must be off, observe, or enforce"
    ]
    assert _variant(BETFAIR_ODDS_VERIFICATION_MODE="enforce", OPERATING_MODE="replay",
                    BETFAIR_ODDS_API_KEY=None)._validate_betfair_odds() == []

    valid = dict(
        BETFAIR_ODDS_VERIFICATION_MODE="observe", OPERATING_MODE="shadow",
        BETFAIR_ODDS_API_KEY="real",
        BETFAIR_ODDS_WS_URL="wss://betfair-odds.com/betfair/live/v1/stream",
        BETFAIR_ODDS_WS_MODE="full",
        BETFAIR_ODDS_MAX_AGE_SECONDS=45, BETFAIR_ODDS_MIN_LIQUIDITY=20,
        BETFAIR_ODDS_MAX_SPREAD=0.03, BETFAIR_ODDS_START_TOLERANCE_MINUTES=30,
        BETFAIR_ODDS_MIN_EDGE=0,
    )
    assert _variant(**valid)._validate_betfair_odds() == []
    assert _variant(**{**valid, "BETFAIR_ODDS_API_KEY": None})._validate_betfair_odds() == [
        "BETFAIR_ODDS_API_KEY is required when BETFAIR_ODDS_VERIFICATION_MODE is on"
    ]
    assert _variant(**{**valid, "BETFAIR_ODDS_API_KEY": "YOUR_KEY"})._validate_betfair_odds() == [
        "BETFAIR_ODDS_API_KEY still contains an example placeholder"
    ]
    invalid = _variant(**{
        **valid, "BETFAIR_ODDS_WS_URL": "https://x", "BETFAIR_ODDS_WS_MODE": "chunky", "BETFAIR_ODDS_MAX_AGE_SECONDS": 0,
        "BETFAIR_ODDS_MIN_LIQUIDITY": 0, "BETFAIR_ODDS_MAX_SPREAD": 0,
        "BETFAIR_ODDS_START_TOLERANCE_MINUTES": 0, "BETFAIR_ODDS_MIN_EDGE": 1,
    })._validate_betfair_odds()
    assert invalid == [
        "BETFAIR_ODDS_WS_URL must be a WS(S) URL",
        "BETFAIR_ODDS_WS_MODE must be full or delta",
        "BETFAIR_ODDS_MAX_AGE_SECONDS must be positive",
        "BETFAIR_ODDS_MIN_LIQUIDITY must be positive",
        "BETFAIR_ODDS_MAX_SPREAD must be positive",
        "BETFAIR_ODDS_START_TOLERANCE_MINUTES must be positive",
        "BETFAIR_ODDS_MIN_EDGE must be between -1 and 1",
    ]


def test_pinnodds_url_must_be_the_live_stream():
    message = "PINNODDS_SSE_URL must be the live /odds-drop stream; prematch is not traded"
    assert message in _variant(PINNODDS_SSE_URL="https://pinnodds.com/odds-drop-prematch").validate()
    assert message not in _variant(PINNODDS_SSE_URL="https://pinnodds.com/odds-drop").validate()
    assert message not in _variant(PINNODDS_SSE_URL="https://pinnodds.com/odds-drop?min_drop=2").validate()


@pytest.mark.parametrize("timeout,valid", [(0, False), (1, True), (30, True), (31, False)])
def test_maker_exit_timeout_is_bounded(timeout, valid):
    errors = _variant(MAKER_EXIT_TIMEOUT_SECONDS=timeout).validate()
    message = f"MAKER_EXIT_TIMEOUT_SECONDS must be between 1 and 30, got {timeout}"
    assert (message not in errors) is valid


def test_kalshi_endpoints_follow_the_operating_mode():
    demo_rest = "https://external-api.demo.kalshi.co/trade-api/v2"
    demo_ws = "wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2"
    prod_rest = "https://external-api.kalshi.com/trade-api/v2"
    prod_ws = "wss://external-api-ws.kalshi.com/trade-api/ws/v2"
    assert config._derive_kalshi_ws_url(demo_rest) == demo_ws
    assert config._derive_kalshi_ws_url(prod_rest) == prod_ws

    def endpoint_errors(mode, rest, ws):
        return [error for error in _variant(
            OPERATING_MODE=mode, KALSHI_BASE_URL=rest, KALSHI_WS_URL=ws,
        ).validate() if "Kalshi" in error and ("environment" in error)]

    assert endpoint_errors("demo", demo_rest, demo_ws) == []
    assert endpoint_errors("shadow", prod_rest, prod_ws) == []
    assert endpoint_errors("live", prod_rest, prod_ws) == []
    assert endpoint_errors("shadow", demo_rest, demo_ws) == [
        "Shadow mode cannot use the Kalshi demo REST environment"]
    assert endpoint_errors("live", demo_rest, demo_ws) == [
        "Live mode cannot use the Kalshi demo REST environment"]
    assert endpoint_errors("demo", prod_rest, prod_ws) == [
        "Demo mode requires the Kalshi demo REST environment"]
    mixed = "KALSHI_WS_URL must use the same Kalshi environment as KALSHI_BASE_URL"
    assert endpoint_errors("shadow", prod_rest, demo_ws) == [mixed]
    assert endpoint_errors("demo", demo_rest, prod_ws) == [mixed]
    assert endpoint_errors("replay", prod_rest, demo_ws) == []


@pytest.mark.parametrize("requested,api_key,expected", [
    (None, None, "off"),
    ("enforce", None, "enforce"),        # no key: Pinnodds only, whatever is requested
    ("observe", "   ", "off"),       # a blank key is no key
    (None, "real-key", "observe"),   # key present: both sources, observe by default
    ("observe", "real-key", "observe"),
    (" Enforce ", "real-key", "enforce"),
    ("off", "real-key", "off"),      # explicit off still wins with a key
])
def test_betfair_odds_runs_only_with_an_api_key(requested, api_key, expected):
    assert config._betfair_odds_mode(requested, api_key) == expected


def test_print_config_names_the_odds_sources(capsys):
    _variant(BETFAIR_ODDS_VERIFICATION_MODE="off", BETFAIR_ODDS_API_KEY=None).print_config()
    assert "Odds Sources: Pinnodds only (no BETFAIR_ODDS_API_KEY)" in capsys.readouterr().out
    _variant(BETFAIR_ODDS_VERIFICATION_MODE="off", BETFAIR_ODDS_API_KEY="k").print_config()
    assert "Odds Sources: Pinnodds only\n" in capsys.readouterr().out
    _variant(BETFAIR_ODDS_VERIFICATION_MODE="enforce", BETFAIR_ODDS_API_KEY="k").print_config()
    assert "Odds Sources: Pinnodds + betfair-odds (enforce)" in capsys.readouterr().out


@pytest.mark.parametrize("rate", [-.01, 1, float("nan"), float("inf")])
def test_betfair_commission_rate_invalid_even_when_disabled(rate):
    errors = _variant(BETFAIR_ODDS_VERIFICATION_MODE="off",
                      BETFAIR_ODDS_COMMISSION_RATE=rate)._validate_betfair_odds()
    assert errors == ["BETFAIR_ODDS_COMMISSION_RATE must be between 0 (inclusive) and 1 (exclusive)"]


@pytest.mark.parametrize("rate", [0, .02, .05])
def test_betfair_commission_rate_valid(rate):
    assert _variant(BETFAIR_ODDS_VERIFICATION_MODE="off",
                    BETFAIR_ODDS_COMMISSION_RATE=rate)._validate_betfair_odds() == []


@pytest.mark.parametrize("age", [0, -1, float("nan"), float("inf")])
def test_quote_freshness_limit_must_be_finite_positive(age):
    errors = _variant(BETFAIR_ODDS_VERIFICATION_MODE="enforce", OPERATING_MODE="shadow",
                      BETFAIR_ODDS_API_KEY="real", BETFAIR_ODDS_MAX_QUOTE_AGE_SECONDS=age)._validate_betfair_odds()
    assert "BETFAIR_ODDS_MAX_QUOTE_AGE_SECONDS must be finite and positive" in errors


def test_explicit_enforce_without_credentials_fails_validation():
    mode = config._betfair_odds_mode("enforce", None)
    assert mode == "enforce"
    errors = _variant(BETFAIR_ODDS_VERIFICATION_MODE=mode, OPERATING_MODE="shadow",
                      BETFAIR_ODDS_API_KEY=None)._validate_betfair_odds()
    assert "BETFAIR_ODDS_API_KEY is required when BETFAIR_ODDS_VERIFICATION_MODE is on" in errors


@pytest.mark.parametrize("limit", [0, -1, 67108865])
def test_betfair_message_limit_is_bounded(limit):
    errors = _variant(BETFAIR_ODDS_VERIFICATION_MODE="observe", OPERATING_MODE="shadow",
                      BETFAIR_ODDS_API_KEY="real", BETFAIR_ODDS_MAX_MESSAGE_BYTES=limit)._validate_betfair_odds()
    assert "BETFAIR_ODDS_MAX_MESSAGE_BYTES must be between 1 and 67108864" in errors


@pytest.mark.parametrize("requested,betfair_mode,expected", [
    (None, "off", True),           # Pinnodds only: verify against REST
    ("", "observe", True),         # observe never blocks, so REST stays on
    ("  ", "observe", True),
    (None, "enforce", False),      # Betfair blocks unconfirmed entries itself
    ("", "enforce", False),
    ("true", "enforce", True),     # explicit values win
    (" TRUE ", "off", True),
    ("false", "observe", False),
    ("no", "off", False),
])
def test_rest_verification_defaults_off_only_in_betfair_enforce_mode(requested, betfair_mode, expected):
    assert config._rest_verification_enabled(requested, betfair_mode) is expected


@pytest.mark.parametrize("window", [0, 31])
def test_betfair_suspension_window_must_be_in_range(window):
    errors = _variant(
        BETFAIR_ODDS_VERIFICATION_MODE="observe", OPERATING_MODE="shadow",
        BETFAIR_ODDS_API_KEY="real", BETFAIR_ODDS_WS_URL="wss://betfair-odds.com/betfair/live/v1/stream",
        BETFAIR_ODDS_WS_MODE="full", BETFAIR_ODDS_MAX_AGE_SECONDS=45, BETFAIR_ODDS_MIN_LIQUIDITY=20,
        BETFAIR_ODDS_MAX_SPREAD=0.03, BETFAIR_ODDS_START_TOLERANCE_MINUTES=30, BETFAIR_ODDS_MIN_EDGE=0,
        BETFAIR_ODDS_SUSPENSION_WINDOW_SECONDS=window,
    )._validate_betfair_odds()
    assert errors == ["BETFAIR_ODDS_SUSPENSION_WINDOW_SECONDS must be finite and in (0, 30]"]
