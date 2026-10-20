"""Operator controls, supervised startup and dashboard credential overrides.

These paths must be exercised explicitly: a developer machine with a saved
dashboard configuration covers some of them incidentally, while CI has none.
"""

import json
from unittest.mock import MagicMock
import uuid

import pytest

import config
import main
from config import Config
from tests.test_dashboard_position_exit import bot_and_request
from tests.test_main_initialization import _replace_components
from tests.factories import make_bot


# --- config.py: supervisor token and dashboard credential overrides ---------

def test_supervised_engine_takes_control_token_from_supervisor(monkeypatch):
    monkeypatch.setenv("LATENCYSCALP_PROCESS_INSTANCE", "run-1")
    monkeypatch.setenv("CONTROL_PLANE_TOKEN", "from-supervisor")
    monkeypatch.setattr(config, "_dashboard_credentials", {"CONTROL_PLANE_TOKEN": "from-dashboard"})
    assert config._secret_value("CONTROL_PLANE_TOKEN") == "from-supervisor"


def test_dashboard_credentials_override_secret_provider(monkeypatch):
    monkeypatch.delenv("LATENCYSCALP_PROCESS_INSTANCE", raising=False)
    monkeypatch.setattr(config, "_dashboard_credentials", {
        "PINNODDS_API_KEY": "dashboard-key",
        "KALSHI_PRIVATE_KEY_PATH": "data/private-keys/kalshi.pem",
    })
    assert config._secret_value("PINNODDS_API_KEY", "default") == "dashboard-key"
    assert config._secret_file("KALSHI_PRIVATE_KEY_PATH") == "data/private-keys/kalshi.pem"


@pytest.mark.parametrize("setting,value,message", [
    ("PENDING_EXIT_STALE_SECONDS", 0.0, "PENDING_EXIT_STALE_SECONDS must be positive"),
    ("STALE_EXIT_BID_MAX_AGE_SECONDS", 0.0, "STALE_EXIT_BID_MAX_AGE_SECONDS must be finite"),
    ("STALE_EXIT_BID_MAX_AGE_SECONDS", float("inf"), "STALE_EXIT_BID_MAX_AGE_SECONDS must be finite"),
    ("MAX_PINNACLE_OVERROUND", 0.95, "Pinnacle overround bounds"),
    ("MIN_PINNACLE_OVERROUND", 1.05, "Pinnacle overround bounds"),
    ("MIN_PINNACLE_OVERROUND", 0.0, "Pinnacle overround bounds"),
])
def test_invalid_safety_settings_fail_validation(monkeypatch, setting, value, message):
    monkeypatch.setattr(Config, setting, value)
    assert any(message in error for error in Config.validate())


# --- main.py: supervised startup --------------------------------------------

def test_supervised_startup_reports_configuration_errors(monkeypatch):
    monkeypatch.setenv("LATENCYSCALP_PROCESS_INSTANCE", "run-1")
    monkeypatch.delenv("LATENCYSCALP_STARTUP_ERRORS", raising=False)
    monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: ["bad edge", "bad key"]))
    with pytest.raises(SystemExit):
        main.LatencyBot()
    assert json.loads(main.os.environ["LATENCYSCALP_STARTUP_ERRORS"]) == ["bad edge", "bad key"]


@pytest.mark.parametrize("revision,start_paused,paused", [
    ("", None, False),
    ("", "true", True),
    ("rev-7", None, True),
])
def test_dashboard_starts_engine_with_entries_paused(monkeypatch, revision, start_paused, paused):
    instances = _replace_components(monkeypatch)
    monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
    monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
    monkeypatch.setattr(main.Config, "DASHBOARD_REVISION", revision, raising=False)
    if start_paused is None:
        monkeypatch.delenv("DASHBOARD_START_PAUSED", raising=False)
    else:
        monkeypatch.setenv("DASHBOARD_START_PAUSED", start_paused)
    main.LatencyBot()
    pause = instances["ExchangeLifecycleSupervisor"].machine.pause
    assert pause.called == paused
    if paused:
        pause.assert_called_once_with("operator_pause")


# --- main.py: operator commands ---------------------------------------------

def _commandable_bot(monkeypatch):
    bot, request, position, book = bot_and_request(monkeypatch)
    # tests/test_kalshi_urls.py reloads the config module, so config.Config
    # may no longer be the class main.py reads; patch the one in use.
    monkeypatch.setattr(main.Config, "OPERATING_MODE", "live")
    monkeypatch.setattr(main.Config, "SUBMISSIONS_ENABLED", True)
    recorded = []
    monkeypatch.setattr("src.dashboard.diagnostics.record_stop", recorded.append)
    bot.request_shutdown = MagicMock()
    return bot, request, position, recorded


def test_operator_shutdown_records_reason_and_requests_shutdown(monkeypatch):
    bot, _, _, recorded = _commandable_bot(monkeypatch)
    assert bot._operator_shutdown()["state"] == "requested"
    assert recorded == ["Safe shutdown requested by the operator."]
    bot.request_shutdown.assert_called_once_with()


def test_operator_emergency_exit_flags_monitor_and_requests_shutdown(monkeypatch):
    bot, _, _, recorded = _commandable_bot(monkeypatch)
    assert bot._operator_emergency_exit()["state"] == "requested"
    assert recorded == ["Emergency exit requested by the operator."]
    assert bot.exit_monitor.emergency_requested is True
    bot.request_shutdown.assert_called_once_with()


@pytest.mark.asyncio
@pytest.mark.parametrize("change,message", [
    ("not_a_dict", "Invalid position exit request"),
    ("extra_field", "Invalid position exit request"),
    ("non_string", "Invalid position exit request"),
    ("bad_uuid", "Invalid exit request ID"),
    ("non_canonical_uuid", "Invalid exit request ID"),
])
async def test_malformed_operator_exit_request_is_rejected(monkeypatch, change, message):
    bot, request, _, _ = _commandable_bot(monkeypatch)
    changed = {
        "not_a_dict": lambda: ["not", "a", "dict"],
        "extra_field": lambda: {**request, "extra": "x"},
        "non_string": lambda: {**request, "ticker": 7},
        "bad_uuid": lambda: {**request, "id": "not-a-uuid"},
        "non_canonical_uuid": lambda: {**request, "id": request["id"].upper()},
    }[change]()
    with pytest.raises(RuntimeError, match=message):
        await bot._operator_exit_position(changed)
    assert not bot.exit_monitor.operator_exit_positions


@pytest.mark.asyncio
async def test_operator_exit_needs_an_engine_that_can_submit(monkeypatch):
    bot, request, _, _ = _commandable_bot(monkeypatch)
    monkeypatch.setattr(main.Config, "SUBMISSIONS_ENABLED", False)
    monkeypatch.setattr(main.Config, "PAPER_TRADING", False)  # record-only shadow or replay
    with pytest.raises(RuntimeError, match="cannot submit orders"):
        await bot._operator_exit_position(request)
    # Shadow paper trading exits through its paper exchange like live.
    monkeypatch.setattr(main.Config, "PAPER_TRADING", True)
    try:
        await bot._operator_exit_position(request)
    except RuntimeError as error:
        assert "cannot submit orders" not in str(error)


@pytest.mark.asyncio
async def test_operator_exit_id_cannot_be_reused_for_another_position(monkeypatch):
    bot, request, _, _ = _commandable_bot(monkeypatch)
    await bot._operator_exit_position(request)
    with pytest.raises(RuntimeError, match="already belongs to another position"):
        await bot._operator_exit_position({**request, "ticker": "OTHER"})


@pytest.mark.asyncio
async def test_operator_exit_requests_are_capped(monkeypatch):
    bot, request, _, _ = _commandable_bot(monkeypatch)
    await bot._operator_exit_position(request)  # Creates the request registry
    bot._position_exit_requests.update({str(uuid.uuid4()): {} for _ in range(10000)})
    with pytest.raises(RuntimeError, match="capacity reached"):
        await bot._operator_exit_position({**request, "id": str(uuid.uuid4())})


@pytest.mark.asyncio
@pytest.mark.parametrize("registers", [True, False])
async def test_operator_exit_registers_unmonitored_position(monkeypatch, registers):
    bot, request, _, _ = _commandable_bot(monkeypatch)
    bot.exit_monitor.position_targets.clear()
    bot.exit_monitor.register_reconciled_position = MagicMock(return_value=registers)
    if registers:
        assert (await bot._operator_exit_position(request))["state"] == "accepted"
        assert bot.exit_monitor.operator_exit_positions == {"TEST:yes"}
    else:
        with pytest.raises(RuntimeError, match="cannot be registered"):
            await bot._operator_exit_position(request)
        assert not bot.exit_monitor.operator_exit_positions


# --- main.py: dashboard position marks --------------------------------------

def test_position_without_a_bid_gets_no_mark():
    bot = make_bot()
    bot.orderbook_manager = MagicMock()
    bot.orderbook_manager.is_ready.return_value = True
    bot.orderbook_manager.is_stale.return_value = False
    bot.orderbook_manager.get_best_bid.side_effect = lambda ticker, side: None if ticker == "NOBID" else 42
    bot.fee_calculator = MagicMock()
    bot.fee_calculator.calculate_one_way_fees.return_value = 0.02
    marks = bot._monitoring_marks([
        {"ticker": "NOBID", "side": "yes", "size": 3},
        {"ticker": "BID", "side": "yes", "size": 3},
    ])
    assert set(marks) == {"BID:yes"}
    assert marks["BID:yes"]["bid_cents"] == 42
