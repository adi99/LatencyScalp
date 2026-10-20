"""Polymarket observer wiring: config, pipeline hook, bot lifecycle, report."""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import config
import main
from scripts import polymarket_lag_report as report
from src.venues import BookTop
from tests.test_main_initialization import _replace_components
from tests.test_main_orchestration import _bot
from tests.test_pipeline import ready, pipeline  # noqa: F401  (fixtures)
from tests.sportsmeld_fakes import pinnodds_message


def _variant(**values):
    return type("TestConfig", (config.Config,), values)


def test_polymarket_settings_are_validated_only_when_enabled():
    assert _variant(POLYMARKET_OBSERVER_ENABLED=False, POLYMARKET_TRADING_ENABLED=False,
                    POLYMARKET_GAMMA_URL="ftp://x")._validate_polymarket_observer() == []
    assert _variant(POLYMARKET_OBSERVER_ENABLED=True)._validate_polymarket_observer() == []
    errors = _variant(
        POLYMARKET_OBSERVER_ENABLED=True, POLYMARKET_GAMMA_URL="http://x", POLYMARKET_MARKET_WS_URL="https://x",
        POLYMARKET_OBSERVER_WINDOW_SECONDS=0, POLYMARKET_OBSERVER_REFERENCE_SIZE=0,
        POLYMARKET_CATALOG_REFRESH_SECONDS=5,
    )._validate_polymarket_observer()
    assert len(errors) == 5
    assert any("POLYMARKET_GAMMA_URL" in error for error in errors)
    invalid = _variant(POLYMARKET_OBSERVER_ENABLED=True, POLYMARKET_OBSERVER_WINDOW_SECONDS=301)
    assert any("POLYMARKET_OBSERVER_WINDOW_SECONDS" in error for error in invalid.validate())


def test_print_config_reports_the_observer(capsys):
    _variant(POLYMARKET_OBSERVER_ENABLED=True).print_config()
    assert "Polymarket Lag Observer: on" in capsys.readouterr().out


@pytest.mark.asyncio
async def test_pipeline_reports_every_normalized_alert_and_contains_failures(ready):  # noqa: F811
    seen = []
    ready.on_normalized = lambda event, normalized: seen.append((event["id"], normalized["fair_home_prob"]))
    message = pinnodds_message()
    assert await ready.process(message) is None  # not yet mapped to Kalshi, still observed
    assert seen and seen[0][0] == message["id"]
    ready.on_normalized = Mock(side_effect=RuntimeError("observer"))
    await ready.process(message)
    ready.on_normalized.assert_called_once()


@pytest.mark.parametrize("enabled,mode,wired", [(True, "shadow", True), (True, "replay", False), (False, "live", False)])
def test_bot_wires_observer_only_when_enabled(monkeypatch, enabled, mode, wired):
    _replace_components(monkeypatch)
    monkeypatch.setattr(main.Config, "validate", classmethod(lambda cls: []))
    monkeypatch.setattr(main.Config, "print_config", classmethod(lambda cls: None))
    monkeypatch.setattr(main.Config, "OPERATING_MODE", mode)
    monkeypatch.setattr(main.Config, "POLYMARKET_OBSERVER_ENABLED", enabled)
    monkeypatch.setattr(main.Config, "KALSHI_TRADING_ENABLED", True)
    sportsmeld = Mock()
    observer = SimpleNamespace(on_normalized=Mock(), matcher=SimpleNamespace(sportsmeld=sportsmeld))
    build = Mock(return_value=observer)
    monkeypatch.setattr(main, "build_lag_observer", build)
    bot = main.LatencyBot()
    assert isinstance(bot.kalshi_venue, main.KalshiVenue)
    assert bot.kalshi_venue.books is bot.orderbook_manager
    assert bot.kalshi_venue.fees is bot.fee_calculator
    assert (bot.polymarket_observer is observer) is wired
    if wired:
        assert build.call_args.kwargs["kalshi_quote"] == bot._kalshi_quote
        assert bot.mapping_pipeline.on_normalized == bot._on_normalized
        bot._on_normalized({"id": "e"}, {"event_id": "e"})
        observer.on_normalized.assert_called_once_with({"id": "e"}, {"event_id": "e"})
        assert bot._normalized_events["e"] == {"event_id": "e"}
        # With Kalshi also trading, one SportsMeld loop drives both venues' matchers.
        assert bot.sportsmeld_resolver._matchers == [bot.mapping_pipeline.matcher, sportsmeld]
        sportsmeld.drive_externally.assert_called_once()


def test_kalshi_quote_finds_the_mapped_ticker_for_a_role(monkeypatch):
    bot = _bot()
    monkeypatch.setattr(main.Config, "POLYMARKET_OBSERVER_REFERENCE_SIZE", 10)
    bot._ticker_pinnacle_event = {"AWAY": "ev", "HOME": "ev", "OTHER": "ev2"}
    bot._ticker_pinnacle_role = {"AWAY": "away", "HOME": "home", "OTHER": "home"}
    bot.kalshi_venue = SimpleNamespace(
        book_top=Mock(return_value=BookTop(bid=0.4, ask=0.45, ready=True)),
        order_fee=Mock(return_value=0.2),
    )
    ticker, top, fee = bot._kalshi_quote("ev", "home")
    assert ticker == "HOME" and top.ask == 0.45
    assert fee(0.45) == pytest.approx(0.02)
    bot.kalshi_venue.order_fee.assert_called_once_with("HOME", 0.45, 10)
    assert bot._kalshi_quote("ev", "draw") is None


@pytest.mark.asyncio
async def test_run_starts_and_shutdown_stops_the_observer(monkeypatch):
    bot = _bot()
    bot.polymarket_observer = SimpleNamespace(start=AsyncMock(), stop=AsyncMock())
    bot.load_kalshi_markets = AsyncMock()
    for loop in ("_cache_cleanup_loop", "_stats_logging_loop", "_kill_switch_loop",
                 "_restore_exit_monitor_state"):
        setattr(bot, loop, AsyncMock())
    monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "standby")
    # Standby stays alive until shutdown is requested (covered by
    # test_a_standby_opens_no_drop_stream_and_spends_no_rest_budget); this
    # test exercises startup and cleanup, not that wait.
    bot._wait_for_shutdown = AsyncMock()
    await bot.run()
    await asyncio.sleep(0)
    bot.polymarket_observer.start.assert_awaited_once()
    bot.polymarket_observer.stop.assert_awaited_once()


# --------------------------------------------------------------------------- report
def _observation(tradeable=True, survived=False, kalshi=True):
    home = {
        "samples": [{"ready": True, "edge": 0.08}], "seconds_delay": 1, "first_ask_change_ms": 400,
        "tradeable_at_receipt": tradeable, "gap_closed_ms": 900 if tradeable else None,
        "survived_delay": survived if tradeable else None,
    }
    if kalshi:
        home["kalshi"] = {"tradeable_at_receipt": True}
    away = {"samples": [{"ready": False, "edge": None}], "seconds_delay": 1, "tradeable_at_receipt": False}
    return {"type": "observation", "sport": "basketball", "outcomes": {"home": home, "away": away}}


def test_report_summarizes_observations(tmp_path, capsys):
    path = tmp_path / "obs.jsonl"
    lines = [json.dumps(_observation()), json.dumps(_observation(survived=True, kalshi=False)), "", "not json",
             json.dumps({"type": "other"}),
             json.dumps({"type": "stats", "alerts": 10, "matched": 2, "no_match": 8})]
    path.write_text("\n".join(lines) + "\n")
    summary = report.summarize(report.read_records(path))
    assert summary["observations"] == 2 and summary["outcomes"] == 4
    assert summary["tradeable_at_receipt"] == 2 and summary["survived_delay"] == 1
    assert summary["gap_closed_ms"][50] == 900 and summary["kalshi_tradeable"] == 1
    assert summary["both_tradeable"] == 1
    text = report.render(summary)
    assert "Matched to Polymarket:    2/10 (20.0%)" in text
    assert "Survived sports delay:    1/2 (50.0%)" in text
    assert "Tradeable on Kalshi" in text
    assert report.main([str(path)]) == 0
    assert "Polymarket lag observation" in capsys.readouterr().out
    assert report.main([str(path), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["observations"] == 2


def test_report_handles_missing_file_and_no_opportunities(tmp_path, capsys):
    assert report.main([str(tmp_path / "missing.jsonl")]) == 1
    assert "POLYMARKET_OBSERVER_ENABLED" in capsys.readouterr().err
    summary = report.summarize([_observation(tradeable=False, kalshi=False)])
    text = report.render(summary)
    assert "No Polymarket outcome met the entry rule" in text and "Alerts seen" not in text
    assert report.percentile([], 0.5) is None
    assert report._rate(0, 0) == "0/0"
