"""Pinnacle max-stake (`limit`) recording and the optional minimum-limit entry filter."""

from unittest.mock import Mock

import pytest

import config
import main
from src.pinnacle.limits import parse_sport_limits, pinnacle_stake_limit
from src.strategy.latency_tracker import alert_context
from tests.main.orchestration_helpers import _bot

SOCCER, TENNIS, BASEBALL = 1, 2, 6


def _odds(limit=5000, sport_id=BASEBALL, **drop):
    return {"id": "event", "sport_id": sport_id, "home": "Yankees", "away": "Red Sox",
            "starts": "2026-10-02T23:05:00Z", "outcome_count": 2,
            "pinnodds_drop": {"outcome": "home", "limit": limit, **drop}}


def _variant(**values):
    return type("TestConfig", (config.Config,), values)


@pytest.mark.parametrize("message,expected", [
    (_odds(5000), 5000.0),
    (_odds("2500.5"), 2500.5),
    (_odds(0), 0.0),
    (_odds(None), None),
    (_odds(True), None),
    (_odds("lots"), None),
    (_odds([1]), None),
    (_odds(float("nan")), None),
    (_odds(float("inf")), None),
    (_odds(-1), None),
    ({"id": "event"}, None),                      # REST snapshot: no drop alert
    ({"pinnodds_drop": "not-a-dict"}, None),
    (None, None),
])
def test_stake_limit_is_read_only_from_a_valid_alert_value(message, expected):
    assert pinnacle_stake_limit(message) == expected


def test_sport_limits_accept_aliases_ids_and_blank_entries():
    assert parse_sport_limits("") == {}
    assert parse_sport_limits(None) == {}
    assert parse_sport_limits(" soccer:2000, ,tennis:500,6:0 ") == {SOCCER: 2000.0, TENNIS: 500.0, BASEBALL: 0.0}


@pytest.mark.parametrize("value,message", [
    ("soccer", "expected sport:limit"),
    ("cricketish:100", "Unknown Pinnodds sport"),
    ("soccer:many", "could not convert"),
    ("soccer:-1", "finite and non-negative"),
    ("soccer:nan", "finite and non-negative"),
])
def test_sport_limits_reject_malformed_values(value, message):
    with pytest.raises(ValueError, match=message):
        parse_sport_limits(value)


def test_minimum_limit_uses_sport_override_then_global_and_fails_closed():
    cls = _variant(PINNACLE_MIN_LIMIT=1000.0, PINNACLE_MIN_LIMIT_BY_SPORT="soccer:3000")
    assert cls.pinnacle_min_limit(SOCCER) == 3000.0
    assert cls.pinnacle_min_limit(TENNIS) == 1000.0
    assert cls.pinnacle_min_limit(None) == 1000.0
    broken = _variant(PINNACLE_MIN_LIMIT=0.0, PINNACLE_MIN_LIMIT_BY_SPORT="soccer")
    assert broken.pinnacle_min_limit(TENNIS) == float("inf")


def test_minimum_limit_settings_are_validated():
    assert _variant(PINNACLE_MIN_LIMIT=0.0, PINNACLE_MIN_LIMIT_BY_SPORT="")._validate_pinnacle_limits() == []
    assert _variant(PINNACLE_LIMIT_RANK_WEIGHT=1.5, PINNACLE_MIN_NVP_MOVE=1.0)._validate_pinnacle_limits() == [
        "PINNACLE_LIMIT_RANK_WEIGHT must be between 0 and 1",
        "PINNACLE_MIN_NVP_MOVE must be at least 0 and below 1",
    ]
    assert _variant(PINNACLE_LIMIT_RANK_WEIGHT=-0.1,
                    PINNACLE_MIN_NVP_MOVE=float("nan"))._validate_pinnacle_limits() == [
        "PINNACLE_LIMIT_RANK_WEIGHT must be between 0 and 1",
        "PINNACLE_MIN_NVP_MOVE must be at least 0 and below 1",
    ]
    assert _variant(PINNACLE_MIN_LIMIT=500.0,
                    PINNACLE_MIN_LIMIT_BY_SPORT="tennis:200")._validate_pinnacle_limits() == []
    errors = _variant(PINNACLE_MIN_LIMIT=float("nan"),
                      PINNACLE_MIN_LIMIT_BY_SPORT="soccer:-5")._validate_pinnacle_limits()
    assert errors == [
        "PINNACLE_MIN_LIMIT must be finite and non-negative",
        "PINNACLE_MIN_LIMIT_BY_SPORT is invalid: limit for 'soccer' must be finite and non-negative",
    ]
    assert _variant(PINNACLE_MIN_LIMIT=-1.0, PINNACLE_MIN_LIMIT_BY_SPORT="")._validate_pinnacle_limits() == [
        "PINNACLE_MIN_LIMIT must be finite and non-negative",
    ]


def test_default_configuration_records_limits_without_filtering():
    assert config.Config.PINNACLE_MIN_LIMIT == 0
    assert config.Config.pinnacle_min_limit(SOCCER) == 0


def test_latency_signal_context_records_the_alert_limit():
    assert alert_context(_odds(7500))["pinnacle_limit"] == 7500.0
    assert alert_context({"id": "event"})["pinnacle_limit"] is None


def test_evaluation_fields_include_limit_outcome_and_minimum(monkeypatch):
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_LIMIT", 250.0)
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_LIMIT_BY_SPORT", "")
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_NVP_MOVE", 0.01)
    monkeypatch.setattr(main.Config, "PINNODDS_ENTRY_MAX_AGE_SECONDS", 5.0)
    monkeypatch.setattr(main.Config, "OPPORTUNITY_TTL_SECONDS", 5.0)
    assert main.LatencyBot._pinnacle_signal_fields({**_odds(900), "_pinnacle_nvp_move": 0.02}) == {
        "pinnacle_limit": 900.0, "pinnacle_limit_outcome": "home", "pinnacle_min_limit": 250.0,
        "pinnacle_nvp_move": 0.02, "pinnacle_min_nvp_move": 0.01,
        "pinnacle_reference_age_seconds": None, "pinnacle_entry_max_age_seconds": 5.0,
    }
    assert main.LatencyBot._pinnacle_signal_fields(None) == {
        "pinnacle_limit": None, "pinnacle_limit_outcome": None, "pinnacle_min_limit": 250.0,
        "pinnacle_nvp_move": None, "pinnacle_min_nvp_move": 0.01,
        "pinnacle_reference_age_seconds": None, "pinnacle_entry_max_age_seconds": 5.0,
    }


async def _evaluate(odds, monkeypatch, *, minimum, by_sport=""):
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_LIMIT", minimum)
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_LIMIT_BY_SPORT", by_sport)
    monkeypatch.setattr(main.Config, "PINNACLE_MIN_NVP_MOVE", 0.0)
    monkeypatch.setattr(main.Config, "BETFAIR_ODDS_VERIFICATION_MODE", "off")
    monkeypatch.setattr("src.utils.liquidity_filter.check_market_liquidity_and_fees",
                        lambda **_: (True, None))
    bot = _bot()
    bot._ticker_pinnacle_role = {"HOME": "home"}
    bot.orderbook_manager.get_best_bid = Mock(return_value=40)
    await bot._evaluate_side_entry(
        ticker="HOME", side="yes", label="YES (Yankees)", fair_prob=.7, ask=45,
        edge=.2, edge_raw=.2, exit_price=60, market={"ticker": "HOME", "volume_24h": 1},
        orderbook={}, market_metadata={"event_ticker": "EVT"}, calculation={},
        odds_data=odds, team_code="NYY", outcome_count=2,
    )
    payloads = [call.kwargs["payload"] for call in bot.event_recorder.capture.await_args_list]
    return bot, payloads


@pytest.mark.asyncio
@pytest.mark.parametrize("odds", [_odds(None), {"id": "event", "sport_id": BASEBALL}, _odds(10)])
async def test_disabled_filter_never_blocks_an_entry(odds, monkeypatch):
    bot, _ = await _evaluate(odds, monkeypatch, minimum=0.0)
    bot.executor.execute_trade.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("limit,reason", [
    (999.99, "pinnacle_limit_below_minimum"),
    (None, "pinnacle_limit_missing"),
    ("garbage", "pinnacle_limit_missing"),
])
async def test_enabled_filter_rejects_low_or_unknown_limits(limit, reason, monkeypatch):
    bot, payloads = await _evaluate(_odds(limit), monkeypatch, minimum=1000.0)
    bot.executor.execute_trade.assert_not_awaited()
    rejected = [p for p in payloads if p.get("reason") == reason]
    assert len(rejected) == 1
    assert rejected[0]["pinnacle_min_limit"] == 1000.0
    assert rejected[0]["pinnacle_limit_outcome"] == "home"


@pytest.mark.asyncio
async def test_enabled_filter_admits_limits_at_or_above_the_minimum(monkeypatch):
    bot, _ = await _evaluate(_odds(1000), monkeypatch, minimum=1000.0)
    bot.executor.execute_trade.assert_awaited_once()


@pytest.mark.asyncio
async def test_sport_override_replaces_the_global_minimum(monkeypatch):
    low_bar, _ = await _evaluate(_odds(600), monkeypatch, minimum=1000.0, by_sport="baseball:500")
    low_bar.executor.execute_trade.assert_awaited_once()
    high_bar, _ = await _evaluate(_odds(600, sport_id=SOCCER), monkeypatch,
                                  minimum=100.0, by_sport="soccer:2000")
    high_bar.executor.execute_trade.assert_not_awaited()
