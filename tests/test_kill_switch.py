import ast
from pathlib import Path
from datetime import datetime, timedelta

import pytest

from src.utils.kill_switch import KillSwitchConfig, KillSwitchManager


def test_daily_loss_trips_kill_switch():
    manager = KillSwitchManager(KillSwitchConfig(max_daily_loss=100))

    trip = manager.evaluate({
        "daily_pnl": -101,
        "pinnodds_connected": True,
        "kalshi_connected": True,
        "positions": [],
    })

    assert trip.reason == "daily_loss_exceeded"


def test_daily_loss_includes_unrealized_pnl():
    manager = KillSwitchManager(KillSwitchConfig(max_daily_loss=100))

    trip = manager.evaluate({
        "daily_pnl": -40,
        "unrealized_pnl": -61,
        "pinnodds_connected": True,
        "kalshi_connected": True,
        "positions": [],
    })

    assert trip.reason == "daily_loss_exceeded"
    assert "unrealized=$-61.00" in trip.details


def test_daily_loss_does_not_trip_when_unrealized_offsets_realized_loss():
    manager = KillSwitchManager(KillSwitchConfig(max_daily_loss=100))

    trip = manager.evaluate({
        "daily_pnl": -101,
        "unrealized_pnl": 10,
        "pinnodds_connected": True,
        "kalshi_connected": True,
        "positions": [],
    })

    assert trip is None


def test_kill_switch_mark_price_uses_bid_when_available():
    from main import LatencyBot

    assert LatencyBot._resolve_kill_switch_mark_price(
        entry_price=55,
        best_bid=52,
    ) == 52


def test_kill_switch_mark_price_uses_stop_floor_without_bid(monkeypatch):
    from main import LatencyBot

    monkeypatch.setattr("config.Config.MAX_LOSS_CENTS", 5)

    assert LatencyBot._resolve_kill_switch_mark_price(
        entry_price=55,
        best_bid=None,
    ) == 50


def test_unmapped_events_trip_inside_window():
    manager = KillSwitchManager(
        KillSwitchConfig(max_unmapped_events=3, window_seconds=60)
    )
    for _ in range(3):
        manager.record_unmapped_event(now=100)

    trip = manager.evaluate({
        "daily_pnl": 0,
        "pinnodds_connected": True,
        "kalshi_connected": True,
        "positions": [],
    }, now=120)

    assert trip.reason == "too_many_unmapped_events"


def test_repeated_unmapped_event_counts_once_inside_window():
    manager = KillSwitchManager(
        KillSwitchConfig(max_unmapped_events=3, window_seconds=60)
    )
    warriors_grizzlies_key = "pinnodds:12345"

    for now in [100, 101, 102, 103]:
        manager.record_unmapped_event(
            now=now,
            event_key=warriors_grizzlies_key,
        )

    manager.record_unmapped_event(now=104, event_key="pinnodds:test")

    trip = manager.evaluate({
        "daily_pnl": 0,
        "pinnodds_connected": True,
        "kalshi_connected": True,
        "positions": [],
    }, now=105)

    assert trip is None


def test_record_unmapped_event_requires_keyword_arguments():
    manager = KillSwitchManager(KillSwitchConfig())

    with pytest.raises(TypeError):
        manager.record_unmapped_event("pinnodds:12345")


def test_main_records_unmapped_event_key_by_keyword():
    main_path = Path(__file__).resolve().parents[1] / "main.py"
    tree = ast.parse(main_path.read_text(encoding="utf-8"))
    calls = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "record_unmapped_event"
    ]

    assert calls
    for call in calls:
        assert call.args == []
        assert any(keyword.arg == "event_key" for keyword in call.keywords)


def test_distinct_unmapped_events_still_trip_inside_window():
    manager = KillSwitchManager(
        KillSwitchConfig(max_unmapped_events=3, window_seconds=60)
    )
    warriors_grizzlies_key = "pinnodds:12345"

    for now in [100, 101, 102, 103]:
        manager.record_unmapped_event(
            now=now,
            event_key=warriors_grizzlies_key,
        )
    manager.record_unmapped_event(now=104, event_key="pinnodds:test")
    manager.record_unmapped_event(now=105, event_key="pinnodds:67890")

    trip = manager.evaluate({
        "daily_pnl": 0,
        "pinnodds_connected": True,
        "kalshi_connected": True,
        "positions": [],
    }, now=106)

    assert trip.reason == "too_many_unmapped_events"
    assert "3 unique unmapped events" in trip.details


def test_stale_orderbook_rate_trips_after_minimum_samples():
    manager = KillSwitchManager(
        KillSwitchConfig(
            max_orderbook_stale_rate=0.5,
            min_orderbook_stale_samples=4,
        )
    )
    for stale in [True, True, False, True]:
        manager.record_orderbook_check(stale=stale, now=100)

    trip = manager.evaluate({
        "daily_pnl": 0,
        "pinnodds_connected": True,
        "kalshi_connected": True,
        "positions": [],
    }, now=100)

    assert trip.reason == "stale_orderbook_rate_high"


def test_disconnect_grace_trips_after_threshold():
    manager = KillSwitchManager(
        KillSwitchConfig(disconnect_grace_seconds=5)
    )

    assert manager.evaluate({
        "daily_pnl": 0,
        "pinnodds_connected": False,
        "kalshi_connected": True,
        "positions": [],
    }, now=100) is None

    trip = manager.evaluate({
        "daily_pnl": 0,
        "pinnodds_connected": False,
        "kalshi_connected": True,
        "positions": [],
    }, now=106)

    assert trip.reason == "pinnodds_disconnected"


def test_pinnodds_stale_message_trips_kill_switch():
    manager = KillSwitchManager(
        KillSwitchConfig(max_pinnodds_message_age_seconds=5)
    )

    trip = manager.evaluate({
        "daily_pnl": 0,
        "pinnodds_connected": True,
        "pinnodds_last_message_at": 94,
        "kalshi_connected": True,
        "positions": [],
    }, now=100)

    assert trip.reason == "pinnodds_stale"


def test_unmanaged_position_trips_after_grace():
    manager = KillSwitchManager(
        KillSwitchConfig(position_exit_grace_seconds=2)
    )
    entry_time = datetime.now() - timedelta(seconds=3)

    trip = manager.evaluate({
        "daily_pnl": 0,
        "pinnodds_connected": True,
        "kalshi_connected": True,
        "positions": [{"ticker": "KXTEST-TEAM", "entry_time": entry_time}],
        "exit_managed_tickers": set(),
        "pending_exit_tickers": set(),
    })

    assert trip.reason == "position_not_exit_managed"


def test_pending_exit_counts_as_exit_managed():
    manager = KillSwitchManager(
        KillSwitchConfig(position_exit_grace_seconds=0)
    )

    trip = manager.evaluate({
        "daily_pnl": 0,
        "pinnodds_connected": True,
        "kalshi_connected": True,
        "positions": [{"ticker": "KXTEST-TEAM", "entry_time": datetime.now()}],
        "exit_managed_tickers": set(),
        "pending_exit_tickers": {"KXTEST-TEAM"},
    })

    assert trip is None
