from datetime import datetime, timedelta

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
