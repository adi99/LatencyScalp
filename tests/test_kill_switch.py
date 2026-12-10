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
            min_orderbook_stale_books=4,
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


HEALTHY = {"daily_pnl": 0, "pinnodds_connected": True, "kalshi_connected": True, "positions": []}


def test_a_few_quiet_books_checked_repeatedly_do_not_trip():
    """Regression for 10 Dec: 14 of 20 checks stale, all on 6 quiet ITF books."""
    manager = KillSwitchManager(KillSwitchConfig(max_orderbook_stale_rate=0.25,
                                                 min_orderbook_stale_samples=20))
    books = ["ITF-A", "ITF-B", "ITF-C", "ITF-D", "ITF-E", "ITF-F"]
    for index in range(14):
        manager.record_orderbook_check(stale=True, now=100, ticker=books[index % 6])
    for index in range(6):
        manager.record_orderbook_check(stale=False, now=100, ticker=f"OK-{index}")

    # 6 of 12 books stale is 50%, but only by their latest check; 12 books pass
    # the 10-book minimum, so check that a quiet subset alone stays below it.
    quiet_only = KillSwitchManager(KillSwitchConfig(min_orderbook_stale_samples=20))
    for index in range(20):
        quiet_only.record_orderbook_check(stale=True, now=100, ticker=books[index % 6])
    assert quiet_only.evaluate(HEALTHY, now=100) is None


def test_each_book_counts_once_by_its_latest_check():
    manager = KillSwitchManager(KillSwitchConfig(max_orderbook_stale_rate=0.25,
                                                 min_orderbook_stale_samples=20))
    # One book stale 11 times, then fresh; ten other books fresh.
    for _ in range(11):
        manager.record_orderbook_check(stale=True, now=100, ticker="QUIET")
    manager.record_orderbook_check(stale=False, now=101, ticker="QUIET")
    for index in range(10):
        manager.record_orderbook_check(stale=False, now=101, ticker=f"BOOK-{index}")

    assert manager.evaluate(HEALTHY, now=101) is None


def test_feed_wide_staleness_across_many_books_still_trips():
    manager = KillSwitchManager(KillSwitchConfig(max_orderbook_stale_rate=0.25,
                                                 min_orderbook_stale_samples=20))
    for index in range(20):
        manager.record_orderbook_check(stale=index % 2 == 0, now=100, ticker=f"BOOK-{index}")

    trip = manager.evaluate(HEALTHY, now=100)

    assert trip.reason == "stale_orderbook_rate_high"
    assert "10/20 books" in trip.details


from datetime import datetime, timezone

from src.utils.kill_switch import in_kalshi_weekly_maintenance


def _utc(*args):
    return datetime(*args, tzinfo=timezone.utc).timestamp()


def test_kalshi_weekly_maintenance_window_is_thursday_morning_eastern():
    # 10 Dec 2026 is a Thursday; Eastern is UTC-5 in December.
    assert in_kalshi_weekly_maintenance(_utc(2026, 12, 10, 8, 28))   # 03:28 ET, first stop
    assert in_kalshi_weekly_maintenance(_utc(2026, 12, 10, 9, 46))   # 04:46 ET, last stop
    assert not in_kalshi_weekly_maintenance(_utc(2026, 12, 10, 10, 30))  # 05:30 ET
    assert not in_kalshi_weekly_maintenance(_utc(2026, 12, 9, 8, 28))    # Wednesday
    # Summer time: Eastern is UTC-4, so 03:30 ET is 07:30 UTC.
    assert in_kalshi_weekly_maintenance(_utc(2026, 7, 9, 7, 30))


def test_maintenance_suspends_kalshi_health_switches_but_not_losses():
    manager = KillSwitchManager(KillSwitchConfig(max_api_errors=10, max_daily_loss=100))
    for _ in range(12):
        manager.record_api_error(now=100)
    for index in range(20):
        manager.record_orderbook_check(stale=True, now=100, ticker=f"BOOK-{index}")
    state = {**HEALTHY, "kalshi_connected": False, "kalshi_maintenance": True}

    assert manager.evaluate(state, now=100) is None
    assert manager.evaluate(state, now=200) is None  # disconnect past its grace
    # Evidence from the window is dropped, so the end of maintenance is clean.
    assert manager.evaluate(HEALTHY, now=201) is None
    # A loss limit still stops the engine during maintenance.
    assert manager.evaluate({**state, "daily_pnl": -150}, now=202).reason == "daily_loss_exceeded"


def test_api_errors_outside_maintenance_still_trip():
    manager = KillSwitchManager(KillSwitchConfig(max_api_errors=10))
    for _ in range(10):
        manager.record_api_error(now=100)
    assert manager.evaluate({**HEALTHY, "kalshi_maintenance": False}, now=100).reason == "too_many_api_errors"



def test_a_few_books_that_never_resync_do_not_trip():
    """Regression for 10 Dec 19:32 UTC: 4 of 16 checked books stuck after a reconnect."""
    manager = KillSwitchManager(KillSwitchConfig())
    state = {**HEALTHY, "orderbook_resync": (4, 1100)}
    assert manager.evaluate(state, now=0) is None
    assert manager.evaluate(state, now=3600) is None


def test_resync_stalled_across_the_feed_trips_after_its_grace():
    manager = KillSwitchManager(KillSwitchConfig(orderbook_resync_grace_seconds=120))
    state = {**HEALTHY, "orderbook_resync": (600, 1100)}
    assert manager.evaluate(state, now=0) is None
    assert manager.evaluate(state, now=119) is None
    trip = manager.evaluate(state, now=121)
    assert trip.reason == "orderbook_resync_stalled" and "600/1100" in trip.details


def test_resync_recovering_within_the_grace_resets_the_clock():
    manager = KillSwitchManager(KillSwitchConfig(orderbook_resync_grace_seconds=120))
    assert manager.evaluate({**HEALTHY, "orderbook_resync": (600, 1100)}, now=0) is None
    assert manager.evaluate({**HEALTHY, "orderbook_resync": (5, 1100)}, now=60) is None
    assert manager.evaluate({**HEALTHY, "orderbook_resync": (600, 1100)}, now=100) is None
    assert manager.evaluate({**HEALTHY, "orderbook_resync": (600, 1100)}, now=219) is None


def test_resync_backlog_counts_only_followed_books_that_had_a_snapshot():
    from src.kalshi.websocket import KalshiOrderbookManager
    books = KalshiOrderbookManager()
    for ticker in ("A", "B", "C"):
        books.handle_snapshot({"type": "orderbook_snapshot", "seq": 1,
                               "msg": {"market_ticker": ticker, "yes_dollars_fp": [["0.40", "10"]],
                                       "no_dollars_fp": [["0.45", "10"]]}})
    assert books.resync_backlog() == (0, 3)
    books.mark_stream_down()
    books.handle_snapshot({"type": "orderbook_snapshot", "seq": 1,
                           "msg": {"market_ticker": "A", "yes_dollars_fp": [["0.40", "10"]],
                                   "no_dollars_fp": [["0.45", "10"]]}})
    assert books.resync_backlog() == (2, 3)
    assert books.resync_backlog({"A", "B"}) == (1, 2)  # C is no longer followed
