from datetime import datetime, timedelta

from src.strategy.exit_monitor import PositionExitMonitor


def _monitor():
    monitor = object.__new__(PositionExitMonitor)
    monitor.position_targets = {}
    monitor.pending_exit_orders = {}
    return monitor


def test_reconciled_positions_are_registered_for_exit_monitoring():
    monitor = _monitor()
    entry_time = datetime.now() - timedelta(seconds=30)

    summary = monitor.register_reconciled_state([
        {
            "ticker": "KXNBA-26MAY11GSWLAL-GSW",
            "side": "yes",
            "size": 2,
            "entry_price": 47,
            "entry_time": entry_time,
            "pinnacle_target_price": None,
            "client_order_id": None,
        }
    ])

    key = "KXNBA-26MAY11GSWLAL-GSW:yes"
    assert summary == {"positions": 1, "pending_exits": 0}
    assert monitor.position_targets[key] == {
        "ticker": "KXNBA-26MAY11GSWLAL-GSW",
        "side": "yes",
        "entry_price": 47,
        "target_price": 47,
        "entry_time": entry_time,
        "client_order_id": None,
        "reconciled_from_exchange": True,
    }


def test_reconciled_open_sell_order_restores_pending_exit_block():
    monitor = _monitor()

    summary = monitor.register_reconciled_state(
        positions=[
            {
                "ticker": "KXNBA-26MAY11GSWLAL-GSW",
                "side": "yes",
                "size": 2,
                "entry_price": 47,
            }
        ],
        pending_orders=[
            {
                "client_order_id": "exit-open-1",
                "ticker": "KXNBA-26MAY11GSWLAL-GSW",
                "side": "yes",
                "action": "sell",
                "size": 2,
                "price": 48,
            },
            {
                "client_order_id": "entry-open-1",
                "ticker": "KXNBA-26MAY11GSWLAL-LAL",
                "side": "yes",
                "action": "buy",
                "size": 1,
                "price": 52,
            },
        ],
    )

    assert summary == {"positions": 1, "pending_exits": 1}
    pending = monitor.pending_exit_orders["KXNBA-26MAY11GSWLAL-GSW:yes"]
    assert pending[0] == "exit-open-1"
    assert isinstance(pending[1], float)
