"""Child process used to verify database rollback on an ungraceful exit."""

import asyncio
import os
import sys
from datetime import datetime, timezone

from src.storage.ledger import TransactionalLedger


def sample_state():
    return {
        "positions": [{
            "ticker": "KXTEST-YES", "side": "yes", "size": 2,
            "entry_price": 41.5, "total_cost_cents": "83",
            "realized_pnl": 0.0, "realized_pnl_exact": "0",
            "entry_edge": 0.08, "entry_time": "2026-09-23T00:00:00+00:00",
            "client_order_id": "client-1", "pinnacle_target_price": 55,
        }],
        "reservations": [{
            "client_order_id": "client-1", "ticker": "KXTEST-YES",
            "side": "yes", "action": "buy", "size": 1, "price": 42,
            "edge": 0.08, "exposure": 0.42, "correlation_key": "KXTEST",
            "created_at": "2026-09-23T00:00:00+00:00",
        }],
        "daily": {
            "utc_day": datetime.now(timezone.utc).date().isoformat(),
            "daily_pnl": "-0.03", "daily_trades": 1,
        },
        "trades": [],
    }


def sample_order():
    return {
        "client_order_id": "client-1", "order_id": "order-1",
        "ticker": "KXTEST-YES", "side": "yes", "action": "buy",
        "price": 42, "quantity": 3, "filled_size": 2, "fees_paid": 0.03,
        "status": "open",
    }


async def main():
    database_url, crash_step = sys.argv[1:3]
    ledger = TransactionalLedger(database_url)
    await ledger.initialize()

    if crash_step.startswith('admission-'):
        original = ledger._record_decision

        async def crash_after_admission_rows(*args):
            await original(*args)
            if crash_step == 'admission-before-commit':
                os._exit(91)

        ledger._record_decision = crash_after_admission_rows
        await ledger.admit_order(sample_order(), sample_state()['reservations'][0])
        os._exit(91)

    def crash_after(step):
        if step == crash_step:
            os._exit(91)

    await ledger.commit_fill(
        fill={
            "exchange_fill_id": "fill-1", "event_id": "fill:fill-1",
            "client_order_id": "client-1", "exchange_order_id": "order-1",
            "ticker": "KXTEST-YES", "side": "yes", "action": "buy",
            "size": 2, "price_cents": 41.5, "fee": 0.03,
        },
        raw_payload={"type": "fill", "trade_id": "fill-1"},
        checkpoints=["metadata_accounted", "position_applied", "fee_accounted"],
        runtime_state=sample_state(), order=sample_order(),
        outbox_events=[{"topic": "metrics", "payload": {"fill_id": "fill-1"}}],
        failure_injector=crash_after,
    )


if __name__ == "__main__":
    asyncio.run(main())
