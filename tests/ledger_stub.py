"""Explicit non-persistent ledger test double for executor unit tests."""


class LedgerStub:
    def __init__(self):
        self.fills = set()
        self.outbox = []
        self.reconciliations = []

    async def initialize(self):
        return None

    async def close(self):
        return None

    async def load_runtime_state(self):
        return {
            "positions": [], "reservations": [], "orders": [],
            "daily": None, "processed_fill_ids": set(),
        }

    async def load_fill_repair_state(self, fill_refs):
        return self.fills.intersection(fill_refs), []

    async def load_reserved_orders(self):
        return [], []

    async def sync_runtime_state(self, runtime_state, order_rows=()):
        return None

    async def admit_order(self, order, reservation):
        return None

    async def record_order(self, order):
        return None

    async def record_decision(self, decision_id, decision, reason, details):
        return None

    async def record_raw_message(self, event_id, event_type, payload):
        return True

    async def record_reconciliation(self, summary, discrepancies=None):
        self.reconciliations.append((summary, discrepancies or []))
        return 1

    async def commit_fill(self, **kwargs):
        fill_id = kwargs["fill"]["exchange_fill_id"]
        if fill_id in self.fills:
            return False
        self.fills.add(fill_id)
        return True

    async def pending_outbox(self, limit=100):
        return []

    async def mark_outbox_delivered(self, outbox_id):
        return None
