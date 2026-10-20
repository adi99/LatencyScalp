"""Ledger/exchange reconciliation for the trade executor."""

import asyncio
import time
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Optional, List, Dict, Any, Tuple
from ..utils.logger import get_logger
from ..utils.timestamps import parse_timestamp
from ..storage.bankroll import venue_bankroll

# Shares the executor's logger so log records keep their existing name.
logger = get_logger("src.strategy.executor")


class ReconciliationMixin:
    """Startup and continuous reconciliation of TradeExecutor state against Kalshi."""

    async def reconcile_state(self) -> Dict[str, Any]:
        """
        Verify ledger-restored state against Kalshi before workers start.

        Uncommitted recent fills are replayed into SQL first. Kalshi positions
        must then match the ledger exactly; discrepancies stop startup.
        """
        if not self.submissions_enabled:
            # Shadow/replay never touch the exchange account, so there is
            # nothing to compare; the lifecycle still requires a status.
            self.last_reconciliation = {
                'timestamp': datetime.now(),
                'status': 'completed',
                'positions': 0,
                'open_orders': 0,
                'recent_fills': 0,
                'balance': None,
                'submissions_enabled': False,
            }
            return self.last_reconciliation

        required_methods = ("get_orders", "get_positions", "get_fills", "get_balance")
        missing = [
            name for name in required_methods
            if not hasattr(self.kalshi_client, name)
        ]
        if missing:
            raise RuntimeError(
                "Kalshi client is missing reconciliation method(s): "
                + ", ".join(missing)
            )

        try:
            orders_task = asyncio.create_task(self.kalshi_client.get_orders(status="open"))
            positions_task = asyncio.create_task(self.kalshi_client.get_positions())
            fills_task = asyncio.create_task(self.kalshi_client.get_fills(limit=100))
            balance_task = asyncio.create_task(self.kalshi_client.get_balance())
            orders_response, positions_response, fills_response, balance_response = await asyncio.gather(
                orders_task,
                positions_task,
                fills_task,
                balance_task,
            )
        except Exception as e:
            logger.error(f"Failed to fetch Kalshi startup reconciliation snapshot: {e}", exc_info=True)
            raise

        normalized_positions = self._normalize_exchange_positions(positions_response)

        position_sides = {
            position['ticker']: position['side']
            for position in normalized_positions
        }

        raw_orders = (
            orders_response.get('orders', [])
            if isinstance(orders_response, dict)
            else []
        )
        reconciled_orders = []
        for raw in raw_orders:
            if not isinstance(raw, dict):
                continue
            parsed = self._extract_open_exchange_order(raw, position_sides)
            if parsed:
                reconciled_orders.append(parsed)

        raw_fills = (
            fills_response.get('fills', [])
            if isinstance(fills_response, dict)
            else []
        )

        # Complete fills that reached Kalshi but crashed before the local SQL
        # commit. Replay against the ledger-restored state *before* adopting
        # the exchange position snapshot, otherwise the fill would be applied
        # twice locally.
        def fill_timestamp(raw):
            payload = self._message_payload(raw) if isinstance(raw, dict) else {}
            return payload.get('ts_ms') or payload.get('ts') or payload.get('created_time') or 0

        for raw_fill in sorted(
            (raw for raw in raw_fills if isinstance(raw, dict)), key=fill_timestamp
        ):
            payload = self._message_payload(raw_fill)
            fill_key = self._extract_fill_key(payload)
            if fill_key in self.processed_fill_ids:
                continue
            fill_metadata = self._find_fill_metadata(payload)
            if fill_metadata:
                await self._apply_fill_update(raw_fill, fill_metadata)

        local_positions = await self.position_manager.get_all_positions(
            include_cost_basis=True
        )
        local_by_key = {
            (row['ticker'], row['side']): float(row['size'])
            for row in local_positions
        }
        exchange_by_key = {
            (row['ticker'], row['side']): float(row['size'])
            for row in normalized_positions
        }
        if local_by_key != exchange_by_key:
            discrepancies = [{
                'kind': 'position_quantity_mismatch',
                'entity_key': f"{ticker}:{side}",
                'ledger_size': local_by_key.get((ticker, side), 0),
                'exchange_size': exchange_by_key.get((ticker, side), 0),
            } for ticker, side in sorted(set(local_by_key) | set(exchange_by_key))
            if local_by_key.get((ticker, side), 0) != exchange_by_key.get((ticker, side), 0)]
            summary = {
                'timestamp': datetime.now(), 'status': 'discrepancy',
                'positions': len(normalized_positions), 'open_orders': len(reconciled_orders),
                'recent_fills': len(raw_fills), 'submissions_enabled': True,
            }
            await self.ledger.record_reconciliation(summary, discrepancies)
            raise RuntimeError(
                "Ledger/exchange position mismatch remains after recent-fill replay; "
                "startup stopped before trading"
            )

        self.account_balance = balance_response if isinstance(balance_response, dict) else None
        self._update_bankroll(self.account_balance)

        if hasattr(self.position_manager, "replace_positions"):
            await self.position_manager.replace_positions(normalized_positions)
        if hasattr(self.position_manager, "replace_pending_orders"):
            await self.position_manager.replace_pending_orders(reconciled_orders)

        # Notify exit monitor of reconciled state
        if hasattr(self.position_manager, 'exit_monitor') and self.position_manager.exit_monitor:
            exit_monitor = self.position_manager.exit_monitor
            if hasattr(exit_monitor, 'register_reconciled_state'):
                # The position manager's rows keep saved exit state (stop
                # reference, target) that exchange rows do not carry.
                exit_positions = normalized_positions
                if hasattr(self.position_manager, "replace_positions"):
                    exit_positions = await self.position_manager.get_all_positions()
                exit_monitor.register_reconciled_state(
                    positions=exit_positions,
                    pending_orders=reconciled_orders
                )

        async with self.pending_lock:
            self.pending_client_order_ids.clear()
            for order in reconciled_orders:
                self.pending_client_order_ids[order['client_order_id']] = (
                    order.get('accepted_at') or time.time(),
                    0
                )

        self.trade_metadata.clear()
        self.order_metadata_by_order_id.clear()
        self.unmatched_fills_by_order_id.clear()
        self.unmatched_fill_ids.clear()
        self._fill_effect_states.clear()

        for order in reconciled_orders:
            client_order_id = order['client_order_id']
            metadata = order.copy()
            # Restore exit_monitor reference for reconciled exit orders so terminal
            # order cleanup can properly clear pending_exit_orders tracking
            if order.get('action') == "sell" and hasattr(self.position_manager, 'exit_monitor'):
                metadata['exit_monitor'] = self.position_manager.exit_monitor
            self._store_order_metadata(client_order_id, metadata)
            order_id = order.get('order_id')
            if order_id:
                self.order_metadata_by_order_id[order_id] = self.trade_metadata[client_order_id]

        # With a ledger, only committed fills are duplicates. Merely appearing
        # in a recent-fills response does not prove local effects committed.
        seeded_fills = 0
        self.last_reconciliation = {
            'timestamp': datetime.now(),
            'status': 'completed',
            'positions': len(normalized_positions),
            'open_orders': len(reconciled_orders),
            'recent_fills': seeded_fills,
            'balance': self.account_balance,
            'submissions_enabled': True,
        }
        await self._persist_runtime_state(
            [self.trade_metadata[order['client_order_id']] for order in reconciled_orders],
        )
        await self.ledger.record_reconciliation(self.last_reconciliation)

        logger.info(
            "Startup reconciliation complete: "
            f"{len(normalized_positions)} positions, "
            f"{len(reconciled_orders)} open orders, "
            f"{seeded_fills} recent fills, "
            f"balance={'available' if self.account_balance is not None else 'missing'}"
        )
        return self.last_reconciliation

    @classmethod
    def _event_timestamp_seconds(cls, update: Dict[str, Any]) -> float:
        """Extract a user-event time without substituting the current time."""
        payload = cls._message_payload(update) if isinstance(update, dict) else {}
        raw = cls._first_present(payload, [
            "ts_ms", "ts", "created_time", "updated_time", "updated_at",
            "last_updated_ts",
        ])
        if raw is None:
            return 0.0
        try:
            numeric = float(raw)
            return numeric / 1000 if numeric > 1_000_000_000_000 else numeric
        except (TypeError, ValueError):
            pass
        if isinstance(raw, (str, datetime)):
            try:
                return parse_timestamp(raw, naive_is_local=True).timestamp()
            except ValueError:
                return 0.0
        return 0.0

    def _observe_user_event(self, update: Dict[str, Any]) -> None:
        """Advance the watermark that REST reconciliation must catch up to."""
        event_ts = self._event_timestamp_seconds(update) or time.time()
        self._latest_user_event_ts = max(
            self._latest_user_event_ts, event_ts
        )

    @staticmethod
    def _parse_user_data_timestamp(response: Any) -> float:
        if not isinstance(response, dict):
            raise RuntimeError("Invalid user-data timestamp response")
        raw = response.get("as_of_time")
        if not isinstance(raw, str) or not raw.strip():
            raise RuntimeError("User-data timestamp response has no as_of_time")
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError as exc:
            raise RuntimeError("User-data timestamp response is malformed") from exc
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.timestamp()

    async def _await_user_data_catchup(self, required_timestamp: float) -> Tuple[float, bool]:
        """Poll Kalshi's REST watermark until it includes known user events."""
        deadline = time.monotonic() + max(self.reconciliation_lag_timeout_seconds, 0.0)
        latest_as_of = 0.0
        while True:
            response = await self.kalshi_client.get_user_data_timestamp()
            latest_as_of = self._parse_user_data_timestamp(response)
            if required_timestamp <= 0 or latest_as_of >= required_timestamp:
                return latest_as_of, True
            if time.monotonic() >= deadline:
                return latest_as_of, False
            await asyncio.sleep(max(self.reconciliation_lag_poll_seconds, 0.01))

    async def _fetch_reconciliation_snapshot(self) -> Dict[str, Any]:
        """Fetch one lag-qualified view of every user-data endpoint."""
        required = self._latest_user_event_ts
        as_of, caught_up = await self._await_user_data_catchup(required)
        orders_task = asyncio.create_task(self.kalshi_client.get_orders(status="open"))
        positions_task = asyncio.create_task(self.kalshi_client.get_positions())
        fills_task = asyncio.create_task(
            self.kalshi_client.get_fills(limit=self.reconciliation_fill_limit)
        )
        balance_task = asyncio.create_task(self.kalshi_client.get_balance())
        orders, positions, fills, balance = await asyncio.gather(
            orders_task, positions_task, fills_task, balance_task
        )
        # A WebSocket event arriving during the REST reads makes this snapshot
        # non-authoritative even if the earlier watermark was caught up.
        caught_up = caught_up and self._latest_user_event_ts <= as_of
        return {
            "orders": orders,
            "positions": positions,
            "fills": fills,
            "balance": balance,
            "required_timestamp": required,
            "as_of_timestamp": as_of,
            "caught_up": caught_up,
        }

    async def _market_settling(self, ticker: str) -> bool:
        """Whether ``ticker``'s market is settling, per the settlement monitor.

        Between a market settling on the exchange and its payout being booked
        (or, on Polymarket, booked but not yet redeemed), the exchange and the
        ledger legitimately disagree about the position. An unreadable status
        is not proof of settlement: the mismatch stays a divergence.
        """
        probe = self.settlement_probe
        if probe is None:
            return False
        try:
            return bool(await probe(ticker))
        except Exception:
            logger.exception("Settlement status for %s is unavailable", ticker)
            return False

    def _alert_unsafe_reconciliation(self, summary: Dict[str, Any]) -> None:
        """Enter exit-only mode and notify registered operator integrations."""
        self.block_new_entries()
        logger.critical(
            "Unsafe ledger/exchange divergence; new entries blocked: %s",
            summary.get("discrepancies"),
        )
        for callback in self.reconciliation_alert_callbacks:
            try:
                result = callback(summary)
                if asyncio.iscoroutine(result):
                    task = asyncio.create_task(result)
                    self._track_background_task(task)
            except Exception:
                logger.exception("Reconciliation operator alert callback failed")

    def _update_bankroll(self, balance: Any) -> Optional[float]:
        """Set the sizing bankroll to the accounts' equity; return it in dollars.

        Equity is cash plus the marked value of open positions, summed over
        every trading venue (the routing client merges Kalshi and Polymarket).
        Each venue's cash is recorded too, so no order spends more than the
        venue it is sent to holds.
        With order submission enabled (live) it is authoritative, even
        at zero, which stops new entries. Without it (shadow, replay) an
        unfunded account keeps MAX_TOTAL_EXPOSURE as a paper bankroll so
        decisions can still be sized. An unreadable balance changes nothing.
        """
        if not isinstance(balance, dict):
            return None
        try:
            equity_cents = Decimal(str(balance["balance"])) + Decimal(str(balance["portfolio_value"]))
        except (KeyError, InvalidOperation, ValueError, TypeError):
            return None
        if not equity_cents.is_finite() or equity_cents < 0:
            return None
        if equity_cents == 0 and not self.submissions_enabled:
            return None
        setter = getattr(self.position_manager, "set_bankroll", None)
        if setter is None:
            return None
        multiplier = float(self._config_value("DEPLOYMENT_ALLOCATION_MULTIPLIER", 1.0))
        dollars = float(equity_cents) / 100 * multiplier
        setter(dollars)
        cash_setter = getattr(self.position_manager, "set_venue_cash", None)
        cash = self._venue_cash_dollars(balance)
        if cash_setter is not None and cash is not None:
            cash_setter(cash)
        kalshi = balance.get('venues', {}).get('kalshi', balance)
        if 'shard_cash_dollars' in kalshi:
            self.position_manager.set_shard_cash(kalshi['shard_cash_dollars'])
        return dollars

    @staticmethod
    def _venue_cash_dollars(balance: Dict[str, Any]) -> Optional[Dict[str, float]]:
        """Cash per venue, in dollars, from a (possibly merged) balance in cents.

        The routing client reports each venue under ``venues``; a single
        Kalshi client reports only its own. None when any amount is unusable.
        """
        venues = balance.get("venues")
        rows = venues if isinstance(venues, dict) else {"kalshi": balance}
        cash = {}
        for venue, row in rows.items():
            try:
                cents = Decimal(str((row or {})["balance"]))
            except (KeyError, InvalidOperation, ValueError, TypeError):
                return None
            if not cents.is_finite() or cents < 0:
                return None
            cash[venue] = float(cents) / 100
        return cash

    def _account_equity_summary(
        self, balance: Any, local_positions: List[Dict[str, Any]]
    ) -> Tuple[Dict[str, Any], Optional[Dict[str, Any]]]:
        """Reconcile cash plus marked holdings to the account equity fields."""
        if not isinstance(balance, dict):
            return {}, {
                "kind": "invalid_account_equity", "entity_key": "account",
                "reason": "balance response is not an object",
            }
        try:
            cash = Decimal(str(balance["balance"]))
            portfolio_value = Decimal(str(balance["portfolio_value"]))
        except (KeyError, InvalidOperation, ValueError):
            return {}, {
                "kind": "invalid_account_equity", "entity_key": "account",
                "reason": "balance or portfolio_value is missing or invalid",
            }
        if not cash.is_finite() or not portfolio_value.is_finite() or cash < 0 or portfolio_value < 0:
            return {}, {
                "kind": "invalid_account_equity", "entity_key": "account",
                "reason": "account values must be finite and non-negative",
            }

        max_contract_value = sum((Decimal(str(row["size"])) for row in local_positions), Decimal(0)) * 100
        equity = cash + portfolio_value
        summary = {
            "cash_cents": str(cash),
            "marked_exposure_cents": str(portfolio_value),
            "account_equity_cents": str(equity),
            "max_contract_value_cents": str(max_contract_value),
        }
        if portfolio_value > max_contract_value:
            return summary, {
                "kind": "account_equity_out_of_bounds", "entity_key": "account",
                "portfolio_value_cents": str(portfolio_value),
                "max_contract_value_cents": str(max_contract_value),
            }
        return summary, None

    async def run_continuous_reconciliation_once(self) -> Dict[str, Any]:
        """Run one live reconciliation cycle and durably classify its result."""
        required_methods = (
            "get_orders", "get_positions", "get_fills", "get_balance",
            "get_user_data_timestamp",
        )
        missing = [name for name in required_methods if not hasattr(self.kalshi_client, name)]
        if missing:
            raise RuntimeError(
                "Kalshi client is missing continuous reconciliation method(s): "
                + ", ".join(missing)
            )

        snapshot = await self._fetch_reconciliation_snapshot()
        normalized_positions = self._normalize_exchange_positions(snapshot["positions"])
        position_sides = {row["ticker"]: row["side"] for row in normalized_positions}
        raw_orders = snapshot["orders"].get("orders", []) if isinstance(snapshot["orders"], dict) else []
        raw_fills = snapshot["fills"].get("fills", []) if isinstance(snapshot["fills"], dict) else []
        discrepancies: List[Dict[str, Any]] = []
        repaired_fill_ids = []

        if self.submissions_enabled and getattr(self.kalshi_client, "order_group_id", None):
            group_state = await self.kalshi_client.get_order_group()
            if not group_state.get("is_auto_cancel_enabled"):
                self._order_group_triggered = True
                discrepancies.append({
                    "kind": "order_group_triggered",
                    "entity_key": group_state.get("order_group_id"),
                    "classification": "unsafe_divergence",
                })

        reconciled_orders = []
        malformed_open_orders = 0
        for raw in raw_orders:
            parsed = self._extract_open_exchange_order(raw, position_sides) if isinstance(raw, dict) else None
            if parsed:
                reconciled_orders.append(parsed)
            else:
                malformed_open_orders += 1

        ledger_state = await self.ledger.load_runtime_state()
        ledger_orders = {
            str(row["client_order_id"]): row
            for row in ledger_state.get("orders", [])
            if row.get("client_order_id")
        }
        ledger_orders_by_exchange = {
            str(row["order_id"]): row
            for row in ledger_orders.values()
            if row.get("order_id")
        }

        def fill_sort_key(raw: Dict[str, Any]) -> float:
            return self._event_timestamp_seconds(raw)

        # REST fills that are absent locally are recoverable only when their
        # original durable order intent still exists.
        for raw_fill in sorted(
            (row for row in raw_fills if isinstance(row, dict)), key=fill_sort_key
        ):
            payload = self._message_payload(raw_fill)
            fill_id = self._extract_fill_key(payload)
            if fill_id in ledger_state.get("processed_fill_ids", set()):
                continue
            metadata = self._find_fill_metadata(payload)
            if metadata is None:
                client_order_id = payload.get("client_order_id")
                if client_order_id:
                    metadata = ledger_orders.get(str(client_order_id))
                if metadata is None and payload.get("order_id"):
                    metadata = ledger_orders_by_exchange.get(str(payload["order_id"]))
            if metadata is None:
                discrepancies.append({
                    "kind": "unrecoverable_missing_fill",
                    "entity_key": fill_id,
                    "classification": "unsafe_divergence",
                    "order_id": payload.get("order_id"),
                })
                continue
            client_order_id = str(metadata["client_order_id"])
            if client_order_id not in self.trade_metadata:
                self._store_order_metadata(client_order_id, metadata.copy())
            active_metadata = self.trade_metadata[client_order_id]
            order_id = payload.get("order_id") or active_metadata.get("order_id")
            if order_id:
                self.order_metadata_by_order_id[str(order_id)] = active_metadata
            try:
                await self._apply_fill_update(raw_fill, active_metadata)
            except Exception as exc:
                discrepancies.append({
                    "kind": "fill_repair_failed", "entity_key": fill_id,
                    "classification": "unsafe_divergence", "error": str(exc),
                })
            else:
                if fill_id in self.processed_fill_ids:
                    repaired_fill_ids.append(fill_id)
                    discrepancies.append({
                        "kind": "missing_fill_replayed", "entity_key": fill_id,
                        "classification": "recoverable_drift",
                    })

        ledger_state = await self.ledger.load_runtime_state()
        local_positions = await self.position_manager.get_all_positions(include_cost_basis=True)
        local_by_key = {
            (row["ticker"], row["side"]): float(row["size"])
            for row in local_positions
        }
        exchange_by_key = {
            (row["ticker"], row["side"]): float(row["size"])
            for row in normalized_positions
        }
        snapshot["caught_up"] = (
            snapshot["caught_up"]
            and self._latest_user_event_ts <= snapshot["as_of_timestamp"]
        )
        snapshot_classification = (
            "unsafe_divergence" if snapshot["caught_up"] else "expected_lag"
        )
        for ticker, side in sorted(set(local_by_key) | set(exchange_by_key)):
            local_size = local_by_key.get((ticker, side), 0)
            exchange_size = exchange_by_key.get((ticker, side), 0)
            if local_size != exchange_size:
                settling = (snapshot_classification == "unsafe_divergence"
                            and await self._market_settling(ticker))
                discrepancies.append({
                    "kind": "position_settling" if settling else "position_quantity_mismatch",
                    "entity_key": f"{ticker}:{side}",
                    "classification": "expected_lag" if settling else snapshot_classification,
                    "ledger_size": local_size, "exchange_size": exchange_size,
                })

        if malformed_open_orders:
            discrepancies.append({
                "kind": "malformed_open_orders", "entity_key": "orders",
                "classification": snapshot_classification,
                "count": malformed_open_orders,
            })

        local_reservations = {
            str(row["client_order_id"]): row
            for row in ledger_state.get("reservations", [])
            if row.get("client_order_id")
        }
        durable_orders = {
            str(row["client_order_id"]): row
            for row in ledger_state.get("orders", [])
            if row.get("client_order_id")
        }
        exchange_orders = {
            str(row["client_order_id"]): row for row in reconciled_orders
        }
        for client_order_id, reservation in local_reservations.items():
            durable_order = durable_orders.get(client_order_id)
            if durable_order is None:
                discrepancies.append({
                    "kind": "orphan_capital_reservation", "entity_key": client_order_id,
                    "classification": "unsafe_divergence",
                })
                continue
            exchange_order = exchange_orders.get(client_order_id)
            unresolved_submission = not durable_order.get("order_id") and not durable_order.get("terminal_status")
            if exchange_order is None:
                submitted_at = self._order_timestamp_seconds(
                    durable_order,
                    fallback=self._order_timestamp_seconds(reservation, fallback=0.0),
                )
                unresolved_is_recent = (
                    unresolved_submission
                    and submitted_at > 0
                    and time.time() - submitted_at <= self.PENDING_ORDER_TIMEOUT_SECONDS
                )
                discrepancies.append({
                    "kind": "unresolved_submission" if unresolved_submission else "missing_exchange_order",
                    "entity_key": client_order_id,
                    "classification": (
                        "expected_lag"
                        if unresolved_is_recent or not snapshot["caught_up"]
                        else "unsafe_divergence"
                    ),
                    "ledger_quantity": float(reservation.get("size", 0)),
                })
                continue
            ledger_quantity = float(reservation.get("size", 0))
            exchange_quantity = float(exchange_order.get("quantity", 0))
            if ledger_quantity != exchange_quantity:
                discrepancies.append({
                    "kind": "pending_quantity_mismatch", "entity_key": client_order_id,
                    "classification": snapshot_classification,
                    "ledger_quantity": ledger_quantity,
                    "exchange_quantity": exchange_quantity,
                })
        for client_order_id, exchange_order in exchange_orders.items():
            if client_order_id not in local_reservations:
                discrepancies.append({
                    "kind": "exchange_order_without_reservation",
                    "entity_key": client_order_id,
                    "classification": snapshot_classification,
                    "exchange_quantity": float(exchange_order.get("quantity", 0)),
                })

        equity, equity_error = self._account_equity_summary(
            snapshot["balance"], local_positions
        )
        if equity_error:
            equity_error["classification"] = snapshot_classification
            discrepancies.append(equity_error)

        classifications = {row["classification"] for row in discrepancies}
        if "unsafe_divergence" in classifications:
            status = "unsafe_divergence"
        elif "recoverable_drift" in classifications:
            status = "recoverable_drift"
        elif "expected_lag" in classifications:
            status = "expected_lag"
        else:
            status = "completed"
        summary = {
            "timestamp": datetime.now(timezone.utc),
            "status": status,
            "positions": len(normalized_positions),
            "open_orders": len(reconciled_orders),
            "fills_checked": len(raw_fills),
            "fills_repaired": len(repaired_fill_ids),
            "user_data_as_of": datetime.fromtimestamp(
                snapshot["as_of_timestamp"], timezone.utc
            ).isoformat(),
            "required_user_data_time": (
                datetime.fromtimestamp(snapshot["required_timestamp"], timezone.utc).isoformat()
                if snapshot["required_timestamp"] > 0 else None
            ),
            "user_data_caught_up": snapshot["caught_up"],
            "equity": equity,
            "discrepancy_count": len(discrepancies),
            "discrepancies": discrepancies,
            "submissions_enabled": True,
        }
        self.account_balance = snapshot["balance"]
        summary['venue_bankroll'] = venue_bankroll(
            self.account_balance, self._config_value('OPERATING_MODE', 'unknown'),
            self._config_value('TRADING_VENUES', 'kalshi'), summary['user_data_as_of'])
        self._update_bankroll(self.account_balance)
        self.last_reconciliation = summary
        await self.ledger.record_reconciliation(summary, discrepancies)
        if status == "unsafe_divergence":
            self._alert_unsafe_reconciliation(summary)
        return summary

    async def _continuous_reconciliation_loop(self) -> None:
        logger.info(
            "Started continuous reconciliation daemon (interval %.2fs)",
            self.reconciliation_interval_seconds,
        )
        while self.running:
            try:
                await asyncio.sleep(max(self.reconciliation_interval_seconds, 0.05))
                if not self.running:
                    break
                await self._retry_committed_fill_work()
                await self.run_continuous_reconciliation_once()
                self._reconciliation_failures = 0
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self._reconciliation_failures += 1
                logger.exception("Continuous reconciliation cycle failed")
                summary = {
                    "timestamp": datetime.now(timezone.utc),
                    "status": "reconciliation_error",
                    "consecutive_failures": self._reconciliation_failures,
                    "error": str(exc),
                    "submissions_enabled": True,
                }
                self.last_reconciliation = summary
                try:
                    await self.ledger.record_reconciliation(summary, [{
                        "kind": "reconciliation_cycle_error",
                        "entity_key": "daemon",
                        "classification": "unsafe_divergence" if (
                            self._reconciliation_failures >= self.reconciliation_max_failures
                        ) else "recoverable_drift",
                        "error": str(exc),
                    }])
                except Exception:
                    logger.exception("Could not persist reconciliation cycle failure")
                if self._reconciliation_failures >= self.reconciliation_max_failures:
                    self._alert_unsafe_reconciliation(summary)

    async def _standby_monitor_loop(self) -> None:
        """Refresh exchange state without writing or repairing the durable ledger."""
        while self.running and self.read_only:
            try:
                await asyncio.sleep(max(self.reconciliation_interval_seconds, 0.05))
                positions_response, orders_response, balance = await asyncio.gather(
                    self.kalshi_client.get_positions(),
                    self.kalshi_client.get_orders(status="open"),
                    self.kalshi_client.get_balance(),
                )
                positions = self._normalize_exchange_positions(positions_response)
                position_sides = {row["ticker"]: row["side"] for row in positions}
                orders = [
                    parsed for raw in orders_response.get("orders", [])
                    if (parsed := self._extract_open_exchange_order(raw, position_sides))
                ]
                await self.position_manager.replace_positions(positions)
                await self.position_manager.replace_pending_orders(orders)
                self.account_balance = balance
                self._update_bankroll(balance)
                self.last_reconciliation = {
                    "timestamp": datetime.now(timezone.utc),
                    "status": "standby_read_only", "positions": len(positions),
                    "open_orders": len(orders), "submissions_enabled": False,
                }
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.last_reconciliation = {
                    "timestamp": datetime.now(timezone.utc),
                    "status": "standby_error", "error": str(exc), "submissions_enabled": False,
                }
                logger.exception("Read-only standby refresh failed")
