"""Order-update and fill processing for the trade executor."""

import asyncio
import copy
import time
from decimal import Decimal
from ..utils.fixed_point import contract_sum
from typing import Optional, List, Dict, Any
from ..utils.logger import get_logger

# Shares the executor's logger so log records keep their existing name.
logger = get_logger("src.strategy.executor")


class FillProcessingMixin:
    """Apply exchange order updates and fills to TradeExecutor state transactionally."""

    def _find_fill_metadata(self, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Find stored order intent metadata for a fill payload."""
        client_order_id = payload.get('client_order_id')
        if client_order_id and client_order_id in self.trade_metadata:
            return self.trade_metadata[client_order_id]

        order_id = payload.get('order_id')
        if order_id and order_id in self.order_metadata_by_order_id:
            return self.order_metadata_by_order_id[order_id]

        return None

    def _schedule_fill_update(self, update: Dict[str, Any]):
        """Schedule async fill handling from a synchronous WebSocket callback."""
        self._observe_user_event(update)
        try:
            task = asyncio.create_task(self.handle_fill_update(update))
            self._track_background_task(task)
        except RuntimeError as e:
            logger.error(f"Could not schedule fill handling: {e}")

    async def book_settlement(
        self, ticker: str, side: str, yes_payout_cents: float, *,
        source: str, exit_monitor: Any = None,
    ) -> Optional[float]:
        """Close a position its market settled, at the payout, exactly once.

        A settled market pays each YES contract ``yes_payout_cents`` (100 or 0,
        or 50 for a 50/50 resolution) and each NO contract the rest, with no
        fee. The closure goes through the ordinary fill path as a sell of the
        whole position, committed under ``settlement:<ticker>:<side>``: the
        ledger records it once (a replay is ignored), and realized P&L, trade
        history and exit monitoring update as for any exit. Returns the size
        closed, or None when there was nothing to close.
        """
        if side not in ("yes", "no") or not 0 <= yes_payout_cents <= 100:
            raise ValueError(f"Invalid settlement for {ticker}: {side} pays {yes_payout_cents}")
        position = await self.position_manager.get_position(ticker, side=side)
        if not position or not position.get('size'):
            return None
        size = position['size']
        payout = yes_payout_cents if side == "yes" else 100 - yes_payout_cents
        fill_id = f"settlement:{ticker}:{side}"
        outcome_side, book_side = self._expected_canonical_direction(side, "sell")
        metadata = {
            'client_order_id': fill_id, 'ticker': ticker, 'side': side, 'action': 'sell',
            'price': payout, 'size': size, 'quantity': size, 'edge': 0.0,
            'close_reason': 'settlement', 'settlement_source': source,
            'operating_mode': self._config_value('OPERATING_MODE', 'unknown'),
            'execution_context': {}, 'exit_monitor': exit_monitor, 'status': 'settled',
        }
        update = {'type': 'settlement', 'msg': {
            'trade_id': fill_id, 'market_ticker': ticker, 'ticker': ticker,
            'outcome_side': outcome_side, 'book_side': book_side,
            'count_fp': str(size), f'{side}_price_dollars': f"{Decimal(str(payout)) / 100:.4f}",
            'fee_cost': '0', 'is_taker': False, 'ts_ms': int(time.time() * 1000),
            'settlement_source': source,
        }}
        logger.info("Booking settlement of %s %s %s @ %s¢ (%s)", ticker, side, size, payout, source)
        await self._apply_fill_update(update, metadata)
        return size

    def _handle_order_update(self, update: Dict[str, Any]):
        """Capture order_id/client_order_id links from user order updates."""
        self._observe_user_event(update)
        payload = self._message_payload(update)
        nested_order = payload.get('order')
        if isinstance(nested_order, dict):
            payload = nested_order
        client_order_id = payload.get('client_order_id')
        order_id = payload.get('order_id')

        if order_id:
            status_key = payload.get('status') or 'unknown'
            version_key = (
                payload.get('ts_ms') or payload.get('ts') or payload.get('updated_time')
                or payload.get('fill_count_fp') or payload.get('fill_count') or 'snapshot'
            )
            try:
                task = asyncio.create_task(self._persist_order_websocket_event(
                    f"order:{order_id}:{status_key}:{version_key}", update,
                    str(client_order_id) if client_order_id else None,
                ))
                self._track_background_task(task)
            except RuntimeError as exc:
                logger.error("Could not persist raw order update: %s", exc)

        # For reconciled orders that may only have order_id, try to find metadata
        if not client_order_id and order_id:
            metadata = self.order_metadata_by_order_id.get(str(order_id))
            if metadata:
                client_order_id = metadata.get('client_order_id')

        if not client_order_id or not order_id:
            return

        fills = self._link_order_id(str(client_order_id), str(order_id))
        self._quality_engine().record_ack(str(client_order_id), str(order_id))
        status = str(payload.get('status') or "").lower()
        if status == "rejected":
            self._record_order_rejection()
        if status in self.TERMINAL_ORDER_STATUSES:
            metadata = self.trade_metadata.get(str(client_order_id))
            if metadata:
                self._note_terminal_order(metadata, payload, status)
                self._quality_engine().record_terminal(
                    str(order_id),
                    filled=bool(
                        metadata.get('filled_size', 0)
                        or metadata.get('terminal_fill_count', 0)
                    ),
                )
            try:
                task = asyncio.create_task(self._handle_terminal_order(str(client_order_id), fills))
                self._track_background_task(task)
            except RuntimeError as e:
                logger.error(f"Could not schedule terminal order cleanup: {e}")
            return
        elif status:
            metadata = self.trade_metadata.get(str(client_order_id))
            if metadata and not metadata.get('terminal_status'):
                metadata['status'] = status

        if fills:
            try:
                task = asyncio.create_task(
                    self._drain_unmatched_fills(str(client_order_id), fills)
                )
                self._track_background_task(task)
            except RuntimeError as e:
                logger.error(f"Could not schedule unmatched fill drain: {e}")

    async def _persist_order_websocket_event(
        self, event_id: str, update: Dict[str, Any], client_order_id: Optional[str]
    ) -> None:
        await self.ledger.record_raw_message(event_id, "order", update)
        if client_order_id:
            order = self.trade_metadata.get(client_order_id)
            if order:
                await self.ledger.record_order(order)

    def _note_terminal_order(self, metadata: Dict[str, Any], payload: Dict[str, Any], status: str):
        metadata['terminal_status'] = status
        metadata['status'] = status
        metadata.setdefault('terminal_seen_at', time.time())
        count = self._terminal_fill_count(payload)
        if count is not None:
            count = contract_sum(count, -metadata.get('reconciled_fill_count', 0))
            if count < 0:
                logger.warning("Terminal count predates reconciled fills for %s", metadata['client_order_id'])
                return
            metadata['terminal_fill_count'] = max(count, metadata.get('terminal_fill_count') or 0)

    async def _finalize_terminal_order(self, metadata: Dict[str, Any]) -> bool:
        """Release only after the exchange's final fills are locally applied.

        Called under the fill transaction lock. Unknown counts retain both
        order identity and risk reservations until a subsequent reconciliation.
        """
        if metadata.get('terminal_reconciled'):
            return True
        expected = metadata.get('terminal_fill_count')
        if expected is None or metadata.get('applied_fill_size', metadata.get('filled_size', 0)) != expected:
            return False
        metadata['terminal_reconciled'] = True
        tracker = self.latency_tracker
        context = (metadata.get('execution_context') or {}).get('latency_signal')
        event = tracker.event_for_context(context, metadata['client_order_id'], 'order_terminal',
            terminal_reconciled=True, filled_quantity=metadata.get('filled_size', 0),
            status=metadata.get('terminal_status')) if tracker else None
        if event:
            metadata.setdefault('latency_events', []).append(event)
        try:
            await self._drop_order_state(metadata['client_order_id'])
        except Exception:
            # Cleanup can fail after releasing the local reservation but
            # before persisting it. Keep it retryable without undoing fills.
            metadata['terminal_reconciled'] = False
            if event:
                metadata['latency_events'].remove(event)
            raise
        if tracker:
            tracker.record_event(event)
        if metadata.get('action') == 'sell':
            self._remove_order_metadata(metadata['client_order_id'])
        return True

    async def _handle_terminal_order(self, client_order_id: str, fills: List[Dict[str, Any]]):
        # Apply buffered fills before considering cancellation cleanup.
        await self._drain_unmatched_fills(client_order_id, fills)
        metadata = self.trade_metadata.get(client_order_id)
        if not metadata:
            return
        async with self._fill_state_lock():
            if await self._finalize_terminal_order(metadata):
                return
        await self._reconcile_terminal_order(client_order_id)

    async def _reconcile_terminal_order(self, client_order_id: str):
        """Read missing terminal counts/fills without discarding uncertain risk."""
        metadata = self.trade_metadata.get(client_order_id)
        client = self.kalshi_client
        if not metadata or metadata.get('terminal_reconciled') or not client:
            return
        if metadata.get('terminal_reconciling'):
            return
        metadata['terminal_reconciling'] = True
        order_id = metadata.get('order_id')
        try:
            if metadata.get('terminal_fill_count') is None and hasattr(client, 'get_order'):
                response = await client.get_order(order_id)
                order = self._order_response_payload(response)
                status = str(order.get('status') or '').lower()
                if (order.get('order_id')) == order_id and status in self.TERMINAL_ORDER_STATUSES:
                    self._note_terminal_order(metadata, order, status)
            async with self._fill_state_lock():
                if await self._finalize_terminal_order(metadata):
                    return
            # Startup snapshots already account for historical fills. Do not
            # replay unseeded historical trades for a restored open order.
            if not metadata.get('reconciled_from_exchange') and hasattr(client, 'get_fills'):
                response = await client.get_fills(order_id=order_id, limit=100)
                for fill in response.get('fills', []) if isinstance(response, dict) else []:
                    if isinstance(fill, dict) and fill.get('order_id') == order_id:
                        await self._apply_fill_update(fill, metadata)
            async with self._fill_state_lock():
                await self._finalize_terminal_order(metadata)
        except Exception:
            logger.exception("Terminal order %s remains unreconciled; retaining risk and metadata", client_order_id)
        finally:
            metadata['terminal_reconciling'] = False

    async def _drain_unmatched_fills(self, client_order_id: str, fills: List[Dict[str, Any]]):
        """Apply fills that arrived before their order placement response."""
        metadata = self.trade_metadata.get(client_order_id)
        if not metadata:
            return

        for fill in fills:
            await self._apply_fill_update(fill, metadata)

    async def _cancel_timed_out_order(self, client_order_id: str, metadata: Dict[str, Any]):
        """
        Cancel an accepted order that has not fully filled within the timeout.

        Positions are left untouched; any already received partial fills remain
        recorded by the fill path, and only the unfilled reservation is released
        after the cancel request succeeds.
        """
        if metadata.get('cancel_requested'):
            return

        order_id = metadata.get('order_id')
        if not order_id:
            await self._drop_order_state(client_order_id)
            return

        metadata['cancel_requested'] = True
        self._quality_engine().record_cancel_requested(str(order_id))
        try:
            response = await self.kalshi_client.cancel_order(order_id)
            self._quality_engine().record_cancel_ack(str(order_id))
            logger.warning(
                f"Canceled timed-out unfilled order: order_id={order_id}, "
                f"client_order_id={client_order_id}, "
                f"filled={metadata.get('filled_size', 0)}/{metadata.get('quantity', 0)}"
            )
            payload = self._order_response_payload(response)
            self._note_terminal_order(metadata, payload, 'canceled')
            await self._handle_terminal_order(client_order_id, [])
        except asyncio.CancelledError:
            metadata['cancel_requested'] = False
            raise
        except Exception as e:
            metadata['cancel_requested'] = False
            logger.error(
                f"Failed to cancel timed-out order {order_id} "
                f"(client_order_id={client_order_id}): {e}",
                exc_info=True
            )

    async def handle_fill_update(self, update: Dict[str, Any]):
        """Public fill callback entry point used by the Kalshi WebSocket client."""
        await self._apply_fill_update(update)

    async def _record_entry_metrics_fill(
        self,
        client_order_id: str,
        metadata: Dict[str, Any],
        fill_size: int,
        fill_price: int
    ):
        """Record entry metrics from actual fill size and price."""
        # All entries into a held position share its first entry's metrics ID.
        position = await self.position_manager.get_position(metadata['ticker'], metadata['side'])
        client_order_id = (position or {}).get('client_order_id') or client_order_id
        existing = self.metrics_tracker.open_trades.get(client_order_id)
        if existing:
            total_quantity = contract_sum(existing.quantity, fill_size)
            if total_quantity <= 0:
                return

            existing.entry_price = (
                ((existing.entry_price * existing.quantity) + (fill_price * fill_size))
                / total_quantity
            )
            existing.quantity = total_quantity
            existing.edge_at_entry = metadata.get('edge', existing.edge_at_entry)
            existing.pinnacle_price = metadata.get('pinnacle_price', existing.pinnacle_price)
            existing.kalshi_price = metadata.get('kalshi_price', existing.kalshi_price)
            self.metrics_tracker.pending_writes += 1
            await self.metrics_tracker._maybe_write()
            return

        # Recovery may have a durable position but no metrics-file entry yet.
        if position:
            fill_size = position.get('size', fill_size)
            fill_price = position.get('entry_price', fill_price)
        await self.metrics_tracker.record_trade_entry(
            trade_id=client_order_id,
            market_ticker=metadata['ticker'],
            side=metadata['side'],
            entry_price=fill_price,
            quantity=fill_size,
            edge=metadata.get('edge', 0.0),
            pinnacle_price=metadata.get('pinnacle_price', 0.0),
            kalshi_price=metadata.get('kalshi_price', 0.0)
        )

    async def _apply_fill_update(
        self,
        update: Dict[str, Any],
        metadata: Optional[Dict[str, Any]] = None
    ):
        async with self._fill_state_lock():
            metadata = metadata or self._find_fill_metadata(self._message_payload(update))
            if metadata:
                metadata.setdefault('applied_fill_size', metadata.get('filled_size', 0))
            payload = self._message_payload(update)
            fill_key = self._extract_fill_key(payload)
            if fill_key in self.processed_fill_ids:
                await self._retry_committed_fill_unlocked(fill_key)
                return
            checkpoint = await self._checkpoint_fill_effects(fill_key, payload, metadata)
            try:
                applied_size = await self._apply_fill_update_unlocked(update, metadata)
                if metadata is None or applied_size is None:
                    return
                metadata['applied_fill_size'] = contract_sum(metadata['applied_fill_size'], applied_size)

                state = self._fill_effect_states.get(fill_key, {})
                side, action = self._extract_fill_direction(payload, metadata)
                fill_price = self._extract_fill_price(payload, side)
                reported_fee = self._extract_reported_fill_fee(payload)
                fill_ticker = payload.get('market_ticker') or payload.get('ticker') or metadata['ticker']
                fee = reported_fee if reported_fee is not None else self._calculate_estimated_fill_fee(
                    fill_price, applied_size, self._fill_is_maker(payload), ticker=fill_ticker,
                )
                runtime_state = await self.position_manager.export_durable_state()
                tracker = self.latency_tracker
                context = (metadata.get('execution_context') or {}).get('latency_signal')
                latency_event = tracker.event_for_context(
                    context, metadata.get('client_order_id'), 'fill_processed',
                    fill_id=fill_key, exchange_order_id=payload.get('order_id'),
                    quantity=applied_size, price_cents=fill_price,
                    received=update.get('_latency_received'),
                    exchange_timestamp=self._event_timestamp_seconds(payload),
                    exchange_ts_ms=payload.get('ts_ms'), exchange_ts=payload.get('ts'),
                    sending_ts_ms=update.get('sending_ts_ms'),
                ) if tracker else None
                trade = dict(runtime_state.get('trades', [])[-1]) if runtime_state.get('trades') else {}
                trade['operating_mode'] = metadata.get('operating_mode', 'unknown')
                from .execution_value import verification_cohort
                cohort_context = ((state.get('position_before') or {}).get('risk_context')
                                  if action == 'sell' else metadata.get('execution_context'))
                trade['verification_cohort'] = verification_cohort(cohort_context)
                trade['sport'] = (metadata.get('execution_context') or {}).get('sport')
                # Readable name for markets whose ticker is opaque (Polymarket).
                label = (
                    ((state.get('position_before') or {}).get('risk_context') or {}).get('market_label')
                    or (metadata.get('execution_context') or {}).get('market_label')
                )
                if label:
                    trade['market_label'] = label
                if action == 'sell' and state.get('position_before'):
                    before = state['position_before']
                    trade['sport'] = (before.get('risk_context') or {}).get('sport') or trade['sport']
                    # Age of the Pinnacle price the position was entered on;
                    # Analytics groups exit P&L by it.
                    reference_age = (before.get('risk_context') or {}).get('pinnacle_reference_age_seconds')
                    if reference_age is not None:
                        trade['pinnacle_reference_age_seconds'] = reference_age
                    entry_fees = (Decimal(str(before['remaining_entry_fees'])) * Decimal(str(applied_size)) / Decimal(str(before['size']))
                                  if 'remaining_entry_fees' in before else None)
                    basis = (Decimal(str(before['total_cost_cents'])) * Decimal(str(applied_size)) / Decimal(str(before['size'])) / 100
                             if 'total_cost_cents' in before else None)
                    gross = Decimal(str(fill_price)) * Decimal(str(applied_size)) / 100 - basis if basis is not None else None
                    trade['exit_accounting'] = {
                        'entry_cost': str(basis) if basis is not None else None,
                        'entry_fees': str(entry_fees) if entry_fees is not None else None,
                        'exit_fees': str(fee),
                        'net_pnl': str(gross - entry_fees - Decimal(str(fee))) if gross is not None and entry_fees is not None else None,
                        'entry_time': before.get('entry_time'),
                        'position_closed': await self.position_manager.get_position(fill_ticker, side=side) is None,
                        'reason': metadata.get('close_reason') or 'fill',
                    }
                    from ..venues.tickers import is_polymarket_ticker
                    trade['net_execution'] = {
                        'fill_id': fill_key, 'ticker': fill_ticker,
                        'venue': 'polymarket' if is_polymarket_ticker(fill_ticker) else 'kalshi',
                        'position_id': before.get('position_id'),
                        'execution_cohort': ((before.get('risk_context') or {}).get('execution_value') or {}).get('execution_cohort'),
                        'entry_quantity': before.get('lifetime_entry_quantity'),
                        'quantity': applied_size,
                        'position_closed': trade['exit_accounting']['position_closed'],
                        'fees_known': before.get('entry_fees_known') is True and reported_fee is not None,
                        'net_pnl_dollars': float(gross - entry_fees - Decimal(str(fee)))
                            if gross is not None and entry_fees is not None else None,
                        'reason': metadata.get('close_reason') or 'fill',
                    }
                    # Put qualification evidence in the SAME transaction as
                    # the sell. A crash must not selectively lose a bad exit.
                    from .execution_samples import ExecutionSampleRecorder
                    recorder = self._quality_engine().sample_sink
                    if isinstance(recorder, ExecutionSampleRecorder):
                        trade['net_execution_run'] = dict(recorder.run)
                committed = await self.ledger.commit_fill(
                    fill={
                        'exchange_fill_id': fill_key,
                        'event_id': f'fill:{fill_key}',
                        'client_order_id': metadata.get('client_order_id'),
                        'exchange_order_id': payload.get('order_id'),
                        'ticker': payload.get('market_ticker') or payload.get('ticker') or metadata['ticker'],
                        'side': side, 'action': action, 'size': applied_size,
                        'price_cents': fill_price, 'fee': fee,
                        'trade': trade,
                    },
                    raw_payload=update,
                    checkpoints=[key for key, value in state.items() if value is True],
                    runtime_state=runtime_state,
                    order=metadata,
                    latency_event=latency_event,
                    outbox_events=[{
                        'topic': 'fill_committed',
                        'payload': {'fill_id': fill_key, 'client_order_id': metadata.get('client_order_id')},
                    }],
                )
                if not committed:
                    await self._rollback_fill_effects(checkpoint)
                    self.processed_fill_ids.add(fill_key)
                    return
            except Exception:
                self.persistence_failure_count = self.persistence_failure_count + 1
                await self._rollback_fill_effects(checkpoint)
                raise

            # The database now owns this fill. Never restore its pre-commit
            # checkpoint because a downstream observer or cleanup failed.
            # Built immediately after the commit, so its observed time is the
            # moment the fill became durable (fill_to_confirmation).
            confirmed_event = tracker.event_for_context(
                context, metadata.get('client_order_id'), 'fill_confirmed',
                fill_id=fill_key, received=update.get('_latency_received'),
            ) if tracker else None
            self.processed_fill_ids.add(fill_key)
            self.unmatched_fill_ids.discard(fill_key)
            self._fill_effect_states.pop(fill_key, None)
            self._committed_fill_work[fill_key] = {
                'metadata': metadata, 'payload': payload, 'tracker': tracker,
                'latency_event': latency_event, 'confirmed_event': confirmed_event,
                'applied_size': applied_size,
                'fill_price': fill_price, 'reported_fee': reported_fee,
                'ticker': fill_ticker,
                'timestamp': self._event_timestamp_seconds(payload) or time.time(),
                'net_execution': trade.get('net_execution'),
                'completed': set(),
            }
            await self._retry_committed_fill_unlocked(fill_key)

    async def _retry_committed_fill_work(self) -> None:
        """Retry downstream work without replaying committed position effects."""
        async with self._fill_state_lock():
            for fill_key in list(self._committed_fill_work):
                await self._retry_committed_fill_unlocked(fill_key)

    async def _retry_committed_fill_unlocked(self, fill_key: str) -> None:
        work = self._committed_fill_work.get(fill_key)
        if work is None:
            return
        metadata, payload = work['metadata'], work['payload']
        # Independent steps still run if another step fails. Successful steps
        # are not repeated; the durable outbox remains retryable after restart.
        for step in ('risk', 'latency', 'terminal', 'quality', 'outbox'):
            if step in work['completed']:
                continue
            try:
                if step == 'risk':
                    self.hard_risk.record_fill(
                        fill_key, work['applied_size'], Decimal(str(work['fill_price'])),
                        work['timestamp'],
                    )
                elif step == 'latency' and work['tracker']:
                    work['tracker'].record_event(work['latency_event'])
                    work['tracker'].record_event(work.get('confirmed_event'))
                # Terminal cleanup persists runtime state and releases the
                # reservation, so it must only run once the fill is durable.
                elif step == 'terminal' and metadata.get('terminal_status'):
                    await self._finalize_terminal_order(metadata)
                elif step == 'quality':
                    if work.get('net_execution'):
                        self._quality_engine().record_realized_exit(work['net_execution'])
                    predicted_fee = self._calculate_estimated_fill_fee(
                        work['fill_price'], work['applied_size'],
                        self._fill_is_maker(payload), ticker=work['ticker'],
                    )
                    self._quality_engine().record_fill(
                        fill_id=fill_key,
                        client_order_id=str(metadata.get('client_order_id')),
                        order_id=payload.get('order_id'),
                        realized_price_cents=work['fill_price'],
                        quantity=work['applied_size'],
                        predicted_fee_dollars=predicted_fee,
                        actual_fee_dollars=work['reported_fee'],
                        filled_at=work['timestamp'],
                    )
                elif step == 'outbox':
                    await self._drain_ledger_outbox()
                work['completed'].add(step)
            except Exception:
                logger.exception('Committed fill %s: %s deferred for retry', fill_key, step)
        if len(work['completed']) == 5:
            self._committed_fill_work.pop(fill_key, None)

    @staticmethod
    def _clone_fill_state(value):
        """Copy containers while preserving runtime object references."""
        if isinstance(value, dict):
            return {key: FillProcessingMixin._clone_fill_state(item) for key, item in value.items()}
        if isinstance(value, list):
            return [FillProcessingMixin._clone_fill_state(item) for item in value]
        if isinstance(value, set):
            return set(value)
        if isinstance(value, tuple):
            return tuple(FillProcessingMixin._clone_fill_state(item) for item in value)
        return value

    async def _checkpoint_fill_effects(
        self,
        fill_key: str,
        payload: Dict[str, Any],
        metadata: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """Capture exactly the state one fill may change, for rollback.

        Only the fill's own order, the entry order an exit closes, and the
        fill's position are captured. Orders admitted, released, or cleaned up
        by other tasks while this fill awaits its commit are left untouched by
        a rollback instead of being reverted to their pre-fill state.
        """
        client_order_ids: List[str] = []
        position_keys: List[str] = []
        if metadata:
            client_order_ids.append(str(metadata.get('client_order_id')))
            ticker = payload.get('market_ticker') or payload.get('ticker') or metadata.get('ticker')
            side, _action = self._extract_fill_direction(payload, metadata)
            if ticker and side in ("yes", "no"):
                position_keys.append(f"{ticker}:{side}")
                position = await self.position_manager.get_position(ticker, side=side)
                entry_client_order_id = position.get('client_order_id') if position else None
                if entry_client_order_id and entry_client_order_id not in client_order_ids:
                    client_order_ids.append(entry_client_order_id)

        orders = {}
        for client_order_id in client_order_ids:
            order = self.trade_metadata.get(client_order_id)
            orders[client_order_id] = {
                'object': order,
                'contents': self._clone_fill_state(order) if order is not None else None,
                'pending': self.pending_client_order_ids.get(client_order_id),
                'order_ids': [
                    order_id for order_id, linked in self.order_metadata_by_order_id.items()
                    if order is not None and linked is order
                ],
            }
        return {
            'fill_key': fill_key,
            'orders': orders,
            'effect_state': self._clone_fill_state(self._fill_effect_states.get(fill_key)),
            'processed': fill_key in self.processed_fill_ids,
            'metrics_open': {key: copy.deepcopy(self.metrics_tracker.open_trades.get(key))
                             for key in client_order_ids},
            'metrics_trade_count': len(getattr(self.metrics_tracker, 'trades', [])),
            'metrics_pending_writes': getattr(self.metrics_tracker, 'pending_writes', 0),
            'unmatched': fill_key in self.unmatched_fill_ids,
            'position_manager': await self.position_manager.checkpoint_fill_effects(
                position_keys=position_keys,
                client_order_ids=client_order_ids,
            ),
        }

    async def _rollback_fill_effects(self, checkpoint: Dict[str, Any]) -> None:
        """Undo one uncommitted fill without reverting concurrent order state."""
        await self.position_manager.rollback_fill_effects(checkpoint['position_manager'])
        for key, saved in checkpoint['metrics_open'].items():
            if saved is None:
                self.metrics_tracker.open_trades.pop(key, None)
            else:
                self.metrics_tracker.open_trades[key] = saved
        if hasattr(self.metrics_tracker, 'trades'):
            del self.metrics_tracker.trades[checkpoint['metrics_trade_count']:]
        self.metrics_tracker.pending_writes = checkpoint['metrics_pending_writes']

        for client_order_id, saved in checkpoint['orders'].items():
            order = saved['object']
            current = self.trade_metadata.get(client_order_id)
            for order_id, linked in list(self.order_metadata_by_order_id.items()):
                if linked is not None and (linked is current or linked is order):
                    self.order_metadata_by_order_id.pop(order_id, None)
            if order is None:
                self.trade_metadata.pop(client_order_id, None)
            else:
                # Restore in place: queued requests, the order worker, and the
                # exit monitor hold references to this same dict.
                order.clear()
                order.update(saved['contents'])
                self.trade_metadata[client_order_id] = order
                for order_id in saved['order_ids']:
                    self.order_metadata_by_order_id[order_id] = order
            if saved['pending'] is None:
                self.pending_client_order_ids.pop(client_order_id, None)
            else:
                self.pending_client_order_ids[client_order_id] = saved['pending']

        fill_key = checkpoint['fill_key']
        if checkpoint['effect_state'] is None:
            self._fill_effect_states.pop(fill_key, None)
        else:
            self._fill_effect_states[fill_key] = checkpoint['effect_state']
        for collection, was_present in (
            (self.processed_fill_ids, checkpoint['processed']),
            (self.unmatched_fill_ids, checkpoint['unmatched']),
        ):
            if was_present:
                collection.add(fill_key)
            else:
                collection.discard(fill_key)

    async def _drain_ledger_outbox(self) -> None:
        """Deliver committed side effects; retries remain pending after failure."""
        for event in await self.ledger.pending_outbox():
            try:
                if event['topic'] == 'fill_committed':
                    logger.info(
                        "Durable fill committed: %s",
                        event['payload'].get('fill_id'),
                        extra={
                            "fill_id": event['payload'].get('fill_id'),
                            "client_order_id": event['payload'].get('client_order_id'),
                        },
                    )
                else:
                    logger.warning("Unknown ledger outbox topic remains pending: %s", event['topic'])
                    continue
                await self.ledger.mark_outbox_delivered(event['id'])
            except Exception:
                logger.exception("Could not deliver ledger outbox event %s", event['id'])

    async def _apply_fill_update_unlocked(
        self,
        update: Dict[str, Any],
        metadata: Optional[Dict[str, Any]] = None
    ):
        """
        Apply a real Kalshi fill to local trading state.

        This is the only live path that mutates positions. Order placement only
        records intent and exchange identifiers.
        """
        payload = self._message_payload(update)
        fill_key = self._extract_fill_key(payload)
        if fill_key in self.processed_fill_ids:
            logger.debug(f"Ignoring duplicate fill event: {fill_key}")
            return

        metadata = metadata or self._find_fill_metadata(payload)
        order_id = payload.get('order_id')
        if not metadata:
            if order_id and fill_key not in self.unmatched_fill_ids:
                self.unmatched_fills_by_order_id.setdefault(str(order_id), []).append(update)
                self.unmatched_fill_ids.add(fill_key)
                logger.warning(
                    f"Fill arrived before order metadata was available; queued for order_id={order_id}"
                )
            else:
                logger.warning(f"Ignoring fill for unknown bot order: {payload}")
            return

        ticker = payload.get('market_ticker') or payload.get('ticker') or metadata['ticker']
        side, action = self._extract_fill_direction(payload, metadata)
        fill_size = self._contracts_from_fp(payload.get('count_fp') or payload.get('count'))
        fill_price = self._extract_fill_price(payload, side)

        if side not in ("yes", "no") or action not in ("buy", "sell"):
            self._notify_fill_mismatch(payload, metadata)
            logger.warning(f"Fill has invalid outcome/book direction: {payload}")
            return
        if fill_size <= 0:
            logger.warning(f"Fill has non-positive size: {payload}")
            return
        if fill_price is None:
            logger.warning(f"Fill has no usable price: {payload}")
            return

        fill_trade_id = payload.get('trade_id') or fill_key
        is_maker_fill = self._fill_is_maker(payload)
        reported_fee = self._extract_reported_fill_fee(payload)
        fill_fee = (
            reported_fee
            if reported_fee is not None
            else self._calculate_estimated_fill_fee(
                fill_price, fill_size, is_maker_fill, ticker=ticker,
            )
        )

        identity = (ticker, side, action, fill_size, fill_price, fill_trade_id)
        state = self._fill_effect_states.setdefault(fill_key, {'identity': identity})
        if state.get('identity') != identity:
            raise RuntimeError(f"Conflicting payloads received for fill {fill_key}")

        if not state.get('metadata_accounted'):
            metadata['filled_size'] = contract_sum(metadata.get('filled_size', 0), fill_size)
            metadata['fees_paid'] = metadata.get('fees_paid', 0.0) + fill_fee
            metadata.setdefault('fill_fee_details', []).append({
                'fill_id': fill_trade_id,
                'is_maker': is_maker_fill,
                'reported_fee': reported_fee is not None,
                'fee_paid': fill_fee
            })
            state['metadata_accounted'] = True

        # Deduct fees from daily P&L to ensure it's net of fees
        if fill_fee > 0 and not state.get('fee_accounted'):
            await self.position_manager.deduct_fees_from_daily_pnl(fill_fee, ticker=ticker)
            state['fee_accounted'] = True

        if not state.get('trade_recorded'):
            await self.position_manager.record_trade(
                ticker=ticker,
                side=side,
                action=action,
                size=fill_size,
                price=fill_price,
                edge=metadata.get('edge', 0.0),
                order_id=fill_trade_id
            )
            state['trade_recorded'] = True

        if action == "buy":
            if not state.get('position_applied'):
                await self.position_manager.add_position(
                    ticker=ticker,
                    side=side,
                    size=fill_size,
                    price=fill_price,
                    edge=metadata.get('edge', 0.0),
                    pinnacle_target_price=(
                        round(metadata['pinnacle_price'] * 100)
                        if metadata.get('pinnacle_price', 0.0) > 0
                        else None
                    ),
                    client_order_id=metadata.get('client_order_id'),
                    risk_context=metadata.get('execution_context'),
                    entry_fee=fill_fee,
                    matched_at=self._event_timestamp_seconds(payload),
                    entry_fees_known=reported_fee is not None,
                )
                state['position_applied'] = True
            if not state.get('reservation_released'):
                await self.position_manager.release_pending_order(
                    metadata['client_order_id'],
                    filled_size=fill_size
                )
                state['reservation_released'] = True

            if not state.get('metrics_recorded'):
                await self._record_entry_metrics_fill(
                    metadata['client_order_id'],
                    metadata,
                    fill_size,
                    fill_price
                )
                state['metrics_recorded'] = True

            exit_monitor = metadata.get('exit_monitor')
            pinnacle_price = metadata.get('pinnacle_price', 0.0)
            if exit_monitor and pinnacle_price > 0 and not state.get('exit_registered'):
                position = await self.position_manager.get_position(ticker, side=side)
                entry_price = position['entry_price'] if position else fill_price
                exit_monitor.register_position(
                    ticker=ticker,
                    side=side,
                    entry_price=entry_price,
                    # Round, not truncate: 0.58 * 100 is 57.99999999999999.
                    pinnacle_fair_price=round(pinnacle_price * 100),
                    client_order_id=metadata['client_order_id'],
                    fill_price=fill_price,
                    added_size=fill_size,
                    position_size=position['size'] if position else fill_size,
                    entry_bid=(
                        (metadata.get('execution_context') or {}).get('entry_bid_cents', fill_price)
                        if ticker.startswith('PM-') else None
                    ),
                )
                state['exit_registered'] = True

            logger.info(
                f"Fill opened/added position: {ticker} {side} {fill_size}@{fill_price} "
                f"(order_id={order_id}, fill_id={fill_trade_id})"
            )
            requested_quantity = metadata.get('quantity')
            if (
                requested_quantity
                and metadata.get('filled_size', 0) >= requested_quantity
                and not state.get('order_finalized')
            ):
                await self._mark_order_fully_filled(
                    metadata,
                    keep_trade_metadata=True
                )
                state['order_finalized'] = True
            return fill_size

        if 'position_before' not in state:
            state['position_before'] = await self.position_manager.get_position(ticker, side=side, include_cost_basis=True)
        position_before = state['position_before']
        if not state.get('position_applied'):
            state['pnl'] = await self.position_manager.close_position(
                ticker=ticker,
                exit_price=fill_price,
                size=fill_size,
                side=side,
                cash_received=metadata.get('close_reason') != 'settlement',
                exit_fee=fill_fee,
            )
            state['position_applied'] = True
        pnl = state['pnl']
        if not state.get('reservation_released'):
            await self.position_manager.release_pending_order(
                metadata['client_order_id'],
                filled_size=fill_size
            )
            state['reservation_released'] = True
        position_after = await self.position_manager.get_position(ticker, side=side)

        # Record metrics for this partial or full exit
        entry_client_order_id = position_before.get('client_order_id') if position_before else None
        if entry_client_order_id and not state.get('metrics_recorded'):
            entry_metadata = self.trade_metadata.get(entry_client_order_id, {})
            
            # Calculate fees for this partial exit proportionally
            entry_size = position_before.get('size', fill_size)
            exit_proportion = fill_size / entry_size if entry_size > 0 else 1.0
            
            # Allocate entry fees proportionally to this exit
            entry_fees = float(Decimal(str(position_before.get(
                'remaining_entry_fees', entry_metadata.get('fees_paid', 0.0)
            ))) * Decimal(str(fill_size)) / Decimal(str(entry_size)))
            exit_fees = fill_fee
            total_fees = entry_fees + exit_fees
            
            # Record partial exit metrics
            await self.metrics_tracker.record_partial_exit(
                trade_id=entry_client_order_id,
                exit_price=fill_price,
                exit_size=fill_size,
                total_size=entry_size,
                fees_paid=total_fees,
                pnl=pnl,
                close_reason=metadata.get('close_reason') or 'fill'
            )
            
            # Update remaining entry fees in metadata
            if position_after and 'remaining_entry_fees' not in position_before:
                remaining_proportion = 1.0 - exit_proportion
                entry_metadata['fees_paid'] = entry_metadata.get('fees_paid', 0.0) * remaining_proportion
            state['metrics_recorded'] = True

        # Only do final cleanup when position is fully closed
        if position_before and not position_after and not state.get('close_cleanup_done'):
            if entry_client_order_id:
                # record_partial_exit also records the final slice and removes
                # its open metrics. Only metadata cleanup remains; recording a
                # second full exit would warn or double-count the last slice.
                self._remove_order_metadata(entry_client_order_id)

            exit_monitor = metadata.get('exit_monitor')
            if exit_monitor and hasattr(exit_monitor, "mark_position_closed"):
                exit_monitor.mark_position_closed(
                    ticker=ticker,
                    side=side,
                    reason=metadata.get('close_reason') or 'fill'
                )
            state['close_cleanup_done'] = True

        logger.info(
            f"Fill reduced/closed position: {ticker} {side} {fill_size}@{fill_price} "
            f"P&L=${pnl:.2f} (order_id={order_id}, fill_id={fill_trade_id})"
        )

        requested_quantity = metadata.get('quantity')
        if (
            requested_quantity
            and metadata.get('filled_size', 0) >= requested_quantity
            and not state.get('order_finalized')
        ):
            await self._mark_order_fully_filled(
                metadata,
                keep_trade_metadata=False
            )
            state['order_finalized'] = True
        return fill_size
