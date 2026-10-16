"""Kalshi payload parsing for the trade executor."""

import uuid
import time
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Optional, List, Dict, Any, Tuple
from ..utils.logger import get_logger
from ..utils.timestamps import parse_timestamp
from ..utils.fixed_point import quantity, cents

# Shares the executor's logger so log records keep their existing name.
logger = get_logger("src.strategy.executor")


class ExchangePayloadMixin:
    """Normalize exchange order, fill, and position payloads for TradeExecutor."""

    @staticmethod
    def _extract_exchange_position(position: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Normalize held exposure, rejecting rows we cannot manage safely.

        Current SDK positions use signed ``position_fp`` and the held cost in
        ``market_exposure_dollars``. Only a verified flat row may be skipped;
        malformed holdings must stop startup, not disappear.
        """
        legacy_fields = {'position', 'yes_position', 'no_position', 'avg_entry_price', 'market_ticker'}
        present_legacy_fields = sorted(legacy_fields.intersection(position))
        if present_legacy_fields:
            raise RuntimeError(
                "Cannot reconcile position: unsupported legacy field(s): "
                + ", ".join(present_legacy_fields)
            )
        ticker = position.get('ticker')

        def number(value: Any, field: str) -> Decimal:
            try:
                parsed = Decimal(str(value))
            except (InvalidOperation, ValueError):
                raise RuntimeError(f"Cannot reconcile position {ticker!r}: invalid {field}") from None
            if not parsed.is_finite():
                raise RuntimeError(f"Cannot reconcile position {ticker!r}: non-finite {field}")
            return parsed

        if 'position_fp' not in position:
            raise RuntimeError(f"Cannot reconcile position {ticker!r}: missing quantity")
        signed = number(position['position_fp'], 'position_fp')

        if 'market_exposure_dollars' not in position:
            raise RuntimeError(f"Cannot reconcile position {ticker!r}: missing market_exposure_dollars")
        exposure = number(position['market_exposure_dollars'], 'market_exposure_dollars')
        if exposure < 0:
            raise RuntimeError(f"Cannot reconcile position {ticker!r}: negative exposure")
        if signed == 0:
            if exposure:
                raise RuntimeError(f"Cannot reconcile position {ticker!r}: flat quantity with nonzero exposure")
            return None
        if not isinstance(ticker, str) or not ticker.strip():
            raise RuntimeError("Cannot reconcile nonzero position: missing ticker")
        try:
            size = quantity(abs(signed))
        except ValueError as exc:
            raise RuntimeError(str(exc)) from exc

        side = "yes" if signed > 0 else "no"
        # Both YES and NO exposure is the cost of the held contract, not the
        # complementary YES-book price. Preserve fractional cents.
        entry_price_decimal = exposure * 100 / Decimal(str(size))
        if not 0 < entry_price_decimal <= 100:
            raise RuntimeError(f"Cannot reconcile position {ticker!r}: entry price must be in (0, 100] cents")
        entry_price = float(entry_price_decimal)

        # Portfolio rows generally expose only the last update, not the true
        # opening time. Use it as the latest possible entry time when present;
        # if no timestamp exists, recover conservatively as already aged so a
        # restart cannot grant the position a fresh maximum-hold window.
        entry_timestamp = ExchangePayloadMixin._order_timestamp_seconds(
            position,
            fallback=0.0,
        )
        entry_time = datetime.fromtimestamp(entry_timestamp, timezone.utc)

        return {
            'ticker': ticker,
            'side': side,
            'size': size,
            'entry_price': entry_price,
            # Carry held cost losslessly into PositionManager; a repeating
            # average converted to float is only a display value.
            'total_cost_cents': str(exposure * 100),
            'entry_edge': 0.0,
            'entry_time': entry_time,
            'realized_pnl': 0.0,
            'client_order_id': None
        }

    @classmethod
    def _normalize_exchange_positions(cls, response: Any) -> List[Dict[str, Any]]:
        """Validate the complete snapshot before replacing any local state."""
        if not isinstance(response, dict) or not isinstance(response.get('positions'), list):
            raise RuntimeError("Cannot reconcile positions: missing or invalid positions list")
        normalized = []
        seen_tickers = set()
        for raw in response['positions']:
            if not isinstance(raw, dict):
                raise RuntimeError("Cannot reconcile positions: invalid position row")
            parsed = cls._extract_exchange_position(raw)
            if parsed:
                if parsed['ticker'] in seen_tickers:
                    raise RuntimeError(f"Cannot reconcile duplicate position for {parsed['ticker']}")
                seen_tickers.add(parsed['ticker'])
                normalized.append(parsed)
        return normalized

    @staticmethod
    def _first_present(payload: Dict[str, Any], keys: List[str]) -> Any:
        """Return the first non-empty value from a payload."""
        for key in keys:
            if key in payload and payload.get(key) not in (None, ""):
                return payload.get(key)
        return None

    @staticmethod
    def _order_timestamp_seconds(
        order: Dict[str, Any],
        *,
        fallback: Optional[float] = None,
    ) -> float:
        """Best-effort conversion of exchange order timestamps to epoch seconds."""
        raw = ExchangePayloadMixin._first_present(
            order,
            [
                "created_time", "created_at", "opened_at", "entry_time",
                "last_updated_ts", "updated_time", "updated_at", "ts_ms", "ts",
            ]
        )
        if raw is None:
            return time.time() if fallback is None else fallback

        try:
            numeric = float(raw)
            if numeric > 1_000_000_000_000:
                return numeric / 1000
            return numeric
        except (TypeError, ValueError):
            pass

        if isinstance(raw, (str, datetime)):
            try:
                return parse_timestamp(raw, naive_is_local=True).timestamp()
            except ValueError:
                return time.time() if fallback is None else fallback

        return time.time() if fallback is None else fallback

    @staticmethod
    def _is_open_order_status(status: Any) -> bool:
        """Return whether an exchange order status represents live risk."""
        if status is None:
            return True

        normalized = str(status).strip().lower().replace("-", "_")
        if not normalized:
            return True

        return normalized in {
            "open",
            "resting",
            "pending",
            "accepted",
            "partially_filled",
            "partially_executed",
            "working",
            "unfilled",
        }

    def _extract_order_remaining_size(self, order: Dict[str, Any]) -> float:
        """Read REST order or V2 response remaining quantity."""
        remaining = self._first_present(order, ['remaining_count_fp', 'remaining_count'])
        return self._contracts_from_fp(remaining)

    def _infer_reconciled_order_intent(
        self,
        order: Dict[str, Any],
        position_sides: Dict[str, str]
    ) -> Tuple[Optional[str], Optional[str]]:
        """
        Infer local side/action for an open order from canonical Kalshi fields.

        Canonical order direction collapses entry and exit pairs. Current
        exchange positions disambiguate exits after restart: an order whose
        canonical direction is opposite an existing position is treated as a
        pending close. Otherwise the order is tracked as a conservative entry.
        """
        ticker = order.get('ticker')
        held_side = position_sides.get(str(ticker)) if ticker else None
        outcome_side = self._canonical_outcome_side(order.get('outcome_side'))
        book_side = self._canonical_book_side(order.get('book_side'))

        # YES + BID = buying YES (or selling NO position)
        if outcome_side == "yes" and book_side == "bid":
            if held_side == "no":
                return "no", "sell"
            return "yes", "buy"

        # YES + ASK = selling YES (or buying NO)
        if outcome_side == "yes" and book_side == "ask":
            if held_side == "yes":
                return "yes", "sell"
            return "no", "buy"

        # NO + BID is accepted defensively for feeds that report the inverse
        # book side. Prefer closing an existing YES position over opening NO.
        if outcome_side == "no" and book_side == "bid":
            if held_side == "yes":
                return "yes", "sell"
            return "no", "buy"

        # NO + ASK = buying NO (or selling YES position)
        if outcome_side == "no" and book_side == "ask":
            if held_side == "yes":
                return "yes", "sell"
            return "no", "buy"

        return None, None

    def _extract_open_exchange_order(
        self,
        order: Dict[str, Any],
        position_sides: Dict[str, str]
    ) -> Optional[Dict[str, Any]]:
        """Normalize an open Kalshi order into local pending-order metadata."""
        ticker = order.get('ticker')
        order_id = order.get('order_id')
        status = order.get('status')

        if not ticker or not self._is_open_order_status(status):
            return None

        side, action = self._infer_reconciled_order_intent(order, position_sides)
        if side not in ("yes", "no") or action not in ("buy", "sell"):
            logger.warning(f"Skipping open order with ambiguous direction during reconciliation: {order}")
            return None

        price = self._extract_fill_price(order, side)
        size = self._extract_order_remaining_size(order)
        if price is None or size <= 0:
            logger.warning(f"Skipping open order with unusable price/size during reconciliation: {order}")
            return None

        client_order_id = order.get('client_order_id') or (
            f"reconciled-{order_id}" if order_id else f"reconciled-{uuid.uuid4()}"
        )
        accepted_at = self._order_timestamp_seconds(order)

        return {
            'client_order_id': str(client_order_id),
            'order_id': str(order_id) if order_id else None,
            'ticker': str(ticker),
            'side': side,
            'action': action,
            'price': price,
            'quantity': size,
            'edge': 0.0,
            'pinnacle_price': 0.0,
            'kalshi_price': price / 100,
            'filled_size': 0,
            'fees_paid': 0.0,
            'exit_monitor': None,
            'close_reason': 'reconciled_exit' if action == "sell" else None,
            'accepted_at': accepted_at,
            'status': str(status or "open").lower(),
            'reconciled_from_exchange': True,
            **({'exchange_index': order['exchange_index']}
               if order.get('exchange_index') is not None else {}),
            # Portfolio reconciliation already includes these historical fills.
            'reconciled_fill_count': self._terminal_fill_count(order) or 0,
        }

    @staticmethod
    def _message_payload(update: Dict[str, Any]) -> Dict[str, Any]:
        """Return nested Kalshi msg payload when present."""
        msg = update.get('msg')
        if isinstance(msg, dict):
            return msg
        order = update.get('order')
        if isinstance(order, dict):
            return order
        return update

    @staticmethod
    def _order_response_payload(response: Dict[str, Any]) -> Dict[str, Any]:
        """Return the order object from either nested or flat SDK responses."""
        if not isinstance(response, dict):
            return {}

        order = response.get('order')
        if isinstance(order, dict):
            return order

        return response

    @staticmethod
    def _contracts_from_fp(value: Any) -> float:
        """Preserve quantities on the exchange 0.01-contract grid."""
        try:
            return quantity(value)
        except (TypeError, ValueError):
            logger.warning(f"Invalid fill count value: {value!r}")
            return 0

    @staticmethod
    def _price_to_cents(value: Any) -> Optional[float]:
        """Convert documented fixed-point dollar prices to cents."""
        if value is None:
            return None

        try:
            return cents(value)
        except (TypeError, ValueError):
            logger.warning(f"Invalid fill price value: {value!r}")
            return None


    @staticmethod
    def _contract_price_from_reported_key(price: float, key: str, side: str) -> float:
        """
        Convert exchange-reported prices into local YES/NO contract space.

        Documented yes_price_dollars and no_price_dollars fields are
        side-specific; complement only when reading the opposite side.
        """
        key = key.lower()
        is_no_price = key.startswith("no_price")

        if side == "no" and not is_no_price:
            return round(100 - price, 2)
        if side == "yes" and is_no_price:
            return round(100 - price, 2)
        return price

    @staticmethod
    def _optional_dollars_to_float(value: Any) -> Optional[float]:
        """Convert optional dollar strings to float dollars, preserving missing values."""
        if value is None:
            return None
        try:
            return float(value)
        except (TypeError, ValueError):
            logger.warning(f"Invalid fill fee value: {value!r}")
            return None

    @staticmethod
    def _fill_is_maker(payload: Dict[str, Any]) -> bool:
        """Return True only when Kalshi explicitly says this fill was not taker."""
        is_taker = payload.get('is_taker')
        if isinstance(is_taker, bool):
            return is_taker is False
        if isinstance(is_taker, str):
            return is_taker.strip().lower() in ("false", "0", "no")
        return False

    def _extract_reported_fill_fee(self, payload: Dict[str, Any]) -> Optional[float]:
        """Use exchange-reported fill fees when present."""
        return self._optional_dollars_to_float(payload.get('fee_cost'))

    @staticmethod
    def _fee_config_value(name: str, default: Any) -> Any:
        """Read fee config when available without coupling tests to config import."""
        try:
            from config import Config
            return getattr(Config, name, default)
        except Exception:
            return default

    def _calculate_estimated_fill_fee(
        self, price: int, size: int, is_maker: bool, ticker: Optional[str] = None,
    ) -> float:
        """
        Estimate fill fee when Kalshi does not send a fee amount.

        Maker is used only when the fill confirms is_taker=false; otherwise the
        conservative taker coefficient is used. The market's own fee structure
        applies when ``fee_lookup`` knows it.
        """
        from ..utils.fee_schedule import fee_coefficient, lookup_market_fee
        from ..utils.liquidity_filter import kalshi_order_fee

        market_fee = lookup_market_fee(self.fee_lookup, ticker)
        coefficient = fee_coefficient(
            market_fee,
            is_maker=is_maker,
            base_taker_coefficient=self._fee_config_value("KALSHI_FEE_COEFFICIENT", 0.07),
            default_maker_coefficient=self._fee_config_value("KALSHI_MAKER_FEE_COEFFICIENT", 0.0175),
        )
        # KALSHI_MAX_FEE only bounds the global estimate (see FeeCalculator).
        known = market_fee is not None and market_fee.priceable
        # Conservative default is no fee-free zone. Custom product overrides can
        # still narrow this range through config.
        return kalshi_order_fee(
            price, size, coefficient,
            fee_free_min_price=self._fee_config_value("KALSHI_FEE_FREE_MIN_PRICE", 0),
            fee_free_max_price=self._fee_config_value("KALSHI_FEE_FREE_MAX_PRICE", 100),
            min_fee=self._fee_config_value("KALSHI_MIN_FEE", 0.0),
            max_fee=None if known else self._fee_config_value("KALSHI_MAX_FEE", None),
            precision=self._fee_config_value("KALSHI_FEE_PRECISION_DOLLARS", 0.01),
        )

    def _extract_fill_price(self, payload: Dict[str, Any], side: str) -> Optional[float]:
        """Extract side-specific fill price in cents."""
        keys = [f'{side}_price_dollars', 'yes_price_dollars', 'no_price_dollars']
        for key in keys:
            if payload.get(key) is not None:
                price = self._price_to_cents(payload[key])
                if price is not None:
                    return self._contract_price_from_reported_key(price, key, side)
        return None

    @staticmethod
    def _canonical_outcome_side(value: Any) -> Optional[str]:
        """Normalize Kalshi canonical outcome_side values to local yes/no."""
        if value is None:
            return None

        normalized = str(value).strip().lower()
        if normalized in ("yes", "no"):
            return normalized
        return None

    @staticmethod
    def _canonical_book_side(value: Any) -> Optional[str]:
        """Normalize Kalshi canonical book_side values."""
        if value is None:
            return None

        normalized = str(value).strip().lower()
        if normalized in ("bid", "ask"):
            return normalized
        return None

    @staticmethod
    def _canonical_order_action(value: Any) -> Optional[str]:
        """Normalize local order intent actions."""
        if value is None:
            return None

        normalized = str(value).strip().lower()
        if normalized in ("buy", "sell"):
            return normalized
        return None

    @staticmethod
    def _expected_canonical_direction(side: str, action: str) -> Tuple[Optional[str], Optional[str]]:
        """
        Return Kalshi canonical direction for the local order intent.

        Kalshi collapses local buy/sell + yes/no intent into directional exposure:
        buy-yes and sell-no both produce long yes (book bid); buy-no and
        sell-yes both produce long no (book ask).
        """
        if (action, side) in (("buy", "yes"), ("sell", "no")):
            return "yes", "bid"
        if (action, side) in (("buy", "no"), ("sell", "yes")):
            return "no", "ask"
        return None, None

    def _extract_fill_direction(
        self,
        payload: Dict[str, Any],
        metadata: Dict[str, Any]
    ) -> Tuple[Optional[str], Optional[str]]:
        """
        Validate canonical Kalshi direction fields against local order intent.

        ``outcome_side``/``book_side`` no longer identify whether this bot was
        opening or closing a position because buy-yes and sell-no collapse to
        the same canonical direction. The executor therefore uses the stored
        order intent for local side/action and rejects fills whose canonical
        direction does not match that intent.
        """
        local_side = self._canonical_outcome_side(metadata.get('side'))
        local_action = self._canonical_order_action(metadata.get('action'))
        expected_outcome_side, expected_book_side = self._expected_canonical_direction(
            local_side,
            local_action
        )

        fill_outcome_side = self._canonical_outcome_side(payload.get('outcome_side'))
        fill_book_side = self._canonical_book_side(payload.get('book_side'))

        if (
            not fill_outcome_side or
            not fill_book_side or
            fill_outcome_side != expected_outcome_side or
            fill_book_side != expected_book_side
        ):
            return None, None

        return local_side, local_action

    def _extract_fill_key(self, payload: Dict[str, Any]) -> str:
        """Build a stable idempotency key for a fill event."""
        trade_id = payload.get('trade_id') or payload.get('fill_id')
        if trade_id:
            return str(trade_id)

        return ":".join(
            str(payload.get(key, ""))
            for key in (
                "order_id",
                "ts_ms",
                "ts",
                "outcome_side",
                "book_side",
                "count_fp",
            )
        )

    @staticmethod
    def _terminal_fill_count(payload: Dict[str, Any]) -> Optional[float]:
        """Read an explicit cumulative fill count; absence is not zero."""
        raw = ExchangePayloadMixin._first_present(payload, [
            'fill_count_fp', 'fill_count',
        ])
        if raw is None:
            return None
        try:
            count = Decimal(str(raw))
            return quantity(count)
        except (InvalidOperation, ValueError):
            pass
        logger.warning("Ignoring unusable terminal fill count: %r", raw)
        return None
