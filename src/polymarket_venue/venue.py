"""Polymarket as a trading venue: market data, metadata, books and orders together."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from src.utils.logger import get_logger
from src.venues.composite import VenueMarketIndex, VenueOrderbookManager
from src.matching.sportsmeld_client import SportsMeldClient
from src.venues.router import VenueRoutingClient
from src.venues.tickers import asset_id_for, polymarket_ticker

from .catalog import PolymarketCatalog, PolymarketGame, PolymarketOutcome
from .gateway import SdkPolymarketGateway, check_geoblock
from .market_index import PolymarketMarketIndex
from .market_stream import PolymarketMarketStream
from .matcher import PolymarketMatcher
from .orderbook_view import PolymarketOrderbookView
from .trading import PolymarketTradingClient

logger = get_logger(__name__)

# Games subscribed ahead of their first alert so books are ready when it comes.
PREFETCH_BEFORE = timedelta(hours=1)
PREFETCH_AFTER = timedelta(hours=4)
PREFETCH_INTERVAL_SECONDS = 60
# Polymarket says to check the geoblock before placing orders, and this
# machine's IP can change. Recheck every 10 minutes; retry a failed check
# sooner. A result older than an hour no longer allows entries.
GEOBLOCK_RECHECK_SECONDS = 600
GEOBLOCK_RETRY_SECONDS = (5, 15, 30, 60, 120)
GEOBLOCK_MAX_AGE_SECONDS = 3600


class ShadowGateway:
    """Stands in for the SDK in shadow mode, where no Polymarket call is allowed."""

    wallet = ""

    def __getattr__(self, name: str):
        async def refuse(*args: Any, **kwargs: Any):
            raise RuntimeError(f"Polymarket {name} is unavailable in shadow mode")

        return refuse


@dataclass
class PolymarketVenue:
    catalog: PolymarketCatalog
    stream: PolymarketMarketStream
    matcher: PolymarketMatcher
    index: PolymarketMarketIndex
    books: PolymarketOrderbookView
    market_index: VenueMarketIndex
    orderbook_manager: VenueOrderbookManager
    trading: PolymarketTradingClient
    live: bool
    _prefetch_task: Optional[asyncio.Task] = field(default=None, repr=False)
    # Async callable returning PM- tickers with a position or pending order
    # (the bot's position manager); their books are never unsubscribed.
    held_tickers: Optional[Any] = field(default=None, repr=False)
    _geoblock_task: Optional[asyncio.Task] = field(default=None, repr=False)
    # Monotonic time of the last successful geoblock check.
    _geoblock_checked_at: Optional[float] = field(default=None, repr=False)

    def __post_init__(self) -> None:
        self.stream.held_assets = self._held_assets
        self.stream.books.on_market_event(self._on_market_event)
        # Called with the PM- tickers of each resolved market (settlement monitor).
        self.resolution_listeners: list = []

    def _on_market_event(self, message: dict) -> None:
        """React to the market stream's lifecycle events."""
        if message.get("event_type") == "market_resolved":
            assets = [str(asset) for asset in (message.get("assets_ids") or message.get("asset_ids") or ())]
            if not assets:
                return
            logger.info("Polymarket market %s resolved; winning outcome %s",
                        message.get("market"), message.get("winning_asset_id"))
            # Its books are over; held outcomes stay subscribed until booked.
            self.stream.expire(assets)
            tickers = [polymarket_ticker(asset) for asset in assets]
            for callback in self.resolution_listeners:
                try:
                    callback(tickers)
                except Exception:
                    logger.exception("Polymarket resolution listener failed")
        elif message.get("event_type") == "new_market" and _is_sports_game(message):
            self.catalog.request_refresh()

    async def _held_assets(self) -> set:
        held = {order["asset_id"] for order in self.trading.orders.values() if not order.get("finished")}
        held |= {attempt["asset_id"] for attempt in self.trading.uncertain.values()}
        if self.held_tickers is not None:
            held |= {asset_id_for(ticker) for ticker in await self.held_tickers()}
        return held

    def routing_client(self, kalshi_client: Any) -> VenueRoutingClient:
        return VenueRoutingClient(kalshi_client, self.trading, orderbook_manager=self.orderbook_manager)

    async def register(self, game: PolymarketGame, outcome: PolymarketOutcome, *, event_ticker: str) -> str:
        """Index an outcome for trading and make sure its book is streaming."""
        ticker = self.index.register(game, outcome, event_ticker=event_ticker)
        await self.stream.subscribe([o.asset_id for o in game.outcomes], game_start=game.start)
        return ticker

    def _find_outcome(self, asset_id: str) -> Optional[tuple[PolymarketGame, PolymarketOutcome]]:
        for game in self.catalog.games:
            for outcome in game.outcomes:
                if outcome.asset_id == asset_id:
                    return game, outcome
        return None

    async def restore(self, held: dict, *, catalog_wait_seconds: float = 30.0) -> None:
        """Re-index outcomes held across a restart so they can be exited.

        ``held`` maps each ``PM-`` ticker with a position or open order to its
        saved risk context. Outcomes still in the catalog are registered as
        usual; the rest are indexed exit-only. Either way their books stream.
        """
        tickers = [ticker for ticker in held if self.index.get_market_metadata(ticker) is None]
        if not tickers:
            return
        try:
            await asyncio.wait_for(self.catalog.ready.wait(), timeout=catalog_wait_seconds)
        except asyncio.TimeoutError:
            logger.warning("Polymarket catalog not ready; restoring %d held outcome(s) exit-only", len(tickers))
        for ticker in tickers:
            context = held[ticker] or {}
            event_ticker = context.get("event_id") or ticker
            found = self._find_outcome(asset_id_for(ticker))
            if found is not None:
                await self.register(*found, event_ticker=event_ticker)
            else:
                logger.warning("Held Polymarket outcome %s is not in the catalog; indexed exit-only", ticker)
                self.index.register_held(ticker, event_ticker=event_ticker, label=context.get("market_label"))
                # Already expired: kept only while the position or order is held.
                expired_start = self.stream.clock() - timedelta(hours=self.stream.max_game_hours)
                await self.stream.subscribe([asset_id_for(ticker)], game_start=expired_start)

    async def _upgrade_held(self) -> None:
        """Replace exit-only entries once the catalog lists their game."""
        for ticker in self.index.held_only_tickers():
            found = self._find_outcome(asset_id_for(ticker))
            if found is not None:
                metadata = self.index.get_market_metadata(ticker) or {}
                await self.register(*found, event_ticker=metadata.get("event_ticker") or ticker)

    async def start(self) -> None:
        await self.catalog.start()
        await self.stream.start()
        await self.matcher.start()
        if self.live:
            # Entries wait for the first check; exits never depend on it.
            await self.check_geoblock_once()
            await self.trading.connect()
            if self._geoblock_task is None:
                self._geoblock_task = asyncio.create_task(self._geoblock_loop(), name="polymarket-geoblock")
        if self._prefetch_task is None:
            self._prefetch_task = asyncio.create_task(self._prefetch_loop(), name="polymarket-prefetch")

    async def check_geoblock_once(self) -> bool:
        """Ask Polymarket whether this IP may open positions; True if it answered.

        A blocked answer blocks entries until a later check says otherwise.
        A failed check keeps the last answer for up to an hour; with no recent
        answer, entries are blocked until one arrives.
        """
        trading = self.trading
        try:
            geoblock = await check_geoblock()
        except Exception as error:
            age = None if self._geoblock_checked_at is None else time.monotonic() - self._geoblock_checked_at
            if age is None or age > GEOBLOCK_MAX_AGE_SECONDS:
                if trading._geoblock_reason is None:
                    logger.error("Polymarket geoblock check failed (%s); Polymarket entries are blocked "
                                 "until it succeeds", error)
                trading.set_geoblock("geoblock_unchecked")
            else:
                logger.warning("Polymarket geoblock check failed (%s); keeping the answer from %.0fs ago",
                               error, age)
            trading.errors.record("geoblock", None, detail=f"geoblock check failed: {error}")
            return False
        self._geoblock_checked_at = time.monotonic()
        if geoblock.get("blocked"):
            if trading._geoblock_reason != "geoblocked":
                logger.critical("Polymarket blocks trading from %s; Polymarket entries are blocked",
                                geoblock.get("country"))
            trading.set_geoblock("geoblocked")
            trading.errors.record("geoblock", None, "geoblocked",
                                  f"geoblock: trading blocked from {geoblock.get('country')}")
        else:
            if trading._geoblock_reason is not None:
                logger.warning("Polymarket geoblock check passed; Polymarket entries allowed again")
            trading.set_geoblock(None)
            trading.errors.clear("geoblock")
        return True

    async def _geoblock_loop(self) -> None:
        failures = 0
        while True:
            if failures:
                delay = GEOBLOCK_RETRY_SECONDS[min(failures, len(GEOBLOCK_RETRY_SECONDS)) - 1]
            else:
                delay = GEOBLOCK_RECHECK_SECONDS
            await asyncio.sleep(delay)
            try:
                failures = 0 if await self.check_geoblock_once() else failures + 1
            except asyncio.CancelledError:
                raise
            except Exception:
                failures += 1
                logger.exception("Polymarket geoblock recheck failed")

    async def stop(self) -> None:
        for name in ("_prefetch_task", "_geoblock_task"):
            task = getattr(self, name)
            if task is not None:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                setattr(self, name, None)
        try:
            await self.trading.close()
        finally:
            await self.matcher.stop()
            await self.stream.stop()
            await self.catalog.stop()

    async def prefetch_once(self, now: Optional[datetime] = None) -> int:
        now = now or datetime.now(timezone.utc)
        added = 0
        for game in self.catalog.games:
            if now - PREFETCH_AFTER <= game.start <= now + PREFETCH_BEFORE:
                added += len(await self.stream.subscribe(
                    [outcome.asset_id for outcome in game.outcomes], game_start=game.start))
        return added

    async def _prefetch_loop(self) -> None:
        while True:
            try:
                await self.catalog.ready.wait()
                await self._upgrade_held()
                await self.prefetch_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Polymarket book prefetch failed")
            await asyncio.sleep(PREFETCH_INTERVAL_SECONDS)


def _is_sports_game(message: dict) -> bool:
    """Whether a new_market event lists a sports game the catalog may want.

    The documented SDK models carry ``sportsMarketType`` and ``gameStartTime``;
    either spelling is accepted. Markets without them are ignored, so the
    regular refresh still finds anything missed here.
    """
    kind = message.get("sports_market_type") or message.get("sportsMarketType")
    start = message.get("game_start_time") or message.get("gameStartTime")
    return (kind is None or str(kind).lower() == "moneyline") and bool(kind or start)


def signing_key(config) -> tuple[Optional[str], str, Optional[str]]:
    """(key, kind, wallet) that sign Polymarket orders.

    The session key when set, trading for the configured Deposit Wallet.
    Otherwise the wallet private key, trading for the configured wallet: a
    legacy Proxy or Safe wallet (accounts before May 4, 2026) must be named,
    and with no address the SDK uses the key's own Deposit Wallet.
    https://docs.polymarket.com/trading/wallets-auth
    """
    session = getattr(config, "POLYMARKET_SESSION_KEY", None)
    if session:
        return session, "session key", config.POLYMARKET_WALLET_ADDRESS
    return config.POLYMARKET_PRIVATE_KEY, "wallet private key", config.POLYMARKET_WALLET_ADDRESS


def sportsmeld_client_for(config) -> SportsMeldClient:
    """A SportsMeld client from ``Config`` (when none is shared from the Kalshi pipeline)."""
    return SportsMeldClient(
        api_key=config.SPORTSMELD_API_KEY, base_url=config.SPORTSMELD_BASE_URL,
        requests_per_second=config.SPORTSMELD_REQUESTS_PER_SECOND,
        timeout_seconds=config.SPORTSMELD_TIMEOUT_SECONDS,
    )


def build_market_data(
    config, sportsmeld_client: Optional[SportsMeldClient] = None,
) -> tuple[PolymarketCatalog, PolymarketMarketStream, PolymarketMatcher]:
    """Catalog, book stream and SportsMeld matcher.

    Pass the Kalshi pipeline's SportsMeld client so both venues share one
    client and its rate limit.
    """
    catalog = PolymarketCatalog(
        base_url=config.POLYMARKET_GAMMA_URL, refresh_seconds=config.POLYMARKET_CATALOG_REFRESH_SECONDS,
    )
    stream = PolymarketMarketStream(url=config.POLYMARKET_MARKET_WS_URL,
                                    max_game_hours=config.POLYMARKET_MAX_GAME_HOURS)
    matcher = PolymarketMatcher(
        catalog, sportsmeld_client or sportsmeld_client_for(config),
        max_events_per_source=config.SPORTSMELD_MAX_EVENTS_PER_SOURCE,
        batch_interval_seconds=config.SPORTSMELD_BATCH_INTERVAL_SECONDS,
    )
    return catalog, stream, matcher


def build_polymarket_venue(
    config, *, kalshi_index: Any, kalshi_books: Any, sportsmeld_client: Optional[SportsMeldClient] = None,
) -> PolymarketVenue:
    catalog, stream, matcher = build_market_data(config, sportsmeld_client)
    index = PolymarketMarketIndex(
        max_game_hours=config.POLYMARKET_MAX_GAME_HOURS,
        min_daily_volume_usd=config.POLYMARKET_MIN_DAILY_VOLUME_USD,
        kalshi_min_daily_volume=config.MIN_DAILY_VOLUME,
    )
    books = PolymarketOrderbookView(stream.books)
    live = bool(config.SUBMISSIONS_ENABLED)
    api_credentials = None
    if config.POLYMARKET_API_KEY:
        api_credentials = {
            "key": config.POLYMARKET_API_KEY, "secret": config.POLYMARKET_API_SECRET,
            "passphrase": config.POLYMARKET_API_PASSPHRASE,
        }
    gateway = ShadowGateway()
    if live:
        key, kind, wallet = signing_key(config)
        logger.info("Polymarket orders are signed with the %s", kind)
        relayer_key = None
        # Redemption is an owner action: a session key cannot redeem.
        if kind == "wallet private key" and getattr(config, "POLYMARKET_RELAYER_API_KEY", None):
            relayer_key = {"key": config.POLYMARKET_RELAYER_API_KEY,
                           "address": config.POLYMARKET_RELAYER_API_KEY_ADDRESS}
        gateway = SdkPolymarketGateway(private_key=key, wallet=wallet, api_credentials=api_credentials,
                                       relayer_key=relayer_key)
    trading = PolymarketTradingClient(
        gateway, index,
        fill_status=config.POLYMARKET_FILL_CONFIRMATION,
        settle_grace_seconds=config.POLYMARKET_SETTLE_GRACE_SECONDS,
        settlement_alert_seconds=config.POLYMARKET_SETTLEMENT_ALERT_SECONDS,
        tick_sizes=stream.books.tick_size,
        heartbeats=bool(getattr(config, "POLYMARKET_ORDER_HEARTBEATS_ENABLED", True)),
    )
    from .delay import DelayBudget
    trading.delay_budget = DelayBudget(index.get_market_metadata,
        request_floor=getattr(config, 'POLYMARKET_REQUEST_TAIL_FLOOR_SECONDS', 1.0),
        queue_floor=getattr(config, 'POLYMARKET_QUEUE_TAIL_FLOOR_SECONDS', .1))
    orderbook_manager = VenueOrderbookManager(kalshi_books, books)
    trading.orderbook_manager = orderbook_manager
    return PolymarketVenue(
        catalog=catalog, stream=stream, matcher=matcher, index=index, books=books,
        market_index=VenueMarketIndex(kalshi_index, index), orderbook_manager=orderbook_manager,
        trading=trading, live=live,
    )
