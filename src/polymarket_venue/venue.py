"""Polymarket as a trading venue: market data, metadata, books and orders together."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from src.utils.logger import get_logger
from src.venues.composite import VenueMarketIndex, VenueOrderbookManager
from src.venues.router import VenueRoutingClient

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

    def routing_client(self, kalshi_client: Any) -> VenueRoutingClient:
        return VenueRoutingClient(kalshi_client, self.trading, orderbook_manager=self.orderbook_manager)

    async def register(self, game: PolymarketGame, outcome: PolymarketOutcome, *, event_ticker: str) -> str:
        """Index an outcome for trading and make sure its book is streaming."""
        ticker = self.index.register(game, outcome, event_ticker=event_ticker)
        await self.stream.subscribe([o.asset_id for o in game.outcomes])
        return ticker

    async def start(self) -> None:
        await self.catalog.start()
        await self.stream.start()
        if self.live:
            try:
                geoblock = await check_geoblock()
            except Exception:
                logger.exception("Polymarket geoblock check failed; Polymarket entries are blocked")
                self.trading.block_new_entries()
            else:
                if geoblock.get("blocked"):
                    logger.critical("Polymarket blocks trading from %s; Polymarket entries are blocked",
                                    geoblock.get("country"))
                    self.trading.block_new_entries()
            await self.trading.connect()
        if self._prefetch_task is None:
            self._prefetch_task = asyncio.create_task(self._prefetch_loop(), name="polymarket-prefetch")

    async def stop(self) -> None:
        if self._prefetch_task is not None:
            self._prefetch_task.cancel()
            await asyncio.gather(self._prefetch_task, return_exceptions=True)
            self._prefetch_task = None
        try:
            await self.trading.close()
        finally:
            await self.stream.stop()
            await self.catalog.stop()

    async def prefetch_once(self, now: Optional[datetime] = None) -> int:
        now = now or datetime.now(timezone.utc)
        assets = [
            outcome.asset_id for game in self.catalog.games
            if now - PREFETCH_AFTER <= game.start <= now + PREFETCH_BEFORE
            for outcome in game.outcomes
        ]
        return len(await self.stream.subscribe(assets))

    async def _prefetch_loop(self) -> None:
        while True:
            try:
                await self.catalog.ready.wait()
                await self.prefetch_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Polymarket book prefetch failed")
            await asyncio.sleep(PREFETCH_INTERVAL_SECONDS)


def signing_key(config) -> tuple[Optional[str], str, Optional[str]]:
    """(key, kind, wallet) that sign Polymarket orders.

    The session key when set, trading for the configured Deposit Wallet.
    Otherwise the wallet private key, which always trades for its own Deposit
    Wallet: a saved wallet address (left over from a session key) is ignored.
    """
    session = getattr(config, "POLYMARKET_SESSION_KEY", None)
    if session:
        return session, "session key", config.POLYMARKET_WALLET_ADDRESS
    return config.POLYMARKET_PRIVATE_KEY, "wallet private key", None


def build_market_data(config) -> tuple[PolymarketCatalog, PolymarketMarketStream, PolymarketMatcher]:
    catalog = PolymarketCatalog(
        base_url=config.POLYMARKET_GAMMA_URL, refresh_seconds=config.POLYMARKET_CATALOG_REFRESH_SECONDS,
    )
    stream = PolymarketMarketStream(url=config.POLYMARKET_MARKET_WS_URL)
    matcher = PolymarketMatcher(catalog, start_tolerance_minutes=config.POLYMARKET_START_TOLERANCE_MINUTES)
    return catalog, stream, matcher


def build_polymarket_venue(config, *, kalshi_index: Any, kalshi_books: Any) -> PolymarketVenue:
    catalog, stream, matcher = build_market_data(config)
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
        gateway = SdkPolymarketGateway(private_key=key, wallet=wallet, api_credentials=api_credentials)
    trading = PolymarketTradingClient(
        gateway, index,
        fill_status=config.POLYMARKET_FILL_CONFIRMATION,
        settle_grace_seconds=config.POLYMARKET_SETTLE_GRACE_SECONDS,
        settlement_alert_seconds=config.POLYMARKET_SETTLEMENT_ALERT_SECONDS,
    )
    orderbook_manager = VenueOrderbookManager(kalshi_books, books)
    trading.orderbook_manager = orderbook_manager
    return PolymarketVenue(
        catalog=catalog, stream=stream, matcher=matcher, index=index, books=books,
        market_index=VenueMarketIndex(kalshi_index, index), orderbook_manager=orderbook_manager,
        trading=trading, live=live,
    )
