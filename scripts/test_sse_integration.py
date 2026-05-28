"""Test Pinnodds stream integration with edge calculator."""

import asyncio
import sys
from pathlib import Path

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.pinnacle.sse import PinnoddsSSEClient
from src.strategy.edge_calculator import EdgeCalculator
from src.utils.logger import get_logger

logger = get_logger(__name__)


class SSEIntegrationTest:
    """Test Pinnodds stream integration with edge calculator."""
    
    def __init__(self):
        """Initialize test components."""
        self.edge_calculator = EdgeCalculator(
            devig_method="multiplicative"
        )
        
        self.odds_received = 0
        self.edges_calculated = 0
        
        logger.info("Initialized Pinnodds stream integration test")
    
    def _american_to_decimal(self, american_odds: float) -> float:
        """
        Convert American odds to decimal odds.
        
        Args:
            american_odds: American odds (e.g., -145, +125)
            
        Returns:
            Decimal odds (e.g., 1.69, 2.25)
        """
        if american_odds > 0:
            return (american_odds / 100.0) + 1.0
        else:
            return (100.0 / abs(american_odds)) + 1.0
    
    async def handle_odds_update(self, odds_data: dict):
        """
        Handle odds update and calculate edge.
        
        Args:
            odds_data: Odds update from Pinnacle with fields: id, home, away, moneyline
        """
        try:
            self.odds_received += 1
            
            # Extract odds data after the Pinnodds SSE adapter normalizes it.
            event_id = odds_data.get('id')
            home_team = odds_data.get('home')
            away_team = odds_data.get('away')
            
            # Extract moneyline odds (American format from Pinnacle)
            moneyline = odds_data.get('moneyline', {})
            home_american = moneyline.get('home')
            away_american = moneyline.get('away')
            
            # Convert American odds to decimal for edge calculation
            if home_american and away_american:
                home_odds = self._american_to_decimal(home_american)
                away_odds = self._american_to_decimal(away_american)
            else:
                logger.warning(f"Missing moneyline data for event {event_id}")
                return
            
            logger.info(f"Received odds update #{self.odds_received}:")
            logger.info(f"  Event: {home_team} vs {away_team} (ID: {event_id})")
            logger.info(f"  Odds: {home_team} {home_odds:.3f} | {away_team} {away_odds:.3f}")
            
            # Simulate Kalshi prices (in real bot, these come from orderbook)
            kalshi_home_price = 52  # 52 cents
            kalshi_away_price = 48  # 48 cents
            
            # Calculate edge for home team
            home_edge = self.edge_calculator.calculate_edge(
                pinnacle_odds=home_odds,
                kalshi_price=kalshi_home_price,
                side="yes",
                opposing_pinnacle_odds=away_odds,
                include_fees=True,
                remove_vig=True
            )
            
            # Calculate edge for away team
            away_edge = self.edge_calculator.calculate_edge(
                pinnacle_odds=away_odds,
                kalshi_price=kalshi_away_price,
                side="yes",
                opposing_pinnacle_odds=home_odds,
                include_fees=True,
                remove_vig=True
            )
            
            self.edges_calculated += 2
            
            logger.info(f"  Edge calculation:")
            logger.info(f"    {home_team}: {home_edge:.2%} (Kalshi: {kalshi_home_price}¢)")
            logger.info(f"    {away_team}: {away_edge:.2%} (Kalshi: {kalshi_away_price}¢)")
            
            # Check if edge meets threshold
            min_edge = 0.03  # 3%
            if home_edge >= min_edge:
                logger.info(f"  ✅ TRADE SIGNAL: {home_team} YES @ {kalshi_home_price}¢ (edge: {home_edge:.2%})")
            
            if away_edge >= min_edge:
                logger.info(f"  ✅ TRADE SIGNAL: {away_team} YES @ {kalshi_away_price}¢ (edge: {away_edge:.2%})")
            
            logger.info("")
        
        except Exception as e:
            logger.error(f"Error handling odds update: {e}", exc_info=True)
    
    async def run_test(self, duration_seconds: int = 60):
        """
        Run integration test.
        
        Args:
            duration_seconds: How long to run test
        """
        logger.info(f"Starting Pinnodds stream integration test (duration: {duration_seconds}s)")
        logger.info("=" * 60)
        
        # Note: This is a mock test since we don't have real Pinnacle credentials
        # In production, you would:
        # 1. Initialize PinnoddsSSEClient with real credentials
        # 2. Register the callback
        # 3. Start listening
        
        logger.info("Mock test: Simulating odds updates...")
        
        # Simulate normalized odds updates produced by the Pinnodds SSE adapter.
        mock_odds = [
            {
                'id': '12345',
                'sport_id': 3,
                'home': 'Lakers',
                'away': 'Warriors',
                'starts': '2026-05-14T02:00:00Z',
                'moneyline': {'home': -110, 'away': +100}
            },
            {
                'id': '12346',
                'sport_id': 3,
                'home': 'Celtics',
                'away': 'Heat',
                'starts': '2026-05-14T02:30:00Z',
                'moneyline': {'home': +105, 'away': -115}
            },
            {
                'id': '12347',
                'sport_id': 3,
                'home': 'Bucks',
                'away': 'Nets',
                'starts': '2026-05-14T03:00:00Z',
                'moneyline': {'home': -140, 'away': +130}
            }
        ]
        
        for odds_data in mock_odds:
            await self.handle_odds_update(odds_data)
            await asyncio.sleep(1)
        
        logger.info("=" * 60)
        logger.info("Test Summary:")
        logger.info(f"  Odds updates received: {self.odds_received}")
        logger.info(f"  Edges calculated: {self.edges_calculated}")
        logger.info("=" * 60)
        
        logger.info("✅ Integration test complete!")
        logger.info("")
        logger.info("To test with the real Pinnodds SSE stream:")
        logger.info("1. Add PINNODDS_API_KEY to .env")
        logger.info("2. Set PINNODDS_SSE_URL=https://pinnodds.com/odds-drop-prematch")
        logger.info("3. Run: python main.py")


async def main():
    """Run integration test."""
    test = SSEIntegrationTest()
    await test.run_test(duration_seconds=10)


if __name__ == "__main__":
    asyncio.run(main())
