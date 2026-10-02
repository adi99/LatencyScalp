"""betfair-odds (Betfair exchange) prices used to cross-check Pinnacle signals."""

from .feed import BetfairOddsFeed
from .verifier import BetfairOddsVerifier, VerificationResult

__all__ = ["BetfairOddsFeed", "BetfairOddsVerifier", "VerificationResult"]
