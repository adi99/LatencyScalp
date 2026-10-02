"""betfair-odds (Betfair exchange) prices used to cross-check Pinnacle signals."""

from .feed import BetfairOddsFeed
from .verifier import BetfairOddsVerifier, VerificationResult, covers_sport

__all__ = ["BetfairOddsFeed", "BetfairOddsVerifier", "VerificationResult", "covers_sport"]
