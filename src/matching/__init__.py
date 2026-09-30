"""
Market matching module for mapping Pinnacle events to Kalshi markets.
"""

from .market_index import KalshiFixture, KalshiMarketIndex
from .normalizer import PinnacleNormalizer
from .pipeline import MarketMappingPipeline, PipelineConfig
from .sportsmeld_client import (
    SportsMeldAuthError,
    SportsMeldClient,
    SportsMeldError,
    SportsMeldRequestError,
)
from .sportsmeld_matcher import Resolution, SportsMeldMatcher
from .ticker_utils import extract_ticker_suffix

__all__ = [
    'KalshiFixture',
    'KalshiMarketIndex',
    'PinnacleNormalizer',
    'MarketMappingPipeline',
    'PipelineConfig',
    'SportsMeldAuthError',
    'SportsMeldClient',
    'SportsMeldError',
    'SportsMeldRequestError',
    'Resolution',
    'SportsMeldMatcher',
    'extract_ticker_suffix',
]
