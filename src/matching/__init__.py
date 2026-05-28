"""
Market matching module for mapping Pinnacle events to Kalshi markets.
"""

from .market_index import KalshiMarketIndex
from .normalizer import PinnacleNormalizer, normalize_pinnacle_event
from .matcher import MarketMatcher, MatchResult
from .side_assigner import SideAssigner, SideAssignment, assign_sides, validate_side_assignment
from .team_aliases import TEAM_ALIASES, get_team_code, add_team_alias
from .cache_manager import CacheManager, CacheEntry
from .pipeline import MarketMappingPipeline, PipelineConfig, create_pipeline
from .ticker_utils import (
    extract_team_codes_from_event_ticker,
    extract_ticker_suffix,
    build_composite_key,
    validate_team_codes,
    parse_event_ticker
)

__all__ = [
    'KalshiMarketIndex',
    'PinnacleNormalizer',
    'normalize_pinnacle_event',
    'MarketMatcher',
    'MatchResult',
    'SideAssigner',
    'SideAssignment',
    'assign_sides',
    'validate_side_assignment',
    'TEAM_ALIASES',
    'get_team_code',
    'add_team_alias',
    'CacheManager',
    'CacheEntry',
    'MarketMappingPipeline',
    'PipelineConfig',
    'create_pipeline',
    'extract_team_codes_from_event_ticker',
    'extract_ticker_suffix',
    'build_composite_key',
    'validate_team_codes',
    'parse_event_ticker'
]
