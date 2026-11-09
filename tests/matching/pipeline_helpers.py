"""Shared builders for test_pipeline.py (SportsMeld-backed market mapping pipeline); other test modules use them too."""
import pytest
import pytest_asyncio

import src.matching.market_index as market_index_module
from src.matching import MarketMappingPipeline, PipelineConfig
from tests.sportsmeld_fakes import FakeSportsMeld, epl_game, mlb_game


class FakeKalshi:
    def __init__(self, markets_by_series):
        self.markets_by_series = markets_by_series

    async def get_markets(self, series_ticker=None, **kwargs):
        return {"markets": self.markets_by_series.get(series_ticker, []), "cursor": None}


@pytest.fixture
def pipeline(monkeypatch):
    monkeypatch.setattr(market_index_module, "SUPPORTED_SERIES", ["KXMLBGAME", "KXEPLGAME"])
    kalshi = FakeKalshi({"KXMLBGAME": mlb_game(), "KXEPLGAME": epl_game()})
    return MarketMappingPipeline(kalshi, PipelineConfig(), sportsmeld_client=FakeSportsMeld())


@pytest_asyncio.fixture
async def ready(pipeline):
    await pipeline.initialize()
    return pipeline
