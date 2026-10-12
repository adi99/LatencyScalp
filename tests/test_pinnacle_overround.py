"""Pinnacle books with an implausible overround are rejected."""

import asyncio
import pytest
from src.matching.normalizer import PinnacleNormalizer


def _message(home, away, draw=None):
    moneyline = {"home": home, "away": away}
    if draw is not None:
        moneyline["draw"] = draw
    return {"moneyline": moneyline}


@pytest.mark.asyncio
@pytest.mark.parametrize("moneyline", [
    (-10000, 101),        # The misparsed longshot book: implied sum ~1.49
    (-300, -300),         # Both sides favourites: ~1.50
    (150, 150),           # Both sides underdogs: ~0.80
    (-200, 300, 400),     # Three-way summing to ~1.12
])
async def test_out_of_range_overround_is_rejected(moneyline):
    normalizer = PinnacleNormalizer()
    assert await normalizer._process_odds(_message(*moneyline), "E") is None
    await normalizer._flush_thread_local_filtering_metrics()
    assert normalizer.filtering_metrics["overround_out_of_range"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("moneyline", [
    (-110, -110),         # Standard ~4.8% margin
    (-150, 130),          # ~3.5%
    (100, 100),           # No-vig book
    (150, 250, 230),      # Three-way ~1.03
])
async def test_normal_books_are_accepted(moneyline):
    normalized = await PinnacleNormalizer()._process_odds(_message(*moneyline), "E")
    assert normalized is not None
    probabilities = [normalized["fair_home_prob"], normalized["fair_away_prob"]]
    if normalized.get("fair_draw_prob") is not None:
        probabilities.append(normalized["fair_draw_prob"])
    assert sum(probabilities) == pytest.approx(1.0)


@pytest.mark.asyncio
async def test_overround_bounds_are_configurable():
    book = _message(-110, -110)  # ~1.048
    assert await PinnacleNormalizer(max_overround=1.04)._process_odds(book, "E") is None
    assert await PinnacleNormalizer(max_overround=1.05)._process_odds(book, "E") is not None
    assert await PinnacleNormalizer(min_overround=1.0)._process_odds(_message(105, 105), "E") is None
