"""Shin devig for three-way books, power for two-way books by default."""

import math
import os

import pytest

import config
from src.matching.normalizer import PinnacleNormalizer
from src.matching.pipeline import PipelineConfig
from src.utils.vig_removal import VigRemover

THREE_WAY_BOOKS = [
    [1 / 2.6, 1 / 3.3, 1 / 2.9],          # Even soccer match
    [1 / 1.5, 1 / 4.2, 1 / 7.0],          # Strong favourite
    [1 / 1.1, 1 / 11.0, 1 / 26.0],        # Heavy favourite, two longshots
]


@pytest.mark.parametrize("probabilities", THREE_WAY_BOOKS)
def test_shin_probabilities_sum_to_one(probabilities):
    fair = VigRemover().remove_vig_shin(probabilities)
    assert sum(fair) == pytest.approx(1.0, abs=1e-9)
    assert all(0 < p < 1 for p in fair)
    # Every outcome loses some margin.
    assert all(f < p for f, p in zip(fair, probabilities))


def test_shin_takes_more_margin_from_the_longshot_than_multiplicative():
    probabilities = [1 / 1.5, 1 / 4.2, 1 / 7.0]
    shin = VigRemover().remove_vig_shin(probabilities)
    multiplicative = VigRemover().remove_vig_multiplicative(probabilities)
    assert shin[0] > multiplicative[0]
    assert shin[2] < multiplicative[2]


def test_shin_matches_a_known_three_way_result():
    # z ≈ 0.0241 for this book; reference values computed independently.
    fair = VigRemover().remove_vig_shin([1 / 1.5, 1 / 4.2, 1 / 7.0])
    assert fair == pytest.approx([0.6471, 0.2234, 0.1295], abs=1e-4)


def test_shin_equals_additive_with_two_outcomes():
    probabilities = [1 / 1.30, 1 / 3.60]
    remover = VigRemover()
    assert remover.remove_vig_shin(probabilities) == pytest.approx(
        remover.remove_vig_additive(probabilities), abs=1e-9
    )


@pytest.mark.parametrize(
    "probabilities",
    [[0.0, 0.6, 0.3], [1.0, 0.1, 0.1], [], [0.5, -0.1, 0.4], [0.4, 0.3, 0.29]],
)
def test_shin_falls_back_to_multiplicative_without_a_margin_or_for_invalid_input(probabilities):
    remover = VigRemover()
    assert remover.remove_vig_shin(probabilities) == remover.remove_vig_multiplicative(probabilities)


def test_three_way_books_use_the_three_way_method():
    remover = VigRemover(method="power", three_way_method="shin")
    odds = (1.5, 4.2, 7.0)
    assert remover.remove_vig_three_way(*odds) == pytest.approx(
        tuple(remover.remove_vig(list(odds), "shin"))
    )
    assert remover.remove_vig_three_way(*odds) != pytest.approx(
        tuple(remover.remove_vig(list(odds), "power"))
    )
    # Two-way books still use the main method.
    assert remover.remove_vig_two_way(1.3, 3.6) == pytest.approx(
        tuple(remover.remove_vig([1.3, 3.6], "power"))
    )


def test_three_way_method_defaults_to_the_main_method():
    remover = VigRemover(method="power")
    assert remover.three_way_method == "power"


def test_defaults_are_power_for_two_way_and_three_way():
    # Power is Pinnodds' nvp method, which three-way alerts are priced from.
    assert PipelineConfig().devig_method == "power"
    assert PipelineConfig().devig_method_three_way == "power"
    assert config.Config.DEVIG_METHOD_THREE_WAY == "power" or "DEVIG_METHOD_THREE_WAY" in os.environ
    normalizer = PinnacleNormalizer()
    assert normalizer.vig_remover.method == "power"
    assert normalizer.vig_remover.three_way_method == "power"


def test_config_accepts_shin_for_both_settings():
    cls = type("TestConfig", (config.Config,), {})
    cls.DEVIG_METHOD = "shin"
    cls.DEVIG_METHOD_THREE_WAY = "shin"
    assert not any(error.startswith("DEVIG_METHOD") for error in cls.validate())


def test_three_way_power_matches_pinnodds_nvp_definition():
    # Pinnodds' nvp: each leg's implied probability raised to one power C so
    # the legs sum to 1 (https://pinnodds.com/llms-full.txt, /api/drops).
    odds = [2.10, 3.40, 3.90]
    implied = [1 / price for price in odds]
    fair_odds = VigRemover(method="power", three_way_method="power").remove_vig_three_way(*odds)
    probabilities = [1 / price for price in fair_odds]
    exponent = math.log(probabilities[0]) / math.log(implied[0])
    assert sum(probabilities) == pytest.approx(1)
    for q, p in zip(implied, probabilities):
        assert p == pytest.approx(q ** exponent)
