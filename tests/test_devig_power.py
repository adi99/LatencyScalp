"""Power-method vig removal."""

import pytest
from src.utils.vig_removal import VigRemover


BOOKS = [
    [1 / 1.91, 1 / 1.91],                 # Symmetric with margin
    [1 / 1.01, 1 / 30.0],                 # Heavy favourite and longshot
    [1 / 1.25, 1 / 4.5],                  # Typical favourite
    [1 / 2.6, 1 / 3.3, 1 / 2.9],          # Three-way soccer
    [1 / 2.05, 1 / 2.05],                 # Below 1 (k < 1)
    [1 / 1.001, 1 / 600.0],               # Extreme
]


@pytest.mark.parametrize("probabilities", BOOKS)
def test_power_exponent_makes_probabilities_sum_to_one(probabilities):
    k = VigRemover._solve_power_exponent(probabilities)
    assert sum(p ** k for p in probabilities) == pytest.approx(1.0, abs=1e-9)
    fair = VigRemover().remove_vig_power(probabilities)
    assert sum(fair) == pytest.approx(1.0, abs=1e-12)
    assert fair == pytest.approx([p ** k for p in probabilities], rel=1e-9)
    assert (k > 1) == (sum(probabilities) > 1)


def test_power_takes_more_margin_from_the_longshot_than_multiplicative():
    probabilities = [1 / 1.25, 1 / 4.5]
    power = VigRemover().remove_vig_power(probabilities)
    multiplicative = VigRemover().remove_vig_multiplicative(probabilities)
    assert power[1] < multiplicative[1]
    assert power[0] > multiplicative[0]


def test_old_step_search_case_is_now_exact():
    # The previous 0.01-step search stopped after 100 steps at k <= 2 with
    # a 1e-4 tolerance it could step over; this book needs k well above 1.
    probabilities = [0.95, 0.30]
    k = VigRemover._solve_power_exponent(probabilities)
    assert sum(p ** k for p in probabilities) == pytest.approx(1.0, abs=1e-9)


@pytest.mark.parametrize("probabilities", [[0.0, 0.6], [1.0, 0.1], [], [0.5, -0.1]])
def test_power_falls_back_to_multiplicative_for_invalid_probabilities(probabilities):
    remover = VigRemover()
    assert remover.remove_vig_power(probabilities) == remover.remove_vig_multiplicative(probabilities)


def test_power_with_explicit_exponent_is_unchanged():
    probabilities = [0.55, 0.5]
    fair = VigRemover().remove_vig_power(probabilities, n=1.5)
    powered = [p ** 1.5 for p in probabilities]
    assert fair == pytest.approx([p / sum(powered) for p in powered])
