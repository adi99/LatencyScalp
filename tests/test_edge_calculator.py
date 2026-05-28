"""Tests for the current probability-based edge calculator API."""

import pytest

from src.strategy.edge_calculator import EdgeCalculator


class TestEdgeCalculator:
    """Test edge calculation and conservative fee handling."""

    def setup_method(self):
        self.calculator = EdgeCalculator()

    def test_kalshi_fee_uses_conservative_taker_by_default(self):
        taker_fee = self.calculator.calculate_kalshi_fee(
            price=50,
            side="yes",
            is_maker=False,
        )
        maker_fee = self.calculator.calculate_kalshi_fee(
            price=50,
            side="yes",
            is_maker=True,
        )

        assert taker_fee == pytest.approx(0.02)
        assert maker_fee == pytest.approx(0.01)
        assert taker_fee > maker_fee

    def test_kalshi_fee_honors_configured_min_and_max_fee_bounds(self):
        calculator = EdgeCalculator(min_fee=0.01, max_fee=0.01)

        assert calculator.calculate_kalshi_fee(
            price=50,
            side="yes",
            is_maker=False,
        ) == pytest.approx(0.01)
        assert calculator.calculate_kalshi_fee(
            price=1,
            side="yes",
            is_maker=False,
        ) == pytest.approx(0.01)

    def test_round_trip_fee_charges_entry_and_exit(self):
        round_trip_fee = self.calculator.calculate_round_trip_fee(
            entry_price=50,
            exit_price=50,
            side="yes",
            is_maker=False,
        )

        assert round_trip_fee == pytest.approx(0.04)

    def test_calculate_edge_uses_fair_probability(self):
        edge = self.calculator.calculate_edge(
            fair_probability=0.60,
            kalshi_price=50,
            side="yes",
            is_maker=False,
        )

        # Raw edge is 10%; taker round-trip fee is $0.04 on $0.50 risk = 8%.
        assert edge == pytest.approx(0.02)

    def test_calculate_expected_value_uses_edge_and_capital_at_risk(self):
        ev = self.calculator.calculate_expected_value(
            edge=0.02,
            price=50,
            size=10,
            side="yes",
        )

        assert ev == pytest.approx(0.10)

    def test_no_contract_expected_value_uses_buy_price(self):
        ev = self.calculator.calculate_expected_value(
            edge=0.10,
            price=35,
            size=10,
            side="no",
        )

        assert ev == pytest.approx(0.35)

    def test_no_contract_edge_fee_percentage_uses_buy_price(self):
        edge = self.calculator.calculate_edge(
            fair_probability=0.50,
            kalshi_price=35,
            side="no",
            is_maker=False,
        )

        # Raw edge is 15%; round-trip fee is 4c on 35c of capital at risk.
        assert edge == pytest.approx(0.15 - (0.04 / 0.35))

    def test_calculate_edge_from_odds_removes_vig_before_comparison(self):
        edge = self.calculator.calculate_edge_from_odds(
            pinnacle_home_odds=2.00,
            pinnacle_away_odds=2.00,
            kalshi_price=35,
            side="yes",
            is_home=True,
            is_maker=False,
        )

        # Equal odds devig to 50%; buying at 35c leaves edge after taker fees.
        assert edge > 0

    def test_validate_edge_checks_net_edge_threshold(self):
        valid, reason = self.calculator.validate_edge(
            edge=0.09,
            min_edge_threshold=0.02,
            price=50,
            side="yes",
        )

        assert valid
        assert "Valid net edge" in reason

        valid, reason = self.calculator.validate_edge(
            edge=0.01,
            min_edge_threshold=0.02,
            price=50,
            side="yes",
        )

        assert not valid
        assert "threshold" in reason

    def test_validate_edge_does_not_reapply_fee_breakeven(self):
        # validate_edge receives net edge from calculate_edge(), so a positive
        # net edge that clears the configured threshold should not be compared
        # against the fee breakeven a second time.
        valid, reason = self.calculator.validate_edge(
            edge=0.03,
            min_edge_threshold=0.02,
            price=50,
            side="yes",
        )

        assert valid
        assert "Valid net edge" in reason
