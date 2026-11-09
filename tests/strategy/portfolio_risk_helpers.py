"""Shared builders for test_portfolio_risk.py (portfolio risk limits and fill rollback isolation); other test modules use them too."""

from src.strategy.portfolio_risk import PortfolioRiskLimits


def limits(**overrides):
    values = {
        "max_event_exposure": 100,
        "max_sport_exposure": 200,
        "max_league_exposure": 150,
        "max_start_bucket_exposure": 180,
        "max_correlated_exposure": 90,
        "max_liquidity_adjusted_loss": 300,
        "max_settlement_exposure": 50,
        "max_unresolved_exposure": 40,
        "max_turnover": 500,
        "max_fee_budget": 25,
        "volatility_target": 0.20,
        "minimum_size_multiplier": 0.10,
        "max_drawdown": 100,
        "drawdown_floor_multiplier": 0.25,
        "consecutive_loss_limit": 3,
        "cooldown_seconds": 60,
        "default_strategy_budget": 120,
    }
    values.update(overrides)
    return PortfolioRiskLimits(**values)
