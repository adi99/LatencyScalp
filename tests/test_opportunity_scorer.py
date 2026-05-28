from src.strategy.opportunity_scorer import OpportunityScorer


def test_liquidity_score_uses_live_volume_and_size_fields():
    scorer = OpportunityScorer(min_edge_threshold=0.01, min_total_score=0.0)
    market = {
        "ticker": "TEST-MARKET",
        "volume_24h": 50000,
        "status": "open",
    }
    orderbook = {
        "yes": [
            {"price": 50, "type": "bid", "size": 100},
            {"price": 51, "type": "ask", "size": 100},
            {"price": 49, "type": "bid", "size": 25},
        ],
        "no": [
            {"price": 49, "type": "bid", "size": 100},
            {"price": 50, "type": "ask", "size": 100},
            {"price": 48, "type": "bid", "size": 25},
        ],
    }

    opportunity = scorer.score_opportunity(
        ticker="TEST-MARKET",
        side="yes",
        action="buy",
        price=50,
        size=10,
        edge=0.05,
        market=market,
        orderbook=orderbook,
        expected_value=5.0,
    )

    assert opportunity is not None
    assert opportunity.liquidity_score >= 0.85
